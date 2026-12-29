# Execution Primitives

*Plexus, the Nervix graph definition language.*

This chapter owns the execution primitive boundary: its layer, governed API families, backend
selection, target capabilities, permissions, and build contracts. [Data-Plane Concurrency](./data-plane-concurrency.md)
owns the protocols callers build from those primitives, source-owned synchronization contracts,
production-owner Shuttle and Loom checks, and diagnostic deadlock detection. [Deterministic
Interconnect Simulation](./interconnect-simulation.md) owns the simulated network and its evidence.

## Ownership And Capabilities

Every execution-sensitive primitive Nervix uses comes from the `nervix-primitives` crate, which sits
below the vocabulary and selects each family for the build's execution mode: ordinary execution,
Shuttle, Loom, Turmoil or the Deloxide diagnostic mode. A build uses one mode across its whole
dependency graph. Every package that owns a `shuttle`, `loom`, `turmoil` or `deloxide` feature
forwards it to the primitive crate, and Cargo unifies
that crate's features, so a vocabulary type, an engine and the server compiled into one test binary
all use the same backend. A package of test targets alone forwards it through its dev-dependencies,
which are what its builds link. Selection depends only on features, never on `cfg(test)`. Enabling
two modes fails to compile with a diagnostic that names both, including when two different
dependencies each enable one.

A closed channel returns its unaccepted value as an ordinary ownership refusal. The modeled watch
adapter declares that classification on its `SendError` type, and the modeled broadcast adapter on
its operations, which return Tokio's own errors, matching the selected native channel contract.
Permit and queue refusals likewise carry admission or absence outcomes; infrastructure and decoding
failures retain their contextual reports.

The primitive crate depends on the standard library and the backend libraries it selects. It
names no Nervix vocabulary, graph, policy or scenario. `nervix-model-harness` owns the exploration
of caller models and their invariant identities, separately from backend selection. The server
remains the composition root; enabling a mode changes how its dependencies execute without moving
a decision or a protocol into the primitive layer.

Ordinary execution re-exports the governed library items directly, with no boundary wrapper,
allocation, dispatch or scheduling point. The task join is the one exception: `task::JoinHandle`,
`JoinSet` and `AbortOnDropHandle` wrap the runtime's own handle in every build, so that a join
never hands back a panic. Each is a newtype over the runtime's handle that adds one branch when a
join completes, where it turns the runtime's cancellation into `Cancelled` and re-raises a caught
panic in the awaiting task, and no allocation, lock, refcount or scheduling point ([Panics End The
Process](./errors-and-diagnostics.md#panics-end-the-process)). Explicit mechanisms such as
detached-thread creation perform their named operation through ordinary primitives. The atomic and shared-ownership
families are portable and build for the
browser console. Everything else is the explicit `native` capability, and asking for a capability or
a mode the target cannot provide is a compile error rather than another implementation: a mode or
the `native` capability requested for the browser's target fails with the boundary's own diagnostic
as its first error, because the libraries of every mode and of the native capability exist only for
native targets and none of them is compiled there.

## Backend Matrix

| Family | Path | Ordinary, Turmoil and Deloxide | Shuttle | Loom |
| --- | --- | --- | --- | --- |
| Atomic values, `Ordering`, `fence` | `sync::atomic` | The standard library's | Modeled: every operation is a scheduling point, and every ordering behaves as `SeqCst` | Modeled: explored under the C11 orderings Loom supports |
| Shared ownership: Nervix-owned references, one-word reference alternatives, and the standard strong and weak references a weak reference or an external API such as Arrow or a Tokio semaphore requires | `sync::Arc`, `sync::ArcUnion`, `sync::ArcUnionBorrow`, `sync::StdArc`, `sync::StdWeak` | `triomphe`'s shared ownership types, and the standard library's `Arc` and `Weak` | Real, with no scheduling point: no reference count is modeled | Real, outside every model |
| Async locks, semaphores and one-time cells; the `mpsc` and `oneshot` channels | `sync` | Tokio's | Modeled: Shuttle's Tokio | Real: Tokio's, outside every model |
| `Notify` and the `watch` and `broadcast` channels | `sync` | Tokio's | Modeled: the boundary's own, with Tokio's semantics and a scheduling point before every registration, notification and deciding read; `broadcast` offers the operations Nervix uses, and any other fails to compile | Real: Tokio's, outside every model |
| The waker registration of one waiting task | `sync::AtomicWaker` | The `futures` crate's | Opaque, with a scheduling point before and after each registration, wake and take | Real: the `futures` crate's, outside every model |
| Cancellation tokens and their guards | `sync` | Tokio Util's | Modeled: Shuttle's token, wrapped for Tokio Util's clone identity and owned operations | Real: Tokio Util's, outside every model |
| Blocking locks and their condition variable | `sync::blocking` | `parking_lot`'s; under Deloxide, the boundary's tracked adapters over Deloxide's locks, described in [Diagnostic deadlock detection](./data-plane-concurrency.md#diagnostic-deadlock-detection) | Modeled: Shuttle's `parking_lot` locks, and the boundary's condition variable over them | Real: `parking_lot`'s, outside every model |
| Barriers, `Once` and the synchronous channel | `sync::blocking` | The standard library's | Modeled: Shuttle's | Real: the standard library's, outside every model |
| `OnceLock` | `sync::blocking` | The standard library's | Opaque, with a scheduling point before and after each read and write; no initializing read | Real: the standard library's, outside every model |
| `LazyLock` | `sync::blocking` | The standard library's | Unavailable | Real: the standard library's, outside every model |
| Task spawning, joining, yielding, aborting, tracking, the cooperative budget, and polling a future outside it with `unconstrained` | `task` | Tokio's and Tokio Util's | Modeled: Shuttle's Tokio, with the boundary's abort-on-drop handle; Shuttle keeps no cooperative budget, so `unconstrained` only forwards the poll | Real: Tokio's and Tokio Util's, outside every model |
| Polling a future only within the cooperative budget | `task::within_budget` | The boundary's own, over Tokio's budget | The boundary's own; Shuttle keeps no cooperative budget, so it only forwards the poll | The boundary's own, over Tokio's budget, outside every model |
| Blocking the runtime worker thread that calls it: the declared owners outside the executor | `task::block_in_place` | Tokio's | Unavailable | Real: Tokio's, outside every model |
| Running admitted CPU callbacks or draining the ordered consensus lane in simulation | `task::spawn_cpu` | Tokio's blocking pool. Turmoil uses a simulated task yielding between callbacks | Modeled: Shuttle's `spawn_blocking` | Real: Tokio's blocking pool, outside every model |
| Running one synchronous job | `task::spawn_blocking` | Tokio's blocking pool. Turmoil runs the callback in one task of the calling simulated host | Modeled: Shuttle's `spawn_blocking` | Real: Tokio's blocking pool, outside every model |
| Running a job on a separately sized native blocking pool | `task::spawn_blocking_on` | Ordinary and Deloxide enter the caller runtime while running on the selected native pool. Turmoil uses the dispatch above. | Shuttle uses its modeled dispatch above | Loom uses Tokio's dispatch above |
| Timers and the monotonic clock: sleeps, deadlines, timeouts, intervals and instants | `time` | Tokio's, following the clock of the runtime that polls them: the operating system's, a test's paused clock, or the simulated host's under Turmoil | Shuttle's: a sleep or an interval's tick is one scheduling point that takes no time, and a timeout expires only when a check triggers it; `Instant::now` reads the operating system's clock | Real: Tokio's, outside every model |
| Wall time for declared UTC owners | `time::system_time` | Operating-system time. Turmoil uses the configured epoch plus the simulated host's elapsed time | Real | Real |
| Native time-ordered UUIDs | `time::uuid_v7` | The UUID library's ordered UUIDs. Turmoil supplies the timestamp from the simulated host and uses the library's sequence across calls made on the simulation's scheduler | Real | Real |
| Controls of a paused clock: `pause`, `advance` and `resume` | `time`, with the `test-util` capability | Tokio's | Shuttle's, which take no time | Real: Tokio's, outside every model |
| Sockets: TCP listeners and streams with their owned halves, UDP and local sockets | `net` | Tokio's over the operating system's network; under Turmoil, Turmoil's simulated sockets and `lookup_host`, which answers from the simulated DNS table, and no local socket or socket configured before it connects | Real: Tokio's, outside every model. A Shuttle execution has no Tokio reactor, so a socket created inside a check panics and fails it | Real: Tokio's, outside every model |
| The runtime, `#[nervix_primitives::test]`, `#[nervix_primitives::main]`, `select!` | `runtime`, crate root | Tokio's | Shuttle's runtime and `select!`; the attributes build Shuttle's runtime | Real: Tokio's, outside every model |
| Streams over channels | `stream` | Tokio Stream's | Shuttle's Tokio Stream | Real: Tokio Stream's, outside every model |
| Atomic reference publication and its cache | `publication` | ArcSwap's | Opaque, with a yield before and after each load, store, compare-and-swap and read-copy-update | Real: ArcSwap's, outside every model |
| Concurrent maps | `collections` | DashMap's | Modeled: Shuttle's DashMap | Real: DashMap's, outside every model |
| Lock-free queues | `collections` | Concurrent Queue's | Opaque, with a scheduling point before and after each operation | Real: Concurrent Queue's, outside every model |
| Threads: spawning, joining, building, scopes, parking, sleeping, yielding | `thread` | The operating system's | Modeled threads; sleeping and parking with a timeout are scheduling points that take no time | Modeled: Loom's threads to spawn, build, join, park and yield. Real: the operating system's sleeping, timed parking and scopes, outside every model |
| A thread nothing joins | `thread::spawn_detached` | A named operating-system thread | A detached Shuttle task, abandoned when the model's main thread returns | Real: a named operating-system thread, outside every model |
| Thread-local storage | `thread_local!` | The standard library's | Shuttle's, one per task | Modeled: Loom's, one per model thread |
| The host's parallelism | `thread::available_parallelism` | The host's | The host's | The host's |
| Deadlock findings, and the detector that reports them | `deadlock` | The findings in every mode; the detector only under Deloxide | The findings; no detector | The findings; no detector |
| Real primitives outside every model | `unmodeled` | Real | Real | Real |

Every exposed operation has one of three classifications in each mode. A **modeled** operation is
observed by the mode's engine, and a check may make claims within that engine's limits. An
**opaque** operation runs a real primitive between explicit scheduling points: the scheduler can
order an owner's use of it against other tasks, but the primitive's own instructions and memory
ordering stay unmodeled, so a check claims nothing about them. An operation **outside the modeled
execution** uses a real primitive and supplies no evidence about a checked protocol. The matrix
identifies real families retained by a selected backend; an explicit use of
`nervix_primitives::unmodeled` needs a named permission. An operation a mode cannot provide is
unavailable in that mode and fails to compile; it never falls back to a real primitive. Shared
ownership is real in every mode and on every target: no model checker counts references, so a check
claims nothing about an ordering a reference count establishes, such as the one `get_mut` or
`try_unwrap` relies on. Loom models isolated synchronous owners: atomics, the threads a model
spawns, joins, parks and yields, and thread-local storage. It models no async family, lock,
collection or publication, so a Loom build, in which the server and consensus compile for the models
of their owners, takes the ordinary library for each of those, outside every model.
`just validate-primitive-boundary` rejects every such family in Loom model code, an inline module or
a module file whose declaration compiles it only for Loom, so a model never names a real primitive
silently; what an owner a model drives uses internally is excluded from that model's claim. The check
reads each `cfg` of a module through its `all`, `any` and `not`: a module is Loom model code when one
of them is false in every build without the `loom` feature, and a module whose `cfg` the check
cannot read is rejected. Model
code may name shared ownership and a permitted unmodeled primitive, because each says it is real.
`just test-primitives` shows each mode's selection.

Turmoil replaces the network and the clock, not synchronization. A Turmoil build runs the ordinary
primitives on the simulated host whose task uses them: `net` selects Turmoil's sockets, and
`net::lookup_host`, which only that mode has, answers from the simulated DNS table; the timers and
instants of `time` follow the host's simulated clock; and `task::spawn_cpu` runs an admitted CPU job
through a worker task on the host's scheduler. The worker yields between callbacks, so each
bounded synchronous job body remains one scheduling step. What the
simulated hosts run, and what the simulation establishes, belong to
[Deterministic interconnect simulation](./interconnect-simulation.md).

Deloxide models nothing and replaces only the thread-blocking locks and their condition variable. A
`deloxide` build runs every other family as ordinary execution does, and its tracked locks are real
locks whose acquisitions a deadlock detector also observes, so it runs as a product does and claims
no interleaving. What it reports, and what it cannot, belong to
[Diagnostic deadlock detection](./data-plane-concurrency.md#diagnostic-deadlock-detection).

## Policy Boundaries

### Allowance clock adapter

`nervix-rate-limit` captures `nervix_primitives::time::Instant` once per admission and implements
governor's `Clock` and `Reference` over that captured value. Every clause therefore uses the same
physical-clock coordinate. The engine returns a deadline; its caller owns `time::sleep_until` and
retry. It reads no UTC clock and uses no governor timer, default clock, keyed store or jitter.
Its relative GCRA store translates the captured epoch offset into remaining nanoseconds before
calling governor and translates the result back afterwards. Quotas bound a burst horizon to
`u64::MAX / 2`, so governor's intermediate sum of two horizons fits its nanosecond representation.
The replenishment interval rounds up to whole nanoseconds, preserving the requested rate ceiling.

This adapter adds no primitive. Ordinary and Turmoil admissions read the boundary's corresponding
clock. Shuttle's `Instant::now` remains a real clock read, so its keyed-store check injects fixed
offsets and checks synchronization independently of elapsed time. The Loom model exercises only
the actual selected atomic cell, without reading a clock. Relative generations and their UTC
conversions take explicit anchors and perform no clock reads. The public engine scenarios test
elapsed waits on the ordinary boundary timer; they do not qualify a cluster or host integration.

### Authentication clock adapter

The node's failed-name admission owner samples the selected monotonic instant under its map
guard. It gives governor a snapshot clock at zero and the bucket's remaining arrival mark,
then reanchors the complete updated mark at that selected instant. The per-second quota bounds
the remaining mark by one burst, so the conversion does not depend on node uptime. Its exclusive
state-store cell uses no backend clock or atomic store, and quota waits use boundary timers after
the map guard ends. This adds no primitive or mode selection.

The authentication owner's paused-clock tests qualify elapsed refill and concurrent refusal
ordering. Its `authentication-quota-clock` property compares every decision, exact wait and complete
arrival mark with a persistent governor limiter. Public authentication scenarios qualify the real
transport waits separately; these asynchronous mutex and timer paths are untracked by Deloxide.

### Executor and clock permissions

The boundary supplies mechanisms and decides no policy. `net` never decides what a name means: a
node resolves through its own resolver in `nervix-dns`, no mode but Turmoil's offers a lookup, and
the boundary check rejects `tokio::net::lookup_host` and the `ToSocketAddrs` traits, which resolve
through the operating system. `time` grants no clock permission: actual UTC and physical deadlines
keep the owners `scripts/check_clock_boundaries.py` declares, and a logical deadline stays in the
domain clock's coordinate, as [Domain Clock](./domain-clock.md) describes. The executor's blocking
dispatch owns `task::spawn_cpu` and `task::spawn_blocking_on`. A standalone executor uses the
caller's blocking pool, so that runtime accounts for active work when advancing a paused clock.
`task::block_in_place` blocks the runtime worker thread that calls it. Work a node runs off its async
workers goes through the executor. Other owners of `task::spawn_blocking` or `task::block_in_place`
declare the mechanism, its owner and its bounds for their source file in
`crates/primitives/blocking-permissions.toml`. That permission records why the owner stays outside
the executor. See [Blocking work outside the executor](#blocking-work-outside-the-executor).
`pause`, `advance` and `resume` exist only with the `test-util` capability, which ordinary
tests of elapsed-time behavior enable and no production graph has, because a clock that can be
paused is checked on every read.

A watch receiver's `mark_unchanged` marks its current version seen without borrowing the value,
publishing a change or changing another receiver. The Shuttle adapter takes a scheduling point
before reading that version, matching the registration it observes. Shared native/Shuttle
conformance exercises it while the value's write guard is held, its next send and channel closure;
the paired race checks expose marking after a predicate read as a lost wake and keep marking before
the read sound. Ordinary builds still re-export Tokio's operation directly.

The clock-attachment Shuttle checks have at most two explicitly permitted modeled participants,
an observer and replacement handler, or two competing attachment handlers. They race finite
attachment, availability observation and authority-stop operations,
join before each execution ends and explore at most 1,000 depth-first schedules under the model
runner's step and wall bounds. Its production owner uses the boundary's watch and cancellation
primitives; the permission adds no product thread or executor bypass.

The executor admits decoded materialized snapshots into `state_read` and optional retained
generator source views into `state_read_cache`. Each pool derives its capacity from the node's
memory. A snapshot reserves its complete retained
charge in the cache before returning its active-read charges. When that immediate reservation
finds no room, the generator keeps only the current uncached read and its `state_read` admission
through evaluation and dispatch. Neither active nor retained source views occupy the room in Data
that their evaluation, IPC encoding and remote acknowledgement storage need to finish.
Retention adds no wait, worker pool or execution-mode backend.

A live WASM guest's linear memory and table are charged to `state_read` too, for as long as the
guest lives. Its charge follows the sizes Wasmtime reports, from the initial ones at instantiation to
each growth, which is charged before Wasmtime performs it. A growth the class has no room for waits
inside the guest's call while the guest keeps what it holds: the guest cannot finish without the
memory, and a callback has made nothing visible before it returns. A guest the whole class could
never hold is refused at once. A guest created only to be discarded draws its memory from a share
instead (`Executor::reserve_allowance`), which it takes again, larger, when the guest outgrows it.
A state inspection's render takes its share before its data-path permit. The guest an ownership move
or forced recovery restores to prove a copy takes its share before it reads the copy into restore
metadata, the order every operation takes those two classes in. See
[Guest Memory On A Node](./wasm-processor-guests.md#guest-memory-on-a-node).

A snapshot decoder already holds its encoded input under bulk admission, so it never queues for its
scratch behind that input. It draws the scratch from its owner's share of the class: within a share
a charge never waits, and one the share has no room for fails at once with the share the owner
needs, so the owner gives everything back, the input included, and reads again within that share,
waited for while it holds nothing. Metadata and Arrow sections follow the same rule; framing reads
release their charges before reading the next frame.

Stream request envelopes, snapshot staging writes and captured checkpoint conversion take additional
allocations from their operation's share while their input remains charged, in the same way: an
allocation the share has no room for fails at once with the share the operation needs, and the
operation releases its retained work and runs again within it. Consensus storage takes separate Commands and Bulk turns before charging a
working set, and returns the bytes before the turn, so storage waiters do not reserve the room
the class's other operations need to complete.

The runtime attributes build the selected runtime through a crate path fixed to the boundary: Tokio's
attribute builds whatever runtime its crate path names, and an attribute that named `tokio` at the
call site would construct whichever crate a package happened to call `tokio`. Shuttle's own test
attribute finds its runtime by reading the calling package's manifest for a dependency of a fixed
name, so the boundary does not use it; in a Shuttle build a test attribute builds Shuttle's runtime,
which runs only inside a Shuttle execution.

Every async loop whose body performs async work calls `nervix_primitives::task::consume_budget`
once per iteration near its beginning. The selected scheduler owns that yield opportunity;
callers do not add their own backend choice. `nervix_primitives::task::unconstrained` polls a
future outside the cooperative budget. Once a task has spent its budget, Tokio's channels and
timers read as not ready even when their value has arrived. An owner that must learn what has
already arrived, without waiting for anything, reads through it: the confirmation window settles
every answer its broker gave before a publish failed this way. A future polled outside the budget
is never made to yield, so its owner bounds how much it polls. Shuttle keeps no cooperative budget,
and there `unconstrained` only forwards the poll. `std::time::Duration` remains a value in every
mode.

`nervix_primitives::task::within_budget` is the opposite, for a task that polls many futures at
once, as one that owns a `FuturesUnordered` does. A Tokio primitive polled without budget does not
wake its future at once, so the set goes on polling every other ready future, each in vain, before
it lets the task yield. A turn then costs as many polls as the set has futures, and with thousands
of them, finishing all costs the square of their number. A future within the budget is not polled
once the budget is spent. It wakes itself instead, which ends the turn after a few of them. This is
an operation of the boundary's own and no wrapper around one it re-exports: only the future handed
to it pays for it, with one check of the budget for each poll and no allocation.
The bounded executor still owns job admission, semaphore isolation, memory charges and cooperative
cancellation; choosing a task primitive grants none of those permissions by itself.

## Unmodeled Primitives

A modeled primitive exists only inside a run of its model. Using one outside that run is a test
configuration failure the backend reports, and nothing falls back to a real primitive. A real
primitive that must stay outside every model is reached through the unmodeled path, and each use
needs a permission in `crates/primitives/unmodeled-permissions.toml` that names the file, the items
by their paths below `unmodeled`, the owner, why a real primitive is required, and what that leaves
unverified:

| Owner | Why the primitive is real | What stays outside every check |
| --- | --- | --- |
| The Shuttle and Loom runners of `nervix-model-harness` | Their statistics span every model execution they start and are read after the last one | Nothing a check claims; they are runner bookkeeping |
| The WASM runtime's epoch driver and guest-callback time | The epoch driver is an operating-system thread no model runs, which sleeps for real and is stopped by a flag; a guest callback reads its domain time from Tokio's task-local storage, which no model isolates | When the epoch thread observes shutdown, and a callback's time scope, which Shuttle tasks would share while polled |
| The C binding's session | The binding owns the runtime its host's threads enter and shuts it down in the background, which is its contract with the host and which Shuttle's runtime does not provide | Everything the binding runs; the Rust client it drives has its own checks |
| The cluster membership transport and its native watch fixtures | Chitchat hands out Tokio's own lock and watch receiver and runs on Tokio's runtime, so the transport tasks it drives wait, sleep and select on Tokio's primitives; native watcher fixtures construct that same external receiver type | Cluster membership gossip; the native watch assertions are not model-checking evidence |
| Process-wide one-time state: the SIMD instruction level, the checked interconnect and maintained JWS providers in `nervix-crypto`, the production licensing trust bundle, the ONNX Runtime environment, and the test and benchmark schema and certificate fixtures | Initialized once per process and read by every later model execution in it; ONNX Runtime allows a process one environment, which a node's startup loads once, its failure included, and every node and model inspection in the process then reads without loading the library again | Detection, installation, parsing, environment creation and fixture construction |
| The browser console: its executor installation, and the `futures` channel, `select!` and abort handles its tasks use on the browser's event loop | The browser target runs in no execution mode and has no native capability, so the console takes those families from the `futures` crate, which a native build takes from Tokio | Everything the console runs |
| The VM benchmarks' allocation probe | A global allocator counts allocations made on every thread | Nothing; the benchmark claims nothing about synchronization |
| The server's test allocator | A global allocator runs on every thread of a test binary, inside and outside model executions, and keeps each thread's live bytes and their high-water mark in the standard library's thread-local storage | Nothing a check claims; only allocation tests read the high-water mark |
| The application unit-test fixtures | Test databases and node ports must differ across every unit test the process runs in parallel, so their identities outlive each test | Nothing a check claims; no model builds the fixtures |
| The records of the relay gate, entity gate, emitter record-write, durability barrier, WASM checkpoint, ingestor host-loop, stream-slot, retained-archive and client ingestor Shuttle checks | A record changes in the same scheduling step as the operation it records, so recording adds no scheduling point | Nothing the owner does: records observe and never synchronize, and the owners' own primitives are modeled |
| The Turmoil runner's real-time bound and the scenario driver's attempt deadline | A run's bound must expire even when a host blocks the scheduler thread and simulated time stops advancing, and the driver kills an attempt process that outlived its bound; both read the operating system's monotonic clock | Nothing a scenario claims: they decide only when a run fails, never how a simulated request proceeds |
| The integration-test harness's port pool and the benchmark driver | They reserve free ports from the operating system for real node processes and containers, synchronously and before anything binds them, with the standard library's blocking listener | Nothing a check claims; the ports carry the traffic of real processes |

A real primitive never carries the protocol under test, chooses its branches, supplies its wakeups
or establishes an ordering an assertion relies on. A permission covers one Rust file the boundary
governs and lists real items of the unmodeled path; a permission for a directory, a glob, a file
outside the governed sources, or an item the path does not have is rejected, and so is a permission
or a listed item nothing uses.

A selected atomic belongs to the model execution that constructs it, so it never lives in a
`static`. A static is constructed once per process and would carry its state from one execution into
the next, and Loom's atomics have no const constructor, so a crate that declares one does not build
with Loom at all. Process-wide state lives on the owner whose lifetime it has instead: a node's
session service owns the draws its subscriptions sample with, and a node's Raft network owns the
identities of the snapshot transfers it sends. A count a unit test reads is kept per thread, and
state that must outlive every test and model is a real atomic under a permission, which may live in
a `static`.

The rule binds the boundary itself. The boundary names every backend, so the import rules do not
read its sources, but a `static` it declares holds only real atomics, named through
`crate::unmodeled::sync::atomic` or the standard library, and the state it builds lazily for the
life of the process is real too. The deadlock detector's process-wide state is that kind: whether
this process claimed its installation, whether order checking is on, and the order history its
registry keeps are real atomics. One mechanism the detector reaches is shared rather than owned: its
report queue is the `ReportHandoff` that Shuttle checks, whose refusal counter must stay a selected
atomic for the check to explore it. The detector holds that queue in a `static` only in a `deloxide`
build, which selects the standard library's atomics and compiles no model, so no model execution
ever constructs or outlives it.

## Authored Source And Manifest Scope

`just validate-primitive-boundary` rejects every other path to a governed family however it is
spelled: a direct, renamed, grouped or glob import, a fully qualified path, an attribute, a renamed
crate, an imported `sync`, `time` or `net` module, or a path in a macro body or an inactive `cfg`
branch. That covers shared ownership through `triomphe` or the standard library's `sync`, the
`futures` crates' channels, locks, executors, waker registration, `select!` and abort handles,
Tokio's `time` and `net` modules, Turmoil's `net`, Deloxide's locks and detector, and the standard
library's `Instant` and sockets. Each rejection names the approved path; `tokio::net::lookup_host` and the `ToSocketAddrs` traits
name the node's resolver instead. It also rejects an unmodeled use without its permission, a stale
or misplaced permission, a dependency on a library whose family the boundary selects from any
package but the boundary, a manifest entry that renames a governed crate, `task::spawn_cpu` in
any file but the executor's blocking dispatch, `task::spawn_blocking` in any file but that dispatch and
the owners a blocking permission declares, `task::block_in_place` in any file but the owners a
blocking permission declares, and a blocking permission that lists an item its file no longer
names. The source and manifest rules read every tracked file and every new file Git does not
ignore, whether or not the workspace lists its package: the isolated analysis workspace under
`tools/nervix-lint`, with its driver, fixtures and fixture macros, is authored source like any
crate. What a build wrote is not: Cargo tags each build directory it creates with a `CACHEDIR.TAG`,
and the check reads nothing below a tagged directory, wherever it is nested. Turmoil is a runner as
well as the network the boundary selects, so beside the boundary, a package whose harness drives a
simulation may depend on it, only as an optional dependency its own `turmoil` feature enables.
Deloxide is the boundary's alone: no other package depends on it, and the boundary depends on it only
optionally, so no ordinary graph contains it.

An execution mode is a feature of the boundary, never a global cfg: `--cfg loom` would reach every
crate of a build, and Tokio and other dependencies read the same names. The check rejects a bare
`loom`, `shuttle`, `turmoil` or `deloxide` in a `cfg` predicate, and `--cfg` with any of those
names in any `justfile` recipe, Cargo configuration, workflow or build script. Tokio's
unstable runtime controls belong to the Turmoil build: the check rejects `--cfg tokio_unstable` in
any `justfile` recipe but a Turmoil one, and in Cargo configuration, a workflow or a build script.

The analysis cfg of the [source contracts](./data-plane-concurrency.md#source-contracts), `nervix_lint`, is tooling only and
selects nothing. Only the analysis driver sets it, for the crates it analyzes, and the analysis must
read the code a product build compiles. The check rejects `--cfg nervix_lint` in any `justfile`
recipe, Cargo configuration, workflow or build script, a `cfg` or `cfg!` predicate that names it,
and a `cfg_attr` under it that holds anything but `nervix::` contracts and lint levels, such as a
`path`, a `derive` or a nested `cfg`. An annotation hides nothing from the other rules: a governed
path is rejected in the code an annotation gates as it is anywhere else.

The check rejects a `static`, including one a `thread_local!` declares, whose declared type names a
selected atomic, directly or through a wrapper, an array, a reference, a module path or a local type
alias, and a `static` or `const` initializer, `const fn` or `const` block that constructs one. It
applies this rule, and only this one, to the boundary's own sources as well, where
`crate::sync::atomic` names a selected atomic and `crate::unmodeled::sync::atomic` and the standard
library's and `core`'s atomics name real ones. It reads declared types and constructions, so a
struct holding an atomic that a static builds lazily is left to review.

Guest code is outside the source rules: the WASM guest SDK and every guest library built on it are
compiled into a user's WASM guest, a single-threaded program in the host's sandbox where no mode
exists and no Nervix process runs, and a user's guest takes Arrow's standard references without the
boundary. The rules still read their manifests. Tokio's I/O traits, filesystem, process and signal
modules are real in every mode, and so are the pure polling combinators of Tokio, `pin!` and
`join!`, and of the `futures` crates, which poll futures without synchronizing anything of their
own. The browser's event loop, its executor reached through `wasm-bindgen-futures` and Leptos and
its timers through `web-sys`, exists only in a target no mode runs. The cells of `std::cell` are
confined to one thread. None of these is a family the boundary selects.

## Builds, Modes And Product Binaries

Each mode is its own build invocation, with explicit features, because Cargo unifies the features of
one invocation:

| Mode | Lint | Tests | Coverage |
| --- | --- | --- | --- |
| Ordinary | `just lint`: every package in ordinary mode, the server, the client, the formatter, the browser console and the wire crate for the browser | `just test`, `just test-primitives-ordinary` | `just test-coverage`; ordinary extras and `test-primitives-ordinary` through `just coverage-native-extras` |
| Shuttle | `just cargo-clippy-shuttle`: every Shuttle library, and each package `just test-shuttle` explores in test mode, where its checks are compiled | `just test-shuttle [filter]`, `just test-shuttle-replay-check`, `just test-primitives-shuttle` | `just coverage-native-extras test-shuttle test-primitives-shuttle`; `just coverage-shuttle <output> [filter]` |
| Loom | `just cargo-clippy-loom` | `just test-loom [filter]`, `just test-loom-qualification`, `just test-primitives-loom` | `just coverage-native-extras test-loom test-primitives-loom`; `just coverage-loom <output> [filter]` |
| Turmoil | The Turmoil targets of `just cargo-clippy` | `just test-turmoil`, `just test-turmoil-replay-check`, `just test-primitives-turmoil` | The canonical suite through `just coverage-native-extras test-turmoil`, with separate CI artifacts and advisory Turmoil patch feedback; `just coverage-turmoil <output>` copies a complete report; native conformance through `just coverage-native-extras test-primitives-turmoil` |
| Deloxide | `just cargo-clippy-deloxide`: every diagnostic selection of the boundary, reporting owner, paced driver and server, including probes and scenarios | `just test-deloxide`, `just test-deloxide-order`, `just test-deloxide-stress`, `just test-deloxide-stress-restore`, `just test-primitives-deloxide` and diagnostic compile checks in `just test-primitives-compile` | Native conformance through `just coverage-native-extras test-primitives-deloxide`; `just coverage-deadlock` collects the `test-deadlock-evidence-order` and ordinary `test-deadlock-report` producers in separate builds with canonical completion records and separately flagged diagnostic-evidence coverage; full diagnostic workloads retain separate evidence |

Model coverage uses the canonical inventories and runners, including per-test process isolation,
Shuttle random/PCT exploration and nondeterminism checking, and Loom InvariantIds and exhaustive
completion. `models.json` retains discovered/selected/executed/completed counts and exact check
identities; the coverage collector requires matching complete evidence before exporting LCOV.
Loom weakening qualification runs independently outside instrumentation. Coverage bookkeeping
runs in the command processes and supplies no ordering, wakeups or branches inside a model.
The per-mode build directories and fresh attempt directories prevent one mode from replacing
another's executable or counters. Native source-line execution complements each model's claim;
it does not broaden the ordering or interleaving guarantee. Mode reports remain separate from
ordinary coverage and its advisory CRAP report. The
[full workspace union](./coverage-reports.md#the-full-workspace-union) adds them to the ordinary
report with their mode attribution, and accepts a Shuttle or Loom collection only with complete,
unfiltered `models.json` evidence. See
[native extra coverage](./coverage-reports.md#native-collection) for collection, artifacts,
filtering and replay commands.

The integrated ordinary cost probe is `just bench-primitives`. It measures the boundary's atomic
access, `ArcSwap` publication, an uncontended blocking mutex, and shared-reference clone/drop
without a model or diagnostic build's scheduling points. The production relay and admitted-work
benches measure their owners, and `just bench-task-handles`
retains timing and allocation samples. Compare uninstrumented builds on one host with the same
profile and load; a model run or coverage build cannot serve as a throughput baseline. The
[integrated qualification procedure](developing-nervix.md#integrated-primitive-qualification)
keeps those measurements beside revision-bound model and external fault evidence.

`just validate-execution-mode-dependencies` resolves the normal dependency graph of the workspace
and of every package on its own, the way a consumer builds it, with default features and without
them, and rejects Loom, Shuttle, a Shuttle wrapper, Turmoil or Deloxide in any of them, and an
execution mode, the diagnostic one included, or the `test-util` capability enabled on the boundary. It also keeps the portable graphs portable:
the vocabulary crate, and the browser console and the wire crate for the browser's target, contain
no async runtime or network library and never enable the boundary's `native` capability.
`just validate-execution-mode-conflicts` requires the combined-mode diagnostic, including for modes
two dependencies select separately, the boundary's own diagnostic for a mode or the native
capability requested for the browser's target and for the diagnostic mode requested without the
native capability it tracks, and the product-binary diagnostics.

A build that selects a modeled mode is a test artifact. Every binary Nervix ships, the server, the
CLI and the Plexus formatter, declares itself with `nervix_primitives::product_binary!`, which fails to
compile in a build that selects `loom`, `shuttle` or `turmoil` and names the binary and the mode, so
no modeled binary can be built, let alone published. A `deloxide` build is a diagnostic artifact
instead, which runs but is never released: it compiles only a binary that declares a diagnostic form,
`product_binary!("nervix-server", diagnostic)`, and such a binary installs the deadlock detector at
start-up. The server is the one binary that declares it; the CLI and the formatter fail to compile in
that build, naming themselves. `just validate-primitive-boundary` requires the declaration, in either
form, in the crate root of every binary the release image's build compiles, and the release image
builds the ordinary server.

## Where CPU Work Runs

No CPU work has priority over other CPU work: control work shares the CPUs with everything else, and each operation runs its CPU work in the form chosen for that operation:

| Form | Where it runs | What runs this way |
| --- | --- | --- |
| Inline (`CpuForm::Inline`) | In its caller's poll, on the async worker that runs it | Small, bounded work: control messages, acknowledgements, hellos and answers, loading the cluster signer from its stored key, and small fixed encodes such as a snapshot header |
| Cooperative | On the async worker that owns it, in bounded units with a yield between them | Loops over records, rows, keys or chunks: checkpoint-transfer BLAKE3 digests, state-inspection page digests and their checks, window checkpoint section copies, materialized resident-container copies, the open-relay record check, restore branch-key conversion, regrouping and branch-key validation, listener body growth copies, the `DESCRIBE INFERENCER` route scan, the walk of a state read over a unit's branches and the census of a relay's moving keys |
| Behind the data-path semaphore (`CpuForm::Behind(CpuSemaphore::DataPath)`) | On a protected blocking thread, once granted a data-path permit | Data-plane and interconnect work that cannot yield, listed below |
| Behind the control semaphore (`CpuForm::Behind(CpuSemaphore::Control)`) | On a protected blocking thread, once granted a control permit | Heavy control-plane work that cannot yield, listed below |
| Behind the password semaphore | On a protected blocking thread, once granted a password permit | Password hashing and verification |
| Plain blocking (`Executor::run_blocking` over `task::spawn_blocking`, no permit) | On the runtime's shared blocking threads | Probes that use little CPU and may never return: node detection's CPU-model and GPU probes and its ONNX Runtime probe, which loads the library every node needs; operator file reads; and, only while a shared thread is free (`Executor::run_blocking_if_free`), the operating system's memory figures of a node's memory reading |

Connector-related blocking calls take the node's connector semaphore, and the consensus store keeps
its writes ordered on one lane of its own, as
[Blocking work outside the executor](#blocking-work-outside-the-executor) describes.

An async worker runs at most 0.1 ms between two yields, Tokio's guidance for the time a task may
run before it lets the others on its worker run. Work runs inline only when its largest input takes
well under that bound. Cooperative work keeps each unit under it: a unit of byte work, such as
hashing or copying one chunk of a payload, takes at most `COOPERATIVE_UNIT_BYTES` (64 KiB), and a
unit of a loop over small items, each of which checks, moves or inserts one small value in about
0.1 µs or less, takes at most `COOPERATIVE_UNIT_ITEMS` (1,024 items). The owner ends each unit with
`yield_unit`, or counts its items with `CooperativeUnits`, which yields after every 1,024 of them. A
loop that goes through the bytes of its items, as one that digests keys does, counts those too, and
its unit ends after 64 KiB of them at the latest.

Work whose time follows the bytes it holds and which is usually small, such as decoding or encoding
one message, runs as `CpuForm::BySize(semaphore)`: inline while the job's charge is at most
`INLINE_JOB_BYTES` (64 KiB), the same bound as a cooperative unit of byte work, and behind the
semaphore above it. A job whose charge grows while it runs (`Executor::run_growing`), such as an
encoding that starts from a small first charge, stays within that bound while it runs inline:
growing past 64 KiB ends the inline attempt as short of room, and the job runs again behind the
semaphore under the larger charge. The bound comes from these measurements, taken on a shared 24-CPU
host at a load of about 22, with synthetic payloads and the workspace's library versions:

| Work | Size | Time |
| --- | --- | --- |
| Copying bytes | 64 KiB | 0.6 µs |
| BLAKE3 digest | 64 KiB | 7 µs |
| SHA-256 digest | 64 KiB | 26 µs |
| rkyv encode / decode, payload-heavy message | 64 KiB | 1.6 µs / 2.8 µs |
| rkyv encode / decode, many small records | 64 KiB | 10 µs / 26 µs (45 µs at the 99th percentile) |
| rkyv encode / decode, payload-heavy message | 2 MiB | 33 µs / 64 µs |
| rkyv encode / decode, many small records | 1 MiB | 0.16 ms / 0.44 ms (0.8 ms at the 99th percentile) |
| rkyv encode / decode, many small records | 2 MiB | 0.32 ms / 0.89 ms |
| Arrow IPC encode / decode | 1 MiB | 52 µs / 53 µs |
| Arrow IPC encode / decode | 8.5 MiB | 1.7 ms / 0.8 ms |
| One Tokio yield | | about 30 ns |
| Handing a job to a blocking thread and back | | 4.4 µs median, up to 0.5 ms under load |

64 KiB of the densest shape measured, many small records, decodes in about 26 µs, and every other
64 KiB unit takes less, so inline jobs and cooperative units stay well under 0.1 ms. A message of
1 MiB or more of small records takes several times the bound and runs behind its semaphore. Work
below 64 KiB is too small to repay a hand-over to a blocking thread, which takes 4.4 µs at the
median and up to 0.5 ms under load, while a yield costs almost nothing beside a unit.

Data-plane work that cannot yield runs behind the data-path semaphore. Interconnect encoding and
decoding runs as `BySize(DataPath)`, inline up to 64 KiB and behind the data-path semaphore above
it, for every pool, management, commands, replication, relay and bulk alike; only a state
inspection's page stream takes the control semaphore instead. So do Arrow relay bodies and
snapshot sections outside an inspection page, Kafka start capture and decoding, materialized checkpoint reading and snapshot
decoding, ingest-group branch preparation and an inferencer's initial `STATE` tensors. Always behind
the data-path semaphore run client batch decoding, inferencer session loads and state snapshots,
Kafka offset transfer, ingestor unit layouts, the window `COLLECT` gather, materialized snapshot seal
identities, VM programs over batches above the inline row limit, Iceberg file division, and
operator code: UDF calls, JAQ transformations, the JAQ programs an HTTP request's `ON RESPONSE` arms
[run on an answer's body](./emitters.md#http-response-bodies), inferencer model runs and WASM guests.

Heavy control-plane work that cannot yield runs behind the control semaphore: compiling a UDF, a
WASM module or a protobuf descriptor and inspecting an ONNX model for a statement (model validation
and resources), licensing decision verification, generating a cluster identity or rotation key and
signing a document with it (ML-DSA-65), restore archive parsing and planning and the restore
conversions of deduplicator, window and materialized state, backup section conversions and captures,
the gathering of a state-inspection page's columns, the scans behind the counts of a `DESCRIBE`, the
frames of a state read's reply, session events larger than `INLINE_JOB_BYTES`, which run as
`BySize(Control)`, a state-inspection page stream's descriptor and Arrow bodies, encoded by the
owner and decoded by the reader as `BySize(Control)`, so a page never waits behind the data work
whose state it reads, and the inspection of a stored artifact's mapped staging. Two steps of a state
inspection run inline for up to 1,024 items and behind this semaphore above that
(`CpuForm::for_items`): putting the pages of moving keys into one order, and counting the rows a
branch of a reorderer or correlator holds. Its one default permit keeps compiles from piling up on
the node's CPUs. Consensus traffic and every interconnect exchange other than an inspection page
never take a control permit, so they never queue behind a compile, and a statement never waits
behind operator code, which holds data-path permits.

## Blocking Work Outside The Executor

A node runs its variable-size encoding, decoding, validation, hashing, compilation, program
execution and synchronous filesystem or database work through the bounded executor, which charges
each job's memory and gives it the cancellation it checks between its bounded units. Work that
cannot yield runs in the form [Where CPU work runs](#where-cpu-work-runs) gives it
(`Executor::run`, or `Executor::run_behind` for a job always behind a semaphore). Operator-supplied
code the node cannot bound, a Roto UDF call, a JAQ transformation or response-arm program, an
inferencer's model run or the scratch WASM guest a state inspection renders a branch's newest save
on, runs behind the data-path semaphore (`CpuSemaphore::DataPath`). It has one permit for each CPU by default, so a graph of such
work can use the whole machine, and a program that never returns holds only the permit it took.
Password hashing and verification run behind the password semaphore, which has one permit by
default and its own memory budget, so anyone who can reach a listener spends only those, and
neither data-path nor control work holding every one of its permits delays a login. Heavy
control-plane work runs behind the control semaphore (`CpuSemaphore::Control`), which has one permit
by default. A job behind a semaphore waits for a permit holding no thread, in the order the jobs
asked, and once granted one it runs on the node's protected blocking threads and gives the permit
back before its caller hears the outcome. A PBKDF2-HMAC-SHA-512 password operation charges its 64-byte verifier buffer; the
Credentials memory class also carries mounted NATS credentials files and has a separate 19 MiB
capacity. The executor's dispatch is the built-in owner of the runtime's blocking pool. No file owns
`task::block_in_place`, which blocks the runtime worker thread that calls it.

One node-wide FIFO semaphore admits blocking connector calls before they use a blocking thread.
Kafka metadata, watermarks, timestamp queries, seeks, assignments, consumer-group commits and
destruction of native clients take permits. A call can outlive the caller's wait and keeps its
permit until the native work returns. Ordinary filesystem and database calls use the same I/O
threads directly, with space left when the connector permits are full. Every permit of the three
CPU semaphores and ordered consensus I/O have protected blocking threads within the node's derived
total. Node detection's probes and operator file reads run on the same shared threads with plain
`task::spawn_blocking` and no permit: they use little CPU, and a probe that never returns holds only
its own thread.

`Executor::run_blocking_if_free` runs such a job only while a shared thread is free, and answers at
once that it did not run while none is. Work that only observes the node uses it, so an inspection or
a scrape never waits behind calls that may be stuck: a [memory reading](sizing.md#how-much-room-a-server-has)
reads the operating system's figures this way and gives a reason in their place when every thread is
taken. The executor counts the jobs it has handed to the shared threads and compares that count with
their number. The count orders nothing and holds no place: another job can take the last free thread
between the comparison and the hand-over, and the job then waits for a thread as any other does.

NATS authentication reads its immutable mounted credentials file through ordinary blocking I/O.
Ingestor composition and the emitter host supply the actual node executor. The file's length is
charged to credentials memory before its bytes are allocated, and the charge stays until the
zeroizing temporary buffer is cleared. Admission, worker and cancellation failures retain typed
initialization outcomes; a refusal that read no credential is not an authentication rejection.

Everything else that blocks a thread is a declared owner in
`crates/primitives/blocking-permissions.toml`, which names the file, the blocking items the owner
names there by their paths below `nervix_primitives`, the owner, why it stays outside the executor,
and what bounds its work instead. A permission declares its file for exactly the items it lists, so
a file whose owners block in different ways, such as the CLI's, has a permission for each:

| Owner | Blocks through | Why it stays outside the executor | What bounds it |
| --- | --- | --- | --- |
| The resolver's configuration load and reload in `nervix-dns` | `task::spawn_blocking` | The Rust client and the CLI build the same resolver without an executor, and a node reads it through the same function in its startup preflight and in each [file reload](./node-file-reload.md) | Two small files, read once for each resolver built and once for each file reload a node serves; a node builds one when it starts and serves one reload at a time |
| The Rust client's backup download and restore upload, and the CLI's event printer | `task::spawn_blocking` | A client tool is not a node and has no executor | One rename of a written archive, one sequential read of an archive, and one printer thread for the life of the command |
| The CLI's completion prompt | `task::block_in_place` | A client tool is not a node and has no executor; its line editor asks for completions synchronously on the thread that runs the CLI's main task, so the prompt waits there for the completion while the runtime's workers keep the session running | One completion at a time, only while the operator waits at the prompt; each page of suggestions ends by the client's retry deadline, and a repeated continuation ends the completion |
| The benchmark driver and the scenario harness | `task::spawn_blocking` | A harness is not a node; it waits on brokers, databases, probe threads and the C binding from its own process | Each call's own timeout, or the probe or thread it joins |
| The architecture audit's local Git provenance reads | `thread::scope` | The standalone tooling process has no node executor; independent blame and line-history reads retain their bounded parallelism | At most eight scoped workers and eight Git children per finite read group; each input is read once, the dispatch lock is released before I/O, and every worker joins before return |

The boundary check rejects either item in a file no permission lists it for, and a listed item its
file no longer names.

## Data Admission

Work in motion does not reserve in a memory class. It reserves in the node's total of the memory its
graphs hold (`HeldMemory`), by its kind (`DataKind`), and Data is the limit on that total
([Execution Capabilities](node-settings.md#execution-capabilities) sizes it). There are no pools:
one total, and extras that let some kinds of request go past Data.

| Kind | What it reserves for | How far it may take the total | When it is served |
| --- | --- | --- | --- |
| Source | What a source brings in: the decoding of an ingestor's read, an endpoint's request input, a client producer's credit, a generator's output, a lookup's file | Data | Last |
| Arriving | A batch arriving from another node: a receiver's relay grant and the read of its grant request | Data | After accepted work |
| Completion | Finishing work the node accepted: programs, models, guests, windows, ingest groups, the decoding of a received body, of an endpoint request's body and of a client producer's batch | Data and the Data Completion Extra | First |
| Transfer | Transfers between nodes on either node: encoding a batch to send, the interconnect's relay frames, acknowledgement watches and record storage, a cancellation's fence | Data and the Transfer Extra | First |
| Emitting | Sends to external systems: an emitter's encoding | Data and the Emitting Extra | First |
| Quiesce | Work a quiesce does itself | Data and the Quiesce Extra | First |

A request names its size and is granted whole, or waits holding nothing; a request larger than
everything its kind may use is refused at once (`AdmissionError::ExceedsBudget`). Freed memory goes
to accepted work first, then to arriving batches, then to sources, and each kind's requests are
served in the order they asked. A request of one accepted kind whose extra has no room does not hold
back another accepted kind, and while any accepted work waits, nothing without an extra is served.
`try_reserve` and `Reservation::try_grow_to` never overtake a waiting request.

Input is admitted once, as new work from a source, at the point where it waits holding nothing:
before an endpoint reads a request's body, before a client producer's credit is granted, and, for
an ingestor, when it decodes what it read, which holds the ingestor back from reading more. Work
that then follows on input whose room is already held, the decoding of a request's body or of a
credited batch, is accepted work, so it never waits behind sources while that room is held.

A reservation keeps how many of its bytes its extra let it take past Data, and gives exactly those
back to that extra when it ends or narrows. Whenever memory frees and the extras' use adds up to more
than the total holds above Data, the use leaks back into Data, the extra taken first first, and a
reservation whose bytes already leaked gives them back from that leak. Bytes that join the total
without a reservation, such as a batch kept after the step that made it, count against Data and
against no extra: they hold back sources and arriving batches and leave every extra's room to the
work that drains them.

While a quiesce holds a unit, the unit's accepted work may go on into the Quiesce Extra once its own
extra is full, so a pause completes on a node whose Data is stalled. Every unit's quiesce counters
carry a quiesce scope (`QuiesceScope`), engaged by an entity gate operation for its domain from its
engagement until its hold ends, by a domain's stop drain until its teardown ends, by a node's local
drain, and by each force flush a unit owes. A processor branch, an ingestor route, an emitter, a
reingestor and a generator run their work through `Executor::within_quiesce_scope` with their unit's
scope, and so do their deliveries to another node: a producer's delivery to its relay's owner
encodes its body and stores its records through the producing unit's executor, and a relay owner's
delivery to the relay's consumers on other nodes through the relay unit's. An engagement serves
the waiting requests it lets through. An executor binds only a scope of its own node, so the scope
of an owner built without an executor lets nothing through.

A copy the WASM host makes of a guest buffer counts in the total. The input it hands the guest is a
Completion reservation, taken before the guest call and given back when the call returns. What the
host reads out of a guest after the call, an emitted envelope, a saved state, a state description
or an error reason, and the spill of a message larger than the guest's buffer count as held memory
without waiting, for as long as the copy lives: the guest has already produced them, so a wait
there would hold its call.

A request that fits within Data while nothing waits takes its bytes with one compare-and-swap on the
total. Everything else goes through one owner that keeps the extras' use and the waiting requests
under a lock, and a release takes that lock only while something waits or to give back room it took
past Data. A waiting request counts itself and then reads the total by read-modify-write before it
checks for room the last time, and a release takes its bytes off the total by read-modify-write and
then reads the count, so either the release serves the request or the request sees the release; an
engagement reads the count by read-modify-write after it marks its scope. The Loom models
`execution.data.release-meets-waiter` and `execution.data.engagement-meets-waiter` hold those two
claims, and the Shuttle checks of `data::shuttle_checks` explore a release, a hold's end and an
engagement racing a waiting request, and a withdrawal racing its grant.

## Executor Memory Admission

A memory class is backpressure too: every charge waits for room, requests included, and a charge
fails only when it is larger than its whole class, which no wait could hold. `try_reserve` serves an
optional extra that proceeds without its charge, such as a read cache that retains a snapshot only
when room is free, and its refusal is not counted as one.

Nothing waits for room while it holds part of the same class. A queued charge takes every byte its
class frees until it is satisfied, so a charge waiting behind room its own operation holds would
wait forever. Three tools keep every wait to a moment when the operation holds nothing of the class:

- An operation that knows its working set takes it as one charge and splits it
  (`Reservation::split`). A stored window's restore reads in place what the rows of its input and
  argument sections keep, and takes both as one state-read charge before it opens either section.
- An operation of several steps, each charging on its own, runs within an allowance
  (`Executor::within_allowance`): it waits once, while it holds nothing, for a share of the class,
  and draws every charge of that class from the share through the executor the allowance returns.
  Nothing waits within the share: a charge it has no room for fails at once with the `Shortfall`
  the whole operation needs, the most it held at once included, and the operation gives
  everything back and runs again within a share that large, and at least twice its last share up
  to the class, so an operation that grows one step at a time runs a few times rather than once per
  step. A charge drawn from an allowance keeps the share held for as long as it lives, and so does
  an executor drawn through it, such as one a mapped view or a reader keeps for its later reads.
- A synchronous job, which cannot wait at all, grows its charge without waiting (`BudgetedBuffer`,
  `Reservation::grow_to`). When its class has no room, it gives everything back and reports the
  charge it needs (`BudgetedBuffer::shortfall`, or the `Shortfall` attached to the growth refusal),
  and its owner runs it again under that charge, at least twice the last one
  (`Executor::run_growing`). An owner that goes on with more bytes of the class once its job has
  ended takes them in one charge with the job's (`Executor::run_growing_beside`): a relay delivery
  takes the room of its acknowledgement records together with that of the message it encodes. The
  kept bytes decide neither where the job runs nor how far it may grow inline. Such an owner may
  also name the largest charge it waits for. A larger one is granted at once or not at all, and the
  owner then asks for less work, as a relay delivery asks for fewer rows. Within an allowance the
  same refusal carries the share the operation needs. An owner that counts an operation's own growth
  apart from its charge uses `GrowingCharge`, so a retry under a larger charge does not count the
  same bytes twice.

A job whose only allocations are input that carries its own charge takes `Executor::charge_nothing`,
a charge of no bytes that is granted at once. A job whose memory its caller cannot charge up front,
such as a compilation whose library keeps the code it generates or a storage job that streams what
its caller already holds, takes the admission token instead (`Executor::reserve_admission`, one byte,
`ADMISSION_TOKEN_BYTES`): the least charge that still waits in its class's order, which a charge of
no bytes never does.

Work whose parts may together need more than a class holds finishes one part, and gives back the
room that part took, before the next part waits. A node that starts a materialized relay with
several units opens each unit's stored rows, builds the unit's state from them, which returns the
state-read memory they were opened in, and only then opens the next unit's. The relay still starts
whole: its units' states are published together once every one of them is built.

An operation that holds several classes takes them in one order: state-read and restore metadata
before bulk, and before a bulk stream's receive window (`BulkWindow`) and stream slot, which an open
stream holds until it ends. Two operations that took them in opposite orders could each hold what
the other waits for. So no operation waits for state-read or restore metadata room while it holds
bulk memory or an open bulk stream:

- An operation that knows what it keeps of the earlier classes takes it first. A transferred
  snapshot's install opens the copy the transfer left in its store, taking its state-read share
  before it charges any section it reads. A checkpoint fetch that decodes its copy at once admits the
  whole payload before it opens the stream, and a receive into the store admits the one chunk it
  holds before it opens its stream. The receive gives that chunk's share back with its last write,
  before its copy is synchronized or selected, which take a share of bulk memory of their own.
- An operation that keeps memory across steps that take classes of their own keeps it in the class
  it takes first. The description of a relay keeps the census of its moving keys in state-read
  memory, and admits it together with one share of that class for the steps that may need it
  (`Executor::allowance_of`), so no step waits for the class while the operation holds part of it.

An operation that keeps memory of a class for as long as it runs, and learns only on the way that a
step needs more of it, gives all of it back before it waits. A restore keeps its archive's
description in restore metadata and takes the keys of a keyspace it converts at once; when the class
has no room for them, it gives its description back with them, waits for both as one charge, and opens
its archive again. It holds that room only in the step that converts keys, until the last of them has
converted, because its other steps wait for imports and for the work of other nodes, which may need
the room.

A WASM guest's growth is the exception. The guest keeps its linear memory and table while a growth
waits for room, because they are the state it keeps between calls rather than a working set it could
give back and take again, and the call that grows cannot finish without the memory it asks for.
That call has made nothing visible before it returns, so its wait is a point of rest. When every
guest that holds the class waits to grow, nothing frees room until a branch ends; see
[Guest Memory On A Node](./wasm-processor-guests.md#guest-memory-on-a-node).

Work an operation waits for on another task, such as a processor's checkpoint a backup cut asks for,
runs before the operation takes its shares, so the operation never holds a share while that task
waits for room of its own.

## Executor Admission And Draining

`Executor::bulk_read_batch_bytes` derives a read batch from the immutable bulk quantum and pool
capacity, leaving room for a preceding charged batch. It reads no admission counters or semaphore
state. [Node Settings](node-settings.md#execution-capabilities) owns the sizing rule; the production
admission check covers defaults, a tuned quantum larger than a pool fraction, and an odd-byte pool.


The consensus store's single lane, `OrderedConsensusIo`, dispatches its jobs in admission order.
Its worker retains the same dispatch while a backlog remains. In a native node
`task::spawn_blocking_on` runs its callbacks on a protected thread while preserving the submitting
runtime's services. Shuttle uses its blocking pool to observe the lane. The Turmoil dispatch runs
the lane on its simulated host and yields between callbacks. Connector and ordinary I/O use
`task::spawn_blocking` through the executor. Its simulated implementation keeps synchronous file
completion in the scheduler step that did the work. The run's real-time wall bound applies to
that step.

A CPU semaphore admits its jobs the same way with no worker of its own. A job that finds a free
permit takes it at once; one that finds every permit held waits for one holding no thread, and the
permits go to the waiting jobs in the order they asked. A job granted a permit is dispatched once onto
the protected blocking threads, which hold a thread for every permit, and gives the permit back
before its caller hears the outcome, so an observer of the outcome sees the permit returned. Held
permits are backpressure and never a refusal, nothing bounds how many jobs wait, and the caller's own
limit bounds the wait; dropping the future gives up the job's place and returns its charge, and a
permit granted to a job its caller withdrew goes back to the semaphore. Unlike the consensus lane's
worker, which takes the job waiting for it itself, a freed permit is granted to the job that asked
first, and that job's task dispatches it when it next runs, so a job whose task is held up keeps its
granted permit until the task runs or withdraws it. Once a blocking thread starts the job, the job
owns its charge and its permit until it exits and observes the caller's cancellation between its
bounded units. Shuttle checks each semaphore over this owner: a job that
finds every permit held waits until one frees, however many already wait, and never misses a
release that races its first poll; a waiting job takes the freed permit ahead of a job that asks
after it; a withdrawn waiting job gives its place and its charge to the job after it, holding no
permit; a running job keeps its charge and permit until it exits; and every held permit of one
semaphore leaves the others running.

Held permits and a busy consensus lane are backpressure, never a refusal, requests included.
Client batch decoding, statement constants, subscription predicates, state inspection, an HTTP
endpoint body and the frames of a request one node sends another wait exactly as the unfolding of a
payload an ingestor handed over, relay and subscription carriage, the answer of an interconnect
request whose handler already ran, checkpoints and state captures, compilation for a committed
change, lifecycle steps and the consensus store's jobs do. Work that runs inline or cooperatively
waits for no permit at all. The caller's own limit bounds the wait (a statement's deadline, a
request's lifetime, a source's quiesce, shutdown), and dropping the future gives up its turn. A wait
ends in a refusal only once the executor admits no more work. VM execution still owns its form and
charge decisions.

On the consensus lane, submission, exact cancellation of a waiting job, selection and the
empty-to-idle transition share one lane-local mutex fence. Each acquisition performs one insert,
keyed removal or FIFO selection; callbacks, destruction, result delivery and notifications happen
outside it. A submitter either finds the active worker that will take its job or claims the free
worker itself, so submission racing the worker's exit cannot strand an admitted job. The worker
that finishes a job takes the next waiting job itself, retaining one blocking-pool dispatch until
nothing waits, so a freed worker never waits for an async wake-up to hand on its place; an idle
worker retains no blocking-pool thread.

[Traffic And Resource Isolation](./interconnect.md#traffic-and-resource-isolation) says, for each
interconnect protocol, which charges its frames take and what ends their waits.

An owner that must keep serving others while its own work waits submits that work through
`Executor::reporting_waits_to`, a handle on the same semaphores, budgets and allowances that admits
exactly as the node's handle does and also tells the owner's `CapacityWaits` while a submission
waits for capacity: a job that finds every permit of its semaphore held, which the semaphore also
counts among its waiting jobs, or a memory charge its class cannot grant yet. The wait ends when a
permit is granted to the job or the charge takes its room, or when its future is dropped. A job
that takes a free permit at once never counts, although a blocking thread still has to start it,
because every job passes through that however idle the node is. A processor task restores its
branches this way: it runs the restore alone while the restore makes progress, and answers its
commands as unrestored beside it only while `CapacityWaits` reports a wait, so a command never
overtakes an ordinary restore. The count is a watch value: an owner subscribes before it reads, so a
wait that begins or ends in between still wakes it, and Shuttle checks that the owner sees its job
begin and end waiting for a permit whichever of its watch and the job's wait comes first.

A job behind a semaphore can carry state its owner must keep (`Executor::run_behind_carrying`). The
job hands the state back with its outcome, and a job its caller withdraws before a blocking thread
takes it hands the state back, so the owner keeps it however long the job waits, and no thread is
held for the job meanwhile. Every inferencer moves its branch's native session into the job that
runs its model behind the data-path semaphore this way; dropping the wait leaves the session
installed and returns the charge. Shuttle checks a withdrawal racing the permit that frees to take
the job: either the job runs, taking its state with it, or its state is the owner's again. Only a
job a stopping runtime abandoned takes its state with it, and a job's panic ends the process
([Panics End The Process](./errors-and-diagnostics.md#panics-end-the-process)).

The storage submission adapter and each job's invocation carry explicit dispatch contracts for
the caller-owned synchronous callback. Its effects remain the caller's responsibility; the
executor's bounded contract covers admission and the transitions of its waiting jobs outside that
callback.

A caller withdrawing while its job still waits for the consensus lane removes that exact entry and
immediately returns its memory charge. Once the worker takes the job, the job owns its charge until
its callback exits and observes the caller's cancellation between bounded units. A detached storage
submission returns only after the worker has taken its job. A callback's panic ends the process
before its caller hears of it, so no caller receives a panic as a job failure. The worker publishes its next selection or its idle transition before delivering the completed
result. The lane's admission, completion, wait-time and work-time counters retain their meanings;
work time measures callbacks, excluding dispatch and the wait for the worker. The lane also reports
how many jobs wait for its worker: a job the free worker takes at once never counts, one that finds
the worker busy counts from then, and it stops counting once the worker takes it, the lane closes
or its caller drops the wait.

The lane's worker state distinguishes a selected callback, a callback executing and an idle worker.
Runtime teardown that drops the worker between callbacks, or before its blocking task starts,
returns its active place and closes every waiting job with `PoolClosed`. Selected and waiting jobs'
charges are released outside the fence; a callback already running keeps its charge until it exits.

The lane's FIFO mutex and each semaphore's waiting-job lock are tracked by Deloxide. Their owners
and public workloads are registered in `tests/deloxide-inventory.toml`; Shuttle covers submission
racing the worker's exit as well as cancellation, admission ordering and semaphore isolation. No new
atomic publication protocol is introduced.

The public saturated-execution scenario holds every data-path and every control permit on every
node while six sequential management mutations and a subsequent domain listing complete, on one-
and three-node clusters. A production client connects before the permits are held; its initial
follower route and any leader redirect remain inside the saturated cluster. The mutations share one
ten-second budget and the listing has another. The harness drives and timestamps replies
independently of its cooperative scenario runner, checking the sixth mutation's acknowledgement
explicitly. Holds remain through readiness and stable-leader observations, then cleanup releases
them before diagnostics and node stop, even after a failed assertion. These harness bounds provide
public evidence that consensus, interconnect and management work need neither semaphore and are
not product deadlines: a product request waits for its peer for as long as liveness holds, as
[Liveness And Deadlines](./interconnect.md#liveness-and-deadlines) states.

## Thread Creation Outside The Executor

Starting a thread can bypass the executor's admission, memory charges and cancellation just as
blocking work can. Every caller of `thread::spawn`, `thread::Builder`, `thread::scope`,
`thread::spawn_detached` or `unmodeled::thread::Builder` therefore declares its exact file and
items in the same `crates/primitives/blocking-permissions.toml`. The declaration states its owner,
why the work stays outside the executor, and what bounds the work, thread count and lifetime.
No caller outside the primitive crate has a built-in permission. Naming the builder includes its
ordinary and scoped spawn methods; a glob names every confined item it brings into scope.
Reimported module aliases retain the same confinement regardless of import order. A glob over
the boundary root is rejected; name its modules and items explicitly so confined and unmodeled
paths remain visible.

| Owner | Thread items | Work, count and lifetime bound |
| --- | --- | --- |
| Process termination supervision | `thread::spawn_detached` | Two supervisors per process, parked between signals or deadline changes, plus at most one forced-exit watchdog after the single exit claim; supervisors end with the process, and the watchdog waits only the forced-exit report budget |
| WASM epoch driver | `unmodeled::thread::Builder` | One thread per WASM runtime lifetime; one bounded park and one engine epoch increment per configured tick; the final owner unparks it and its expired weak owner reference ends it |
| Diagnostic finding recorder | `thread::Builder` | One recording-deadline watchdog at a time, for the one finding the recorder is delivering; a completed potential-order record cancels and joins it, and a record unfinished after ten seconds, or a terminal finding, exits the process |
| Shared Loom participant launcher | `thread::Builder` | Loom's five slots, including coordinator and body, the branch limit and runner watchdog; participants end within one model execution |
| Benchmark load driver | `thread::Builder`, `thread::scope` | One joined summary poller per drain owner, and one scoped watermark query per configured partition, each with the request timeout within the driver deadline |
| Turmoil scenario runner | `thread::Builder` | One scheduler per disposable attempt; physical run and cleanup deadlines, a normal join, and a failed process when either deadline is missed |
| Cucumber scenario suite runner | `thread::Builder` | One thread with a 16 MiB stack per suite process. The main thread joins it after the scenario run and bounded teardown. A watchdog timeout exits the process after bounded cleanup. |
| Plexus completion walk | `thread::Builder`, `thread::scope` | At most the configured jobs per finite frontier; every worker is joined before the next level |
| Public C binding probes and external Kafka member | `thread::spawn`, `thread::scope`, `thread::Builder` as listed for each file | Fixed probe participants joined within their bounded call and cancellation waits; one Kafka poller per member, stopped and joined when the member drops |

Unit tests and Loom and Shuttle checks declare every file and its exact thread items too. Their
permissions describe finite participants for each case, joins or model termination, and the
registered exploration bounds where applicable. Diagnostic cycle probes instead use disposable
processes and a parent watchdog, since their tested cycle intentionally cannot join. These
declarations do not exempt a directory or evaluate away `cfg(test)`, a model-only module, an
inactive branch or a macro body. A new item needs its declaration, and a listed item its file no
longer names fails as stale. A file whose product owner and tests use different items names both.

The real epoch builder also keeps its independent unmodeled permission, with its reason and
verification limit. That permission does not supply the work and lifetime bound and cannot alone
authorize thread creation. The ordinary re-exports and every modeled thread operation retain their
existing execution semantics; this confinement changes source validation only.

## Verification Contracts

The boundary and its callers have separate proof obligations. Choose evidence for the fact being
claimed; a successful build, an executed test, a completed model search and a source coverage
report establish different things.

| Question | Owner and entry point | What a passing result establishes |
| --- | --- | --- |
| Did authored code obtain a governed family through the boundary, with the required permission? | `just validate-primitive-boundary` | Source and manifest provenance, including inactive configurations, aliases and authored macro fragments, within the check's documented structural scope |
| Do ordinary and portable dependency graphs contain only their permitted capabilities? | `just validate-execution-mode-dependencies` | The resolved Cargo graphs inspected for the workspace, individual packages and browser targets |
| Do incompatible modes, unsupported targets and product binaries fail with the intended diagnostic? | `just validate-execution-mode-conflicts` | The actual feature/target combinations built by each rejection probe, including transitive mode selection |
| Does one current Rust API accept its supported use and reject a forbidden operation? | Paired compiling and `compile_fail` Rustdoc examples beside that API; `just test-primitives-compile` and `just test-capability-docs` | Those snippets compile or fail in the configuration used for the doctest |
| Do resolved architecture diagnostics recognize their semantic facts and narrow exceptions? | `just test-typed-ratchet`, with [compiler contracts](./architecture-enforcement.md#authoring-and-qualification) | Allowed/rejected fixtures, precise diagnostics and spans, and invalid, unfulfilled and widened expectations in the declared compiler matrix |
| Does an adapter retain its ordinary backend's contract? | `just test-primitives`, once per execution mode | The selected conformance and race scripts actually complete under each backend |
| Is a caller's interleaving or memory-ordering invariant exercised? | Registered production-owner Shuttle checks or Loom models through `just test-shuttle` or `just test-loom` | The reported completed search and bounds for that invariant, with the model's documented visibility limits |
| Does an integrated operation behave correctly? | Public Cucumber, the supported Turmoil suite, or immutable-image Chaos under their owning chapters | The public operations and fault cases actually exercised, within that harness's scope |
| Did tracked real blocking locks deadlock in a diagnostic workload? | The four canonical Deloxide selections | Qualifying detector evidence for the acquired locks and processes that completed; untracked paths remain outside the claim |

A `compile_fail` example belongs beside the API that owns the restriction and is paired with a
compiling example using the current imports and supported signature. An example that fails because
its imports no longer resolve does not establish the intended rejection. Doctests use the
configuration of their containing build; they cannot choose a different Cargo dependency graph for
each snippet. Graph isolation, feature conflicts and browser capability rejection therefore keep
their dedicated Cargo probes. Compiler fixtures keep their semantic diagnostic assertions. Actual
model execution keeps its own inventory and completion records. None is replaced by a collection
of compile failures.

### Caller Models And Failure Evidence

A caller's Shuttle check drives its production owner with scheduler-visible coordination and
registers in `crates/model-harness/shuttle-inventory.toml`. Registration happens before the deciding
read when waiting for notification. A memory-ordering claim uses the synchronous production owner
under Loom, names its `InvariantId`, registers in `crates/model-harness/loom-inventory.toml`, and
has a registered weakening that must fail and replay. Shared references, opaque dependencies,
async I/O and real primitives never silently expand either model's claim. [Deterministic
Concurrency Verification](./data-plane-concurrency.md#deterministic-concurrency-verification)
owns exact exploration, registration and replay requirements.

The canonical runners distinguish discovery, selection, execution and completion. A missing,
ignored, unregistered or incomplete required check fails; selecting no check fails. Preserve the
failure's actual source, inputs, schedule or checkpoint, bounds, toolchain and output before
changing its owner. A later passing run retains its own source and does not explain an earlier
failure. Shuttle replay reproduces a recorded schedule; Loom qualification demonstrates dependence
on the registered ordering; Turmoil replay reproduces its recorded simulation; external Chaos
replays its action plan without claiming deterministic operating-system scheduling.

Deloxide installs once per diagnostic process before any tracked lock or runtime worker exists.
Its [applicability and evidence contract](./data-plane-concurrency.md#diagnostic-deadlock-detection)
requires active, order, stress and stress-restore selections when tracked synchronization or a
lifecycle path using it changes. The owner inventory records which workloads reach each lock site
and which paths remain unexercised. Async synchronization, atomic publication and network waits
need their own applicable evidence. A clean detector run does not establish their safety.

### CI, Coverage And Toolchains

`just validate` includes primitive provenance, dependency and conflict checks beside the resolved
architecture diagnostics. `just test` includes ordinary tests, public scenarios and paired API
doctests. Primitive conformance and the complete model selections also have dedicated recipes;
the [development guide](./developing-nervix.md) owns the full command catalog. A change affecting
Shuttle, Loom or Turmoil carries the corresponding PR label so its dedicated CI jobs run. A change
covered by the Deloxide applicability rule runs its lanes locally, and membership, failover,
recovery or delivery behavior exercised by external Chaos runs its suite locally: the `deloxide`
and `chaos` labels stay off by default, as [CI labels](./developing-nervix.md#ci-labels) says.
Labels enable evidence and do not replace the local checks or source-owned applicability review.

Registered Bolero properties use the same production path and complete assertion in ordinary
randomized/corpus execution and sanitizer fuzzing. Randomized/corpus CI requires a pull request
carrying `bolero-random`, which a task requests only when it requires that run, and sanitizer CI,
the preferred Bolero evidence, one carrying `fuzz`; an unlabeled pull request expects both skips,
and a scheduled or manually dispatched run a sanitizer skip. Check may exclude the entire reusable
Bolero call only after verifying its prose-only selection without either label. A skip contributes
no execution or coverage of its mode. [Property Testing And Fuzzing](./property-testing-and-fuzzing.md)
owns this policy, its inventory and failure accounting.

Use the toolchain files' declared `llvm-tools`: stable instrumentation and exports use the stable
compiler's tools, and the isolated architecture analysis and sanitizer campaigns use their own
pinned toolchains. Never combine incompatible raw profiles or substitute system LLVM tools for
the producing compiler's tools. Every Rust build, probe, doctest, lint, benchmark and coverage
invocation retains the configured kache wrapper, including isolated compiler and qualification
builds. A cache or compiler failure is reported at its owner; disabling the wrapper changes neither
the requirement nor the validity of the evidence.

Native coverage collection records source-line execution only after its canonical producer
completed, beside its completion and model or lane records. Keep ordinary coverage, model coverage,
diagnostic coverage and sanitizer campaign evidence distinct. A source line being covered does not
prove all interleavings, sufficient memory orderings, or absence of an unobserved deadlock.
The [CRAP report](./coverage-reports.md#advisory-crap-report) has advisory scores; its input validity and
the independent `just ratchet` complexity verdict remain mandatory checks.
[Integrated primitive qualification](./developing-nervix.md#integrated-primitive-qualification)
binds ordinary costs and public/model/fault results to their actual revision and immutable images.
Run records, audit registers and measurements belong on the owning task. Architecture documentation
states durable guarantees and limits, without turning one passing snapshot into a permanent claim
about later source.

The unmodeled native thread surface also exposes the standard library's `Thread` wake handle and
`park_timeout` directly. The WASM epoch owner uses them to release its detached engine promptly
when the final runtime disappears, independently of the configured preemption interval. Its one-time
wake-handle initialization is real because the external engine thread runs outside every model;
native lifecycle tests qualify release, without claiming modeled epoch timing or reference-count ordering.

## Native TCP Keepalive Configuration

`net::configure_tcp_keepalive` borrows an already selected native `TcpStream` and configures its
kernel idle time, probe interval and retry count. It creates no socket or wrapper and uses socket2
only inside the primitive boundary. Its positive and listener-type rejection API examples and
native socket conformance check exercise that contract. Simulated sockets have no kernel options,
so Turmoil does not expose the operation; no mode substitutes a no-op. The Hyper timer adapter's
permission for the real Instant type exists only to satisfy that external trait signature; selected
clock reads, sleeps and resets still determine every listener deadline.
