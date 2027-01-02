# Deterministic Interconnect Simulation

*Plexus, the Nervix graph definition language.*

The interconnect has a seeded network simulation built on [Turmoil](https://docs.rs/turmoil/0.7.2).
Each Nervix transport runs on a simulated host with its own Tokio runtime, virtual clock, TCP stack,
and DNS name. The hosts talk over simulated links that the test can delay, partition, hold, and
repair. The code above the socket is the production code: TLS 1.3 mutual authentication, HTTP/2
pools, typed rkyv envelopes, Arrow IPC payloads, relay admission and reconciliation, connection
lifecycle, and quota accounting all run unchanged. The same seed and inputs make the same decisions
in the same simulated order, so a network failure that once exposed a defect can be run again
exactly.

The whole-node scenarios run three complete Nervix nodes under that same scheduler. Each host
starts the server library through the application composition root, opens the node's own consensus
and state stores, and serves the native client and authenticated interconnect listeners. The
scenario uses a client session to create and run a graph, publish data and inquire about its state.
Raft, membership, schedule application and relay delivery participate in the same run.

This chapter owns that simulation: where its code lives, how it builds, what a simulated host
controls, how a run is supervised, the fault model, how runs are compared and replayed, the
scenarios and what each one proves, the commands, the CI budget, the qualification evidence, and the
limits of every claim. Three rules hold throughout.

- The transport scenarios isolate interconnect contracts. The whole-node scenarios exercise the
  application paths their graphs and fault plans use. Their graphs use Nervix's own client
  ingestors and emitters, generators or stand-ins on the simulated network. External systems
  retain their own qualification suites.
- A replay compares decisions, not bytes. A trace records identities, admission decisions, outcomes,
  and the simulated time at which they happened. It never records key material, certificate bytes,
  ciphertext, or payload values.
- A simulated host crash is not a process crash. It tears a runtime down with ordinary destructors,
  so durability and SIGKILL behavior keep their real-process evidence.

The harness is test code outside the layer order: it may name any layer, and product code never
names it. Product contracts stay with the chapters that own them: node-to-node transport with
[Cluster Interconnect](./interconnect.md), in-process ordering under Shuttle with [Data-Plane
Concurrency](./data-plane-concurrency.md), node stops and crash recovery with [Shutdown And
Recovery](./shutdown.md), domain time with [Domain Clock](./domain-clock.md), and the Cucumber
cluster harness with [Integration Test Lifecycle](./integration-test-lifecycle.md).

## What Each Suite Establishes

Four suites exercise the interconnect. Each establishes something the others cannot, and none of
them substitutes for another.

| Suite | Command | Scheduler and time | What it establishes | What it cannot establish |
| --- | --- | --- | --- | --- |
| Ordinary unit tests | `just test-interconnect`, `just test-execution` | Real Tokio runtime, paused or real time | Local logic of one owner: framing, codecs, quotas, identities | Behavior across a lossy network or between real processes |
| Shuttle checks | `just test-shuttle` | Shuttle's scheduler over wrapped primitives; no elapsed time | That in-process protocols hold their invariant under every explored interleaving | Sockets, elapsed deadlines, or anything across hosts. See [Deterministic Concurrency Verification](./data-plane-concurrency.md#deterministic-concurrency-verification) |
| Turmoil simulation | `just test-turmoil` | One Turmoil scheduler with a paused Tokio clock per host | Repeatable decisions in the transport scenarios and in the whole-node scenarios that exercise election, replication, client commands, runtime state and process-incarnation changes | Instruction-level races, kernel TCP behavior, external systems, and crash durability |
| Cucumber scenarios | `just test-scenarios --input <feature>` | Real nodes, real sockets, real time | Public behavior through Plexus, HTTP, the CLI, and cluster state, including real-process SIGKILL recovery | Exhaustive fault timing; failures are observed, not scheduled |

## Code Ownership

| Path | Kind | Owns |
| --- | --- | --- |
| `crates/primitives/src/net.rs`, `time.rs` and `task.rs` | Product seam | Turmoil's sockets and simulated `lookup_host`, Tokio's timers and instants that follow each host's clock, and task dispatch that keeps admitted work on its host. In production the same boundary uses Tokio's sockets and blocking pool |
| `crates/dns` and `crates/interconnect/src/peer_resolver.rs` | Product seam | The node resolver uses Hickory in production and the simulated host's DNS table in Turmoil. The same resolver answers peer and native client lookups |
| `crates/interconnect/src/authentication.rs` | Product seam | `TransportClock`, the one UTC clock each TLS bundle judges certificates by. Whole nodes take the selected host clock. Transport fixtures can supply a skewed clock |
| `src/application/listener_io.rs` | Product seam | The selected wall clock for the `Date` header of simulated HTTP and gRPC responses |
| `crates/interconnect/src/entropy.rs` | Product seam | `TransportEntropy`, the source of the process epoch and relay grant identifiers. `TransportEntropy::operating_system` in production, `TransportEntropy::from_source` for a controlled environment |
| `crates/execution/src/cpu_semaphore.rs` and `workers.rs` | Product owner | Admission, charges and cancellation for jobs behind CPU semaphores and for the consensus store's ordered lane. Their dispatch lives in `crates/execution/src/blocking.rs`. Under Turmoil it uses `task::spawn_cpu` for each admitted semaphore job and for the consensus lane, which yields between callbacks |
| `crates/primitives/src/lib.rs` | Product seam | The compile error when two execution modes are selected together |
| `crates/interconnect/tests/simulation/runner.rs` | Harness | Run configuration, the scheduler thread and its real-time bound, host supervision, first-panic capture, seeded entropy, and the semantic trace. The library's own simulation tests include it as `simulation_runner` |
| `crates/interconnect/tests/simulation/utc.rs` | Harness | A clock provider for transport certificate tests that need to shift a host's UTC |
| `crates/interconnect/tests/simulation/scenario.rs` | Harness | Scenario identity, committed seeds, the seed sweep, fresh-process attempts, failure records, replay, and failure injection |
| `crates/interconnect/tests/simulation.rs` | Harness | The `simulation` test target: runner checks, the DNS and CPU scenarios, and the fresh-process record and replay checks |
| `tests/whole_nodes_turmoil.rs` | Harness | The `whole_nodes_turmoil` test target: application startup, client and state inspection, gossip and Raft under faults. It uses the same runner and scenario driver as the interconnect target |
| `crates/interconnect/tests/simulation/transport.rs` | Harness | The certificate authority fixture, typed Arrow requests, host synchronization, and the exchange and link-fault scenarios |
| `crates/interconnect/tests/simulation/relay.rs` | Harness | Relay reply loss, cancellation, receiver restart, and sender replacement with a retained intake |
| `crates/interconnect/tests/simulation/backup.rs` | Harness | Authenticated backup capture and section fetch across a partition, repair, and owner restart during transfer |
| `crates/interconnect/tests/simulation/isolation.rs` | Harness | The three-host stalled-peer scenario and the capacity bounds it checks |
| `crates/interconnect/tests/simulation/materialized.rs` | Harness | Typed branch descriptions and 3 MiB Arrow payloads in 64 KiB bulk chunks across a partition, repair and serving transport replacement |
| `crates/interconnect/tests/simulation/progress.rs` | Harness | Application progress reports and revision queries between a reporter and a leader across a partition, a held reply and repair |
| `crates/interconnect/tests/simulation/node_loss.rs` | Harness | Members that answer health probes and judges that probe their recorded runs, rule on each and record and withdraw verdicts while they lead, across silent gossip, a member busy with cooperative data work, partitions, leader changes and a whole-cluster restart |
| `crates/interconnect/tests/simulation/process_target.rs` | Harness | Exact-process requests before and after the receiver transport restarts under the same authenticated node name |
| `crates/interconnect/src/authentication/simulation_tests.rs` | Harness | Certificate validity, expiry drain, handshake deadlines, and trace replay under the simulated clock |
| `crates/interconnect/src/wire.rs`, module `simulation_checks` | Harness | Seeded rkyv round trips through the execution owner |
| `crates/execution/src/workers.rs`, module `simulation_checks` | Harness | Waiting jobs, admission order, and charge ownership of the Turmoil CPU strategy |
| `crates/execution/src/workers.rs`, `HeldWorker` | Harness | The test-only owner hold that keeps the consensus lane's worker active without parking a thread, so every execution check that fills the lane also completes on the simulated scheduler |
| `crates/primitives/src/tests/simulated_host.rs` | Harness | The boundary's own check that sockets, name lookup, timers, and admitted CPU jobs belong to the simulated host whose task uses them |
| `justfile` and the `turmoil` job in `.github/workflows/check.yaml` | Tooling | The recipes, budgets, validation, and CI artifact |

The ordinary build uses the production socket, clock and entropy backends. The whole-node harness
starts the application through its builder and reads node state through client requests. A
scenario can arm the server's testing-only handoff pause to put a simulated failure at that step.
The transport fixtures construct a transport through its public API and supply their own clock
provider and entropy stream.

## Build Modes

[Execution Primitives](./execution-primitives.md) owns backend and target selection, permission
contracts and the difference between compile-time probes and actual execution evidence. This
chapter owns what the Turmoil hosts simulate, the faults and the completed scenario evidence.

The simulation is its own build. Its scheduler replaces the real network, so it can never share a
compilation with the production or Shuttle builds.

On a fresh checkout, run `just build-web-console` before building the whole-node scenarios. The
server library embeds those assets for its console listener. The Turmoil CI job prepares the same
assets before building the instrumented server.

| Build | Selected by | Sockets and DNS | CPU jobs | Synchronization primitives | Tokio configuration |
| --- | --- | --- | --- | --- | --- |
| Normal | Default features | Tokio's operating-system sockets, which `nervix_primitives::net` selects, and the node's Hickory resolver | Tokio's blocking pool, through `task::spawn_cpu` | The ordinary primitives `nervix-primitives` re-exports: Tokio, Tokio Util, `parking_lot`, DashMap and the standard library's | Stable |
| Shuttle | The `shuttle` feature of each owning package, forwarded to `nervix-primitives` | Tokio's, outside every model and never driven by the checks: a socket created inside a check fails it | `spawn_blocking` of Shuttle's modeled Tokio | The modeled primitives `nervix-primitives` selects: Shuttle's Tokio, timers, Tokio Util, `parking_lot`, DashMap and atomics, and its own scheduler-visible `Notify` and `watch` | Stable |
| Turmoil | The `turmoil` feature of `nervix-interconnect` for transport scenarios and of `nervix-scenarios` for whole-node scenarios | Turmoil's simulated sockets and DNS table, which `nervix_primitives::net` selects | CPU and ordered consensus jobs run on the simulated host. A synchronous file operation on that path finishes inside its scheduler step | The ordinary primitives on the caller's simulated host, with timers that follow its clock | `--cfg tokio_unstable` |
| Turmoil with Shuttle, Loom or Deloxide | Both modes in one dependency graph, from one package or two | Fails to compile in `nervix-primitives` with a diagnostic naming both modes, so the deadlock detector never runs inside a simulation | | | |
| Turmoil for the browser's target | The `turmoil` feature with `--target wasm32-unknown-unknown` | Fails to compile with the boundary's diagnostic that execution modes run on native targets only, before any simulator dependency is built | | | |

Only the Turmoil recipes pass `--cfg tokio_unstable`, and `just validate-primitive-boundary` rejects
the flag in any other recipe, in Cargo configuration, in a workflow and in a build script. It
rejects `--cfg turmoil` everywhere, and a bare `turmoil` in a `cfg` predicate: the mode is the
`turmoil` feature, never a cfg every crate of the build would read. With it,
Turmoil seeds each host runtime's
scheduling from the simulation seed and configures an unhandled task panic to shut that host's
runtime down, which fails the run. Without it, scheduling would not follow the seed and a panicking
task would only print, so the runner refuses to start. The workspace declares the cfg in its
`check-cfg` list so ordinary builds accept the attribute without enabling it. Turmoil 0.7.2, locked
in `Cargo.lock`, is used without its unstable filesystem feature.

Validation keeps the modes apart:

- `just validate-execution-mode-dependencies` fails when the normal dependency graph of the
  workspace, or of any package built on its own, with or without default features, contains
  Turmoil, Loom, Shuttle, a Shuttle wrapper or Deloxide, or enables an execution mode on the
  primitive boundary.
- `just validate-primitive-boundary` rejects every path to Tokio's or Turmoil's sockets, Tokio's
  timers, or the standard library's monotonic clock and sockets outside `nervix-primitives`, and a
  `turmoil` dependency outside the boundary unless it is optional behind the package's own
  `turmoil` feature, as the interconnect's harness takes it. The simulated path therefore cannot
  name an operating-system socket or clock that would escape its host.
- `just validate-execution-mode-conflicts` builds `nervix-primitives` with every pair of the
  `loom`, `shuttle`, `turmoil` and `deloxide` modes and with all four, and `nervix-interconnect` with Shuttle
  while its execution dependency selects Turmoil, and requires the diagnostic naming the modes in
  each. It builds each mode for the browser's target and requires the boundary's own diagnostic
  first, and builds the Plexus formatter, a product binary, with each mode and requires the
  diagnostic that a modeled build is a test artifact.
- `just lint` checks the transport harness, whole-node harness and server library in their Turmoil
  configurations beside the production and Shuttle lints. It also builds MQTT, Redis and Syslog
  separately in Turmoil so each connector selects the simulated dependencies it needs.
- `just test` runs the workspace with all features while excluding every package that offers a
  scheduler mode, runs those packages with default features, and then runs `just test-turmoil`.

## The Simulated Host

A transport fixture starts one production transport on a named Turmoil host. A whole-node fixture
starts the application composition on each named member and the native client on an observer
host. Each member constructs and owns its listeners, store handles, executor and peer resolver.
Harness signals tell the simulator when an observed condition has reached a fault step. The
product's requests and replies travel through the selected sockets.

### Sockets And DNS

In the Turmoil build the primitive boundary selects simulated TCP and UDP. The node's resolver
asks the simulated table for each name. A peer endpoint such as `server:7443` resolves to the
address Turmoil assigned to the host named `server`, in IPv4 or IPv6 by configuration. An
unregistered name produces a name-not-found failure. Connection attempts resolve the peer again
within the existing setup deadline. The layers above the socket, including interconnect TLS,
HTTP/2, the envelope codec and Arrow IPC, run on those same simulated links. The native client
reaches the whole-node fixture's HTTP session listener using that same selected TCP and resolver.
The [Name Resolution](./name-resolution.md#evidence) suite covers Hickory protocol, cache and
failure handling against local name servers.

### Bounded CPU Execution

The transport encodes and decodes through `nervix-execution`, which submits every admitted CPU job
through the boundary's `task::spawn_cpu`. In the Turmoil build that runs the job as a Tokio task on
the host's scheduler instead of on the blocking pool, so the job body is one scheduling step of the
simulation. The executor is the mechanism's only caller: the boundary check rejects it anywhere
else, so no caller runs CPU work on the scheduler without admission. Semaphore permits, the jobs
waiting for them, memory charges and cooperative cancellation follow the same policy as production.
A waiting caller that leaves gives up its turn and its charge; a running job keeps its permit and
charge until it exits, even when its caller leaves. A job small enough to run inline runs in its
caller's poll, as in production.

Turmoil can vary the order of tasks around a job. Races inside a callback need Shuttle or real
threads. Whole-node tests also dispatch admitted synchronous storage jobs in a host task. The
filesystem work finishes at that simulation step, and both job admission and its result travel
through the same executor and storage owners.

The native client on the observer host reads the archive it streams for an upload through the
boundary's blocking dispatch too, so each read finishes in the step that awaits it. Tokio's own file
API would run the read on one of the process's real blocking threads. The host's paused clock does
not move while that read is in flight, but the host's other tasks keep running, and how many of
them run before its result arrives depends on the real thread, not the seed. The connection carrying
the archive would then cut it into simulated TCP segments differently from run to run, and every
segment draws its latency from the seed, so one segment more or fewer moves every later delay of
the run.

The client builds the archive through the same dispatch, although building sends nothing. Each
wake-up from a real thread is one more look of the host's scheduler for work, and how many there are
depends on how fast that thread is. Once in 31 looks, Tokio's scheduler takes a wake-up from outside
its runtime, such as an arriving packet, before the tasks that are ready on the host. So one look
more or fewer during the build can decide, many simulated seconds later, whether the host sends a
packet before or after it reads another one in the same step. A plan that uploads looks for that
thread itself, with `refuse_real_threads`, and fails the run when there is one.

A node reads the module a WASM processor pins through its executor's ordinary blocking call, which
runs as a task of the host in this build, for the same reason. On a real thread the machine would
decide how much the node's other tasks send before the processor starts.

Because a CPU job's body is one scheduling step, a CPU job never waits for another task in this
build: a job that blocked until a test released it would stop the only thread that release can run
on, and the suite would spend its whole budget on that test. The unit tests of `nervix-execution`
run in this build as the `execution` invocation of `just test-turmoil`, apart from the ordinary
drain regressions of `workers::dispatch_checks` and
`tests::a_growing_job_that_ran_short_gives_back_its_charge_waits_and_runs_again`, whose job under
test pauses inside its own first attempt until a charge queues behind it. A test that needs an
occupied CPU semaphore can hold its permit, and a test that needs an occupied consensus lane can
take the lane's `HeldWorker`. The hold marks the worker active and returns it through the same
transition as a finished job. A synchronous storage operation can stall the simulated step while
its filesystem operation finishes. The runner bounds that stall in real time.

For the same reason a CPU job cannot start a scheduler of its own in this build. Tokio refuses a
second one on a thread that already drives tasks, and the panic ends the run. The guest of a WASM
processor describes its state in such a job, so a whole-node check never runs
`SHOW WASM PROCESSOR ... STATE` for a branch whose guest has saved its state. `DESCRIBE WASM
PROCESSOR` counts the checkpoints, and those awaiting replicas, without the guest.

### Time

A simulated host has three distinct notions of time, and the simulation controls each one
differently.

| Time | Source on a simulated host | Read by |
| --- | --- | --- |
| Scheduler time | The timers and instants of `nervix_primitives::time`, which are Tokio's and follow the host runtime's paused clock, advanced by Turmoil one tick at a time | Every transport deadline: connection setup, liveness pings and probes, a caller's exchange deadline, reconnect backoff, relay grant lifetimes, certificate expiry |
| Physical UTC | The configured epoch plus simulated elapsed time. A transport certificate fixture can supply its own skew | Rustls verification on interconnect handshakes, HTTP and gRPC response dates, node-incarnation time, prerequisite observations, and the node's physical UTC owners |
| Domain time | The application domain clock uses the simulated host's timer and physical UTC inputs under its committed authority | Clock attachment and execution time, owned by [Domain Clock](./domain-clock.md) |

HTTP/2 also uses the paused clock to record and expire locally reset streams.
`nervix-interconnect/turmoil` selects `h2/tokio-time` from the
[h2 fork based on 0.4.21](https://github.com/nervix-io/h2/pull/3). The ordinary build measures
the same retention period and expiry boundary with the system's monotonic clock.

Outside a simulated host the simulated UTC clock has no reading, and a certificate check fails
instead of falling back to the host wall clock. The certificate fixtures' epoch,
2027-01-15T00:00:00Z, lies after the wall clock of any machine the suite runs on today, so a check
that consulted the host clock by mistake would find every fixture certificate not yet valid. The
transport clock is physical infrastructure time only: it never defines domain time and never stamps
connector arrivals.

### Identities And Entropy

Node names are fixed per host. Each transport's process epoch and relay grant identifiers come from
a seeded source, `SimulatedEntropy`, whose stream is named after the host. One seed therefore
allocates the same identities on every host in every process, while two hosts sharing the seed draw
different values. Fixtures choose their own delivery identities and acknowledgement registrations,
such as the channel incarnation and ACK identifier of each relay case and the run of the node that
registers it, so a trace can name them.

Transport fixtures generate certificates for each run, valid from 2027-01-01 to 2028-01-01.
Certificate-clock checks place their validity windows relative to the simulated epoch.
Whole-node fixtures use a fixed test authority and a reproducible certificate signature so that
compressed gossip carries the same trust root fingerprint on every replay. A variable fingerprint
can change the compressed message size and move an HTTP/2 receive-window update to a different
packet. Each node still generates its own leaf key and validates the connection with Rustls and
AWS-LC.

The transport's concurrent maps use per-process hash seeds. Every walk over one of them that causes
effects runs in semantic key order, as [Cluster Interconnect](./interconnect.md#simulation-boundary)
lists, so map order cannot reach a decision. A replica's catch-up round likewise asks its owner for
the branches it has to look at in the order of their keys. An owner that offers the newest copies of
several states once more does so by unit, kind of state and branch, and a replica that takes the
offers of several owners again tells them in the order in which it had refused them.

Whole-node fixtures give each incarnation its own transport, gossip and Raft streams derived from
the scenario seed and host identity. Chitchat uses its stream for contact and update ordering.
OpenRaft's seeded runtime supplies election draws and derives child task streams.

## The Runner

`SimulationConfig::run` builds one Turmoil simulation from one configuration, lets a setup closure
add hosts and clients, and steps it on a dedicated scheduler thread until every client has finished
or a bound expires. That one thread polls every simulated host's tasks, so it gets the stack a node
gives each of its runtime workers, the default of `--execution-thread-stack-bytes`: a task that fits
a real node's worker fits the simulation, a client emitter's publishing included.

### Configuration

Every run is built from exactly these inputs, and a failure record stores all of them.

| Input | Meaning |
| --- | --- |
| `seed` | Turmoil's random seed: link latency draws, the random host order within each step, and each host runtime's scheduling seed. Fixtures derive their entropy streams from it |
| `epoch` | The UTC instant simulated time starts at. It must not precede the Unix epoch |
| `topology` | IPv4 or IPv6 host addresses |
| `network.min_message_latency`, `network.max_message_latency` | The range each simulated message's delay is drawn from with Turmoil's exponential curve. Every scenario uses 0 to 100 ms |
| `network.fail_rate`, `network.repair_rate` | Turmoil's chance per step that a link starts or stops dropping messages. Every scenario uses 0 and 1, so links fail only through the scenario's written fault plan |
| `network.tcp_capacity` | Segments one simulated connection buffers before its sender waits. Every scenario uses 64 |
| `bounds.simulated_duration` | Simulated time after which the run fails |
| `bounds.tick` | Simulated time one step advances. Every scenario uses 1 ms |
| `bounds.max_steps` | Steps after which the run fails |
| `bounds.wall_duration` | Real time for the run and its cleanup together |

The runner validates the configuration before it starts a thread. A zero duration, an epoch before
the Unix epoch, a build without `tokio_unstable`, or a real-time bound too large for the machine's
clock each fail with their own error, naming the scenario and seed.

### Host Lifecycle And Supervision

A host is registered with its software, a closure that Turmoil calls when the host starts and again
each time the host is bounced. Each call builds the host's transport afresh. A client is a future
that runs once; the run completes when every client has returned. Scenarios therefore add an
`observer` client that waits until each host has reported that it finished, so hosts, which never
complete a run themselves, still bound it.

- `HostSupervisor::run` spawns a host's body as a task on the host's runtime and returns the body's
  error or panic as the host's result. A failed host fails the next step.
- A panic in any other task on a host shuts that host's runtime down, which fails the run. The
  runner reports the first panic raised on the scheduler thread, with its message and location,
  rather than Tokio's generic shutdown message. A panic that something caught, such as a supervisor
  or Tokio while dropping a task, is reported the same way.
- A host shuts down every transport it bound before its body returns, and checks the transport's
  connection counts after shutdown.
- `SimulationConfig::run_with_control`, used through `ScenarioRun::simulate_with_control`, calls a
  control closure after every step that did not end the run. A fixture uses it to crash, release,
  repair, and bounce hosts at a protocol milestone a host published, never at a guessed step count.
- When the steps complete, the simulation and every host runtime are dropped in a cleanup phase of
  their own, inside the same real-time deadline. A panic while dropping fails a run whose steps all
  succeeded. The software of a completed run ends first, each host's on its own host as `crash` ends
  it, so that a destructor can read its host's clock. A failed run may still have a client running,
  which Turmoil cannot crash, so its simulation is dropped as it is.

### How A Run Ends

| Ending | How the run fails |
| --- | --- |
| A host or client returns an error | With that error |
| A panic on the scheduler thread | With the first panic's message and source location. This covers a panic in a task on a simulated host, which shuts that host's runtime down, and a panic Tokio catches while it drops a task, which would otherwise only be printed |
| The simulated duration or the step limit runs out | With the bound and the simulated time reached |
| The real-time bound expires | With the phase the scheduler was in, the steps it completed, and the simulated time they reached, which locates a step that blocked the scheduler thread |
| Cleanup panics after the run completed | As a cleanup failure, even though every step succeeded |

The real-time deadline is fixed before the scheduler thread starts and is measured outside it, so it
expires even when a host blocks that thread and simulated time cannot advance. The blocked thread is
then abandoned and ends with the process that runs the attempt. A cleanup failure that follows a
failed run is written to standard error beside the run's own failure. The real thread and wall clock
decide only when a test fails, never how a simulated request proceeds.

## Fault Model

A fault plan is written with Turmoil's link and host controls. Each control is an abstraction of a
network or host event, and a scenario's claim is limited to the abstraction it used.

| Control | Effect in Turmoil 0.7.2 | Used by |
| --- | --- | --- |
| `partition(a, b)` | Drops every message between two hosts in both directions | Partition before connect; partitioned authenticated exchange |
| `partition_oneway(from, to)` | Drops messages in one direction only | One-way partition before connect; relay reply loss; receiver restart after body receipt and after admission |
| `repair(a, b)`, `repair_oneway(from, to)` | Restores delivery. Dropped messages are not replayed | Every partition above |
| `hold(a, b)` | Queues messages between two hosts instead of delivering them | Held authenticated exchange; receiver restart with a delayed reply; stalled-peer teardown |
| `release(a, b)` | Delivers every held message at once | The same scenarios |
| `crash(host)` | Drops the host's runtime and every task on it, running ordinary destructors | Receiver restart, member crash and leader loss during relocation; the cleanup of every completed run |
| `bounce(host)` | Restarts a host by calling its software again | Receiver restart and reopening a member's stores |

The model has consequences that every scenario respects:

- Simulated TCP does not retransmit. A message dropped by a partition is lost for good, so after a
  repair an established HTTP/2 session can be unusable. The established-exchange scenarios require
  both peers' protocol pings to retire unusable sessions and allow reconnection without restarting
  either host or manually replacing a pool. No scenario infers kernel retransmission timing or
  packet-loss recovery.
- Holding and one-way partitions cannot be combined on one link, so scenarios use them separately.
- Turmoil 0.7.2 has no disconnect control. TCP closure is exercised by shutting a listener down or
  crashing a host.
- A request whose caller's deadline expires while its messages are held stays expired when they are
  released.
- Turmoil's own socket count can keep failed connection attempts after a partition. Scenarios
  measure session cleanup with the transport's connection counts instead.
- Random link failures are disabled. A scenario's faults are its written plan, applied at named
  protocol points.

## Semantic Traces And Replay Rules

A run records a semantic trace: an ordered list of events, each with the simulated time it happened
at, the host that recorded it, and what was decided. Fixtures record events at decisions: a
connection became ready, a setup failed, a deadline expired, a relay was admitted or fenced, an
epoch changed, a resource was released. The same scenario, seed, and inputs must record the same
trace.

- An event names identities, admission decisions, and outcomes. It never contains key material,
  certificate bytes, ciphertext, or payload values, which differ between runs without changing a
  decision or do not belong in a record. Payload assertions compare values without printing them.
- An event never contains a value that describes the process rather than the simulation, such as a
  process identifier, a real time, a memory address, or an iteration over a hashed collection.
  `process_dependent_trace` is a deliberately divergent scenario that records its process
  identifier, and a regression test requires it to be recorded as diverged.
- Every committed seed runs twice, each time in a fresh process, and the two traces and outcomes
  must be identical. The first differing event, or the first event only one run has, is a divergence
  and fails the seed. A divergence that can affect behavior is a defect to fix, never a seed to
  drop.
- A replay compares its outcome and its trace with the record, event by event.

Rustls and AWS-LC use randomness for certificates, connections and keys. The trace records the
authentication decision and the peer instead of the bytes. A time-ordered UUID takes its timestamp
from the simulated host and preserves creation order through its sequence. The trace records what
the identifier refers to instead of its random bytes. Tokio tears down a runtime's tasks in an
order derived from process-wide task numbers. When a simulated host crashes, its connections close
in an order that depends on every task the process created before.
Each attempt and each replay therefore runs in a fresh process, where that count starts from the
same state. Tokio's per-runtime scheduling seed is not a residual source: Turmoil derives it from
the simulation seed because the build sets `tokio_unstable`.

## Scenarios, Seeds, And Attempts

A scenario is one case of a test: a name unique within the test, a written fault plan, and its
committed regression seeds. `Scenario::check` takes a function that builds a seed's configuration
and a function that exercises it, and runs them in the mode the environment selects.

| Variable | Mode |
| --- | --- |
| None | Run every committed seed of every case twice, each in a fresh process |
| `NERVIX_TURMOIL_SWEEP=<first>..<end>` | Replace every case's committed seeds with that range, end exclusive. Everything else is unchanged |
| `NERVIX_TURMOIL_INJECT_FAILURE=<duration>` | Add a client named `injected-failure` that fails at that simulated time, such as `5s`. The injection is a recorded input |
| `NERVIX_TURMOIL_REPLAY=<record>` | Run only the recorded case, once, with exactly the recorded inputs. It refuses to run beside a sweep or an injection |
| `NERVIX_TURMOIL_FAILURES=<directory>` | Where records are written. Unset, they go under Cargo's `CARGO_TARGET_TMPDIR`; the recipes set `target/turmoil-failures` |

The driver sets a fifth variable, `NERVIX_TURMOIL_ATTEMPT`, on the process it starts for one
attempt, and clears the other four there.

### Seed Selection

Committed seeds are small and deliberate: one or a few per case, distinct across cases, and listed
beside the fault plan they exercise. A case's committed set grows only by a seed that exposed a
defect, committed with its fix, so the regression set records what the simulation has found. The
sweep explores beyond them: `just test-turmoil-sweep` runs sixty-four consecutive seeds from 1000
through every case by default. A seed that fails in a sweep leaves an ordinary record, and once the
defect it found is fixed, it joins the committed seeds of its case. Seed 1036 of the receiver
restart with a delayed relay response is the first such seed. Seed 7053 of the host isolation case,
whose client dialled a host before the host had bound its port, is the second. Seed 47 of the case
that partitions a WASM processor's replica, whose replica asked for its branches in the order of a
hash map, is the third.

### Fresh-Process Attempts

For each seed, the driver writes a record marked running, then starts the test binary again with the
exact test name, `--exact --include-ignored --test-threads=1 --nocapture`, and the attempt's
request. That process runs the case once and writes back its outcome and trace. The driver waits for
the run's real-time bound plus 30 seconds, then kills the process. A process that ends without
writing its result yields an unreported outcome holding its ending and two parts of its output: 40
lines from its first panic, if it panicked, and its last 40 lines. A process that passes without
running the requested case is a driver error, because the test and case names no longer match. After
both attempts pass and agree, the record is removed.

## Failure Records

A failed, panicked, diverged, or unreported seed leaves a JSON record at
`<failures>/<test>/<case>-seed-<seed>.json`, where the test and case are reduced to lowercase
letters and digits joined by dashes. The test then fails with a summary of the trace and the command
that replays the record.

| Field | Contents |
| --- | --- |
| `scenario` | The Cargo `package`, the test `target`, the libtest `test` name, the `case` within it, and its `fault_plan` |
| `build` | `source`, the checked-out commit and whether tracked files were modified; `lockfile_sha256` of `Cargo.lock`; `toolchain`, the output of `rustc -vV`; and whether `tokio_unstable` and `debug_assertions` were compiled in |
| `inputs` | The complete configuration, from seed to real-time bound, and any injected failure |
| `run` | `first`, or `repeat` when the second attempt failed after the first passed |
| `outcome` | Its `kind` and detail, as below |
| `events` | The semantic trace of that run, as far as it got |

| Outcome kind | Meaning |
| --- | --- |
| `running` | The seed had started when its process ended from outside, such as at the suite's real-time budget. The record still holds its inputs |
| `failed` | The runner returned an error: a failed host or client, an exhausted bound, or a scheduler panic |
| `panicked` | The scenario panicked on the test thread around the simulation, such as in a check after the run |
| `diverged` | Both runs passed with different traces; the record names the first differing event of each run |
| `unreported` | The attempt's process aborted, or outlived its bound and was killed, without reporting |

A record holds identities, inputs, outcomes, and semantic events only. It never holds certificates,
key material, ciphertext, or payload values, so it is safe to attach to an issue or a CI artifact.

## Commands

Every recipe builds with the repository's kache compiler wrapper and passes `--cfg tokio_unstable`
itself.

| Command | What it runs | Bound and exit |
| --- | --- | --- |
| `just test-turmoil [budget_seconds]` | The simulated-host primitive checks, the execution and interconnect library checks, and both the transport and whole-node scenarios over committed seeds | Builds first, then runs for up to 720 seconds by default and exits `124` on expiry. Saves invocation counts and logs under `target/turmoil-suite` and checks discovery, execution and completion against `tests/turmoil-inventory.toml` |
| `just test-turmoil-simulation [args]` | The `simulation` target alone, with libtest arguments, such as a test name and `--exact` | The per-run bounds only; fails when the selection executes no test |
| `just test-turmoil-replay <record>` | Exactly the recorded package, target, test, and case, once, with the recorded inputs, in a fresh process | Exits nonzero when the replay fails, including when it reproduces the record, and when no case in the recorded test matches |
| `just test-turmoil-replay-check` | Injects a failure into a transport case and a whole-node case. Each must keep one record whose replay reproduces its outcome and trace | Fails when injection or replay cannot establish the recorded failure. CI reuses the verified executables from the coverage run |
| `just test-turmoil-sweep [first] [count] [budget_seconds] [filter]` | Every case over `count` seeds from `first`, 64 from 1000 by default, each seed twice in fresh processes; a nonempty `filter` selects the tests whose names contain it | A real-time budget of 1,500 seconds by default; exits `124` when it expires, and fails when the sweep executes no test |
| `just coverage-turmoil <output>` | The canonical `just test-turmoil` suite through the native coverage collector, copying a complete product-source LCOV report to `output` and retaining its collection evidence | The same per-run bounds, inventory validation and 720-second post-build suite budget as `just test-turmoil`; failed or interrupted collection cannot produce a complete report |

The replay prints a verdict for every run:

| Line | Meaning |
| --- | --- |
| `build differs: …` | The recorded source, lockfile, toolchain, or build flags differ from this build. Any of them can legitimately change a run |
| `fault plan differs: …` | The case's written plan changed since the record was made |
| `trace: all <n> recorded events replayed identically` | Every recorded event recurred in order |
| `trace diverges at event <i>: …` | The first event that differs, from each side |
| `turmoil replay: reproduced the recorded outcome and trace` | The same outcome and trace; the failure reproduces |
| `turmoil replay: the recorded failure did not reproduce` | The replay passed, which is how a fix is confirmed |
| `turmoil replay: the replay failed differently from the record` | The replay failed with another outcome or trace |

The record and replay path is checked itself.
`injected_failure_is_recorded_and_replayed_in_a_fresh_process` injects a failure into a scenario in
a fresh process, requires exactly one record, replays it in a second fresh process, and requires the
recorded outcome and trace. `diverged_and_panicked_runs_leave_records` starts two deliberately
failing scenarios, one whose trace names the process that ran it and one whose check after the
simulation fails, and requires a diverged and a panicked record. `just test-turmoil-replay-check`
uses the documented commands to record and replay injected failures in both the transport and
whole-node scenarios. In the whole-node scenario, seed 41 reaches graph execution before the
failure at ten simulated seconds. The suite still contains no failing test: the
injection exists only in the environment of the processes those checks start, and the failing
scenarios are ignored unless a check starts them.

## An Example Investigation

The failure below was produced on purpose with the recorded injection, which exercises the same path
a real failure takes. The output is quoted from that run, with paths shortened to the repository
root.

```bash
NERVIX_TURMOIL_INJECT_FAILURE=5s just test-turmoil-simulation \
    transport::network_disruption_respects_deadlines_and_repairs_authenticated_service --exact
```

1. **Read the failure.** The test fails with the case, seed, run ordinal, outcome, trace, and the
   replay command:

   ```text
   simulation transport::network_disruption_respects_deadlines_and_repairs_authenticated_service / "partition before connect" seed 61 (first run) failed: simulation partition before connect seed 61: host or client failed: injected harness failure at 5s simulated time
     0.001s client PartitionBeforeConnect installed; peer registered
   failure record: target/turmoil-failures/transport-network-disruption-respects-deadlines-and-repairs-authenticated-service/partition-before-connect-seed-61.json
   replay it in a fresh process: just test-turmoil-replay target/turmoil-failures/transport-network-disruption-respects-deadlines-and-repairs-authenticated-service/partition-before-connect-seed-61.json
   ```

   In CI the same record is in the job's `turmoil-failures` artifact. Its `run` field says whether
   the first attempt failed or only the repeat did. A `repeat` failure or a `diverged` outcome
   points at nondeterminism before it points at the product.

2. **Compare the build.** The record's `build` names the commit, lockfile hash, and toolchain. Check
   out that commit when the current branch has moved; the replay reports every remaining difference.

3. **Replay it.**

   ```bash
   just test-turmoil-replay target/turmoil-failures/transport-network-disruption-respects-deadlines-and-repairs-authenticated-service/partition-before-connect-seed-61.json
   ```

   ```text
   recorded outcome (first run): failed: simulation partition before connect seed 61: host or client failed: injected harness failure at 5s simulated time
   replayed outcome: failed: simulation partition before connect seed 61: host or client failed: injected harness failure at 5s simulated time
   trace: all 1 recorded events replayed identically
     0.001s client PartitionBeforeConnect installed; peer registered
   turmoil replay: reproduced the recorded outcome and trace
   ```

   The command exits with a failure status because the failure reproduced. The trace ends at the
   last decision before the failure: the client registered its peer 1 ms into the run, and the
   injected client failed at 5 seconds, before the twelve-second partition ended.

4. **Narrow it.** Read the case's fault plan and the fixture's events around the last recorded one.
   To see what happened between two events, add a temporary `tracing` subscriber that stamps lines
   with `turmoil::sim_elapsed()` and prints the lengths of byte arrays rather than their contents,
   then rerun the replay. Compare two runs of a divergence line by line from the first differing
   event.

5. **Fix it at its owner.** A product defect gets its fix and regression at the owning boundary,
   with a Cucumber scenario when the behavior is public. A harness defect gets its fix in the runner
   or driver. Replay the record again until it prints
   `turmoil replay: the recorded failure did not reproduce`, commit the seed to its case's committed
   seeds, and run `just test-turmoil`.

Seed 1036 is the recorded history of this procedure. The first sweep found that its two runs of the
receiver restart with a delayed relay response diverged after the simulated crash while they shared
one process. Tracing both runs with simulated timestamps showed that the crashed receiver's
connections closed in a different order, and that the order followed Tokio's process-wide task
numbering. The driver moved every attempt and replay into a fresh process, and seed 1036 became a
committed seed of that case.

## CI And Budgets

CI runs the simulation as a job of its own, `turmoil`, only for a pull request labeled `turmoil`,
beside the default tests and the `shuttle` and `loom` jobs. Its build enables the `turmoil` feature
and `tokio_unstable`, so it shares no compilation with them, and a failed case's record is its own
artifact. The job builds the suite's test targets with `just coverage-native-extras-build
test-turmoil` and publishes its kache cache, then runs `just coverage-native-extras test-turmoil`,
which compiles nothing more and executes the canonical gating suite once under LLVM source
instrumentation, and then uses those exact executables for `just test-turmoil-replay-check`. The
replay verifies their build IDs and writes its profiles outside the coverage attempt. The
instrumented build lives under `target/native-coverage-build-turmoil`;
its failure records and suite logs, together with the ordinary replay's `target/turmoil-failures`,
are uploaded as the `turmoil-failures` artifact when the job fails.

The `coverage-turmoil` artifact retains the product-source report, `completion.json`,
`executions.jsonl` and `export.log` from the collection's own attempt. Only a report beside a
`complete` record establishes successful coverage; a failed or interrupted attempt retains its
failure evidence. Each fresh simulation process inherits `LLVM_PROFILE_FILE` with `%p-%m`,
so its counters are merged with the parent and the other attempts rather than overwritten.
The exporter matches every raw profile to a retained executable by build ID and includes
Turmoil-selected product paths in primitives, execution, interconnect and the server library. It
excludes dependencies, generated files and harness files below `tests`, `examples` or `benches`
directories.

After the suite and replay qualification pass, the job publishes an advisory **Turmoil patch
coverage** comment through `just coverage-patch --scope turmoil`. Its marker is independent of
the ordinary coverage comment, and publication checks that the PR is open at the tested head.
A fast simulation run cannot replace the ordinary report, and a failed collection never supplies
a successful report. Coverage percentages and comment failures remain advisory; the simulation,
replay and collection verdicts remain mandatory. The ordinary coverage/CRAP job uses ordinary
reports only. For a pull request labeled `turmoil`, the `coverage-full` job requires this job's
success and its complete collection, and adds the collection's lines, attributed to Turmoil, to the
[full workspace union](./coverage-reports.md#the-full-workspace-union). `just coverage-turmoil
<output>` uses this same collector for local inspection.

The job uses the shared native [CI linker](./developing-nervix.md#validation-and-tests), so
adding `--cfg tokio_unstable` to `RUSTFLAGS` preserves Wild linking. It installs `flatc`, because
the interconnect's test build takes its generated vocabulary values from `nervix-arbitrary`, whose
WASM protocol bindings are generated when that crate is built.

Every bound nests inside the next, so the innermost expired bound names the stuck run, and the job
still has time to upload what it found. This follows the convention of [The Suite
Watchdog](./integration-test-lifecycle.md#the-suite-watchdog).

| Bound | Value | Expiry |
| --- | --- | --- |
| Simulated duration per run | 1, 15, 30, 60, 85, 90, or 120 seconds by case | The run fails with the bound and the simulated time reached |
| Scheduler steps per run | 200, 20,000, 50,000, 100,000, or 120,000 by case | The run fails with the bound and the simulated time reached |
| Real time per run | 3, 60, 90, or 120 seconds by case | The run fails naming its phase, steps, and simulated time |
| Real time per attempt process | The run's real-time bound plus 30 seconds | The driver kills the process and records an unreported outcome |
| `just test-turmoil` tests | 720 seconds after the build | Exit `124`; in-progress records name the unfinished runs |
| `just test-turmoil-sweep` | 1,500 seconds | Exit `124` |
| CI `turmoil` job | 60 minutes | The emergency guard around the build, the tests, and the upload |

The sweep's 25 minutes is three times the 8m11s its default 64 seeds took after the build, one
attempt at a time, on the 32-thread workstation where it was introduced.

Measured wall times for the qualified revision:

| Run | Wall time |
| --- | --- |
| `just test-turmoil` locally, including compilation | 1m31s |
| `just test-turmoil-sweep 1000 64` locally | 11m02s, with a largest process of 131,060 KiB |
| CI `turmoil` job, including build and replay check | 3m21s and 3m18s on the last two qualifying changes |
| CI Shuttle stage of `extra-tests` | 9m03s of a job that took 27m33s inside its 45 minutes |
| CI `tests` job | 53m03s inside its 60 minutes |

## Scenario Matrix

Every case below is a `Scenario` in the `simulation` target. An ordinary run executes its committed
seeds twice each, in fresh processes; the sweep replaces the seeds without weakening any assertion.

| Case | Test | Committed seeds | Simulated / steps / real | Main assertion |
| --- | --- | --- | --- | --- |
| peer resolution | `peer_resolution_uses_simulated_dns` | 41 | 1 s / 200 / 3 s | A peer endpoint resolves to its simulated address through Turmoil DNS |
| host isolation | `simulated_hosts_keep_their_own_names_sockets_and_clocks` | 43, 7053 | 15 s / 20,000 / 60 s | Once both report that they listen, two hosts listening on one port are each reached at their own address, a name no host holds fails as not existing without time passing, and a ten-second wait completes only on the simulated clock |
| bounded CPU job | `bounded_cpu_job_runs_on_the_simulated_scheduler` | 1–12 | 1 s / 200 / 3 s | A CPU job admitted behind each CPU semaphore and under each memory class runs on the scheduler thread, and every waiting count and reservation returns to zero |
| typed Arrow exchange | `transport::production_transport_exchanges_typed_arrow_batch_and_state_frames_over_simulated_tcp` | 49 | 30 s / 50,000 / 90 s | After a listener rebind, production TLS, HTTP/2, typed envelopes, and Arrow IPC carry a typed request, a relay payload and generation-qualified state frames |
| materialized state owner replacement | `transport::materialized::materialized_branch_state_transfers_reconnect_to_the_replacement_owner` | 51, 53 | 180 s / 200,000 / 120 s | Two branch placements describe and stream a 3 MiB Arrow payload at revision 1, then a partition after the first received frame interrupts another fetch. The partition drops what the first owner still had in flight under the bulk receive window, and the simulated TCP never resends it, so the bulk connection stays half-open after repair; like the description request, a revision-2 fetch that meets the replaced owner's reset on it is retried on a fresh connection. After repair and serving transport replacement, both branches transfer at revision 2. The client verifies exact length and digest at both revisions. This exercises the transport and typed checkpoint envelope; server installation, disk durability and whole-cluster recovery are covered separately. |
| collected window state owner replacement | `transport::materialized::collected_window_sequences_survive_partition_and_owner_replacement` | 61 | 180 s / 200,000 / 120 s | The same partition, repair and transport-owner replacement path carries `WindowProcessor` placements for two branches at two generations. Each multi-chunk Arrow payload contains a complete scalar list and a nested list of two-element arguments; decoding must preserve every value, type, position and branch/generation distinction. Exact length and digest also match. This is checkpoint transport evidence; the public window recovery scenarios exercise native collection, replica promotion and installation. |
| correlator state owner replacement | `transport::materialized::correlator_branch_state_transfers_reconnect_to_the_replacement_owner` | 71, 73 | 180 s / 200,000 / 120 s | The same partition, repair and transport-owner replacement path carries the `Correlator` placements of two branches at two revisions. The client verifies every byte, the length and the digest of each 3 MiB payload. The payload is opaque here; the correlator's own properties qualify what a copy holds |
| reorderer held rows owner replacement | `transport::materialized::rows_a_reorderer_holds_survive_partition_and_owner_replacement` | 67, 71 | 180 s / 200,000 / 120 s | The same partition, repair and transport-owner replacement path carries `Reorderer` placements for two branches at two generations. Each multi-chunk Arrow payload is what one branch holds, in the order it arrived, every row with its arrival sequence and its order key; the second generation has released the first row and holds a new one. Decoding must preserve every row, its place and its key, and keep both branches and both generations apart. Exact length and digest also match. This is checkpoint transport evidence; the public held-row recovery scenarios exercise publication, replica promotion and release. |
| multiple authenticated peers preserve remote failure classes | `transport::multiple_peers_keep_remote_failure_classes_and_reject_invalid_authentication` | 57 | 30 s / 50,000 / 90 s | One client resolves and exchanges typed Arrow responses with two peers, each peer's rejected, unavailable, not-ready, and failed outcomes arrive as their own remote failure classes naming their subject, and a dial under a DNS identity the certificate does not name is rejected |
| partition before connect | `transport::network_disruption_respects_deadlines_and_repairs_authenticated_service` | 61 | 85 s / 100,000 / 90 s | Setup fails and liveness times out through twelve seconds of partition; repair restores authenticated service |
| one-way partition before connect | The same | 62 | 85 s / 100,000 / 90 s | The same, with only server-to-client messages dropped |
| held authenticated exchange | The same | 63 | 85 s / 100,000 / 90 s | A one-second health probe and a request's two-second caller deadline expire while held; release restores service |
| partitioned authenticated exchange | The same | 64 | 85 s / 100,000 / 90 s | The probe's and the caller's deadlines expire; after repair, protocol pings replace the stalled sessions without a restart or pool reset |
| one-way loss after authenticated exchange | The same | 65 | 85 s / 100,000 / 90 s | Client-to-server packets are lost after authentication; repair restores service without a restart or pool reset |
| relay response lost after admission | `transport::relay::relay_reconciliation_and_cancellation_survive_lost_replies` | 71 | 60 s / 50,000 / 90 s | A retry to the same receiver process returns the admitted outcome and ACK without a second enqueue, and a late cancellation returns admitted |
| relay cancellation before grant | The same | 72 | 60 s / 50,000 / 90 s | A cancellation that reaches the receiver first fences the delivery |
| relay cancellation while reply is lost | The same | 73 | 60 s / 50,000 / 90 s | Cancellation wins the admission fence while the body reply is lost |
| relay cancellation during reconnect | The same | 74 | 60 s / 50,000 / 90 s | Cancellation wins the admission fence while the sender reconnects |
| relay to a receiver at Data | `transport::relay::a_relay_to_a_receiver_at_data_waits_and_is_admitted_once_room_returns` | 131 | 85 s / 100,000 / 90 s | The receiver's Data is full before the relay is sent, so its grant, which reserves the delivery as an arriving batch, waits in line holding nothing and admits nothing; once the receiver's room returns the waiting grant is served, the delivery is admitted and nothing was refused for want of room |
| partitioned relay deliveries across a lost reply | `transport::relay::partitioned_relay_deliveries_keep_their_units_across_lost_replies_and_reconnect` | 121 | 85 s / 100,000 / 90 s | Two partitions of one relay deliver on their own channels: the receiver takes each payload with the partition it names, partition 0's reply lost after admission is reconciled on the reconnected link without a second enqueue and resolves its acknowledgement once, and partition 1 is admitted on its own channel |
| receiver restart after relay body receipt | `transport::relay::relay_restart_fences_unresolved_delivery_and_accepts_fresh_work` | 81 | 90 s / 50,000 / 90 s | A new process epoch leaves the unresolved delivery indeterminate and its body undecided with the run that took it, refuses an unseen channel continuation as definitely unopened without enqueueing it, answers that continuation's status and cancellation as indeterminate, and admits fresh work on a new channel |
| receiver restart after runtime admission | The same | 83 | 90 s / 50,000 / 90 s | The same after runtime admission |
| receiver restart with delayed relay response | The same | 85, 1036 | 90 s / 50,000 / 90 s | A released pre-crash reply confirms only historical receipt; admission stays indeterminate against the new epoch |
| sender replacement with a retained admitted intake | `transport::relay::sender_retirement_reclaims_capacity_while_an_admitted_intake_is_retained` | 95 | 30 s / 50,000 / 90 s | Removing the sender releases a one-item receiver's capacity while its admitted intake remains borrowed; a recreated sender transport delivers three Arrow rows with a distinct full process identity |
| backup section partition and repair | `transport::backup::backup_section_fetch_is_fenced_and_recovers_after_partition` | 101, 1000 | 320 s / 400,000 / 90 s | A forged process identity cannot capture or consume a section; a fetch from an owner that does not answer reaches the backup's ceiling; a partitioned fetch fails and succeeds after repair; six 6 MiB materialized column sections, 36 MiB in all, stream in 64 KiB chunks and install as one checkpoint |
| window section partition and repair | `transport::backup::window_sections_larger_than_the_bulk_budget_stream_across_a_partition` | 103 | 320 s / 400,000 / 90 s | The same fences and faults for three window groups of input rows and argument columns. Each section has its own kind. The 36 MiB copy streams in 64 KiB chunks and installs as one parametrized window checkpoint |
| backup owner restart during transfer | `transport::backup::restart_during_backup_transfer_discards_the_process_stage` | 102 | 320 s / 400,000 / 90 s | An incomplete section cannot finish after owner restart, and the replacement process has no prior capture stage |
| backup inventory partition and held link | `transport::backup::backup_inventory_is_bounded_across_a_partition_and_a_held_link` | 104 | 85 s / 100,000 / 90 s | An inventory request across a partition, and another across a held link, each fails at the backup's five-second ceiling; after repair and after release the capture owner lists its complete six-section stage unchanged, from its single capture |
| stalled peer isolation | `transport::isolation::stalled_peer_cannot_consume_unrelated_capacity_or_leak_reservations` | 91–93 | 120 s / 120,000 / 120 s | A stalled peer holds only its own connection's lane and transfer slots, unrelated work progresses, and every reservation is released |
| delayed link pacing | `transport::delayed_link::progress_cancellations_and_status_queries_keep_the_pace_of_a_180ms_link` | 181, 183 | 30 s / 50,000 / 90 s | Over a 180 ms one-way link delay, 48-call bursts of application progress reports, relay cancellations and relay admission status queries each complete within one second on their own long-lived joint streams, rather than serializing in multi-round-trip waves behind fixed stream counts |
| join refusal across a partition | `transport::prerequisites::a_joiner_beyond_the_heartbeat_bound_is_refused_once_a_partition_heals` | 111 | 30 s / 50,000 / 90 s | A joiner whose heartbeat is beyond the bound stays joining for three seconds of partition, is refused by its member naming the heartbeat and both values once the partition heals, and counts the refusal under its own reason; the member's own join is untouched, and a compatible latecomer joins through it |
| rolling heartbeat change | `transport::prerequisites::a_rolling_heartbeat_change_joins_within_the_bound_and_is_refused_beyond_it` | 113 | 30 s / 50,000 / 90 s | Three hosts join; one crashes and restarts with a heartbeat within the bound and rejoins; another crashes and restarts with one beyond the bound and is refused by the first peer it reaches, while the two others stay joined and connected |
| stale recorded endpoint | `transport::prerequisites::a_recorded_endpoint_another_cluster_now_serves_is_a_stale_route` | 115 | 30 s / 50,000 / 90 s | A node of another cluster that shares the certificate authority serves the endpoint a returning node recorded for a departed member: bootstrapping it fails as a stale route naming the endpoint and the member, counts no prerequisite refusal and leaves the node joining, and the node then joins through a recorded member that still answers |
| application progress through a partition and a held reply | `transport::progress::application_progress_reaches_the_leader_through_a_partition_a_held_reply_and_repair` | 131, 133 | 120 s / 200,000 / 120 s | The leader holds the reporter's first progress report; across a partition the reporter's next report and the leader's revision query each go unanswered, ended by liveness or by their caller's own ten-second deadline; after repair, once each side's liveness probe answers again, the reporter's reply is held and the leader's query keeps waiting on the live link; once released, that same query supplies the progress the failed report carried, and a newer report followed by a late older one leaves the newer progress held. This exercises the production progress shapes, their liveness and their merge over the transport; the server's barriers, reporter and leader fencing are covered by their owner tests, the registered Shuttle checks and the public scenarios. |
| a stop with a node that answers late | `transport::stop::a_stop_waits_for_a_node_that_answers_late_and_collects_its_report_after_repair` | 151, 153 | 85 s / 100,000 / 90 s | Three hosts: the stop's owner, a prompt node and a late one, each question asked over the drain exchange under an identity of its own. The release step stands on both nodes: the prompt node announces that it still releases a batch, and the late node holds its view, so the standing step waits on the live link and cannot find the domain at rest until the late node announces. Once it does, the prompt node announces its work at rest and the owner withdraws both questions; the confirming and settling steps find every node at rest with the same motion, and the late node's view arrives intact. The late node holds a report question while its teardown runs, and a partition ends that exchange; after repair the same question asked again is held until the teardown ends, then answered with exactly what the teardown cut, beside the prompt node's report. This exercises the production drain exchange's stop questions, their coordination identities and their liveness over the transport; the owner's decisions from these answers are covered by its owner tests, the registered Shuttle checks, the public scenarios and the whole-node stop plans. |
| a waiting stop whose owner is lost | `transport::stop::a_waiting_stop_whose_owner_is_lost_goes_on_with_the_next_owner` | 155, 157 | 85 s / 100,000 / 90 s | Three hosts: the stop's first owner, its next owner and the node that holds the work in motion. The first owner's standing release step finds a publish on the wire, and the owner is partitioned from both others, so the exchange carrying the step ends. The next owner asks under coordination identities of its own and finds the same work; its report question is held while the node's teardown runs, and once its operator enforces the stop it is answered with exactly what the teardown cut. This exercises the production drain exchange's stop questions across the loss of their coordinator; the committed decision a `CANCEL` or `ENFORCE` makes is covered by the consensus owner tests, the registered Shuttle check and the public leader-change scenario. |
| a drop with a node partitioned across it | `transport::entity_drop::a_held_drop_report_question_is_answered_over_the_repaired_link_once_its_node_applied_the_drop` | 171, 173 | 85 s / 100,000 / 90 s | Three hosts: the drop's coordinator, a prompt node and a late one, each answering the production drain exchange. The prompt node answers the drop report question at once. The late node holds the question until it applies the drop, a partition of its link ends the exchange that carried it, and after repair the same question asked over a new exchange is held, unanswered, until the late node applied the drop, which it then reports exactly. This exercises the production drain exchange's frames, the question's coordination identity and a held answer over the transport; the coordinator's own asking and what a node destroys and releases are covered by the whole-node scenarios, the owner tests, the registered Shuttle checks and the public scenarios, a node down during the drop included. |
| a node that gossip never reaches | `transport::node_loss::a_node_that_answers_probes_while_gossip_never_reaches_it_is_never_lost` | 601, 603 | 240 s / 400,000 / 120 s | A leader and a node whose gossip exchanges all go unanswered, so no member list ever names the node. For three times the node unavailability timeout the leader's probes find the node's recorded run answering and rule nothing, over the connection the unanswered gossip shares with them |
| a member whose async workers run cooperative data work | `transport::node_loss::a_node_whose_async_workers_run_cooperative_data_work_is_never_lost` | 641, 643 | 240 s / 400,000 / 120 s | The silent-gossip case with the node's async runtime running cooperative CPU work from its start to the end of the run: in every simulated tick it hashes 16 KiB in units of 1,024 words with a yield after each. For three times the node unavailability timeout the load does more units every round while the leader's probes find the node's run answering and rule nothing |
| an interconnect partition of a member | `transport::node_loss::a_partitioned_node_is_lost_after_the_interval_and_found_again_after_repair` | 611, 613 | 240 s / 400,000 / 120 s | A partition of the leader from a node that answered records the node's run lost no sooner than the node unavailability timeout after the cut; after repair the same run's answer withdraws the verdict |
| a leader change while a verdict stands | `transport::node_loss::a_new_leader_withdraws_a_verdict_its_probes_refute_and_keeps_one_they_bear_out` | 621, 623 | 240 s / 400,000 / 120 s | Only the first leader loses the node. A successor whose own probes reach it withdraws the verdict; partitioned in turn, it records its own no sooner than the interval after its own cut; leadership back at the first leader, whose probes still fail, keeps that verdict unchanged; repair withdraws it |
| a whole-cluster restart | `transport::node_loss::a_restarted_cluster_loses_only_a_node_that_stays_silent_for_the_interval` | 631, 633 | 240 s / 400,000 / 120 s | The leader and two nodes stop and the leader returns first, as a transport that has probed nobody: it records nothing while its own probes have failed for less than the interval. A node that returns within it answers as a run its record does not name yet and is never lost, and only the node that stays down is recorded lost, no sooner than the interval after the leader started. These five cases exercise the production probe, its history, its standing and its ruling over the transport. A register every host reads at once stands in for the replicated verdicts; their commands and fences, and what placement does with them, are covered by their owners' tests and the public scenarios. |
| process-bound request across transport replacement | `transport::process_target::a_process_bound_request_cannot_reach_a_replacement_transport` | 137, 139 | 30 s / 50,000 / 90 s | An exact-process request succeeds; the receiver restarts its transport at the same address with a distinct authenticated process epoch; a request retaining the preceding epoch fails before its handler, and a request naming the replacement succeeds. The connection lease supplies the epoch fence without adding fields to each request payload. |
| awaited client endpoint across a broken link | `transport::client_endpoints::an_awaited_client_endpoint_is_answered_once_it_executes_across_a_broken_link` | 661, 663 | 90 s / 200,000 / 90 s | The executing node holds a `client_endpoints_awaited` request naming two endpoints while neither executes. A partition lets liveness close the connection under it; once the link returns, the retried request reaches the node a second time and is held again. When one of the two endpoints starts, the answer names exactly that endpoint, and the request went twice, no more. This exercises the production request and answer shapes, their retry over the member link and the held answer; the serving node's per-node wait set and the refusal it announces are covered by their owner tests and the registered Shuttle checks. |
| a row claimed across a held reply and a partition | `transport::partition_claims::a_partition_claim_keeps_the_released_row_until_its_forget_arrives_through_loss_and_repair` | 211, 213 | 150 s / 200,000 / 120 s | The holder's reply to the first release is held until the claimant's own deadline passes; a second release takes the same row. A partition ends the claimant's forget through liveness while the holder keeps the row, and after repair the forget sent again empties the holder. |
| claims that wait on one stream across a partition | `transport::processor_claims::claims_that_wait_on_one_stream_are_asked_again_when_the_link_returns` | 321, 323 | 120 s / 200,000 / 90 s | The releases of 40 keys of one processor, more than a connection has slots for, wait at the holder until the next processor in the row claims a key of its own, and lease one stream. A partition lets liveness end their connection: the holder gives every release up, and no claimant fails. After repair each release reaches the holder once more, again on one stream. The next processor's claim is then answered beside them and ends them all, each with its own key's state. This exercises the production requests, their joint stream and the retry over the member link; the interleavings of the stream's two ends are covered by the registered Shuttle checks, and what a server's units do with the answers by their owner tests and the public repartition scenarios. |
| release of a hold behind a broken link | `transport::handoff_releases::a_release_behind_a_broken_link_is_answered_once_the_link_returns` | 671, 673 | 90 s / 200,000 / 90 s | The asked node answers a first `handoff_releases` question at once and holds the next one, since it has released nothing meanwhile. A partition lets liveness close the connection under that question, and the asked node releases a hold behind it. Nothing answers across the partition. Once the link returns, the question goes once more and is answered at once with the count that the asker missed. |
| restart of the node whose release is awaited | `transport::handoff_releases::a_restarted_node_answers_at_once_though_it_released_as_many_holds` | 681, 683 | 90 s / 200,000 / 90 s | The asked node crashes under a held question and starts again as a run that has released as many holds as the run before it, which is none. The question goes once more, to the next run, and is answered at once, because the count it holds names the run before. These two cases exercise the production question, its count and its retry over the member link. The production count, the one question a node keeps for all its waiters, the count that a node passes on for another, and what a waiter does with an answer are covered by their owner tests, the registered Shuttle checks and the public scenarios. |
| connection replacement while its predecessor drains | `transport::connection_replacement::a_replacement_carries_new_exchanges_while_its_predecessor_drains` | 141, 143 | 30 s / 50,000 / 90 s | A management connection holds a discovery exchange while the dialing node replaces its pool. The replacement answers a liveness request before the discovery exchange is released. The predecessor returns the original answer and both transports release their connections on shutdown. |

The simulation target also holds 26 runner and driver checks, such as the supervision, bound, clock,
entropy, and trace checks and the fresh-process record and replay checks, and two ignored scenarios
that only those checks start. The library-level checks use fixed seeds outside the driver and are
rerun by name: the execution strategy's queue, admission-order, and charge checks; the seeded rkyv
round trips of seeds 1–12, alternating IPv4 and IPv6; and twelve certificate-clock checks, one of
which compares the traces of two fresh processes.

### Authenticated Exchange

The exchange cases prove that the simulated path is the production path. A server binds, shuts down,
and rebinds its listener in the same host, so listener cleanup is observable. The client then sends
a typed request carrying an Arrow batch and the same batch as a relay payload, and each side decodes
it with the production codec and checks the values without printing them. The three-host case adds a
second peer and a rejected dial whose DNS name the certificate does not carry, so authentication
failure is proven over the same connection path that succeeds.
The typed Arrow reply archives its native row count with the vocabulary's fixed-width 64-bit
adapter, matching the product's [count representation](./typed-states.md#archived-counts).
The rejection assertions inspect the `TransportError` at the report's current context; relay
timeout, cancellation, and indeterminate-delivery assertions do the same. This keeps the simulated
failure class independent of the report's diagnostic text while production transport and wire
causes remain available underneath it.

The certificate-clock checks, beside the transport, prove that time-dependent authentication follows
the simulated clock on both peers: not-yet-valid and expired boundaries of the local and the peer
certificate, rejection by the client's and by the server's Rustls verifier under skew, the drain of
an accepted session at the earlier expiry on both sides, and the setup deadline of a stalled
handshake.

### Link Faults

The two setup partitions stay in place for twelve seconds of simulated time, so bounded reconnect
behavior is observable: setup failures are counted, liveness times out, and no connection appears.
The established-link faults first complete an authenticated exchange, then expire a one-second
liveness probe and a two-second typed request, and require at least three seconds of simulated time
to have passed. Transport readiness and authenticated liveness are checked before each disruption;
after each repair, the client reconnects, passes liveness, and completes another exchange. The
symmetric and one-way partitions keep both processes and their listeners running; protocol ping
deadlines close the unusable sessions on both ends so inbound slot limits do not prevent recovery.
Snapshots bound open connections, pending requests, reconnect failures, and simulated sockets
throughout, and the transport's connection counts are checked after shutdown.

### Relay Reconciliation And Cancellation

The relay cases drop the receiver-to-sender reply once an Arrow batch has entered the receiver's
queue, then reconnect to the same receiver process. The retained attempt reconciles to its admitted
outcome and semantic ACK, and the application sees one enqueue. Cancellation competes with admission
through the attempt's one fence: before the grant, while the reply is lost, and while reconnecting,
cancellation wins; after admission, it returns the admitted outcome. The checks hold within the
receiver's retention contract in [Ordering, Retry, And
Reconciliation](./interconnect.md#ordering-retry-and-reconciliation). They say nothing about a
receiver restart, which the next group covers.

`unconfirmed_acknowledgements_go_again_in_order_on_the_next_stream` (seed 117) sends six
acknowledgements on the [acknowledgement stream](./interconnect.md#the-acknowledgement-stream) and
drops every packet the receiver sends back once it took two, so no receipt arrives, then repairs
the link. The sender opens its next stream and sends every unconfirmed acknowledgement again, in
order: the receiver takes each at least once and the first arrival of each in the order it was
sent, and every send completes once its acknowledgement is confirmed. The case claims nothing about
how long the broken connection takes to retire, which the pings decide.

### Receiver Restart

The restart cases lose the reply at one of two milestones, after the Arrow body entered the
receiver's queue and after runtime admission, or hold an admitted attempt's reply. At the milestone
the receiver host publishes, the control closure crashes the receiver, repairs the one-way partition
or releases the held reply, and bounces the host. The bounced host binds a new transport under the
same node name with a distinct process epoch from its seeded entropy. The sender's retained delivery
resolves as indeterminate against that epoch and never enters the restarted receiver's queue; a
released pre-crash reply can confirm only that the old process received the body. A new delivery
identity then crosses the rebound listener and is admitted. The fixture checks the Arrow batch and
both process identities at the protocol boundary, and that the receiver crashed and restarted
exactly once.

### Backup Section Transfer

The backup cases send the production typed capture, inventory, and bulk fetch messages. A request
that claims another process epoch is rejected before the capture or stream handler runs. The
partition case bounds a fetch from an owner that does not answer by the backup's ceiling, leaves the staged section available
when the link is partitioned, repairs the link, and reads the verified section. The partition drops
what the owner still had in flight on the bulk connection, and the simulated TCP never resends it,
so that connection can stay half-open after the repair while liveness recovers on the management
pool; the first fetch after the repair may be the write that finds it ended, and only then, with
the bulk connection's end recorded, does the client open the fetch again on a fresh connection. The restart case
ends an owner process after its first stream chunk;
the incomplete stream fails, and the rebound owner has no stage from that process. The inventory
case partitions the coordinator's link to the capture owner, and later holds it, while the
coordinator asks for the staged section inventory. Each request fails at the backup's ceiling, and
a request over the repaired or released link lists the whole stage unchanged: a
disrupted inventory request consumes and alters nothing, and the owner captured only once. These
are transport and in-memory staging boundary checks; the Cucumber cluster scenarios verify the
server's archive and restore behavior, and the external `backup-fault` chaos scenario the same
boundaries between packaged processes.

### Stalled-Peer Isolation

A hub and two peers run on three hosts. The stalled peer accepts shared management operations and
never answers, leaves resource streams unread, and sends a relay batch the hub holds without
admitting. The healthy peer keeps exchanging shared management work, liveness, typed Arrow commands,
whole resource streams, and admitted relay batches with the hub throughout. Every observation of a
host checks its pool connections per peer, leased streams per connection, admissions per direction
and subquota, and memory budgets against their configured bounds, and the jobs each CPU semaphore
runs against its permits.

Key transitions assert exact values. The stalled peer holds 34 concurrent shared management
operations on the connection's single shared joint stream while liveness, consensus, cancellation,
and discovery keep answering on their own isolated lanes, and one more shared operation expires at
its caller's deadline and withdraws cleanly at the stalled peer. A burst of eleven shared bulk
requests shares one joint bulk stream while a liveness request goes ahead in the same pass; the
requests and their answers are small, so each is encoded and decoded in the poll that handles it,
taking no data-path permit, and every one is answered. The stalled peer's Transfer allowance backs
two concurrent bulk transfer streams, so two unread 2 MiB resource streams fill those two transfer
slots and stop at one bulk receive window each while a third waits for a slot until its caller's
deadline. They keep their admission and the chunk their window refused for as long as the stalled
peer lives, thirty simulated seconds included, and once it reads them they complete and return every
admission, window and byte.
The held relay reserves its exact body, largest decoded batch, and scratch, plus its retained grant
metadata, until cancellation and release of the borrowed intake.

The fixture then holds the stalled link. The probe's protocol deadline ends the hub's probe to the
stalled peer while the healthy peer keeps exchanging every traffic class. Removing the stalled peer
from membership ends the hub's operations to it and closes the hub's pools to it at once, without
that peer's cooperation. The one management stream the hub still leases then is its acknowledgement
stream to the healthy peer, which it opened to answer that peer's relay batches and keeps open in a
slot of the stream's own subquota. Tearing the stalled host down while the link is still held closes the
connections the hub opened to it at once, together with the handlers still waiting to answer, and
releasing the link closes the hub's inbound connections from the torn-down peer. The [Traffic And
Resource Isolation](./interconnect.md#traffic-and-resource-isolation) contract is what these values
check.

### Judging Lost Runs

The node-loss cases run the production health probe, the history it keeps, the standing of a member's
recorded run and the ruling a leader draws from it, as [Judging A Run
Lost](./interconnect.md#judging-a-run-lost) defines them. Each judge host probes every recorded run
once a second, as a health round does, and keeps a target for each member itself: one whose run
answers is live, and any other has a target for its probe alone. No host ever reports another live
from gossip. From before its first round, each judge also has one gossip exchange with every node in
flight, on the management connection the probes travel by, and no node answers one. Those exchanges
outlive every round, so a round that replaced a connection would leave its probes waiting behind
it.

The verdicts, the recorded runs and the leading judge live in one register that every host reads at
once. It stands in for the replicated state, so these cases say nothing about Raft, about the fences
of the commands that record and withdraw a verdict, or about placement. They establish what a leader
may conclude from its own probes over a faulty network, and when. A verdict never comes sooner than
the node unavailability timeout after the fault that silences the run, whichever judge records it and
however recently that judge started, and no verdict survives the run's answer to the judge that
leads.

A member whose async workers are busy with cooperative data work keeps answering: its probe
handler, transport and connections run between the units of that work, so the leader's probes find
its run answering and no verdict comes. Turmoil charges CPU work no simulated time and advances a
host's paused clock only once its runtime is idle, so the load runs one batch of units in each
simulated tick and then waits for the next; within a batch the node's other tasks run only at the
yields that end its units. How long a unit takes on real hardware, and whether a slow unit could
delay a probe beyond its deadline, is outside the simulation and bounded by the cooperative unit
sizes `nervix-execution` declares.

### Join Refusal And Rolling Timing Changes

The prerequisite cases bind each host's transport with its own join terms and judge the handshake
the production transport performs: the record each hello and acceptance carries, the refusal an
acceptor answers with, and the join progress outbound connections move. The partition case dials a
member across a partition for three simulated seconds: no handshake completes, so the joiner is still
joining and has counted no prerequisite refusal. Once the link is repaired, the member answers the
next hello with a refusal, and the joiner's progress becomes that refusal, seen from the joiner, with
the heartbeat and both values. The member never dials anyone, and refusing the joiner leaves its own
progress where it was; a latecomer within the bound then joins through the same member.

The rolling case starts three hosts with one heartbeat and lets each join. The control then crashes
one host and bounces it, and its new run carries a heartbeat within the bound of both others, as a
rolling restart does, and rejoins. Once it has, the control crashes and bounces another host, whose
new run carries a heartbeat beyond the bound of both, and whichever peer its first connection
reaches refuses it, naming that peer's heartbeat. After each restart the hosts that kept running
dial the restarted one from fresh targets, as gossip does once it sees a node's new run. They stay
joined to each other and connected, and count the refusals of their own dials to the refused host. These cases
cover the transport's judgment and join progress; the server's stop on a refusal, the membership's
admission rule and the clock-skew probe are covered by the Cucumber prerequisites feature.

## Simulated Restart And Real Process Crash

`Sim::crash` cancels the crashed host's Tokio tasks and drops its runtime. Destructors run, and the
host's connections close in the order its tasks are torn down, which Tokio's task numbering sets.
The application holds the transport registrations for that host's lifetime. Dropping the host
releases callbacks that retain its stores. The fixture also releases its own consensus and executor
handles for the crashed host.
`Sim::bounce` calls the host's software again, which rebinds the listener and allocates a new
process epoch. Transport fixtures keep only volatile state. Whole-node fixtures supply a separate
directory to each node. A restarted node reopens the same real files through normal application
startup and rejoins the peers that kept running.

A simulated restart therefore establishes the transport's volatile contract: a new process epoch
fences in-memory delivery state, an unresolved delivery becomes indeterminate, and the transport
never replays it into the new process. The whole-node scenarios establish application recovery
under this lifecycle, including connections, elections and access to the committed graph.

Those claims keep their real-process evidence.
`tests/features/cluster/process_crash_recovery.feature` starts a server process and kills it with
SIGKILL before checking recovery, and the [Shutdown And Recovery](./shutdown.md), [Consensus Storage
And Replication](./consensus-storage-and-replication.md), and [WASM State And
Recovery](./wasm-state.md) chapters own the durable contracts it checks. A Turmoil host bounce is
never cited as durability evidence.

### Whole-Node Scenarios

| Test | Seeds | Simulated duration / steps / real time | Observation |
| --- | --- | --- | --- |
| `whole_nodes_run_the_graph_through_client_sessions` | 41 | 300 s / 30,000 / 45 s | Three nodes elect a leader. A native client creates the graph and publishes an Arrow batch. Each node answers cluster status and an inspection of the deduplicator's key. The session listener dates its HTTP response in simulated time |
| `whole_nodes_report_forwarded_producer_rows_through_reply_loss_and_partition` | 41 | 300 s / 30,000 / 45 s per plan | A producer attaches through a follower and submits one good row and one rejected row to the owner. The intact connection gives the exact mixed result. Loss of the owner's reply or a partition while the good row waits for its acknowledgement gives a whole-batch unknown outcome |
| `whole_nodes_replay_partition_restart_and_leader_loss_during_relocation` | 41 | 300 s / 30,000 / 45 s | The majority commits with a peer isolated. That peer restarts using its files. The cluster keeps zero replicas so the leader coordinates the relocation without holding the deduplicator's state. A leader crash triggers an election, and the surviving nodes move the deduplicator with its key |
| `whole_nodes_end_a_move_whose_leader_is_lost_before_its_switch` | 41 | 300 s / 30,000 / 45 s | The relocation of the deduplicator is held before its switch, with its move recorded `preparing`. The leader crashes. The next leader ends the move, the command executed again under its original identity moves the deduplicator once and answers with that move, the deduplicator holds its key on its destination, and admission is open again |
| `whole_nodes_finish_a_move_whose_leader_is_lost_after_its_switch` | 41 | 300 s / 30,000 / 45 s | The relocation is held after its switch and before activation, with its move recorded `switched`. The leader crashes. The next leader activates and ends the move, the command executed again answers with the move it made, and the deduplicator holds its key on its destination |
| `whole_nodes_keep_the_copy_of_a_destination_restarted_before_the_switch` | 41 | 300 s / 30,000 / 45 s | The destination crashes and restarts from its files after confirming its copy and before the switch, with its new run's record held back. The move switches, the restarted destination runs the deduplicator from the copy it kept, and the command answers with the move |
| `whole_nodes_complete_a_move_whose_source_is_cut_off_from_the_leader_while_it_prepares` | 41 | 300 s / 30,000 / 45 s | The link between the deduplicator's owner and the leader is severed as the relocation starts, for less than the unavailability timeout. The preparation waits out the cut, the move completes once, and the deduplicator holds its key on its destination |
| `whole_nodes_end_a_pending_backup_section_when_its_owner_leaves` | 41 | 300 s / 30,000 / 45 s | The ingestor and deduplicator stage their sections on the same remote primary, with one replica configured. The primary crashes while its first section is opening. The backup reports the failed section and publishes no partial archive |
| `whole_nodes_forward_consumers_both_ways_between_two_full_nodes` | 41 | 300 s / 30,000 / 45 s | The test holds Data full on both servers once each client emitter has retained its deliveries. Each consumer reads through the other server, every row arrives once, and both producers' batches complete |
| `whole_nodes_resume_placement_work_after_a_partition_and_election` | 41 | 300 s / 30,000 / 45 s | A joining node announces its record after a partition heals. It retries a lost admission read when it can reach the leader again. After leadership moves during a pause in probe results, the new leader withdraws an existing loss verdict using the evidence it already has |
| `whole_nodes_commit_statements_while_the_leader_cannot_reach_a_relay_owner` | 41 | 300 s / 30,000 / 45 s | With one replica configured, the leader's ingestor feeds a relay on a follower while a producer keeps sending. The leader then loses every packet it sends to that follower, the case the chaos `partition-asymmetric` entry runs. Once the cluster records the follower's run lost, every statement through the third node commits within 10 s, for 45 s: longer than one entity gate deadline, so a failover swap that waited for the lost follower would hold one. A delivery the leader had begun to that follower stops asking what became of it once the swap withdrew its route and the leader's probes of the follower fail, and gives the swap its dispatch gate back. The test then repairs the link and stops the domain so the simulated hosts finish cleaning up deliveries |
| `whole_nodes_commit_statements_when_a_moved_emitter_cannot_answer_its_relay` | 41 | 300 s / 30,000 / 45 s | The ingestor and relay run on the leader. A follower runs the emitter and holds the ingestor's replica. A batch reaches the follower before its replies to the leader are cut, as in mixed outage seed 136. Once the follower is recorded lost, each schema creation through the third node must commit within 10 s for 45 s while failover handles the lost replica and the emitter's route. The relay gives back its dispatch permits once failover withdraws the emitter's route and the former destination cannot answer its probes |
| `whole_nodes_replicate_a_resource_after_source_loss_leader_change_and_rejoin` | 41 | 300 s / 30,000 / 45 s | A native client uploads a 1 MiB resource. The follower fetching the committed version is cut off after the archive's first chunk; it observes its sources leave and its in-flight fetch fails, and the source's return wakes the fetch within five simulated seconds, before the 30-second retry. The leader crashes while the follower's copy waits to be published, the new leader commits that ready copy, and the restarted leader rejoins holding its own |
| `whole_nodes_join_after_resource_upload_fetches_the_committed_version` | 41 | 300 s / 30,000 / 45 s | One follower stops, a native client uploads a resource to the two live nodes, and the restarted follower fetches the committed version |
| `whole_nodes_hold_domain_drain_questions_across_partitions_restarts_and_departures` | 41 | 300 s / 30,000 / 45 s per plan | Four plans hold a question about the whole domain on the deduplicator's owner. A paused domain's drain question survives a partition of its node and the alteration finishes after repair. A node restarted while it holds that question has its next run asked again, and the alteration waits while that run has not applied the pause. A node restarted between a backup cut's confirming flush and its last look has its new run asked the last look, so the cut's drain ends rather than timing out, and the capture then either finds the restarted owner's state or refuses the cut. A node that crashes while it owes a drop's report is named as not reporting once it leaves, before the drop's ceiling |
| `whole_nodes_send_a_moves_requests_again_when_their_link_returns_and_end_them_with_membership` | 41 | 300 s / 30,000 / 45 s per plan | Five plans move the deduplicator from its owner to the third node while the move's requests to the former owner meet a fault. The link under the gate engagement breaks, and the move completes within 10 s, far below the gate's deadline, because the engagement goes again once the link returns. The former owner is partitioned while the move releases its hold: the move completes, the release left to the background sends nothing for 5 s, fifty intervals of the removed 100 ms retry, once its first send found the node unreachable, and it ends the hold once the partition heals. The former owner crashes while its release is owed, and dropping it from the cluster ends the release. A forced recovery refused once the owner answers again owes the discard of its preparation while its destination is cut off and restarts, and the destination's new run discards the preparation it still holds. The leader loses the outcome of the move's commit while every voter is cut off and its lease lapsed, so it owes the barrier that settles the move: Raft refuses that barrier once and it is not proposed again for 800 ms, eight intervals of the removed 100 ms retry. The followers' elections are withheld, so after the repair the same leader can write in its term: it proposes the barrier exactly once more, and the former owner's hold ends |
| `whole_nodes_finish_an_ingestors_move_once_the_node_holding_its_row_is_reachable_again` | 41 | 300 s / 30,000 / 45 s | A client ingestor on the leader admits a row that rests in a deduplicator's hourly route on a follower. The leader moves the ingestor to the third node and asks the follower, which takes no part in the move, to deliver the row. The follower is partitioned while it holds that question, so the question ends with its link and the move goes on waiting. After repair the leader asks again, the row is delivered, its producer's batch completes and the move finishes |
| `whole_nodes_retry_a_topology_publication_once_a_node_answers_or_returns` | 41 | 300 s / 30,000 / 45 s | Two suspended Kafka readers feed one inherited parametrizer, and the test reports 12 and 16 partitions for their topics, so no broker is needed. The leader's commits of the topology are refused. Its first try fails, and a follower is partitioned while it is asked to rehearse the publication, for less time than it takes to lose it. That follower's elections are withheld, because the leader would grant the first pre-vote that reaches it after the repair, and a new leader starts the tries afresh. The leader makes no other try until the follower, reachable again, answers the question asked anew. That second try fails too, and the leader stays quiet for ten looks at the topics although commits would succeed again. The follower then restarts, and its new run allows the try that publishes the topology |
| `whole_nodes_hold_stop_questions_across_partitions_restarts_and_leader_changes` | 41 | 300 s / 30,000 / 45 s per plan | Four plans hold a question of a domain's `STOP` on the deduplicator's owner. A node partitioned while it holds the stop's release step is asked again once it can answer, and the stop ends after the repair. A node that crashes while it owes the stop's report and restarts is named as not reporting, through its leaving or its new run's answer. With the leader that owns the stop partitioned while the node holds the settling step, or while it owes its report, the next leader's owner goes on from the committed record, and the `STOP` answers on the node it runs on once the stop ended and its report is recorded. |
| `whole_nodes_retire_a_partition_transition_through_lost_answers_restarts_and_leader_changes` | 41 | 300 s / 30,000 / 45 s per plan | Three plans hold the leader's question about a parametrizer's partition transition on the node that runs every unit of its deduplicator, before any key moved. A question whose link breaks while it is held is asked again once the node returns, a node restarted while it holds the question has its new run asked, and after leadership moves the new leader asks its own question while the old one is withdrawn. Once the moved keys are sent, the transition retires on the answer of the owner's current run to the current leader |
| `whole_nodes_complete_waiting_barriers_through_held_progress_exchanges` | 41 | 300 s / 30,000 / 45 s | Every node runs with a one-minute Raft heartbeat and runtime-state retry interval, and each relay creation must complete within five simulated seconds of the event that completes its barriers. A follower's link to the leader breaks under its own report while the leader holds its view exchange, and the released peer's reports complete the creation through the exchange sent again once the link returns. A follower cut off from an unfinished peer completes through the leader's view. A peer's report meets a broken link and is sent again once the link returns. Leadership moves to a follower while the barriers wait for a held peer, and they complete through the new leader's view. A partitioned peer is waited for until the leader's availability view retires it, and then no longer |
| `whole_nodes_keep_a_branch_on_another_node_until_its_delayed_removal_arrives` | 41 | 300 s / 30,000 / 45 s | A parametrizer partition runs on one follower and its materialized relay on the other, and every node scans for expired branches every 100 ms. With every message between the two held, the partition cannot hear what the relay's node still has of an idle branch and keeps the branch past its 5-second TTL. A fifth branch on the partition's node then pushes the idle one out, which the partition's limit of 4 decides alone. The relay's node still holds the branch and its row 3 seconds later, because only the partition decides when a branch ends. It deletes the row once the held messages arrive |
| `whole_nodes_keep_a_branch_until_the_answer_it_waits_for_arrives_from_another_node` | 41 | 300 s / 30,000 / 45 s | A record enters a branch on one follower, and an attached reingestor on the other follower passes it on into a branch of another parametrizer, where a junction finishes it. The first branch's partition runs on the leader and hears both followers. The link between the two followers holds the answer back for longer than the first branch's 5-second TTL. The branch still exists then, and its producer has not heard of its record, while another branch of the same partition, whose record was answered before, has expired. Once the link delivers the answer, the producer hears it, and the branch ends one TTL after that and no sooner |
| `whole_nodes_count_on_through_a_partition_of_a_guests_replica` | 41, 47 | 300 s / 30,000 / 45 s | A WASM processor counts the rows of two branches that take turns. Its whole graph runs on one follower, the other follower is its state's only replica, and the cordoned leader can take the place of neither. The replica is partitioned until the schedule names no replica, while a producer keeps sending: every row is answered within one simulated second and raises its branch's count by exactly one. After the repair the replica returns to the schedule and receives the newest save of both branches, although the next periodic write is ten minutes away. Then the owner crashes, and the promoted replica counts both branches on without a gap or a repeat |
| `whole_nodes_release_a_parked_message_through_its_held_question_across_link_loss_failover_and_moves` | 41 | 300 s / 30,000 / 45 s per plan | Three plans park a deduplicator's message with `REQUIRED WAIT` on one follower while the tenant's row of its materialized relay is missing on the other, so the parked message's node holds one question on the relay's owner. The link between the two breaks while the owner holds the question and the row is written meanwhile: the message stays parked while the answer cannot cross, and is released within 15 simulated seconds of the repair, once pings end the broken connection and the question is asked again over a new one. The owner crashes while it holds the question: the message stays parked through the failover, and is released within 2 simulated seconds of its row reaching the new owner. The relay's unit moves to the leader while the question is held: the message is released within 2 simulated seconds of its row reaching the new owner. No plan asks the owner again on a timer |
| `whole_nodes_give_a_relays_place_to_senders_on_two_nodes_in_the_order_they_came` | 41 | 300 s / 30,000 / 45 s | One follower runs a parametrized relay without a capacity and its one reader, and the leader and the other follower send into it. While the reader takes nothing, the two nodes send four batches of one branch by turns, so the first has the branch's one place and the others wait for it. Three lines form this way. The first is read with every link whole, and the second right after the link between the relay's node and the other follower broke. Both are read in the order in which their batches were sent, and the producers behind the broken link learn of it after the repair. The third line is read once that link had been broken for 8 seconds, longer than a connection outlives its unanswered pings. The leader's batches pass before the repair, so nobody waits for the turn of a sender that is gone, and every row of the line arrives once |
| `whole_nodes_read_a_partitioned_relay_to_its_end_while_a_partition_moves` | 41 | 300 s / 30,000 / 45 s per plan | Both partitions of a materialized relay run on one follower, and a client reads its rows through the other in replies of two rows. Two plans hold the second reply before it asks for the second partition, and move that partition to the leader meanwhile. In one, the leader's messages to the reading node are held, so the former owner knows of the move first. The reply does not end while its node cannot know where the partition is, and goes on once the messages arrive. In the other, the link between the reading node and the former owner breaks before the move, so the read can have the partition's rows only from the new owner. A reply that needs the partition left on the unreachable node is refused with `owner_unavailable`, and its token is good again after the repair. In both plans the read returns every row once, in the order of partition and key, and the first reply's token leads to the same rows after the move |
| `whole_nodes_confirm_a_copy_again_once_its_owner_is_back` | 41 | 300 s / 30,000 / 45 s | A WASM processor that saves its state after every record runs on one follower, and its one replica on the other. The replica stores the second record's checkpoint and holds back its acknowledgement until the link between the two is broken and each has dropped the other, which ends the acknowledgement. The record's producer is answered meanwhile, as no record waits for a copy. `DESCRIBE WASM PROCESSOR` then counts the checkpoint among those awaiting replicas. Within 30 simulated seconds of the repair it counts none, with no newer checkpoint in between |
| `whole_nodes_keep_the_records_a_correlator_holds_across_a_partition_and_failover` | 41 | 300 s / 30,000 / 45 s | A correlator on one follower holds a request of `acme` and a request of `beta`, and its replica runs on the other follower. While the replica is partitioned, the owner saves a second request of each branch, and its offers are lost. The link returns within the node unavailability timeout, and the owner offers its copies again over a new connection. Then the owner crashes. The replica takes over with all four requests and no state reset, and an answer for each branch meets its request there |
| `whole_nodes_offer_copies_again_to_a_replica_that_was_ready_while_its_owner_was_away` | 41 | 300 s / 30,000 / 45 s | The same WASM processor and placement. The replica answers that it cannot take the second record's checkpoint, and once the owner has heard that, the link between the two breaks until each has dropped the other. Meanwhile the replica can take checkpoints again. Three simulated seconds later `DESCRIBE WASM PROCESSOR` still counts the checkpoint among those awaiting replicas. Within 30 simulated seconds of the repair it counts none, with no newer checkpoint in between, so the owner heard that the replica is ready again and offered it the checkpoint |
| `whole_nodes_ask_again_for_a_copy_whose_link_breaks_on_the_way` | 41 | 300 s / 30,000 / 45 s | A deduplicator that remembers four keys of 128 KiB each and gets no more input runs on one follower. It has to run together with the relay it fills, so it gets its first replica once the other follower takes units. Each node accepts 64 KiB ahead of a reader. The link between the owner and the replica is cut under three copies in a row, each time after the replica stored the first chunk, and stays cut for 8 seconds, longer than a connection outlives its unanswered pings. The leader reaches both nodes, so neither leaves the cluster. After each repair the replica fetches the copy again within 60 simulated seconds, although its owner has nothing new to offer. The fourth copy is stored whole, the owner crashes, and the promoted replica holds every key without a reset |
| `whole_nodes_ask_again_for_a_moved_keys_state_whose_link_breaks_on_the_way` | 41 | 300 s / 30,000 / 45 s | A partition count grows from four to eight, and the new partitions run on another node than the four that hold the state of eight tenants. The first record of a tenant that moved has its new node fetch what a deduplicator remembers of it, 512 KiB, and the link between the two nodes is cut for 8 seconds once the first chunk is stored. After the repair the node fetches that state again within 60 simulated seconds. The records of all eight tenants then pass, and the change of the partition count ends |
| `whole_nodes_name_the_state_no_replica_keeps_when_its_owner_is_lost` | 41 | 300 s / 30,000 / 45 s | A reorderer, a correlator and two junctions run on one follower, each with one replica. The first two hold rows of two branches, and the same rows wait in one junction for a materialized record that never comes. The follower crashes 5 seconds after the last row, so each replica holds a copy of every state replicas keep. `SHOW CLUSTER STATUS` then names that junction's waiting messages with the cause `no_replica` as the only reset, and none for the other three nodes. The nodes that took over hold all four rows of the reorderer and all four records of the correlator |
| `whole_nodes_never_show_a_memory_reading_for_another_run_of_its_node` | 41 | 300 s / 30,000 / 45 s | Each node reads the memory of a supplied server, and a node's later runs read another figure than its first. The leader asks every node for its memory and has one follower's reading while the other follower's is held. The first follower also holds its answer to the other's question when it crashes. That question ends without a reading of it, and once it has left, nobody asks it. The other follower asks again while it is away, and the leader's answer to that is held. The follower restarts, and both peers show what its new run read. The held answers then arrive. The leader names both runs and withholds what the former one read, and it shows the other follower's reading with the time it was taken. The other follower says that the restarted one joined after the nodes were asked |
| `whole_nodes_count_every_live_branch_or_name_the_partitions_nobody_counted` | 41 | 300 s / 30,000 / 45 s | One follower runs both partitions of a parametrizer with three branches, and the other one describes the domain. While the link between the two is held, the description waits, and it shows all three branches once the link lets the answer through. The link is held again, and the follower with the partitions crashes before it can answer. The description then shows `at least 0` and names both partitions as not counted. The other two nodes stay cordoned, so the partitions remain with their owner. Once the cluster has recorded its loss, nobody asks it any more, and a description says that the node is not live. Restarted with its own files, it is counted again. No description on the way shows fewer than three branches as the whole count |
| `whole_nodes_add_up_what_a_domain_holds_or_name_the_server_they_miss` | 41 | 300 s / 30,000 / 45 s | Two windows keep the same rows of two branches, one on the leader and one on a follower, and the other follower describes the domain without holding anything of it. While its link to the first follower is held, the description waits, and then its total is exactly what the two servers hold. Two questions are open when that follower crashes. One has the follower's answer and waits for the leader's, which is held. The other waits for the follower, and it ends without its figures. Every total then reads `at least` and counts the leader's rows alone, first with the failed request as the reason and, once the loss is recorded, with `the node is not live`. A rule keeps the window on the lost follower, which returns with its rows from its own files, and they are added up again for its new run. The leader's answer is then let through. That last description names both runs of the follower and withholds what the former one held |
| `whole_nodes_delete_each_state_row_once_while_its_owner_is_cut_off_restarts_or_gives_it_away` | 41 | 300 s / 30,000 / 45 s per plan | Four plans delete one deduplicator key from each of two partitions through a follower while the other follower runs both, and meet the statement before either partition is changed. The leader keeps the partitions' branch tables. With the link between the two followers broken, the keys go and the statement goes on waiting; after the repair it reports them, each once. In another plan the first follower keeps the branch tables, the same link breaks before the statement begins, and the leader is asked. Neither partition is begun before the repair, because the owner can't have the tables confirmed. Then both keys go. In the plan with zero replicas, the owner crashes and starts again from its own saved keys, and the statement changes both partitions there. With the link broken, the owner changes one partition and both move to the leader; after the repair the statement takes over what the former owner had counted and changes only the other one. The next copy of a deleted key passes in each plan |
| `whole_nodes_end_a_called_off_delete_while_the_rows_owner_cannot_be_reached` | 41 | 300 s / 30,000 / 45 s | A follower deletes one deduplicator key from each of two partitions that the other follower runs. The link between the two breaks, the owner changes one partition, and the client calls the statement off. The leader still reaches both nodes, so neither leaves the cluster, and yet the statement ends: both partitions are cancelled, with nothing counted. After the repair the owner lets go of the partition it had not changed, and the same statement deletes exactly that key |
| `whole_nodes_reassign_a_clock_when_a_lease_recovers_or_a_new_leader_wins` | 41 | 300 s / 30,000 / 45 s | A paced domain's clock authority is recorded on a departed node, so the leader owes a clock move. With the two followers' elections withheld, every voter is isolated until the leader's lease lapses. Raft refuses the move, and the leader proposes nothing more for 800 ms. Once only the leader is repaired, it renews its lease in the same term and proposes the move exactly once, and the move commits. The followers' elections stay withheld in this phase because, after the repair, the leader whose lease lapsed grants the first pre-vote that reaches it, and that follower then wins the next term whenever its pre-vote arrives before the leader's first append; only the schedule decides that order. With the followers' elections restored and every link repaired, the leader is isolated alone while it owes a second move: Raft refuses it, the other two elect, the new leader commits the move, and the isolated former leader does not propose it again |
| `whole_nodes_answer_a_returning_node_from_one_committed_revision_after_a_leader_change` | 41 | 300 s / 30,000 / 45 s | A follower crashes, two domains change and leadership moves to the other follower. Restarted behind a partition from both peers, the follower answers no graph read before it caught up: a read through it is refused with the wait for live cluster parameters it is in, or waits. After repair it answers both domains from the newest revision, a change written during the partition included |
| `whole_nodes_answer_a_returning_node_from_one_committed_revision_after_snapshot_catch_up` | 41 | 300 s / 30,000 / 45 s | The same with every node sealing a snapshot after 8 entries and keeping 2, so the leader purges the log the follower needs while it is down. The follower answers both domains from the newest revision only after installing a snapshot past its old log |
| `whole_nodes_trust_a_leader_that_reloaded_renewed_credentials` | 41 | 300 s / 30,000 / 45 s | A follower asked to reload its unchanged files changes nothing. The leader's interconnect files are renewed from the same authority and it presents its earlier certificate until it is asked to reload them, then presents the renewed one to every new connection. A commit replicates through the connections the leader opened again with its renewed credentials. A follower restarts, so every connection between it and the leader is dialled afresh, and with the other follower cut off a commit needs both of them to trust each other's certificates |
| `whole_nodes_hand_a_hostname_over_whole_on_a_node_that_returns` | 41 | 300 s / 30,000 / 45 s per plan | Two plans cut a follower off while one domain gives a hostname up and another domain with other paths takes it over. A client asks the follower for every path of the hostname, round after round. It finds the first domain's routes until every node has prepared both changes, and from one answer on only the second domain's. No answer is a refusal, and the first domain never answers again. In one plan the other follower's progress reports and replies arrive late. In the other, leadership moves to that follower while its reports are still held, and the returned node learns from the new leader itself that every node is prepared |
| `whole_nodes_sync_a_domain_across_broken_links_to_its_owner_and_replica` | 41 | 300 s / 30,000 / 45 s per plan | Two plans run `SYNC` statements over a graph whose partitions run on one follower and have their only copies on the other. Both the snapshot interval and the publication interval are longer than the run, so after a state's first change only a `SYNC` saves it or hands it to its replica. In one plan the leader's link to the partitions' owner breaks before the owner is asked, while the owner holds the question, and once the copies are complete while the owner's answer cannot cross. Each statement goes on waiting while the link is broken, has its question asked again over a new connection, and reaches its level within 20 simulated seconds of the repair. The link then breaks for good while the copies complete behind it: the statement ends as failed once the owner is recorded lost and claims no level, and the replica takes over with every key. The server that is cut off does not campaign in this plan, because a statement ends with the tenure of the leader that runs it. In the other plan the owner's link to its replica breaks before the replica is asked, once the replica's answer cannot cross, and while the replica refuses to install the copy, and the replica restarts while it holds the question. No statement counts the replica before the replica's current run confirms its copy to the owner. The owner crashes right after the last answer, and the replica takes over with every key |
| `whole_nodes_never_report_a_sync_level_that_was_not_reached` | 41 | 300 s / 30,000 / 45 s per plan | Two plans keep the second of two keys only in the memory of the deduplicator's owner until a `SYNC` asks for it. In one, the owner's link to its replica is cut for good. A statement that asks for one replica ends at its `CANCEL AFTER` and counts no copy, although the owner itself saved the key. A statement that asks for the owner's disk alone has the deduplicator at its level and still waits for the server of the ingestor when the owner is cut off from the leader too. Once that loss is recorded, the statement ends as failed and claims nothing for the deduplicator. The replica takes over with the first key alone, and the same statement then succeeds on the server that is left. In the other plan the owner crashes while it holds the question and starts again at once: the statement ends as failed, and the server that runs the deduplicator next holds the first key alone |
| `whole_nodes_commit_a_transaction_again_after_a_failover_changed_its_plan` | 41 | 300 s / 30,000 / 45 s | The deduplicator's owner is cut off and recorded lost while the leader's new schedule is held back. A client opens a transaction and creates a relay in it. The leader then publishes the new schedule, so the server refuses the commit as planned from a stale preview, applies nothing and keeps the transaction open. The client inspects the transaction and commits it again, and the relay exists |

Each test's semantic trace records the actual leader, placement, command outcomes and fault
steps. The runner compares two fresh processes for each committed seed.

A leader reacts to a lost node, a restart or its own election in its own time, so it can publish a
domain's next schedule between a transaction's last statement and its commit. A plan that commits
after one of these uses the fixture's `commit`, which does what the contract asks of a client: it
inspects the transaction whose preview went stale and commits it again, and it fails on every other
refusal. A plan that commits only before its first fault sends a plain `COMMIT`, so an unexpected
schedule change in a quiet cluster still fails its run.

## Adding A Bounded Scenario

A new case follows the same contract as the existing ones.

1. **Name the claim.** Write the interconnect contract the case checks and the fault that challenges
   it. A publicly observable outcome also needs its Cucumber scenario; the simulation adds fault
   timing, not public coverage.
2. **Place it with its owner.** Add it to the fixture module whose contract it checks, or to a new
   module declared from `transport.rs` with its own ownership header.
3. **Declare the scenario.** Give it a name unique within its test, a fault plan that says which
   controls it applies and when, and committed seeds that no other case uses.
4. **Bound it.** Start from the fixture's configuration and set the smallest simulated duration,
   step limit, and real-time bound that complete the plan with room to spare. Keep the network
   parameters lossless, so the written plan is the only fault.
5. **Build each host inside its host.** Bind a transport per host with `SimulatedEntropy` named
   after the host and a `SimulatedUtc` clock. Share only readiness and completion signals between
   hosts, run each host body under `HostSupervisor::run`, and have the `observer` client wait for
   every host to finish. A host or client whose first dial must succeed waits until the host it
   dials reports that it listens: the seed orders hosts within each step, so an early dial can
   reach a port its host has not bound yet.
6. **Stay inside the simulated boundary.** Use `nervix_primitives::time` for every wait and instant
   and `nervix_primitives::net` for every socket, and call
   `nervix_primitives::task::consume_budget().await` at the top of every loop. Never sleep a real
   thread, read the wall clock, open an operating-system socket, touch the filesystem, or submit
   storage or unbounded CPU work.
7. **Inject faults at protocol points.** Apply link controls from inside a host when the host
   reaches a decision, or apply host controls from the control closure when a host publishes a
   milestone.
8. **Record decisions.** Record an event at every decision the case asserts, with identities and
   outcomes only, never payloads, key material, process identifiers, or map-ordered listings.
9. **Prove release.** Shut every transport down before its host exits, assert its connection counts
   afterwards, and check every pool, queue, and reservation the plan touches against its bound.
10. **Register it.** Add the test to its invocation in `tests/turmoil-inventory.toml`, which
    `just test-turmoil` holds the suite to: a registered test that does not run, or runs ignored,
    fails the suite, and so does a simulation test that runs without being registered.
11. **Run it.** Iterate with `just test-turmoil-simulation <test> --exact`, run
    `just test-turmoil-sweep` to look for divergence across seeds, then `just test-turmoil` and
    `just validate`.
12. **Keep this chapter current** in the same change: the scenario matrix, its bounds, and any new
    limit.

## Findings And Retained Regressions

The simulation changed product code only to remove nondeterminism sources that reached a decision.
Its other findings are recorded here and in their owning chapters as current behavior. The
qualification run found no further product defect and no behavior-affecting trace difference.

| Finding | Resolution | Retained regression |
| --- | --- | --- |
| Each certificate check read the process wall clock on its own: both Rustls verifiers, the transport's local and peer checks, and the expiry drain deadline | Each TLS bundle carries one `TransportClock`, which every check reads | The certificate-clock checks in `authentication::simulation_tests` |
| The process epoch and relay grant identifiers came straight from operating-system randomness | `TransportEntropy` supplies them, from the operating system in production and from a seeded source in the simulation | The fresh-process trace comparison in the certificate-clock checks, and every committed seed |
| Walks over concurrent maps that cause effects followed per-process hash order | Those walks run in semantic key order | Every committed seed |
| Transport shutdown closes the connections peers opened, with the handlers serving them, at once rather than draining them | The behavior is stated in [Cluster Interconnect](./interconnect.md) and [Shutdown And Recovery](./shutdown.md) | The stalled-peer teardown |
| A CPU queue refusal reaches a typed-request caller as `RequestError::Encode` when the first encode is refused, but as `RequestError::Transport` when an admitted request is refused at a later stage | The stalled-peer case asserts both shapes and counts every failure as exactly one queue refusal | The stalled-peer case |
| Two runs of one seed in one process diverged after a simulated crash, because teardown order follows Tokio's process-wide task numbering | Every attempt and every replay runs in a fresh process | Seed 1036 of the receiver restart with a delayed relay response |
| A panic in a host task surfaced only as Tokio's generic runtime-shutdown message | The runner reports the first panic of the scheduler thread, and supervises cleanup as its own phase | `simulation_host_task_panic_reports_its_own_message`, `simulation_cleanup_panic_fails_a_completed_run` |
| The host isolation client dialled each host as soon as the client started. The seed orders hosts within a step, so under seed 7053 the first connection attempt reached `alpha` before `alpha` had bound its port, and the refused dial failed the run | Each host reports on a readiness signal once it listens, and the client dials only after both have reported | Seed 7053 of the host isolation case |
| An incoming append stream started an OpenRaft worker outside the seed scope used at node startup | The follower starts that worker in its own seeded context when it accepts the stream | The whole-node startup scenario, seed 41 |
| Version 7 UUIDs carried the machine's current timestamp in a virtual host | The primitive boundary uses the virtual clock and preserves issuance order within a millisecond | The simulated-host primitive conformance test |
| Dropping a completed simulation ran the destructors of its nodes on no simulated host, so a branch that dated the end of its last message there read a clock that no longer existed | The runner ends each host's software on its own host before it drops the simulation | `a_completed_run_ends_a_hosts_software_on_its_host`, and the partition transition with a restarted owner, seed 41 |
| A discarded host's transport registrations kept its registry open | The application's host binding releases the registrations when the simulation drops the host | The whole-node fault scenario, seed 41 |
| HTTP/2 reset retention read the system clock, so the restarted host could finish recovery at two different times with the same seed | The HTTP/2 stack records and expires locally reset streams on Tokio's paused clock in Turmoil | The whole-node fault scenario, seed 41, and the fork's paused-clock test covering the retention boundary |
| The native client read the archive it uploads through Tokio's file API, whose reads finish on real threads. Whether a read finished before the connection's next write decided how many simulated TCP segments carried the archive, and a different count moved every later delay drawn from the seed. Two fresh processes of seed 41 saw the cut-off follower observe its sources leave 110 ms apart, another CI run saw the join after an upload diverge by the same 110 ms, and repeated local runs of the first case diverged in 4 of 40 pairs | The client reads the archive through the boundary's blocking dispatch, which a simulated host runs inside the step that awaits it | Seed 41 of the resource replication case, and of the join after an upload |
| A node read the module of a WASM processor through Tokio's file API, so a real thread decided how much the node's other tasks sent before the processor started, and with it every later delay drawn from the seed. In 24 fresh processes of seed 41, the first checkpoint of a new processor was confirmed at nine different simulated times, up to 0.95 s apart | The node reads the module through `Executor::run_blocking`, which a simulated host runs inside the step that awaits it | Seed 41 of the case that confirms a copy again once its owner is back |
| A replica asked its owner for the changed branches in the order of a hash map, which every process draws anew. The branch it asked for first was read one revision earlier than the other, so the next round fetched one branch in some processes and two in others, and every later delay drawn from the seed moved. CI's two runs of seed 41 saw a returned replica hold the newest saves at 28.70 s and at 28.89 s, and 16 fresh processes of seed 47 at 30.34 s in 12 and at 30.54 s in 4 | A catch-up round takes its branches in the order of their keys | Seed 47 of the case that partitions a WASM processor's replica, and `a_round_takes_its_branches_in_the_order_of_their_keys` |
| The native client built the archive it uploads through Tokio's file API. Building sends nothing, but every wake-up from a real thread is one more look of the host's scheduler for work, and once in 31 looks that scheduler takes a wake-up from outside its runtime before the host's own tasks. After an owner's crash, the observer read the end of its connection before it sent its next request in 1 of 30 fresh processes of seed 41 and after it in the others, and every later delay moved | The client builds the archive through the boundary's blocking dispatch, as it reads it, and a plan that uploads fails when the client started a real thread for it | Every plan that uploads |
| Cluster activation, partition-service teardown/restore, claim-forget retries, and partition-holdings answers walked hash-backed `DashMap` or `GenericHashMap` entries in randomized order. During `ALTER PARAMETRIZER ... SET PARTITIONS 8`, retiring prior-epoch partition services and activating successor owners in random map order shifted simulated completion across 10–30 ms ticks: seed 41 diverged at event 4 (`9.580s` vs `9.590s`) in CI for `whole_nodes_ask_again_for_a_moved_keys_state_whose_link_breaks_on_the_way`, and diverged at event 5 (`11.100s` vs `11.130s`) in 6 of 6 local runs of `whole_nodes_retire_a_partition_transition_through_lost_answers_restarts_and_leader_changes` | Sort collected partition keys and holdings in canonical order before awaiting retirement, activation, restore, or wire replies, and iterate sorted `LinkedBranches::keys()` for forget retries and claim continuation | Seed 41 of both partition-count expansion cases, `holdings_in_returns_units_in_canonical_order`, and `partition_service_snapshot_and_activation_order_are_independent_of_map_order` |
| A change of a partition count replaces the units of a processor one at a time. Each unit takes the programs that an earlier plan of the processor holds, and the node looked for that plan in the order of a hash map. When it met a plan of the previous count first, it prepared the processor from scratch although a plan that fits was there too. The extra work made the change pause once more and moved every later delay drawn from the seed. CI's two runs of seed 41 saw the new partitions in place at 9.31 s and at 9.58 s, and so did 24 fresh processes, 13 of them at the earlier time | A unit that has no plan of its new definition takes the programs of the first plan, in the order of the units, that has it, so a node prepares a processor once for each change | Seed 41 of `whole_nodes_ask_again_for_a_moved_keys_state_whose_link_breaks_on_the_way`, and `a_change_prepares_a_processor_once_for_all_units_it_replaces` |

## Guarantees And Limits

The simulation guarantees, for the audited path:

- The production transport runs over Turmoil TCP and DNS only, and no scenario reaches the host
  network.
- Transport deadlines follow the simulated clock, certificate validity follows the supplied UTC
  clock, and neither falls back to the host clock.
- One scenario, seed, and set of inputs makes the same recorded decisions, at the same simulated
  times, in every fresh process of the same build on the same host configuration.
- Every failure leaves a record that replays the same inputs in a fresh process and reports whether
  the failure reproduced.
- Every run, attempt, suite, and sweep ends inside a real-time bound, including one whose host
  blocks the scheduler thread.

The audit covers the selected sockets, clocks and jobs, the resolver, the transport and the
whole-node paths in the scenario inventory. Its limits:

- The runner's real thread and wall clock decide only when a test fails, never how a request
  proceeds.
- The whole-node fixture fixes reported capacities and the memory figures each run of a node reads
  of its server. The figures of the machine that runs the simulation would change the length of
  every message that carries them between two runs of one seed. Fjall still owns real files and
  maintenance work. The simulation establishes the outcomes its node paths observe, without
  simulating the filesystem or operating system.
- Rustls and AWS-LC keep their randomness, so traces compare authenticated decisions, never
  ciphertext.
- The TCP model neither retransmits nor models kernel timing, and Turmoil 0.7.2 has no disconnect
  control.
- A simulated host crash is not evidence of durability, as described above.

Combining Shuttle's scheduler with Turmoil's network is a separate question. Shuttle owns the
interleaving of in-process tasks and Turmoil owns a runtime per host; the two scheduler modes are
mutually exclusive by build. Driving Shuttle over a simulated network would need a network substrate
integrated with Shuttle's own scheduler, such as `turmoil-net`, and is not part of either suite.

## Qualification Evidence

The simulation was qualified on 25 September 2026 at revision `7032bca2`, which also contains the
final Shuttle qualification. The results below are from that run, except the CI row, which is from
the change that recorded it.

| Run | Result |
| --- | --- |
| `just test-turmoil` | Passed in 1m31s including compilation: 14 execution tests, 12 interconnect library checks, and 34 simulation tests, with the ignored fresh-process probes started by their own checks |
| `just test-turmoil-sweep 1000 64` | Passed in 11m02s, inside its 25-minute budget: all 16 cases, each of 64 seeds twice in fresh processes, 2,048 attempts with identical outcomes and traces. The largest process used 131,060 KiB |
| `just test-turmoil-replay-check` | The injected failure left one record for the partition-before-connect case, seed 61, and a fresh process reproduced its outcome and trace |
| `just test-shuttle` | All 70 checks passed in ordinary mode and under the uncontrolled-nondeterminism detector, 140 invocations |
| `just test-interconnect`, `just test-execution` | 44 and 11 tests passed in the normal build |
| `just validate`, `just ratchet` | Passed, including the dependency and scheduler-conflict checks, with unchanged debt counts |
| Real authentication and transport, one and three nodes | `internal_tls`, `interconnect_health`, `interconnect_lifetime`, and `interconnect_observability`: 19 scenarios and 159 steps passed |
| Real-process crash recovery | `process_crash_recovery`: 2 scenarios and 57 steps passed with SIGKILL |
| CI | The `turmoil` job passed in 3m18s, the Shuttle stage in 9m03s, and the `tests` job in 53m03s |

No product defect and no behavior-affecting trace difference was found in the qualification. Seed
1036 remains a committed regression, and no failing seed was dropped.

The commands in this chapter were run again on `d2cec5f2`, the revision it documents, on a 32-thread
workstation. `just test-turmoil` passed in 1m01s with a warm build cache,
`just test-turmoil-replay-check` passed in 2 seconds, and `just test-turmoil-sweep` passed all 16
cases over its 64 seeds in 7m05s, leaving no failure record, with a largest process of 130,764 KiB.
The example investigation above was recorded and replayed on the same revision.

Routing the simulation's sockets, timers and CPU jobs through the primitive boundary was requalified
on 29 September 2026 on a 24-thread workstation that other builds shared. `just test-turmoil` passed,
including the host isolation case and the boundary's own simulated-host checks, and
`just test-turmoil-replay-check` reproduced its injected record. Every case of
`just test-turmoil-sweep` passed its default 64 seeds twice in fresh processes with identical traces,
leaving no failure record. Under that shared load the sweep ran past its 25-minute budget during its
last test, the receiver restart group, which then passed its 64 seeds alone in 2m30s.

The inferencer checkpoint transport scenario (`transport::materialized::inferencer_branch_state_transfers_reconnect_to_the_replacement_owner`, seeds 51 and 53) uses the production authenticated state description and bulk fetch paths. It partitions a multi-chunk fetch, repairs the link, replaces the transport owner, then checks complete distinct bytes for two branches at each revision and their length and digest. Its opaque payload oracle qualifies transport continuity; the native snapshot codec properties separately qualify shapes, incarnations and exact F32 bits.

## Declared Window And Connection Liveness Regression

`transport::infrastructure::declared_windows_and_connection_liveness_survive_latency_loss_and_repair`
uses committed seed 141. Two production transports advertise 4 KiB stream and 65,535-byte
connection receive windows, the smallest connection window HTTP/2 can bound, and a four-request
local reserve. A 128 KiB echo crosses both windows under 5–10ms message latency and the harness's
normal TCP buffering. Holding all bytes ends the next RPC only when liveness ends its connection,
within one ping interval and its timeout; no per-request timer ends it sooner. A partition then
prevents success until the caller's own deadline, and repair must restore exact payload delivery
and return transport reservations on shutdown.

The scenario uses the existing 30s simulated, 50,000-step and 90s wall bounds. It targets the risk
that a timer above connection liveness ends a held exchange, or that peer SETTINGS stall a transfer
larger than the advertised windows. The fixed regression seed is qualification of that case,
without claiming a wider seed campaign.
