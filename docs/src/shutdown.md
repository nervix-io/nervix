# Shutdown And Recovery

*Plexus, the Nervix graph definition language.*

Shutdown is the ordered transition from a running node to a stopped process. It has one owner and
four phases. The owner establishes that the node is terminating, stops new
intake, saves what the node holds, moves the node's units to other nodes within the shutdown
timeout, and only then tears down the node's own tasks, connections, and storage.

This chapter defines the externally observable contract: what starts a shutdown, what each phase
guarantees, what bounds it, what survives it, and what a restart recovers. It covers every ending.
A graceful shutdown saves what the node holds and moves its units to the nodes that can take them;
when none can, the units stay saved and a restart restores them. Units that could have moved and did
not within the shutdown timeout are a cluster disruption, which the node reports as a failed
shutdown. A forced ending — a repeated signal or `SIGKILL` — abandons the remaining phases, and the
rest of the cluster observes it exactly as it observes a crash.

Nervix is not an exactly-once system, and shutdown does not make it one. The guarantees below stop
at durable boundaries that are stated explicitly. See [What It Is Not](./what-it-is-not.md) for the
persistence boundary and [ACK Semantics And Effective Delivery](./emitters.md#ack-semantics-and-effective-delivery)
for the delivery consequences at each emitter.

## Stop Requests

A node begins graceful shutdown for these reasons:

- It receives its first `SIGINT` or `SIGTERM`.
- Its gossip server or a public listener ends unexpectedly. The node logs the vital service and
  starts a [fatal stop](#fatal-shutdown). Gossip tells the node which peers are live. A public
  listener ending as admission closes is an ordinary part of shutdown.
- It is refused as it joins the cluster: a connection it dials is refused, before any has completed,
  because the two nodes cannot run together; the leader's verdict refuses its run because it cannot
  run beside a live voter, or because the membership already has its largest size; a live member of
  the membership it has applied publishes prerequisites it cannot run beside before it is a member
  itself; or the clock of a peer it completed a handshake with is beyond its tolerance.
  [Prerequisites At Join](./node-settings.md#prerequisites-at-join) describes each. The refused node
  requests its own stop; a node that has joined never stops because of a newcomer.

A public listener stops when the node closes admission or when the server serving it fails. An
accept that fails never stops it. A connection its client reset or abandoned before the listener
took it fails only itself, and the listener accepts the next one at once. Any other failed accept,
such as one refused because the process ran out of file descriptors, is a fault of the node rather
than of one connection: the listener reports the first one after it last took a connection at `warn`
as `a public listener failed to accept a connection; it keeps accepting`, the ones repeating it at
`debug`, and accepts again. When it takes a connection after failing it reports `a public listener
accepts connections again` at `info` with how many accepts failed, so a node that ran out of
descriptors keeps every listener and accepts again as soon as it has room. The native gRPC, the
`VHOST` HTTP and HTTPS, the observability and both web console listeners follow this rule.

There is no Plexus statement, API call, or cluster command that stops a node. `CORDON NODE`,
`DRAIN NODE`, `RELOCATE`, and `DROP NODE` move work and change eligibility; none of them ends a
process. Stopping a process is an operator or supervisor action delivered as a signal.

Both signals, and SIGHUP, are registered before the node starts any other work, and they stay
registered until the process exits. A node that cannot register them refuses to start, reporting
`failed to register process signal handlers` and exiting with status `1`. A diagnostic node, the
server built in the `deloxide` mode, then installs its deadlock detector before it starts a runtime
worker, so the detector's threads exist only once no signal can end the process by its default
action; a diagnostic node whose deadlock diagnostics cannot start refuses to start, reporting
`failed to start the diagnostic node's deadlock diagnostics` and exiting with status `1`. A signal
that arrives while the node is still starting is held rather than lost: it takes effect once startup
completes.

SIGHUP never stops a node. It asks the node to [reload its files](node-file-reload.md)
and logs `file reload signal received; reloading the node's files`. The signal thread only hands the
request to the node's reload owner, so a reload whose file read never returns holds up neither a
termination signal nor the forced exit a repeated one asks for. Once the node's stop was requested,
SIGHUP reloads nothing and logs `file reload signal received while the node is stopping; reloading
nothing`, and a reload still reading its files is abandoned with
`node file reload abandoned because the node is stopping`; a reload that has started to apply what
it read finishes first, so a stop never leaves a set of files half applied.

Repeated requests are idempotent. A later stop request never restarts, extends, or replaces the
first one; it can only end the process sooner.

## Phases

Shutdown reports four phases in order. Each logs when it finishes and with what outcome.

| Phase | Log message | What it owns |
| --- | --- | --- |
| Stop admission | `shutdown admission phase finished` | Advertising the terminating incarnation, closing the public listeners and the client connections they had accepted, and ending the service work the node runs |
| Save | `shutdown save phase finished` | Closing intake, letting the work in motion come to rest, cutting the held work, and writing the final checkpoints of every domain the node runs |
| Moves | `shutdown move phase finished` | Moving the node's units to other nodes within the shutdown timeout, and telling the statements that change state on the node how far they came |
| Terminal teardown | `shutdown terminal-teardown phase finished` | Stopping the node's tasks, then the runtime, failure detection, consensus, cluster membership, and the interconnect, and releasing its storage |

```text
ordinary stop request                                          exit 0, or exit 1 when
(first SIGINT or SIGTERM)                                       the moves disrupted
                                                               the cluster
       |                                                                ^
       v                                                                |
  StopRequested ---> Saving ---> Moving ---> TerminalTeardown ---> Finished
       |               |            |              |
       +---------------+------------+--------------+
                       |
         repeated SIGINT or SIGTERM  ->  exit 130 or 143
         (the remaining phases do not run)
```

Once terminal teardown has finished after an ordinary stop, the process exits within the task
grace period, as [Process Exit](#process-exit) describes. A fatal stop uses its own
[whole-process deadline](#fatal-shutdown) through these phases.

Stop admission, the save and terminal teardown each report one of two outcomes:

- **Completed.** The phase finished its work.
- **Abandoned.** The phase finished but left work behind, such as a listener or background task
  that outlived its grace and was aborted, or a store that could not be released.

The moves report one of three:

- **Moved.** Every unit of the node moved to another node.
- **NowhereToMove.** Every unit left on the node had no other live, schedulable node that could
  take it — either no replacement node existed at all, or every unit that did not move was bound
  by placement node rules that no other live, schedulable node satisfies. Any unit that another
  node could take moved with its state first; the units left stay saved on the node and a restart
  restores them. The stop is a success.
- **Disrupted.** Another node could have taken at least one of the units left on the node, but it
  did not move within the shutdown timeout, or its move failed. The units left stay saved on the
  node, and the work they carry stops until it restarts.

A node whose moves are `Disrupted` still runs terminal teardown in order, then exits with status
`1`. The absence of `shutdown terminal-teardown phase finished` in a node's log is the definitive
sign that the process did not shut down gracefully.

## The Shutdown Timeout

The ordinary move limit is `--shutdown-timeout` (`NERVIX_SHUTDOWN_TIMEOUT`,
default `10m`). It bounds only the moves of the node's units to other nodes, measured on the
process monotonic clock from the moment the save ends, and the node logs
`moving this node's units to other nodes within the shutdown timeout` with its value when the moves
begin. A normal shutdown ends as soon as its moves finish, so the timeout is large on purpose: it is
reached only by moves that could take place and do not finish, which is a cluster disruption. When
it passes, the node stops waiting for its moves, logs at `error` that its units did not all move,
naming the shutdown timeout, and goes on to terminal teardown.

The save before the moves has no limit of its own. It waits only for work already in motion: an
ingestor still admitting or [finishing the read it was
in](./data-plane-concurrency.md#when-an-ingestor-has-stopped-admitting), a generator still
producing, work a node has in hand or queued, batches a relay still delivers, records an emitter's
next flush publishes, a publish on the wire, and an acknowledgement on its way to its source. Such
work ends on its own, except in the cases [Saving What The Node Holds](#saving-what-the-node-holds)
names. The save never waits for held work, which only a timer or further input could move; it cuts
that work and reports it, as the same section describes. During an ordinary stop, a save that never
ends, such as one behind a disk that stops answering, is ended by the platform that supervises the
node when its grace period ends. See [Deployment Grace Periods](#deployment-grace-periods).

Every other wait of a shutdown has a bound of its own:

- The public listeners, their client connections, and every background task each have the task
  grace period, `--shutdown-task-grace-period` (`NERVIX_SHUTDOWN_TASK_GRACE_PERIOD`, default `2s`), to stop
  cooperatively.
- A publish on the wire ends when its destination answers or its client's own request deadline
  passes.
- An acknowledgement on its way ends when the transport it is for answers or that confirmation's own
  deadline passes, or when the node it is for took it or left the cluster. For a Kafka position kept
  with `OFFSET BY DOMAIN` the assigned state replicas answer. A replica that lost this node before it
  could answer does so once the two can reach each other again.
- Once the save begins confirming that a domain rests, retrying emitters begin no further retry
  attempts (and remain at rest once the node's local sources have closed). As its task ends, each
  emitter lets any attempt already on the wire run to its outcome and finishes what its client
  holds, both within the domain drain timeout, as a domain's stop gives it.
- The release of the cordon the moves set waits for what remains of the shutdown timeout, and for
  at least four Raft heartbeats, as [Releasing The Drain Cordon](#releasing-the-drain-cordon)
  describes.
- Telling other nodes how far their state changes came waits for what remains of the shutdown
  timeout, as [Moving The Node's Units](#moving-the-nodes-units) describes.
- Terminal teardown's final stops — the installation of the committed state still under way, the
  runtime, failure detection, consensus, cluster membership, and the interconnect — run to
  completion rather than being cut short, because stopping them is what releases the node's tasks,
  connections, and storage. A wait of the runtime's stop on a peer ends when failure detection judges
  that peer gone, which is why failure detection stops only after the runtime, and a task of an
  execution no save stopped that is still running once the shutdown timeout has passed is ended
  then, as [Saving What The Node Holds](#saving-what-the-node-holds) describes. A teardown that is
  still running once the shutdown timeout has passed goes on, and the node reports the step it stays
  on, as [Observability](#observability) describes. The interconnect drains its transport within the
  task grace period. Closing the node's databases synchronizes their journals and blocks until their
  background workers have left, so the services that own them are dropped last, as one job on the
  node's blocking runtime; a node that cannot take that job reports teardown `Abandoned`.
  A background worker whose flush or compaction failed never holds that close open; see [Terminal
  Teardown](#terminal-teardown).
- Once terminal teardown has finished, the process has the task grace period to exit: the jobs its
  protected blocking threads still run, the last flush of its trace export, the native runtime's
  blocking threads and the exit handlers of the libraries it loaded all wait within that one bound,
  as [Process Exit](#process-exit) describes.

Domain pacing never changes the physical length of any of them: a domain running a million times
slower or faster than real time reaches the same physical limits. The shutdown timeout is a node
capability, so each node applies its own, and the cluster's `DOMAIN_DRAIN_TIMEOUT` and
`ENTITY_GATE_DEADLINE` may not exceed the shutdown timeout of any member; see
[Node Settings](./node-settings.md).

## Fatal Shutdown

A fatal failure ends the affected node's run so its supervisor can observe the failure and peers
can recover from the last trustworthy durable state. Every fatal trigger enters one of three
dispositions: a **bounded fatal shutdown** (when saving what the node holds is still safe), an
**immediate controlled exit** (when local state or storage can no longer be trusted, or a startup
probe is stuck), or an **operating-system signal abort** (when a native cryptographic provider
aborts inside itself).

| Fatal cause | Disposition | Exit status or signal | What can be lost or left uncertain | How to identify locally | Owning chapter |
| --- | --- | --- | --- | --- | --- |
| Unexpected ending of gossip or a public listener | Bounded fatal shutdown (`--shutdown-fatal-timeout`, default `30s`; `0s` exits immediately) | `1` | If cleanup finishes within the deadline, behaves like graceful shutdown; if the deadline expires, work in flight and unsaved volatile state are lost | Shutdown records naming the failed service, then either `shutdown terminal-teardown phase finished` or forced-exit record on stderr | [Cluster Interconnect](./interconnect.md), [Node Settings](./node-settings.md#control-plane-and-session-capabilities), [Kubernetes Operator](./installation-kubernetes.md#shutdown-and-grace-periods) |
| Local node or consensus database open, read, iterate, write, sync, close or background failure | Immediate exit (no save, drain, handoff or ACK wait) | `1` | Work after the last durable checkpoint is lost; a write or sync that reported failure may still have reached disk and stays uncertain until recovery reads durable state | `fatal failure requires immediate process exit: cause=local node database failed ...` or `local consensus database failed ...` | [Errors And Diagnostics](./errors-and-diagnostics.md#local-database-failures), [Consensus Storage And Replication](./consensus-storage-and-replication.md#appended-batches), [External Cluster Chaos](./cluster-chaos.md#database-failure) |
| Storage fault (`EIO`, `ENOSPC`, `EDQUOT`, `EROFS`, `ENXIO`, `ENODEV`, `ESTALE`, `EFBIG`, `EUCLEAN`, `EREMOTEIO`) on a node-owned resource store, staging or installed-resource consumer file | Immediate exit (no save) | `1` | Staged files and retained backups in staging are lost; in-flight work behaves as after a crash; committed models and previously verified resource versions survive on healthy storage | `fatal failure requires immediate process exit: cause=node-owned file failed: <operation> of <file>: <os error>` | [Errors And Diagnostics](./errors-and-diagnostics.md#node-owned-files), [Resource Versions And Bindings](./resource-versions.md#failure-semantics-and-recovery), [Backup And Restore Architecture](./backup-and-restore-architecture.md) |
| Native panic on any thread, async task, blocking job or during shutdown; or a typed broken host invariant in resumed leader work | Immediate exit (no save, drain, handoff or teardown) | `1` | Work in motion and state modified after the last durable checkpoint are lost; acknowledged committed state survives | `fatal failure requires immediate process exit: cause=native panic ...` or `cause=broken invariant in <work>` on stderr | [Panics End The Process](./errors-and-diagnostics.md#panics-end-the-process), [Data-Plane Concurrency](./data-plane-concurrency.md) |
| Startup property probe still running when the detection timeout passes | Immediate exit during startup preflight | `1` | Nothing served yet; no store opened or listener bound | Detailed stuck-probe refusal written directly to stderr | [Node Settings](./node-settings.md#detected-properties), [Process Exit](#process-exit) |
| Mandatory ONNX Runtime library fails to load at startup (missing, environment/session creation fails, or FIPS image refuses an unqualified path) | Startup refusal before serving | `1` | Nothing served yet; no store opened or listener bound | Startup preflight error `this node cannot start without ONNX Runtime, which every node loads before it serves` | [Node Settings](./node-settings.md#native-libraries), [Runtime Nodes](./processors.md#inferencer), [Inferencer State And Recovery](./inferencer-state.md) |
| Secure random fill returns an error to Rust | Immediate exit | `1` | Work in motion and unsaved state are lost | `fatal failure requires immediate process exit: cause=...` on stderr | [Cryptography](./cryptography.md#digests-and-randomness) |
| Secure random fill aborts inside AWS-LC (`RAND_bytes`) | Provider abort (no application handler runs) | Terminated by OS signal (no exit status) | Same as `SIGKILL`; no local log line can be promised | Supervisor observes termination by OS signal | [Cryptography](./cryptography.md#digests-and-randomness) |

### Bounded Fatal Shutdown, Escalation And Simultaneous Faults

A fatal service failure starts a single deadline for the whole process. Nervix starts the clock
on the process monotonic clock when it detects the first failure. Closing admission, saving, moving
work, tearing down and exiting all share that one budget.

- **Default and override.** The default is `30s`. Set `--shutdown-fatal-timeout` or
  `NERVIX_SHUTDOWN_FATAL_TIMEOUT` when starting a node to change it. The startup log and
  `DESCRIBE CLUSTER` show the resolved value. Use `0s` to request immediate exit on a vital
  service failure. Managed Kubernetes nodes set `spec.fatalShutdownTimeoutSeconds` through
  [their cluster configuration](installation-kubernetes.md#shutdown-and-grace-periods), independent
  of the ordinary move timeout and Kubernetes `terminationGracePeriodSeconds`.
- **Early completion versus escalation.** When saving is safe and cleanup finishes before the
  deadline, the node exits promptly with status `1` (the supervisor still observes failure, never
  status `0`). When the deadline expires, a watchdog on its own operating-system thread ends the
  process with status `1`. A short diagnostic handoff of up to 25 milliseconds lets the node report
  the forced exit when output can take it. A blocked logger, stalled runtime worker, or library
  exit handler cannot hold the process open.
- **Simultaneous faults and signals.** The first fatal cause and earliest monotonic deadline
  survive every later report: a second fatal service failure never extends or replaces the first
  deadline. A fatal failure during an ordinary `SIGINT`/`SIGTERM` stop adds the fatal deadline to
  the stop already in progress. An immediate fatal condition (local database failure, node-owned
  file storage fault, native panic, broken host invariant, or secure randomness failure) interrupts
  every phase immediately, including an ordinary or bounded fatal shutdown already in progress. A
  repeated `SIGINT` or `SIGTERM` during a bounded fatal shutdown abandons cleanup immediately with
  status `130` or `143`. `SIGHUP` never stops a node and reloads nothing once any stop has begun
  ([Node File Reload](./node-file-reload.md)).
- **Startup-only native capabilities.** Every node loads ONNX Runtime once during startup preflight
  before opening stores or binding listeners, and optional GPU/CUDA capabilities (NVML and the CUDA
  execution provider) are probed once at startup with their outcome fixed for the run
  ([Native Libraries](./node-settings.md#native-libraries)). Graph binding, execution, recovery,
  relocation and placement never open native libraries after startup, so a missing or stalled
  library can never hang a serving node.
- **Recovery and peers.** Peers detect the stopped node through ordinary liveness and recover work
  using existing placement and durable state rules; fatal stops add no peer notification or
  replicated fatal-reason record. Acknowledged control-plane writes survive; writes whose storage
  call reported failure stay uncertain until recovery reads durable state; unacknowledged work in
  flight and volatile hot-path state are lost and redelivered according to each source's
  acknowledgement contract ([What Survives](#what-survives), [Restart And Recovery](#restart-and-recovery)).
  Real-process fault injection and packaged volume-failure evidence live in
  [Integration Test Lifecycle](./integration-test-lifecycle.md) and
  [External Cluster Chaos](./cluster-chaos.md#database-failure).

### Local Database Failures

A node keeps the runtime state of its graph nodes in its node database, under its data directory,
and its consensus replica in the consensus database inside it. The first genuine
failure of either one takes the immediate exit path, at startup, while serving, while saving and
while closing: an open or recovery that fails, a read, an iteration over stored values, a write, a
sync, the sync a database makes as it closes, and the storage engine's own background work, such
as a flush that cannot write its table. Nothing is saved, drained or handed off after it, and the
node waits for no acknowledgement, because what its disk holds is no longer certain. The process
exits with status `1` and reports which database failed, the part of it its owner was using, the
operation and the operating system's cause, without a path or a stored value:

```text
fatal failure requires immediate process exit: cause=local node database failed to write runtime state: no storage space (os error 28)
```

The part is runtime state, the consensus log, the consensus state machine, consensus snapshots,
or the database as a whole for an open, a close or background work, which reads
`local node database failed in background work: ...`. The owner of the failed operation reports
the failure where the storage engine returns it, before any caller sees the error, and the thread
that met it waits there until the process exits. So no caller can turn the failure into a warning,
a retry, a failed record or an acknowledgement, and a storage job whose caller stopped waiting
still stops the node. A failure in background work stops the node too while nothing else asks the
database for anything.

A write or a sync that reported failure may still have reached the disk, and one that reported
success before the failure stays where it is. The node never writes, syncs or reads again to find
out: the next start recovers from what really reached the disk, under the usual
[crash rules](./consensus-storage-and-replication.md#durable-write-path). Data that is simply
absent, a conflict, a refused memory or staging budget, a cancellation, a refusal from another
node and bad input keep their own typed answers and stop nothing.

### Storage Faults In Node-Owned Files

A node owns the files of its resource store, under its data directory, and of its snapshot staging
area, under its temporary directory. These are installed resource versions with their manifests,
archives and content; the copies it stages for an upload, a replication or a restore; and the
backups, received snapshots and sealed checkpoints it stages. When the storage under one of them
fails an open, read, write, sync, seek, rename, removal, listing or mapping, the node takes the
immediate exit path. It does not start the save phase, because the save would write to the storage
that just failed, and the thread that saw the fault waits for the watchdog instead of continuing.
The process ends with status `1` and the record
`fatal failure requires immediate process exit: cause=node-owned file failed: <operation> of <file>:
<operating system error>`, for example `read of resource manifest: Input/output error (os error 5)`.
The record names the operation and the family of file, never a path, resource or domain.

This rule also applies when Nervix checks or reads an installed lookup file, reads a WASM module,
compiles protobuf sources and imports, or reads the certificate material installed for a VHOST.
Ordinary validation failures, such as missing lookup files and malformed protobuf or certificate
material, are reported to the caller. An ONNX model or weights load failure remains an inferencer
error. ONNX Runtime can report a disk read failure as the same parsing error it uses for a damaged
model, so the node relies on storage faults reported by its own guarded operations.

The operating-system errors that count as a storage fault are an I/O error (`EIO`), a full disk or
filesystem quota (`ENOSPC`, `EDQUOT`), a read-only filesystem (`EROFS`), a missing device or stale
handle (`ENXIO`, `ENODEV`, `ESTALE`), a file too large for the filesystem (`EFBIG`) and, on Linux,
a corrupted filesystem or remote I/O error (`EUCLEAN`, `EREMOTEIO`). A disk that fills during an
actual write is a storage fault. Everything else keeps its ordinary meaning for the operation that
saw it and the node keeps running: an absent manifest or copy, which reconciliation fetches from
another node; an existing target; an interrupted call; a permission or per-process limit; and every
refusal Nervix raises itself, such as a malformed or truncated archive, a checksum that does not
match, a configured resource or staging quota reached before the write, or a cancelled transfer.
A fault on another node's disk, seen as a failed fetch, stays a fetch failure of the node that
asked.

Recovery is a restart on healthy storage. Startup removes the staging trees the failed process
left, as [Abandoned Preparations And Staging](#abandoned-preparations-and-staging) describes, and
the restarted node reclaims or fetches its resource versions as
[Resource Versions](./resource-versions.md#failure-semantics-and-recovery) describes. A node that
shares its process with others, as in-process tests run them, records the cause without ending the
process, and the operation returns its ordinary error.

Files the operator supplies are not node-owned either: certificates and keys, the inputs of
[storage keys](./storage-keys.md), and a configuration candidate a reload reads keep their
configuration errors and refusals. Files a connector keeps for itself, such as an emitter's
staging files or a client identity it writes for its driver, remain that connector's own errors.
The node's local databases follow their own [failure rules](#local-database-failures).

### Panics And Broken Invariants

A panic in a node's own code ends its process at once, wherever the panic starts: on the main
thread, in a task, in a job on a semaphore or the blocking threads, or during an ordinary stop.
Nothing is saved, moved or torn down after it, because the code that panicked may have left shared
or saved state half changed. The process writes one record to standard error and exits with status
`1`:

```text
fatal failure requires immediate process exit: cause=native panic thread=<name> location=<file>:<line>:<column> message=<"fixed text" | withheld> status=1
```

A panic in an ordinary stop therefore ends it with status `1`, not `0`. A blocked log consumer
cannot hold the process open: a watchdog exits 25 milliseconds after the panic whether or not the
record was written. [Panics End The Process](./errors-and-diagnostics.md#panics-end-the-process)
describes the record and where else a panic may be observed.

The leader's resumed work takes the same immediate exit when it finds a broken invariant expressed
as a typed impossibility, such as a resumed commit whose recorded progress contradicts its stored
plan. Before it exits, the node logs the work, such as the command or transaction it resumed, and
its record names the kind of work: `cause=broken invariant in <work>`. The next leader resumes the
same work. If the defect is deterministic, that leader ends the same way, and the control plane
stays down until a release that fixes the defect is running.

## Exit Status

| Ending | Status |
| --- | --- |
| Graceful shutdown finished: every unit moved, or no other node could take the units | `0` |
| Graceful shutdown finished, but units that could have moved did not move within the shutdown timeout, or their move failed: a cluster disruption | `1` |
| A public listener, cluster shutdown, or storage release reported an error | `1` |
| A controlled fatal shutdown completed, reached its deadline or required immediate exit, including a [storage fault in a node-owned file](#storage-faults-in-node-owned-files) | `1` |
| A [local database failed](#local-database-failures) to open, read, write or sync, as it closed, or in its background work | `1` |
| A native panic, or a broken invariant in the leader's resumed work | `1` |
| The native cryptographic generator aborted inside the provider | Terminated by signal, no exit status |
| Termination signal handlers could not be registered at startup | `1` |
| The [startup preflight](./node-settings.md#the-startup-preflight) refused the node before it bound a listener or opened a store | `1` |
| The node was refused as it joined the cluster, once its shutdown phases have run | `1` |
| A diagnostic node's deadlock diagnostics could not start | `1` |
| A diagnostic node reported an active deadlock among its tracked locks and recorded it | `3` |
| A diagnostic node reported a deadlock it could not record, lost findings, or outlived the budget for recording one | `4` |
| A command-line option or its environment variable holds a value the node cannot read, such as duration text that names no duration | `2` |
| Repeated `SIGINT` | `130` |
| Repeated `SIGTERM` | `143` |
| `SIGKILL` | Terminated by signal, no exit status |

A disrupted shutdown reports `the shutdown timeout passed, or a move failed, before this node's work
moved to other nodes: a cluster disruption` as its process error.

Every `SIGINT` or `SIGTERM` after the first abandons graceful shutdown. The process logs
`repeated termination signal received; abandoning graceful shutdown` with the phase it had reached
and exits immediately with the status a shell reports for that signal, whichever signal it was that
started the shutdown. No destructor, exit handler, or remaining phase runs. A repeated signal is
therefore how an operator ends a save or a teardown that does not finish, as a supervisor's
`SIGKILL` does.

A process that has not exited within the task grace period once its node stopped exits at once
with the status its shutdown chose, `0` or `1`, as [Process Exit](#process-exit) describes.

A forced exit, by a repeated signal or by that bound, writes its record before it exits, which
normally takes microseconds. When standard output has stopped draining, it waits at most one second
for that record and then exits with the same status without it, so a stalled log consumer cannot
keep the process alive.

A diagnostic node that reports an active deadlock ends the same way, immediately, whatever phase it
is in: its blocked threads hold work it can no longer finish. It describes the cycle on standard
error, records it as evidence, and exits with `3`, or with `4` when the recording failed, without
running a destructor, an exit handler or a remaining phase, as
[Diagnostic deadlock detection](./data-plane-concurrency.md#diagnostic-deadlock-detection)
describes. Its durable state recovers as after any forced exit.
[Execution Primitives](./execution-primitives.md#builds-modes-and-product-binaries) owns how the
diagnostic binary is selected and why it is a separate artifact from an ordinary release.

## Terminating Incarnation And Placement Eligibility

An **incarnation** is one process run of a named cluster node. A restart produces a new incarnation
of the same stable node name.

The first act of shutdown is to advertise that the current incarnation is terminating. That
advertisement belongs to the incarnation, not to the node name, and is carried by cluster gossip
rather than persisted. A restarted process is a new incarnation and does not inherit it.

Terminating removes the incarnation from consideration as a **new** placement destination. It does
not remove the node from anything else: the incarnation stays a live Raft voter, keeps its
interconnect listener and registered handlers, keeps carrying admitted relay work and
acknowledgements, and can still complete an ownership handoff that moves a unit away from it. A
node
that is shutting down does not leave the Raft membership, does not step down, and does not transfer
leadership away. It simply stops, and its peers observe it going silent.

An administrative **cordon** is the other eligibility control, and the two are independent:

| | Cordon | Terminating |
| --- | --- | --- |
| Applies to | The stable node name | One process incarnation |
| Set by | `CORDON NODE <node_id>`, and by `DRAIN NODE` | The process itself, at its first stop request |
| Stored in | Replicated consensus state | Cluster gossip |
| Survives restart | Yes | No |
| Cleared by | `UNCORDON NODE <node_id>` | Process exit |
| Visible as | `raft.cordoned_nodes` in `SHOW CLUSTER STATUS` | `terminating: true` in node status |

**Lost** is the third state that keeps work away from a node, and its owner is the leader: it records
that one run of the node is lost, and withdraws that, as [Judging A Run
Lost](./interconnect.md#judging-a-run-lost) describes. It belongs to the run, is stored in replicated
consensus state, and is visible as `raft.lost_nodes` in `SHOW CLUSTER STATUS`. No flow sets or clears
a state another owns: a node that stops is never cordoned or lost for stopping, and one that is lost
is neither cordoned nor terminating for it.

The filters compose when the scheduler chooses an owner: a candidate must be a Raft voter that is not
lost and is neither cordoned nor a terminating incarnation. `RELOCATE` and `DESCRIBE RELOCATION` apply
the same checks in a fixed order and name the first one that fails — not a Raft member, then not a
live Raft voter, then `node '<node_id>' is terminating`, then `node '<node_id>' is cordoned`.
The planning snapshot retains terminating live voters separately from the composed destination
set. A committed cordon cannot classify a live process as terminating, and a process with both
states retains its termination reason.

The planning fence uses those composed destination candidates. After the drain's cordon commits,
observing the former owner's terminating advertisement does not invalidate its pending move:
that owner was already excluded as a destination. Its live incarnation remains a required input,
so a restart or loss of that owner still invalidates the captured plan. Changes to other eligible
destinations and to the committed topology retain their own fences.

The terminating incarnation also enforces its exclusion itself. A leader plans from its own gossip
view, and gossip can still show a peer as eligible after that peer advertised terminating, as when
peers stop in the same moment. A terminating incarnation therefore refuses to prepare a planned
handoff for which it is the destination, before it validates the request: the preparation fails with
`destination node '<node_id>' is terminating`, and the refusal reaches the leader as that typed
answer rather than as text. The leader releases the unit's gate, plans nothing more onto that node
for the rest of the drain, and plans the unit onto another node; its report records the unit as not
moved onto the terminating node. When no other node remains, the unit stays with its owner with
nowhere to move. A handoff the incarnation prepared before it began terminating is refused the same
way when the leader asks the destination to confirm it, before the move commits, so a move held
after its preparation cannot place a unit on a node that is saving to stop. A move the destination
confirmed before it advertised terminating can still commit, and the unit is then saved with the
rest of the node's work.

### Cordon Preservation

A graceful shutdown that moves work away cordons the node so its own work does not come back to it
mid-drain, and clears that cordon afterwards. It records whether the node was **already** cordoned
before it started, and clears only a cordon it set itself.

An operator cordon therefore survives shutdown and restart. A node cordoned by an operator, stopped,
and started again comes back cordoned. When the node never requested its moves, because the
shutdown timeout passed before it observed a leader, nothing was cordoned and nothing is cleared. A request the leader may have received counts as requested, even when its answer never
arrived, so the node still clears the cordon that request may have set.

### Releasing The Drain Cordon

Releasing the cordon is one consensus write, made by the leader: by the node itself while it leads,
and otherwise by the leader it asks over the cluster interconnect. The stopping node waits for that
write for what remains of the shutdown timeout, and for at least four Raft heartbeats, one second by
default, when its moves used the whole shutdown timeout, so moves that timed out still clear the
cordon their request may have set. A consensus write that takes seconds on a loaded worker therefore
still completes the release.

That wait applies while the stopping node and the voters that are live and not terminating form a
quorum, so the release can commit without voters that are stopping too. When they do not, as when
the whole cluster stops together, the release keeps only that four-heartbeat grace: only voters that are
about to stop could commit it, and waiting longer would only delay the stop of the last node of a
cluster that is going away. The node judges this from its own gossip view, leaving out any node its
requests found had left the cluster, and judges it again every tenth of a Raft heartbeat while the
release waits: voters it saw as staying when the release began may by then have been heard to be
stopping too, and from then on the release keeps only the grace.

The release runs once the node's moves have ended, and its outcome does not change theirs.
Placement still excludes the node once the release commits, because its terminating incarnation is
not a placement candidate whether or not it is cordoned.

A stopping leader writes the release itself and waits until a quorum has committed it, so the
release survives the node's stop like any other committed entry. It does not transfer leadership
first: the release would still be one consensus write, and every stop of a leader would add a
leadership change before its drain. A leader that loses its leadership while it writes the release
answers as a node that does not lead, and the stopping node asks the leader it observes next within
the same bound; clearing a cordon twice is harmless.

A release request that the leader does not answer, as when the leader stops or leaves the cluster
while it handles the request, is asked again of the leader the node observes next within the same
bound; the node logs `the leader did not answer this stopping node's request, so the node asks the
leader it observes next within its shutdown timeout` once for each leader that does not answer.

When the release does not complete within its bound, the node logs `timed out clearing shutdown
drain cordon` with the `timeout` it waited and continues to terminal teardown. A leader that refused
the release is logged as `failed to clear shutdown drain cordon before graceful shutdown`, with the
same result. What the cordon becomes then depends on
the write:

- A leader on another node that received the request finishes it in a service task of its own, so
  the cordon still clears after the stopping node stops waiting.
- A release the stopping leader appended but had not committed survives only if the node that leads
  next holds it in its log, and that leader then commits it.
- A release that never commits leaves the cordon in replicated state. The node starts again
  cordoned, exactly as after an operator cordon: `raft.cordoned_nodes` lists it, it takes no new
  placements, and `UNCORDON NODE <node_id>` clears it once the cluster has a leader.

## Stopping Intake

Stop admission closes the node's public surface. It stops accepting on the session gRPC, connector,
observability, and console listeners and closes the client connections those listeners had accepted.

Closing admission ends every session the listeners carry, native gRPC and console alike. Each
session is told that the server is shutting down: it writes `SessionEnding` with reason
`ServerShuttingDown` after the replies already queued for its client, and that ending is its last
frame. The native exchange then ends with gRPC status `OK`, and the console WebSocket closes
normally. Outstanding commands still need their own outcome. A client reconnects and recovers
them under their original execution references.
Ending a session never waits for its client to read anything: the session stops at once, its
subscriptions stop and release the relays they held, and every request it had not yet admitted is
cancelled before admission and never begins an effect, so the client can send it again, with the
same execution reference, to another node.

An upload, a restore or a backup download call on the native gRPC listener ends at once with status
`UNAVAILABLE`: it reads nothing more from its client and admits nothing more, so a resource upload or
a restore whose archive is still arriving is never installed, and a download stops sending its
archive. Its client sends the call again to another node, as it does after a transport failure. A
restore admitted with its whole archive, and an upload whose installation already began, go on
without their call. An authenticated upload held open at any point of its progress — before its
first message, between chunks, or trickling chunks indefinitely — is cancelled this way and does not
delay the exit. A backup download or a restore stream that the web console carries over a WebSocket
of its own ends at once as well, with close code `1001`.

The gRPC listener's connections are not cut when admission closes, because their sessions still have
endings to deliver. The listener's server stops accepting connections and tells each connection it
accepted to take no new call, and each connection closes once the calls it carries have ended; a
call that reaches the server even so ends at once as above. A connection can outlive its calls only
when its client reads nothing, so that an ending or a status cannot be sent. Shutdown therefore
gives the listeners the cooperative task-stop grace and then cuts
every connection still open, which its client sees as a transport loss. `--shutdown-task-grace-period`
sets that grace, two seconds by default. Listeners that have not closed one more grace period after
their connections were cut are aborted, and stop admission reports `Abandoned`. No client can hold
the save or the process open for longer than those two grace periods. [Node Stop And Restart As A Client Observes
Them](./client-session-protocol.md#node-stop-and-restart-as-a-client-observes-them) describes what a
client sees at each ending and what it recovers.

Work that a session command had already admitted keeps running while the listeners close: its
session stops waiting for it, and no reply follows for it. Once the listeners have closed, the node
is turning off, and it takes part in no service work any more. It logs `this node is turning off and
stopped taking part in service work` with how many such tasks were still running, and each of them
ends at its next await: a transaction commit, a command, a restore or a resource upload's recovery,
and the coordination the node runs for the cluster, such as acting as leader for another stopping
node. The node waits for every one of them to end before it begins its save, so none of them sees a
later step of the stop and none records an outcome of its own about the node stopping. Their
replicated progress survives, and the recovery that completes a stopped node's work resumes each
from its recorded step, after a restart or by the leader that follows, so a cancelled commit's
transaction reaches `COMMITTED` after the node restarts, and a `START` that waited for a node its
node rules admit goes on waiting on the leader that follows. A leader that is turning off
answers another stopping node's request to move its units as a node that does not lead, so that
node asks the leader that follows, within its own shutdown timeout.

The end of a planned move's hold is no service work, because records wait behind the hold on every
node that takes part, this one included, and its save waits for those. A leader whose move ends with
its service work still releases the hold on every participant, and a participant that stops still
ends its own once it runs what the move committed ([The Hold Of A Planned
Move](control-plane.md#the-hold-of-a-planned-move)). Both go on until terminal teardown.

The terminating node then stops new intake on **every** one of its ingestors, including endpoint and
Syslog ingestors that serve on every node and ingestors whose scheduled owner did not move. Its
generators stop producing. Intake never reopens: there is no resume path out of a shutdown.
If a broker-style ingestor is still resuming, the host cancels that pending resume when shutdown
arrives, drops its DNS, socket and handshake work, and closes the ingestor before exiting. A quiesce
change also cancels an in-progress resume so the next loop turn observes the new intake state.
A broker read in flight when intake stops is cancelled, never dropped: the ingestor returns what it
already took from its transport, the host takes that in as a payload already received, which still
dispatches, and only then suspends the ingestor. A read the ingestor's final stop meets is taken in
the same way before the ingestor closes. See
[Interrupted reads](./connector-contract.md#interrupted-reads) for how each ingestor ends a cancelled
read.

Ingestor-instance readiness retirement is final and names the ending host's exact handle. Shutdown
retires installed readiness before withdrawing the registry. Terminal domain execution teardown
cancels its relay channel publication after owned tasks stop; retained producer or channel handles
then reject further dispatch and cannot attach to a restarted execution.

This intake stop ignores `ON QUIESCE`. That clause governs what an external system experiences
during a resumable hold — a model alteration, a domain pause, or memory-pressure shedding — where
the ingestor will run again. Shutdown and ownership handoff are not resumable, so polling and
endpoint admission simply stop, and no `SUSPEND`, `BUFFER`, `DROP`, or `REJECT` policy is applied on
behalf of the stop. An endpoint refuses new requests outright, without offering a retry delay.
During a pause an endpoint can keep a request waiting for resume. A stop ends the wait and
discards the body if it is still in the pause buffer.

The end of an endpoint ingestor and terminal table clearing end the ingestor's seats and withdraw
them. HTTP requests and WebSocket sessions that retained a route then find no intake on later
admission, and no replacement ingestor takes a seat that ended. An ingestor that stops leaves a
stand-in that admits into its quiesce. A node's termination engages the quiesce of every ingestor
with its shutdown cause, which refuses whatever the mode, so the stand-in refuses too, and an
ingestor that the termination cuts off leaves none. A request already holding an intake lease may
finish within the listeners' grace period. Endpoint definitions and intake leases are volatile
publications and are reconstructed from the installed revision on startup.

The HTTP and HTTPS listeners stop accepting connections and ask their existing connections to
finish active responses. The admission token also wakes held endpoint ACK waits, before the save
starts. Connection joining is bounded by the listeners' grace period; an uncompleted request body
never extends it. A TLS connection whose handshake has not completed is cancelled at admission
stop.

For endpoint `MODE ACK`, intake stopping also resolves held replies as unavailable immediately,
using the existing client `outcome_unknown` / `interrupted` outcome and the configured retry delay.
The waiter observes the quiesce publication before ingestor close and also observes exact lifetime
ending. This ends the response wait, not admitted graph effects: downstream work may still finish
during the save. A sender that retries must allow duplicate effects. Unacknowledged endpoint requests
retain their admission-only response boundary.

Payloads already admitted continue through their routes.
Each ingestor host retains the quiesce publication it observed before awaiting dispatch. Its next
change wait compares against that publication after registering the waiter, so a shutdown or
ownership-handoff engagement during dispatch is observed on the next loop turn even when the
notification arrived before the wait began.

A [client ingestor](./ingestors.md#client-ingestors) stops intake the same way: from the moment
intake stops, a batch that arrives or waits unadmitted is refused as `draining`, which its producer
must not send again to this execution, while admitted batches continue through their routes. A batch
still being decoded when its ingestor stops is refused then, without waiting for its decoding.
Closing the node's sessions detaches the producers they held; their admitted batches still come to
rest. Producers another node forwards here stay attached through the save and learn every outcome it
decides.
Terminal teardown then ends every producer still attached with `shutting down`, reporting each batch
whose acknowledgement is still unresolved as of unknown outcome with cause `interrupted`.

A raw quiesce buffer is not part of the save. Payloads that a `BUFFER` mode retained during an
earlier hold and no copy of the ingestor has delivered yet are outside runtime graph work: a
shutdown does not replay them, the save reports them as cut, and they are discarded and counted as
dropped when the ingestor stops. A retained payload whose unfolding was still waiting for a
data-path permit stays in the buffer, so the stop ends that wait at once and discards it with the
rest. A live payload an ingestor handed over, such as a batch it read, a paced poll or a WebSocket
endpoint frame in `MODE NO ACK`, whose unfolding is still waiting for a data-path permit is work its
ingestor admitted, so the save waits for it like work already admitted into the graph, and so is a
client producer's batch from its admission until its rows are handed to the ingestor's routes. A
payload the stop of its ingestor still finds waiting, with none of its messages decoded, is not
delivered and its positions stay unconfirmed: a transport that keeps positions presents it again,
and one that keeps none loses it with the rest of its ingestor's in-flight input.

## Saving What The Node Holds

The save begins once stop admission ends. It brings every domain the node runs to rest by the rule a
domain's `STOP` drains by, cuts the held work, and stops every domain's execution, which writes its
final checkpoints, so what the node holds is on its storage when the save ends. It has no limit of
its own: it waits only for work in motion, and never for held work. The node logs `closed local
intake; saving what this node holds` with the number of domains it runs as the save begins, `the
work in motion on this node rests` once it does, and `this node saved what it holds` at the end,
each with the time it took.

**Installing until the node rests.** While its work comes to rest, the node goes on installing the
committed state, because work in motion can wait for an installation. A record whose partition moved
asks the partition's next owner only once this node installed that owner ([Moving a parametrizer
partition](data-plane-concurrency.md#moving-a-parametrizer-partition)), and a relay a planned move
closed opens again only once this node runs what the move committed ([The Hold Of A Planned
Move](control-plane.md#the-hold-of-a-planned-move)). An installation can replace what a domain ran,
so every domain comes to rest again after one that ended. Once all of them rest, the save takes the
node's installation turn: it waits for the installation already under way, and none begins after it.
Under the turn the save never waits for work in motion, which could wait for an installation in its
turn. It looks at every domain again, and gives the turn back and drains on when it finds work in
motion, or an installation that ended since the domains rested. Otherwise it keeps the turn for
good, so the node installs no newer revision while the save stops its executions. Only a WASM state
reset under way still applies the revision it committed, which takes no turn.

**Closing intake.** The stopping node closes its local ingestor intake at the start of the save.
Kafka and other ingestors stop taking new input, and generators stop producing. A payload already
admitted and its acknowledgement chain continue through the installed relays and emitters. The
local intake closure is permanent for the stopping process.

**Every domain reads as stopping.** From the moment the save begins, every domain the node holds
reads as stopping on the node, as a domain's `STOP` makes it read on every node, whatever the
domain's committed status; a domain the node installs while it saves reads as stopping from its
start. An emitter that a flush finds waiting for a retry completes the flush at once, and one whose
publish or commit fails during a flush hands its records to its retry schedule rather than retrying
inline. A flush or a commit that was already waiting out a retry of its own as the domain began to
stop hands them over at that moment.

**What waits behind a retry or `REQUIRED WAIT`.** While the domain runs, an emitter that retries a
record, or an emitter or reingestor waiting on `REQUIRED WAIT`, leaves its further input in its
relays, and the routes and ingestors before them wait for room. What the save does with that input
depends on whether the domain goes on without this node:

- **The domain ends with this node.** No other node can take this node's work, and none that stays
  runs a part of the domain. The emitter or reingestor takes that queued input as well, as it does
  for a `STOP` of its domain, so the batches behind the retried or waiting one, in a relay, in a
  route or in an ingestor's hand, reach the emitter or reingestor in arrival order and rest there.
  Neither a destination that is down nor missing required state therefore holds the save open.
- **The domain goes on elsewhere.** The emitter or reingestor leaves that input where it is. The
  other nodes keep what they hold for it until its next owner runs and delivers it; a record taken
  now would only be cut with the rest of the save. A batch this node itself still holds for an
  emitter whose destination is down, or for an emitter or reingestor waiting on `REQUIRED WAIT`, on
  this node or on another, keeps the save open until that consumer can take it.

Every domain goes on elsewhere while another node can take new work. When none can, because each of
them is cordoned, lost or stopping too, or there is none, a domain goes on only where a node that
stays runs a part of it, as a cordoned node goes on running the units it has. The same holds when
too few of the cluster's voters stay to commit which node takes the work. An ingestor that every
node runs, such as an endpoint's, is no such part, since the relays it fills end with this node. A
request another node's endpoint takes in while this node saves therefore reaches those relays as
usual, and the save cuts it with the rest.

The node reads this as the save begins, follows every change of it while it saves, and logs both at
`info`. So once the last of the other nodes begins to stop too, the emitter takes its input after
all. A node that left before this one heard that it stops counts until `node-unavailability-timeout`
shows that it is gone, which delays the save by that time at most.

**Letting the work in motion come to rest.** While the save runs, the node's relays, processors,
emitters, and acknowledgement paths stay alive, and so do the supporting services that work
depends on: the domain clock and its progress delivery, the installation and activation of the
committed schedule, runtime-state replication and checkpoints, the end of the holds of planned
moves, and the interconnect listener and its
handlers. Work admitted before the listeners closed can therefore still take execution snapshots,
wait on logical deadlines, and reach its emitters.

Nervix force-flushes ingestor route buffers, processor collections and route buffers,
message-error routes, reingestors, and emitters, whatever their `FLUSH EACH` cadence, until nothing
remains in motion: no relay batch a consumer takes, no runtime-node work item, no emitter buffer
its next flush publishes, no publish on the wire, and no acknowledgement on its way to its source. A
stopped or extremely slow domain clock
cannot hold rows out of the save, because the force flush does not wait for a logical cadence to
come due. The save registers with every owner of its domains' work before it looks at them, and
looks again only when one of them announces that work left (a count fell, a relay handed a batch
on or a consumer took one, a force flush finished, an ingestor's quiesce changed, an emitter's retry
began or ended) or that an owner came or went, never on a timer. While a domain holds work in
motion, the save starts a force-flush generation unless one is running, and another only once work
moved since it requested the previous one (a count of work fell, a relay took or handed on a batch,
or work arrived where a flush releases it, which also wakes the save), so a publish on the wire
costs the save one generation rather than one for every look. Such an arrival counts
only while a drain observes it, so a save that registers afresh, as a newly applied revision or an
emitter task that comes or goes makes it, flushes again while a domain holds work. A batch an ingestor's route hands to its branch execution
stays counted until the root relay holds it, so the save never reads a node as resting while such a
batch is on its way. The rows an ingestor decoded in `MODE NO ACK` count the same way until a flush
handed them to their routes.

An acknowledgement counts from the moment the node settled a row's outcome until the row's source
has it. For a payload an ingestor here read, that is once its transport answered for the positions
the graph acknowledged. For a row another node forwarded, it is once that node took the outcome. So
a domain rests on the node only when its ingestors confirmed whatever was delivered, and when no
other node still has to hear from this one. A slow transport costs the save time, never a
confirmation. The save registers with the count of those endings, so the last one wakes it. No
flush moves an acknowledgement on, so one on its way starts no generation.
[Acknowledgements On Their Way](./data-plane-concurrency.md#acknowledgements-on-their-way) describes
the counts.

An emitter force flush publishes a partial batch without waiting for either batching limit to be
filled. Prepared attempts keep their original bytes and source members through the save. A
batch-policy change drains that work before activating the replacement policy, and a failed
pre-commit drain leaves the previous task responsible for it. These buffers and member maps are
volatile; terminal cancellation never treats an unanswered member as delivered.

Window processors are the one exception to that release. A force flush purges timed-out aggregate
state but emits only windows that have met their declared `WIDTH`. The last flush of a stopping
branch emits none, because the relays end beside it: a window that is due by then stays in its final
checkpoint, and the next task of the branch sends the result. A partially filled window is not
emitted early by a shutdown, so its rows do not reach the emitter. The window confirmed each row as
it admitted it, so its retained rows hold no acknowledgement for the drain to wait for and nothing
about them is cut. The branch's final checkpoint, a final copy of the window, keeps the retained
rows for the next task of the branch to restore, and no source sends them again.

An ownership handoff publishes the remaining window for the destination to restore. Evicting a
branch has a different endpoint: the branch sends a result it [still
owes](./data-plane-concurrency.md#ownership-handoff-drain-before-freeze), if there is one, and then
drops its retained rows and aggregate state before the final checkpoint, so a later branch with the
same key begins with an empty window.
The lifecycle checkpoint carries each branch incarnation; window restore accepts retained state
only from that same incarnation. A restarted owner resumes those incarnations before it accepts any
input; see [Restoring Processor Branches](#restoring-processor-branches). A lifecycle checkpoint can
be older than the windows its branches saved. The owner then resumes the incarnation that a key's
present branch replaced, and leaves the present branch's window as it is: neither that incarnation's
checkpoints nor its eviction publish over it. The present branch, which the owner builds again for
the key's next record, continues the window it saved; see [The lifetimes of a branch
key](./data-plane-concurrency.md#the-lifetimes-of-a-branch-key).

The save ends with a confirmation pass. After a flush generation observes no work in motion, one
more generation must also observe none, and no relay may have admitted or handed on a batch, and no
acknowledgement may have set out, since it was requested, so work that an upstream node publishes
after a downstream node finished its own flush is not left behind. A domain rests only when that
confirming generation completes that way. A participant counts as at work while it handles the
generation. The save therefore takes the count it compares with before it requests the generation,
and judges the domain only once every participant completed it.
Quiesced backup applies the same admitted-work view to its selected domain across all live nodes.
Like the save, it asks a node for a draining generation only while that node holds admitted
work, and it requests a separate cluster-wide confirming generation before capturing checkpoints.
Parked `REQUIRED WAIT` messages do not hold that cut open, the rows windows retain hold no
acknowledgement, and a failed drain resumes the domain. The cut captures retained window rows as
window state, a final copy of each window.
When a parked message has crossed nodes, remote ACK progress carries its parked state back through
the ingestor's acknowledgement chain. The drain excludes that chain while the message is parked;
resuming it reactivates the chain, and only a terminal ACK completes the ingestor attempt.
Every flush generation and every state poll re-evaluates a parked message against the state
present, and a message whose dependency is still absent stays parked throughout that read. Its
chain never reads as active work while it is re-evaluated, on its own node or at the node that
admitted it, however long the read takes, so the confirming generation's own re-evaluation cannot
restart the confirmation.

Work keeps moving while the save looks for it, so "nothing in motion" is an exact observation rather
than a series of separate reads. Each observation reads the domain's outstanding force-flush
obligations first, so a flush it sees complete has also left everything it released or resumed
visible to the reads that follow. It reads every relay's admission sequence before and after the
other counts, and a relay that admitted a batch in between counts as work still moving: a batch that
reached a relay or a node only after the read that would have counted it there entered some relay
while the observation read. [Node quiesce accounting](./data-plane-concurrency.md#node-quiesce-accounting)
describes the counts and the order of the reads.

Each domain therefore advances independently through three states:

```text
  intake closed on          a generation requested with no work in motion
  every ingestor            completes with none visible and nothing moved
        |                                   |
        v                                   v
    Releasing  -----------------------> Confirming ------------------------> Rested
        ^                                   |
        |   work in motion became visible,  |
        |   or a batch moved meanwhile      |
        +-----------------------------------+
```

An installation that ended meanwhile sends every domain back to `Releasing`, and so does work in
motion that becomes visible in a domain that rested, because the save goes on only once every domain
rests at the same time. Entering `Confirming` puts timed processor units (windows and WASM guests)
to rest and holds branch expiration on this node until it stops: any timer turn that had already
started before observing rest shows in the re-observed view and returns the domain to `Releasing`,
while any result that falls due afterwards stays in the branch's saved state for whoever continues
the domain.

The save puts no time limit on this wait. A domain that never rests, because a step never returns
or a disk stops answering, holds the save until the platform that supervises the node ends it. So
does a record that waits for the end of a planned move on a node cut off from the cluster's
majority, because only the majority can say whether the move was committed. A record that needs an
answer of another node waits while the connection to that node is broken, until it returns or the
node leaves the cluster. The same holds for a partition of this node that takes a key over from
another node, whichever node the key's record waits on: the save stores the partition's branches
only after that.

While a change of a Kafka or Pulsar topic's partition count moves keys, a record can also wait in a
graph node until every node that runs a unit of it has said whether it has the record's key, and
then until [the unit the key belongs
to](data-plane-concurrency.md#records-of-one-key-in-two-partitions) has taken it over. The save
waits for such a record as long as each of those nodes is there, or another one can still take its
units over. Once one of them has left and no other node can, as when every node stops at once,
nobody is sure to answer any more. The node then refuses the record: an ingestor with external
acknowledgements redelivers it after the restart, and an ingestor in `MODE NO ACK` loses it. So do a
relay's materialized state and a `DETACHED` graph node, which take a record without holding its
acknowledgement back. What the node remembers of the key is saved with the rest, so the key can
still move after the restart.

Two more kinds of record hold the save today, and each has a task that ends the wait:

- **A record of a branch whose partition's owner has left, while no other node takes the partition
  over.** This happens when every node stops at once: what is left of the cluster names no next
  owner, and the record waits for one. [Let a server finish its last records when all servers stop
  at once](https://app.clickup.com/t/1k5v1m79893).
- **A record of a route that a change of its domain is ending, when the record's partition moved
  after that change was committed.** The node installs the partition's next owner only after the
  change, and the change waits for the route. [Let a server finish dropping an ingestor after a
  partition moved meanwhile](https://app.clickup.com/t/1k5v1m797r2).

**What the save does not wait for.** Held work, which only a timer or further input could move,
never holds the save open:

- **Pending `REQUIRED WAIT` records.** A message suspended on absent materialized state cannot
  finish, because the dependency is not there. Every force flush retries it against the state that
  is present before completing. In an emitter or reingestor, queued batches behind the waiting one
  rest in the same ordered queue once the domain ends with this node.
- **Records an emitter holds for a retry.** Its destination did not take them, and only its retry
  schedule would send them again. The records that waited behind them rest there too once the
  emitter took them, which it does when the domain ends with this node.
- **Rows a reorderer holds until their release time, and records a correlator holds until their
  partner arrives.**
- **Relay batches held because a consumer has no assigned node.** When an internal reconfiguration
  (such as cordoned or stopping nodes) leaves a consumer of a relay unplaced, the relay owner holds
  its batches under backpressure rather than confirming delivery. During a node save or domain
  `STOP`, those batches count as held (`relay_batches`) so the save finishes without hanging and a
  cancelled `STOP` keeps them intact; when teardown ends the relay owner, their acknowledgements
  fail with `ConsumerUnplaced` so sources with external acknowledgements keep their positions and
  redeliver them after restart.
- **Outstanding force-flush obligations.** They are the mechanism of the save, not work waiting
  inside it.

**Closing the sources.** Once every domain rests and no installation can begin, the save stops every
ingestor. No acknowledgement is on its way then, so no ingestor still has a position to confirm on
its transport. Other nodes go on sending records into this node's relays while the ingestors stop,
so the save looks at every domain a second time, and gives the installation turn back and drains on
when it finds work in motion. From the look that finds every domain at rest until every task of
every domain is told to stop, the save waits for nothing, so no domain runs on, taking in what other
nodes send it, while another one ends. A record that still arrives in between does not wait for the
next owner of its partition, which this node no longer installs: what was told to stop asks no owner
about a branch and goes by the branch table its node holds, as described below.

**What the save cuts.** The last look shows held work alone. A publish that a retry put on the wire
since the domains rested is work in motion, and so is the acknowledgement it sends on its way. The
save therefore drains on until the destination answered or its client's own request deadline passed,
and until that acknowledgement reached its source. A slow transport costs the save time, never a
confirmation. The save then lists, domain by domain, what stopping the execution is about to cut, in
the same step that tells the execution to stop. Only what the emitters hold is recorded later,
because a destination can still come back. An emitter goes on retrying until the save ends its task.
It then lets an attempt on the wire run to its outcome, within the domain drain timeout, begins no
other, and counts what it still holds. A record its destination confirmed is therefore never reported
as cut. The node's ingestors have ended by then, so a source with acknowledgements may send such a
record once more after the restart. From the moment the node lists what the rest of a domain holds,
a record that fails in an emitter reaches no `ON … ERROR` arm, which could only send it into a graph
that ends. It counts with what the emitter still holds. The node reports each cut at `warn` with its
`domain`, `entity_kind`, `entity`, `kind` and `items`:

| Log message | Kinds | What was cut |
| --- | --- | --- |
| `graceful shutdown cut held work that has no saved form yet` | `required_wait_messages`, `emitter_undelivered`, `reorderer_rows`, `correlator_records`, `relay_batches`, `node_batches` | Held work, listed where it rests. The two kinds of batches name held work that moved on after its domain rested, such as a reorderer's rows whose time came, or records an emitter gave up while one of its error arms was at work on them |
| `graceful shutdown ended an ingestor's session and cut the payloads its pause retained` | `ingestor_pause_buffer` | Payloads an ingestor's quiesce buffer still retained at the stop, for a hold still open or from an earlier one |
| `graceful shutdown cut work that was still in motion as it saved` | `publish_on_the_wire`, `relay_admitting` | An attempt a retry began after its domain rested and whose destination had not answered when the domain drain timeout passed, so it may have taken the records reported as undelivered beside it, or a relay that took a batch while the node looked at what it would cut |

What is cut is negatively acknowledged when the domain's execution stops: an ingestor with external
acknowledgements redelivers it after the restart, and an ingestor in `MODE NO ACK` loses it. A
window's retained rows are not cut: the window confirmed them as it admitted them, and its final
checkpoint keeps them. The rows a reorderer holds are cut although the node saves them while it
runs: that copy continues them after a crash, and a stop that refuses the rows to their sources
replaces it with an empty one. These are the same cuts, by the same kinds, as a completed domain
stop's report names.

A correlator saves copies of the records it holds, but only for a server that is lost or an ending
that leaves it no time. The save here cuts those records and empties the copy, so a restart never
brings back a record beside the one its ingestor redelivers. [Graceful Lifecycle
06](https://app.clickup.com/t/86bd1jt22) will let the save keep them.

**The final checkpoints.** Every domain's execution then ends, one domain after another, as a
completed domain stop's teardown ends it: each emitter finishes what its client holds within the
domain drain timeout, every task ends, and every placement writes its final checkpoint.

Each scheduled parametrizer partition has a background task that expires idle branches and
publishes its branch table to follower nodes, and the task that offers the partition's registry to
its replicas as branches are created ends with it. After the graph's tasks end, the stop ends this
background task and writes the partition registry's last membership and activity order. It does
this before waiting for the domain's final checkpoint writes. The task cannot keep a stopped node's
database open, and a restart or promoted replica reads the last completed branch registry.

A WASM processor branch keeps the acknowledgements of its latest guest callback open until the guest
has saved and the branch holds that state in memory, and its callback holds the work it took until
then, so the node's save waits for the callback as work in motion. It waits for no disk and no
replica at that point: the branch's newest state reaches the disk with its final checkpoint, once
the branch's task has ended. A guest that cannot save negatively acknowledges what its callback
held.

No task has a stop limit of its own. Runtime teardown waits for each processor task, and each
processor task for each of its branch tasks, until it has finished the work in its hands and ended,
however long that takes: only the whole operation has a time limit, and the operation that tears a
domain down decides how its tasks end. A parametrized ingestor or reingestor route finishes the
delivery of every branch the same way: the save stops it as a completed domain stop's teardown
does. A task still stopping after the node's `--runtime-stop-report-after` (two seconds by default)
is reported once at `warn`, as `... is still finishing the work it holds; waiting for it`, and
waited for further; the setting decides only when that report is written and never ends a stop.

A processor or a parametrized route that still holds input when the domain's plan has left the node
can no longer ask the owner of a branch's partition about that input, and it waits for no answer.
The branch table the node holds of the partition decides instead: input of a branch the table names
is processed, and any other input is refused, so its source sends it again. The node keeps those
tables until every processor and route of the domain has ended. [Branch-Owned
Runtime](branch-owned-runtime.md) describes the rule.

A processor finds input in that state only when its domain is taken down without a completed drain,
or when a record another node sent arrives just as the drain ended. The relay behind the processor
ends in the same teardown, so it can refuse what the processor still delivers. The source sends such
a record again, as it does one whose acknowledgement no longer reached it, so a record can arrive
twice. A deduplicator that already [remembers the
record](data-plane-concurrency.md#pass-through-and-terminal-nodes) drops the repeated copy, and the
record is then lost.

An enforced stop ends every task at once instead: a delivery a parametrized route still holds is
cut, a processor task ends together with every branch task it holds, and what an ingestor's source
has in hand is cut wherever it is on its way to the ingestor's routes. An emitter or an ingestor's
source is waited for even then: the enforced stop already told it to end at once and left it nothing
to finish, and it ends promptly on its own, closing its outside system's client within that client's
own declared deadlines rather than being cut before its close confirms what was already settled.

Terminal teardown of an execution no save stopped ends every parametrized route at once, as an
enforced stop ends it: a delivery it still holds, such as one to a peer that is stopping with this
node, is cut, as the save's cuts are. Its tasks still finish the work in their hands, as a graceful
stop lets them, so a window or deduplicator branch publishes its state as it stops, but only within
the limit of the node's termination: the shutdown timeout, counted from the end of the save. Its
emitters and its ingestors' sources are waited for within that limit too. A task still running when
that limit passes is ended at once, and a processor task together with every branch task it holds,
and each task ended there is reported at `warn`, as [Observability](#observability) describes. A
WASM branch still in a guest callback therefore never outlives its node: it cannot keep the node's
runtime database open past terminal teardown, save its guest, or settle acknowledgements
after the node stopped. Its unreleased acknowledgements are negatively acknowledged, and a restart
finds the state its guest saved before that callback, as far as its snapshot task wrote it.

A deduplicator, window, stateful inferencer, reorderer or WASM processor branch also has a snapshot
task, which writes what the branch published last on every snapshot interval and once more as the
branch stops. That task belongs to the runtime, not to its branch task, because it goes on after it:
a branch ended at once by the limit of the node's termination, before its own stop was reached,
published nothing as it went, so what it published before is the newest state a restart can restore,
and the snapshot task still writes it. A branch that stops gracefully publishes its state first and
waits for that write itself; a WASM branch published it with its last callback. A branch ended at
once does not wait, so the stop of its domain waits for it instead. A reorderer branch that stops
gracefully publishes that it holds nothing, and that write ends before any row the stop cuts is
negatively acknowledged, so a restart never finds a row that its source also sends again. An
enforced `STOP` of a domain writes nothing more: each branch keeps the last snapshot it took, as [A
Domain's Stop](#a-domains-stop) describes, and a reorderer branch leaves its last publication as it
is, also when it ends by itself before the teardown reaches it.

The state a node keeps for a scheduled node's placement has a checkpoint writer of the same kind:
the materialized records of a relay, on its owner and on each replica, the offsets of a Kafka
ingestor that keeps them by domain, and a node's branch-aggregated state. The writer writes the
state on every snapshot interval and once more when the domain stops, and it belongs to the
runtime too, so no stop of a task ends it. It makes that last write only once every task that
changes its state has ended, such as a materialized relay's state task, which goes on applying
what the relay still delivers as it stops, or a replica's poll of its owner. The checkpoint
therefore holds what the state held last, not what it held when the stop was first published. A
reassignment that replaces a placement's runtime ends its writer without that write, as it ends
the placement's other tasks.

Once every task of a stopping domain execution has ended, the stop tells each checkpoint writer of
the domain to make its last write, then waits, with no grace, for those writes and for the last
write of each of the domain's deduplicator, window, stateful inferencer, reorderer and WASM processor
branches, and only then completes. `STOP`, a rebuild of the domain's execution and runtime teardown
alike therefore never leave such a write running after the domain's stop, and a stopped domain's
stored checkpoints are what its state held last. A [stopped backup
cut](./backup-and-restore-architecture.md#cut-kinds) and a restart read them, and the next `START`
resumes its branches and domain offsets from them, while it clears materialized relay state. Either
way the write is finished before terminal teardown releases the node's storage, as [Terminal
Teardown](#terminal-teardown) describes.

A coordinated WASM state reset is serialized with domain lifecycle, placement, ownership movement,
resource rebinding, and model mutation by the domain alteration lease and its entity gate. If node
shutdown interrupts a preparation before reset publication, the old generation remains
authoritative; ordinary reset error handling restores the stopped task when it can, while terminal
teardown may discard its volatile handoff and negatively acknowledge what it held. Restart then
restores the old generation. If the reset's `Publishing` schedule wins, the old generation is
already fenced permanently. The save keeps schedule activation, state storage, replication, and
interconnect handlers alive so the fresh branches can start and the `Ready` publication can finish
within their ordinary bounds. If shutdown ends first, restart observes `Publishing` and resumes the
new generation rather than restoring the old one.

Read-only WASM state inspection after restart uses the committed schedule's generation and
retained reset and recovery outcomes. A pre-publication failure leaves the preceding generation
visible; a published but not yet usable reset remains `PUBLISHING` until its fresh branches have
started and its activation finished. Observations of a replaced generation are excluded, and a
replica counts as holding a branch's state only once it has reported to the restarted owner.
Inspection never settles an uncertain transaction outcome or resumes a reset.

An admitted Plexus reset is recorded as an ordered transaction effect. If shutdown interrupts the
command after its effect is recorded, recovery resumes it with the original execution reference;
it does not admit the text as a fresh reset. The client receives success only after the replacement
is usable, or a retained failure when that cannot be established.

Resetting one branch does not turn a sibling branch into shutdown work. Its scoped relay
gate and processor command lane select only that branch; sibling callbacks, checkpoints, outputs,
ACKs, and timers continue until shutdown itself reaches them. Old timeout handles belong to the
discarded branch and are never transferred to the fresh instance.

Payloads that other live nodes send into this node's relays while it saves are work in motion like any
other. When every node terminates at once, each finds no other node to take its units, so each saves
what it holds and stops, and work that reaches a peer after that peer saved is negatively
acknowledged. A node left with a record of a branch whose partition's owner has already gone does
not finish its save, as [Saving What The Node Holds](#saving-what-the-node-holds) describes.

A delivery from this node to a relay owner that left the cluster before the delivery reached it is
not work in motion for a stopping node. A node that serves holds such a delivery until failover
installs the route that replaces that owner, as [Cancellation And Branch
Changes](interconnect.md#cancellation-and-branch-changes) describes. A stopping node awaits no such
route: when every node stops, failover publishes none, and the save would wait for it without end.
Once this node's intake closes, such a delivery
therefore fails its rows at once, including one that was already waiting, so neither the node's
moves nor its save wait for it.

## Moving The Node's Units

The moves begin once the save ends, and the shutdown timeout bounds them. When another live, schedulable Raft voter exists, the node's units move there through the planned
ownership handoff described below. This is the same operation `DRAIN NODE` performs, requested
against the terminating node itself: it visits domains and schedule units in canonical order and
moves one hard colocation group or independent runtime node at a time. The request gives the leader
what remains of the stopping node's shutdown timeout.
For each unit, the leader bounds its gate, state preparation, and activation waits by the time still
left on that request minus one sixth of the request's initial budget. Preparation, including the
entity gate's quiescence wait and state capture, has at most four fifths of that unit bound;
activation uses the same unit deadline. The ordinary entity-gate limit can shorten either phase. If
a unit cannot prepare within its bound, the gate is released, the leader records that unit and its
reason as failed, and it attempts other units while time remains.

Activation waits for the committed revision only on the hold's participants. Once every live
participant has prepared that revision, the destination activates it, the gate opens, and the unit
counts as moved. A live node that runs none of the unit completes the revision through its own
installation, and the leader does not wait for it, so a node that prepares slowly cannot spend the
stopping node's budget. A participant that has not prepared the revision by the unit deadline fails
the unit; the hold then stays until every participant has applied the move, and the leader
attempts other units while time remains. If no unit budget remains, the leader reports the
unfinished drain. The stopping node's shutdown timeout bounds its wait for a leader even when that
leader continues cleanup after the node stops waiting.

A leader that is itself turning off acts for no other stopping node: it answers that it does not
lead. It can still use peer drain exchanges while moving its own work. Terminal teardown ends any
remaining exchanges.

A request the leader does not answer, as when it stops or leaves the cluster while it handles the
request, is asked again of the leader the node observes next. Before each new request the node
checks again whether another live, schedulable node that is not terminating exists, and once none
does it stops asking, logs `every node that could take this node's units began stopping or left, so
it stopped asking the leader to move them`, and its moves report `NowhereToMove`. A leader's own stop
therefore never turns another node's shutdown into a disruption.

A node that stops within one gossip round of advertising that it is terminating, as a leader with
nowhere to move does, can leave before its peers hear the advertisement. Its peers then keep it
available as a live peer whose gossip lapsed until their health interval for it ends. A stopping
node therefore trusts what its own requests found: once the interconnect reports that a node it
asked left the cluster, that node takes none of its work, counts as no voter that stays when the
release of its cordon is bounded, and is not asked again for the rest of its shutdown; the node
waits for the leader that follows instead.

The leader answers with why the units it left on the node did not move. While walking a domain's
hard placement groups and independent units, the drain skips past any group or unit whose placement
node rules admit no other live, schedulable node — leaving its assignment and any state replicas
untouched, recording the group or unit and the blocking rule(s), and continuing to move every other
unit in the domain that another node can take. When every unit left on the node had no other node
that could take it — because no live, schedulable node remained, every destination chosen refused as
terminating, or placement node rules admitted no other live, schedulable node — the node saves the
units that stayed, logs `the leader found no other node that can take the units left on this node`,
and its moves report `NowhereToMove` with exit status `0`. When any unit that stayed could have
moved and did not, the moves report `Disrupted`, unless the stopping node, once the leader has
answered, finds no other live, schedulable node that is not terminating: a move can fail toward a
node that began stopping or left while the leader attempted it, before any refusal said why, and the
units that did not move then had nowhere to move, so its moves report `NowhereToMove`.

When no live, schedulable node besides the stopping one exists, as on a single node or when every
node stops at once, nothing moves: the node logs `no other node can take this node's units, so they
stay saved here and a restart restores them`, and its moves report `NowhereToMove`. A node whose
units all moved logs `every unit of this node moved to another node`, and its moves report
`Moved` only when no unit was left behind.

Another node may be running a [statement that changes state](./state-inspection.md#changing-state)
in units of the stopping node. Once those units have moved or are saved, none of their rows changes
any more. The node then tells each node that asked for such a change how far the change came in every
unit, so the statement goes on exactly there when the unit runs again. The node waits until each of
them has that answer. It does not wait for a node that is not live, and not past its shutdown
timeout: then it logs `timed out telling the nodes that asked for state changes how far they came`,
and a statement it could not tell starts the unit over, as it does after a crash. The outcome the
moves report stays the same. A node that no statement asked for a change waits for nothing.

### When Units Do Not Move

When the shutdown timeout passes before the node's units all move, or a unit's move fails while
another node could have taken it, the units that did not move stay saved on the node. The node logs at `error`
that its units did not all move, naming its shutdown timeout, its moves report `Disrupted`, and it
runs terminal teardown and exits with status `1`. Their work stops until the units run again: on the
node once it restarts, from what it saved, or on the nodes the cluster gives them as it does a
crashed node's work, as [When The Former Owner Is Gone](#when-the-former-owner-is-gone) describes.
The leader's report of the move names every unit that did not move and why, in the node's
`failed to drain local node before graceful shutdown` record.

## Ownership Handoff During Shutdown

The moves of a stopping node's units are the same planned handoff used by `DRAIN NODE`,
`RELOCATE`, and placement consolidation. [Control Plane](./control-plane.md#planned-ownership-handoffs-and-failover)
owns the general contract; this section states what shutdown adds.

The move identifies one scheduled node and unit. The destination's prepared and activated
checkpoints and the source's capture freeze use that same unit, so moving one unit does not
discard a sibling unit's state. A relay of a partitioned parametrizer has one `Partition` unit per
partition, and a drain moves each partition the node owns on its own; every other node has one
`Single` unit.

The complete target schedule is computed before anything is held. The coordinator then fences
dispatch at the affected subgraph boundary on every live node that runs part of it, stops intake for
each moved ingestor, and drains the work already admitted to the moved unit, including
moved-ingestor acknowledgement roots, emitter buffers and active publishing, and an Iceberg
emitter's staged commit. The new schedule is written only after that drain succeeds, and the fence
opens only after every live participant has prepared the published revision and the destination
has activated it.

Only the hold's participants, which
[Control Plane](./control-plane.md#planned-ownership-handoffs-and-failover) defines, are asked to
hold anything, and only they must prepare the published revision before the destination activates.
They admit work into the moved unit, hold work it drains, or run it once it activates, so each of
them routes by the published revision before its fence opens. A live node that runs none of the
moved unit is not one of them. Neither its link to the coordinator nor its own installation of the
published revision can spend the preparation or activation deadline that the stopping node's drain
budget sets, even when that link loses most of its packets or the node prepares slowly. This is
where shutdown differs from `DRAIN NODE`, `RELOCATE`, and placement consolidation: those commands
activate the destination only once every live node has prepared the revision and is ready at it,
which is their completion barrier and has no stopping node's budget to keep.

The save ended the sessions of the node's ingestors, but a record one of them admitted can rest on
another node, in an emitter or a junction that keeps it for longer than a move may take. Its
acknowledgement stays open until that node has finished it, and the ingestor's move waits for that.
So the leader asks every node that can hold such a record to deliver it, as
[Control Plane](./control-plane.md#planned-ownership-handoffs-and-failover) defines for every move,
and the other node's cadence never turns the stop into a disruption. The ended session confirms
nothing on its transport any more, so the node that takes the ingestor over can read the record
again, as it does any record whose acknowledgement was open when the save ended.

Each participant closes intake and boundary gates, requests a force flush and confirms its
admission hold. The coordinator asks all participants at once to drain their part of the hold. Where
rows can pass between nodes it asks twice: first until every participant handed on what it held, then
until what arrived meanwhile has settled. Each participant tracks its own admitted work and keeps
flushing it as it moves. It publishes its capture freeze under the retained hold when it answers the
last question. Capture verifies both the held operation and its exact freeze identity, so a pending
flush cannot make mutable state ready for capture.
Frozen owners retain state until capture and activation finish. Preparation retains its original
deadline, which bounds neither the hold nor the activation. A pending-drain timeout reports its node
and counts, releases every attempted hold, and leaves independent schedule units available for later
moves.
Engagement and the drain wait share the gate's deadline. A live participant that drains slowly
costs the unit latency. If the connection breaks, a replacement stream can carry outstanding drain
questions with their original coordination identities within the preparation deadline.

Every step of the handoff names its recorded move, the leadership that runs it and the revision
that recorded it. The receiver verifies that the step's leader is the node that authenticated the
connection before the request is handled, so a different node cannot send it, and answers only once
it applied the move's record and only from a leadership it does not know to be over. Engagement
binds the move's step to one domain, relay set, affected-entity set, and purpose; a retry succeeds
only for the same step and the complete scope.

No deadline ends the hold of a planned move once its participant drained, as [The Hold Of A
Planned Move](control-plane.md#the-hold-of-a-planned-move) defines. A terminating leader goes on
ending the holds it engaged while it saves what it holds, and ends its own part of a move as every
participant does. A hold it engaged on its peers can still outlive its process, when a peer does not
answer before terminal teardown. The executor of the leader that follows it, or of the process that
resumes its leadership after a quick restart, finishes or ends the move, and each peer lets its part
of the move go as soon as it applied the move's end and runs what is committed of it.

When activation fails after the move switched, the move stays switched and its hold stays until
every participant has applied its end, which the move's executor writes once the destination
activated it, rather than opening before the destination is ready.

The hold a node keeps on itself ends with that node instead. Its lease is volatile state of the
node's runtime, and runtime teardown ends every lease the node holds once the node's domain tasks
have stopped, including a hold left because a destination did not activate, then waits for
the tasks that complete engagements and end leases. A lease therefore keeps neither its relay
gates nor the ingestors it quiesced, nor anything those retain, such as the node's metrics and the
consensus observations they read, past the node's stop, and terminal teardown releases the node's
storage as it does after any other drain. An engagement a peer requests after the node's runtime
stopped fails.

### Interrupted Handoffs

Restart or owner replacement for a stopped WASM domain preserves the complete validated lifecycle
and guest checkpoint inventory in its passive revision. Ownership preparation performs no guest
callbacks and does not read the stopped domain clock. `START` restores those saves under the active
clock generation; stopped time does not authorize discarding valid checkpoints or resetting state.

A preparation written durably at a destination outlives the process that wrote it, and it lives
exactly as long as its move is recorded. A timeout, a cancellation or a lost response after the
destination persisted the request therefore leaves no unknown: the move that prepared it is still
recorded, and its end, which the requester or the executor of whoever leads writes, discards the copy
on every node that applies it. A copy survives a participant's restart, the end of a hold and a
leader change for as long as its move is recorded, and the switch of its move activates it, whichever
processes have since restarted. Discard is exact and idempotent over the move, so a delayed discard
for one move cannot remove a copy another move prepared.

A destination that restarts before every participant confirmed its preparation invalidates the
handoff: the operation fails with `destination node '<node_id>' changed process incarnation during
ownership handoff`, the move ends without switching, the schedule is unchanged, and a later
relocation onto that node succeeds normally. A destination that restarts after it confirmed its
preparation keeps that copy while the move is recorded. When its new run is recorded before the
switch, the switch is refused because it was planned against the earlier record, the move ends
without switching, and nothing moves. Otherwise the move switches, the destination activates the
copy it kept, and the activation step, which names the move and the runs its copy was prepared
between, finds that activation, so the move ends and its command answers with the move it made.

### When The Former Owner Is Gone

Unexpected owner loss is not a handoff. The failed tasks and their volatile buffers disappear
immediately, attached work is negatively acknowledged, and the scheduler promotes a live replica or
chooses a fresh owner without waiting for a gate.

Every retained checkpoint keeps the committed owner history in which it was written, as well as its
local revision. The history comes from the later of the unit's committed owner choice and the
owner's committed node-run record. A write that changes only replicas keeps the same owner history. A
restarted owner may publish revision 12 again after reopening an older
save, while a replica still holds a different revision 12 from its previous run. The newer owner
history wins even when its local number is equal or lower. Likewise, a former owner's high-numbered
save cannot outrank a checkpoint from the owner that replaced it. The history orders recovery
inputs; it does not give a returning node permission to run. That permission comes from the
committed schedule and its admission checks.

Every copy of one revision holds the same bytes, and a recovery relies on that. Of the copies it
finds, it compares the lengths and digests of those with the newest revision. When two of them
differ, nobody can say which one is right, and an older copy would silently undo changes. The
recovery then uses none of them, the state starts empty, and `SHOW CLUSTER STATUS` names
`conflicting_checkpoint`. So a copy tells what its owner's state held and nothing about the node
that saved it. A replica that joined later than another one, was assigned the unit more often or
restarted in between still keeps an equal copy.

This includes what a former owner saves last. A node that was only out of reach learns of a unit's
new owner while its own run of the unit still goes on, and that run saves the state of its branches
and its list of branches once more as it stops. It saves them in the history in which it owned the
unit. The node can then become the replica of the new owner. It takes the new owner's list and the
branches that began there, whatever the numbers are, and confirms a copy only once it holds it. A
node that already keeps the new owner's list goes on keeping it: the last save of the former owner
is refused, and nothing that waits for a saved list goes on because of it. The same holds for the
registry of a parametrizer partition and for a unit that a node puts back after a schedule change
failed there.

The scheduler acts on what application health and gossip report, so a forced recovery can also move
work off a node that is still running. That node stops the moved runtime when it applies the
published schedule. A batch a relay owner routed to it for a moved consumer, and that reaches its
runtime afterwards, finds no attached consumer and fails its attached acknowledgements, so the
ingestor redelivers the record to the new owner rather than committing it; see
[Consumers That Leave The Receiver](interconnect.md#consumers-that-leave-the-receiver).

What the moved runtime still holds leaves along the routes it had before it stops. State is another
matter. The new owner went on from an earlier copy, so nobody keeps what this node still adds. From
when it starts to apply the schedule, the node therefore refuses each row that would end there, such
as one a window would count or a WASM guest would save, and the row's source sends it again to the
new owner. It also refuses a record that waits there for [its key to move to another
partition](data-plane-concurrency.md#records-of-one-key-in-two-partitions), because that partition
deals with the new owner from then on. [The holds of a schedule
swap](data-plane-concurrency.md#the-holds-of-a-schedule-swap) names the rows this covers and who
refuses them. Rows the node confirmed before that are lost with its state, as after a crash.

A Kafka ingestor with `OFFSET BY DOMAIN` can still wait for its state replicas at that point. While
its node was cut off from the others, the ingestor read a record, delivered it and asked them to
confirm the position after it. They follow the new owner by now and confirm nothing more to this
node, so the stop ends the wait. The ingestor reports the position as not committed, unless its
replicas already hold it, reads nothing again and ends, and the node applies the schedule. The new
owner reads that record again when its own copy of the positions does not cover it. An ingestor for
which the schedule has no node left, or one whose ingestor or domain was dropped meanwhile, ends in
the same way.

Forced recovery is the path that publishes a schedule when the source cannot participate. It stages
the destination's checkpoint inventory under the destination's process incarnation and the
fingerprint of the unit's target ownership, and applying staged checkpoints accepts only that exact
preparation. A
relay that only forwards records owns zero durable checkpoints. The destination can install its
committed move with an empty inventory after restarting. A stateful move with missing or mismatched
preparation fails and leaves every saved checkpoint unchanged unless the schedule authorizes a
reset of every component. State is recreated only when the accepted decision either stages a
recreated inventory or reports a reset for every state component the entity owns.

The destination first waits for the execution schedule it validates to finish installing, within
the recovery's budget, the committed `OWNERSHIP_FORCED_RECOVERY_BUDGET` (five seconds by default). Lifecycle
state can be published before the graph, so recovery also orders its schedule read after local
application completes. A missing startup execution is a wait for installation, rather than evidence
that the replica lacks checkpoints. Validation compares the unit-scoped forced-recovery base
fingerprint — the unit's own node definition, schema fingerprint, parametrization, partition
transition, placement, move history and guest-state generations — so a destination or live source
replica lagging behind an unrelated graph change can still prepare failover for an unchanged unit.
An installed schedule whose fingerprint for the failing-over unit itself differs still refuses
preparation and retries as a passed budget instead of resetting saved state.

The budget is the ceiling of the whole recovery attempt, and its expiry never resets state a live
node still holds. When the connection to a live replica breaks while the destination asks it to
describe its copy (`StateSyncRequest`) or streams the chosen copy (`FetchStateCheckpoint`), the
destination asks that replica again through `Transport::retry` and `Transport::retry_stream` as
soon as a connection can carry the request or stream, with no separate timer and no attempt cap,
for as long as `OWNERSHIP_FORCED_RECOVERY_BUDGET` remains. When the budget passes before the
destination has installed the schedule, before a live replica the destination asked has answered
with its checkpoint, or before the destination has answered the coordinator, the attempt fails as
a passed budget rather than as missing checkpoints: the coordinator does not publish the schedule,
every replica keeps its checkpoints, and the next scheduling pass prepares the recovery again with
a fresh budget. A replica that liveness ended (either directly on the send or while waiting for a
broken connection to return), or that answers that it holds nothing, is skipped, and the other
failed-preparation policies below apply.

A live replica that is not ready to describe its copy, whose described copy was replaced or is no
longer held on that server, or whose transfer fails at the transport boundary before damage is
proven has not established that the state is missing. The destination retries the recovery without
publishing a reset; the same applies when the destination cannot answer the coordinator or has no
known live process incarnation. A remote copy proven damaged by its stream length or digest is
passed over instead so another intact copy can be tried (recording `invalid_checkpoint` when no
valid copy survives). A source that membership has actually dropped can still be skipped. This
keeps a short transport failure or startup delay from turning a saved checkpoint into an apparent
absence.
A local copy that changes after the destination describes it also triggers a fresh selection. The
old description does not prove that the replacement copy is invalid.
An earlier recovery round that finishes after the coordinator rejected it also retries without
publishing a reset, so a changing placement cannot classify its saved copies as missing.
A new leader term can replace an orphaned preparation from a prior term, which that prior leader
can no longer publish. A later attempt in the same term waits for the earlier attempt's exact
discard.
If the destination has installed a different schedule than the request names, it refuses that
request and the coordinator replans instead of treating the checkpoint inventory as absent.

The coordinator stops confirmations to the former owner on every assigned source replica, then on
the destination, before the destination reads the first checkpoint for a unit. A source replica can
be excluded from new work and still keep the only copy; it is gated even when a different node will
take over. If an assigned source cannot answer, the coordinator retries rather than publishing a
selection that source could later invalidate. Each participant waits for confirmations already in
flight, then holds every later confirmation for that unit while the destination selects and stages
its copies. The holds cover the branch list, each branch's state, and state that belongs to the
whole unit. Replicas still store new copies. If preparation is discarded, the destination removes
its staged record durably and every
participant releases its hold, confirming its newest durable copy. A preparation error or a
cancelled request does not release a hold while the leader may still publish a reset; the leader's
discard or the installed schedule resolves it. If the prepared takeover installs, the former
owner's old checkpoint history receives no further confirmation. A later assignment to the same
node name uses a new history and can confirm its copies normally. This prevents a returning former
owner from discarding its last copy on the strength of a confirmation that the takeover would erase.
Every participant saves its hold before answering the coordinator and restores it before replica
tasks start after a restart. Discard durably removes the hold before confirmations resume.

On the destination, recovery captures a live checkpoint before checking stored copies. It keeps
the owner history of the route that published that checkpoint, even when the requested placement
now has a newer history. This lets a replica promote state published since its last periodic disk
snapshot without treating a returning former owner's state as new. A durable copy remains eligible
when a restarted replica has published an empty lifecycle handle but has not loaded the copy yet.

A forced recovery of a WASM processor starts a new guest-state generation for every branch in the
same schedule publication, and activation publishes the staged checkpoints in that generation. The
former owner's saves, and those of any replica that missed the recovery, belong to the generation it
replaced, so a node that restarts or rejoins with them never restores, serves, or supplies them to a
later recovery. A later owner loss therefore resets a branch whose only surviving checkpoints are of
an earlier generation instead of reviving them. When the processor has replicas, forced recovery
continues each branch from the newest copy that reached a surviving node, as for a window or a
deduplicator. The owner answers an input once the guest's state is saved in its memory and offers
the newest state to its replicas at most once per publication interval, so the changes made after
that copy are lost with the owner, normally about one second of them, and no source sends their
inputs again. The promoted replica restores every staged checkpoint into a guest before the schedule
is published, from the module it compiled while it was a replica, so the recovery does not wait for
the module to compile. A preparation that fails, including a guest that cannot restore a staged
checkpoint, publishes the recovery with recreated state; see [Forced
Recovery](./wasm-state.md#forced-recovery).

A forced recovery of a stateful inferencer stages, for every branch of the lifecycle it recovers,
the newest tensor snapshot that survives on the destination or on another node the unit is
assigned to; a node assigned the unit that is live but has not answered when the recovery's budget
passes fails the attempt, as above, instead of being passed over. A replica receives the generations its
owner publishes, so a promoted replica continues each branch from at least the generation it last
received. Recovery can skip updates made after that generation. Inference hands each input's
acknowledgement share on with the output row it dispatches for it, so the input holds the
ingestor's position until that row and every other attached consumer of it have finished. A
redelivered input invokes the model again, even when its update is already
in the restored snapshot. The model has also run, and its state advanced, for a row whose output a
survivor refused because it had not yet started the consumer the failover gave it; the ingestor
redelivers that row, and every refused attempt counts as an update (see [Planned Ownership
Handoffs And Failover](control-plane.md#planned-ownership-handoffs-and-failover)). Inference is
therefore at least once across failover. A branch the recovered lifecycle
names, but whose tensors no surviving node holds, starts from its declared `INITIALIZE` record, and
`SHOW CLUSTER STATUS` reports `state_recovery=reset` with `inferencer:missing_checkpoint`. When no
surviving node holds the branch lifecycle either, as after losing an owner that had no replica,
every branch starts from `INITIALIZE` and the resets name `branch_lifecycle:missing_checkpoint` and
`inferencer:expired_branch_metadata`. A former owner that returns is fenced by the committed
schedule and runs none of the recovered branches. A later planned handoff onto it replaces every
checkpoint it stored for that unit with the ones the handoff carries, so it never resumes from the
tensors it held before.

A forced recovery of a deduplicator, window processor or correlator likewise stages, for every
branch of the lifecycle it recovers, the newest checkpoint that survives on the destination or on
another node the unit is assigned to, so a promoted replica continues each branch from at least the
copy it last received. An unparametrized processor offers its lifecycle to its replicas as soon as
its one branch appears, so a promoted replica continues its work from the copy it holds even when
the owner is lost before its first lifecycle snapshot: an unparametrized deduplicator keeps dropping
the repeats of what its copy recorded. A branch the recovered lifecycle names, but whose copy no
surviving node holds, starts empty, and `SHOW CLUSTER STATUS` reports `state_recovery=reset` with
`deduplicator:missing_checkpoint`, `window_processor:missing_checkpoint` or
`correlator_records:missing_checkpoint`. When no surviving node holds the lifecycle, every branch
starts empty, and the resets name `branch_lifecycle:missing_checkpoint` and the same component with
the cause `expired_branch_metadata`.

The records of a recovered correlator wait again as they did before. Each has an acknowledgement
root of its own, so a drain or a backup that starts later waits for it, and one whose `MAX TIME`
passed while no server ran the branch gets its timeout action as soon as the branch may deliver.
[Held Records And Recovery](processors.md#held-records-and-recovery) says what such a copy can lack
or repeat.

A forced recovery of a reorderer continues the rows its branches held in the same way, so a promoted
replica releases, in order, the rows of the copy it last received. Suppose a reorderer holds 500
rows when its owner is lost, and its replica received a copy of 498 of them. The replica releases
those 498. The two rows taken in after that copy come again only from a source that waits for their
acknowledgement. A row that such a source sends again although the copy holds it is passed on twice.
A branch without a surviving copy starts empty and reports `reorderer_rows:missing_checkpoint`, and
without a surviving lifecycle the resets name `reorderer_rows:expired_branch_metadata`. [Held Rows
When A Node Is Lost](processors.md#held-rows-when-a-node-is-lost) describes what a restored branch
does.

While a parametrizer's [partition count changes](partitioned-branches.md#repartitioning), the lost
owner may have been taking a branch over from another unit. Its list then can name the branch
although no surviving node has a copy of the branch's state. A copy from an earlier time the unit
had the branch counts as none, because the list says [which copy the lost owner took the branch over
with](data-plane-concurrency.md#copies-a-key-left-behind). The recovery begins no empty branch in
that place and reports no reset for it. It leaves the branch out of the list, because the other unit
[keeps the branch until every replica of this one has
it](data-plane-concurrency.md#a-forget-waits-for-the-claimants-replicas). The new owner takes it
over from there with the next record of its key, as if nobody had begun to. If no unit holds the
branch any more, it begins anew with that record. The recovery cannot know that yet, so only the log
tells of such a branch: the new owner's node logs at `warn` how many branches the list named and how
many of them it recovered. A copy that exists and cannot be used, because it is damaged or because
two copies contradict each other, is reported as a reset also for such a branch.

Some state a graph node keeps lives only in its owner's memory: nothing saves it and no replica
copies it. It is the messages a `REQUIRED WAIT` retains, the records an emitter has not completed,
the rows an Iceberg emitter staged for its next commit, and what an ingestor's `RATE LIMIT` still
allows; [What Each Graph Node
Keeps](control-plane.md#what-each-graph-node-keeps) lists them by kind. A forced recovery cannot
continue any of them, whatever becomes of the replicated state, so the graph node starts without
them. `SHOW CLUSTER STATUS` names each one the graph node keeps among the recovery's resets, with the
cause `no_replica`: a junction with a `REQUIRED WAIT` whose replica continued its branch lifecycle
and metrics reports `state_recovery=reset resets=required_wait_messages:no_replica`, and one that
also lost those reports them beside it. The lost owner cannot say what it held, so the report claims
no count, and a graph node that held nothing at that moment is reported the same way. A junction
without a `REQUIRED WAIT` keeps no such state, and neither does a reorderer or a correlator without
one, so its recovery names none.

## Topology Cases

| Case | Behavior |
| --- | --- |
| Single node | No other node can take the node's units. Nothing is cordoned and nothing moves: the node saves what it holds, its moves report `NowhereToMove`, and a restart restores its units. |
| Follower with a reachable leader | The node saves what it holds, then asks the leader, over the cluster interconnect, to move its units. |
| Leader | The leader saves what it holds, moves its own units in process, and commits the release of its own cordon before it stops. Leadership is not transferred first. Once it is turning off it acts for no other stopping node: one that asks it is answered as by a node that does not lead, and asks the leader that follows. Peers elect a leader when its absence outlasts their election timeout; a quickly restarted leader can instead restore leadership in its persisted term. |
| Last schedulable node | Same as a single node: no replacement candidate exists, so its work comes to rest and its units stay saved on it, ingestor offset commits included. |
| Only peer is itself terminating | A terminating incarnation is not a placement candidate, so the node takes the no-replacement path: it saves what it holds, and its moves report `NowhereToMove`. A move into the peer that was prepared before the peer began terminating is refused when the leader asks the peer to confirm it, so the unit stays saved on its owner and the peer's own save is not handed new work. |
| Every node at once | Each node advertises terminating, finds no eligible destination, saves what it holds and stops, its moves reporting `NowhereToMove`. A leader that has not yet observed a peer's advertisement can still choose that peer for a move; the peer refuses the preparation as a terminating destination, the leader finds no other node for the unit, and the unit stays saved on its owner with nowhere to move. A chosen peer that stops and leaves before it can refuse does not hold the leader to its shutdown timeout: once the cluster's membership finds that the peer left, the move's hold stops asking it whether it drained, the move toward it fails at once, and the unit stays saved on its owner with nowhere to move. A node whose leader is stopping too is answered that the leader does not lead, or gets no answer, and stops asking once it sees every other node terminating. A node that asked for its moves before it saw the others terminating gives the release of its cordon only the one-second grace once it sees them terminating, because only voters that are stopping too could commit it. A node that still holds a record of a branch whose partition's owner has already left does not finish its save, and the platform that supervises it ends it ([Saving What The Node Holds](#saving-what-the-node-holds)). |
| Leader unreachable, or no quorum | The node waits for a leader only until its shutdown timeout passes. Nothing is cordoned, its units stay saved on it, and its moves report `Disrupted`. |

The no-replacement path is explicit in the log: `no other node can take this node's units, so they
stay saved here and a restart restores them`.

Nervix retains OpenRaft's leader restoration on restart. Restoring the persisted leader does not
itself establish quorum confirmation: runtime admission still requires the linearizable read to
confirm its leadership. Under contention, a node can therefore report leadership while its
execution revision and HTTP intake remain uninstalled until that confirmation succeeds. A final
leader snapshot alone establishes neither election progress nor runtime readiness. Until that
confirmation, the restarted node holds no registry view either: it builds one from the admitted
revision as its first installation, so no graph decision and no read of a graph definition uses
what the node held before it stopped ([The Registry View](./control-plane.md#the-registry-view)).

A follower requests the moves of its units, and then the release of the cordon those moves set,
with the `stopping_node_drain` request over the
[cluster interconnect](./interconnect.md#peer-identity-and-authentication). The request names no
node: the leader acts for the node whose certificate authenticated the connection, so a node can
drain only itself, and no user credential takes part. A follower started without
`--initial-user-password`, as every node but the bootstrap node is in the documented
[Docker deployments](./installation-docker.md), therefore drains through the leader like any other.
A node that receives the request without leading changes nothing and says so. A leader that loses
leadership before it completes the drain also answers as not leading, including when a participant
refuses its step of a recorded move during a handoff. It logs the interrupted drain report before
answering. The stopping node asks the leader it observes next within what remains of its shutdown
timeout. Already committed moves remain committed; the next leader reads the current schedule and
moves only the work still owned by the stopping node. A failed drain from a node that still leads
remains a failed outcome. The leader runs the drain in a task of its own, so a drain that has begun
finishes, and releases the gates it engaged, even when the follower's shutdown timeout ends its wait
first, unless the leader is turning off itself, which ends that task with the rest of its service
work. The interconnect resolves the leader's advertised endpoint through the follower's loaded
resolver, described in [Name Resolution](./name-resolution.md), within the follower's shutdown
timeout.

## Connector Contracts

[Connector Crates And The Connector Contract](./connector-contract.md) defines normal ingestor and
emitter ownership and completion points. This section describes what a node's save completes before
the node stops.

Shutdown does not change any connector's delivery contract. It changes only whether a connector
reaches its completion point before the process ends.

A graceful stop completes two things for its connectors. Each ingestor in an acknowledged mode
confirms on its transport the positions of every batch its graph acknowledged before the ingestor
closes, and each emitter finishes its emitter when it stops, sending what the emitter's client
still holds by the deadline it is given. [Ingestors](#ingestors) and [Emitters](#emitters)
give each one's deadline and what is left when it passes, and the
[connector delivery standard](./connector-contract.md#connector-delivery-standard) states the rules
both follow.

### Ingestors

A Redis Pub/Sub ingestor reads its subscription only while the host reads, so close and suspend
have no reader to stop: they close the subscription's connection. Messages Redis had already sent
that the ingestor had not read are lost with it. Redis Pub/Sub provides no acknowledgement or
replay for those messages; an idle probe does not change that delivery contract.

An MQTT execution stop or ownership move retains its persistent broker sessions for resume.
Removing or changing the declared input retires its external state separately, after its exact
ingestor tasks stop; a stopped domain still holds the typed plan needed for cleanup. See
[MQTT session retirement](./connector-contract.md#mqtt-session-retirement) for cleanup budgets,
best-effort failures and replacement preparation. Node shutdown does not retire an unchanged input.

An outbound WebSocket ingestor ending during shutdown or an ownership move sends a Close frame and
waits for the peer's Close within a one-second send-and-reply budget. A failed or unanswered close
is reported and the socket is released; the ingestor's stop waits for that close, which its
one-second budget bounds. This protocol handshake does not acknowledge payload delivery or add redelivery.

An ingestor acknowledges or commits the work that reached its emitters before its session stops. A batch
acknowledged through the graph stays outstanding until its ingestor has confirmed the batch's
positions on its transport, so a domain's `STOP` and a node's save count it as work in motion until
then, and a planned handoff's drain waits for it as for any other acknowledgement root. What an ingestor's confirmation means is the
acknowledgement confirmation its entity declares; see
[Confirmed acknowledgements](./connector-contract.md#confirmed-acknowledgements). An SQS deletion,
a Kafka offset commit, a Pulsar acknowledgement and a NATS STREAM acknowledgement in an `ACK` mode
are answered, and a RabbitMQ acknowledgement and an MQTT `PUBACK` are written to the connection,
before the save moves on. A Pulsar acknowledgement the broker does not answer within the client's
30-second operation timeout fails, and the host rejects the positions, so that timeout bounds the
wait; a NATS STREAM acknowledgement the server does not answer within the client's 10-second
request timeout fails the same way. A Kafka consumer
group in `MODE NO ACK` acknowledges nothing: when intake stops, its ingestor commits the positions its
driver delivered since the driver's last commit, and waits for the answer before the consumer
leaves the group, and a Pulsar subscription in `MODE NO ACK` only queues its acknowledgements.

For Kafka consumer groups, each acknowledged batch's commit has a thirty-second caller deadline. An
unanswered commit fails the acknowledgement and remains the instance's one native commit until its
coordinator answers or its client gives it up; a later commit waits for that same outcome first.
Cancelling the caller does not cancel or replace that native job. An ingestor whose process ends
while its commit is unanswered, as a forced exit ends it, can leave the commit's outcome uncertain.
`OFFSET BY DOMAIN` instead waits for Nervix's assigned state replicas, with no deadline of its own;
it commits no consumer-group offset on Kafka. A planned `STOP` (without `ENFORCE`), a move, an
`ALTER`, or a node save waits for such a commit on a unit this node still owns. When a replica
loses the ingestor's node before it could acknowledge the position, it acknowledges once the two
can reach each other again, and the commit and the `STOP` go on. Three events end the wait without
waiting for further replica confirmation: the schedule took the unit from this node ([as that node
stops it](#when-the-former-owner-is-gone)), `DROP INGESTOR` or `DROP DOMAIN` dropped the unit
(whose replicas may already have withdrawn their copies and whose position nobody reads on from),
or an enforced stop (`STOP ENFORCE AFTER` or `ENFORCE '<id>'`) reached enforcement while the node
still owns the unit. In all three cases any position the replicas do not already hold counts as not
confirmed, while a position the replicas already hold still counts as confirmed. Neither mode's
commit confirmation waits for native client destruction, which runs separately under the executor's
connector semaphore.

RabbitMQ `ACK PARALLEL` retains a separate admitted acknowledgement root for each delivery through
its own transport operation. A failed transport keeps the remaining admitted graph waits owned
until they finish; shutdown reports the retained and pending positions as unconfirmed. Closing or
suspending a RabbitMQ consumer sends AMQP `Connection.Close` and awaits `Connection.Close-Ok`
within the client's `connect_timeout_ms` (falling back to shutting down the socket on timeout or
error), so RabbitMQ removes the consumer and requeues unconfirmed deliveries before the ingestor
finishes stopping. RabbitMQ `NO ACK` has no transport confirmation for the save to await; its
already delivered input may be lost when the process ends.

Work whose acknowledgement root is still unresolved when the save ends, because the save cut it, is
not confirmed on the transport, so the ingestor's own redelivery contract applies. When a cluster
`STOP` commits and a remote node tears down held work before the ingestor's node installs the stop,
the remote acknowledgement watcher reports the domain stop rather than a failed tree: a broker
ingestor treats that outcome as a clean shutdown, leaves the position unconfirmed without rejecting
it or reporting an ACK failure, and closes its consumer, while HTTP and WebSocket endpoints and
client producers still report those cut records as rejected. An ingestor instance that stops while
it still waits on such a batch logs
`ingestor instance stopped before its transport confirmed positions it read; the transport presents them again`
at `info`, with the count of positions. This is why a record the save cut leaves its Kafka offset
uncommitted rather than advancing it.

What that contract is depends on the ingestor, and three groups differ sharply:

| Ingestor | Ingestor acknowledgement | Admitted work the save cut, or a forced ending |
| --- | --- | --- |
| Kafka, Pulsar, RabbitMQ, SQS, MQTT, and NATS STREAM in an `ACK` mode | The offset is committed, the broker acknowledged, or the message deleted only after the record is acknowledged through the graph | Redelivered after the restart |
| HTTP polling, Prometheus | None; the ingestor polls the external system each cadence | Not redelivered. A later HTTP poll reads what the endpoint answers then, and a later Prometheus query asks for its own instant |
| NATS SUBJECT, Redis Pub/Sub, ZeroMQ, WebSocket clients, Syslog | None exists; these ingestors offer no acknowledged mode | Lost, with nothing to redeliver it |
| HTTP and WebSocket endpoints | `MODE NO ACK` confirms admission. `MODE ACK` holds its reply through the graph root. | Held ACK replies report unavailable on interruption. HTTP can also report an interrupted handoff as of unknown outcome in `MODE NO ACK`. Only the sender can retry, which can repeat effects already delivered. |
| Client ingestors | The producer receives each batch's outcome once its acknowledgement root resolves | Reported to its producer as of unknown outcome, or not at all when the producer's session ended first; the application decides whether to submit it again |

Ingestors without an acknowledged mode lose a record admitted but not yet emitted when the save cuts
it or the process is forced to end. Endpoints never redeliver input themselves: an
application handles a refusal, interrupted reply or broken transport and decides whether to retry.

A record whose error an ingestor's error arm handles and ends normally is acknowledged, while a
record whose error the arms rethrow or do not handle is negatively acknowledged; a payload its codec
or its `RATE LIMIT` refused is consumed whatever the arms do. During a save those arms decide
whether an acknowledged ingestor redelivers the record after the restart.

### Emitters

An emitter reaches the emitter completion point its `MODE` declares, and the save waits for it while
the emitter's records are in motion; records it holds for a retry are held work, which the save cuts.
An emitter whose buffer cannot drain by its configured deadline reports
`emitter '<name>' did not drain before its configured deadline`. When an emitter's finish answers that
it still holds records at that deadline, an emitter swap reports the emitter's own outcome and count;
a finish that reports success only after its deadline reports the stop deadline. The swap waits for
that answer with no limit of its own, the emitter receives the original deadline, and a failed swap
keeps the emitter task running. A
batching emitter's drain also writes every batch payload an earlier attempt left unanswered, with
the bytes and members it was first written with, as an OTEL
emitter's drain sends every Export request it prepared and did not learn the outcome of, and the
emitter buffer counts those members as work the node still holds until they resolve.

A native client emitter reaches its success boundary only on application ACK. Force flush prepares
its bounded Arrow IPC batches, but a waiting consumer read or a batch already sent to a session
does not drain them. Closing public sessions during intake stop detaches their consumers and
revokes attempts. A consumer attached through another node goes on taking the emitter's batches,
which are work in motion. While the domain stops or the node saves, a batch that no attached consumer
can take returns to its emitter, because only a consumer that attaches could move it on: the emitter
holds it for a retry, and the save cuts it as held work rather than waiting for a consumer. An
attached upstream ingestor may replay after restart, including a batch whose application effect
happened but whose ACK was lost. No durable consumer cursor is restored.

A `PROMETHEUS EXPOSITION` emitter finishes with `NothingHeld` during node drain, stop, or domain
teardown, because each publish updates its in-memory series and republishes its snapshot before
returning. Closing the emitter clears its published snapshot and unregisters its collector from the
endpoint's exposition registry before subsequent scrapes read it, so a scrape never observes a
family of an emitter that ended. Series are not persisted across failover or restart: the new owner
and a restarted domain start from empty (counters reset to zero), and a restarted non-owner answers
`503` before routes install and an empty `200` exposition afterwards.

An HTTP emitter force-flushes its collected records into one request per eligible record, then
waits for each request's answer: its complete final response headers, or its whole body where an
`ON RESPONSE` arm tests it, judged by those arms. A request on the wire runs to its outcome,
bounded by its client's request timeout, even in a paced domain, and a record whose request failed
waits for a retry, which the save cuts. A request still unanswered when its emitter's task ends is
not marked delivered. Its prepared bytes, selected destination, headers, and
retry state are volatile and disappear when the process ends. An attached acknowledged ingestor can
redeliver the record after restart; an unacknowledged endpoint ingestor cannot. A destination that
applied a request whose successful response was lost can receive it again after that redelivery.
Stopping the emitter's execution cancels an HTTP attempt its task still waits in, at once. It does
not wait for that client's full attempt timeout or turn the canceled request into a record-specific
success or rejection. A completed `STOP` and a node's save report what they cut, so they let such an
attempt run to its outcome first, within the domain drain timeout.

A `NO ACK` emitter on Kafka, Pulsar or MQTT QoS 0 reaches its completion point when its client
takes a record, so the save can rest while the client still holds records it has not sent. Every
emitter therefore finishes its emitter when it stops: the host calls the emitter contract's finish hook
once the emitter will publish nothing more, and records what the hook did. An emitter that moves to
another node finishes as part of that move's stop, by the stop's deadline. An emitter that stops in
place finishes when the save stops its domain's execution, which ends the emitter task after its
last attempt and gives the hook the rest of the domain drain timeout. Kafka flushes its
producer's local queue within that time, ignoring `linger.ms`; records still awaiting their delivery
report when it ends are lost, and the emitter logs at `warn` how many, counting records alone and
not the events waiting in librdkafka's queue, and reports them as its transient error and an error
event. Pulsar retains the receipts of records accepted under `NO ACK` and waits for them within
that same finish deadline. A driver failure or still-unanswered receipts fail its finish; an
expired deadline reports their count, without claiming the broker did not receive them. A Core
NATS client may hold records after a failed or timed-out write; its finish drains and flushes
those pending bytes within that same finish deadline. A deadline that ends first reports the
pending count, and a client failure keeps the driver's typed cause. A connection change before
that pending write's flush completes fails finish with the uncertain record count: flushing a
replacement connection cannot certify bytes discarded by the preceding one. MQTT QoS 0 waits
within that same finish deadline for its client's event loop to write and flush the publishes the client still holds;
a failed flush or publishes still unflushed when it ends fail its finish, which reports the failure
or their count. Every other emitter
holds nothing once a publish returns, so the publish itself is the
completion point. [Finishing an emitter](./connector-contract.md#finishing-an-emitter) lists what each emitter
holds and does.

The emitter's instance survives every transient failure, including during the save. The host suspends
and resumes its transport with the same retained acknowledgements and stop deadline, then retries
the unresolved work. Only after the terminal finish outcome does it call close, which ends only
what the connector holds and is waited for with no limit of its own. An unsuccessful stop leaves the
running instance available for another stop.

An emitter that stages what it accepts and publishes it later reaches its completion point at its
commit instead. After the buffered batches are written into such an emitter, a force flush calls
the emitter contract's commit hook and forces it, so the commit runs whatever its commit cadence says
and without reading the domain clock, which a stopped domain no longer has. Until that commit
succeeds the emitter holds the acknowledgements of every row it staged, and the save counts those
rows as work in motion. A commit that fails is retried on the emitter's declared backoff and
reported as the emitter's commit retry, and the rows it holds for that retry are held work, which
the save cuts.

Iceberg is the emitter that does this. It commits its staged data through its catalog, forced by the
save rather than waiting for the `COMMIT EACH` cadence. Staged rows live as local files that only
a successful commit removes, so a forced ending leaves them behind: the rows are not in the table,
and a later run does not reclaim or commit them. An attached ingestor redelivers that work; a
detached one loses it.

### Duplication

A graceful shutdown creates no new duplicate condition, but redelivery after a forced ending or an
abandoned drain produces exactly the duplicates the ingestor and emitter combination already allows. A
emitter that already published successfully can receive a record again after a restart, because
acknowledgement state is in memory and does not survive the process. See
[ACK Semantics And Effective Delivery](./emitters.md#ack-semantics-and-effective-delivery) for the
per-emitter duplicate and loss conditions and the idempotency options each emitter offers.

### Branch Isolation

Branch isolation is preserved throughout. The save walks branches one at a time,
branch-local state stays branch-local, and interleaved branches complete independently. Branch
expiry is suspended while an entity is frozen for an ownership handoff, so a move cannot silently
expire branch state mid-handoff. Nothing about shutdown merges branches or moves work between them.

## Terminal Teardown

Terminal teardown begins once the moves end, whatever they came to.

It stops the node's background tasks, giving each at most the configured cooperative task-stop
grace; the service work the node ended when it began turning off has already ended before the save.
Failure detection keeps judging peers until the runtime has stopped. A delivery that the runtime
is ending may still need it to judge the receiver gone. Gossip supervision stays active until the
cluster intentionally stops its gossip service.
An installation of the committed state that one of those tasks, a service task or a request handler
had begun is not cut short with it: it runs in a task of the runtime admission that holds the node's
installation turn. Terminal teardown takes that turn and keeps it before it stops the runtime,
unless the node's save kept it already, so it
first waits for the installation still under way and no other begins afterwards
([Installation And Publication](./execution-plans.md#installation-and-publication)). It then stops
the runtime, failure detection, consensus, cluster membership, and the interconnect in that order,
and finally releases the node's storage. The process then exits within the task grace period, as
[Process Exit](#process-exit) describes.

Gossip is the last of these a node gives up. A node with a live peer keeps gossiping until two
gossip intervals, 1 second at the default gossip interval, have passed since it advertised that it
is terminating, and only then stops its cluster membership. A node that left sooner, as one with
nowhere to move can within a few milliseconds of its stop request, would look to its peers like a
live peer whose gossip lapsed, still eligible for new placements and still asked for drains, until
their health interval for it ended. A stop that already took that long waits nothing more, and a
node with no live peer does not wait.

A node that saved what it holds has already stopped every domain's execution, so runtime teardown
finds none to stop; one that did not, because it never ran domain work, stops whatever it still runs
the same way. Runtime teardown first closes the node's intake, as the save does when there is one,
so the node admits no new work and a relay delivery that waits for the replacement of an owner that
left the cluster, which it waits for only while its node runs on, ends at once: its rows are what
terminal teardown cuts, and a generator or route flushing into such a relay as it stops never waits
for a peer that has stopped. It then stops every domain's ingestors, and after them tells every
domain's execution to stop at the same moment, so no domain runs on, taking in what other nodes send
it, while another one ends. Before it publishes the stops, it gives every emitter the deadline by
which the emitter finishes its emitter once the stop ends its task: the domain drain timeout from
the moment the teardown of the executions began, the same for every domain. The domain's relays then
take nothing more on this node. What they took goes on to their readers, here and on other nodes,
and a batch sent into one of them from then on is refused, so its source presents it again. The
teardown publishes each domain's stop to its processors, emitters, generators, reingestors, and the
placement tasks that replicate state at once. It waits for one domain at a time, and for the
domain's tasks kind by kind: materialized relay state, each unit of which is told to stop when its
turn comes, then processors, emitters, generators, reingestors with their routes, the placement
tasks that replicate state, and last the batches a relay still delivers to its readers on other
nodes. A task that reads a relay takes everything the relay holds for it at that moment before it
ends, so the state of a materialized relay has every record the relay took. What reaches a reader
after it looked for the last time is refused too, so no task waits for a relay that nobody reads any
more. No task has a stop limit of its own: each is waited for until it has finished the work in its
hands and ended, and one still stopping after the node's `--runtime-stop-report-after` is reported
once at `warn`, as `stopping task is still finishing the work it holds; waiting for it` with the
domain, the task's kind and its name, or with the relay state, relay delivery or processor branch
wording for those, and waited for further. Here, in terminal teardown, the node's termination limits
that wait: a task still running once the shutdown timeout has passed is ended at once and reported,
as [Saving What The Node Holds](#saving-what-the-node-holds) describes for an execution no save
stopped. An emitter finishes its emitter by the deadline its domain's stop gave it, so its own wait
ends there, and the node's termination limits that wait too. Once the domain's tasks have ended, its
stop tells the checkpoint writer of each placement's state to make its last write, and waits for
those writes and for the last write of each of its deduplicator, window, stateful inferencer,
reorderer, correlator and WASM processor branches, which a branch ended at once left to its snapshot
task, before teardown moves to the next domain.

The routes of an ingestor or a reingestor that divide rows into branches have no limit of their own
either. A domain's stop ends an ingestor's routes when it stops the ingestor, before the domain's
other tasks, and a reingestor's routes once the reingestor's own tasks have ended. A route that
waits for the owner of a branch's partition, or for the relay to take the batch in its hand, takes
no more input, which holds up the tasks that feed it, so the stop tells every route how it ends
before it waits for those tasks. Each route takes the input it was handed, one batch after the
other, waits until every batch of it is delivered, writes its final branch snapshot and removes its
branches, however long those deliveries wait. A delivery that waits on a peer ends at that peer's
request deadline, or when failure detection judges the peer gone. An enforced stop ends the routes
at once instead. From its announcement on a route holds nothing back and refuses every batch that
would wait behind one of its branch, so the tasks that feed it end. Then the delivery of every
branch ends, every batch the route still holds is refused with a reason, and the route still writes
its final branch snapshot and removes its branches. A delivery whose batch had already reached its
receiver asks that receiver first whether it admitted the batch, and the receiver's answer is the
batch's outcome. A receiver that has stopped never answers, so such a delivery ends once failure
detection judges the receiver gone, as [Liveness And
Deadlines](./interconnect.md#liveness-and-deadlines) describes, and reports the batch's outcome as
indeterminate.

### A Domain's Stop

A domain's `STOP` ends the domain's tasks through the same teardown, without stopping the node, and
drains before it does. Its owner, the leader, commits the domain `stopping`: every node stops the
domain's intake as a terminating node stops its own, whatever each ingestor's `ON QUIESCE` says,
while the graph and the domain clock keep running. The owner then drains across the cluster in
rounds, as a backup cut does, asking every node at once over the [drain
exchange](./interconnect.md#drain-exchange). First each node holds the release step: it releases
the work in motion it holds with force-flush generations and announces each new view of the domain,
until every node's newest view shows none. Every node then takes the confirming step: it puts its
timed processor units (windows and WASM guests) to rest for the stop's `began_at_revision`, holds
branch expiration across `Stopping` and `Stopped`, reads its view so any timer turn already under
way shows as motion, and starts the generation that confirms nothing is still moving. It answers
the settling step once that generation completed on it, or as soon as it holds work in motion
again. The round rests when every settled view is quiet with every obligation complete, and no relay of any node admitted a batch, and no acknowledgement set out from
any node, between its confirming view and its settled one; any other round starts again from the
release step. An acknowledgement that crosses nodes shows on the node that sent it until the other
node queued it, and on the other node once that node applied it, so a node that is asked to settle
first applies whatever had reached it and only then reads. The owner asks for that step only after
every node confirmed that nothing moves. An acknowledgement that set out before its sender confirmed
therefore shows where it went, and one that set out later changed what its sender counts. A node
holds each step registered
with every owner of the domain's work, so it looks at the domain again only when work left an owner
or an owner came or went, never on a timer, and it starts a further generation only once work moved
since it requested the previous one. A node that holds the release step before it applied the stop
announces its view and releases nothing, starting no generation until it has applied the stop, which
it does as soon as it applies the stopping record. On the confirming step before it applied the
stop, it still rests its timed units (unless a revision at or after `began_at_revision` already let
the domain run on after a cancelled stop) and flushes only newly rested WASM guests, leaving
emitters untouched until it applies the stop. Each of its ingestors that still admits holds the
drain open in that view, while a node with no intake and nothing in motion does not hold it open,
even while its installation of the stop waits. If a stop is called off, applying the running
revision at or after `began_at_revision` wakes every resting unit and rejects any late confirming
question of the cancelled stop. A node whose question ends without an answer holds
the domain stopping, as one that holds work in motion does, and is asked again once it can answer: a
node that left once it is live again, and any other once the run the question reached ended. A node
the schedule assigns the domain's work holds the stop open while it does not answer, and a node that
left the cluster holding none of the domain's work drops out of the drain. A request's clause acts at
its time while the drain goes on: when an `ENFORCE AFTER`, a `CANCEL AFTER` or the licensing stop's
fixed time comes due, the owner acts on it without starting the drain over. Between its steps only a
change of the domain's stop record, or of the committed licensing time while the stop has a
licensing request, wakes the owner, so a command about another domain asks the stopping domain's
nodes nothing. A write consensus refuses the owner (withdrawing a request whose `CANCEL AFTER`
acted, ending the stop, or recording its report) is proposed again once its cause can have cleared:
a quorum confirms the leader's lease again, the log has room again, the stop's record changes, or
leadership moves, which retires the owner and leaves the stop to the next leader's. The
drain has no time limit: the domain drain timeout bounds neither it nor the publish attempts on the
wire it waits for. Work that cannot move on, held by a `REQUIRED WAIT`, an emitter's retry, an unplaced relay
consumer, or a reorderer or correlator until its time or its partner, never holds it open, and the
rows a window retains are state rather than held work. During a stop, an emitter that a generation finds waiting
for a retry completes the generation at once, and one whose publish fails during a generation hands
the records to its retry schedule rather than retrying inline. The retry's start announces that its
records became held work, so the node's question reads the domain again. Only then does the owner commit the
domain stopped, and each node tears the domain down. The teardown is part of the node's installation
of the stopped domain, whichever application installs it: the node's own reconciliation, or the
handler of another node's request, such as a drain-status request. Once begun, it runs to its end
even when that handler is dropped because its requester's deadline passed.

A completed stop's teardown first lets a publish already on the wire run to its outcome, registered
with each emitter's count of publishes on the wire so the last one ending wakes it, records what it
is about to cut, and then ends the domain's tasks with the final snapshot writes described above.
Each node records its cut while the domain's tasks still run, before it installs the stopped domain
clock that the same committed revision carries, because a branch that loses its clock ends on its
own and with it the count of what it held. An emitter can still deliver until its task ends, so each
answers then what it holds, and the node adds the answers to its record as the teardown ends. An
enforced stop's teardown, once a request's `ENFORCE AFTER` or the licensing stop's fixed time has
passed, records what it cuts and ends the tasks at once, with no time of their own: emitters get no
time to finish, every relay, processor, generator, reingestor and placement task ends where it is,
and each deduplicator, window, inferencer, reorderer, correlator and WASM processor branch keeps the
last snapshot it took before the stop instead of writing what it published since; a window that
continues from a running copy after `START` is reported as [What Survives](#what-survives)
describes. The report lists what a reorderer or a correlator held as cut, because its sources are
told that the rows were not processed. What its last snapshot holds continues after `START` all the
same, so a row that its source sends again is held twice. What the domain's ingestors have in hand
is cut the same way: a request, a frame, a client batch or a payload from a broker or a poll that is
still being decoded or still waiting for its routes, and a payload a pause retained that is being
delivered. The client of a request or a batch that was cut hears that its outcome is unknown, with
cause `interrupted`, because some of its rows can be in the graph already. A broker's payload stays
unconfirmed, so the broker delivers it again after the next `START`, and a transport that keeps no
positions loses what was cut. An acknowledgement the end overtakes on its way to its source is no
cut, because the domain finished its record, but the source never confirms the position and presents
the record again. Each node keeps what its teardown cut, by entity and kind, until the owner
collects it into the stop's report. The owner asks every node for its report at once over the drain
exchange, and a node answers as soon as its teardown ended, announced by its record of the cut. A
node that left before it answered, or that restarted or never ran the domain and so holds no report
for that stop, is unreported, and a node that becomes live while the owner collects is asked too.
See [Stopping A
Domain](./domains-and-time.md#stopping-a-domain) for the statement, its clauses and its answers.

Generators and reingestors are waited for together. A generator reads its source relay from the
node that owns it, and both kinds publish to the node that owns their output relay, so while they
work they wait on other nodes. When every node of a cluster stops at once, every generator and
reingestor caught in such a call waits on the same stopping peers, until each peer answers or
failure detection judges it gone. Neither kind owns state that the node persists or replicates, so
the waits of one kind run together, and a domain's generators cost its teardown that wait once and
its reingestors once more, however many of them a stopping peer holds up. The other kinds persist or
replicate state they own, or drain an emitter, as they stop, and are waited for one after another.
A domain's ingestor units stop together for the same reason: a source closes its outside system's
client as it stops, within that client's own declared deadlines, and a source whose system does not
answer costs the stop that wait once rather than once for each unit.

Once every domain has stopped, runtime teardown tells the snapshot task of every deduplicator,
window, stateful inferencer, reorderer and WASM processor branch that is still waiting for its
branch, one no domain stop ended, to write what that
branch published last, and every checkpoint writer no domain stop told to make its last write, and
waits for all of them. A snapshot task and a checkpoint writer hold the runtime and its storage,
so these waits, the domain's and this one, are what keep the node database from being released
under a write: they have no grace and cancel nothing, and last as long as the slowest of those
writes. A materialized relay, and a window whose retained rows exceed one snapshot section, are
written in bounded pieces through the node's bounded executor and its storage jobs, so their writes
wait for memory and for a job like any other. None of them waits for disk room: a copy that finds no
room for a file in the node's staging area goes [straight into the state
store](./backup-and-restore-architecture.md#generation-storage), so a backup or a restore that fills
the area never holds up a stop. The node logs nothing for these waits; a write that fails is
logged at `warn` as `failed to flush branch state snapshot during shutdown`,
`failed to flush materialized relay snapshot during shutdown`,
`failed to flush kafka offset snapshot during shutdown` or
`failed to flush branch-aggregated state snapshot during shutdown`, and a restart then finds the
checkpoint written before it.

Once those writes are done, runtime teardown ends every entity-gate lease the node holds, as
[Ownership Handoff During Shutdown](#ownership-handoff-during-shutdown) describes, and waits for
the tasks that finish engagements, releases and the end of each lease. Each of them retains what its
hold fences, which by then nothing dispatches through, so ending them only lifts that hold and lets
the runtime's own storage and metrics go when the node's services are dropped. The wait has no grace
of its own: an engagement still waiting for its relays stops waiting, and a lease stops waiting for
its end.

Runtime teardown ends each resolved replication route before clearing its state registry. A
retained route cannot attach to replacement state; a request already admitted through a borrowed
checkpoint handle may finish on that exact state. After domain drain, closing the replication task
owner cancels its announcers, including pending dispatches and retry waits, and waits for their
retained handles to be released before these routes are cleared. Teardown does not wait for an
announcement's remote dispatch to end; synchronization supplies any missed availability hint.

Closing a Kafka offset replica task also cancels its pending revision request or bulk checkpoint
stream immediately. A partially received or cancelled conversion never publishes a checkpoint or
acknowledges its revision. Native conversion checks cancellation between entries and before
publication; the replica's assignment token still fences installation if ownership changed.

A replica task of any other state finishes the round it is in before it ends, so it still takes the
copies a live owner is sending it, and one whose connection broke on the way once a connection to
the owner can carry it again. An owner that is gone holds up no stop: once membership drops it,
every request to it ends, the opening of a copy's stream and the wait for a connection to it
included, and a task that was told to stop does not wait for the owner's return, as [Liveness And
Deadlines](./interconnect.md#liveness-and-deadlines) describes.

A replica that has to acknowledge a copy to an owner that left the cluster waits for the owner's
return, whatever kind of state it copies. Telling its replica task to stop ends that wait at once,
and so does the end of the task. An owner that never returns therefore holds up neither a `STOP` nor
the node's own stop.

Consensus stops Raft and then waits for its storage to reach an idle barrier, which proves every
earlier durable write has returned and released the store, before its dedicated database handle is
dropped. The runtime database is released separately after the services that hold its
handles. Terminal teardown does not finish until both database locks have been released, whatever
asked the node to stop: a termination signal, the caller embedding it, a failed listener, a refused
initialization, or the cluster refusing its join. A node whose start fails after it opened its
stores releases both locks the same way before it returns. In a build with the `testing` feature,
the fault injection also keeps an observer of each running node's consensus state. The node gives
that observer back itself as soon as its consensus has stopped, so nothing it registered holds the
consensus database once it has returned, and the same node can start again in the same process; see
[Integration Test Lifecycle](./integration-test-lifecycle.md#cluster-teardown). See
[Consensus Storage And Replication](./consensus-storage-and-replication.md) for the write, replay,
retention, and snapshot contracts behind this barrier.

Releasing a database stops its background workers, which flush memtables into tables and compact
them, and waits until none is left. A worker normally leaves when it takes its stop request, but a
flush or compaction that fails, for example on a full or failing disk, ends its worker at once,
without taking one. The close never waits for such a worker to answer. It keeps checking whether
any worker is left, discards the flushes and compactions still queued, and finishes once the last
worker is gone, so a storage failure during the close cannot hold terminal teardown open. Discarding
that work loses nothing: every write it would have moved into a table is in the database's journal,
which the close synchronizes and the next start replays. A failed worker poisons its database,
and the node learns of that at once and stops, as for any other
[local database failure](#local-database-failures). The node also synchronizes each database
itself just before it releases it, because the storage engine's own synchronization at the close
reports a failure only as the log line `Flush error on drop`: a synchronization that fails there
stops the node with a local database failure that names the close.

The interconnect rejects new admission, cancels pool and operation waiters, and retires the pool and
peer protocol owners. An ending peer owner cancels unadmitted records and releases item and
terminal-outcome permits even if the runtime retains an intake already admitted; that intake's
verdict remains admitted. A batch the runtime holds back until its relay is instantiated on the node
is unadmitted, so that cancellation ends its hold, and so does the end of the relay intake lane when
the node stops; it is never admitted afterwards. The relay intake ends with the background tasks,
before the interconnect. Until the interconnect stops, the node refuses every new relay grant for
capacity instead of taking a batch that nothing would admit, so its peers hold their batches back,
as [Held Deliveries](./interconnect.md#held-deliveries) describes, and a node that returns before
membership removes it takes them as a new run. Decoded metadata stays charged while a borrower keeps
it. Runtime teardown cancels and joins its charged ACK watcher tasks, seals the delivery and
admission positions and ends the waits for one, and negatively resolves remaining volatile
correlations exactly once. The once-a-second acknowledgement sweep is one of the joined tasks. A
sweep is synchronous, so its task cannot observe the cancellation while one runs, and a sweep that
overran the second between sweeps finds the next tick already due, which does not suspend the task.
The task therefore returns to its executor after every sweep and observes the cancellation there,
whatever the sweep took, so the join waits for the sweep in progress and for no other. The
receiver-side acknowledgement watchers the same join waits for have no cadence that can fall behind:
each of their steps takes one row's progress and awaits its delivery to the forwarding node, so they
return to the executor within their cooperative budget. A sweep, like the resolution that follows,
visits only the correlation positions the node's deliveries and admissions have claimed, never its
fixed capacity, which is what keeps it inside that second. No ACK owner state is stored for restart.
The interconnect also retires the pool connections the node opened, giving their leased streams up
to the task grace period, `--shutdown-task-grace-period`, before closing whatever remains.
Connections that peers opened to the node close at once, together with the handlers still serving
their streams, so a peer's request the node has not answered fails instead of completing. A forced
ending skips this entirely, so peers observe the connections ending exactly as they do when a
process crashes.

Runtime teardown stops a Kafka ingestor's instances like any other ingestor's, and a Kafka emitter
like any other emitter, and each stopped instance hands its consumer, and each emitter its producer,
to its retirement under the executor's connector semaphore; see [Kafka client
retirement](./connector-contract.md#kafka-client-retirement). Teardown does not wait for those
retirements. The process's runtime does, as it stops once the application has returned: a retirement
already running goes on, and a client still waiting for a worker is destroyed by the runtime's stop,
once the runtime runs no async work. A consumer group's consumer waits up to five seconds for its
coordinator to answer its LeaveGroup request, in `MODE NO ACK` after its last commit, and a producer
flushes for half a second after its purge. The process waits for none of them past its [exit
bound](#process-exit), and a forced ending skips them as it skips every other destructor.

The node's own OTLP trace exporter is a process service. After the application returns, its tracing
guard closes resolver installation and asks the SDK to flush before the process drops its Tokio
runtime. An installed resolver remains available to queued exports. If startup failed before DNS
installation, closing the publication ends a pending collector connection. Export failures remain
telemetry diagnostics with no data-plane acknowledgement consequence, and a forced process ending
does not guarantee a final export. [Node Trace Export](./name-resolution.md#node-trace-export) owns
the resolver lifetime and export budgets.

### Consensus Work At The Ending Boundary

Consensus remains live through stop admission, the save and the moves. A terminating node can still append
and apply control-plane entries during those phases, answer peer heartbeats, and carry replication.
The boundary below begins when terminal teardown stops Raft.

| Work in progress | Graceful `SIGINT` or `SIGTERM` | Repeated signal or `SIGKILL` |
| --- | --- | --- |
| Append batch | A storage job already admitted to the ordered worker completes before the idle barrier can pass. Its complete atomic batch is synchronized before the database closes. An append alone is not a client acknowledgement. | There is no idle barrier. Recovery finds the last complete synchronized batch or its predecessor; Raft may commit or truncate an uncommitted tail. |
| Applied range | A write already submitted completes atomically with its final applied position. Entries committed but not yet submitted remain in the log and are replayed on restart. | Recovery finds the last complete applied range and streams every later committed entry from the log. A response can be lost after durable application, so client silence remains an uncertain outcome. |
| Snapshot build or transfer | Completed section writes remain durable. A generation with no published manifest stays inactive and is reclaimed later. A published installation marker is finished on restart if teardown did not reach its final publication. | The same durable boundaries decide recovery. Partial section writes are absent; staged unpublished generations stay inactive; a marked installation is redone in full. |

Stopping Raft ends each append-stream generation while the interconnect is still running. The
stream stops accepting new submissions, releases its charged follower batches, and its peer observes
a normal stream end or failure and resumes from its last confirmed progress if another leader path
exists. The terminating node is still a Raft member and does not transfer leadership as part of
shutdown, so peers otherwise react to its silence through the ordinary heartbeat and election
rules. Interconnect shutdown follows and records any remaining reset with `reason="shutdown"`.
A forced ending skips the protocol close; peers see an abrupt stream or connection loss.

### Process Exit

Once terminal teardown has finished after an ordinary stop, the process has the task grace period,
`--shutdown-task-grace-period` (`NERVIX_SHUTDOWN_TASK_GRACE_PERIOD`, default `2s`), to exit. In
that time it waits for the jobs its protected blocking threads still run, flushes its trace export
when it has a collector, stops the native runtime, which waits for the blocking calls its blocking
threads still run, and returns from `main`. The C library then runs the exit handlers of the
libraries the process loaded, such as ONNX Runtime's, which every node loads before it serves. That handler would wait, without a limit, for an upload of the library's telemetry that had not
finished; a server keeps that telemetry off ([ONNX Runtime
Telemetry](./node-settings.md#onnx-runtime-telemetry)), so it has no upload to wait for. These
steps normally take milliseconds, and the process exits as soon as they end.

All of them share that one bound, counted from the moment terminal teardown finished. The trace
flush waits at most what is left of it for the collector to take the spans still queued, so the
spans a collector slower than that has not taken are lost. When the bound passes before the process
has exited, as when a blocking call never returns or an exit handler waits forever, the process
records `the process did not exit within the task grace period after its node stopped; exiting now`
at `warn`, with the `step` it is on, the `shutdown_task_grace_period` and the `exit_status`, and
exits at once with the status its shutdown chose, as a forced exit does: no further wait,
destructor or exit handler runs. It abandons nothing the node still needs, because terminal
teardown has already released the node's tasks, connections and storage. The steps are, in order:

| `step` | What the process waits for |
| --- | --- |
| `finishing the jobs on the protected blocking threads` | The CPU jobs its protected blocking threads still run |
| `flushing the trace export` | Its collector to take the spans still queued, when it has a collector |
| `stopping the native runtime and its blocking threads` | The blocking calls the native runtime's blocking threads still run, such as a read of a file |
| `running the exit handlers of the libraries the process loaded` | The exit handlers the C library runs once `main` has returned |

A node whose run ends before its shutdown begins, such as one the [startup
preflight](./node-settings.md#the-startup-preflight) refuses, exits within the same bound, counted
from the end of its run. A preflight that finds a stuck property probe requests an immediate fatal
exit. Preflight gives each probe its thread before any probe begins, as [Detected
properties](./node-settings.md#detected-properties) describes. A probe may hold the dynamic
loader's lock, so the process writes the detailed refusal directly to standard error. The fatal
watchdog starts before the probes run and ends the process with status `1` even if the report
cannot be written.

## What Survives

Three persistence boundaries decide what a restart finds. Control-plane state is replicated and
strongly consistent, selected runtime state is [saved and copied](#saving-state), and the hot path
is memory only.

| State | Graceful shutdown | Forced ending or `SIGKILL` |
| --- | --- | --- |
| Committed control-plane state: models, schedules, domain lifecycle, cordons, users, resources | Reopens from the committed generation | Reopens from the last committed generation; nothing acknowledged is lost |
| Published consensus snapshots | Reopen from the current manifest; a marked installation is finished before state is exposed | Reopen from the current manifest; a marked installation is redone before state is exposed |
| Durable handoff and forced-recovery preparations | Preserved, then reconciled or activated | Preserved, then reconciled or activated |
| Runtime-state checkpoints: Kafka domain offsets, deduplicator and window state, materialized relay records, the list of each partition's branches, the metric totals of each graph node | Written once more before their domain's stop completes: Kafka domain offsets, metric totals and materialized relay records once the tasks that change them have ended, a branch list as its unit ends, and a deduplicator or window branch what it published last, also when the limit of the node's termination ended it | Reopen at the newest saved copy, whichever [occasion](#when-state-is-saved) saved it; a window continues without the rows it confirmed after that copy, which no source sends again |
| Stateful inferencer tensors | The branch's final published tensor generation is persisted before its stop completes, also when the limit of the node's termination ended it; `STOP` and `START` retain it | Reopen at the newest surviving snapshot for the same model identity and branch incarnation; admitted inputs after that snapshot are not replayed |
| Records a correlator holds | Cut, reported and negatively acknowledged, and each branch's copy is emptied before its stop completes, so a restart finds none of them | Wait again from the newest copy that survives, in the order and with the time they arrived; a record that arrived after that copy is lost unless its source sends it again. `START` after an enforced stop continues from the last copy too |
| Rows a reorderer holds | Cut and negatively acknowledged; the branch's last snapshot is an empty one, so none returns beside the row its source sends again | Continue, in order, from the newest surviving snapshot. Rows taken in after it come again only from a source that waits for their acknowledgement; a row of the snapshot that such a source sends again is passed on twice |
| WASM guest state | Each branch's newest state, which its guest saved after its last callback, is written before its domain's stop completes, also when the limit of the node's termination ended the branch; `STOP` and `START` retain it | Reopens at the newest saved copy; the changes made after it are lost, although their inputs were acknowledged, and no source sends those again |
| Restored backup state: materialized relay rows, WASM guest saves, Kafka domain offsets, branch lifecycle, deduplicator keys and window state | A restore synchronizes a complete chunked namespace and its atomic active-generation pointer before releasing the stopped domain's START gate or resuming its archived lifecycle | Reopens pointer and checkpoints from one complete database view on each assigned owner and replica; a durable pointer alone does not release an incomplete replicated installation gate. A resumed domain retains every restored kind. A normal START continues saved guest state, ingestor positions, branch incarnations, deduplicator keys and windows, and resets materialized rows |
| External ingestor offsets and emitter commits | Complete when the drain succeeds | Only the external connector's own delivery and transaction guarantee applies |
| Relay batches, queued payload attempts, suspended work, ACK guards, ACK tokens, ACK maps, handoff payloads, gate leases, clock progress | The drain tries to resolve them before its deadline | Volatile; lost |
| Client producers, their credit and queued batches, producer links | Ended as `shutting down` after the drain, or detached with their sessions | Volatile; lost with the process. Every producer another node forwarded here ends there as `owner lost`: its batches that node never cleared for admission are refused as `producer ended`, and only the cleared ones are of unknown outcome. The node's own sessions end, so their clients report every batch they sent without an outcome as of unknown outcome, and the nodes executing the ingestors detach those producers and finish what they admitted |

A materialized backup captures the current relay generation independently of the periodic
snapshot interval. Restore streams its complete sealed container into the generation store using
one bounded chunk at a time. `RESUME` activates the archived domain
generation only after every assigned owner and replica has published its complete set. These
rows reopen from one pinned database snapshot across a node restart; the stored clock mapping
projects downtime under the recovered authority. The materializer's nonpersisted branch activity
registry starts at that task's activation time in the recovered domain clock, giving restored
branches a full idle lifetime while preserving their record event watermarks. A failed installation
retains its durable activation gate across restart. A normal `START` creates a new generation and clears materialized
rows while retaining compatible WASM, offset, branch lifecycle, deduplicator, window and stateful
inferencer state, and the records of the last copy an enforced stop left of a correlator's branch.
[What Is Forced To Disk](#what-is-forced-to-disk) describes how a large relay is saved, and
[Generation Storage](backup-and-restore-architecture.md#generation-storage) how the store keeps it.
A deduplicator or window backup likewise captures what each branch task publishes when the cut's
lifecycle checkpoint asks it to, independently of the periodic interval, and a restore rebuilds each
branch's native checkpoint from its archived Arrow groups and streams it through the same publisher,
one bounded group at a time, including a keyspace or a window larger than the node's Data limit.
Such a window is saved in pieces as well, so it survives a graceful restart with the rows it
admitted after the restore.

The graceful column does not hold for a domain's enforced `STOP`: a deduplicator, window, stateful
inferencer or WASM processor branch it ends keeps the last snapshot it took before the stop, as
after a forced ending.

`COLLECT_VEC` and `COLLECT_ARRAY` use those retained input and argument columns, including
list-valued arguments. Their sequence order survives with the window's rows through stop/start,
restart, planned handoff and restore; promotion continues from the checkpoint the replica holds.
`WITHOUT STATE` restores no retained rows, so a collecting window starts empty. The public recovery
scenarios compare complete scalar and multidimensional lists in two interleaved branches; a
partitioned restore checks each unit's lists independently.

Durability is not uniform across those rows, and the difference is operationally visible:

- Consensus acknowledges a vote, an appended batch, or an applied range only after synchronizing
  both data and filesystem metadata, so committed control-plane state survives host power loss on a
  device that honors those requests. Synchronization is per reservation-bounded batch or applied
  range rather than per entry.
- Every handoff and forced-recovery preparation, activation, and discard is synchronized the same
  way.
- Saved runtime state is not forced to disk each time. It survives the death of the process,
  including `SIGKILL`, but a host power loss can take the newest copies. [What Is Forced To
  Disk](#what-is-forced-to-disk) names the exceptions, and a `SYNC DURABLE` forces everything on
  request. This is the boundary the crash qualification asserts: exact counts are guaranteed only
  for checkpoints known durable before the kill.
- WASM guest state is saved like the state of every other branch, whatever its size, and no
  acknowledgement waits for it. See [Failure At Each
  Boundary](wasm-state.md#failure-at-each-boundary) and [WASM Processor
  Guests](wasm-processor-guests.md#recovery-replay-and-duplicates) for what a recovered branch
  continues from and which inputs its ingestor redelivers.

Branch-local processor state survives only to its latest publication. A branch task that an enforced
stop or a forced exit ends keeps what it had published and loses the changes it made afterwards.
Stateful inference publishes the state of every admitted batch before it sends the batch's outputs,
and a WASM guest publishes its state after every callback. An inferencer's eviction publishes an
empty final generation, so a returning branch begins with `INITIALIZE`; dropping the inferencer
removes its snapshots. A reorderer publishes the rows it holds at most once per
`--runtime-state-publication-interval` while they change, and once that it holds none after it has
released them. A row it released after its last publication is still in that copy, so a branch that
continues from the copy releases the row again; [Held Rows When A Node Is
Lost](processors.md#held-rows-when-a-node-is-lost) describes the whole contract.

A window confirms each row as it admits it. After a crash, a forced ending, a forced recovery or a
host power loss, a window branch therefore continues from the newest surviving copy of its window,
and the rows it confirmed after that copy are lost: no source sends them again, so nothing is
counted twice, as [Replay, Skips And Duplicates](inferencer-state.md#replay-skips-and-duplicates)
states for carried inferencer tensors. Every copy records whether it is the branch's final copy,
which a graceful shutdown, a stop or a handoff always leaves even when the window has not changed
since its last periodic save, or a running copy with the domain time it was published at. A branch
that continues from a running copy is reported at `info` with the copy's age and counted in
`nervix_window_state_recoveries_total`. The list of branches of the parametrizer's partition survives
apart from those copies and can be older than they are. A branch it does not name ends with every
row its copy held; see [Window Acknowledgements And
Recovery](processors.md#window-acknowledgements-and-recovery).

That list can also come back older while the window's own node was never down. One node keeps the
list of each parametrizer partition. When that node is lost, the copy of the list on the node that
takes over decides which branches go on. A branch that began after that copy ends on every node,
with all that the graph nodes kept of it: a window's rows, a deduplicator's keys, the state of an
inferencer or of a WASM guest, the rows a reorderer holds and the records a correlator holds. The
nodes that kept it [report the loss at `info`](processors.md#branches-lost-with-their-list) and
count it in `nervix_graph_node_lost_branches_total`. An orderly shutdown and a planned move lose no
branch this way, because the list is saved as they end.

A correlator's branch publishes the records it holds when one arrived or left since its last
publication. After a crash, a forced ending, a forced recovery or a host power loss, the branch
continues from the newest surviving copy: its records wait again under their keys, with the values
they observed, and `MAX TIME` still counts from their arrival. What the branch did after that copy is
not in it. A record that arrived later is gone unless its source sends it again, and a pair or a
timeout action that ran later can run again. An ending in order empties the copy instead, because it
cuts the records and their source sends them again. As for a window, a branch that the partition's
list does not name ends with every record its copy held; see [Held Records And
Recovery](processors.md#held-records-and-recovery).

Route buffers live in memory, and a failover or forced recovery elsewhere in the domain does not
lose them on a node that stays live, even the buffer of a junction route whose sibling output relay
the recovery moved. When that node applies the recovery it flushes what its routes hold, so a row
held behind a `FLUSH EACH` cadence can leave before the cadence. The flush sends it once, in its
own branch. A route's flush bounds the hold from above only; see
[Incremental Changes And Rebuilds](execution-plans.md#incremental-changes-and-rebuilds).

## Saving State

A running domain keeps what its graph nodes remember in memory: the keys a deduplicator has seen,
the rows of an open window, what a WASM guest has counted. So that a crash does not lose it, the
server that runs a partition, its *owner*, saves this state to its disk, and other servers, its
*replicas*, keep copies of it. This section describes saving from end to end, and the other chapters
link to it. *Server* means a cluster node here, to keep it apart from a graph node.

For example, a deduplicator with one replica takes in a key at 12:00:00. About a second later both
servers have stored it. If the owner is lost after that, the replica takes over and still drops a
repeat of the key. Without a replica only the owner saves the key, up to 30 seconds after it
arrived, and a crash before that forgets it.

### When State Is Saved

Each kind of state has one way to be saved and one way to be copied. Every occasion uses them:

| Occasion | What the owner saves, and when |
| --- | --- |
| The regular save | What changed since the last save, once every [`RUNTIME_STATE_SNAPSHOT_INTERVAL`](sizing.md#membership-and-replication), 30 seconds by default |
| A copy for a replica | What a replica asks for and the owner has not stored yet, before the replica gets it. With replicas, the state of a changing branch is therefore saved about once every [`--runtime-state-publication-interval`](node-settings.md#data-plane-runtime-policy-and-capacity), 1 second by default |
| A [`SYNC`](domains-and-time.md#saving-a-domain-on-request) | Everything that changed before the statement was sent, at once |
| The last save of a stop | What changed last, once the tasks that change the state have ended. The stop of the domain, or [the save of a stopping node](#saving-what-the-node-holds), waits for it |

An enforced `STOP` makes no last save of a processor's branches, because what a branch changed since
its last copy can be the effect of work that the stop cut. Each of them keeps the copy it had.

No message waits for any of these saves. [Periodically Snapshotted Branch
State](data-plane-concurrency.md#periodically-snapshotted-branch-state) describes how a branch goes
on while its state is written. A save that fails is logged at `warn` and leaves the copy before it
in place. A disk that fails stops its server at once, as [Local Database
Failures](#local-database-failures) describes.

A partition that [moves to another server](control-plane.md#planned-ownership-handoffs-and-failover)
and a key that [moves to another
partition](data-plane-concurrency.md#partition-transitions-and-key-claims) take their state along
under the rules of the move.

### How Copies Reach The Replicas

Each partition has as many replicas as
[`RUNTIME_STATE_REPLICA_COUNT`](sizing.md#membership-and-replication) says, 1 by default, as long as
the cluster has servers for them. How soon a change reaches them, and what a replica has done once
it confirms a copy, depends on the state:

| State | When a change reaches the replicas | What a replica has done once it confirms |
| --- | --- | --- |
| What a processor keeps for its branches: a deduplicator's keys, open windows, an inferencer's tensors, the rows a reorderer holds, the records a correlator holds, a WASM guest's saves | About one publication interval later at most | Stored the copy and forced it to disk |
| The list of a partition's branches, and the metric totals of a graph node | About one publication interval later at most. The one branch of an unparametrized processor is named at once | Stored the copy and forced it to disk |
| The positions of a Kafka ingestor with `OFFSET BY DOMAIN` | Before the commit completes, from the owner's memory | Taken the position into memory. It stores it with its own next regular save |
| The materialized rows of a relay | After each save of the owner: the regular one, a `SYNC`'s, the one that a key which moved to the partition asks for, or the one that settles a key's move away from it | Stored the copy and forced it to disk |

A commit of `OFFSET BY DOMAIN` completes once every replica has confirmed the position. No other
message waits for a confirmation. A partition that gave a key away keeps its copy of the key until
[every replica of the key's new
partition](data-plane-concurrency.md#a-forget-waits-for-the-claimants-replicas) has confirmed it.

When the owner is lost, the partition goes on from the newest copy that is stored on a server it is
still assigned to, as [When The Former Owner Is Gone](#when-the-former-owner-is-gone) describes. A
replica that takes over a Kafka ingestor itself counts the position it has in memory as well.

### What Is Forced To Disk

A stored copy is not always on the disk yet. The write goes to the operating system first, which
puts it on the disk later. Such a copy survives the death of the process, `SIGKILL` included, but a
host that loses power can lose the newest ones. The regular save is written this way, that of a WASM
guest of any size included, and so is the last save of a domain's `STOP`. Forced to disk are:

- every copy that a replica confirms, except the positions of a Kafka ingestor;
- the materialized rows of a relay, and the copy of a window processor's, a reorderer's or a
  correlator's branch when it is larger than one 8 MiB snapshot section. Such a copy is written in
  pieces, through a file in the [staging area](backup-and-restore.md#staging-room) or, without room
  there, straight into the state store. The pieces are forced to disk before the header that selects
  them, so a power failure leaves the complete copy before it;
- what a `SYNC DURABLE` saved, on the owner and on every replica it counted;
- everything a server has stored once it ended in order, because it forces its databases to disk
  [before it releases them](#terminal-teardown).

### What Each Level Protects Against

A [`SYNC`](domains-and-time.md#saving-a-domain-on-request) answers once every partition of the
domain is as safe as its level asks. The level counts for every partition of every graph node on its
own, and a graph node without partitions counts as one:

| Level | A partition reaches it once | It then survives | What can still lose it |
| --- | --- | --- | --- |
| `DURABLE TO OWNER` | its owner has its state on disk | A crash of the owner or a power failure of its host, once the owner is back. A server that takes the partition over before that goes on from a copy of its own, or from nothing | The loss of the owner or of its disk |
| `DURABLE TO <n> REPLICAS` | its owner and at least `<n>` of its replicas have its state on disk | A crash or a power failure of all of these servers, and the loss of any `<n>` of them | The loss of all of them |
| `IN MEMORY TO <n> REPLICAS` | at least `<n>` of its replicas have stored its state, forced to disk or not | A crash of the owner and of these replicas, and the loss of any `<n>` of these servers | The loss of all of them, or a power failure of all their hosts at once |

On disk means that the state was written and forced to disk, so it survives a power failure. `IN
MEMORY` is the least a `SYNC` waits for: a replica stores its copy as it always does, and the
statement does not wait until the disk has it. The owner saves at both levels that ask for replicas,
so the state is then on at least `<n>` + 1 servers. Different partitions can have their replicas on
different servers.

No level covers what changes after the statement was sent, nor a state [without a saved
form](#what-has-no-saved-form). A `SYNC` is no backup either: each save replaces the one before it,
so a mistaken `DELETE ... STATE` is saved like every other change.

### What A Sync Covers

A `SYNC` covers every change the domain's graph nodes had made to their state before the statement
was sent. A branch that had only just appeared is covered as well, and so is what an operator
[changed in the state](state-inspection.md#changing-state): no loss that the level covers brings
back a row that a `DELETE ... STATE` removed, or undoes what an `UPDATE ... STATE` corrected. What
changes after the statement was sent may be saved with it or not. Each partition is saved at a
moment of its own, so the saves together are no picture of the domain at one instant; a
[backup](backup-and-restore.md) takes one. A graph node created after the request is not covered,
and one that is dropped meanwhile is left out of the answer. [What Each Graph Node
Keeps](control-plane.md#what-each-graph-node-keeps) lists the states.

A graph node that runs on every server, such as the ingestor of an HTTP endpoint, keeps a state of
its own on each of them, and no other server copies it. No replica is asked for it, whatever the
level: `DURABLE` saves it on its own server, and `IN MEMORY` has nothing to do. The answer has one
entry for each server that ran the graph node at the request. A cordoned server goes on running it,
so it saves its part like every other one. A server that leaves meanwhile takes its part with it,
and that part fails, whether the server crashed or was shut down.

A relay's materialized state is covered as a read would show it. A row the relay took and still has
queued for the state is not in it yet, so the statement does not cover that row.

The rows a reorderer holds back and the records a correlator holds until their partner arrives are
covered too, and a crash or a lost server leaves them as it leaves their regular copies. A `STOP` or
a move cuts them all the same, whatever was saved before: a source that waits for their
acknowledgement sends them again, and a `MODE NO ACK` source loses them ([Held Rows When A Node Is
Lost](processors.md#held-rows-when-a-node-is-lost), [Held Records And
Recovery](processors.md#held-records-and-recovery)).

Of a WASM guest a `SYNC` covers what the guest [saved of
itself](wasm-state.md#what-survives-a-failure) after each of its callbacks. Input that a guest keeps
for later without putting it into its save is in no copy. If the guest is lost, a source that waits
for the acknowledgement of that input sends it again, and a `MODE NO ACK` source loses it.

### What Has No Saved Form

Some states have no saved form, so no save of any kind has them, and they end with the server that
holds them. The last line of a `SYNC`'s answer names each graph node that keeps one, and the
statement succeeds beside it:

| In the answer | What the graph node keeps |
| --- | --- |
| `required_wait_messages` | Messages a `REQUIRED WAIT` holds until their state is present |
| `emitter_uncommitted_records` | Records an emitter has not completed |
| `iceberg_staged_rows` | Rows an Iceberg emitter staged for its next commit |
| `rate_limit_allowances` | What an ingestor's `RATE LIMIT` still allows |

What an emitter has delivered is no state of the graph, and the answer does not name it. The series
that a [Prometheus exposition emitter](emitters.md#prometheus) serves are such output: they start
from nothing when its server restarts or another server takes the emitter over.

### What A Sync Waits For

A `SYNC` holds nothing up: no input is paused, no transaction and no other change of the domain
waits for it, and the regular saves keep their schedule. It has no time limit of its own. What
cannot be saved or copied yet is waited for, and the statement goes on by itself once it can be. It
follows a partition that moves to another server, and a replica that takes the place of another.

[`SHOW OPERATIONS`](domains-and-time.md#ending-a-waiting-operation-by-hand) lists what a `SYNC`
waits for, one row for each graph node, server and reason with the number of its partitions.
`DESCRIBE DOMAIN` lists the same as `sync waits for`, below the `sync` with its id, and `SHOW
CLUSTER STATUS` under `[syncs]`. The leader runs every `SYNC`, so another node answers `known to the
leader` there.

| What it waits for | When |
| --- | --- |
| `a server to run it` | No server runs the partition |
| `its owner to begin` | The owner takes the partition over, starts it or hands it to another server, has not answered yet, or is no longer among the servers the cluster sees as live. Or another server is being prepared to take the partition over |
| `its owner to save <states>` | The owner saves these states. A processor that could not bring its branches back on that server has nothing to save there: the server's log says why, and the statement waits until the processor moves |
| `capacity on its owner to save <states>` | The owner has no free worker or no memory for the save until other work returns some |
| `more servers to keep copies (<n> assigned)` | The cluster has too few servers for the replicas the level asks for. A cluster of one server waits for a second one, for example |
| `replicas on <servers>` | These servers have not confirmed their copies |
| `a majority of the cluster to confirm its leader` | Every partition reached the level, and the leader makes sure that it still leads before it answers |

What a partition waits for is what its owner said last. The leader keeps showing it while it cannot
reach that server, until the server answers again or the cluster no longer sees it as live.

A server that the cluster [counts as lost](interconnect.md#judging-a-run-lost) may still answer
while another one is being prepared to take its partitions over. That one goes on from a copy which
may be older than what the first server saves now, so these partitions wait. If the first server
keeps them after all, the statement goes on with it. If the other one takes a partition over, the
statement fails.

The confirmations a `SYNC` waits for are answers to questions of its own. The ordinary ones of the
table [above](#how-copies-reach-the-replicas) do not count, because a replica confirms a Kafka
position before it has stored it. A replica that a `SYNC` asks stores first, and for `DURABLE` it
also forces its copy to disk.

A replica counts from its confirmation until the cluster no longer sees it as live. One that is lost
just before the answer may therefore still be counted, like one that is lost right after it. A
replica stores its copy before it confirms, so one that only restarts still has it.

While the keys of a repartitioned parametrizer move to their new partitions, the partitions they
leave are covered as well. A key could move from a partition that has not saved it yet to one that
already did, so the statement then asks the partitions once more. A key that moves after the answer
is as safe as [its move](partitioned-branches.md#guarantees-and-failures) leaves it.

### How A Sync Ends

A `SYNC` succeeds once every partition has reached the level. It fails in two cases, and its answer
then says how far each partition came:

- **It is called off.** `CANCEL '<id>'` does that, and so does its `CANCEL AFTER`. The client that
  sent it calls it off by interrupting it or by closing its session. It also ends when the domain
  begins to stop, because a `STOP` does not wait for a `SYNC`, and when the server that runs it
  loses the leadership.
- **A partition can no longer reach the level.** The first such partition ends the statement. The
  answer says of each other partition whether it had reached the level or what it still waited for.

A partition fails for one of two reasons:

- `its owner was lost`: the server that ran the partition left or restarted, or a failover or a
  forced recovery put another one in its place. What took its place may have started from an older
  copy, one without a change the `SYNC` covers. The statement cannot know, so it fails even when
  nothing is missing: it may fail without need, but it never reports a safety that was not reached.
  No other server has a copy of the part a graph node keeps on every server, so that part fails with
  its server: once the server restarted, or once the cluster counts it as lost. A server that [runs
  no graph](control-plane.md#a-node-that-runs-no-graph) loses its partitions like one that is down.
  A planned move hands the whole state over and fails nothing, unless the server that the partition
  left restarts at the same moment. A server that cannot write to its disk [stops
  itself](#local-database-failures), so a failed disk shows as a lost owner as well.
- `its owner could not save it`: the save failed on a server that goes on. The log of that server
  says why.

Whichever way it ends, what was saved stays saved, and running the statement again is safe. Nothing
of a `SYNC` is stored, neither the request nor how it ended. A client that lost its connection to a
running `SYNC` sends the statement again.

### Adding A Kind Of State

A change that gives a graph node a new kind of state, or a saved form to a kind that has none, does
all of this at once:

1. **Declare it** in `crates/models/src/node_state.rs`: which graph nodes keep it and under which
   configuration, whether replicas keep a copy, whether an archive carries it and which tables show
   it. Every match there names every state, so nothing compiles until the new one has its answers.
   Forced recovery, planned handoffs, backups, `SYNC` and `DESCRIBE` read that declaration and keep
   no list of their own.
2. **Name what is stored** in `crates/interconnect/src/runtime_state.rs`: the stored kind, its place
   in `RuntimeStateKind::of_component`, and the identity its copies are stored under, with the
   fingerprint of the schemas that lay it out.
3. **Save it in the one way.** The state of a branch joins `ReplicatedBranchState` with a snapshot
   codec, and the branch's snapshot task saves it. A state that a unit keeps once gets its writer
   from `StateSnapshotTasks::spawn_checkpoint_writer`. Either writer serves the regular save, a
   `SYNC` and the last save of a stop.
4. **Copy it in the one way.** The owner stores a change before a replica gets it, and a replica
   stores its copy and forces it to disk before it confirms it.
5. **Tell the clients its name** in the session schema and in every [host
   library](client-host-bindings.md), because the answer of a `SYNC` can name it.
6. **Show it and archive it**, as [Adding A Readable
   State](state-inspection.md#adding-a-readable-state) and [Backup And Restore
   Architecture](backup-and-restore-architecture.md) describe.
7. **Prove it.** A scenario changes the state, runs `SYNC` and loses the owner. Nothing else shows
   that the state of a branch was left out, because a `SYNC` [counts the writers that
   joined](data-plane-concurrency.md#saves-on-request) and cannot miss one that never did. A chaos
   scenario and a qualification ledger hold what the state promises after a loss.
8. **Describe it** in the tables of this section and of [What Each Graph Node
   Keeps](control-plane.md#what-each-graph-node-keeps), and say in the graph node's own chapter what
   the loss of its owner does to it.

## Restart And Recovery

In [whole-node Turmoil scenarios](./interconnect-simulation.md#whole-node-scenarios), a host's
tasks end together and ordinary destructors run. Its replacement uses the same node identity and
opens its own stores through the normal startup path. These scenarios exercise rejoining and
runtime recovery under the recorded network faults. Real-process chaos covers SIGKILL and
durability when destructors have no opportunity to run.

### Recovered Ownership Is Fenced

A restarting node does not execute the ownership recorded in its own database until it has proven it
is caught up with the cluster **and received an explicit, run-bound scheduler admission decision
for this run**. On each process start — and whenever consensus revokes a previously held grant
within the same process (for example after `RecordNodeLoss`) — it waits for its own `NodeRecord` to
commit, asks consensus for a linearizable strict quorum read (confirming leader authority and
applying locally through the committed boundary), commits a `RequestRunAdmission` bound to its
exact `ClusterNodeIdentity` and `AdmissionGeneration`, and waits event-driven for the leader
scheduler's matching `CommitRunAdmissionDecision` committed strictly after that request. A positive
reaffirmation is required even when placement, revision, and model digest are unchanged; a server
may also be authorized for zero units. If a previously held grant is revoked in consensus within
the same process, `AdmissionGeneration` advances and `ApplicationProgress` resets so late reports
from the earlier admission cannot satisfy a later barrier. It asks again after a failed read once
the leadership changes and, when it could not reach the leader, once a node's availability or a
connection changes. No timer paces it.

After admission, every local publication and execution boundary — registry view publication, route
installation, passive recovery, prepared and ready progress reports, ingestor activation, domain
clock installation and tick publication, planned move activation, and WASM state resets — rechecks
that the locally held admission grant still matches consensus. The control plane converts the
committed schedule into a complete typed execution revision before runtime installation. Running
and stopped domains use that same revision for local placement, state identities, passive recovery,
and ownership handoff. The ownership fingerprints it carries are those of the committed Models and
unit records. If an installation fails, the failed revision is not recorded as applied, and the
next attempt plans each domain's change from the schedule that domain's execution runs, including a
domain the failed attempt had already brought to the revision.

The background installation supervisor retries an application that failed on this node on the
admission loop's half-second cadence without requiring another committed change. When this node did
its part and another node did not, the supervisor retries nothing and
[waits for the other node's part](./command-completion.md#waiting-for-another-nodes-part). It also
retries no revision whose Models do not build into a graph, which
[waits for the next change](./control-plane.md#the-registry-view). Schedule and domain updates end
every such wait immediately, and each attempt reads the current admitted state. This also recovers
from a transient construction refusal after catch-up. A successful application waits for the next
update; shutdown cancels a pending wait. The retry does not advance the domain's start generation or
reissue its commands.

Until admission succeeds, the node is live but inert with respect to ownership. Its public listeners and
its interconnect answer requests, which keeps configured listening entities available on every live
node, but no runtime routes exist, so a payload it accepts cannot reach recovered graph execution.
An endpoint request therefore finds no route and is refused with HTTP 503 until the node installs
its first revision, never with the 404 that a withdrawn route returns.
A client producer or consumer open is refused as temporarily unavailable until the node has passed
the catch-up barrier; the node does not report a stale local missing or stopped domain as a terminal
endpoint refusal during that interval. The client can retry the open on its restored session.
A former owner restarted while cut off from consensus therefore produces no output, and once
connectivity is restored it observes the current schedule and forwards traffic to the node that now
owns the work.

The node's log marks the boundary. When its first read attempt fails, it logs this once per process
at `warn`:
`runtime execution is waiting for linearizable consensus catch-up`. When admission succeeds, it logs
`runtime execution admitted after linearizable consensus catch-up` at `info`, with the
`committed_log_index` it applied through.

At startup the node offers the peer endpoints retained in its Raft membership as gossip seeds. A
former bootstrap node therefore has a path back to surviving peers even if it was originally
configured without a bootstrap host. The endpoints only initiate authenticated contact; gossip
establishes each peer's current incarnation and endpoint before normal peer routing and runtime
admission proceed. A recovered endpoint that does not resolve is skipped while other seeds and
incoming gossip remain available. A configured bootstrap host that does not resolve is skipped on
that restart when recovered peer endpoints are available; a node without them still needs the
bootstrap host for first contact.

This is the fence that prevents crash recovery from reviving an obsolete owner. It is a
process-start admission proof only: connectivity lost after admission does not revoke execution.

### Checks Before A Node Rejoins

Every start, the first and one after a forced ending alike, passes the
[startup preflight](./node-settings.md#the-startup-preflight) before the node binds a listener or
opens a store: its directories prove writable, its memory limit holds its budgets, its quotas fit
its database volume, and its resolver loads. A refusal exits with status `1` and leaves the node's
stores as the previous run left them: the preflight creates a directory only when it is absent, and
removes the probe file it writes. A returning node that starts with peers to reach is then held to
the cluster's prerequisites as it rejoins. When a connection it dials is refused before any has
completed, or the clock of a peer it completed a handshake with is beyond its tolerance, it stops
and exits with status `1`, while the incumbents keep running. A refusal during live-policy
discovery ends that wait at the stop request and cleans up the started subsystems before returning
the typed join error. After startup, the ordinary shutdown phases handle the refusal.

### Whole-Cluster Restart Keeps Ownership

When every node restarts, the first node to lead can form a quorum while the others are still
starting. That moves no work: a voter is lost only once the leader's own health probes of its
recorded run have failed for the whole node-unavailability timeout, ten seconds by default, and the
leader that has just started has not probed anyone yet. Each owner that answers within that time, as
its recorded run or as the new one the restart began, keeps its work and restores it from its own
storage and replicas. No further grace exists, and gossip delays or shortens none of it: a voter
whose first heartbeat reaches the leader through another peer, or not at all, is judged by its
answers alone.

A voter that never returns is recorded lost when the timeout ends and is then eligible for ordinary
failover. A verdict recorded before the restart is still recorded after it: it ends when the node's
new run commits its record, and a new leader acts on it only once its own probe of that run has
failed. See [Judging A Run Lost](./interconnect.md#judging-a-run-lost) and
[Planned Ownership Handoffs And Failover](./control-plane.md#planned-ownership-handoffs-and-failover).

### Restoring Processor Branches

A processor task restores the branches its branch lifecycle checkpoint names before it takes any
input. It reads the checkpoint an ownership transfer left for the node, else the lifecycle the node
holds, else the one its storage keeps, and each branch resumes the incarnation the checkpoint
records. A window branch therefore reopens the window its retained rows hold, a reorderer branch
holds the rows of its copy again, each in the route that held it, a correlator branch waits for the
partners of the records its copy holds, and a deduplicator or WASM branch resumes the state it
checkpointed. One restore reports once, at `info`, the window branches that reopened a running copy
rather than a final one, as [What Survives](#what-survives) describes. A deduplicator checkpoint
names the incarnation its keys belong to, and a branch resumes only its own: [Deduplicator
keys](data-plane-concurrency.md#deduplicator-keys) describes what becomes of keys from another
lifetime of the branch key. The copies of a reorderer and a correlator name theirs for the same
reason. The restore reads only the node's state and the processor's execution plan, which carries
the schemas a window's retained rows, a reorderer's held rows and a correlator's records are read
under, so it does not wait for the domain's routing, which installation publishes after it starts
the tasks.

A restored branch of a parametrized reorderer or correlator passes on none of what it continued with
until its unit has found the branch in the list of the parametrizer partition that owns it. The two
are recovered apart, so a copy can belong to a branch the partition has since evicted. This node can
also have missed that the branch began. So the unit first has the partition's owner
[confirm](branch-owned-runtime.md) the list that this node holds. It then compares its branches with
that list, and does so again whenever the list changes. A branch the list names releases what is
due, and a branch it does not name ends with what it held. The unit [reports
it](processors.md#branches-lost-with-their-list) if the partition lost it rather than ended it.
Input that reaches the branch also proves that the partition has it. An unparametrized processor has
one branch, which nothing removes, and waits for nothing.

A window reopens in the node's state-read memory, which it takes whole before it opens anything and
gives back once its rows are the running window's. The held rows of a reorderer branch and the
records of a correlator branch reopen the same way. Any number of branches that reopen together
therefore wait for each other and all reopen, as long as the pool holds the largest of them. One the
pool could never hold is refused at once: its processor logs the bytes it needs beside the pool's
size and makes no further attempt on this node, since every attempt would be refused the same way.
It reopens once the node is started with a larger
[`--execution-state-read-memory-bytes`](sizing.md), or on a node whose pool holds it. A materialized
relay's units start the same way, one after another on each node, so the pool need only hold the
largest of them.

The entity's branch-aggregate metric checkpoint also retains exact bytes for its revision, including
elapsed metric fields. Capture, persistence and bulk transfer agree on those bytes while the handoff
gate is held, and the recovering owner retains them until its next dirty metric revision.
See [checkpoint synchronization](./interconnect.md).

A restore installs every branch or none. It builds each branch and opens its retained state first,
starts the branch tasks only once all of them are built, and releases a transferred checkpoint only
after that.

Opening a branch's retained state waits for capacity rather than being refused. A decode of a window
or of held rows that finds its memory class full waits for room, ahead of any charge that asks after
it, and a charge or a decode of an inferencer's carried state waits for room or a data-path permit
the same way. While the restore waits, the task handles commands as described below. The first room
or
permit that frees goes to the waiting restore, which continues the same attempt. While an ordinary restore makes
progress, commands such as the lifecycle checkpoint of an ownership handoff wait until it has
installed every branch.

An attempt that fails because what it reads has not arrived on this node yet waits for it, with no
timer: an unpublished state identity waits for the node's next published state assignment, and a
handed-over branch whose lifecycle is missing, or older than the branch, waits for the next lifecycle
the node installs. Each attempt subscribes to both before it reads anything, so one that arrives
while the attempt runs starts the next attempt at once. An older checkpoint can also name a branch
whose key another unit holds since the partition count changed. A restore leaves such a branch out,
and it asks no other node for that, as [Claimed Keys And Outdated
Copies](data-plane-concurrency.md#claimed-keys-and-outdated-copies) describes. Every
other failure fails the same way
however often it is tried: a checkpoint that does not decode, a window larger than the whole
state-read pool, or an inferencer session or domain clock that cannot be bound. The task then
installs nothing, logs `failed to restore processor branches; this node makes no further attempt,
and their input waits until the processor moves or this node restarts` at `error` with the cause,
and makes no further attempt on this node. A node database that cannot be read stops the node
where the read fails, as every [local database failure](#local-database-failures) does, so no
attempt sees that failure. Until an attempt succeeds,
whether the restore waits for capacity, for what it reads, or for good:

- Its relays keep their records and apply backpressure upstream. Each restored branch resumes
  the lifetime and retained state recorded in its checkpoint before it handles any input.
- The parametrizer partition of a reorderer's unit removes no branch by its [`TTL`](relay.md#ttl),
  because the rows the unit has yet to bring back keep their branches alive.
- A lifecycle checkpoint or WASM guest-state reset request is refused promptly while the input
  stays queued. A state inspection answers `not_ready`.
- A handover captures how many batches are already queued on each input. When there are waiting
  batches, the old task finishes restoring, processes that finite set using its existing plan,
  and hands over the resulting branch state. An empty handover passes the unrestored branches
  straight to the replacement, which restores them itself.
- A terminal stop can end a wait for capacity, releasing the restore's place in line and
  resolving queued work under the stop's drain policy.

A failure that nothing ends, such as a checkpoint written in a shape the node no longer reads,
keeps the processor waiting, unrestored, and logs its error once.

### Checkpoint Identity

A restart reopens a runtime-state checkpoint only under the identity the committed schedule
publishes for its scheduled unit. Kafka domain offsets and the metric summaries behind `DESCRIBE`
output depend on no schema: they are keyed by their entity and unit alone and survive a restart
whatever schemas changed while the node was down. Every other checkpoint, including deduplicator,
window, and materialized relay state, branch lifecycle records, and WASM guest state, is keyed by
the fingerprint of the schemas its entity lays records out by, and WASM guest state also by its
generation. Window state additionally includes the current window model, without its error arms, in
its identity, so a replacement that changes `WIDTH`, `STEP`, or aggregate expressions begins with an
empty window even when its schemas are unchanged, and a change of its error arms keeps the open
window. Correlator state additionally includes what gives a waiting record its meaning: the inputs of
both sides, the key, the match policy and the relays whose materialized values the record observed.
For example, an enforced stop leaves a copy of the orders that waited. A correlator whose key is
altered before the next `START` begins without them, and one that got only a longer `MAX TIME`
continues with them under the new limit. Inferencer state additionally names an
`InferencerModelFingerprint` over the resource,
pinned version, file, state declaration and the inputs that read state, so a different binding
cannot reopen its tensors. Its frame records the snapshot revision, tensor shapes, exact float bits
and branch incarnation. A checkpoint written under a replaced fingerprint is never restored as the
new layout, served, replicated, handed over, or selected by a forced recovery. Applying the
committed schedule of a running domain removes it, and with it everything the node holds in memory
under that fingerprint: the unit's list of branches, its states and their replication. A later
change can bring the fingerprint back, as dropping a field that an earlier change added does. The
unit then begins with nothing under it, on its owner and on every replica that applied both changes,
and its copies reach the replicas like those of any other unit. While a domain is stopped nothing is
removed, so a change that is taken back before the next `START` keeps the state the stop saved.
What a node holds in memory for a unit that leaves the schedule ends with the unit, whether the
domain runs or is stopped. Until the node has applied a schedule that names an entity, it has no
fingerprint for that entity's schema-bound state and does not place that state at all.

Within one placement, each checkpoint also records an owner history from the committed Raft log
and a local revision within that history. The former changes when the owner changes, the unit is
removed and recreated, or its owner starts a newly committed run. The latter may restart from a
crash. Replication, acknowledgements, handoff and forced recovery compare the history first, then
the local revision. Physical state keys remain the placement keys above, so older copies can be
found and rejected without treating their local numbers as current. A checkpoint always names the
history of the run that formed it. That history goes on into a later one only while the node of the
run stays the unit's owner.

Recovery also validates the current representation before decoding its counts. The dedicated
consensus database identifies its fixed-width 64-bit count shape; unrecognized stored state fails
with an instruction to recreate it. The registry recovers nothing of its own: it holds no graph
definition until the node has caught up with a majority, and then builds its whole view from the
admitted revision, domains removed while the node was away included, so an interrupted catch-up
leaves nothing for the next start to read. Window checkpoints use the
current runtime-state kind and `NVXWIN64` frame signature, and a correlator's copies use
`NVXCORRL`. Native decoding of an archived count is
checked and cannot truncate it to fit the target. Consensus recovery accepts only the records its
state writer stores, each under its own canonical key and in a state its transitions reach, and
fails on anything else with the same instruction. See
[Archived Counts](./typed-states.md#archived-counts) and
[Storage Layout And Compatibility](./consensus-storage-and-replication.md#storage-layout-and-compatibility).

### Interrupted Snapshot Installation

Installing a consensus snapshot publishes the manifest and a marker naming the generation whose
records still have to replace the state machine, then replaces those records and clears the marker.
A node that stops anywhere between the two finds the marker on its next start and redoes the
replacement in full, however far the interrupted attempt had got. It publishes no recovered state
until that replacement finishes. Sections staged before any manifest was published never become
active; startup marks every generation the current manifest does not name as unreferenced, and a
later durable consensus batch removes it. See
[Transfer And Installation](./consensus-storage-and-replication.md#transfer-and-installation) for
the section, marker, and final-publication boundaries.

### Replayed Forced Recovery

A completed forced recovery is recorded durably against the ownership transition itself, not against
the process or schedule that executed it. Reapplying that retained schedule after a destination
restart or a later domain rebuild is therefore a no-op rather than a second recovery, and any newer
checkpoints the destination has published since are preserved. The WASM guest-state generation the
recovery published is part of that committed schedule, so reapplying it names the same generation
and starts no further lifetime.

### Abandoned Preparations And Staging

A new leader reconciles durable handoff preparations after a coordinator or participant is lost, as
described above. Resource uploads that were staged but never promoted are removed at startup, so an
upload interrupted by a forced ending leaves no partial version behind. Only the store's own staging
directories begin with a dot: a resource whose name does keeps a directory whose name writes that
dot as `%2E`, so startup never removes its versions. See
[Resource Versions And Bindings](./resource-versions.md).

A backup archive a node retains for download is a temporary file in its staging area and is never
durable. Stopping the node, gracefully or not, loses it: a later download is refused, while the
backup's recorded outcome stays retained under its execution reference. A backup that the stop cuts
off gives back what it staged on this node as it ends, and what other nodes staged for it once they
see that this run of the node ended. See
[Backup And Restore](./backup-and-restore.md#downloading-the-archive).

Unpublished restore checkpoint namespaces remain in the runtime database after an interrupted
installation. Every restarted node's admitted maintenance borrows its applied consensus revision
before taking the checkpoint installation barrier. It retains selected publications, applying
installations and generations ahead of catch-up; without an applied log it retains all generations.
Terminal or superseded applied attempts are reclaimed in bounded deletion batches, including
chunks without receipts. Terminal teardown cancels the maintenance caller, and its storage job
checks cancellation between bounded units. A later startup resumes from the remaining keys.
The same owner reclaims selected-namespace chunks made unreachable by ordinary or replica
checkpoint replacement, ownership recovery or purge, including after restart. It keeps the
selected publication and every currently referenced segmented revision.
Reclamation preserves snapshot readers and never completes an installation or opens its `START`
gate. See [Restore Staging
Maintenance](backup-and-restore-architecture.md#restore-staging-maintenance) for the sweep and [restore
checkpoint storage](backup-and-restore.md#restore-checkpoint-storage-quota-and-metrics) for quotas,
metrics and physical storage limits.

### Domain Time

The paced mapping, lifecycle generation, and authority fence recover from consensus state. Tick
progress, delivery loops, local read watermarks, and process-monotonic deadlines do not. After a
restart, nodes install the committed mapping and the leader reconciles an authority among the
current live voter incarnations. Because the authority identity includes the process incarnation, a
restarted process with the same node name cannot act as the authority its predecessor was. See
[Domain Clock](./domain-clock.md#recovery-and-distributed-guarantees).

## Observability

Shutdown is observed through its log, not through a dedicated metric family. There is no
shutdown-specific metric; a node that is shutting down is identified by its phase log lines and by
`terminating: true` in its status.

The phase records are the primary signal:

| Level | Message |
| --- | --- |
| `info` | `termination signal received; requesting graceful shutdown` |
| `info` | `termination signal received while graceful shutdown is already in progress` |
| `info` | `advertised terminating process incarnation` |
| `info` | `public listeners still hold client connections after their grace period; cutting them` |
| `info` | `shutdown admission phase finished` |
| `info` | `this node is turning off and stopped taking part in service work` |
| `info` | `judged which domains other nodes go on running while this node saves what it holds`, with them in `elsewhere` |
| `info` | `closed local intake; saving what this node holds` |
| `info` | `the domains other nodes go on running changed while this node saves what it holds`, with them in `elsewhere` |
| `info` | `the work in motion on this node rests` |
| `warn` | `graceful shutdown cut held work that has no saved form yet`, and the other cuts of [What The Save Cuts](#saving-what-the-node-holds) |
| `info` | `this node saved what it holds` |
| `info` | `shutdown save phase finished` |
| `info` | `moving this node's units to other nodes within the shutdown timeout` |
| `info` | `every unit of this node moved to another node` |
| `info` | `no other node can take this node's units, so they stay saved here and a restart restores them` |
| `error` | `this node's units did not all move before the shutdown timeout passed or their move failed, so the units left stay saved here and a restart restores them: a cluster disruption` |
| `warn` | `timed out telling the nodes that asked for state changes how far they came` |
| `info` | `shutdown move phase finished` |
| `warn` | `terminal teardown is still running past the shutdown timeout` |
| `info` | `shutdown terminal-teardown phase finished` |
| `warn` | `the process did not exit within the task grace period after its node stopped; exiting now` |
| `warn` | `repeated termination signal received; abandoning graceful shutdown` |

An interrupted stopping-node drain logs at `info` with the stopping node's `node_id` and the
original `report`. The message is `stopping-node drain interrupted: <observation>; remaining
work can be retried at the observed leader`. If the observation says the leader could not confirm
its lease in a given term, the same node may still lead. When the observation reports a move, it
names the new leader if known. While time remains in the shutdown budget, the stopping node waits
25 ms and reads the current leader again before retrying the remaining drain.

Other drain decisions and failures are logged beside them: `preserving operator cordon across graceful
shutdown`, `moving this node's units to other nodes within the shutdown timeout`, `timed out reaching
the leader before requesting a graceful shutdown drain`, `drained local node before graceful
shutdown`, `the leader found no other node that can take the units left on this node`, `failed to
drain local node before graceful shutdown`, `the leader did not answer this stopping node's request,
so the node asks the leader it observes next within its shutdown timeout` (with its `request`,
`drain` or `cordon release`), `every node that could take this node's units began stopping or left,
so it stopped asking the leader to move them`, `timed out moving scheduled work off the local node
before graceful shutdown`, `cleared shutdown drain cordon before graceful shutdown`, `failed to
clear shutdown drain cordon before graceful shutdown` and `timed out clearing shutdown drain
cordon`. The drain and cordon records name the `leader` that acted, which is the
node itself when it leads, and carry the leader's account of each moved unit as `message`;
`timed out clearing shutdown drain cordon` carries the `timeout` the release waited. Each phase
record carries its outcome, so `outcome=Completed` distinguishes a finished phase from an abandoned
or forced one. The record that the public listeners' connections are cut carries the
`shutdown_task_grace_period` they had; it appears only when a client still held a connection open,
and the stop admission phase still finishes `Completed` when the cut lets the listeners close
before the deadline.

A terminal teardown still running once the shutdown timeout has passed records `terminal teardown is
still running past the shutdown timeout` at `warn` for each step it stays on for the task grace
period, with the `step`, the `shutdown_timeout` and, while it stops the runtime, the runtime's own
step as `runtime`. The record ends nothing and delays nothing: the teardown goes on. A teardown that
begins only after the moves used the whole timeout, and goes on from step to step, records nothing.
The steps are, in order:

| `step` | What the teardown waits for |
| --- | --- |
| `stopping the background tasks` | The node's background tasks, failure detection excepted, each for at most the task grace period |
| `ending the service tasks` | The service work the node still tracks |
| `finishing the installation of the committed state` | The installation of the committed state still under way |
| `stopping the runtime` | The runtime. Its own step is `ending the client ingestor endpoints`, `stopping the ingestors of domain '<domain>'`, `stopping the execution of domain '<domain>'`, `writing the last snapshots`, `ending the entity gates`, `ending the remote acknowledgement watchers`, `ending the checkpoint announcements` or `finishing blocking cleanups` |
| `stopping failure detection` | The application-health probes and the view of live peers they publish |
| `stopping consensus` | Consensus |
| `leaving cluster membership` | The terminating advertisement to propagate, and then gossip |
| `stopping the interconnect` | The interconnect, which drains its transport within the task grace period |
| `closing the stores` | The node's databases |

An ingestor instance that stops before its transport confirmed positions it read records
`ingestor instance stopped before its transport confirmed positions it read; the transport presents
them again` at `info`, with the `domain`, the `ingestor`, the `instance` and the count of
`positions`.

An emitter records what finishing its emitter did when it stopped, with the `domain`, the `emitter`,
the `emitter` and the `ending`: `stop` for a stop that drained it, `teardown` for terminal teardown,
and `interaction_stopped` when its relay interaction ended without either:
`emitter sent the records its transport client held` at `info`, and
`emitter stopped before its transport client sent every record it held` at `warn` with the
`error`, which counts the records the client still held. That failure is also the emitter's
transient error and an error event.

Runtime teardown records, once at `warn`, every domain task still stopping after the node's
`--runtime-stop-report-after`, and goes on waiting for it: `stopping task is still finishing the
work it holds; waiting for it` carries the `domain`, the task's entity as `ingestor`, its
`task_kind` (`scheduled node`, `scheduled emitter`, `generator`, `reingestor`, `scheduled node
placement` or `domain execution`) and the time `waited`, and a relay's state tasks and a processor's
branch tasks record the same wording for their kind. The generators and the reingestors of a domain
still stopping at the threshold are recorded at the same moment, one record for each. A relay with a
batch still on its way to a reader on another node records `a stopping relay still delivers batches
to readers on other nodes; waiting for them` with the `domain`, the `relay` and the time `waited`. A
task terminal teardown ends because the limit of the node's termination passed while it was still
finishing its work is recorded once at `warn`: `stopping task was still finishing the work it holds
when the limit of its stop passed; ending it` carries the same `domain`, `ingestor` and `task_kind`,
an ingestor's source recording the `task_kind` `ingestor`. `relay state task did not stop cleanly`
carries the `domain`, the `relay`, the `unit` and the `reason` of a relay state task that was
cancelled or that the limit ended, whose reason then says it `was still finishing the work it holds
when the limit of its stop passed, and was ended`. For the batches a relay still delivered then, `a
stopping relay still delivered batches to readers on other nodes when the limit of its stop passed`
carries the `domain` and the `relay`.

Existing metric families move during shutdown without naming it. Interconnect stream resets count
`reason="shutdown"`. The ingestor quiesce families change as intake stops, but they carry no cause
label, so a shutdown hold is not distinguishable there from another hold. Live branches fall
without incrementing the eviction counter, because a stopping node is not evicting branches. A
client ingestor's endpoint logs `ended the producers of a client ingestor` at `info` with the count
and reason `shutting down`, its gauges fall to zero, and the batches it answered while draining are
counted under `nervix_client_ingestor_submissions_total` as `draining` refusals or as the outcomes
their roots resolved to. See
[Metrics And Observability](./metrics-and-observability.md).

The health endpoints do not describe shutdown. `/livez` answers while the process is alive, and
`/readyz` reports whether the node has loaded the committed graphs since it started and currently
knows a leader. Neither turns negative when the node
starts terminating, so an orchestrator that removes endpoints on readiness failure will not remove a
stopping node on that signal alone. Closing the public listeners in the stop-admission phase is what
ends client traffic.

### Troubleshooting An Incomplete Shutdown

Start from the outcome on each phase record.

- **`shutdown terminal-teardown phase finished` absent, process exited `130` or `143`.** Something
  sent a second signal. Give the node its full shutdown timeout and the time its save takes, or raise
  the supervisor's grace period so it does not signal twice.
- **`shutdown save phase finished` absent, process killed.** The save did not end before the
  supervisor's grace period. The save waits only for work in motion; read the node's last records
  for a publish on the wire whose destination does not answer, or for storage that stopped
  answering. Where `judged which domains other nodes go on running while this node saves what it
  holds` names a domain that goes on elsewhere, look for an emitter of it whose destination is down
  as well: batches that wait behind the record it retries hold the save open.
- **`shutdown move phase finished outcome=Disrupted`, exit status `1`.** The node's units did not all
  move to other nodes. The records below say why; the units that did not move stay saved on the
  node, and their work stops until it restarts or the cluster gives them other nodes. Raise
  `--shutdown-timeout` together with the deployment grace period if the moves legitimately need
  longer.
- **`terminal teardown is still running past the shutdown timeout`.** The shutdown timeout bounds
  only the moves and the tasks of an execution no save stopped, so the record ends nothing else. It
  names the `step` the node is still on and, while the node stops its runtime, the domain or the
  service the runtime is on as `runtime`. A later record
  with another `step` or `runtime`, or `shutdown terminal-teardown phase finished`, says that the
  teardown went on. A stop of the runtime that waits on a peer ends once failure detection judges the
  peer gone, within about `NODE_UNAVAILABILITY_TIMEOUT` of the peer's last answer. A step that lasts
  longer than that waits for something else, such as storage that stopped answering or a peer that
  is live and does not answer. The supervisor's grace period is what ends it.
- **`the process did not exit within the task grace period after its node stopped; exiting now`.**
  The node had finished stopping, and the process ended without what its `step` waited for, with the
  exit status its shutdown chose. `finishing the jobs on the protected blocking threads` or
  `stopping the native runtime and its blocking threads` names a job or a blocking call that had not
  returned, such as a startup probe stuck in a driver or a read from storage that stopped answering.
  `flushing the trace export` names a collector that did not take the node's last spans in time,
  and those spans are lost. `running the exit handlers of the libraries the process loaded` names
  an exit handler of a library the process loaded that did not return.
  Raise `--shutdown-task-grace-period` only when the wait legitimately needs longer, such as a
  collector that needs longer to take the last spans.
- **`graceful shutdown cut held work that has no saved form yet`.** Expected for work that only a
  timer or further input could move, such as records an emitter holds for a retry because its
  destination is down, records an emitter or reingestor retains on `REQUIRED WAIT`, and those that
  waited behind them. An ingestor with external acknowledgements redelivers the cut work after the
  restart.
- **`timed out reaching the leader before requesting a graceful shutdown drain`.** The node observed
  no leader before its shutdown timeout passed, so none of its units moved.
- **`failed to drain local node before graceful shutdown`.** The leader moved only part of the
  node's units, and at least one of those left could have moved. Its `message` names each unit and
  why its move failed.
- **`the leader did not answer this stopping node's request, so the node asks the leader it observes
  next within its shutdown timeout`.** The request did not come back from the `leader` the record
  names, and `error` says why, such as a leader that left the cluster or a connection that could not
  be opened. The node keeps asking the leader it observes next, so this record alone is no
  disruption. The leader may still have moved some of the node's units.
- **`timed out moving scheduled work off the local node before graceful shutdown`.** The shutdown
  timeout ended the wait for the leader's answer. A leader on another node still finishes the moves
  it began.
- **`timed out clearing shutdown drain cordon` or `failed to clear shutdown drain cordon before
  graceful shutdown`.** The
  release of the cordon the node's own moves set did not complete. Read `raft.cordoned_nodes`
  through another node. When it no longer lists the node, the release committed after all; when it
  still does once the cluster has a leader, the node takes no new placements, and
  `UNCORDON NODE <node_id>` clears the cordon, before or after the node starts again. See
  [Releasing The Drain Cordon](#releasing-the-drain-cordon).
- **Work reappears after a restart.** That is redelivery, not duplication of committed work: the
  save cut those records before they were acknowledged, so their ingestor offered them again.
- **`fatal failure requires immediate process exit: cause=...`, exit status `1`.** The node
  stopped immediately without saving because continuing or saving was unsafe. The `cause=` field
  identifies the exact local fault without sensitive data: a `local node database` or
  `local consensus database` failure (inspect and repair disk health before restarting), a
  `node-owned file failed: <operation> of <file>` storage fault (repair the data or temporary
  volume before restarting; startup removes abandoned staging trees and reclaims or refetches
  resource versions), a `native panic` (defect in Nervix; keep the thread, location and message
  for bug triage), or `broken invariant in <work>` (defect in resumed leader work).
- **Bounded fatal shutdown reached its deadline, exit status `1`, `shutdown terminal-teardown phase
  finished` absent.** A vital service (gossip or a public listener) failed and cleanup did not
  finish within `--shutdown-fatal-timeout` (default `30s`), so the native watchdog ended the
  process. Check the earlier log records for which vital service stopped and which phase stalled.
- **Process refused to start with exit status `1` naming ONNX Runtime or a stuck startup probe.**
  Every node loads ONNX Runtime before serving; verify `libonnxruntime.so` (and the packaged FIPS
  path when running a FIPS image) or inspect the driver/library that stalled during startup
  preflight ([Native Libraries](./node-settings.md#native-libraries)).
- **Process terminated by an operating-system signal without a fatal log record.** Either the
  supervisor sent `SIGKILL` (check deployment grace periods) or a native library such as AWS-LC
  `RAND_bytes` aborted inside native code ([Cryptography](./cryptography.md#digests-and-randomness)).

## Deployment Grace Periods

A supervisor must allow a node to finish its own shutdown: its save, its moves within the shutdown
timeout, its teardown, and its exit within the task grace period. Every deployment should set its
grace period longer than the node's shutdown timeout by the time the save, the teardown and the exit
take, so the supervisor does not kill a node partway through a normal shutdown.

| Deployment | Setting | Value alongside the `10m` default |
| --- | --- | --- |
| `docker run` | `--stop-timeout` | `720` |
| Docker Compose | `stop_grace_period` | `720s` |
| Kubernetes | `terminationGracePeriodSeconds` | `720` |

Docker's own default of ten seconds would kill a node partway through its save. When you change
`--shutdown-timeout`, change the deployment grace period with it. When the grace period ends first,
the supervisor sends `SIGKILL` and the node ends as after a crash: what it saved survives, and its
work in motion, and what it had not saved, is lost. The supervisor's `SIGKILL` is also what ends a
save that never finishes.

## Retained Drain Dependencies

Running ingestor, generator and emitter tasks retain their acknowledgement trackers and confirmation
counters. A drain observes those same registrations. A planned handoff's drain counts emitter retry
state as publishing work even when its buffer is empty, while a stop and a node's save count the
records a retry holds as held work. Idle and already-claimed force-flush participants use a retained
readiness hint; only an available obligation enters the coordinator to claim its generation. A
released claim becomes available again. Task teardown removes its confirmation/status registration,
and pooled emitter teardown removes its wait registration; cancellation clears a pending borrow's
wait through its guard. Handoff watches register before reading their unit's retained freeze
publication, and release publishes thaw before waking them.

Processor and generator handoff selects exact partition units. The dispatch fence, branch freeze,
quiesce counters and queued-consumer observation select the same units, so another partition's
ongoing traffic cannot keep a moved unit waiting. Each partition's relay admission and completion
also contribute to the relay's aggregate sequence, preserving whole-domain drain observations.
Common consumers retain their own lifecycle and bounded queue across all partitions.

## Stopping Spread Intake

An ingestor instance is stopped under its exact `DomainNodeUnitRef`. Node drain suspends intake for
the units whose primaries it owns, waits for their admitted ACK roots and transport confirmation,
and transfers their unit-qualified offsets and branch checkpoints. A sibling whose owner remains
live retains its host task, readiness and ACK roots. Per-partition intake moves with its exact
relay partition component. Whole-domain shutdown still selects every current unit, including
retained work from an ingestor whose live registration has already ended.

Kafka initialization shares cold admission with the exact unit's ownership capture and final
offset write. Stopping refuses new initialization; the final writer waits for an initialization
already admitted to finish or reach its deadline before capturing the final state. Pending
canonical positions survive in the same native checkpoint as the explicit-start generation. A
plain resume transfers a delayed unit's pending positions before it begins polling.

The ending loop closes its transport before its readiness is retired. MQTT input retirement
compares the logical input once and selects only the global indices ending on this node. Forced
node loss retains the transport's declared replay and duplicate limits; instance placement does
not strengthen broker acknowledgement guarantees.

## Live Domain Policy

Domain-drain and entity-gate deadlines come from the installed committed parameter record. Each
operation captures its deadline when it begins. A node's shutdown timeout remains a local
capability. Startup installs a live construction policy and admits the matching consensus
revision before activating graph tasks; it does not replay an unplaced local graph first.

Live-policy discovery runs after public observation starts and is cancelled by the first stop
request. A node stopped before quorum-confirmed runtime admission has no admitted graph to
drain; it still closes listeners, joins its supervised tasks and closes storage through the normal
shutdown owner. A join refusal retains its typed cause through that cleanup.

## Runtime Lifecycle Budgets

`DOMAIN_DRAIN_TIMEOUT` and `ENTITY_GATE_DEADLINE` are committed cluster parameters, both 30 seconds
by default. Each must fit the shutdown timeout of every admitted node. Invalid
changes are refused atomically, and a returning node must provision sufficient local budgets
before it becomes ready. Branch and processor teardown grace scales with the domain drain budget.
[Data-Plane Runtime Policy And Capacity](node-settings.md#data-plane-runtime-policy-and-capacity)
owns the settings and their validation relationships.
