# Data Plane

*Plexus, the Nervix graph definition language.*

The data plane is the runtime execution engine.

It executes the typed revision of a committed schedule. [Execution Plans](./execution-plans.md)
describes the decisions, local binding, and publication that prepare its tasks.

[Connector Crates And The Connector Contract](./connector-contract.md) defines how the host
admits messages from external systems and publishes through external emitters, including their ACK and
commit boundaries. This chapter follows the Arrow batches those boundaries hand to the graph.

It is responsible for:

- receiving records from ingestors
- decoding payloads through codecs
- evaluating structured filters, construction expressions, and side-effect invocations
- computing branch keys at entry and carrying each key through its part of the graph
- batching rows into Arrow record batches at node boundaries
- moving Arrow batches across processors and relays
- materializing selected state
- encoding and emitting outbound payloads

The data plane is intentionally non-transactional.

Transaction commit can gate admission, drain or force-flush graph work, and activate a new
schedule. [Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) explains
which work a planned scope covers and how engagement is reported; in-flight batches and ACK state
remain volatile here.

[Errors And Diagnostics](./errors-and-diagnostics.md) defines how branch-local failures,
materialized-state outcomes, message errors, and recovery classes reach their reporting boundary.

An entry route applies the compiled parametrization once to select a key and partition.
The relay unit for that partition delivers batches with their key, and processors use that key's
state. An unparametrized route carries records without a branch key. See
[Parametrization](./parametrization.md) for the lifecycle and scope of a branch.

Decoded messages are processed in memory as Apache Arrow batches, including batches with one row.
That gives the runtime a columnar format suitable for vectorized processing and batch transfer.

[SIMD Kernels](./simd-kernels.md) describes the typed buffer operations used by JSON boundaries,
delivery-latency recording, domain and window admission, failure and selection bitmaps, integer
arithmetic, and text codecs. Kernel dispatch changes how those operations execute; schema checks,
branch ownership, acknowledgement attribution, and persistence remain the runtime's contracts.

Nervix has three separate persistence boundaries:

- Execution graph configuration is control-plane state. Plexus models, domain lifecycle, and schedules are persisted with strong consistency guarantees before runtime nodes execute them. The control plane turns each committed schedule into a complete typed execution revision; the runtime retains its planned nodes, placement, and executable plans together and does not reread Models during application or recovery.
- Execution node state is runtime state. Selected state such as domain offsets, deduplicator history, materialized relay entries, window accumulators, WASM guest state, and metric summaries is persisted through periodic snapshot/replication mechanisms. Each persisted state is keyed by the identity the committed schedule publishes for its node. Domain offsets and metric summaries depend on no schema and are keyed by their node alone, so they survive schema changes. Every other state is also keyed by the fingerprint of the schemas it is laid out by, so a schema change starts it anew, and a node without a published fingerprint for an entity cannot place that entity's schema-bound state at all.
  A materialized relay's snapshot is columnar: it carries the relay's records as Arrow sections under the relay's exact schema, with each record's branch key, watermarks, and the state revision, ownership assignment, and branch lifecycle it was captured at described beside them. A snapshot holds exactly the branches of the branch lifecycle it names and at least the committed revision it names: an update to an existing branch's record that lands while the records are read may already be present, and the next revision carries it again. Updates to existing records continue while a snapshot is captured and written out; a branch that arrives or is evicted waits only while the records are read, and a snapshot taken before a branch was evicted never restores that branch.
A snapshot read from another node uses the Bulk transport class and can use the Transfer Extra
when Data is full. The receiver takes staging room before it opens the transfer, then writes
bounded chunks to disk under the receive window's charge. A cancelled, truncated, or corrupted
transfer leaves the state it would have replaced untouched.
  A deduplicator's keys and a window processor's window belong to the branch task that processes the branch, which changes them without waiting on snapshots or replicas. While that state keeps changing, the task publishes an immutable copy of it at most once per publication interval, after the first change since the previous one, and it publishes again when a [`SYNC`](domains-and-time.md#saving-a-domain-on-request) asks for a save, before an ownership handoff checkpoint and when the branch stops. Snapshots, replica synchronization, and the next task for the same branch read only the published copy, so a replica holds a branch's state as of its latest publication. A branch task that is aborted after exceeding its shutdown grace period still has its latest publication persisted, but loses the changes it made after that publication. A published window carries the rows it retains together with each row's aggregate arguments; restoring it re-admits those rows in order, which rebuilds every aggregate structure, and only a histogram percentile's removals that are still waiting out their delay are carried beside the rows. A window completes a row's acknowledgement as soon as it admits the row, so its retained rows hold no acknowledgement for a drain, an ownership handoff or a backup cut to wait for, and each window result is a new row with an acknowledgement of its own. Every window publication records whether it is the branch's final copy, published as the branch stops or hands over, or a running copy with the domain time it was published at; a branch that continues from a running copy after a crash or a forced recovery has lost the rows it confirmed after that copy and reports it, see [Window Acknowledgements And Recovery](processors.md#window-acknowledgements-and-recovery). A quiesced backup's lifecycle checkpoint also makes every deduplicator and window branch task publish, and the backup archives that publication as public Arrow sections: the deduplicator's keys with the time each was first seen, and the window's retained rows with their aggregate arguments and delayed removals; a restore rebuilds the native state from them, see [Backup And Restore Architecture](backup-and-restore-architecture.md#capture-on-the-owners). A WASM processor asks its guest to save at the end of every guest callback and keeps the bytes the guest returned instead of copying them: they are the branch's newest publication at once, and the replicas are offered the newest one at most once per publication interval. The periodic snapshots above, guest state included, are written without forcing a synchronization on every update, except a segmented checkpoint, a materialized relay's or a window's whose retained rows exceed one snapshot section, which synchronizes its chunks and then its header; a `SYNC DURABLE` forces what it saves to disk; see [Shutdown And Recovery](shutdown.md#what-survives). The inputs a callback decided are acknowledged once its save is in the owner's memory, so no disk and no replica holds them up. A guest that cannot save leaves the save before it the newest, those inputs are negatively acknowledged, and the branch's next guest starts from that save. A write or synchronization the node's database fails stops the node at once, as for every kind of state, see [Local Database Failures](shutdown.md#local-database-failures); see [WASM Processor Guests](wasm-processor-guests.md#saves-and-acknowledgements) and [WASM State And Recovery](wasm-state.md). A guest saves only its computation state, never the input it buffers or that input's ACK tokens. Each branch's guest state is keyed by its state generation, the lifetime the committed schedule names for it, so a checkpoint, a replica installation, or a recovered checkpoint of an earlier generation can never address the current state; the node's state store writes guest state in ordinary blocking calls rather than on the async worker that runs the branch.
- Message streaming is the hot path. In-flight records, relay batches, processor handoff, outbound emitter attempts, ACK guards, ACK tokens, and ACK maps stay in memory and are never persisted as runtime state.

The [Data-Plane Concurrency](./data-plane-concurrency.md) chapter defines how this hot path avoids
shared lock acquisition, publishes reconfigurable state, owns per-row mutation, and retains only
the ordering fences required by delivery and ownership contracts.

Every relay has one scheduled owner, and a relay whose parametrizer declares several partitions has
one owner per partition, each placed on its own; see [Relay
Partitions](./relay.md#relay-partitions) and, for the execution units of every graph node,
[Partitioned Branches](./partitioned-branches.md#execution-units). Producers on other cluster nodes use one fixed dispatch
slot per relay, and per partition of a partitioned relay, and serialize each batch once for the
owner of its key. An owner alone maintains the bounded relay buffer, branch presence, metrics,
subscriptions, and fan-out for the keys it owns. It sends at most one serialized copy to each remote
consuming cluster node, where all runtime consumers and any local subscription share that delivery.
Only a relay's optional materialized records have scheduler-selected state replicas; the relay's
hot-path runtime is never replicated.

Subscription delivery observes relay fan-out, independently of the materialized state task that
consumes its own queued batches. Receiving a row through a subscription does not establish that
a state read already shows it. A reader that needs a particular row in the materialized state reads
until the state shows it.

Nervix is not a durable event log for every in-flight row. If hot-path message or ACK state is lost, external systems and ingestors react according to their delivery mode, offsets, and retry policy.

Parametrization is native runtime isolation based on explicit `CREATE PARAMETRIZER` declarations. A
parametrizer declares the branch-key schema shape with `SCHEMA <schema>`, TTL, its partitions,
and its required `MAX BRANCHES … EVICT LRU` limit. The parametrizer's name is part of the branch identity: branches of
differently named parametrizers remain incompatible even when they reference the same schema. Ingestor and reingestor routes construct keys with
`PARAMETRIZED BY <parametrizer> SET ...` or send records unparametrized. A reingestor's named destination must
differ from the parametrizations of all its inputs. Relays and parametrization-preserving processors
use their exact parametrizer or declare `UNPARAMETRIZED`. Relay presence, processor buffers,
deduplicator state, window state, and materialized entries remain scoped to one branch; batches for
those branches share the declared relay's owner buffer, or the buffer of the owner of their
partition.

A parametrized processor or generator has one supervisor per partition index, placed independently.
Each supervisor reaches its parts, with their buffers and state, [through the branches of its
partition](./branch-owned-runtime.md#where-a-branchs-parts-live), whose parametrizer partition alone
holds the branch registry and the branch lifecycle metrics;
prepared programs remain shared by the logical node. A processor receives only its input partition, while common
consumers retain one queue across partitions. Materialized dependency reads resolve the requested
key's unit owner, and generators enumerate only their own unit's materialized rows.

Structured Model expressions are compiled into typed VM programs. The leader validates them when a
statement is applied, so invalid scopes, construction, types, nullability, sensitivity, or branch
relationships fail at command time. Runtime nodes never reparse stored Plexus. A program executes
over the Arrow batch its runtime node projects for it, reusing input columns for inherited or
still-current values and constructing new columns only for rewritten or newly initialized output
fields. [VM Functions](./vm-functions.md) defines the compilation pipeline, columnar execution,
row and batch errors, kernels, every function family, and branch-local window aggregates, and
[Expression Functions](./filter-map-functions.md) owns the public function contracts.

## ACK Composition

Relay fan-out gives each attached runtime consumer a descendant of the incoming ACK state.
Detached consumers receive the batch without an upstream ACK dependency. The ingestor ACK succeeds
only when all attached descendants succeed. Any attached failure fails the shared ingestor attempt,
even when another descendant has already completed an external side effect.

A descendant follows its rows through every pass-through node, which gives each output row shares
of the input rows it came from. A terminal node ends it: a node that cannot say which input rows a
result came from, such as a window, answers each input row at its own completion point, and each of
its results starts an acknowledgement of its own. [Pass-through and terminal
nodes](data-plane-concurrency.md#pass-through-and-terminal-nodes) classifies every node kind.

The relay owner holds a dispatch permit while it selects and fans out to attached consumers. If a
schedule swap has already closed that gate before a buffered batch begins fan-out, the batch waits
for the swap and then fans out to the consumers the swap published. A sibling attached consumer on
the old node therefore never completes the ingestor ACK while a moving consumer is absent from the
owner's routes, and the swap refuses nothing the relay accepted. An owner the swap itself ends
cannot wait for the swap that waits for it. It hands on every batch its buffer holds before it ends,
along the routes it still has, and only then do the relay's consumers on this node stop.

A batch that a relay owner routes to another node for its attached consumers carries record
acknowledgements for them. If no attached consumer of the relay runs on that node when the batch
reaches its runtime, because the consumer moved away after the owner routed the batch, the batch
fails those acknowledgements instead of completing them, and the ingestor redelivers the record along
the current routes. See
[Consumers That Leave The Receiver](interconnect.md#consumers-that-leave-the-receiver).

A node that sent a record's acknowledgement to another node waits for it for as long as the run of
that node which admitted the batch lives. The other node sends the outcome back until it is
delivered, so a live pair of nodes loses none. When the other node leaves the cluster, or a newer
run of it replaces the run that admitted the batch, the acknowledgement fails and the ingestor
redelivers the record, instead of waiting for an outcome no live run holds. See
[Record Acknowledgements Follow The Receiver Run](interconnect.md#record-acknowledgements-follow-the-receiver-run).

ACK guards, tokens, and maps remain in memory. They do not record a transactional per-emitter commit
ledger. After ingestor redelivery, every attached path processes the record again. This is why an
already successful non-idempotent emitter can receive a duplicate after a sibling path fails. See
[ACK Semantics And Effective Delivery](emitters.md#ack-semantics-and-effective-delivery) for the
emitter consequences and mitigations.

Every internal schema type has one Arrow representation, which relays, processors, and the VM share;
[Typed Batches And Registers](./vm-functions.md#typed-batches-and-registers) lists them. The
[Expression Functions](./filter-map-functions.md) reference lists every operator and function.

Examples of replicated runtime state:

- Kafka offsets when using `OFFSET BY DOMAIN`
- deduplicator state
- materialized relay state
- metric summaries used by `DESCRIBE` output
- WASM guest state

Kafka partition scheduling for `OFFSET BY DOMAIN` is control-plane state instead. The leader observes Kafka topology, commits the partition-to-instance assignment into the Raft-backed domain schedule, and the data plane executes only that committed assignment.

Examples of state that is not treated as a durable commit log:

- normal in-flight relay batches
- ACK guards, tokens, and maps
- outbound emitter operations
- intermediate processor handoff

For relay movement between nodes, Nervix uses Arrow IPC batch serialization on the interconnect
path. A producer or owner dispatch slot is scoped to one branch and remains held until the
receiving runtime atomically admits or rejects that batch. Other branches continue concurrently,
while the attached ACK chain reports downstream processing after admission. A body receipt alone
does not mean the runtime admitted the batch. Control traffic such as lookups and state-sync RPCs
still uses separate control-envelope formats.

Runtime graph metrics are maintained alongside the data plane. Prometheus export uses branch-aggregated series to keep label cardinality bounded, while `DESCRIBE` can report branch-local metrics where one branch's part on a relay is being inspected. See [Metrics And Observability](metrics-and-observability.md).

The runtime ownership above produces a per-branch resource cost. See
[Capacity Planning For Parametrized Graphs](capacity-planning.md) for the operator-facing cost
structure and the current signal gaps.

This design keeps latency low and avoids turning the runtime into a transactional storage engine.

## Operator State Pages

`SHOW RELAY ... MATERIALIZED STATE` reads what the relay's task has published and never holds that
task up. The owner walks the unit's branches in the order of their keys, over the partition's
published [branch table](branch-owned-runtime.md#the-branch-table), and looks one branch at a time
up in the unit's published index. What it finds there is an immutable view of one Arrow row, which
the task replaces whole when a newer record arrives. So a page shows each branch as it is when its
turn comes. It takes no assignment barrier, captures no unit whole and copies none of the rows it
only passes. The number that tells one constructed state from the next belongs to the Runtime and is
assigned once, when the state is built, without per-record work or an ambient atomic. [State
Inspection](state-inspection.md#the-order-of-a-read) owns the order, the positions and the
continuations.

A page counts the rows before it gathers their columns and ends at its own scratch limit
([Bounds And Memory](state-inspection.md#bounds-and-memory)). The selected
columns cross the interconnect as Arrow bodies, and only the session's reporting boundary converts
them to the shared typed Row encoding: no row map and no scalar copy of a payload is made on the
way. A unit without a live state, as in a stopped domain, is read from its stored copy, whose
columns are admitted before they are decoded. Dependency and generator reads of a whole snapshot
keep their own production path and reuse verified generations, and a backup capture keeps its own
grouping reservation and staging bound.
