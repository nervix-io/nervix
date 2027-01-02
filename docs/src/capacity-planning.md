# Capacity Planning For Parametrized Graphs

Nervix bounds work; the operator sizes it. [Planning Memory For A Graph](memory-planning.md) shows how
Nervix adds the bounds of a graph up, warns when a server lacks the room for them, and takes the
memory you expect instead. This chapter says what a branch costs and which knobs change it.

The runtime provides backpressure for message-batch processing through bounded
[relay capacity](relay.md#capacity). The required `MAX BRANCHES <n> EVICT LRU` clause limits the live
branch population of each parametrizer across its partitions, each partition holding its share, and
`TTL` determines when an idle branch expires. The capacity-planning contract also requires observable
eviction and resource consumption. Current signals cover process memory, the state each graph node
retains, the memory planned for it, traffic, latency, relay-buffer occupancy, branch population,
eviction counts, and branch-local relay inspection. Remaining signals are stated in
[Branch Lifecycle Signals](metrics-and-observability.md#branch-lifecycle-signals).

Sizing inside those mechanisms is the operator's responsibility. There is no universal
branches-per-node figure. Data rate, flush policy, graph shape, and stateful-node configuration
change the answer.

## Per-Branch Cost Structure

One live branch can hold the following at each graph node that belongs to the branch:

- branch-local task and runtime-node state;
- route buffers until the route's flush boundary;
- the branch's part of each relay, up to `CAPACITY` batches on the relay's owner and as many on each
  other node that runs consumers of the relay;
- pending flush timers;
- deduplication entries retained within `MAX TIME`;
- open window state retained by `WIDTH` and advanced by `STEP`;
- reorderer and correlator buffers retained within `MAX TIME`;
- for WASM processors, an isolated store, the guest's linear memory and one pointer per slot of its
  table, bounded by `MAX MEMORY` and `MAX TABLE ELEMENTS`, charged to the node's `state_read`
  pool and counted in its held memory for as long as the branch's guest lives
  ([Guest Memory On A Node](wasm-processor-guests.md#guest-memory-on-a-node)), and the guest's
  newest save, of at most 64 MiB, with the previous one beside it while that one is still being
  written to disk ([The Save](wasm-state.md#the-save));
- for inferencers, nothing of the model's own: a node loads one ONNX session of each model, which
  every branch on the node that runs the model runs, and holds it until the last of those branches
  ends. An inferencer declared `WORKING MEMORY RETAINED` keeps its runs' working memory in that
  session's pool, which every branch running the session shares, grows with what its runs at once
  take and never shrinks; `WORKING MEMORY RELEASED` keeps none between runs. See
  [Working memory](processors.md#working-memory) and
  [What A Model Session Holds](#what-a-model-session-holds).

`FLUSH EACH` has a configured byte boundary. `FLUSH IMMEDIATE` has no size boundary; its pending
depth depends on arrivals during the system-owned 100 µs window. See the
[authoritative flush rule and tuning guidance](plexus-overview.md).

For deduplicators, reorderers, correlators, windows, materialized relays, inferencer state tensors
and the saves of WASM guests, the node's `state` holder includes resident state and its in-memory
publications. Keep the total and the per-step figures in view together. If a window and a correlator
both retain a row from one 8 MiB input buffer, each shows 8 MiB shared and the total includes 8 MiB
once. The buffer stays in the total while an older publication still holds it. State stored in
the embedded database sits outside the held-memory total.

WASM code compilation is shared while mutable guest state is not. See
[Module Sharing And Branch Memory](wasm-processor-guests.md#module-sharing-and-branch-memory).

### What A Model Session Holds

A node loads each model once: one ONNX Runtime session of it, which every branch on the node runs
that pins the same file of the same resource version, of every inferencer that does. ONNX Runtime
runs the session for several branches at once, each run with its own inputs, outputs and temporary
tensors, so a branch's runs and the state it carries stay its own. Inferencers that keep different
working memory configure their sessions apart, so a node that runs one model both ways loads it
twice. The first branch on a node that needs the model loads the session on its first admitted
batch; a branch that needs it while that load runs waits for it, and every later branch runs the
loaded session without loading anything. The session lives as long as a branch that runs it, and
goes with the last of them: with its branch, when a rebind replaces the model, or when the domain
stops.

`DESCRIBE INFERENCER` reports, for each execution unit:

- `sessions:` how many sessions its branches run, each once;
- `session bytes:` what those sessions hold. A session that several inferencers or units on a node
  run shows in each of them, and once in the node's held memory;
- `run bytes:` the working memory of its runs in progress.

`nervix_inferencer_sessions`, `nervix_inferencer_session_bytes` and `nervix_inferencer_run_bytes`
give the same figures to Prometheus.

The bytes of a session have two parts, each measured where its memory is allocated:

- **The loaded model.** The weights, the packed copies ONNX Runtime makes of some of them, and the
  graph and kernels it optimized. ONNX Runtime does not report this, so Nervix measures it: a session
  loads on one thread, and the process allocator counts what that thread took and kept.
- **Retained working memory.** Under `WORKING MEMORY RETAINED`, what the session's pool has taken
  since the load, as ONNX Runtime reports the pool. The pool keeps every run's working memory for
  the runs after it, whichever branch's they are, and never gives memory back, so the figure only
  grows while the session lives. Nervix reads it once a branch's runs have taken another 1 MiB, so
  the figure lags the pool by no more than that for each branch that runs the session.

The pool also holds the state tensors the session's runs return to the branches that carry `STATE`.
`session bytes:` includes them, `state bytes:` reports them too, and the node's held memory counts
them once, in the session. ONNX Runtime keeps the pool for as long as one of those tensors lives, a
checkpoint's included, and so does the node's `sessions` line.

`run bytes:` is the working memory a run is admitted with, for as long as the run lasts.

The size of a model's file does not tell what its session holds. A matrix that the model both
multiplies by and reads rows from is held twice, packed and as stored. Weights kept in a file beside
the `.onnx` file are not in its size, and a session holds a copy only of those that ONNX Runtime
packs or rewrites. Load the model in one branch and read its figure.

The figure leaves out:

- the tensors a run computes while it runs, unless the session retains them;
- weights kept in a file beside the `.onnx` file that ONNX Runtime reads as they are stored, such as
  an embedding table. It maps that file instead of copying it, and the operating system can take
  its pages back when memory runs short;
- the pool's own index, about 3% of the memory the pool took;
- scratch memory a data-path thread keeps for itself after it ran certain quantized models, tens of
  kilobytes for each thread.

The figures cover host memory, where every session runs. `nervix_jemalloc_allocated_bytes` includes
them, and so does the node's held memory: the `sessions` and `runs` lines of
`nervix_held_memory_by_holder_bytes`, `DESCRIBE CLUSTER` and `SHOW NODES`, each counted once in the
total. Counting these figures makes nothing wait and refuses nothing.

UDF-bearing expressions, JAQ transformations, inferencer model runs and the render of a WASM guest's
state run behind the node's data-path semaphore, which has one permit for each CPU by default, so a
graph of such work can keep every CPU of the node busy. Heavy UDF, JAQ or model use then shares the
CPUs with everything else the node runs, the control plane included, so size the node's CPUs for it.
A native UDF that never returns permanently holds the one data-path permit it took, and never a
permit other work needs. See the
[UDF watchdog consequences](udfs.md#nulls-errors-and-volatility).

## Bounded Execution And Transient Memory

Every variable-size encode, decode, validation, hash, compilation and program execution a node
runs is charged against a reserved byte budget before it allocates, and runs in the form chosen
for its operation. Small, bounded work runs inline on the asynchronous runtime, and loops over
records, rows, keys or chunks run there cooperatively, in units of at most 64 KiB or 1,024 items
with a yield between them. CPU work that cannot yield runs behind one of three CPU semaphores. Each
semaphore has its own permits, so work saturating one cannot take the permits of another.

| Semaphore | Concurrent jobs | Work |
| --- | --- | --- |
| Data path | One for each CPU | Data-plane and interconnect work above 64 KiB that cannot yield, such as relay body and interconnect message encoding and decoding, client batch decoding, expressions over batches above 1,024 messages and ingest branch preparation; and operator-supplied code the node cannot bound: UDF-bearing expressions, JAQ transformations, inferencer model runs and the render of a WASM guest's state |
| Control | 1 | Heavy control-plane work that cannot yield: compiling UDFs, WASM modules and protobuf descriptors, inspecting ONNX models, licensing verification, restore parsing, planning and conversion, backup section captures, and the pages and counts of state inspections |
| Password | 1 | Password hashing and verification for users being created or authenticated |

A job behind a semaphore waits for a permit holding no thread and runs on a protected blocking
thread once granted one. Nothing has CPU priority, so under full load control work shares the
node's CPUs with operator code and every other job. Consensus traffic and every interconnect
exchange other than a state inspection's page never take a control permit, so they never queue
behind a compile. A page answers a statement, so its frames and bodies wait for the control permit,
never behind the data work whose state it reads.
[Execution Capabilities](node-settings.md#execution-capabilities) lists the permit settings and
their validation, and [Where CPU Work Runs](execution-primitives.md#where-cpu-work-runs) which
operation runs in which form.

Ordinary file and database jobs use the shared blocking threads directly. The number of
outstanding calls follows the number of submitting owners. Each branch state writer awaits
its database job before issuing another. Snapshot writers await each staged write and keep
their existing byte reservations. An Iceberg emitter awaits a staging or read-back job before
issuing its next one. These call sites keep their own deadlines or cancellation lifetimes.

The consensus store keeps a single ordered lane. The node's blocking ceiling includes
protected capacity for it and for every semaphore permit. Blocking driver calls first take a
permit on one node-wide semaphore. The connector limit and the thread ceiling are resolved
together so there is room for two ordinary file or database calls with all connector permits
occupied. See [Execution Capabilities](node-settings.md#execution-capabilities) for the sizing rule.

The staged snapshot encoder uses a buffer of one configured bulk chunk. Allow that buffer for
each encoding job alongside its checkpoint or tensor working memory. Capture can use the Quiesce
Extra, and restore preparation and conversion use Data. Persisted checkpoint segments are 64 KiB. The staging and
installation charges are detailed in [Backup And Restore Architecture](backup-and-restore-architecture.md).

An ONNX binding inspection takes a Commands admission token behind the control semaphore.
Its thirty-second deadline includes waiting for that admission, for a control permit, and the
native session's build, metadata extraction and release. ONNX Runtime's own heap remains outside
the executor's charges; the inspection's session keeps no working memory, since it never runs the
model. The inspection uses the ONNX Runtime the node loaded at startup and reads no library: at
startup, the ONNX Runtime probe reads an `ORT_DYLIB_PATH` that names an absolute path to a regular
file once, sequentially, through one bulk chunk (`--execution-bulk-chunk-bytes`, at most 64 KiB by
default) admitted for the load, before it opens the library. Native calls cannot be preempted
by dropping their awaiter; a running job retains its charge until it returns.

What an inferencer's charges cover: loading a model's session behind the data-path semaphore is
charged only a control-plane admission token, and each model run reserves its working
set in Data as accepted work, the mapped
input, the native copy the model reads, its public outputs and any carried state. The session a
node loads of a model stays outside every executor budget for as long as a branch runs it, once on
the node however many branches run it, and so do the intermediate tensors a run computes.
`WORKING MEMORY RELEASED` frees those when the run ends; `WORKING MEMORY RETAINED` keeps them in
the session's pool for the next run of any branch. Size node memory for the models a node runs and
their retained working memory, beyond the executor ceilings below. [What A Model Session Holds](#what-a-model-session-holds) says
where to read both.

Each semaphore has its own admission count. A job that finds every permit held waits for one, in
the order it asked, and nothing bounds how many jobs wait. Held permits and a full memory class are
backpressure on the machine's resources, never a reason to refuse work: every job waits for a permit
and every charge waits for room, requests included. An HTTP endpoint body, a statement or an inspection waits within its own limit
(the request's lifetime or the statement's deadline) exactly as the unfolding of a payload an
ingestor handed over, relay and subscription deliveries, the answer of an interconnect request
whose handler already ran, checkpoints, consensus storage and lifecycle steps do. Only an operation
larger than its whole class fails, since no wait could hold it. Holding an ingestor loop pushes
back into its transport, so a node whose data-path permits stay held delays polls and reads, and
lets each transport keep what it holds within its own bounds; see
[When Every Data-Path Permit Is Held](./ingestors.md#when-every-data-path-permit-is-held).

Executor ceilings derive from the node's known memory. One Data limit covers work that the node's
graphs hold, with extras for completion, transfers, delivery to an external system and quiesce.
Management, Commands, State Read, State Read Cache and Credentials also have ceilings. Minimum
working sets, explicit overrides and unknown-capacity defaults are listed in
[Execution Capabilities](node-settings.md#execution-capabilities).

A relay operation defaults to 1/96 of the node's memory each for encoded body and decoded data, and
1/192 for scratch, capped at 32, 32 and 16 MiB respectively. Data holds two complete operations, and
so do the state-read pools, so a blocked channel leaves room for another. A bulk stream charges
its 1 MiB default receive window and working buffers to Transfer before sending its request. It
waits for room up to any deadline its caller names. Startup validates that the Transfer Extra can
back one state copy at Data, including a chunk for a send in the other direction.
An Iceberg commit uses Data and the Emitting Extra for the staged batches it reads back. It reads
bounded groups, waits for room for each group, and reports a single staged batch that cannot fit
even with Data and the Emitting Extra empty.
The node's total also carries the acknowledgement watches a relay owner keeps for rows another node
delivered with acknowledgements: 1 KiB per row until the owner reports that row's outcome, and
4 KiB per delivery. A delivery of 8 MiB of 164-byte rows therefore needs about 51 MiB of watches
beside the 56 MiB for its body and decoding. Its grant reserves both in Data as one charge, and
once the body is decoded the delivery keeps only its body, its decoded columns and its watches.
When rows arrive faster than the owner reports them, their watches fill Data and the owner grants
further deliveries only as reported rows return their share. A delivery that needs more than all of
Data arrives in parts that fit it, and so does one that needs more than the batches this node sends
in parts itself leave of Data. Sustained remote delivery with acknowledgements is then bounded by
how fast acknowledgements return to the sending node, not by Data's size, and an ingestor that
sends
there waits instead of failing. A grant reserves the largest decoded batch and the scratch room
whatever the body's size, so the budget grants about three deliveries at once. A grant waits for
that room for half its delivery's dispatch timeout and is then answered with a capacity refusal; a
sender so refused, and a sender whose own budget has no room to store the acknowledgements of the
rows it sends, hold their delivery back and wait as well; see
[Held Deliveries](./interconnect.md#held-deliveries). The derived ceilings follow node memory; explicit settings retain the operator's exact bounds.
Decoded materialized snapshots and the windows a node reopens use the independent `state_read` pool,
which [holds at least the largest of them](sizing.md#what-memory-sizes), and so does the memory of
every live WASM guest; optional source retention uses `state_read_cache`. Each defaults to 1/16 of the node's memory and has its own override. Retaining a complete generation
transfers its admission to the cache before returning its active-read charges. A full cache
leaves the current read uncached, without waiting for retention space. Both active and retained
views leave Data available for evaluation, encoding and dispatch, and both pools
count in the startup memory total.
The commands budget also holds the 16 MiB working reservation for one normalized consensus state
write; half is the keyed payload ceiling and half covers database journal encoding and descriptors.
The node refuses to start unless the budget holds a follower's whole resident replication window
beside that working set, 8 MiB and 16 MiB at the defaults, so a follower's durable append never
waits for room its own window holds.
Consensus storage operations that need that working set queue at the store rather than in the
budget, so the rest of it stays with command and replication traffic and with ingestor control calls
while they wait; see
[Storage Working Sets](./consensus-storage-and-replication.md#storage-working-sets).
The Credentials memory class retains at least 19 MiB by default for password work and mounted NATS credentials files.
A password operation charges only the verifier's 64-byte output buffer; native PBKDF2 scratch is
fixed stack state. The password semaphore's one permit computes one password at a time by default,
and a burst waits for it without taking another class's budget or a data-path permit. Files keep their exact-byte charge until
the temporary contents have been cleared.
Every presented name performs the same bounded iteration work. Credential construction and decoding
refuse iteration counts above the declared 1,000,000 bound before CPU admission.

These budgets cover transient work: data in flight between nodes and the working memory of the
jobs the classes admit. They are separate from the process memory a running graph holds, which the [memory-pressure watermarks](metrics-and-observability.md) govern.
The limits are checked against each other when a node starts: a budget that could not hold the
largest operation of its class is reported with that class and size rather than discovered by
stalling on the first such operation.

Two multipliers usually dominate:

1. live branch count × per-branch buffered depth;
2. stateful retention window × per-branch arrival rate.

The second multiplier applies separately to every stateful node. A long deduplication horizon does
not pay for a window's state, and a window width does not bound a correlator.

## What A Node Needs To Start

A node checks its memory and its database volume against its configuration before it starts, in
its [startup preflight](node-settings.md#the-startup-preflight), and refuses to start when they
cannot hold it:

- **Memory.** The node's memory limit is `--node-memory-limit` (`NERVIX_NODE_MEMORY_LIMIT`) when given, and
  otherwise the smallest memory limit of its control group and the groups above it, or its
  physical memory when no group limit is smaller. Startup checks Data, its four extras, and the
  configured node and consensus database caches (32 MiB each by default) against that limit. It
  also checks that Transfer Extra can back one state copy while Data is full. A 1 GiB node can start
  with the default derivations. Leave headroom for engine
  allocations and stacks. The databases' memtables are such engine memory, which the check does
  not count and Nervix does not limit: each of the 15 keyspaces, 11 in the node database and 4 in
  the consensus database, collects new writes in a memtable that grows to 64 MiB before it is
  written to disk, and a keyspace whose writes outpace those disk writes keeps up to four full
  memtables waiting before its writers pause. Most keyspaces hold far less; the Raft log and the
  runtime state are the ones a write-heavy node fills. Omitted high and low memory-pressure
  watermarks derive as 7/8 and 3/4 of known memory, while an explicitly supplied pair keeps its
  exact thresholds.
- **Volume.** The volume that holds the node's database directory must be at least as large as
  each of its quotas. The restore-staging quota, `--restore-staging-max-bytes`, follows the volume
  when it is not given: the node takes the smaller of 128 GiB and the volume's total size, and a
  given value larger than the volume refuses the start. The resource quotas,
  `--resource-max-archive-bytes` and `--resource-max-extracted-bytes`, keep their 4 GiB and 16 GiB
  defaults whatever the volume, so a node on a smaller volume needs them set below its size: a
  5 GiB volume might take `NERVIX_RESOURCE_MAX_ARCHIVE_BYTES=1GiB` and
  `NERVIX_RESOURCE_MAX_EXTRACTED_BYTES=2GiB` as seeds on the new cluster's bootstrapping node.
  Later node starts omit those seed variables and use the committed values. Change an existing
  cluster's quotas through `ALTER CLUSTER SET` before joining a node with a smaller volume;
  [Node Settings](node-settings.md#committed-parameter-changes) defines that contract. Each node's
  committed claim carries the volume size it measured at start, and `ALTER CLUSTER SET` refuses a
  quota larger than any admitted node's volume, naming that node, so grow a volume and restart its
  node before raising a quota above it. Each quota is compared with the volume's total size on its own, and what the volume
  already holds is not subtracted, so size the volume for the log, snapshots and state the node
  keeps beside them.
- **Health probes.** Before it reports ready, a node also checks that the committed
  `NODE_UNAVAILABILITY_TIMEOUT`, 10 seconds by default, exceeds its
  `--control-plane-health-probe-interval`, 1 second by default, plus the probe timeout, a tenth of
  the timeout. Otherwise its observations of its peers go stale before it probes them again, so the
  node refuses to start, naming itself, and `ALTER CLUSTER SET` likewise refuses a timeout that any
  admitted node's interval does not fit, naming that node. Raise the timeout before lengthening a
  node's interval; [Node Settings](node-settings.md#committed-parameter-changes) gives the rule.

A refusal names the setting, the value and the capacity it was compared with, such as
`resource-max-extracted-bytes (16GiB) exceeds the 5GiB capacity of the volume holding the database
directory /var/lib/nervix/db`, and a node that passes logs `the startup preflight passed` with its
memory limit, its budgets, the size of its volumes, the restore-staging quota it resolved and the
[properties](node-settings.md#detected-properties) it detected.

## Sizing Knobs

CPU and memory claims also weight independent placement units. Set `--node-cpu-count` or `--node-memory-limit`
only when the operating system's detected capacity is not the intended claim. Inspect the committed
values with `DESCRIBE CLUSTER`; peers and placement adopt the new incarnation's record after a
restart. [Node Settings](node-settings.md#committed-node-capabilities) lists the receive-bound
options, and [Placement](placement.md#capacity-at-the-load-tier) defines their scoring counterpart.
The claim does not itself resize executor pools or memory budgets.

- Branch `TTL` trades branch reuse against how long idle branch-local tasks, buffers, and state
  remain live. Shorter TTL releases idle branches sooner. Idle time is measured from the moment a
  branch has finished every record it accepted, and a physical maintenance scan releases expired
  branches, so peak branch population reflects the time records spend in the graph, the TTL and that
  scan latency. During an outage of a destination, every branch with an undelivered record on an
  attached path stays, whatever its TTL: size `MAX BRANCHES` for the keys that can arrive during the
  longest outage to ride out. See [TTL](relay.md#ttl).
- `MAX BRANCHES <n> EVICT LRU` trades branch coverage against a hard branch-population ceiling.
  Eviction drops the least recently used branch and its suspended or buffered branch-local work.
  Rows an emitter already holds are not branch-local work: they are delivered whatever happens to
  their branch. Nor are the batches an ingestor's or reingestor's entry point is still handing to
  the branch's root relay: the entry point ends the branch once those deliveries complete.
  The ceiling is the parametrizer's total: each partition owner applies its partition's share, so
  `PARTITIONS 4 MAX BRANCHES 2000` holds at most 2000 live branches, 500 in each partition, and
  adding partitions divides the same total rather than raising it. Partitions start empty. A
  parametrizer whose observed inherited partitions outnumber its `MAX BRANCHES` holds one branch per
  partition; see [Inherited Partitions](partitioned-branches.md#the-branch-maximum-of-an-observed-count).
  Nervix [plans memory](memory-planning.md#how-many-branches-one-unit-serves) for the declared maximum,
  so a maximum far above the keys that ever arrive warns about memory nobody will use. The live branch
  metric shows how much of that population is present.
- `MEMORY REQUEST <bytes>` changes nothing a graph node does. It tells the planner what one running
  copy normally uses, in place of the most it can hold. See [Write Down What You
  Expect](memory-planning.md#write-down-what-you-expect).
- Parametrizer `PARTITIONS <n>` trades relay-owner throughput against per-partition overhead. Each
  partition of a relay has its own owner, dispatch gates and metric series, and the scheduler
  spreads the partitions over the cluster, so a relay's records stop funnelling through one node.
  Every node keeps routing state for each partition of a relay it produces into or observes, so
  choose a count near the number of cluster nodes or a small multiple of it rather than the largest
  the language accepts. See [Relay Partitions](relay.md#relay-partitions) and [Partitioned
  Branches](partitioned-branches.md).
- Relay `CAPACITY` trades burst absorption within one branch against the Arrow batches that branch
  can hold. Every live branch has `CAPACITY` places of its own, on the relay's owner and on each
  other node that runs consumers of the relay, so what a relay can hold grows with the number of its
  live branches. Plan memory for the branches whose readers can be behind at the same time, up to
  the parametrizer's `MAX BRANCHES`, each with `CAPACITY` batches of the route's `MAX BATCH SIZE`.
  Beside its places, a branch can have one batch on its way from each producer cluster node to the
  owner, and one from the owner to each other cluster node that reads the relay. None of this
  multiplies with the consumers or subscriptions on a node. Smaller capacity applies backpressure
  sooner.
- Route `FLUSH EACH` interval and `MAX BATCH SIZE` bound how long rows wait and how much a route
  buffers. `MAX BATCH SIZE` only clamps a batch and never grows one: the batch a route emits is
  roughly arrival rate × interval, up to the byte cap. Larger batches reduce per-batch cost only
  at boundaries that work per batch; see the [flush tuning guidance](plexus-overview.md) for which
  emitters those are. `FLUSH IMMEDIATE` minimizes configured wait but still micro-batches.
- Cluster interconnect carries each relay batch as one Arrow IPC body of at most
  `--execution-relay-encoded-bytes`, 32 MiB at most by default, and a longer batch in parts. It
  reserves one unadmitted batch and one terminal outcome per active logical channel. Channels are
  branch local, so waiting work in one branch does not consume another branch's ordering slot. A
  receiving node also keeps, for every peer, a watermark for each channel that peer used within the
  channel's retention: twice the longest `REMOTE_RELAY_TOTAL_TIMEOUT` its deliveries captured, ten
  minutes at the defaults. Each watermark is reserved in the node's total while it is retained,
  about 180 bytes plus the text of a rejection reason it keeps, and no
  count limits them; the retired-channel floors that forgotten channels leave take 32 bytes for each
  budget they were kept for. Branches that end and return open new channels, so size the relay
  memory class for the channels two nodes use within that retention as well as for their batches: a
  thousand channels take about 180 KiB. When the class has no room for a new channel's watermark,
  that delivery waits as a held delivery until watermarks expire or other relay work returns room;
  nothing forgets a watermark to make room, and the wait ends the delivery only once its own total
  admission budget has passed. Lowering `REMOTE_RELAY_TOTAL_TIMEOUT` shortens the retention of the
  channels opened afterwards, and `nervix_interconnect_relay_channel_watermarks` shows how many
  watermarks a node keeps. Management lanes give dedicated joint or ordered streams (1 active plus 1
  replacement each) to consensus, discovery, liveness, replaceable domain-clock and application
  progress, drain exchanges, relay admission, cancellation, and the relay acknowledgement stream
  even when shared management requests are busy. Bulk gives dedicated joint streams to small typed
  bulk and snapshot requests while deriving concurrent bulk transfer stream capacity from the
  windows Data and the Transfer Extra can back. A runtime state snapshot is described before it is
  fetched, so a node that already holds the current revision causes no scan and no encoding on the
  node that owns it. Consensus replication uses one ordered append stream per follower, bounded at
  16 outstanding batches and 16 MiB, and charges each batch against the shared command budget for as
  long as it is unacknowledged. That stream reserves its own replication stream slot, so the
  ownership handoff requests sharing the replication pool never wait behind it. A Raft snapshot is
  sealed and moved one bounded section at a time, so neither construction nor transfer grows with
  the size of the replicated state. Keep each Iceberg staged batch within Data and the Emitting
  Extra. A commit waits for room for the full batch before reading it. On a route whose consumer may
  be scheduled on another node, a batch whose encoded body is longer than the sending node's
  `--execution-relay-encoded-bytes`, 32 MiB at most by default, arrives all the same, in smaller
  deliveries one right after another. The node finds that out while it encodes the batch, so smaller
  batches spare it work it would do twice. A single row longer than that fails. Each node publishes
  what its pools and budgets are actually holding; see the [interconnection
  metrics](metrics-and-observability.md) for the series to size against.
- A batch of very many small rows goes to another cluster node in parts. Before a node sends a
  batch, it describes every row to the receiver in one message: when the row was ingested and where
  its acknowledgement goes. That takes at least 48 bytes a row, and each of the two nodes limits the
  message to its own `--execution-relay-encoded-bytes`. With the defaults, a node with 1 GiB of memory
  describes about 233,000 rows in one message, and a node with 3 GiB or more about 699,000. A row's
  entry also repeats a sending node's name of more than 8 characters; with names of 30 characters
  the nodes describe about 143,000 and 430,000 rows. A batch with more rows than either node
  describes at once, such as 8 MiB of 8-byte values, needs no other setting: every row still arrives
  once and in order, and each part costs one more request and answer. The parts go one after another
  and share the batch's one `REMOTE_RELAY_TOTAL_TIMEOUT`, five minutes by default. The receiver
  holds 1 KiB for every row until it has reported the row's outcome, so one with little relay memory
  takes the parts only as fast as it reports their rows. Leave time for that when you lower the
  parameter.
- The node that sends a batch keeps a record of about 100 bytes for each row until the receiver has
  reported the row's outcome. The rows of an ingestor in `MODE NO ACK` need a record too; rows
  handed to a `DETACHED` consumer, and those it passes on, need none. A batch whose records do not
  fit the node's transfer room (Data plus the Transfer Extra), also goes in parts. With 1 GiB of
  memory a part has about 87,000 rows, and with 3 GiB or more about 260,000. Two parts are out at
  once, and the node sends the next one once the receiver has reported every row of either. So such
  a batch takes as long as its rows take to be processed, a part or two at a time, and what follows
  it waits as long. The ingestors hear all that time that the batch's own rows are still under way,
  but not about the rows that wait behind it on the same node. Where batches of this size follow
  each other, set the ingestors' `ACK TIMEOUT` longer than that wait. When the receiver reports no
  row of the two parts for a whole `REMOTE_RELAY_TOTAL_TIMEOUT`, five minutes by default, the rest
  of the batch fails: an ingestor with acknowledgements reads it again, and one without loses it. An
  emitter with a longer flush interval, or rows that wait that long for materialized state, can
  cause that. Set the parameter longer than your graph holds rows, or give the sending node more
  room in Data and the Transfer Extra (`--execution-graph-memory-bytes`,
  `--execution-data-memory-bytes`, or `--execution-transfer-extra-bytes`), which lets it send larger
  batches whole.
- A batch that fits the transfer room can still find it full of other work, such as rows from other
  nodes that wait to be written out. A batch that takes much of that memory then goes in smaller
  deliveries, one right after another, and never holds up the work that has to finish before the
  memory returns. This needs no setting. The deliveries share the batch's one
  `REMOTE_RELAY_TOTAL_TIMEOUT`, and an idle node sends the batch whole.
- Stateful `MAX TIME`, `WIDTH`, and `STEP` trade history and aggregation coverage against retained
  entries, open windows, and buffered rows.
- Ingestor `INSTANCES` trades ingestor parallelism against concurrent admission pressure. It does not
  reduce the cost of any branch that becomes live.
- [Connector Capabilities](connector-capabilities.md) lists the configured bounds and which buffers
  Nervix measures. Apply each bound to its owner. Two Pulsar topic-partition consumers have two
  receive queues. Two local emitters sharing a database client use one pool. An HTTP/2 connection's
  `http2_connection_window_bytes` limits the response data its streams can hold together. Each
  stream also has its own `http2_stream_window_bytes` limit within that allowance. Use the
  connection allowance, 5 MiB by default, when sizing that part of the server. The stream limit
  defaults to 2 MiB. A Kafka consumer's prefetch setting `queued.max.messages.kbytes` defaults to
  65,536 units of 1,000 bytes, about 62.5 MiB. A fetch can arrive while the queue is near that
  threshold and take it above the setting. Each producer's `queue.buffering.max.kbytes` defaults to
  1,048,576 KiB, or 1 GiB. Use the [measured domain subtotal](memory-planning.md#read-what-a-graph-holds)
  when checking current use.
- Size a TCP or TLS Syslog listener's contribution to `ingest` using `max_connections` and
  `max_message_size` in the client's `INGESTOR` block. Each held connection can have an assembly
  buffer and a completed frame, and the listener can hold more completed frames in its shared
  intake queue.

See the existing [FLUSH tuning guidance](plexus-overview.md) instead of treating example values as
defaults.

## What To Watch

- `nervix_held_memory_bytes` is how much memory a node's graphs hold, in motion and at rest: the
  number the node's memory limit will apply to. `nervix_held_memory_by_holder_bytes` breaks it down
  by kind of holder, so a sustained `relays` or `waiting_for_room` line shows where data piles up,
  the `sessions`, `runs` and `guests` lines show what inferencers and WASM guests hold, and the
  `branches` line shows what live parametrized branches retain across their runtime parts,
  partition tables and per-branch metric series.
  The lines overlap where holders share a batch and need not add up to the total.
  The `ingest` figure includes owned Syslog frame storage, whole HTTP and Prometheus response
  bodies and the credits of the batches client producers send. The `emitters` figure includes OTLP
  export request storage and the deliveries client consumers have not settled.
  `DESCRIBE CLUSTER` and `SHOW NODES` show the same figures for every live node, each read when the
  command asks that node. See [Counting what a buffer
  holds](connector-contract.md#counting-what-a-buffer-holds).
- `nervix_physical_memory_room_bytes` is how much more of its server's RAM a node can take, under the
  limit that leaves the least: Data, the RAM available on the server, or a container's memory limit.
  Its `bound` label names that limit, and `coverage="partial"` says that another one could not be
  read. `DESCRIBE CLUSTER` and `SHOW NODES` name the control group and every missing figure.
  [How Much Room A Server Has](sizing.md#how-much-room-a-server-has) explains the figures.
- `nervix_domain_memory_planned_bytes` is what the graphs of a domain are planned to hold on a server,
  and `nervix_graph_node_planned_memory_bytes` the same for each unit. A plan above the server's room
  is no fault by itself: compare `nervix_graph_node_planned_branches` with `nervix_branches` to see how
  far the graph is from it. See [Planned Memory](metrics-and-observability.md#planned-memory).
- `nervix_domain_memory_measured_bytes` is what one domain holds of a server's memory, so it shows which
  domain fills a server, and `nervix_graph_node_measured_memory_bytes` shows which of its graph nodes do.
  `coverage="partial"` means that a connector also keeps a buffer nobody measures, and
  `nervix_ingestor_buffer_measurement_state{state="unknown"}` and its emitter counterpart name it. Leave
  room for these buffers yourself: their drivers' settings bound them, not Nervix. `DESCRIBE DOMAIN` shows
  the same figures for every server at once, beside the plan. See [Measured Memory Of A
  Graph](metrics-and-observability.md#measured-memory-of-a-graph).
- `nervix_graph_node_memory_limit_used_bytes` beside `nervix_graph_node_memory_limit_bytes` shows how close
  the fullest copy of a graph node is to a limit of its statement, such as a window's `MAX STATE SIZE`.
- `nervix_graph_node_private_state_bytes` and `nervix_graph_node_shared_state_input_bytes`
  show which graph steps retain state on each server. Use these when the `state` line grows.
  Private bytes identify the state structures and allocations each step owns. Shared bytes
  identify how much input the step keeps alive.
- `nervix_jemalloc_allocated_bytes`, `nervix_jemalloc_active_bytes`, and
  `nervix_jemalloc_resident_bytes` show process-memory pressure from every workload on the node. The
  server's C libraries allocate through the same allocator, so the models ONNX Runtime loads are in
  these figures, and the memory-pressure watermarks compare against a total that holds them. Memory
  the process maps itself, such as a WASM guest's linear memory and thread stacks, is not.
- `nervix_inferencer_session_bytes`, `nervix_inferencer_run_bytes` and
  `nervix_inferencer_sessions` show how much of that memory the sessions each inferencer's branches
  run and its runs in progress take, and how many sessions they run. See
  [What A Model Session Holds](#what-a-model-session-holds).
- `nervix_branches` counts live branches per domain, parametrizer, and physical node.
- `nervix_branch_evictions_total` shows LRU pressure and TTL churn through its `reason` label.
- Sustained high `nervix_relay_buffer_len` percentiles show branches whose readers are behind: each
  observation is what one branch's part holds on the relay's owner. The `partition` label names the
  partition of a partitioned relay.
- `nervix_relay_waiting_senders` shows how many senders stand still because a relay has no place for
  them now. One branch whose reader is stuck keeps it at `1` while every other branch flows, which no
  buffer percentile shows. Alert when it stays above zero for longer than your slowest reader takes.
- `nervix_relay_wait_seconds` shows how much time senders lose that way. A rising `p99` with a `p50`
  of zero means that a few branches hold their producers back, and a rising `p50` means that most do.
  See [Waiting Senders](metrics-and-observability.md#waiting-senders).
- High `nervix_delivery_latency_seconds` percentiles show downstream lag between graph nodes.
- `DESCRIBE RELAY <relay> WHERE (...)` confirms whether one branch-local relay exists and
  reports its buffer metrics when available.
- `DESCRIBE INGESTOR <name>` reports `memory-backpressure: active|inactive`.

Prometheus does not currently expose branch-creation counters, deduplication entry counts, or
open-window counts. `DESCRIBE` also does not provide a branch-population inventory or eviction
history.

For runtime ownership and snapshot boundaries, see [Data Plane](data-plane.md). For the current
metric families and cardinality policy, see
[Metrics And Observability](metrics-and-observability.md).

An inferencer with `STATE` retains one immutable native F32 generation per branch. Snapshot publication shares that generation by pointer; sealing copies values only at a checkpoint boundary, as a charged job behind the data-path semaphore. The declared state, shape vectors and derived rkyv framing must fit one configured snapshot section. `CREATE` refuses a larger declaration before storage; runtime preparation repeats the bound check. Encoding and restoration charge their bounded temporary buffers separately from the branch's native state.

Transport, DNS and consensus local capacities are described in
[Node Settings](node-settings.md#transport-resolver-and-database-capacities). The startup memory
check includes both configured database caches alongside the execution budgets; the databases'
memtables stay outside it. Database workers derive from the resolved CPU count, capped at four per
database unless explicitly overridden. Each database keeps at most its configured number of table
files open, 900 by default on Linux.
