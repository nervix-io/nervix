# Sizing A Node

A Nervix node sizes itself from two inputs: how many CPUs it has and how much memory it may use.
It detects both when it starts, and either can be overridden. Every CPU-class and database worker
count, thread count, memory budget, operation limit and memory-pressure watermark the node is not
given explicitly derives from them, and the node refuses to start when its memory cannot hold what
it derived. Its other node settings have fixed defaults, while cluster parameters hold one value for
the whole cluster and prerequisites must agree between the nodes that run together.

This chapter is the operator's view of those settings. [Node Settings](node-settings.md) owns their
classes, validation and change contracts, [Capacity Planning](capacity-planning.md) sizes a graph's
workload within these budgets, and the [nervix-server Reference](nervix-server-reference.md) lists
every option `nervix-server` accepts. Every setting option has an environment variable named
`NERVIX_` followed by the option in upper case with its hyphens replaced by underscores, such as
`NERVIX_NODE_CPU_COUNT` for `--node-cpu-count`. Each name starts with the service or operation it
configures, as [Option Names](node-settings.md#option-names) describes.

Membership reconciliation runs when an admission input changes, so there is no periodic membership
work to size on an idle cluster. Gossip keeps its own configured round for peer discovery and for
carrying admission verdicts and cluster parameters.

Resource replication has no idle polling rate to size. A node checks for a missing copy when the
catalog, source availability or leadership changes. Only a copy whose fetch or local installation
failed is retried on `--control-plane-resource-replication-retry-interval`, which defaults to one
second and is independent of CPU and memory sizing. More failed copies can add transfer and disk
work; changing the interval changes their retry pace, not the work of healthy copies.

The leader's maintenance, archive retention and restore staging maintenance have no polling rate
either: each runs when what it reads changes and at the exact instant something it keeps becomes
due. Restore staging cleanup visits one bounded database batch at a time, including when Data is full.

Planned moves send their gate and handoff requests again only when the link to their node returns,
so an unreachable node costs no requests while it is away.

## The Two Inputs

| Input | Option | Environment variable | Without the option |
| --- | --- | --- | --- |
| CPU count | `--node-cpu-count` | `NERVIX_NODE_CPU_COUNT` | The parallelism the operating system reports for the process: the CPUs it may run on, limited by its control group's CPU quota |
| Memory limit | `--node-memory-limit` | `NERVIX_NODE_MEMORY_LIMIT` | The smallest memory limit of the process's control group and the groups above it, in the unified hierarchy or the version 1 memory hierarchy, or its physical memory when no limit is smaller |

In a container, the limits its runtime sets are the node's inputs: Docker's `--cpus` and `--memory`,
or the CPU and memory limits of a Kubernetes container. A request is not a limit. A CPU limit
counts in whole CPUs, rounded down and at least one, so a `1500m` limit gives one CPU. A container
with no CPU limit counts every CPU it may run on, and one with no memory limit counts the physical
memory of its host.

An override replaces detection and must be greater than zero; `--node-memory-limit` takes a byte
quantity such as `3GiB`. An override changes only what the node sizes itself from and the claim it
announces. It limits nothing: the container's own limits still apply to the process. Set one when
the detected value is not the capacity the node should be sized and placed for.

A CPU count the operating system does not report is unknown, and derivation then counts one CPU. A
node whose memory the operating system does not report refuses to start unless `--node-memory-limit`
names it. A control group whose limit the node cannot read has no part in the limit it detects. The
node starts, and warns in its log that the detected limit may exceed what it can use. Set
`--node-memory-limit` there to the limit the group really has.

Both values are part of the capability claim the node commits for every run.
`DESCRIBE CLUSTER` shows them as `node-cpu-count=` and `memory-bytes=`, or `unknown`, and
[`SHOW NODES`](placement.md#selecting-nodes) lists them with each node's record. Placement weighs a
node's share of independent units by them, as
[Capacity At The Load Tier](placement.md#capacity-at-the-load-tier) describes. The startup log line
`the startup preflight passed`, at `info`, reports the memory limit and where it came from, the
total the node checks against it and the capabilities it resolved.

## What The CPU Count Sizes

| Capacity | Option | Default |
| --- | --- | --- |
| Data-path permits | `--execution-data-path-permits` | One for each CPU |
| Password permits | `--execution-password-permits` | 1 |
| Control permits | `--execution-control-permits` | 1 |
| Node and consensus database workers | `--node-database-workers`, `--raft-database-workers` | The CPU count, at most 4 |
| Runtime worker threads | `--execution-async-worker-threads` | The CPU count |
| Connector blocking calls | `--execution-connector-blocking-permits` | Half of the derived blocking-thread ceiling |
| Blocking-thread ceiling | Derived | Twice the largest of 256, every semaphore permit plus three, and any explicit connector limit |

Work that can yield runs cooperatively on the runtime worker threads, and small bounded work runs
inline there. CPU work that cannot yield waits for a permit of one of three semaphores, holding no
thread, and runs on a protected blocking thread once granted one. The data-path semaphore admits
data-plane and interconnect work too large to run inline, such as encoding a large relay body, and
operator code the node cannot bound (UDF calls, JAQ transformations, model runs and the render of a
WASM guest's state), so a graph of such work can keep every CPU busy. The control semaphore admits
heavy control-plane work, such as compiling a UDF, a WASM module, a protobuf descriptor or an ONNX
model for a statement; its one permit keeps compiles from piling up on the CPUs. The password
semaphore admits password hashing and verification. Nothing has CPU priority: under full load,
control work shares the CPUs with everything else. Consensus traffic and every interconnect
exchange other than a state inspection's page, which answers a statement, never take a control
permit, so they never queue behind a compile. An explicit permit count is kept as given and
refused only above what the semaphore can count. Permits bound admission; they do not promise an
idle core.

An explicit `--execution-async-worker-threads` cannot exceed the CPU count. With an unknown CPU count, the
data-path semaphore has one permit, and the database workers and runtime worker threads are one
each. The three the ceiling adds to the semaphore permits are a protected thread for the ordered
consensus operation and two places for ordinary file and database calls; every semaphore permit has
a protected thread of its own. An explicit connector limit changes the ceiling when needed, leaving room for
ordinary file and database calls alongside the connector calls.

An 8-CPU node therefore has eight data-path permits, one password permit and one control permit;
four workers for each database; eight runtime worker threads, a blocking-thread ceiling of 512 and
256 connector permits by default. A 300-CPU node has 300 data-path permits, a blocking-thread
ceiling of 610 and 305 connector permits.

## What Memory Sizes

A node's memory is `node-memory-limit`'s value: the smallest memory limit of the node's control
group and its ancestors, or its physical memory when no limit is smaller, unless the operator gives
one. An operator who gives a value above or below the machine's real memory decides that for the
node. A node whose memory the platform does not report, and that is given no `node-memory-limit`,
refuses to start and names `node-memory-limit`. The node is sized for this value whatever uses the
server's memory at the moment. [How Much Room A Server Has](#how-much-room-a-server-has) covers what
is free now.

Work in motion, what the node's graphs hold, is limited by one total rather than by pools. Data is
the limit for sources and for batches arriving from other nodes; four extras let work the node has
already accepted go past Data, each kind within its own extra, so a full node still finishes,
moves, sends and pauses what it took in.

| Limit | Option | Default | Lets past Data |
| --- | --- | --- | --- |
| Data and the four extras together | `--execution-graph-memory-bytes` | 70% of memory | |
| Data | `--execution-data-memory-bytes` | 80% of that | |
| Data Completion Extra | `--execution-completion-extra-bytes` | 5% of that | Work finishing what the node accepted: decoding, programs, models, guests |
| Transfer Extra | `--execution-transfer-extra-bytes` | 5% of that | Transfers between nodes, on either node |
| Emitting Extra | `--execution-emitting-extra-bytes` | 5% of that | Sends to external systems |
| Quiesce Extra | `--execution-quiesce-extra-bytes` | 5% of that | Work a quiesce holds, once its own extra is full |

Explicit values must add up to no more than `--execution-graph-memory-bytes`, and Data must hold a
pair of the largest relay operations. Memory frees to accepted work first, then to batches arriving
from other nodes, then to sources: a source that finds no room stops reading until room returns.
[Bounded Execution And Transient Memory](capacity-planning.md#bounded-execution-and-transient-memory)
explains the order and the extras.

Other memory the node uses keeps five independent pools until their own removal. A pool never
borrows from another, so work that fills one cannot take what another class needs.

| Pool | Option | Share of memory | At least | Holds |
| --- | --- | --- | --- | --- |
| `management` | `--execution-management-memory-bytes` | 1/128 | 272 KiB | Management messages, licensing exchanges and small storage jobs |
| `commands` | `--execution-commands-memory-bytes` | 1/32 | 24 MiB | Consensus commands and replication batches |
| `state_read` | `--execution-state-read-memory-bytes` | 1/16 | | Decoded materialized snapshots, windows that reopen, what a state read keeps between pages, and the linear memory and table of every live WASM guest |
| `state_read_cache` | `--execution-state-read-cache-memory-bytes` | 1/16 | | Retained materialized source views |
| `credentials` | `--execution-credentials-memory-bytes` | 1/256 | 19 MiB | Password work and mounted NATS credentials files |

A pool holds at most 4,294,967,295 bytes. A derived pool stops there, and a larger explicit value
refuses the start.

The `state_read` pool holds at least the largest window one branch keeps and the largest partition
of a materialized relay, as each reopens them after a restart or a move: about twice the bytes of
the rows' columns, and up to about a kilobyte for each row. A window's columns include the values
its aggregates read. Windows and partitions that reopen together take turns, so it need not hold
more than one of them at a time.

On a node that runs WASM processors, the `state_read` pool also holds the linear memory and table of
every guest the node's branches keep live at once, for as long as each lives. Size it for them beside
the reads: a guest that finds no room waits and holds its branch's input back, and a guest larger
than the whole pool fails. See [Guest Memory On A Node](wasm-processor-guests.md#guest-memory-on-a-node).

The limits of single operations, the bounds a node accepts from its peers and the memory-pressure
watermarks follow from the same memory:

| Capacity | Option | Default |
| --- | --- | --- |
| Encoded body and decoded data of one relay operation | `--execution-relay-encoded-bytes`, `--execution-relay-decoded-bytes` | 1/96 of memory each, at most 32 MiB |
| Scratch of one relay operation | `--execution-relay-scratch-bytes` | 1/192 of memory, at most 16 MiB |
| Resident replication batches | `--execution-resident-replication-batches` | The 2 MiB replication batches the commands pool holds beside one more, from 1 to 4 |
| Bulk chunk | `--execution-bulk-chunk-bytes` | 64 KiB |
| Largest relay body and decoded batch the node accepts from a peer | `--interconnect-relay-batch-bytes`, `--interconnect-relay-decoded-bytes` | The node's own relay operation limits |
| Largest bulk chunk the node accepts from a peer | `--interconnect-bulk-chunk-bytes` | The node's own bulk chunk |
| Memory-pressure high and low watermarks | `--memory-high-watermark`, `--memory-low-watermark` | 7/8 and 3/4 of memory |

A peer receive bound given explicitly cannot exceed the node's own operation limit. The relay
encoded limit and the relay batch bound must each carry one frame of a producer or consumer
forwarded between nodes, at least 144 bytes, or the node refuses to start
([The Startup Preflight](node-settings.md#the-startup-preflight)). The watermarks
are given together or not at all, the low one below the high one, and the high one within known memory; an explicit pair keeps its exact values.
They govern the bytes the node's allocator reports allocated, the models its inferencers loaded and
the memory of the server's other C libraries included, pausing every ingestor at the high watermark
until allocation falls to the low one, and reserve nothing.
[Execution Capabilities](node-settings.md#execution-capabilities) owns these relationships.

A 1 GiB node lets its graphs hold 716.8 MiB: Data 573.44 MiB and 35.84 MiB for each extra. Its
five pools derive `management` 8 MiB, `commands` 32 MiB, `state_read` and `state_read_cache`
64 MiB each and `credentials` 19 MiB. Its relay operations take 1/96 and 1/192 of its memory, it keeps four resident replication
batches and a 64 KiB bulk chunk, and it pauses ingestors at 896 MiB and resumes them at 768 MiB.

The startup check counts Data, the four extras and the two database caches against the node's
memory. The five pools keep their own budgets until their removal and are not counted:

| Memory | Data and extras | Database caches | Checked total | High and low watermarks |
| --- | --- | --- | --- | --- |
| 1 GiB | 716.8 MiB | 64 MiB | 780.8 MiB | 896 MiB and 768 MiB |
| 4 GiB | 2,867.2 MiB | 64 MiB | 2,931.2 MiB | 3.5 GiB and 3 GiB |
| 16 GiB | 11,468.8 MiB | 64 MiB | 11,532.8 MiB | 14 GiB and 12 GiB |

Client producers and consumers add nothing to this total. A producer's credit is reserved in Data,
as new work from a source, for each batch it is about to send. A consumer's deliveries are held
as Emitting work until the application settles them. The emitter waits for room against Data
([Client Session Protocol](client-session-protocol.md)). Both show in the node's held
memory. A credit counts in the `ingest` line of the node serving the producer, and of the node
running its ingestor when that is another node, until its batch's outcome. A delivery counts once in
the `emitters` line of the emitter's node until the application settles it. A consumer attached
through another node holds no window on that node: the node holds at most one delivery the client
has not read, at most the emitter's batch maximum (`BATCH … MAX SIZE`), outside every pool, so it
serves any number of such consumers, and their deliveries wait on the emitter's node until each
client reads.

These are ceilings that admission charges work against, not memory allocated at startup. Graph
state, engines and the 8 MiB `--execution-thread-stack-bytes` of each runtime thread need memory
beside them. HTTP endpoint bodies and WebSocket endpoint messages count in Data. With the
default WebSocket limits, one node must be able to admit 144 MiB for a fragmented message,
covering one frame and two assembly buffers during growth.

Size the uncharged client transport buffers using the [listener limits](node-settings.md#listener-bounds).
At the defaults the HTTP/2 receive windows alone hold up to 1 GiB of unread bytes per node.
For each open gRPC stream add its decoder buffers, backings retained by submitted producer
batches and its send queue. The stream limit and the connection limit bound how many can
coexist. For each console WebSocket add its frame and assembly buffers and its write queue.
The transport queues also carry encoded copies of consumer deliveries. The emitter's charge
covers the delivery itself until settlement.

The databases also use memtables, the buffers that collect
new writes before they reach disk. Each of the 15 keyspaces, 11 in the node database and 4 in the
consensus database, fills one up to 64 MiB, and a keyspace whose writes outpace its disk writes
keeps up to four full ones waiting before its writers pause. Nervix does not limit them, so a
write-heavy node leaves headroom for them beside its checked total. Nor is a WASM guest's memory.
It takes address space, `--wasm-memory-reservation-bytes` for a memory that fits in it, or its
current size and `--wasm-memory-growth-reservation-bytes` for one that has to move to grow, with
`--wasm-memory-guard-bytes` of unmapped guard on each side, and what it commits stays within its
processor's `MAX MEMORY` ([WASM Processor Guests](wasm-processor-guests.md)).

## What A Node Needs To Start

Before it opens a store or binds a listener, a node needs to know its memory: a node whose memory
the platform does not report refuses to start unless `node-memory-limit` names it. It then adds
Data, the four extras and the caches of its node database and consensus database,
`--node-database-cache-bytes` and `--raft-database-cache-bytes`, 32 MiB each by default, and the
total must fit its memory. When it does not, the node exits with status `1`, reporting
`the startup preflight refused this node` above one of these causes:

```text
the node's memory is unknown: the platform reports none, so node-memory-limit must name it
node-memory-limit (200MiB) cannot hold Data, the four extras and the database caches, 204MiB
```

Data must also hold two of the largest HTTP request bodies with their read scratch, 65.6 MiB with
the default 32 MiB `--http-body-bytes`, or the node refuses to start naming the listener settings.
With every default, the smallest memory limit that holds the total is a little over 213 MiB. An
explicit value is never reduced to fit: lower it, or give the node more memory.

The node also measures the volumes of its database directory, `--node-data-directory`, and its temporary
directory, `--node-temp-directory`. The restore-staging quota and the snapshot staging quota follow those
volumes unless given, and the committed resource quotas must fit the database volume. The measured
database volume is part of the node's capability claim, so `ALTER CLUSTER SET` refuses a
`RESOURCE_MAX_ARCHIVE_BYTES` or `RESOURCE_MAX_EXTRACTED_BYTES` above the database volume any
admitted node's committed claim carries, naming the node:
`resource-max-extracted-bytes (8EiB) exceeds node 'node-1' database volume (1.82TiB)`. Each claim
records the size its run measured at start, so a grown volume counts once that node restarts.
[What A Node Needs To Start](capacity-planning.md#what-a-node-needs-to-start) sizes the volumes, and
[The Startup Preflight](node-settings.md#the-startup-preflight) lists every check in order.

## How Much Room A Server Has

[`SHOW NODES`](placement.md#selecting-nodes), `DESCRIBE CLUSTER` and each node's `/metrics` show how
much memory a node can still take now, and which limit leaves it no more. The room is the smallest
of these:

| Bound | The room it leaves | Who reports it |
| --- | --- | --- |
| Data | `--execution-data-memory-bytes` less everything the node's graphs hold | Nervix, which counts it |
| Available RAM | The RAM the operating system estimates it can give to programs without swapping, `MemAvailable` on Linux | The operating system, for the whole server |
| Each control-group memory limit | The group's limit less what the group uses, its file cache left out | The Linux kernel, for the group the node runs in and every group around it, a container's own among them |

For example, a server has 64 GiB of RAM, 40 GiB of it available. The node runs there in a container
that may use 8 GiB and uses 7.5 GiB, 512 MiB of that being file cache, so the container leaves
1 GiB. Data is 4 GiB and the node's graphs hold 2 GiB, so Data leaves 2 GiB. The room is the
container's 1 GiB:

```text
  held memory: total=2147483648 ingest=0 buffers=0 relays=134217728 waiting_for_room=0 deliveries=0 emitters=0 generators=0 state=2013265920 sessions=0 runs=0 guests=0 branches=0
  memory room: 1073741824 limited by control group "/"
    read: incarnation 1763747012882043911 at 2026-12-27T18:08:58.153Z
    data: room=2147483648 limit=4294967296 (counted by Nervix)
    available RAM: room=42949672960 (reported by the operating system)
    control group "/": room=1073741824 limit=8589934592 used=8053063680 file-cache=536870912 (reported by cgroup v2)
```

- **File cache counts as room.** Linux keeps files it has read or written in memory for speed,
  counts them as part of what a container uses, and gives that memory back when a program needs
  it. The node's own database files are cached that way, so a busy node would look full if its
  cache counted as used. The cache is shown beside the room it is part of. Taking that room can slow
  the disk reads the cache served.
- **A reading is as old as the question.** A node reads its figures when a command or a scrape asks
  for them, and keeps none. The `read:` line names the run of the node that read them and when it
  began. A node that restarted while it was asked shows a reason in place of its earlier run's
  figures.
- **A missing figure is named, never guessed.** The room is then what the known bounds leave, with
  `(incomplete)` after it and a `not read:` line for each figure that is missing. A group whose file
  cache alone is missing has its whole use taken as used, so its figure is never too high.
- **Only hard limits count.** They are `memory.max` in version 2 of Linux's control groups and
  `memory.limit_in_bytes` in version 1. `memory.high`, which slows a group down, is not read, and
  swap counts as no room. A system other than Linux has no control groups, so Data and available RAM
  bound the room there.
- **The four extras are no room.** They let only work the node has already accepted go past Data.
- **It is an observation.** It reserves, moves and refuses nothing, and another program on the server
  can take the memory at any moment. Nervix reads it when a change adds work, to
  [choose a server](memory-planning.md#how-a-server-is-chosen) for it and to
  [warn](memory-planning.md#when-nervix-warns) when the server may not have enough.

| After `not read:` | What it means |
| --- | --- |
| `the operating system does not report it` | No such figure exists for this process, as in a container that does not show the control groups it runs in |
| `the operating system refused the read` | The figure's file exists and reading it failed |
| `the operating system reported it in an unknown form` | The figure's file does not hold what the kernel documents |
| `the node did not run the work that reads it` | Every blocking thread of the node was busy when it was asked, or the node was stopping. What Nervix counts itself is still shown |

To see which graph takes the memory of a full server, run `DESCRIBE DOMAIN` in its domains, or compare them
by `nervix_domain_memory_measured_bytes`. [Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds) shows what each graph node holds beside its request and
its limits, and which connector buffers nobody measures.

The server's RAM and its GPUs are listed under `physical memory:` with the size of each. A GPU shows
its identifier and its total memory only: nothing on a node reads how much of it is free, so its
line says `room not measured`. A GPU without memory of its own says `uses host`, and its server's RAM
is listed once. [Physical Memory](node-settings.md#physical-memory) says how each is identified, and
[Metrics And Observability](metrics-and-observability.md) names the same figures as samples.

## How Large A Cluster Can Be

A cluster has at most 316 members, whatever its nodes' CPUs and memory: that is how many members one
gossip digest describes when each has the longest name and the largest gossip address, as
[The Largest Membership](interconnect.md#the-largest-membership) derives. A node that would be the
317th is refused as it joins, logs `this node was refused at join and stops` at `error`, and exits
with status `1`, and the cluster keeps running. Restarts, and runs that ended, count against no
limit.

A cluster identifier has 1 to 128 bytes, the length of every Nervix name, so every gossip message
fits the bound members hold each other to. A node whose `--cluster-id` is longer does not start.

## Cluster Parameters

A cluster parameter is what the whole cluster accepts or promises, so it has one committed value
rather than one per node. The node that bootstraps a new cluster seeds the record from its options,
and from then on only `ALTER CLUSTER SET` changes it. Each parameter's seed option is its name in
lower case with hyphens, such as `--runtime-state-replica-count` (`NERVIX_RUNTIME_STATE_REPLICA_COUNT`) for `RUNTIME_STATE_REPLICA_COUNT`, and
its help in the [reference](nervix-server-reference.md) names its first-bootstrap default. A seed
option refuses every other start, a later start of the bootstrapping node included, even when its
value equals the default:

```text
runtime-state-replica-count is a first-bootstrap seed; use ALTER CLUSTER SET
```

Keep seed options out of the environment a node restarts with. Change the committed record with
one statement instead:

```plexus
ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2, RUNTIME_STATE_SNAPSHOT_INTERVAL = 10s;
```

The statement needs no selected domain and runs outside domain transactions. Its assignments
commit together or not at all, and it assigns each parameter at most once. A duration is a Plexus
[duration literal](domains-and-time.md#duration-literals) such as `250ms` or `13m 49s`, a count is
an integer, a byte limit is a byte quantity such as `64KiB` or `2GiB`, and a TLS list is a
parenthesized list of quoted names or aliases such as `('fips')`. An invalid value, a relationship
that does not hold, or a cap that an existing Model exceeds refuses the whole statement, naming the
parameter and the Model. The statement succeeds once every live node has installed the new record;
a node that is down installs it when it returns, before it reports ready.
[Committed Parameter Changes](node-settings.md#committed-parameter-changes) owns the commit and
installation contract.

Every duration parameter is greater than zero and at most 4,294,967,295 seconds, with nanosecond
precision. The tables give the other bounds.

### Membership And Replication

| Parameter | Default | Bounds | What the cluster promises |
| --- | --- | --- | --- |
| `NODE_UNAVAILABILITY_TIMEOUT` | `10s` | | How long a member may go unobserved before the cluster treats it as unavailable. Node-to-node connections ping every half of it, wait a quarter of it for the answer, and give an application health probe a tenth of it |
| `RUNTIME_STATE_REPLICA_COUNT` | `1` | 0 to 4,294,967,295 | How many nodes besides its owner hold a replica of each piece of runtime state. `0` disables replicas; existing clusters keep whatever value they already committed |
| `RUNTIME_STATE_SNAPSHOT_INTERVAL` | `30s` | | How often a server saves the runtime state it holds to its own disk. The materialized rows of a relay reach its replicas with that save. Other copies [do not wait for it](shutdown.md#how-copies-reach-the-replicas) |

`NODE_UNAVAILABILITY_TIMEOUT` must exceed every admitted node's
`--control-plane-health-probe-interval`, 1 second by default, plus the probe timeout, a tenth of
the timeout. A node observes each peer again at most one interval plus one probe timeout after its
last observation, and an observation stays fresh only for the timeout. A shorter timeout leaves
every observation stale before the next one arrives, so the cluster stops detecting members that
fail. `ALTER CLUSTER SET` refuses such a timeout before anything commits, naming the first
admitted node, in name order, whose interval does not fit:

```text
node-unavailability-timeout (1s) must exceed node 'node-1' control-plane-health-probe-interval (1s) plus probe-timeout (100ms), a tenth of node-unavailability-timeout
```

Raising `RUNTIME_STATE_REPLICA_COUNT` also gives the graphs that already run their further replicas,
as soon as there are nodes for them. Lowering it takes none away from a graph node that stays where
it is; see [Placement](placement.md#runtime-behavior).

Without a replica, what changed since the last save is in the owner's memory alone, so a longer
`RUNTIME_STATE_SNAPSHOT_INTERVAL` leaves more to a crash. With a replica, a second server has most
changes about a second after they were made, whatever the interval. [Saving
State](shutdown.md#saving-state) describes both, and
[`SYNC`](domains-and-time.md#saving-a-domain-on-request) saves and copies what a domain holds at
once.

#### Cost Of The Default Replica

Because a newly bootstrapped cluster keeps one replica of runtime state by default
(`RUNTIME_STATE_REPLICA_COUNT = 1`), any cluster with at least two schedulable nodes copies state
snapshots from each unit's owner to one replica node. Operators who want zero replication traffic
can set `--runtime-state-replica-count 0` at first bootstrap or run
`ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;`.

The tables below compare `RUNTIME_STATE_REPLICA_COUNT = 0` against `1` on the same host (AMD Ryzen
AI 9 HX 370, 12 cores / 24 threads, 61 GiB RAM, two release `nervix-server` containers over mTLS
interconnect). Each stateful graph node ran on `node-1` with its replica on `node-2` for 20 seconds
of sustained HTTP intake after warming every branch, with `RUNTIME_STATE_SNAPSHOT_INTERVAL = 1s` so
steady-state per-second rates could be measured directly. Network bytes are `node-2`'s received
interface traffic (`eth0`, where the `0`-replica column is Raft and gossip baseline traffic);
replica disk writes are `node-2`'s `nervix-server` process `wchar` write rate (that of the
materialized relay comes from a later run of the same workload on a host with 6 cores / 12 threads,
where the replica received as much as here and physical block writeback `write_bytes` was also `1.3
MiB/s`); and replica memory is `node-2`'s resident set (`VmRSS`) and
`nervix_jemalloc_allocated_bytes` at the end of the window.

| Workload (1s snapshot interval) | Replicas | Replica network RX | Replica disk writes | Replica memory (`VmRSS` / allocated) |
| --- | --- | --- | --- | --- |
| Deduplicator (1,000 branches, 5.1k–6.1k msg/s) | 0 | 10.9 KiB/s | 0.1 KiB/s | 114.5 MiB / 48.2 MiB |
| Deduplicator (1,000 branches, 5.1k–6.1k msg/s) | 1 | 338.6 KiB/s (+327.7 KiB/s) | 159.6 KiB/s | 145.4 MiB / 62.9 MiB (+30.9 MiB RSS) |
| Window processor (`WIDTH 100`, 1,000 branches, 3.6k–5.9k msg/s) | 0 | 11.0 KiB/s | 0.1 KiB/s | 118.2 MiB / 47.8 MiB |
| Window processor (`WIDTH 100`, 1,000 branches, 3.6k–5.9k msg/s) | 1 | 11.94 MiB/s (+11.93 MiB/s) | 5.05 MiB/s | 401.9 MiB / 234.4 MiB (+283.7 MiB RSS) |
| WASM processor (`branch-counter.wat`, 1,000 branches, 4.0k–4.2k msg/s) | 0 | 10.9 KiB/s | 0.1 KiB/s | 123.6 MiB / 48.3 MiB |
| WASM processor (`branch-counter.wat`, 1,000 branches, 4.0k–4.2k msg/s) | 1 | 1.12 MiB/s (+1.10 MiB/s) | 712.2 KiB/s | 177.7 MiB / 81.3 MiB (+54.1 MiB RSS) |
| Materialized relay (`LAST BY TIMESTAMP`, 5,000 branches, 4.7k–6.3k msg/s) | 0 | 10.9 KiB/s | 0.1 KiB/s | 120.6 MiB / 47.2 MiB (0 B held `state`) |
| Materialized relay (`LAST BY TIMESTAMP`, 5,000 branches, 4.7k–6.3k msg/s) | 1 | 1.44 MiB/s (+1.43 MiB/s) | 1.3 MiB/s | 189.5 MiB / 89.2 MiB (+68.9 MiB RSS; 2.23 MiB held `state`) |

The copies of deduplicators, windows and WASM processors follow
[`--runtime-state-publication-interval`](node-settings.md#data-plane-runtime-policy-and-capacity), 1
second by default, so the default `RUNTIME_STATE_SNAPSHOT_INTERVAL = 30s` does not lower their
rates. Those of a materialized relay follow the snapshot interval and fall with a longer one.
Replica memory is dominated by live replicated state plus the replica node's database caches and
memtables. Window processors carry the largest copy traffic because each open window copies its
buffered input rows; a longer publication interval or narrower windows bound that bandwidth.

Only a Kafka topic ingestor using `OFFSET BY DOMAIN` waits for its replica before advancing its
acknowledged position. Measuring 300 back-to-back queued messages on a single-partition Kafka topic
(`OFFSET BY DOMAIN MODE ACK SEQUENTIAL`) on the same two-node cluster gives:

| Kafka `OFFSET BY DOMAIN` (`MODE ACK SEQUENTIAL`) | Mean per-record time | p95 | p99 | Sequential rate |
| --- | --- | --- | --- | --- |
| `RUNTIME_STATE_REPLICA_COUNT = 0` | 1.70 ms | 7.78 ms | 8.68 ms | 587 msg/s |
| `RUNTIME_STATE_REPLICA_COUNT = 1` | 10.36 ms (+8.65 ms) | 13.64 ms | 14.74 ms | 96.6 msg/s |

Each sequential `OFFSET BY DOMAIN` commit waits until the replica has fetched the new position over
mTLS and confirmed it (`+8.65 ms` on local loopback; expect the network's round trips on top between
hosts). It waits for no regular save. Use `MODE ACK PARALLEL` or a consumer group (`OFFSET BY
CONSUMER GROUP`) when higher single-partition throughput is needed. A WASM processor callback does
not wait for its replica, so enabling the default replica adds no wait to WASM callback latency.

### Domain Lifecycle And Coordination

| Parameter | Default | Bounds | What the cluster promises |
| --- | --- | --- | --- |
| `DOMAIN_DRAIN_TIMEOUT` | `30s` | Within every admitted node's shutdown timeout | How long a domain drain waits for the domain's admitted work |
| `ENTITY_GATE_DEADLINE` | `30s` | Within every admitted node's shutdown timeout | How long a coordinated entity gate may take to engage and drain |
| `OWNERSHIP_HANDOFF_POLL_INTERVAL` | `250ms` | | How often planned ownership handoffs are reconciled, and how soon a replica that a [`SYNC`](domains-and-time.md#saving-a-domain-on-request) waits for tries again after it failed to copy a state |
| `OWNERSHIP_FORCED_RECOVERY_BUDGET` | `5s` | | How long a forced ownership recovery gives its destination to prepare; an attempt that passes it is not published, every replica keeps its state, and the next scheduling pass prepares the recovery again |
| `RUNTIME_READINESS_PROPAGATION_BOUND` | `30s` | | How long a live node has to report an applied revision ready; a completion barrier waits at most the node-unavailability timeout plus this bound |

A stopping node moves its units through holds these two parameters bound, within its
`--shutdown-timeout`. A change that raises `DOMAIN_DRAIN_TIMEOUT` or `ENTITY_GATE_DEADLINE` above
any admitted node's shutdown timeout is refused, naming the node, such as
`domain-drain-timeout (45s) exceeds node 'node-2' shutdown timeout (30s)`. A departed member keeps
its claim until `DROP NODE` removes it, so it counts too.

### Remote Acknowledgements

| Parameter | Default | What the cluster promises |
| --- | --- | --- |
| `REMOTE_ACK_ALIVE_INTERVAL` | `100ms` | How often a receiver reports on a remote delivery it retains, and held local work reports the acknowledgements it holds alive; a relay delivery's retries start at a quarter of it and back off to twenty-five of it, while a report or an outcome another node needs goes again when the link to that node returns |
| `REMOTE_ACK_SWEEP_INTERVAL` | `1s` | How often a sender applies membership and the admission bound to the remote deliveries and acknowledgements it waits for |
| `REMOTE_RELAY_TOTAL_TIMEOUT` | `5m` | The whole budget of one remote admission, from storing its records to its admission; and how long the rest of a batch [in parts](interconnect.md#held-deliveries) waits without an answer to any row before it |

The sweep interval divides the total timeout exactly. None of the three ends the wait for a live
receiver's answer about records it admitted: they wait for as long as membership and the transport
keep the receiver run, and a slow receiver costs latency, not the records. The total timeout limits
only what has not been admitted yet, as its row above says. Change related values in one
statement. Each remote delivery keeps the values it started with for its lifetime, and held local
work reads the alive interval when it starts waiting, so a change reaches it at its next keepalive
without a restart.

### Transactions And Commands

| Parameter | Default | Bounds | What the cluster promises |
| --- | --- | --- | --- |
| `TRANSACTION_IDLE_TIMEOUT` | `15m` | | How long an open transaction may wait for its next statement before the cluster abandons it |
| `TRANSACTION_TOMBSTONE_RETENTION` | `15m` | | How long the cluster remembers how a finished transaction ended |
| `COMMAND_RETRY_VALIDITY` | `15m` | | How long the cluster recognizes a command's execution reference, so a retried command finds its first outcome |
| `COMMAND_OUTCOME_RETENTION_CAPACITY` | `65536` | 1 to 4,294,967,295 | The most command executions whose outcomes the cluster retains at once |
| `TRANSACTION_MAX_STATEMENTS` | `256` | 0 to 4,294,967,295 | The most statements one transaction may queue |
| `TRANSACTION_MAX_SOURCE_BYTES` | `1MiB` | Any byte count | The most statement source bytes one transaction may queue |
| `TRANSACTION_MAX_OPEN` | `1024` | 0 to 4,294,967,295 | The most transactions the cluster keeps open at once |

### Model And Session Limits

| Parameter | Default | Bounds | What the cluster accepts |
| --- | --- | --- | --- |
| `EMITTER_BATCH_MAX_MESSAGES` | `65536` | 1 to 4,294,967,295 | The most records one declared emitter batch may contain |
| `CLIENT_BATCH_ROWS` | `65536` | 1 to 4,294,967,295 | The most rows one client payload batch may contain |
| `CLIENT_PRODUCER_SESSION_BYTES` | `32MiB` | At least 1 byte | The outstanding producer payload bytes one session may reserve |
| `CLIENT_CONSUMER_SESSION_BYTES` | `32MiB` | At least 1 byte | The outstanding consumer payload bytes one session may reserve |
| `UDF_CODE_BYTES` | `64KiB` | At least 1 byte | The most source bytes one Roto function may declare |
| `UDF_COMPILE_BUDGET` | `10s` | | The longest that compiling one Roto function and running its `test` blocks may take on the node that compiles it |
| `CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES` | `32KiB` | At least 1 byte | The most application header bytes one HTTP request may carry |
| `CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS` | `128` | 1 to 16,384 | The most distinct application header fields one HTTP request may carry |

A change is refused while a committed Model exceeds the new value: a Roto function above
`UDF_CODE_BYTES`, an emitter `BATCH MAX MESSAGES` above `EMITTER_BATCH_MAX_MESSAGES`, a client emitter's
`BATCH ... MAX SIZE` above `CLIENT_CONSUMER_SESSION_BYTES`, or declared HTTP headers above
`CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES` or `CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS`. Client attachments keep the limits they were granted
until they end.

`UDF_COMPILE_BUDGET` is judged on the wall clock of the node that compiles a function, so its
verdict depends on that node's speed and load. `CREATE UDF` is refused when the node that validates
it takes longer, and each node holds its own compilation, when it activates or rebuilds the domain,
to the same committed value. A change rechecks no committed UDF: it judges the compilations that
start after it. [User-Defined Functions](udfs.md#compile-budget) describes what it bounds.

### Entity Labels

| Parameter | Default | What the cluster accepts |
| --- | --- | --- |
| `ENTITY_LABELS_MAX_COUNT` | `64` | Labels per entity |
| `ENTITY_LABELS_MAX_KEY_BYTES` | `128B` | UTF-8 bytes per label key |
| `ENTITY_LABELS_MAX_VALUE_BYTES` | `1KiB` | UTF-8 bytes per label value |
| `ENTITY_LABELS_MAX_BYTES` | `16KiB` | Combined key and value bytes per entity |

Each accepts any count or byte count, and a reduction is refused while a committed label map
exceeds it. [Entity Labels](entity-labels.md) owns their use.

### Resources

| Parameter | Default | Bounds | What the cluster accepts |
| --- | --- | --- | --- |
| `RESOURCE_MAX_ARCHIVE_BYTES` | `4GiB` | At least 1 byte | The most archive bytes one resource version may stage |
| `RESOURCE_MAX_EXTRACTED_BYTES` | `16GiB` | At least 1 byte | The most bytes one resource version may extract to |
| `RESOURCE_MAX_FILE_COUNT` | `1000000` | At least 1 | The most files one resource version may contain |

A reduction is refused while a stored resource version exceeds it. Every node's database volume
must also hold the two byte quotas: a node on a smaller volume refuses to start, and a raise above
the database volume any admitted node's committed claim carries is refused, naming that node. Lower
the quotas before a node joins on a smaller volume. To raise them above a volume, first grow it and
restart its node, so that the node's claim carries the new size.

### Security And Licensing

| Parameter | Default | Bounds | What the cluster promises |
| --- | --- | --- | --- |
| `OUTWARD_TLS_CIPHER_SUITES` | The `fips` alias | At least one TLS 1.3 suite | The cipher suites of outward TLS connections, in order |
| `OUTWARD_TLS_KEY_EXCHANGE_GROUPS` | The `fips` alias | A TLS 1.2 group whenever a TLS 1.2 suite is listed | The key-exchange groups of outward TLS connections, in order |
| `USER_PASSWORD_PBKDF2_ITERATIONS` | `210000` | 1 to 1,000,000 | The PBKDF2 iterations of newly created user credentials |
| `LICENSING_REQUEST_TIMEOUT` | `30s` | | One licensing service request, including resolution, TLS and the response body. Also sets the initial service retry backoff and the spacing between automatic attempts. |
| `LICENSING_RETRY_BACKOFF_MAX` | `10m` | | The ceiling of the exponential licensing retry |
| `LICENSING_STREAM_IDLE_TIMEOUT` | `90s` | | How long the licensing notification stream may stay idle |

An alias resolves to its names in place, so `DESCRIBE CLUSTER` lists the resolved algorithms. New
outward handshakes use a changed list, while established connections keep what they negotiated;
[Outward TLS Policy](cryptography.md#outward-tls-policy) owns the names and aliases. A
changed iteration count applies to credentials created afterwards, and existing users keep theirs.
[Cluster Licensing](node-settings.md#cluster-licensing) owns the licensing timings.

## Prerequisites

A prerequisite is what a node must bring to reach the live cluster. Nodes compare their
prerequisites as they connect, before consensus, so nothing that a node learns from the cluster can
change one. [The Prerequisite List Is Closed](node-settings.md#the-prerequisite-list-is-closed) owns
the list, and [Prerequisites At Join](node-settings.md#prerequisites-at-join) owns how nodes compare
them.

| Prerequisite | Comes from | Two nodes run together when the values are | How to change it |
| --- | --- | --- | --- |
| Cluster identity | `--cluster-id`, `default` unless given, which the node's certificate also names | Equal | Provision it with the cluster; a node with another identity is refused |
| Trust root | The trust anchors in `--interconnect-tls-ca` | Equal | Replace the anchors on every node and send each node SIGHUP, which [reloads its credentials](node-file-reload.md) without a restart; connections between nodes that hold different anchors are refused until both ends hold the same ones |
| Wire contract | The build | Equal | Run every node on a build that speaks the same contract |
| Largest command and largest management event | The build: 1 MiB and 68 KiB | Equal | Run every node on a build with the same floors |
| Durability promise | The build: `fsync every append` | Equal | Run every node on a build with the same promise |
| Raft heartbeat | `--raft-heartbeat-interval`, `250ms` | Within a factor of two | A rolling restart that moves it by less than a factor of two |
| Gossip interval | `--gossip-interval`, `500ms` | Within a factor of two | A rolling restart that moves it by less than a factor of two |
| Clock-skew tolerance | `--clock-skew-tolerance`, `500ms` | Within a factor of two | A rolling restart that moves it by less than a factor of two |

Two timings are within a factor of two when the larger is below twice the smaller: a `250ms`
heartbeat runs beside `400ms`, not beside `500ms`. A move of a factor of two or more takes more than
one roll, each finished on every node before the next begins, such as `250ms` to `450ms` and then to
`800ms`. The heartbeat also fixes the election timeouts, six to twelve heartbeats, and the gossip
interval fixes failure detection; neither has an option of its own.

The leader judges every joining node against every live voter, not only the member it reached first.
A node that cannot run beside one of them is refused as it joins, logs
`this node was refused at join and stops` at `error`, and exits with status `1`, while the cluster
keeps running. A joining node also reads its peers' clocks and stops when one is beyond its
`--clock-skew-tolerance`; once admitted, it only logs a skew at `warn`.

## Rolling Changes

A node capability or a prerequisite timing changes through a rolling restart: restart the nodes one
at a time with the new value. The cluster stays correct while two values coexist, whatever order
the nodes restart in, and the change takes full effect once the last node runs with it. Roll back
the same way in reverse. Only a prerequisite makes the cluster refuse a node: a restarted node whose
timing is outside the bound of a live voter's is refused alone, and the nodes already running keep
running. Mixed values never introduce a second data shape; every node reads and writes the one
current shape. [Rolling Changes](node-settings.md#rolling-changes) owns these guarantees.

- **A node capability**, such as `--node-memory-limit`, an execution pool or a listener bound, may
  differ between nodes for as long as you like. A restarted node announces a claim for its new
  run, and takes no placements until that claim commits. Peers send to it within its own receive
  bounds, and a peer whose batch it refuses slices the batch again and keeps its acknowledgement
  accounting. Sessions adopt the limits of the node they reach. Placement weighs new units by the
  committed claims; existing assignments stay where they are.
- **A prerequisite timing** moves by less than a factor of two in each roll, as above.
- **A cluster parameter** never changes in a roll. Change it with `ALTER CLUSTER SET` at any time,
  during a roll included; a node that is restarting installs the committed record before it
  reports ready.

A restarting or joining node also holds itself to the committed parameters before it reports ready,
and stops with status `1` when its database volume cannot hold `RESOURCE_MAX_ARCHIVE_BYTES` or
`RESOURCE_MAX_EXTRACTED_BYTES`, when its shutdown timeout is shorter than `DOMAIN_DRAIN_TIMEOUT` or
`ENTITY_GATE_DEADLINE`, or when its `--control-plane-health-probe-interval` plus a tenth of
`NODE_UNAVAILABILITY_TIMEOUT` is not shorter than that timeout. Order a change that crosses the two
classes accordingly. To raise `DOMAIN_DRAIN_TIMEOUT`, first roll every node to a shutdown timeout
that holds the new value, then commit it; to give a node a shorter shutdown timeout, lower the
parameter first. In the same way, lower the resource quotas before a node restarts on a smaller
volume, and grow every volume and restart its node before raising them. Raise
`NODE_UNAVAILABILITY_TIMEOUT` before rolling a node to a longer health-probe interval, and shorten
the intervals before lowering the timeout.

## Reading DESCRIBE CLUSTER During A Roll

Any node answers `DESCRIBE CLUSTER;` without a selected domain or a redirect to the leader, a node
that is still starting included. Run it on the node you are restarting and on another one between
steps. An excerpt, from a three-node cluster whose node-3 has just restarted with a `400ms`
heartbeat, with the unchanged lines left out. An incarnation is the run's start time in nanoseconds
since the Unix epoch, so a restart gives a larger one:

```text
leader: node-1
timing drift: node-3
node: node-3
  incarnation: 1763747012882043911
  held memory: total=0 ingest=0 buffers=0 relays=0 waiting_for_room=0 deliveries=0 emitters=0 generators=0 state=0 sessions=0 runs=0 guests=0 branches=0
  memory room: 4294967296 limited by data
  capabilities: awaiting this incarnation; retained node-3#1763746870315562047
  raft-heartbeat-interval: 400ms, the leader's 250ms
  record: revision 41 (incarnation 1763746870315562047)
cluster-effective receive bounds: relay-batch-bytes=33554432 relay-decoded-bytes=33554432 bulk-chunk-bytes=65536 bulk-window-bytes=1048576
runtime-state-replica-count committed=2 revision=4
node=node-1 runtime-state-replica-count running=2 revision=4
node=node-2 runtime-state-replica-count running=2 revision=4
node=node-3 cluster parameters running=not installed
```

| Line | What it tells you |
| --- | --- |
| `timing drift: node-3` | The nodes whose Raft heartbeat, gossip interval or clock-skew tolerance differs from the leader's; `none` when none does, or `unknown, no leader record is published` |
| `held memory: total=0 ingest=0 buffers=0 relays=0 waiting_for_room=0 deliveries=0 emitters=0 generators=0 state=0 sessions=0 runs=0 guests=0 branches=0` | What the node's graphs hold, in bytes, read from the node when the command asked it: the total, with every buffer that batches share counted once, and what the holders of each kind hold now. A batch that two kinds hold counts in both lines, so the lines need not add up to the total. `held memory: not available: <reason>` when the node did not answer. The same figures are `nervix_held_memory_bytes` and `nervix_held_memory_by_holder_bytes` |
| `memory room: 4294967296 limited by data` | How much more memory the node can take now, in bytes, and what limits it: `data`, `available RAM` or a control group by its path. `(incomplete)` follows when another limit could not be read. The lines beneath it say when and by which run the figures were read, what each limit leaves and which figures are missing, as [How Much Room A Server Has](#how-much-room-a-server-has) explains. `memory room: not available: <reason>` when the node gave no reading |
| `capabilities: committed node-3#1763747012882043911 node-cpu-count=8 memory-bytes=8589934592 database-volume-bytes=107374182400 execution-data-path-permits=8 execution-password-permits=1 execution-control-permits=1` | The claim committed for the node's current run: its CPU count, memory, database volume and CPU semaphore permits, followed on the same line by its receive bounds, engine, connector host and runtime capabilities, its shutdown timeout and task grace period, listener bounds and operational capabilities. The lines after it give its interconnect, membership, DNS, database and consensus capacities |
| `capabilities: awaiting this incarnation; retained node-3#1763746870315562047` | The node has restarted and its new claim has not committed yet; the retained claim is its previous run's |
| `capabilities: awaiting committed claim` | The node has no committed claim at all, as when it joins for the first time |
| `raft-heartbeat-interval: 400ms, the leader's 250ms` | One prerequisite line per prerequisite, a timing that differs from the leader's marked with both values; `prerequisites: not published` when the node publishes none |
| `interconnect liveness: ping-interval=5s ping-timeout=2s 500ms probe-timeout=1s` | The ping and probe budgets the node derives from the `NODE_UNAVAILABILITY_TIMEOUT` it has installed |
| `record: revision 41 (incarnation 1763746870315562047)` | The node's committed record, with its detected properties and tags after it; `record: not announced` before the first one |
| `physical memory:` | The server's RAM as `host`, then each GPU by its identifier, each with its total size in bytes, as the node's record holds them |
| `node: node-3 (departed)` | A member that is no longer live. Its last claim and record stay until `DROP NODE` removes them |
| `cluster-effective receive bounds:` | The smallest of each receive bound among live nodes whose committed claim is for their current run; `awaiting committed live claims` until one is |
| `adopted peer receive bounds: node=node-2 incarnation=1763745911204836625` | The receive bounds the answering node's connections use for each peer. A peer's claim is adopted when its record commits. A new connection target receives the last committed claim at creation |
| `runtime-state-replica-count committed=2 revision=4` | The committed value of each parameter and the revision that committed it |
| `node=node-3 runtime-state-replica-count running=2 revision=4` | The value each live node has installed and its revision; `node=node-3 cluster parameters running=not installed` while a node has installed none |
| `local execution capacity:` | The answering node's own blocking threads and semaphore permits, memory pools and operation limits, such as `blocking execution: threads=512 connector_permits=256 data_path_permits=8 password_permits=1 control_permits=1` |

Byte values print as byte counts: `memory-bytes=8589934592` is 8 GiB, and a byte parameter reads
like `udf-code-bytes committed=65536B revision=4`. The consensus-floor prerequisite lines print in
binary units instead, as `largest command: 1MiB` and `largest management event: 68KiB`. `SHOW CLUSTER STATUS` repeats the parameter
lines under `[cluster parameters]`, and reports the answering node's `node.initialization`,
`initializing` until its initialization completes and then `ready`. A node's `/readyz`, on its
observability listener, answers 200 only once its initialization has completed with the committed
record installed, it has loaded the committed graphs and it knows a leader.

Before you restart the next node, check that the restarted node's capability line reads `committed`
for its new incarnation, that every node's parameter lines show the committed revision, that its
`/readyz` answers 200, and that `timing drift` names only the nodes whose timings you are moving.
The `nervix_cluster_timing_drift_nodes` metric counts the nodes whose timings differ from the
leader's.
