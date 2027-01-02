# Planning Memory For A Graph

A graph declares how large its parts may grow. `MAX BRANCHES` limits the branches, `MAX BATCH SIZE`
a buffer and `MAX MEMORY` a guest. Before the graph runs, Nervix multiplies these limits and gets the
most each graph node can hold on each server. It uses the figure to choose servers for new work, shows
how it was calculated, and warns when a server has less room than that.

Take a deduplicator with one branch for each tenant:

```plexus
CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2000 EVICT LRU;

CREATE DEDUPLICATOR first_seen
  FROM notifications
  DEDUPLICATE ON SCHEMA notification_key INHERIT id MAX TIME 10m
  PARAMETRIZED BY by_tenant
  TO first_notifications INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

Every branch gathers up to 1 MiB before it flushes, and 2,000 branches can live at once. Together they
can hold 2,000 MiB, and the keys they remember on top of that. On a server with 1 GiB of room `COMMIT`
succeeds and says so:

```text
warning: the memory planned for this change does not fit
  server node-1: planned at least 2001MiB, room 1GiB limited by data, short by at least 977MiB
    deduplicator first_seen: at least 2000MiB, the most it can hold
    relay first_notifications: 1MiB, the most it can hold
```

You can lower a limit, give the server more memory, or
[write down what a branch really needs](#write-down-what-you-expect).

A plan is a calculation. It allocates nothing for a branch that does not exist yet, it reserves
nothing, and no change is refused for its figure. What a node's graphs may really hold is limited by
[Data](node-settings.md#execution-capabilities), whatever was planned.

## What Each Graph Node Can Hold

| Graph node | What it holds | Declared by |
| --- | --- | --- |
| Relay | The batches it keeps for each branch's consumers | `CAPACITY` batches of the largest `MAX BATCH SIZE` among the routes that write the relay |
| Relay with materialized state | The last row of each branch | Nothing |
| Ingestor | What each route gathers for a branch | The route's `MAX BATCH SIZE` |
| | What `ON QUIESCE BUFFER` keeps during a pause, once for each instance | `MAX SIZE` |
| Reingestor | What `COLLECT FOR` gathers from each input relay, all branches together | Its `MAX BATCH SIZE` |
| | What each route gathers for a branch: once for each input relay, and once more where their rows meet | The route's `MAX BATCH SIZE` |
| Processor | What `COLLECT FOR` gathers from each input relay for a branch | Its `MAX BATCH SIZE` |
| | The input of each branch that waits for [`REQUIRED WAIT`](processors.md#materialized-relay-state) state | One batch: `COLLECT FOR`'s `MAX BATCH SIZE` when present, otherwise the largest `MAX BATCH SIZE` written to the input relays |
| | What each route gathers for a branch | The route's `MAX BATCH SIZE` |
| Generator | What each route gathers for a branch | The route's `MAX BATCH SIZE` |
| Deduplicator | The keys each branch remembers | Nothing |
| Reorderer | The [ordering key](processors.md#reorderer) of each row a branch holds, once for all of its routes | Nothing |
| Correlator | The records of each branch that wait for their match | Nothing |
| Window processor | The open windows of each branch | `MAX STATE SIZE` |
| Inferencer | The state each branch carries | The tensors of its `STATE SCHEMA`, exactly |
| WASM processor | The input each branch's guest has not decided yet | Nothing |
| | The linear memory of each branch's guest | `MAX MEMORY` |
| | The tables of each branch's guest | `MAX TABLE ELEMENTS`, one pointer for each |
| | Two [saves](wasm-state.md#the-save) of each branch's guest: the newest, and the one being written | `MAX MEMORY` for each |
| Emitter | What `COLLECT FOR` gathers from each input relay, all branches together: once for each instance, or once for each partition an instance reads under `INSTANCES <n>` | Its `MAX BATCH SIZE` |
| | The batch it is about to publish, once for each instance | The emitter's `MAX BATCH SIZE` |
| | The rows its error arms read, once for each instance | The emitter's `MAX BATCH SIZE` |
| Error arms of a route or an emitter | What each `SEND TO` gathers for a branch of the relay it names | The `MAX BATCH SIZE` of the route or the emitter |
| Hash map | Its rows, on every server that runs the domain | Nothing |

A graph node that is `UNPARAMETRIZED` holds each of these once instead of once for each branch.

Four of these in more detail:

- `COLLECT FOR 100ms MAX BATCH SIZE 8MiB` on a relay with 2,000 branches is planned as 16,000 MiB for a
  junction and as 8 MiB for an emitter. A processor collects the input of every branch on its own, a
  reingestor and an emitter that of a whole relay.
- The rows of a reorderer wait for their turn in the route's buffer. They leave in order after
  `MAX TIME` or when the route flushes, whichever comes first, so the route's `MAX BATCH SIZE` limits
  them.
- Once a processor branch parks a batch for `REQUIRED WAIT`, it stops reading further input for that
  branch until its state arrives, so each branch holds at most one waiting batch. An emitter or a
  reingestor stops reading for the whole graph node instead, holding one batch across all branches.
- An emitter keeps rows for its error arms only when an arm reads more than `error` and the records it
  sends do not hold those rows already. That is so when it constructs its records, or reads
  materialized state.

### Where A Limit Is Missing

Nervix never invents a number. Where nothing limits what a graph node holds, its figure reads
`at least` and covers the rest, and the plan names what has no limit:

| The plan says | What gives it a limit |
| --- | --- |
| `no size limit, because FLUSH IMMEDIATE passes on batches of any size` | `FLUSH EACH <duration> MAX BATCH SIZE <bytes>` on that route |
| `no size limit, because COLLECT FOR has no MAX BATCH SIZE` | `MAX BATCH SIZE <bytes>` after `COLLECT FOR` |
| `no size limit, because it has no MAX STATE SIZE` | `MAX STATE SIZE <bytes>` on the window processor |
| `no size limit, because <graph node> can write batches of any size` | `MAX BATCH SIZE` on the route that writes the relay, which limits what the route's error arms send too. A window processor, a WASM processor, `ON CORRELATION TIMEOUT SEND TO` and the error arms a graph node writes before its routes have no such clause: they pass on what they have |
| `no size limit` | No clause limits it. Write a `MEMORY REQUEST` if you know what to expect |

### What The Figure Leaves Out

A figure covers what a graph node keeps from one batch to the next. Four things come on top.

**Work in motion:**

- The batch a graph node is working on, such as the 1,024 messages an ingestor reads before it routes
  them, and the batch an emitter or a reingestor holds while it waits for required materialized state.
- The rows that take a buffer past its size. A buffer flushes once it reaches its size, with the whole
  batch that filled it.
- Batches that wait because the relay they go to is full, and rows on their way to another server.
- Payloads an emitter has sent, until the destination answers. An emitter that asks about an
  unanswered write again, as [Snowflake's](emitters.md#lost-snowflake-answers) does, also keeps what
  its `VALUES` computed for that write.

**What stays a moment longer:**

- The rest of a batch while one of its rows waits. `MAX BATCH SIZE` counts the rows a buffer holds, and
  a row can keep the whole batch it [arrived in](state-inspection.md#resident-memory) until it leaves.
- What an ingestor, a reingestor or an error arm gathered for a branch that ended to make room for
  another one, until the flush.
- What a graph node's state has let go, such as a row that left a window, until the next saved copy of
  the state replaces the one that still holds it: one second by default, set by
  `--runtime-state-publication-interval`.
- The branches a partition holds [beyond its share](relay.md#the-branch-maximum) while keys move to
  another partition count.

**What another server keeps:**

- The rows a replica of a relay with materialized state holds. One replica is the
  [default](sizing.md#cost-of-the-default-replica).
- The rows a generator reads from a relay on another server, which its own server keeps a copy of.

**What a graph does not declare:**

- What a connector holds, such as the messages a Kafka consumer reads ahead or the series a Prometheus
  emitter exposes. Each entity's manual names those bounds, and
  [Sizing Knobs](capacity-planning.md#sizing-knobs) shows how to add them up. `DESCRIBE DOMAIN` says
  [what each buffer holds](#measured-empty-and-unknown) and which of them nobody measures.
- The [model an inferencer loads](capacity-planning.md#what-a-model-session-holds), and the working
  memory of its runs.
- What every live branch takes for itself, such as its tasks, channels and metrics, and the list of
  its branches that each partition of a parametrizer keeps. The `branches` line of a server's
  [held memory](metrics-and-observability.md#interconnection-metrics) shows both.
- The rows an Iceberg emitter stages, which are on the disk until its commit.

The figure can also be too high:

- Routes that pass on the same columns share them in memory. Each route is planned with all it can
  gather.
- Instances of one ingestor on the same server share what their error arms gather. Each instance is
  planned with all of it.
- A server can hold a guest's save to less than `MAX MEMORY` with `--runtime-wasm-guest-buffer-bytes`,
  which the graph does not know.

## How Many Branches One Unit Serves

Nervix plans each [execution unit](placement.md#execution-units-and-hop-classes) on its own, because
each has a server of its own.

| Unit | The branches it is planned for |
| --- | --- |
| A partition of a relay, processor or generator | The partition's [share](relay.md#the-branch-maximum) of `MAX BRANCHES` |
| An ingestor or reingestor, and each instance of an ingestor with `INSTANCES <n>` | All of `MAX BRANCHES`: any of them can read a record of any branch |
| An ingestor's instance under `INSTANCES PER TRANSPORT PARTITION` and an inherited parametrizer | The share of the partition it reads |
| An emitter without `INSTANCES` | All of `MAX BRANCHES` |
| An emitter's instance under `INSTANCES PER PARTITION` | The share of its partition |
| An emitter's instance under `INSTANCES <n>` | The shares of the partitions dealt to it |

Take a deduplicator that is planned to hold 2 MiB for each branch. With
`PARTITIONS 2 MAX BRANCHES 2000` each partition serves 1,000 branches and is planned to hold 2,000 MiB,
4,000 MiB in all. With `PARTITIONS 4` each partition is planned to hold 1,000 MiB, still 4,000 MiB in
all. Where the partitions do not divide `MAX BRANCHES` evenly, the first ones serve one branch more.

What an emitter collects does not grow with the branches. Under `INSTANCES <n>` it grows with the
partitions, because an instance collects each partition it reads on its own. With `PARTITIONS 5`,
`INSTANCES 2` and `COLLECT FOR 1s MAX BATCH SIZE 1MiB`, the first instance reads three partitions and is
planned to collect 3 MiB, the second one reads two and is planned to collect 2 MiB.

While a parametrizer moves to another partition count, the partitions of the former count still run
and hold their branches. Each stays planned with the share it had.

An observed count can exceed `MAX BRANCHES`. Every partition then holds at least one branch, so the
parametrizer can hold more branches than it declares. The plan counts them and `COMMIT` warns:

```text
warning: parametrizer by_tenant has 5 partitions but MAX BRANCHES 3; each partition holds at least one branch, so it can hold 5
```

## Write Down What You Expect

A maximum is the worst case: every branch alive and every buffer full. `MEMORY REQUEST` says what one
running copy of a graph node normally uses. Nervix then plans with that number instead:

```plexus
CREATE DEDUPLICATOR first_seen
  FROM notifications
  DEDUPLICATE ON SCHEMA notification_key INHERIT id MAX TIME 10m
  PARAMETRIZED BY by_tenant
  MEMORY REQUEST 256KiB
  TO first_notifications INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

2,000 branches of 256 KiB make 500 MiB. The maximum stays visible beside it.

| Graph node | One running copy |
| --- | --- |
| Relay, processor, generator | One branch, or the whole graph node when it is `UNPARAMETRIZED` |
| Ingestor, reingestor | One branch of each parametrizer its routes lead to, and one more for its `UNPARAMETRIZED` routes |
| Emitter | One instance |

The clause is the last one of the graph node itself: it stands right before the node's own error arms
and its first `TO`. A relay writes it after `CAPACITY` and `WITH MATERIALIZED STATE`, and before
`LABELS`. The size must be greater than zero.

An inferencer takes no `MEMORY REQUEST`, and neither does a hash map. Both are planned with what they
can hold.

`ALTER` changes only what is planned. Nothing pauses, flushes, moves or restarts for it:

```plexus
ALTER DEDUPLICATOR first_seen SET MEMORY REQUEST 512KiB;
ALTER DEDUPLICATOR first_seen DROP MEMORY REQUEST;
```

## How A Server Is Chosen

When a change adds units, Nervix asks every live server for its
[room](sizing.md#how-much-room-a-server-has) and keeps account of what the change puts on each one as
it places the units. The room is what a server has now, so graphs that already run count by what they
hold and not by what they were planned to hold. A unit whose server was lost takes none of that room:
[failover](control-plane.md#planned-ownership-handoffs-and-failover) finds it the next one, and not
the change.

For each new unit, or each group of units that a rule keeps together, Nervix ranks the servers by the
first of these that tells them apart:

1. [node rules](placement.md#node-rules): only the nodes they admit take part, and the preferred ones come first;
2. the [placement policies](placement.md#choosing-a-policy);
3. **whether the `MEMORY REQUEST` of the units fits**, for units whose graph node writes one;
4. where the graph nodes they read from run;
5. how many units the server already runs for its CPUs and memory;
6. **whether everything planned for the units fits**, and by how little it is short where it fits nowhere;
7. taking turns, and the server's name.

A `MEMORY REQUEST` is a real expectation, so it can move a graph node away from the one it reads. A
calculated maximum is a worst case that may never happen. It only decides between servers that are
otherwise equally good, because every record would cross the network for it. A graph node can therefore
get a warning although another server has the room, and the warning then names that server.

A server that gives no reading ranks below one that has the room and above one that lacks it.

Memory never moves a unit that runs. A unit also keeps to the server that a preview named for it: when
a change makes a unit take over the work of another one, the servers' room has no say in where it goes,
because the [preview](transaction-quiescence.md#coherent-preview-and-guarded-commit) promises that move
and readings change from one moment to the next.

A transaction accepts each statement without asking the servers. `DESCRIBE TRANSACTION` and `COMMIT`
ask them, and place the new units by the answers. A statement about a resource or a state reset splits a
transaction into steps, and a later step can meet what an earlier one placed. Here the rule comes after
the graph node it is about:

```plexus
BEGIN;
CREATE JUNCTION forward FROM incoming UNPARAMETRIZED MEMORY REQUEST 2GiB
  TO sent INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1KiB;
CREATE RESOURCE notes;
CREATE PLACEMENT together FROM incoming TO forward REQUIRE COLOCATION;
COMMIT;
```

By the room of the servers, `forward` could first go to another server than `incoming` and then have to
move back. Where the room would change what a later step does, or make it fail, Nervix places the whole
transaction as its statements were accepted. `COMMIT` then warns about the server that lacks the room.

## When Nervix Warns

`COMMIT`, and every statement that changes a graph on its own, warns when the servers lack the room for
what the change adds. The change succeeds either way.

A change adds a unit to a server when the unit is new, comes from another server, or is planned to hold
more than before. A unit that [waited for a server](placement.md#node-rules) is new to the one it gets,
as when the change drops the node rule that no server satisfied. A unit that an unrelated change leaves
as it is never warns again. The figures of all units a server gains are added up and compared with its
room, so ten small graph nodes that fit one by one can be short together. An HTTP endpoint, WebSocket
endpoint or Syslog ingestor and a hash map run on every live server, and each server is checked for
them.

Each line under a server names a graph node, its figure and where the figure comes from:

```text
warning: the memory planned for this change does not fit
  server node-1: planned 4000MiB, room 1012MiB limited by data, short by 2988MiB
    deduplicator first_seen, 2 units: 4000MiB, by its MEMORY REQUEST; node-2 has room for it
```

Another server is named when its node rules admit the units and it has room for them, and for every unit
a rule keeps with them, beside what the change already puts there.

The figures are cautious in three ways:

- A graph node whose figure rises counts with all of its new figure, because a server's reading does
  not tell what one graph node holds. The shortfall can be too large by what it holds already.
- A graph node that the change drops or replaces still holds its memory when the server is asked.
- Where a figure reads `at least`, the shortfall does too. When what is known already fits, there is no
  warning. The plan still says what has no limit.

A server whose room is not known gives no warning. `DESCRIBE TRANSACTION` shows it with the reason.

The warnings are part of the typed reply of the command, and every
[client library](client-libraries.md) reads them as values. [`RESTORE`](backup-and-restore.md) and its
dry run warn for each domain they restore.

## Before The Partitions Are Known

Under `PARTITIONS INHERITED` the partition count comes from the topic an ingestor reads. Until the
broker reports it, the total is known and the figure of each partition is not. Take an ingestor with
`MEMORY REQUEST 2MiB` under `MAX BRANCHES 3000`:

```text
warning: an input has not reported its partitions yet, so what each partition is planned to hold is pending
  ingestor orders: 6000MiB in all, by its MEMORY REQUEST
```

What a graph node holds once for each partition, such as the batches of a relay or the input an emitter
with several instances collects, has no total before that. Its figure counts one partition and reads
`at least`.

A graph node without any limit has no total to show and reads `nothing limits what it can hold`. One
that holds nothing yet, such as a relay nobody writes to, is left out.

The change is committed. When the broker reports three partitions, Nervix plans three units of
2,000 MiB each and places them by the room the servers have then, on the same committed revision.
Nobody waits for a reply at that moment, so a shortfall goes to the log of the server that placed the
units, and `DESCRIBE DOMAIN` shows the figures.

The units wait only for a server their [node rules](placement.md#node-rules) admit. When no live server
satisfies them, a running domain takes up the reported partitions once one does, without another
`COMMIT`. Until then `DESCRIBE DOMAIN` still shows the partitions as not known, and names the rule the
graph node waits for:

```text
units waiting for node rules: ingestor orders (eu_only)
```

## Read The Plan

`DESCRIBE TRANSACTION` shows what an open transaction adds or changes, before you commit it. After its
summary it lists each graph node with its figure, every sum behind it, the servers, and what is planned
for each server beside its room:

```text
memory plan:
  deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
    the most it can hold: at least 2000MiB
    for each branch of by_tenant, remembered keys: no size limit
    for each branch of by_tenant, output to first_notifications: 1MiB
    partitions 0-1: 1000 branches of by_tenant each, planned 2000MiB each, on node-1 (2)
  server node-1: planned 4000MiB, room 1012MiB limited by data, short by 2988MiB
```

A line's amount covers everything the line names. `for each branch of by_tenant, 2 saves of guest
state: 128MiB` is two saves of 64 MiB each, and a partition that serves 1,000 branches is planned for
1,000 times that.

When a server is short and another one has the room for a graph node, the node's last line names both:
`node-2 has the room for it that node-1 lacks`.

A figure that would be longer than six digits has two decimals, as in `room 1023.98MiB`. It is rounded
to the cautious side: what is planned, held or missing up, the room and every `at least` down.
`FORMAT JSON`, the client libraries and the metrics give exact bytes. JSON shows the figures for each
step of the transaction. The web console's
[transaction inspector](client-tools-web-console.md#inspecting-a-transaction) lists them beside the
graph. Reading the servers' memory is no part of the preview's identity, so two inspections of one
transaction can show another room, and another server for a new unit.

`DESCRIBE DOMAIN` shows the plan of the whole graph:

```text
memory plan:
  deduplicator first_seen: planned 4000MiB, by MEMORY REQUEST 2MiB for each branch of by_tenant
    …
  relay first_notifications: planned 2MiB, the most it can hold
    …
  server node-1: planned 4002MiB
```

Below the plan it shows under `memory now:` [what the graph holds](#read-what-a-graph-holds). The two
halves answer different questions and are never added up. The plan follows from the statements alone, so a
stopped domain has the same plan as a running one.

Each server exports the plan of the units it runs to Prometheus:

| Metric | What it shows |
| --- | --- |
| `nervix_graph_node_memory_request_bytes` | The `MEMORY REQUEST` of one running copy, without a sample where none is written |
| `nervix_graph_node_planned_branches` | The branches of a parametrizer each unit is planned for |
| `nervix_graph_node_planned_memory_bytes` | What is planned for each unit, with `basis="request"` or `basis="maximum"` |
| `nervix_graph_node_maximum_memory_bytes` | The most each unit can hold |
| `nervix_domain_memory_planned_bytes` | What is planned for all units of a domain on the server |

`coverage="partial"` marks a figure that reads `at least`. Compare
`nervix_domain_memory_planned_bytes`, summed over the domains of a server, with
`nervix_physical_memory_room_bytes`, and the planned branches with `nervix_branches`.
[Planned Memory](metrics-and-observability.md#planned-memory) lists the labels.

## Read What A Graph Holds

The second half of `DESCRIBE DOMAIN` says what the graph holds at this moment. You can ask any server: it
asks every live one and adds up what they answer.

Take a graph that reads orders from Pulsar. The relay `orders` keeps the newest order of each customer as
its materialized state. A window keeps every order of the hour and adds them up:

```text
memory now:
  live branches of by_customer: 2, MAX BRANCHES 20
  ingestor orders_in: holds at least 5136B; planned 20MiB
    PULSAR TOPIC receive_frame: not measured, 5253120 bytes per frame, connection count unavailable
    PULSAR TOPIC flow_permit_window: not measured, 1000 flow permits per topic-partition consumer, 2 topic-partition consumers
    PULSAR TOPIC receive_queue: not measured, 1000 messages per topic-partition consumer, 2 topic-partition consumers
  relay hourly: holds 0B; planned 20KiB
  relay orders: holds 1574.35KiB, 1570.02KiB of it shared; planned 20MiB
  window processor per_hour: holds 24.58MiB, 24.54MiB of it shared; planned 20MiB
    window state: the fullest of 2 copies takes 24.24MiB of MAX STATE SIZE 32MiB
  parametrizer by_customer: holds 480B
  server node-1: all domains hold 24.59MiB, room 4265.22MiB limited by available RAM
    this domain holds at least 24.58MiB in RAM
  its servers together hold at least 24.58MiB in RAM: 3 buffers not measured
```

**Request, limit and use.** Each graph node shows what it holds beside what is
[planned](#read-the-plan) for it. The window holds more than its 20 MiB, and that is allowed: a plan is for
choosing servers and limits nothing. What does limit a graph node has a line of its own, with what the
fullest running copy takes of it, because such a limit is for one copy: `MAX STATE SIZE` of a window, `MAX
MEMORY` and `MAX TABLE ELEMENTS` of a WASM guest, and the state an inferencer carries.

A window refuses a row that would take it past `MAX STATE SIZE`, so its line shows the figure it compares
with this limit. That can be several times what its rows hold. Here each customer's window keeps about
12 MiB of orders and counts 24.24 MiB. The window also [sets room aside](processors.md#window-processor)
for its sketches and to rebuild the rows after a restart or a move. And the columns of a row that came from
another server share one piece of memory, which counts for every column.

**Shared memory.** Graph nodes pass batches on without copying them. The window keeps the two orders that
the relay holds too, so their 1,570 KiB show in both lines. The domain counts them once: it holds 24.58 MiB,
not the sum of the two lines. Memory a graph node holds by reference reads as shared even when no other one
is left that holds it. A row keeps the whole batch it arrived in, so a few small rows can hold a large
batch.

### Measured, Empty And Unknown

A connector keeps data too, and its client library does not always say how much:

| The line | What it means |
| --- | --- |
| `SYSLOG LISTENER completed_frames: 3KiB` | Nervix counted the bytes in this buffer |
| `SYSLOG LISTENER completed_frames: 0B` | Nervix counted, and the buffer is empty |
| `PULSAR TOPIC receive_queue: not measured, 1000 messages per topic-partition consumer` | The driver exposes the queue's limit in messages. The subtotal stays partial because its bytes are unknown |

A limit of 1,000 messages says nothing about bytes, so it never changes a figure. A figure that misses
something reads `at least` instead: it is what Nervix counted, and what the graph really holds is that or
more. Everything the figure belongs to reads `at least` as well, up to the last line, which says how many
buffers and servers are missing. Drop `orders_in`, and the domain is exact again.

The owner determines how many copies of a buffer the graph can have. A Pulsar topic-partition
consumer has its own receive queue. Two consumers can each have a queue, even if they feed the
same graph node. A [database client pool](database-client-pools.md) belongs to a named client
on one server. Several emitters using that client borrow from the same pool. The emitters of a
BigQuery client that [signs in as a service account](emitters.md#signing-in-to-bigquery) share its
sign-in in the same way, and a report counts that as one client pool too. A frame size limit
applies to each frame, and a pool connection limit applies to the connections in the pool.
MongoDB applies its pool ceiling separately to each database server. The live count of those
internal pools is unavailable. The connector's own `DESCRIBE INGESTOR` or `DESCRIBE EMITTER` output
also shows the accounting state, declared limits and observed owner count.

[Connector Capabilities](connector-capabilities.md) lists every buffer of every connector and says whether
it is measured.

### Several Servers

A graph node that runs on several servers has a line for each of them. Every server counts its own memory,
so a batch that was sent on to another server counts there as well while both have it.

A relay with materialized state also has a line for each server that keeps a replica, because a replica
keeps the rows in memory too. That line shows no plan: the plan [leaves replicas
out](#what-the-figure-leaves-out).

When a server that the graph needs does not answer, its rows say so, the ones for replicas included, and no
earlier figure takes their place. Here the orders come in over HTTP on every live server, and the window
`per_hour` runs on `node-1`. The window `per_day` belongs to `node-2`, which is away. The relays are left
out:

```text
  ingestor intake: holds 5136B; planned at least 2MiB
    on node-1: 5136B; planned at least 1MiB
    on node-3: 0B; planned at least 1MiB
  window processor per_day: not known; planned 20MiB
  window processor per_hour: holds 12.05MiB, 12.02MiB of it shared; planned 20MiB
    window state: the fullest of 2 copies takes 12.03MiB of MAX STATE SIZE 32MiB
  server node-1: all domains hold 12.06MiB, room 4621.85MiB limited by available RAM
    this domain holds 12.06MiB in RAM
  server node-2: not known: the node is not live
  server node-3: all domains hold 0B, room 4620.71MiB limited by available RAM
    this domain holds 0B in RAM
  its servers together hold at least 12.05MiB in RAM: 1 server not known
```

Once the server is back, the next `DESCRIBE DOMAIN` is complete again. The live branches work the same way:
the servers that run the partitions count them, and the count reads `at least` and names the partitions
nobody counted.

### What Counts For Whom

| Memory | Counts for |
| --- | --- |
| The batches a graph node keeps, its state, and what it reserves while it decodes, computes, encodes or sends | That graph node |
| Saving the state of a graph node, and reading it back as the graph node starts | That graph node |
| The rows of a relay with [materialized state](relay.md#materialized-state) that a replica keeps | That relay, on the replica's server |
| What an [HTTP or WebSocket endpoint](ingestors.md#http-endpoint-and-websockets-endpoint) receives, from its first byte | The first ingestor of its route. An open WebSocket stays with the ingestor that was the first when it connected |
| What a client producer sends, and what a client consumer has yet to settle | The ingestor or the emitter the client uses, on its own server and on the one the client is connected to |
| A loaded model | Every inferencer that runs it, as shared memory, and the domain once |
| The rows a session subscription holds back for its client | The domain |
| A batch on its way to another server, until its relay there takes it in | The server alone |
| Copies of state that servers exchange, for replicas, moves and a new partition count | The server alone |
| Backups, restores, uploads, compiling and inspection | The server alone |

`all domains hold` covers everything in the table, so it can be more than the domains add up to. While a
write to an external system is out, an emitter shows its payloads twice: the ones it keeps to send again,
and the copies it handed to its connector. A delivery to a client consumer that is connected to another
server counts on both servers.

What Nervix does not count at all is in none of the figures: the buffers that read `not measured`, the
rows a generator keeps ready from a relay on another server, the embedded database, and the memory of
connections, tasks and code. [Sizing A Node](sizing.md) says what to leave for them.

### In Prometheus And In Clients

Each server exports what it holds itself:

| Metric | What it shows |
| --- | --- |
| `nervix_domain_memory_measured_bytes` | What a domain holds on the server |
| `nervix_graph_node_measured_memory_bytes` | What each unit holds |
| `nervix_graph_node_shared_memory_bytes` | The part of it that the unit holds by reference |
| `nervix_graph_node_memory_limit_bytes` | A limit of one running copy |
| `nervix_graph_node_memory_limit_used_bytes` | What the fullest running copy takes of it |
| `nervix_ingestor_buffer_measurement_state`, `nervix_emitter_buffer_measurement_state` | How each connector buffer's bytes are accounted for |
| `nervix_ingestor_buffer_measured_bytes`, `nervix_emitter_buffer_measured_bytes` | What a measured buffer holds |
| `nervix_ingestor_buffer_limit`, `nervix_emitter_buffer_limit` | Each available configured limit with its `unit` and `scope` labels |
| `nervix_ingestor_buffer_owners`, `nervix_emitter_buffer_owners` | The observed owner count of an independent buffer on this server |
| `nervix_connector_pool_limit`, `nervix_connector_pool_owners` | A named client pool's configured connection limit and observed owner count, once per server |

`coverage="partial"` marks a figure that reads `at least`. An unknown buffer has no sample of its bytes,
and a measured one that is empty has a zero. Add the servers up in your query, and compare
`nervix_domain_memory_measured_bytes` with `nervix_domain_memory_planned_bytes`. [Measured Memory Of A
Graph](metrics-and-observability.md#measured-memory-of-a-graph) lists the labels.

Client libraries return the same report with exact bytes, so a program never reads the text:
[Rust](client-library.md#read-a-domains-memory), [Python](client-library-python.md#read-a-domains-memory),
[Ruby](client-library-ruby.md#read-a-domains-memory), [the JVM](client-library-jvm.md#read-a-domains-memory)
and [C and C++](client-library-c.md#read-a-domains-memory).

## How It Works

One calculation serves everyone who shows or uses a figure:

| Module | What it owns |
| --- | --- |
| `crates/models/src/memory_plan.rs` | The plan of a graph node: what it holds, its units, and every sum. The assessment of a change and the warnings that follow from it |
| `crates/models/src/memory_request.rs` | The clause and its alteration |
| `src/registry/memory_planning.rs` | Which clause of which Model limits what, and how many branches a unit serves |
| `src/registry/memory_fit.rs` | What a change adds to each server so far, and how well a server suits the next units |
| `src/registry/standing_units.rs` | Which units stay where they run, and which ones failover will place |
| `src/registry/memory_assessment.rs` | What a planned change adds to each server, and which other server has the room |
| `src/application/schedule_planning.rs` | Asking the servers for their room when a change is planned |
| `src/application/transaction.rs` | When a transaction asks for that room, and when it is placed without it |
| `crates/models/src/memory_plan/text.rs` | The words of a plan, which the commands and the web console print alike |
| `crates/models/src/domain_memory.rs` | The report on a domain: the plan, the live branches and what each server holds, with every sum and every `at least` that follows from them |
| `crates/models/src/domain_memory/text.rs` | The words of what a graph holds |
| `src/memory_accounts.rs` | One account for each unit, for each measured buffer of its connector and for what a domain's graph nodes hold together |
| `src/runtime/domain_holdings.rs` | Which account a holder counts in, and one reading of every unit of a domain on this server |
| `crates/interconnect/src/domain_memory.rs` | The question one server asks another about a domain |
| `src/application/domain_memory.rs` | Asking the servers, and putting the plan, the live branches and what each server holds into one report |
| `src/application/memory_report.rs` | The text of the warnings and of `DESCRIBE DOMAIN` |
| `src/metrics/measured_memory.rs` | What a scrape shows of it |

These rules hold:

- **The calculation is pure.** It reads Models, partition layouts and partition epochs. It takes no
  reading and no time. Its size follows the graph and the units, never the branches: neighbouring units
  that serve equally many branches are one entry, so a graph under `MAX BRANCHES 1000000` costs as much
  to plan as one under `MAX BRANCHES 1`.
- **Sums are never stored.** A plan carries the limits, the branches and the servers. Every total is
  derived from them where it is read, on a client too, so a total cannot contradict its parts.
- **Every kind is decided.** Each Model kind is taken apart field by field. A clause added to a Model
  does not compile until somebody decides whether it limits memory. In the same change it gets its line
  in the tables above and its case in the calculation's tests.
- **Arithmetic is checked.** A sum beyond 64 bits reads `at least` the largest number instead of
  wrapping around.
- **Readings stay outside the preview.** The planning basis of a transaction covers what is committed.
  The servers' memory is not part of it, or a preview would be stale the moment memory moves. Whatever
  the preview promises, such as where a running unit moves, is therefore decided without a reading.
  When several steps of a transaction work on the schedule, the transaction is planned with the readings
  and without them. The plan with the readings is taken only if both report the same.
- **The admitted plan is final.** The assessment `COMMIT` made is stored with the transaction. A leader
  that takes over, or a client that asks again, gives the same warnings and asks no server again.
- **What is held is counted where memory is taken and given back.** A graph node takes its account once, as
  it starts, and counts through it from then on. A report reads the counts and keeps none. An account lasts
  as long as something counts in it, so what a unit left behind on a server stays visible until it is gone.
- **A gap is never a zero.** A buffer nobody measures and a server that gave no answer are values of their
  own in the report, on the wire and in every client library. Each sum they belong to is derived as `at
  least`.
- **Nothing waits for a slow server on a timer.** A reading ends with the server's answer, or when the
  interconnect gives up on the server. The server then counts as one whose room is not known.
