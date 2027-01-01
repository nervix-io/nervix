# Partitioned Branches

A parametrizer divides its keys among partitions, and the partition is the unit of scale in
Nervix. Every graph node the parametrizer divides runs one execution unit per partition. Each unit
has its own owner node, its own replicas, its own state and its own failover, and the scheduler
spreads the units over the cluster, so the work of one parametrizer does not funnel through one
cluster node.

A key belongs to one partition, and to the same partition in every graph node of its
parametrizer. A record therefore keeps its partition from the entry point that computes its key to
the reingestor or emitter where its branch ends. Only a reingestor route moves a record out of its
partition: it computes a key for another parametrizer, and so a partition of that parametrizer, or
sends the record on unparametrized.

[Parametrization](parametrization.md) defines parametrizers, branches and keys, and
[Branch-Owned Runtime](branch-owned-runtime.md) makes the parametrizer partition the one place that
decides when a branch lives. This chapter owns how keys are divided into partitions and how the
partitions run:

- the three partition declarations and the partition seed;
- execution units and the schedule of each unit;
- inheritance of Kafka and Pulsar transport partitions, and why no other transport can be
  inherited;
- ingestor and emitter instances, record keys and destination partitions;
- how placement rules apply across units;
- partition epochs, key catalogs and claims; and
- the failures, guarantees, limits and observability that follow from them.

The chapters it links to keep their own contracts. [Relay Partitions](relay.md#relay-partitions)
owns relay buffers, the branch maximum and the commands that change a count,
[Placement Policies](placement.md) owns placement statements, [Ingestors](ingestors.md#instancing)
and [Emitters](emitters.md#emitter-instances) own each entity's clauses, and
[Data-Plane Concurrency](data-plane-concurrency.md#partition-transitions-and-key-claims) owns how
claims publish, wait and recover.

## Terms

- A **partition** is one of the parts a parametrizer divides its keys into, numbered from `0`.
  Unqualified, *partition* always means a parametrizer partition, in the product, in Plexus and in
  this book.
- A **transport partition** is a partition the external system keeps itself and Nervix observes: a
  Kafka topic partition or a Pulsar partition topic. The ingestor clause
  `INSTANCES PER TRANSPORT PARTITION` names it, and `DESCRIBE PARAMETRIZER` counts transport
  partitions as `external partitions`.
- A **shard** is an external system's unit that is not a transport partition, such as one of
  several queues an operator splits records across, or one server of a sharded database. Nervix
  observes no shard and never follows one.
- An **execution unit** is one independently placed execution of a graph node: its single unit,
  one of its partitions or one of its instances.
- An **instance** is an execution unit of an ingestor or an emitter that declares `INSTANCES`.

## Declaring Partitions

A parametrizer declares its partitions after `TTL` and before `MAX BRANCHES`, in one of three
forms:

```plexus
CREATE SCHEMA tenant_key (tenant STRING);
CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;
CREATE PARAMETRIZER by_topic SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 100 EVICT LRU;
CREATE PARAMETRIZER by_topic_group SCHEMA tenant_key TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 100 EVICT LRU;
```

| Declaration | What places a key in a partition | Partition count |
| --- | --- | --- |
| `PARTITIONS n` | Nervix, from the key's fields | `n` |
| `PARTITIONS INHERITED` | the Kafka or Pulsar producer, through the transport partition it wrote the record to | the observed number of transport partitions |
| `PARTITIONS n INHERITED` | the Kafka or Pulsar producer; transport partition `k` joins partition `k mod n` | `n` |

A count is a whole number from 1 through 65535. A declaration that writes no count has one
direct partition, and `SHOW CREATE PARAMETRIZER` omits `PARTITIONS 1`, so a graph that never
mentions partitions keeps the shape it always had.

The count belongs to the parametrizer, not to a relay or a processor. Every graph node the
parametrizer divides is partitioned the same way, so partition `p` of a relay lines up with
partition `p` of every processor that reads the relay and of every relay that processor writes.

`MAX BRANCHES` is the parametrizer's total across all its partitions, and each partition holds its
share of it. Every partition needs room for at least one branch, so a declared count above
`MAX BRANCHES` is refused before it is stored. [The Branch Maximum](relay.md#the-branch-maximum)
gives the shares, and [The Branch Maximum Of An Observed Count](#the-branch-maximum-of-an-observed-count)
covers an inherited count that outgrows `MAX BRANCHES`. `ALTER PARAMETRIZER … SET PARTITIONS`
changes the declaration; see [Repartitioning](#repartitioning).

### The Partition Seed

Every branch key has a fingerprint, a BLAKE3 digest of the key's canonical typed text that names
the branch in reports and inspection. It identifies the branch and neither encrypts nor
authenticates it. The first eight bytes of the digest, read as a little-endian integer, are the
key's **partition seed**. A direct parametrizer of `n` partitions places a key in partition
`seed mod n`, and a parametrizer of one partition places every key in its one unit.

The seed depends only on the key's field values. Every node, every producer and every release
therefore places a key in the same partition. A branch key keeps its seed when a batch travels to
another node, and a relay owner accepts a batch from another node only for a partition it owns, and
only when the key it decodes lands in that partition.

An inherited key takes its partition from the transport instead: the index of the transport
partition its producer wrote the record to takes the seed's place, so transport partition `k`
belongs to partition `k mod n`. The key's fingerprint still identifies its fields but does not
choose its partition. An inherited key also carries its **origin**, the transport partition and
the partition epoch that admitted it. Processor routes preserve the origin, and checkpoints,
backups and claims use it to find the key's state.

No route expression chooses a partition. A key's partition is decided where the key is computed,
from its fingerprint or from its transport partition.

## Execution Units

Every scheduled graph node is one or more execution units:

| Unit | Graph nodes that have it |
| --- | --- |
| `Single` | an unparametrized graph node; a graph node whose parametrizer has one partition; a reingestor; a `HASH MAP` lookup; an ingestor entity that cannot run instances; an emitter that declares no `INSTANCES` |
| `Partition(p)` | each partition of a relay, junction, deduplicator, reorderer, window processor, correlator, inferencer, WASM processor or generator whose parametrizer has several partitions, and of that parametrizer itself |
| `Instance(i)` | each instance of an instance-capable ingestor, which runs one instance when it writes no `INSTANCES`, and each instance of an emitter that declares `INSTANCES`, except an emitter `INSTANCES PER PARTITION` over one partition, which keeps its `Single` unit |

`HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT` and `SYSLOG LISTENER` ingestors are the exception: their
server listeners run on every live cluster node, independent of leadership and placement, and they
have no owner to place.

Each unit is scheduled on its own. For every unit of every graph node the committed schedule
records the primary owner, the cluster nodes that keep the unit's replicas, the unit's recorded
ownership transition and, for a WASM processor, the unit's own guest-state generations.
Runtime state is stored under a placement that names the domain, the graph node, the unit and the
branch key, so state replicas, handoffs, forced recovery, backup capture and restore staging all
work unit by unit. Failover or a drain of one unit moves that unit and its hard colocation group,
and leaves every other unit's owner, state and tasks in place.

The parametrizer has one unit per partition as well. That unit holds its partition's branch
registry, counts its share of `MAX BRANCHES` and decides creation, eviction and expiry for the
partition's keys, as [Parametrizer Partition Decisions](interconnect.md#parametrizer-partition-decisions)
describes. The scheduler places it after the relay and processor units, preferring the owners of
the same partition. The unit is internal: `SHOW CLUSTER STATUS` and the ordinary `DESCRIBE`
placement output omit it.

A graph node of an inherited parametrizer has no units until the leader has first observed the
transport partitions of the parametrizer's sources: the parametrizer awaits topology, and Nervix
never assumes a count of one.

`SHOW CLUSTER STATUS` prints one schedule line per unit and names the unit after the graph node,
`unit=partition:<p>` for a partition and `unit=instance:<i>` for an instance:

```text
- domain=payments kind=relay name=tenant_events unit=partition:2 owner=node-3 replicas=-
```

### Following A Key Through The Units

- An entry point, an ingestor or reingestor route, computes a record's key and resolves the key's
  partition once, when it binds the branch. It sends the branch's batches to the owner of that
  partition of the destination relay. A new key's first record waits at the entry point until the
  owner of the parametrizer partition has created the branch.
- A relay partition's owner delivers its batches to the units of the same partition of the graph
  nodes that read the relay. A consumer with one unit, such as a reingestor or an emitter without
  instances, receives every partition, and so does every session subscription of the relay.
- A processor or generator unit reads only its own partition. A materialized dependency reads a
  key's row from the owner of the key's partition, and a generator unit enumerates only the rows of
  its own partition.
- One key's records pass through one owner on each relay, which keeps their order. Records in
  different partitions have no order between them.

[Relay Partitions](relay.md#relay-partitions),
[Partitioned processing](processors.md#partitioned-processing) and [Data Plane](data-plane.md)
describe each side.

## Inherited Partitions

An inherited parametrizer follows the transport partition in which a Kafka or Pulsar producer wrote
each record, instead of the key's fingerprint. The key's fields still identify the branch; the
transport partition decides which unit serves it.

### Automatic And Grouped Inheritance

```plexus
CREATE SCHEMA tenant_key (tenant STRING);
CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 100 EVICT LRU;
```

`PARTITIONS INHERITED` follows the observed count. A topic with twelve partitions gives the
parametrizer twelve partitions, with transport partition `k` assigned to parametrizer partition
`k`. Until the leader has observed the topology, the parametrizer awaits topology and has no
scheduled units for its partitions. An observed unpartitioned Pulsar topic has one transport
partition, index zero.

```plexus
CREATE SCHEMA account_key (account STRING);
CREATE PARAMETRIZER by_account SCHEMA account_key TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 100 EVICT LRU;
```

`PARTITIONS n INHERITED` declares a fixed number of groups, from 1 through 65535. Transport
partition `k` belongs to group `k mod n`. With twelve transport partitions and four groups, group
zero reads transport partitions 0, 4 and 8, and group one reads 1, 5 and 9. Every producer of the
parametrizer uses the same committed grouping.

More groups than transport partitions are allowed, and are reported rather than refused. With
twelve transport partitions and sixteen groups, groups 12 through 15 are idle.
`DESCRIBE PARAMETRIZER` reports the resolved count, the external count and the idle groups. An
automatic count above 65535 cannot be installed; a declared grouping can fold a larger set into the
supported number of partitions. The largest native partition index must also fit the connectors'
signed 32-bit metadata.

### The Branch Maximum Of An Observed Count

`MAX BRANCHES` is the parametrizer's total across its partitions, and each partition holds its
share of it, as [The Branch Maximum](relay.md#the-branch-maximum) describes. A grouped declaration
writes its count, so `CREATE PARAMETRIZER` and `ALTER PARAMETRIZER` refuse a `MAX BRANCHES` below
it. An automatic count is observed only after the commit, and a topic can have, or grow to, more
partitions than `MAX BRANCHES`. Nothing is refused then, and reading never pauses: every partition
still holds one branch, so the parametrizer can hold one branch per partition, more than its
`MAX BRANCHES`. `DESCRIBE PARAMETRIZER` reports that effective maximum:

```text
max branches: 2
partition declaration: INHERITED
partitions: 4
external partitions: 4
idle partitions: none
partition shares: 1 in partitions 0-3
effective max branches: 4 (the transport's 4 partitions exceed max branches 2; each holds one branch)
```

The change that brings this about, such as an `ALTER PARAMETRIZER` that lowers the maximum, gets a
[warning](memory-planning.md#how-many-branches-one-unit-serves) in its reply. A count that exceeds the
maximum only once it is observed is written to the log of the leader that observed it, and
`DESCRIBE DOMAIN` shows it for as long as it holds.

`ALTER PARAMETRIZER ... SET MAX BRANCHES` raises the maximum, so the partitions share it again.
Until the count is first observed, `DESCRIBE PARAMETRIZER` reports the shares as awaiting topology.

### Producers And Key Identity

Only Kafka topic and Pulsar topic ingestors can construct keys for a parametrizer with inherited
partitions. Their immutable transport positions supply the transport partition, and the route's key
assignments construct the key fields. The registry refuses any other producer that would construct
such a key, a reingestor route included, because only a transport position can say which partition
the producer chose.

NATS, RabbitMQ, SQS, MQTT and Redis have no transport partitions. A layout that an operator splits
into several queues, subjects, topics or channels, publishing each key to one of them, is a
convention of the broker configuration or of the publishers, and Nervix cannot observe it: the
count could only be declared, growth and a key routed to two shards would go unnoticed, and a
change of the layout has no point at which a key's state could move safely. Kafka and Pulsar are
different, because their partition sets and the changes to them are facts of the transport, which
the leader observes and follows. Those transports therefore use Nervix partitioning only: declare
`PARTITIONS n` on the parametrizer and, where the entity accepts it, `INSTANCES <n>` on the
ingestor (see [Instancing](ingestors.md#instancing)).

Processor routes preserve the branch key and its inherited origin. A key's canonical field text and
fingerprint remain field-based across transport partitions.

Co-producing topics must have equal observed partition counts. They must also publish each key
consistently to its partition to preserve that key's source order. Nervix checks the observed
counts; it does not reconstruct an undeclared publisher's hash function. A count mismatch is always
reported as each ingestor's partition observation failure, suspends their intake and retains the
last committed layout and state until coherent observations are available. A suspended reader's
units run no reader, and each keeps the offsets and branch lifecycle it had when its readers
stopped. Once the counts agree, the topology is published from that kept state, so the readers
resume from their committed positions whichever topic grew first: an operator may grow
co-producing topics one after the other.

### Reader Placement

With Kafka `OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION`, instance `p` reads the transport
partitions assigned to parametrizer partition `p`. Its native offset originator belongs to that
instance. The reader, parametrizer partition and an emitter using `INSTANCES PER PARTITION` can
therefore execute together without an interconnect relay hop. Grouping changes retain each
transport partition's acknowledged next offset.

With Pulsar `INSTANCES PER TRANSPORT PARTITION`, of any subscription type, each instance consumes
its group's explicit partition topics. Empty groups remain idle and become active when a later
committed topology assigns them a topic. `metadata.partition` exposes the native partition index;
an unpartitioned topic's native value is `-1`, which inheritance maps to transport partition zero.

Kafka consumer groups and Pulsar `TYPE SHARED` with `INSTANCES n` keep their broker-managed reader
assignment. Records still inherit their native partition and travel to the owner of its
parametrizer partition when the reader runs elsewhere. A count of reader instances does not change
the inherited grouping. These readers admit only the committed external set. Kafka leaves an
unadmitted partition's offset unstored and pauses and rewinds that partition; Pulsar subscribes to
the committed child topics. Kafka confirms the exact unread starting offset in its consumer group
before retiring that reader, so a subsequent `START AT LATEST` join also resumes at the held record.
The next topology publication replaces the readers to admit newly observed partitions.

### Topology Changes And State

The leader observes the topics that feed the parametrizer and publishes the coherent external set,
grouping, reader layout and partition epoch together. Broker observations belong to the exact
configuration and leader tenure that requested them. A delayed result cannot replace a newer
configuration or a successor leader's decision. Publication changes the affected entities while the
rest of the domain continues running.

After Nervix accepts a transaction's plan, a topic update waits while the transaction still has a
step to commit in that domain. This also applies to a standalone statement, which uses a transaction
internally. Once the last step commits, the leader can observe and publish the new layout while the
servers _apply_ the committed change. The units the statement moved still activate with the state
they took during the [planned handoff](execution-plans.md#placement-resources-and-recovery). A
publication that rearranges a reader's units has its own handoff. If another handoff still holds
those units, the publication [fails](#a-publication-that-fails), and the leader publishes the
topology once the other handoff has let them go.

Before readers change, Nervix drains admitted work, including pending key claims, and transfers
committed offsets into the new reader layout. Intake resumes after the affected owners install the
new schedule. Kafka observation follows the leader's `control-plane-kafka-partition-watch-interval`
and Pulsar observation `connector-partition-topology-poll-interval`: the broker cannot announce a
topic's transport partitions, so its watcher asks on that cadence, and asks a broker that does not
answer again on the same cadence. A publication that failed is tried again on no cadence, as
[A Publication That Fails](#a-publication-that-fails) describes. The leader starts a topic's
watcher, and a node that stops leading stops its watchers, as the committed schedule or the
leadership announces it, with no cadence of their own. A watcher ends by itself only when one of
them changes or the node stops; a watcher that crashed is not started again.

The transfer is a planned ownership handoff of the reader's units. When a reader with
`INSTANCES PER TRANSPORT PARTITION` grows from twelve units to sixteen, each of the sixteen new
units receives its share of the committed offsets of all twelve old units. Nervix captures each old
unit once and prepares the new units at the same time, and each preparation reads its old units at
the same time. The transfer therefore takes about as long as its slowest chain of requests, not the
sum of every unit's requests. The whole transfer must finish within the entity gate deadline
(`ENTITY_GATE_DEADLINE`). If it does not, the publication [fails](#a-publication-that-fails).

Every source unit must supply the checkpoints its current schedule requires. An offset table
without any committed positions is a valid checkpoint. A unit suspended by a count mismatch
supplies the checkpoints it kept when its readers stopped: its branch lifecycle is the one a start
of the unit would restore, and a unit that kept none has no branches. If a required checkpoint
cannot be read from its source, the attempt fails and the previous layout stays in effect. Units in
the new layout install their prepared state before their readers start, including units that stay
on the same owner.

Growing a topic from twelve to sixteen partitions advances the parametrizer's epoch. An automatic
parametrizer then has sixteen partitions. A four-group parametrizer keeps four groups, and the new
transport partitions join their modulo groups. A source replacement also advances the epoch when
its count stays the same, because the new publisher may place a key differently.

When a key reappears, its new owner locates its retained state and claims it before processing the
waiting input. Inherited claims use the admitted origin and epoch, since a field fingerprint cannot
identify an unknown publisher's partition. Materialized reads likewise locate a retained row before
applying a default or treating it as absent. Checkpoints and backups retain the origin, so
restoring under a different group count uses it.

`ALTER PARAMETRIZER ... SET PARTITIONS INHERITED` and
`ALTER PARAMETRIZER ... SET PARTITIONS n INHERITED` select automatic or grouped inheritance. As with
a direct recount, an operator must let an ongoing key transition settle before changing the
declaration again. A key whose records show its new partition but never reach one of its processors
is [handed over without a record](relay.md#changing-the-partition-count), so it does not hold the
transition open. Topology observations can advance while idle keys remain retained; their holding
units remain scheduled until those keys are claimed or expire.

Backups capture the observed topology, current and retained partition epochs, holding units and
installed intake counts together with state. Restore installs that captured topology before
discovery, including when a broker is temporarily unavailable. This keeps retained keys and native
Kafka offsets addressable until a fresh observation is committed.

### A Publication That Fails

Every try to publish a topology pauses the readers it changes, on every node, until the new layout
is committed or the try has failed. After a failed try the readers continue on the previous layout.

A committed partition-count change can also fail while one server applies its local entity swap
(for example, when an emitter times out draining before its swap) and then be rolled back and
retried on that server. While a server's local swap can still fail, newly built partition owners
rest (`not_ready`), leave any previous transition's published holdings untouched, and start no
maintenance or branch claims, and replacement processor units and materialized relay state tasks do
not start until every fallible step of the swap has succeeded. As a result:

- No moving branch is claimed from another server and forgotten before the claimant server's swap
  commits, so a rollback and retry keeps every moving branch's lifetime and state intact.
- If a second topic growth fails on a server before an earlier growth's transition has retired,
  rolling back leaves the earlier transition's published holdings intact so lookups and records for
  new branches go on immediately instead of waiting for the failed growth to be applied again.
Another try is worth its pause only if it can end differently, so the leader keeps no retry timer.
How a try failed decides what starts the next one:

| What happened | What starts the next try |
| --- | --- |
| Something the publication depends on changed during the try or after it | The change, at once |
| Another commit in the domain overtook the try and changed nothing the publication depends on, such as an edit of a label | The next look at the topics |
| The new layout cannot be planned, or a node that hands units over or takes them over is unavailable. The leader finds this before it pauses a reader | A change |
| The try paused the readers and then failed: the drain or the transfer ran out of time, another handoff still held the units, or the commit was refused | A rehearsal that fits the deadline, or a change |
| The try after that rehearsal failed too | A change |

A publication depends on the partitions of the topics, the domain's schedule and what its graph
nodes execute, the cluster parameters, the nodes and their runs, which of those [run no
graph](./control-plane.md#a-node-that-runs-no-graph), and the leadership.

A _rehearsal_ goes through what the failed try waited for while every reader keeps running:

1. On each node, the graph nodes a try would pause finish the work they hold when they are asked. If
   another handoff still holds one of them, or one the node is to take over, the node first waits
   until that handoff lets it go.
2. The nodes then do what the transfer would ask of their disks, in the transfer's own order. They
   read the saved state of the units and write as often in a row as the transfer would, and have
   each write on stable storage before the next one. They keep nothing of what they write.

The leader measures how long each of the two parts takes across all nodes. The rehearsal fits when
each part ends within the entity gate deadline and the leader can commit. Otherwise it starts over.

For example, topic `orders` grows from twelve to sixteen partitions while the disk of one node is
slow from 10:00 to 11:00. The try at 10:00 runs out of its 30 seconds, and the readers continue with
twelve partitions. Until 11:00 every rehearsal takes longer than 30 seconds, and no reader is
paused. Once the disk is fast again, a rehearsal fits, and the next try publishes the sixteen
partitions.

On the leader, `DESCRIBE PARAMETRIZER` shows the committed layout. With `PARTITIONS INHERITED`
in this example, it reports `partitions: 12` and `external partitions: 12` with the same
`partition epoch` while publication waits. After the leader commits the new layout, both counts
show `16` and the epoch advances. With `PARTITIONS n INHERITED`, `partitions` stays at the declared
group count. Check `external partitions` and `partition epoch` to confirm that the new layout was
committed.

At most two tries therefore pause the readers for the same inputs, however long the failure lasts.
Only another commit in the domain that overtakes a try can add one. A try ends with the leadership
of the node that makes it, and the next leader starts with a first try of its own. Each failed try
is reported once, as `partition topology could not be published for domain '…'` with its cause, and
the leader's log names what the next try waits for. After the second one the new transport
partitions stay unread until something the publication depends on changes. An operator who has
repaired the cause can start the next try by setting another `ENTITY_GATE_DEADLINE`.

A reader can feed several inherited parametrizers, such as two of the same key with different
`TTL`s, and the leader watches its topics for each of them. When such a topic grows, each of these
watchers has the same units to hand over, so they take turns. One of them publishes, and the others
wait until it has ended and then find their topology published. If it fails, each of them makes
tries of its own, up to two for each parametrizer.

A rehearsal tests what can be tested without pausing a reader:

- It does not measure the network between the nodes, the closing of the gates, how fast a node takes
  in large state that another node owns today, or the work of dividing large state among new
  instances and merging it there. If one of these is the slow part, a rehearsal can fit too early,
  and the leader stops after the second failed try.
- The readers go on during a rehearsal, so a newer record can release an older one that a try would
  wait for in vain: one a correlator keeps until its partner arrives, or one a WASM guest keeps back
  when it is asked to flush. A rehearsal then fits although no try can succeed. For a correlator,
  set `ENTITY_GATE_DEADLINE` above its `MAX TIME`, which also starts the next try.
- It follows the records an ingestor read by their acknowledgements. Records read in `MODE NO ACK`
  have none, so it follows them through the relays, buffers and emitters that hold them, and it can
  miss a batch that a graph node has already taken from its relay. In every mode it misses a batch
  that an ingestor has read and is still taking in, which a try waits for.
- A copy that fails instead of being slow, such as one a node lacks the memory for, ends its part at
  once. The next try then fails for the same cause and reports it. A node whose disk refuses a read
  or a write [stops at once](./shutdown.md#local-database-failures), in a rehearsal as at any other
  time, and the loss of its run is a change.
- While a rehearsal runs, the graph nodes it asks deliver the rows they buffer early, for at most
  one deadline in each round, and each round reads the saved state again.
- A node whose health probes keep failing and recovering changes an input each time, and each change
  allows a try.
- A node that stopped answering counts as available until `NODE_UNAVAILABILITY_TIMEOUT` has passed
  and its loss is recorded. A try that needs it before then pauses the readers and fails.

## Instances

Ingestors and emitters are the edges of a parametrized subgraph, so a parametrizer never divides
them into partitions. They scale with instances instead, and each instance is an execution unit
with its own owner.

### Ingestor Instances

Each ingestor entity declares how it may run, and the
[instancing table](ingestors.md#instancing) lists the declarations:

- **Single.** Polling, connection, listener and client-producer entities accept no `INSTANCES`
  clause.
- **Instances.** `NATS SUBJECT`, `RABBITMQ QUEUE`, `SQS QUEUE` and `MQTT TOPIC` accept
  `INSTANCES <n>`. Their transports have no partitions, so the instances are competing readers of
  the same subject, queue or topic.
- **Per transport partition.** `KAFKA TOPIC` and `PULSAR TOPIC` accept `INSTANCES <n>` and also
  `INSTANCES PER TRANSPORT PARTITION`. Kafka requires `OFFSET BY DOMAIN` for it; Pulsar accepts it
  with every subscription type, and a fixed count above one only with `TYPE SHARED` or
  `KEY_SHARED`.

`INSTANCES <n>` schedules instances `0` through `n - 1` as independent units, and the scheduler
spreads them over the eligible nodes. Which instance reads a record depends on the transport, not
on the record's key, so a record travels to the owner of its key's partition wherever its reader
runs.

`INSTANCES PER TRANSPORT PARTITION` creates one instance per partition of the parametrizer its
routes construct keys for, and deals the transport partitions among them: transport partition `k`
is read by instance `k mod n`. Instance `p` is placed with partition `p` of every relay its routes
construct. Under an inherited parametrizer, instance `p` reads exactly the transport partitions of
partition `p`, so no record crosses a node on its way in. Under `PARTITIONS n`, a transport
partition still carries keys of every partition, and a record travels once to its key's partition.

### Emitter Instances

An emitter runs one instance unless it declares one of two forms:

- `INSTANCES <n>` runs `n` instances, and instance `i` serves the input partitions `p` with
  `p mod n = i`.
- `INSTANCES PER PARTITION` runs one instance per partition of the parametrizer its inputs share,
  and instance `p` serves partition `p`, placed with that partition of every input relay.

The inputs of an emitter with several instances share one parametrizer or are all unparametrized.
Each instance has its own buffer, `FLUSH` cadence, retry schedule, destination and confirmation
window, and a relay partition delivers its records only to the instance that serves it. One key
lives in one partition, so one instance publishes all of a key's records, in the order its relay
delivered them. An instance beyond the partition count serves no partition and runs nothing.
`CLIENT CONSUMER`, `ICEBERG TABLE` and `MQTT TOPIC` emitters run one instance and refuse the
clause. [Emitter instances](emitters.md#emitter-instances) gives the ordering exceptions,
placement and inspection.

### Record Keys And Destination Partitions

A Kafka or Pulsar emitter writes a record key only through `KEY <expression>`, which may read the
source's `branch.*` fields. No clause derives the record key from the branch key, because the
branch key's canonical text is not a wire contract. An omitted `KEY` writes a null key.

`PARTITION FROM BRANCH` sends the records of source partition `p` to transport partition `p mod P`
of the destination topic, where `P` is that topic's partition count. Together with an inherited
parametrizer and instances that follow the partitions, a record never crosses a node from the
broker it was read from to the broker it is written to:

```plexus
CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1000 EVICT LRU;
CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
CREATE KAFKA TOPIC INGESTOR reader
  FROM broker TOPIC 'events_in'
  OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
  MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
  ON QUIESCE SUSPEND DECODE USING event_codec
  TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
  FLUSH IMMEDIATE;
CREATE KAFKA TOPIC EMITTER writer
  FROM events
  INSTANCES PER PARTITION
  TO broker TOPIC 'events_out'
    MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
    ENCODE USING event_codec
    KEY branch.tenant
    PARTITION FROM BRANCH
  INHERIT ALL
  FLUSH IMMEDIATE;
```

Reader instance `p`, partition `p` of `events` and writer instance `p` run on one node, and the
records of transport partition `k` of `events_in` reach transport partition `k mod P` of
`events_out`. [Envelope clauses](emitters.md#envelope-clauses) gives the types `KEY` accepts and
the producer routing used without `PARTITION FROM BRANCH`.

## Placement Across Units

Placement rules name graph nodes, never partitions or instances, and apply to every unit alike.
Before a rule's policy applies to a hop between two graph nodes, Nervix classifies how the units of
the two sides correspond:

| Hop class | How the units correspond | Policies a rule may apply |
| --- | --- | --- |
| `identity` | Unit for unit: both sides single, two graph nodes of one parametrizer, an ingestor's `INSTANCES PER TRANSPORT PARTITION` instances and the relays it constructs, or an input relay and an emitter's `INSTANCES PER PARTITION` instances. | All four. |
| `fiber` | A declared mapping from a relay to an emitter: every partition to a single emitter, or partition `p` to instance `p mod n`. | All four, applied to each fiber. |
| `single↔many` | One side has one unit and the other several, with no declared mapping, such as a relay of several partitions that a reingestor reads. | `NEUTRAL` and `SUGGEST SEPARATION`. |
| `data-dependent` | The unit a record reaches depends on its data or on competing readers: an ingestor or reingestor writing a relay of several units, except the identity case above. | `NEUTRAL` only. |

A rule is validated hop by hop on the policy that wins rank resolution, and a refusal names the
hop and its class. Every change to the graph classifies every rule again against the candidate
graph, including changes to a partition count, to instancing, to parametrization and to routes, and
a change that would leave a rule inapplicable is refused.

The class depends on the declarations alone, never on a count Nervix observes. `PARTITIONS
INHERITED` counts as several partitions before the first observation and under every observed
count, one included, and `PARTITIONS n INHERITED` counts as its `n`. A relay of an inherited
parametrizer feeding a single emitter is therefore a fiber from the moment the rule is created, and
observing the transport partitions, or a change to their number, never makes a committed rule
inapplicable.

A route from a graph node's error arms to its error relay is no placement hop: no rule covers it
and no corridor runs through it, so a rule never places an error relay with the graph node whose
errors it receives. [Path-gated coverage](placement.md#understanding-path-gated-coverage) lists the
relationships placement follows.

A domain has no default placement. `CREATE PLACEMENT <name> DOMAIN WIDE <policy> [RANK <n>]` covers
every eligible hop, with the same rank precedence and the same hop validation as a corridor, so a
graph with a data-dependent hop needs a stronger `NEUTRAL` corridor on that hop before a broad
requirement can be created.

An identity requirement joins partition `p` only with its corresponding units, so each partition
index forms its own hard group and the groups spread independently. A fiber requirement joins every
unit that maps to the same recipient. `INSTANCES PER TRANSPORT PARTITION` and
`INSTANCES PER PARTITION` form those exact groups by themselves, with no rule. `RELOCATE` moves all
units of a graph node, or one exact unit with `PARTITION <p>` or `INSTANCE <i>`, always together
with its hard group. There is no per-branch placement: a key is placed by its partition.
[Placement Policies](placement.md#execution-units-and-hop-classes) owns the statements, coverage
and inspection.

## Repartitioning

A parametrizer's partitions can change while its domain runs. `ALTER PARAMETRIZER … SET PARTITIONS`
changes any declaration, and the leader publishes a new topology for an inherited parametrizer
when its sources' transport partitions grow or a source is replaced. Each change begins the
parametrizer's next **partition epoch**; `DESCRIBE PARAMETRIZER` reports `partition epoch: 1` until
the first change. Nothing pauses the domain: the change activates entity by entity, gating, draining
and force-flushing the parametrizer's relays, the graph nodes it divides and every graph node that
reads rows or materialized state from those relays or writes rows into them, through a route, an
error arm or a correlation timeout alike, while the rest of the domain keeps running. On a stopped
domain the epoch begins at the commit, and the next `START` builds the new partitions.

Keys then move one at a time, when they are needed:

- While keys placed under the previous count or an earlier retained layout may still lie outside
  their partition, the epoch keeps a **transition**. A unit an earlier count scheduled and the new
  one does not stays scheduled as a **holding unit**, which takes no input and needs no share of
  `MAX BRANCHES` once neither the current nor the previous count schedules it.
- Every unit that keeps state per key publishes its **key catalog**: the keys it holds that the
  current count places in another unit, the keys it claimed in the epoch, the claims it has in
  flight and the keys whose input waits in it. A key removed in memory stays discoverable until
  the holder stores that removal, because a crash could still restore its earlier copy. After
  that save it stays in the held count and the catalog, marked as awaiting replica removal rather
  than claimable, until the committed schedule's assigned replicas store the removal. A claimant
  that resumes on another server can then finish the confirmation without trying to take a copy
  the holder already removed. Claimants read catalogs page by page;
  `DESCRIBE PARAMETRIZER` and the leader read only their counts.
- A **claim** moves one key's state from the unit that holds it to the unit the current count places
  it in, the first time that unit receives one of the key's records. The record waits, and so do the
  key's later records, while the holder drains the key's pending work, checkpoints its state and
  releases it. The claimant installs the state and saves its own list of branches with the key in
  it. Then it runs the waiting records in arrival order. Until that save the holder's copy is the
  one a crash goes back to, and after it the claimant's is, so a server of either side that crashes
  and starts again loses nothing.
- In an ordinary claim, the holder keeps its copy until every replica of the claimant has the key
  too, which takes a second or two with the default settings and holds up no record. If an older
  record waits in the holder after a transport partition grew, the claimant asks once its own node
  stored the key so that record and the ones behind it can continue. Then the claimant tells the
  holder to **forget** the key. In an ordinary claim, this also protects the key when the claimant's
  server is lost for good right after the move. A graph node that has a key's state already keeps
  it as well when only the server of the key's parametrizer partition is lost: the partition takes
  the key over again from its former partition. An older record waiting at the holder can continue
  once that holder stores the removal locally. Settling the claim waits until the holder and its
  assigned replicas have stored it, so a promoted replica never resumes an outdated copy that
  nobody asks for any more. A settled forget offers the removal to processor and relay replicas
  promptly, even when the holder already removed the key locally; an older record's local-only
  forget starts a separate settlement request or waits for the regular snapshot. A parametrizer
  partition publishes its saved branch list. It answers the waiting record after that publication;
  the final forget runs one at a time in the background, so a holder replica that cannot confirm
  removal does not stop other keys from being claimed.
  A holder that is itself being moved to another node forgets no key until that move is over.
  If the claimant already has an outdated copy of the key, it first saves the removal of that copy
  on its own node, then installs the newer copy without waiting for its replica. The former holder
  still keeps the newer copy until the claimant's replicas can restore it.
  Release and forget can be repeated. A forget that comes late leaves a key that an older record
  has brought back to its former unit since.
- A server deletes the state of a key that it finds in no partition any more. So with `PARTITIONS n`
  the former partition waits before it forgets a key until every server that may keep its state has
  confirmed the new partition's table. A server out of reach has confirmed none. Only this last
  claim step waits: the key and its records go on in the new partition, and so do all other keys. The
  step is taken once the server is back, or once its units run on another server that knows where
  the key is. No time limit ends the wait. Nobody waits for a server that only brings records in,
  runs graph nodes without such state or keeps replicas.
- With inherited partitions the table-confirmation part of this last step waits only for servers
  within reach. The claim still waits for its claimant and holder replicas. Older records of a key
  can still be unread in the Kafka or Pulsar partition it came from, and its former partition takes
  them after its local removal is stored, when they
  begin a new branch there. Until then everything the same ingestor instance reads after them waits
  too, which is the whole topic with one instance, the default. So nobody waits there for a server
  out of reach. When that server is back, it can hear that the key left its former partition before
  it hears where the key went. It then [asks the partitions' owners](#guarantees-and-failures) and
  keeps the key's state until they have answered.
- After a topic grew, older records of a key can still arrive in its former partition while newer ones
  already go to another. Only a record read from a partition after the change — carrying the
  partition's current epoch — decides where the key's branch goes on; the first such record either
  partition reads keeps the branch or moves it. If it is a newer one, the branch moves with its state,
  and an older record begins a branch of its own in the former partition. That record waits there until
  the state has left (without waiting for replicas once the claimant's own node has stored it). If it
  is an older one, the branch and its state stay, and a newer record begins a branch of its own in the
  new partition. Output that a branch in the former partition sends on its own timer (such as a closing
  time window or a WASM guest timeout) carries the earlier epoch: it runs and counts as activity,
  leaves the key free to move to its new partition, never downgrades a newer stored origin, and does
  not keep the change open past expiry. So a deduplicator drops a repeated record in the partition that
  has the key's state and accepts it in the other one. [Records of one key in two
  partitions](data-plane-concurrency.md#records-of-one-key-in-two-partitions) gives the protocol.
- A backup that pauses the domain can be made at any moment of the change and does not wait for it.
  From the moment a node copies its state for the backup until the domain runs again, the node begins
  to take over only keys that a record needs, and leaves every key it takes over in its former unit
  as well. So [each key is in at least one
  copy](backup-and-restore-architecture.md#keys-that-move-during-the-cut). The change goes on at once
  when the domain runs again.
- A materialized relay's unit claims every row its catalog names as soon as it starts, since a row
  is read far more often than it is written.
- A generator unit pauses behind the gate of the materialized relay it samples during the count
  change — after every writer of that relay has drained — and flushes what its routes buffered
  before the swap. While a transition remains open, whenever a key leaves its former partition, that
  partition's generator unit flushes any rows it had already buffered for the key before removing
  the key's route buffers.
- A record that `REQUIRED WAIT` held in the old partition when its key moved is refused, and its
  source sends it again to the new partition.
- A key that never reappears expires one `TTL` after its last record was finished, and its state
  leaves the unit that holds it. A record that a unit still holds for such a key, as one that waits
  for required state, keeps the transition open until it is finished. An inherited key counts as
  pending until a record shows which partition its publisher now places it in, so an idle one lets
  the change finish when it expires. It expires no earlier than one `TTL` after the change reached
  its partition or that partition last started again, and not while other keys are still being
  claimed from there, since a record of it may be on its way to its new partition.
- An inherited key is found by its origin and epoch. Holding units stay scheduled across later
  topology changes (including a lingering unit such as the original single partition after a topic
  grows from 1 to 4 to 8 partitions), keep their existing keys without accepting new placements or
  requiring a branch-limit share, remain included in key lookup, branch-listing checks, state
  table reads and transition retirement, and a claim takes the newest copy of the key.
- When a topic grows a second time while a key is active in both its former and its new partition
  from the first growth, both copies carry the same partition epoch. Rather than waiting for one
  copy to expire, the lookup ranks same-epoch copies by their **standing** in that epoch —
  **claimed** ahead of **begun** ahead of **retained** — with the higher partition number as a
  final deterministic tie-breaker:
  - A copy that its unit **claimed** from another partition during that epoch outranks one that
    **begun** afresh in that epoch (the case where a newer record moved the branch after the first
    growth and an older record later began a fresh branch in the former partition).
  - A copy that **begun** afresh in that epoch outranks one that its unit **retained** in place from
    an earlier epoch (the case where an older record confirmed the former partition first and a
    newer record began a fresh branch in the new partition).
  In both cases the third partition continues immediately from the new-partitioning branch of the
  first growth, and the parametrizer partition, every processor and every materialized relay apply
  this same rule. The outdated copy (and any older copies in other units) stays in its holder until
  the third partition and its replicas hold the chosen copy, and is then forgotten in oldest-first
  order — unless an older record has already confirmed that copy in the new epoch, in which case
  the holder keeps it. No record is refused, lost or emitted again because of the other copy.
- When a topic grew, the external partition that a key has left can still hold older records of it.
  Such a record waits until the key's new partition has the branch. Then it begins a branch of its
  own in the former partition. See [Older Records Of A Moved
  Key](data-plane-concurrency.md#older-records-of-a-moved-key).

What moves with a key is its branch's lifetime, its deduplicator keys, its window, its WASM guest
state, the declared state of its inferencer and its materialized row. The records a correlator holds
never move: the change first waits until each of them has paired or timed out, so a key starts in
its new partition with none waiting. The parametrizer's own partitions hold the lifetimes, so every
count change begins a transition, even when no graph node keeps state per key.

A [reset of a WASM processor's state](wasm-state.md#coordinated-reset) can run while keys move. A reset
of every branch also covers a key that is on its way at that moment, and the key's waiting records run
after it ([Branches That Are Moving](wasm-state.md#branches-that-are-moving)).

Once no unit holds or claims a key outside its partition, the leader retires the transition: the
holding units end and `previous partitions` disappears from `DESCRIBE PARAMETRIZER`. Every partition
then works as it did before the change, and a new key is placed without asking any other. Until then
a further count change is refused, so a direct parametrizer's key has exactly one unit that may hold
it outside its partition. [Changing the partition count](relay.md#changing-the-partition-count)
shows the commands and the progress report, and
[Partition transitions and key claims](data-plane-concurrency.md#partition-transitions-and-key-claims)
gives the protocol and its bounds.

## Guarantees And Failures

- **One owner.** Each unit has one primary owner at a time, and each key has one partition at a
  time. During a repartition exactly one unit may hold a direct parametrizer's key outside its
  partition. An inherited key can lie in several, and a claim takes its newest copy. Its producer can
  also place the key in another partition while older records of it still wait. Both partitions then
  have a branch of the key, and exactly one of the two goes on with its state.
- **Order.** One key's records pass through one owner on each relay and one emitter instance, in
  order, with the publishing exceptions [Emitter instances](emitters.md#emitter-instances) lists.
  Records of different partitions have no order between them.
- **Planned moves.** A drain, a colocation consolidation, `RELOCATE`, a count change and a topology
  change drain admitted work before an owner changes, and lose nothing.
- **Restarts while keys move.** A server that restarts, moves a partition, or fails over inside an
  open partition transition brings back every key its partitions have taken over, and none whose
  deletion they have confirmed. For `PARTITIONS INHERITED`, any key that a partition (or a
  processor or materialized-relay unit) already claimed or confirmed in the current partition epoch
  stays settled there after the restart: it is not listed as pending in `DESCRIBE PARAMETRIZER`, and
  an older record arriving in the former partition starts its own branch instead of taking the key
  back. If the new partition restarts after storing a claimed key and before the former partition
  forgot its copy, its catalog read still finds and forgets the former copy. If the former partition
  restarts after giving a key away and before the forget arrives, it restores the branch as draining
  and given to that claimant so an older record or third partition cannot reclaim the moved
  lifetime. So the change still finishes once the remaining keys have moved.
- **A server out of reach while keys move.** A server that missed that a key moved still has the
  key's state when it comes back, and the key's new unit goes on with it. With `PARTITIONS n`, the
  key's former partition keeps the key until then, so the change stays open. `DESCRIBE PARAMETRIZER`
  counts the key as `held` in that partition and names the units that do not answer with their
  servers. The key neither expires in that time nor makes room for another one. With inherited
  partitions no key waits for the server. Under both counts, a server that hears that a key left its
  partition, but not which partition took it over, keeps what it holds of the key and asks the
  owners of the partitions. Once they answer, the key's new unit takes the state over as usual, or
  the server drops the state because the key has ended.
- **Owner loss.** Failover moves only the lost node's units, each with its hard group. Every other
  unit keeps its owner, state and tasks. A unit's replicated state, such as materialized rows,
  processor state and domain-owned Kafka offsets, continues from its replicas. The batches a relay
  held on the lost node and its relay metrics are not replicated and are lost with it; a source that
  acknowledges sends those records again. A key that has just moved in a repartition survives as
  well: the unit it left keeps its copy until every replica of the new one has the key. The unit's
  next owner goes on with the key from a replica, or takes it over from there once more. Without
  replicas a key is on one server, like everything else its unit keeps, and is lost with it. One
  kind of key stays exposed for a moment also with replicas: an inherited one of which its former
  partition still reads [older records](data-plane-concurrency.md#older-records-of-a-moved-key).
- **Disagreeing sources.** Co-producing topics whose counts disagree suspend their readers, which
  keep their offsets and lifecycles until the counts agree.
- **Failed publications.** A topology publication that fails leaves the readers running on the
  previous layout. For each parametrizer at most two tries pause them for the same inputs, however
  long the failure lasts. See [A Publication That Fails](#a-publication-that-fails).
- **Backup and restore.** A restore places each direct key in the partition its fingerprint selects
  under the restored count and begins the first partition epoch with no keys pending. An inherited
  parametrizer restores its captured topology and epochs, and each key's origin places its state.
  A quiesced backup holds every branch and its state, also while the count changes. See [Backup And
  Restore](backup-and-restore.md).

## Limits

- A partition count is 1 through 65535, declared or observed. `MAX BRANCHES` is at least a declared
  count; an observed count above it holds one branch per partition.
- `INSTANCES <n>` is a positive 64-bit count, refused before placement when its units cannot be
  addressed on the target.
- Idle groups of `PARTITIONS n INHERITED` and instances beyond the partition count are reported and
  run nothing.
- `ALTER PARAMETRIZER … SET PARTITIONS` is refused while the parametrizer's previous transition
  lasts. A topology change of an inherited parametrizer can still advance its epoch, and the
  holding units stay scheduled until their keys are claimed or expire.
- Only Kafka and Pulsar can feed an inherited parametrizer, and the largest transport partition
  index must fit signed 32-bit connector metadata.
- Placement has no per-branch granularity: the partition is the smallest unit a key is placed with.

## Observability

- `DESCRIBE PARAMETRIZER` reports the declaration, the resolved and external counts, idle
  partitions, each partition's share of `MAX BRANCHES`, the partition epoch and, during a
  transition, the previous count and each unit's progress. See
  [Changing the partition count](relay.md#changing-the-partition-count).
- `SHOW CLUSTER STATUS` prints each unit with its owner and replicas. `DESCRIBE RELAY` lists a
  partitioned relay's partitions, and `DESCRIBE RELAY … WHERE` names a key's partition and its
  owner. `DESCRIBE INGESTOR` and `DESCRIBE EMITTER` list their instances.
- A read of a state table goes through the partitions by number and returns each branch once, from
  the one partition that serves it, while keys move too. See [Partition
  transitions](state-inspection.md#partition-transitions).
- Graph metrics carry a `partition` label and an `instance` label, bounded by the declared or
  observed counts. Branch keys are never labels. Each node reports
  `nervix_parametrizer_partition_epoch`, `nervix_parametrizer_partition_keys_pending` and
  `nervix_parametrizer_partition_keys_claimed_total`. See
  [Metric Labels](metrics-and-observability.md#metric-labels) and
  [Branch Lifecycle Signals](metrics-and-observability.md#branch-lifecycle-signals).
