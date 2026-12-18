# Inherited Partitions

A direct parametrizer divides keys by their field fingerprint. An inherited parametrizer follows the
external partition in which its producer received the record. The branch's fields still identify the
business key. The external coordinate decides which execution unit serves it. See
[Parametrization](parametrization.md) for the model and [Relay Partitions](relay.md#relay-partitions)
for buffering, ordering and replicas.

## Automatic And Grouped Inheritance

```plexus
CREATE SCHEMA tenant_key (tenant STRING);
CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 100 EVICT LRU;
```

`PARTITIONS INHERITED` follows the observed partition count. A topic with twelve partitions gives
the parametrizer twelve partitions, with external partition `p` assigned to parametrizer partition
`p`. Until the external topology is observed, the parametrizer awaits topology and has no scheduled
units for its partitions.
It never assumes a partition count of one. An observed unpartitioned Pulsar topic has one external
coordinate, zero.

```plexus
CREATE SCHEMA account_key (account STRING);
CREATE PARAMETRIZER by_account SCHEMA account_key TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 100 EVICT LRU;
```

`PARTITIONS n INHERITED` declares a fixed number of groups, from 1 through 65535. External
partition `p` belongs to group `p mod n`. With twelve external partitions and four groups, group
zero reads partitions 0, 4 and 8; group one reads 1, 5 and 9. Every producer of the parametrizer
uses the same committed grouping.

More groups than external partitions are allowed. With twelve external partitions and sixteen
groups, groups 12 through 15 are idle. `DESCRIBE PARAMETRIZER` reports the resolved count, external count
and idle groups. An automatic count above 65535 cannot be installed; a declared grouping can fold
a larger enumerable set into the supported number of parametrizer partitions.
The largest native partition coordinate must also fit the connectors' signed 32-bit metadata.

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

`ALTER PARAMETRIZER ... SET MAX BRANCHES` raises the maximum, so the partitions share it again.
Until the count is first observed, `DESCRIBE PARAMETRIZER` reports the shares as awaiting topology.

## Producers And Key Identity

Only Kafka topic and Pulsar topic ingestors can construct keys for a parametrization with inherited
partitions. Their immutable transport positions supply the external partition. Key assignments
construct the key fields. NATS, RabbitMQ, SQS, MQTT and Redis have no transport partitions: a layout
an operator splits into several queues, subjects, topics or channels is a convention Nervix cannot
observe, so those transports cannot feed an inherited parametrizer.

Processor routes preserve the branch key and its inherited partition origin.
A key's canonical field text and fingerprint remain field-based across external partitions.

Co-producing topics must have equal observed partition counts. They must also publish each key
consistently to its partition to preserve that key's source order. Nervix checks the observed
counts; it does not reconstruct an undeclared publisher's hash function. A count mismatch is
always reported as each ingestor's partition observation failure, suspends their intake and retains
the last committed layout and state until coherent observations are available. A suspended
reader's units run no reader, and each keeps the offsets and branch lifecycle it had when its
readers stopped. Once the counts agree, the topology is published from that kept state, so the
readers resume from their committed positions whichever topic grew first: an operator may grow
co-producing topics one after the other.

## Reader Placement

With Kafka `OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION`, instance `p` reads the external
partitions assigned to parametrizer partition `p`. Its native offset originator belongs to that
instance. The reader, parametrizer partition and an emitter using `INSTANCES PER PARTITION` can
therefore execute together without an interconnect relay hop. Grouping changes retain each external
partition's acknowledged next offset.

With Pulsar `INSTANCES PER TRANSPORT PARTITION`, of any subscription type, each instance consumes
its group's explicit partition topics. Empty groups remain idle and become active when a later
committed topology assigns them a topic. `metadata.partition` exposes the native partition index; an
unpartitioned topic's native value is `-1`, which inheritance maps to external coordinate zero.

Kafka consumer groups and Pulsar `TYPE SHARED` with `INSTANCES n` keep their broker-managed reader
assignment. Records still inherit their native partition and travel to the owner of its parametrizer
partition when the reader runs elsewhere. A count of reader instances does not change the inherited
grouping. These readers admit only the committed external set. Kafka leaves an unadmitted
partition's offset unstored and pauses and rewinds that partition; Pulsar subscribes to the
committed child topics. Kafka confirms the exact unread starting offset in its consumer group before
retiring that reader, so a subsequent `START AT LATEST` join also resumes at the held record.
The next topology publication replaces the readers to admit newly observed partitions.

## Topology Changes And State

The leader observes the topics that feed the parametrizer and publishes the coherent external set,
grouping, reader layout and partition epoch together. Broker observations belong to the exact
configuration and leader tenure that requested them. A delayed result cannot replace a newer
configuration or a successor leader's decision. Publication changes the affected entities while
the rest of the domain continues running.

Before readers change, Nervix drains admitted work, including pending key claims, and transfers
committed offsets into the new reader layout. Intake resumes after the affected owners install the
new schedule. Kafka observation follows the leader's `control-plane-kafka-partition-watch-interval`
and Pulsar observation `connector-partition-topology-poll-interval`: the broker cannot announce a
topic's partitions, so its watcher asks on that cadence, and it retries on the same cadence a broker
that does not answer and a publication that failed. The leader starts a topic's watcher, and a node
that stops leading stops its watchers, as the committed schedule or the leadership announces it,
with no cadence of their own. A watcher ends by itself only when one of them changes or the node
stops; a watcher that crashed is not started again.

The transfer is a planned ownership handoff of the reader's units. When a reader with `INSTANCES PER
TRANSPORT PARTITION` grows from twelve units to sixteen, each of the sixteen new units receives its
share of the committed offsets of all twelve old units. Nervix captures each old unit once and
prepares the new units at the same time, and each preparation reads its old units at the same time.
The transfer therefore takes about as long as its slowest chain of requests, not the sum of every
unit's requests. The whole transfer must finish within the entity gate deadline
(`ENTITY_GATE_DEADLINE`). If it does not, the publication fails, the readers continue on the
previous layout, and the leader publishes the topology again at its next observation.

Every source unit must supply the checkpoints its current schedule requires. An offset table
without any committed positions is a valid checkpoint. A unit suspended by a count mismatch
supplies the checkpoints it kept when its readers stopped: its branch lifecycle is the one a start
of the unit would restore, and a unit that kept none has no branches. If a required checkpoint
cannot be read from its source, the attempt fails and the previous layout stays in effect. Units in
the new layout install their prepared state before their readers start, including units that stay
on the same owner.

Growing a topic from twelve to sixteen partitions advances the parametrizer's epoch. An automatic
parametrizer then has sixteen partitions. A four-group parametrizer keeps four groups, and the new
external partitions join their modulo groups. A source replacement also advances the epoch when its
count stays the same, because the new publisher may place a key differently.

When a key reappears, its new owner locates its retained state and claims it before processing the
waiting input. Inherited claims use the admitted origin and epoch, since a field fingerprint cannot
identify an unknown publisher's partition. Materialized reads likewise locate a retained row before
applying a default or treating it as absent. Checkpoints and backups retain the external origin so
restoring under a different group count uses that origin.

`ALTER PARAMETRIZER ... SET PARTITIONS INHERITED` and `ALTER PARAMETRIZER ... SET PARTITIONS n INHERITED`
select automatic or grouped inheritance. As with a direct recount, an operator must let an ongoing
key transition settle before changing the declaration again. External topology observations can
advance while idle keys remain retained; their holding units remain scheduled until those keys are
claimed or expire.

Backups capture the observed topology, current and retained partition epochs, holding units and
installed intake counts together with state. Restore installs that captured coordinate before
discovery, including when a broker is temporarily unavailable. This keeps retained keys and native
Kafka offsets addressable until a fresh observation is committed.
