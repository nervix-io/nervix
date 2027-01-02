# Relays And State

`RELAY` declares a named, schedulable runtime node between producers and consumers. A relay has one
primary owner for each partition its parametrizer declares. A relay with one partition or no
parametrizer has one primary owner. Every batch enters the relay on its owner, which alone reports
the relay's metrics, serves its subscriptions and keeps optional materialized state, each for the
keys it owns.

```plexus
CREATE IF NOT EXISTS RELAY notifications
  SCHEMA notification
  UNPARAMETRIZED
  CAPACITY 1;
```

## Relays, Branch Keys, And Branches

A relay carries records along the path formed by the graph nodes that share a parametrizer. A branch
of that path has one key, such as a tenant and user pair, and a part of its own on every relay of
the path. The part buffers the batches of that branch alone, so a branch whose readers are slow
holds back none of the others. See [Parametrization](parametrization.md) for the declaration, the
key and how a branch spans the graph.

The scheduled parametrizer partition decides when a branch exists. Entry points, relays, processors
and generators follow its published branch table and decide no branch's lifetime themselves. An
emitter is not a part of any branch: the rows it receives have left their branch, so a branch's
removal never discards them (see [Emitters](emitters.md)).

The web console's **Create** menu also has a parametrizer form. Its schema picker searches internal
schemas in the captured domain, including schemas staged earlier in the attached transaction; the
form requires a TTL and a positive branch maximum for the whole parametrizer, at least any
partition count the declaration writes. It offers every partition declaration, a count, inherited
partitions and inherited partitions grouped into a count (see [Declaring
Partitions](partitioned-branches.md#declaring-partitions)), and starts with a count of 1. Registry
validation checks whether the selected schema can serve as a branch key. `SHOW CREATE PARAMETRIZER <name>` returns the canonical
declaration and `DESCRIBE PARAMETRIZER <name>` reports its configured maximum and each partition's
share of it. The [branch lifecycle metrics](metrics-and-observability.md#branch-lifecycle-signals)
report how many branches are live.

The same menu has a relay form. It selects the relay's schema and parametrizer from server-backed lists
of the captured domain, including models staged earlier in the attached transaction, and requires
an explicit **UNPARAMETRIZED** or **PARAMETRIZED BY** choice. Capacity starts from the default relay buffer,
and materialized state is none or `LAST BY TIMESTAMP`. `SHOW CREATE RELAY <name>` returns the
stored relay's canonical declaration, which always states its capacity. See
[Web Console](client-tools-web-console.md).

`PARAMETRIZED BY` specifies the relay's parametrizer. `UNPARAMETRIZED` declares one relay without
a branch key.

```plexus
CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant_user;
CREATE RELAY global_notifications SCHEMA notification UNPARAMETRIZED;
```

## Relay Partitions

A parametrizer declares how its keys are divided into partitions. [Partitioned
Branches](partitioned-branches.md) owns the partition model: the declarations, the execution units,
instances, placement across units and repartitioning. This section covers what a partition means
for a relay.

```plexus
CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;
```

The count is a whole number from 1 through 65535. A declaration that writes no count has one
partition, and `SHOW CREATE PARAMETRIZER` omits `PARTITIONS 1`. `PARTITIONS` follows `TTL` and precedes
`MAX BRANCHES`.

Direct partitioning uses the key's fingerprint as [Parametrization](parametrization.md#declaring-a-parametrizer)
describes. Every relay that uses a given parametrizer places a key in the same partition index.
That index stays fixed while the partition count stays the same.

A parametrizer with inherited partitions takes its external coordinate from a Kafka or Pulsar record's native position.
It follows the observed count or folds coordinates into a declared number of groups. Discovery,
co-producing topics, idle groups and reader placement are described in
[Inherited Partitions](partitioned-branches.md#inherited-partitions).

Every relay whose parametrizer declares several partitions is scheduled as one unit per partition,
partition `0` through `n - 1`. Each partition has its own owner, its own state replicas and its own
failover. The scheduler spreads a relay's partitions over the eligible nodes, least loaded first and
then round-robin, so four partitions on three nodes span at least two of them. Of the placement
policies, only `REQUIRE COLOCATION` moves a partition the scheduler placed, and on the hops it
covers it keeps each partition with the units that hop corresponds to: partition `p` with partition
`p` of the parametrizer's other graph nodes, and every partition with a single emitter it feeds.
Preferences and soft separation leave the partitions where the scheduler spread them. See
[Placement Across Units](partitioned-branches.md#placement-across-units).

The parametrizer has a separate scheduled unit for each partition. It keeps that partition's branch
identities, activity order, TTL and limit in one registry and publishes the branch table that entry
points, relays, processors and generators follow. A new key's first record waits at the ingestor or
reingestor entry point until this owner answers; the owner holds no message. A generator's own
output does not refresh the branch's TTL. The partition's share of `MAX BRANCHES` bounds its live
branches, as [The Branch Maximum](#the-branch-maximum) describes.

Each partition owner holds:

- its own dispatch gates
- the part of each branch of its partition on this relay, with places for `CAPACITY` batches, the
  branch's metric series and its delivery channels, from the branch's first batch until the
  parametrizer partition removed the branch and its last batch left
- the materialized rows of its keys, when the relay is materialized
- its own relay metrics, labelled with the partition

A producer resolves its key's partition once, when it binds a branch, and sends that branch's
batches to the owner of that partition. An owner accepts a batch from another node only for a
partition it owns, and only when the key it decodes lands in that partition. Each partition owner
delivers its batches to the relay's runtime consumers of that partition and to every session
subscription of the relay, so a whole-relay consumer and a subscription receive every partition. One
key's records pass through one partition owner, which keeps their order across normal delivery and
planned moves (`DRAIN NODE`, `RELOCATE`, placement changes and graceful node shutdown): a reader's
server assigns each routed batch a turn on its branch's part before confirming receipt to the relay
owner, and grants places in turn order, so a moved relay's new owner cannot overtake a batch the
former owner already confirmed even when the branch's part is full and the planned move does not
wait on that reader. Records of different keys in different partitions are not ordered with each
other. Failover and forced recovery are cluster disruptions rather than drained handoffs: any batch
the former owner had already confirmed on the reader's server keeps its earlier turn, but an
unconfirmed batch still in flight from the former owner or retried by an acknowledging source after
the loss can arrive out of order relative to records sent by the new owner until the former owner
stops delivering. Processors and generators that use the parametrizer run one unit per partition,
each reading its own partition (see [Processors](processors.md#partitioned-processing)). An emitter
reads every partition of its input relays unless it declares [instances](emitters.md#emitter-instances):
then each partition owner delivers that partition only to the instance that serves it.

`SHOW CLUSTER STATUS` prints one schedule line per partition of a partitioned relay, naming the
partition after the relay, such as
`- domain=payments kind=relay name=tenant_events unit=partition:2 owner=node-3 replicas=-`.

An unparametrized relay and a relay of a parametrizer with one partition have one owner.

### The Branch Maximum

`MAX BRANCHES <n>` is the most live branches a parametrizer holds across all its partitions. It
does not change with the partition count: the partitions divide it. With `P` partitions, partition
`i`, numbered from 0, holds `n / P` branches rounded down, plus one when `i` is less than the
remainder of `n / P`, so the shares add up to exactly `n`:

| Declaration | Partition shares | Total |
| --- | --- | --- |
| `MAX BRANCHES 100` | 100 | 100 |
| `PARTITIONS 2 MAX BRANCHES 100` | 50, 50 | 100 |
| `PARTITIONS 4 MAX BRANCHES 10` | 3, 3, 2, 2 | 10 |

The share calculation and the groups reported by `DESCRIBE PARAMETRIZER` are checked across the
full range of supported totals and partition counts. [Kani Proofs](./kani-proofs.md#the-registered-families)

A full partition evicts its own least recently used branch, and nothing evicts a branch of another
partition to make room. The scheduled parametrizer partition owner applies its share and publishes
the removal. The ingestor or reingestor entry point, relays, processors and generators follow that
one decision; an emitter keeps no branch state of its own. An entry point that is still handing a
retired branch's batch to the relay finishes that delivery before it ends the branch, and a later
batch of the key goes to the key's next lifetime, so the limit never refuses a record a source
already handed over. A new key of partition 0 never pushes out a branch of partition 1 to make room.

Every partition needs room for at least one branch. A declaration whose `MAX BRANCHES` is smaller
than its partition count is refused before it is stored, by `CREATE PARAMETRIZER`,
`ALTER PARAMETRIZER ... SET PARTITIONS` and `ALTER PARAMETRIZER ... SET MAX BRANCHES` alike, and the
refusal names both numbers. `PARTITIONS n INHERITED` declares its group count, so the same rule
applies to it. `PARTITIONS INHERITED` takes its count from the transport after the commit: when the
transport has more partitions than `MAX BRANCHES`, every partition still holds one branch, so the
parametrizer can hold one branch per partition, more than its `MAX BRANCHES`. `DESCRIBE PARAMETRIZER`
then reports that effective maximum (see
[Inherited Partitions](partitioned-branches.md#the-branch-maximum-of-an-observed-count)).

`DESCRIBE PARAMETRIZER` shows the maximum and each partition's share, grouping the partitions that
hold the same share:

```text
parametrizer: by_tenant
schema: tenant_branch
ttl: 5m
max branches: 10
partitions: 4
partition shares: 3 in partitions 0-1, 2 in partitions 2-3
partition epoch: 1
labels: {}
```

`ALTER PARAMETRIZER <parametrizer> SET MAX BRANCHES <n>` changes the maximum of a running, paused or
stopped domain:

```plexus
ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 200;
```

A running domain pauses while its execution is rebuilt around the new maximum, as for a changed
`TTL`. Every partition then applies its new share, and a partition that holds more branches than its
new share evicts its least recently used ones. A change of the partition count recomputes every
partition's share in the same revision. While keys move to the partitions of a new count, each
partition applies the share of the count that schedules it: a partition of the new count its share
under the new count, and a partition kept only for the keys the previous count placed there its
share under the previous count. A key that still lies outside its partition counts toward the
partition that holds it until it moves. A key that a partition took over stays there until its former
partition has let it go, even as the least recently used one. Until then a full partition can hold
more branches than its share: a few, or [all it took
over](partitioned-branches.md#repartitioning) while a server that keeps their state is out of reach.
Its next new key or maintenance pass brings it back. A partition that starts again while keys move
does not know at once which keys it took over or gave away. It evicts no key that another partition
may still have, and counts none that it may have given away. A partition that neither count
schedules holds only keys waiting to move or expire; it takes no new key, so no share applies to it.

### Changing the partition count

`ALTER PARAMETRIZER <parametrizer> SET PARTITIONS <n>` changes the count of a running, paused or stopped
domain:

```plexus
ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
```

The change begins the parametrizer's next partition epoch. On a running domain it activates entity
by entity, without pausing the domain: Nervix gates, drains and force-flushes the relays of the
parametrizer, the processors and generators it divides into partitions, and every entity that reads
rows or materialized state from those relays or writes rows into them, through a route, an error arm
or a correlation timeout alike, and from then on producers place each key by the new count. Every
other entity of the domain keeps running, and session subscriptions of the relays keep receiving
rows. On a stopped domain the epoch begins at the commit, and the next `START` builds the new set of
partitions.

A key whose partition changes keeps its state. The partition the new count places a key in claims
it the first time it receives one of the key's records: that record and the key's later records
wait while the partition that held the key drains the key's pending work, checkpoints its state and
hands it over, and then the key continues with its deduplicator keys, its window, its WASM guest
state, its inferencer's declared state and its materialized row. The change itself waits until every
record a correlator holds has paired or timed out, so none of those has to move. A direct materialized relay's partition does not wait for a record: it
claims every row the partitions of the previous count hold for it as soon as it starts, since a row
is read far more often than it is written. A record that a `REQUIRED WAIT` dependency held in the old partition
when the key moved is refused, and its source sends it again to the key's new partition. A key that
never reappears expires by the branch's TTL, and everything a partition holds for it leaves with it.

A key can stay in use although none of its records reaches one of its processors, for example
because a filter in front of that processor drops them all. Such a key does not expire, so its old
partition hands it over without waiting for a record. It does so once the keys nobody uses had the
time to expire: one `TTL` after the change plus up to two branch expiration scans. Say `by_tenant`
goes from 4 to 8 partitions with `TTL 10s`, and `acme` sends only records the filter drops. About
ten seconds later `acme`'s deduplicator keys move to its new partition, and the change can end. The
next `acme` record that passes the filter finds them there. The old partitions on one node hand over
one key of the domain at a time, and a key whose record already waits does not queue behind them.
With an inherited count nobody knows a key's new partition before a record shows it, so there the
key is handed over from the first scan after such a record on, without the wait for the `TTL`.

A materialized relay also hands over its saved row once a record shows where the row's branch goes
on under an inherited count. For example, a customer's orders can arrive on a new Kafka partition
while the customer's saved profile receives no updates. The profile follows its branch, and the
partition change can end without a profile write. If the branch stays in the same numbered
partition, that partition keeps the row and records that it belongs to the new layout.
During this background move, the old unit keeps a copy until the new unit and its assigned
replicas have the saved row.

A materialized read of a
key that may still lie in its old partition reads the old partition when the new one has no row, so
`REQUIRED SKIP` and defaults apply only to a row that exists in neither. The rows a reorderer holds
do not move with their key: the change cuts them, as [Held Rows When A Node Is
Lost](processors.md#held-rows-when-a-node-is-lost) describes.

Inherited transitions locate retained keys and materialized rows on demand by their admitted
origins and epochs. They retain holding units across subsequent topology changes and select the
newest installed copy before reading or resuming a key.

`DELETE ... STATE` and `UPDATE ... STATE` change a key once, in whichever partition holds its state
when the statement reaches it. The statement asks the partitions that still hold moving keys first
and the partitions the keys belong in after them, and waits for a key that is being handed over.
Where a producer places the keys, two partitions can each keep rows of one key, and the statement
changes both. [While The Partition Count
Changes](state-inspection.md#while-the-partition-count-changes) describes the order. A statement that
was already running when the partition count changes ends as cancelled instead.

`SHOW DEDUPLICATOR ... STATE` and `SHOW WINDOW PROCESSOR ... STATE` list a moving key under
exactly one partition: its holder until the claimant installs the key, and the claimant from then
on. The holder's retained checkpoint remains available for transfer until forget completes, and
contributes no second branch, row or byte count. A read goes on while keys move, and it returns a
moving key once, from the partition that counts when the read comes to it. Only a move that the read
meets half done is refused as `not_ready`; send the statement again. A continuation issued under the
previous count is refused as `stale_continuation`, because the position it names belongs to the
partitions of that count. One issued after the change began goes on, also once every key has moved.
[State Tables](state-inspection.md#partition-transitions) describes the order of such a read.

While keys may still lie in partitions of the previous count, `DESCRIBE PARAMETRIZER` shows the
parametrizer's description first and then the progress of each node's units as the node answers.
A large answer can arrive in consecutive updates. The totals appear once every node has answered.
The command waits without a time limit. Ctrl-C stops the read, leaves the lines already shown in
place, and frees the session for another command.

The complete reply puts totals before the unit lines and lists units in entity and partition order:

```text
parametrizer: by_tenant
schema: tenant_key
ttl: 5m
max branches: 1024
partitions: 8
partition shares: 128 in partitions 0-7
partition epoch: 2
previous partitions: 4
previous partition shares: 256 in partitions 0-3
keys pending: 3
keys claimed: 12
deduplicator seen_orders partition 0: owner=node-1 held=0 claiming=0 waiting=0 claimed=2
deduplicator seen_orders partition 1: owner=node-2 held=2 claiming=0 waiting=0 claimed=1
deduplicator seen_orders partition 5: owner=node-3 held=0 claiming=1 waiting=1 claimed=4
relay profiles partition 2: owner=node-1 held=0 claiming=0 waiting=0 claimed=5
labels: {}
```

The last line of the complete reply holds the parametrizer's [labels](entity-labels.md). Every unit
of every entity that moves keys has a line, including units omitted from the example. A unit kept
for the keys the previous count placed there holds its share under the previous count, which
`previous partition shares` shows; see [The Branch Maximum](#the-branch-maximum).

`keys pending` counts the keys partitions still hold outside the partition the current count places
them in, together with the claims in flight; `keys claimed` counts the keys the partitions' current
owners claimed in this epoch. Each unit line names the unit's owner and counts:

- `held`: the keys the unit holds that the current count places in another partition, a released
  key included until the partition that claimed it has told the unit to forget it and the unit has
  saved that;
- `claiming`: the keys whose claim from another partition the unit has in flight;
- `waiting`: the keys whose records wait in the unit for their key to be found or claimed;
- `claimed`: the keys the unit claimed from another partition in this epoch.

`keys pending` is the sum of every unit's `held` and `claiming`, and `keys claimed` the sum of its
`claimed`. The report counts keys and never names one: reading the keys, claims and waiting records
themselves is outside state inspection by decision. A unit whose owner cannot answer reports
`unavailable (owner_unavailable)` in place of its counts, a unit that has not published them yet
`unavailable (not_ready)`, and the totals then report the same in place of their counts. A partition the new count drops stays scheduled as a holding unit
until it holds no key, and takes no new records. Once no partition holds a key outside its
partition, the leader retires the transition, which pauses nothing: `previous partitions`
disappears from `DESCRIBE PARAMETRIZER`, every partition stops claiming keys and the holding units are
removed. The leader asks each node that runs a unit of the parametrizer's keyed entities once per
transition, over the [drain exchange](./interconnect.md#drain-exchange), and the node answers once
its units hold, claim and park no key outside their partition; the leader retires the transition as
soon as every node answered, and several finished transitions retire one after another. No
interval paces it, and with no transition the leader asks nothing. A unit that moves, or a node's
run that ends, before the retirement commits refuses the commit, and the leader asks again. Any
other change to the domain, such as another parametrizer's transition beginning or retiring,
leaves the questions it holds as they are. A
statement that holds the domain, such as a `STOP` or a `START`, or a transaction that commits
it, defers the retirement until it gives the domain up. Until then a change to yet another count
is refused, so
every key has one partition that may hold it outside its own:

```text
parametrizer 'by_tenant' in domain 'payments' is still moving keys placed under its previous partition count 4 to its current count 8; change its partition count again once DESCRIBE PARAMETRIZER reports no previous partitions
```

Each node also reports its own part: `nervix_parametrizer_partition_epoch`,
`nervix_parametrizer_partition_keys_pending` and `nervix_parametrizer_partition_keys_claimed_total`,
described in [Metrics And Observability](metrics-and-observability.md). A backup cut while keys move
restores every key it holds into the partition the restored count places it in, and the restored
parametrizer begins its first partition epoch with no keys pending. Such a backup taken `WITHOUT
PAUSE` [can miss a key](backup-and-restore-architecture.md#guarantees-and-limits) that is on its way
between two nodes.

The parametrizer's own partitions hold the lifetime of every branch, which moves with its key, so
every count change begins a transition. When none of its entities keeps state per key, no
deduplicator, window or WASM processor, no inferencer that declares state and no materialized relay,
only the lines of the parametrizer's partitions show keys to move.
[Data-Plane Concurrency](data-plane-concurrency.md#partition-transitions-and-key-claims) owns the
claim protocol and its bounds.

## Altering Relays

`ALTER RELAY` accepts one or more comma-separated operations. Operations execute in written order,
so later operations may replace values set earlier in the same statement:

```plexus
ALTER RELAY notifications
  SET CAPACITY 8,
  SET SCHEMA notification_v2,
  SET PARAMETRIZED BY by_tenant,
  SET MATERIALIZED STATE LAST BY TIMESTAMP;
```

The available operations are `SET CAPACITY`, `SET SCHEMA`, `SET PARAMETRIZED BY`, `SET UNPARAMETRIZED`,
`SET MATERIALIZED STATE LAST BY TIMESTAMP`, `DROP MATERIALIZED STATE`, `SET MEMORY REQUEST <bytes>` and
`DROP MEMORY REQUEST`. Dropping materialized state when it is not configured is an error. Dropping a
memory request that is not written changes nothing. The registry validates the complete resulting graph,
so schema or parametrization changes must be submitted in the same transaction as every dependent model
change needed to make the candidate graph valid.

Capacity changes apply in place to the parts of a running domain's branches and keep every buffered
batch. A memory request changes only what is [planned](memory-planning.md) for the relay, so its
change touches nothing that runs. Schema and parametrization changes use domain pause because Arrow
schemas and
parametrizations are compiled into producers and consumers. Materialized-state add/drop uses entity
pause: Nervix gates and drains the relay, changes the relay's state-replica membership without
replacing its branches' parts, advances the state epoch observed by readers, and releases the gate.
Adding state therefore has no interval in which post-commit records can bypass materialization.
Dropping state purges the relay's in-memory and persisted materialized records before flow resumes.

Every reader receives the batches of one branch in the order the relay took them in, each with its
key. A subscription, an emitter or a reingestor reads all branches and can receive the batches of
different ones interleaved in any order. The actions that add, preserve and remove a record's key
are described in [Following a record through the
graph](parametrization.md#following-a-record-through-the-graph).

Plexus reserves `branch` for expressions and refuses it as a relay name. Expressions with this
scope read immutable key fields through `branch.<field>`. Bare field names resolve in the node's
record scopes. See [Emitters](emitters.md#branch-semantics) for the scopes available during publication.

## Internal Payload Model

After schema application, Nervix does not keep an internal per-message document format on relays. The runtime payload on a relay is an Apache Arrow record batch plus the schema, the row-aligned ACK state, and each row's low and high ingestion watermarks. The watermarks travel beside the batch in two Arrow buffers of Unix-nanosecond timestamps, which watermark-based logic and [delivery latency](metrics-and-observability.md#delivery-latency) read without converting each row.

Apache Arrow is used here for two practical reasons:

- fast vectorized processing over columnar data inside runtime nodes
- fast serialization and deserialization when batches move between nodes

Operationally that means:

- ingestors and reingestors batch decoded rows before writing into a relay
- deduplicators still apply row-level state semantics inside the node, while junctions stay Arrow-native and concatenate compatible branch-local batches before forwarding
- window processors keep branch-local online aggregate state and construct each route through
  aggregate expressions in ordered `SET` assignments
- batches remain branch-local until a `REINGESTOR` or `EMITTER` boundary changes the routing behavior
- a producer on another cluster node than the owner keeps its batch until the owner has admitted it
  into the branch's part there; the producers of one branch on a node send one batch at a time, in
  the order they came; when the relay's owner changes while the former one holds nothing of a batch,
  the producer sends it to the next owner
- the owner sends a batch at most once to each other node that reads the relay: every runtime
  consumer on that node shares the delivery, and a session subscription there reads along with them;
  deliveries of one batch to several nodes share its serialized body while one of them is sending
  it, and a delivery that waits keeps the batch alone
- a delivery that reaches a node after its attached consumer moved away fails its attached
  acknowledgements, so the ingestor redelivers the record along the owner's current routes; see
  [Consumers That Leave The Receiver](interconnect.md#consumers-that-leave-the-receiver)
- when a node returns as a new run before membership removes it, a batch on its way there that no run
  of the node can have admitted is delivered to the new run once, and the relay goes on with its
  other batches; see
  [Bounded Correlation And Peer Owners](interconnect.md#bounded-correlation-and-peer-owners)
- a batch that meets a schedule swap at the relay's gates waits there with its place and then goes
  to the readers the swap published; a batch the relay had already taken stays in it for the readers
  it was stored for, or for those that replace them, and the swap refuses neither
- an acknowledgement a receiver returns after the sending node restarted names that node's earlier
  run, so the restarted node rejects it and its own records stay pending until their own
  acknowledgements resolve; see
  [Acknowledgement Registrations](interconnect.md#acknowledgement-registrations)

Lookup and state-replication control paths are separate from this relay payload model. The Arrow batch path applies to relay movement inside the data plane.

Relay batches and their per-row ACK metadata are hot-path runtime data. They are not persisted or
replicated, and ACK guards, tokens, and maps are never part of runtime snapshots. Materialized
state, when enabled, is the only replicated part of the relay; it is not a second runtime node.

## Capacity

`CAPACITY <n>` is the number of batches that one branch's part of the relay holds, and one batch
when the statement leaves it out. Every branch has places of its own, and an unparametrized relay
has them once. A branch whose readers are slow fills its own places and holds back its own
producers, while the other branches keep flowing.

A batch takes a place as it enters the relay and gives it up once every reader has taken it. The
readers are the runtime consumers, attached and detached, the materialized state of the relay, the
deliveries to other nodes that read it, and session subscriptions. The slowest reader of a branch
therefore sets the pace of that branch. A `DROPPING` subscription takes each batch at once and never
holds a place.

Once the places of a branch are taken, its next senders wait in line and get a place in the order
they came. Each of them has at most one batch in the line. The producers of the branch on another
node are one sender in the owner's line and take turns among themselves. A sender waits for its
place before it comes to the relay's gates, so a change that fences the relay never waits for one of
them. `nervix_relay_waiting_senders` counts the senders that wait now, and
`nervix_relay_wait_seconds` how long each send waited; see [Waiting
Senders](metrics-and-observability.md#waiting-senders).

A route of an ingestor or a reingestor takes nothing further from its source while a batch in its
hand waits, whatever the branch of the next one. Branches are isolated from each other inside a
relay, not ahead of it: a source that mixes a slow branch with others moves at the pace of the slow
one, and a source of their own keeps the others flowing. When the relay's owner runs on another
node, a batch no longer waits at its route once it is on its way there, so the route then goes on
with other branches and waits only with a second batch of the same one.

A producer on another node also waits while the owner has no room in Data left to grant its next
delivery, whose charge covers the acknowledgement watches of the rows it sends, until the owner has
reported enough earlier rows, and while its own node's total has no room left for its delivery's
charge; see [Capacity Planning](./capacity-planning.md) and
[Held Deliveries](./interconnect.md#held-deliveries).

The capacity is a positive integer, through `18446744073709551615` on native 64-bit targets.
Creation and `ALTER RELAY ... SET CAPACITY` retain the exact accepted value in storage, replicated
commands, and `SHOW CREATE` after a node or full-cluster restart.

For each branch, the cluster holds at most:

- `CAPACITY` batches in the branch's part on the relay's owner;
- `CAPACITY` batches in its part on each other node that runs consumers of the relay;
- one batch on its way to the owner from each other node that produces into the branch; and
- one batch on its way from the owner to each other node that reads the relay.

A batch is on its way until the other node has admitted it, which it does as it gives the batch a
place. Batches of different branches travel between two nodes at the same time. None of these
numbers grows with the consumers or subscriptions on a node.

The capacity can be changed after creation:

```plexus
ALTER RELAY notifications SET CAPACITY 5;
```

The updated capacity is persisted in the relay definition and applied in place to the part of every
live branch. Existing branches, subscriptions and runtime consumers stay attached.

A capacity change applies at once to admission and never discards buffered batches. A larger
capacity lets waiting senders in immediately, in their order. When a branch holds more batches than
a smaller capacity allows, it keeps all of them, and its senders wait until its readers drained it
below the new capacity.

One place for each branch is enough while the readers keep up. A larger capacity absorbs a burst of
one branch, or a reader that pauses for a flush, before the branch's producers have to wait. It
gives no branch an advantage over another, and the batches it admits count in the node's memory for
every live branch; see [Capacity Planning](./capacity-planning.md).

## TTL

The parametrizer declares the branch TTL. An unparametrized relay has no branch keys to expire.

A branch's TTL counts from the moment the branch is **drained**: every record it accepted is
finished, so the branch holds nothing in motion and waits for no answer. A branch that receives
nothing new but still holds records, because their destination is down for example, does not expire.
It expires one TTL after the last of them is through, and a record it accepts in the meantime
starts the count again. The TTL therefore never drops a record on its way.

A record is in motion, and keeps its branch, while:

- an ingestor's or reingestor's route collects it, or it waits for room in a relay
- it lies in a relay, or on its way to another node, and a processor, reingestor or emitter has
  still to take it
- a processor collects it, runs it, orders it or waits for its match, a `REQUIRED WAIT` dependency
  holds it, or a WASM guest does
- a route collects its result until `FLUSH EACH` or `MAX BATCH SIZE` sends it on
- an attached consumer has taken it and not yet answered. The answer comes from the end of the
  attached path, so an emitter that cannot deliver the record keeps every branch the record went
  through on that path, across attached reingestors and nodes alike

Nothing else keeps a branch:

- state is not in motion: a deduplicator's keys, an inferencer's tensors, a materialized row, a
  WASM guest's state and the rows that rest in a window. Each result a window sends on is, until it
  is answered
- a detached consumer answers nothing, so its producer's branch counts a record until the consumer
  has taken it, and the consumer's own branch counts it from there
- the output of the branch's own generator never stops the count and never restarts it
- a session subscription is a live view, so what it has not read does not count, whether it is
  `BLOCKING` or `DROPPING`. A `BLOCKING` one that stops reading still holds back the relay it reads,
  and with it the answers for that relay's records. A branch whose record came to the relay through
  an attached reingestor on another node waits for such an answer until the session reads on, or
  until the branch of its unread rows drains

When the TTL has passed, the parametrizer partition **drains** the branch before it removes it. A
draining branch accepts nothing and its generators send nothing new, but what they sent before is
still delivered. For a branch with nothing in motion that is over at once. While a destination that
is down still holds a generator's output, the branch stays draining, and it is removed as soon as
that output is delivered. A record for the key of a draining branch waits at its entry point and
starts the key's next branch once the old one is gone.

With the branch go:

- the branch's part of each relay, with its metric series and its delivery channels, once the
  batches it held were delivered. A session subscription keeps none of them: its session gets the
  rows it has room for at that moment and is told how many it did not get
- the branch's materialized row when the relay is materialized
- downstream processor state for the same branch. The rows that rest in its windows were
  acknowledged when the windows accepted them; they go without an error record, and
  `nervix_window_dropped_rows_total` counts them
- what session subscriptions have not read from it. Each session is told how many rows it missed;
  see [Sessions](sessions.md#subscription-lifecycle)

An emitter is not a part of any branch: the rows it already received stay with it and are
delivered on its own flush, whatever happens to their branch.

Expiration semantics:

- paced domains use domain logical time
- unpaced domains use wall clock time
- idle time counts from the time at which the last of a branch's records was finished, wherever in
  the cluster that was, and counts every reason a drained branch receives no input. A payload an
  ingestor has not split into records yet, such as one that `ON QUIESCE BUFFER` retains, belongs to
  no branch. A generator's repeated output is not new input
- one record that cannot be finished keeps its branch alive, together with every branch before it on
  the attached path, and each of them occupies its place within `MAX BRANCHES` until then
- an alteration that rebuilds the domain lets its window and WASM processors
  [rest](data-plane-concurrency.md#a-paused-domain-at-rest) for a moment, and no branch is removed
  during that time. A window whose result fell due meanwhile keeps its branch until the result has
  left
- the parametrizer partition asks every node that runs a part of the domain's graph, or listens for
  its input as an HTTP endpoint does on every node, what it still holds of a branch whose TTL seems
  to have passed. While one of them cannot answer, the partition removes no branch, so an
  unreachable node delays expiry and never loses a record to it
- after a crash, the rows a reorderer
  [continues with](processors.md#held-rows-when-a-node-is-lost) and any due result a window
  processor continues with are in motion again and keep their branches. The partition removes no
  branch before its reorderers and window processors have those branches back, however long the
  cluster was down. If one [cannot restore them](shutdown.md#restoring-processor-branches) where it
  runs, its partition keeps every branch until the processor moves or that node restarts
- the parametrizer partition makes one expiry and capacity decision for every part of its branch.
  Entry points, relays, processors, generators and materialized relays follow its table and release
  their parts when it removes the branch. A relay that releases a branch's part ends only its own
  channels for the key, so another relay's deliveries of an equal key continue
- a new record is reported to the partition by the entry point that accepts it. No relay, processor
  or emitter refreshes a branch; each only answers what it holds when the partition asks
- `MAX BRANCHES ... EVICT LRU` does not wait for a branch to drain. A batch that reaches a relay
  after the limit evicted its branch is still delivered to the relay's readers, as an evicted
  branch's buffered batches always are, and the channels its delivery used end with it. A
  materialized relay writes no row for such a batch, since the branch's value went with the branch
- an emitter keeps no branch lifetime, so a slow or unavailable destination costs latency rather
  than rows (see [Emitters](emitters.md))
- a parametrizer partition counts and evicts only its own keys. No other parametrizer
  partition's keys use its share of `MAX BRANCHES` or enter its least-recently-used order
- relay TTL and `MAX BRANCHES ... EVICT LRU` are enforced once, by the parametrizer partition, for
  every producer and consumer in the cluster. The owners of a partitioned relay follow the
  partition of their own keys, each partition within its share of `MAX BRANCHES`

TTL is the expiration boundary; releasing the expired branch is a separate maintenance scan of the
parametrizer partition that runs on the physical clock. A branch is never released before its TTL has elapsed in the domain's
clock. The first scan after that boundary drains it, and removes it in the same pass when nothing of
it is in motion. The scan interval is therefore release latency added on top of the TTL, never early
expiry, and accelerating `TIME RATE` shortens the TTL in real time without changing the scan
interval. While a change of the partition count runs, a branch that has to move to another partition
can stay longer, as [Repartitioning](partitioned-branches.md#repartitioning) describes.

## Materialized State

Materialized relay state is enabled with:

```plexus
CREATE IF NOT EXISTS RELAY notifications
  SCHEMA notification
  UNPARAMETRIZED
  WITH MATERIALIZED STATE LAST BY TIMESTAMP;
```

Current semantics:

- a parametrized relay holds one materialized entry per branch key
- an unparametrized relay holds one entry for the relay
- each entry holds the latest full record according to record metadata watermarks
- an entry is stored beside the relay's delivery, and neither an accepted request nor a record's
  acknowledgement waits for it. A processor that reads the relay can therefore receive a record of
  the same branch through another relay before the entry is readable, and its
  [dependency policy](processors.md#materialized-relay-state) decides what happens then:
  `REQUIRED WAIT` holds the record until the entry is there, `REQUIRED SKIP` drops it, and `DEFAULT`
  binds its constants
- the owner saves the entries to its disk and copies each save to the relay's state replicas, as
  [Saving State](shutdown.md#saving-state) describes
- when the parametrizer partition removes a branch, by its TTL or by the limit, Nervix deletes the
  branch's materialized entry and replicates that deletion
- [`DELETE RELAY ... MATERIALIZED STATE record`](#delete-materialized-records) deletes entries while
  their branches live on, and the next record of a branch creates its entry again
- [`UPDATE RELAY ... MATERIALIZED STATE record`](#correct-a-materialized-record) corrects fields of
  entries in place, each of which keeps its timestamp and watermarks, so the next newer record
  replaces it

Because watermark and timestamp metadata travel alongside rows inside relay batches, batching does not change `LAST BY TIMESTAMP` semantics. Materialized state still compares records using the preserved runtime metadata for each row.

Operational notes:

- `STOP` preserves persisted materialized state
- `START` clears materialized state for the active domain before new execution proceeds
- after a crash, Nervix restores persisted materialized entries from Fjall, the partitions a node
  places one after another, so a relay starts however large they are together as long as the node's
  [state-read memory](sizing.md) holds each of them
- a backup captures fresh materialized rows, exact schemas, typed branch keys and watermarks;
  `RESTORE ... RESUME` installs them on owners and replicas before generators start, retaining
  the archived domain start generation. A default stopped restore followed by `START` clears them.
  See [Backup And Restore](backup-and-restore.md#what-a-restore-recreates).
- a materialized relay keeps no branch lifetime of its own: a restored row stays until the
  parametrizer partition removes its branch. Preserved row event watermarks still select
  `LAST BY TIMESTAMP`; they supply no branch activity or expiry deadline. A restored row of a branch
  the partition's restored table does not hold is deleted at the next removal the partition
  publishes, unless a record has placed that branch again by then.

Materialized state is also the readable snapshot surface for `GENERATOR` nodes. A generator declares exactly one materialized relay with `USING MATERIALIZED STATE <relay>` and reads it through `relay_state.<relay>.<field>`.

A partitioned materialized relay keeps each key's row with the owner of the key's partition and
replicates each partition to its own state replicas. A materialized dependency reads one key's row
from the owner of that key's partition, and each generator unit reads the rows of its own partition
from that partition's owner.

### Inspect Materialized State

```plexus
SHOW RELAY events MATERIALIZED STATE record LIMIT 100 FORMAT JSON;
SHOW RELAY events MATERIALIZED STATE record
  WHERE branch.tenant = 'alpha' LIMIT 10 FORMAT TEXT;
```

The table name `record` is required. The optional clauses are ordered: `WHERE <condition>`,
`LIMIT n` with optional `AFTER 'continuation'`, and `FORMAT TEXT` or `FORMAT JSON`. The default
format is text. `LIMIT` is positive and cannot exceed the serving node's inspection row capability.
`WHERE` filters across `partition` (`U32`, parametrized relays only), `branch.<field>` (the
parametrizer's key fields), and `state.<column>` (the relay's fields plus its appended
`ingested_at_low_watermark` and `ingested_at_high_watermark` columns). A `DECIMAL` field compares
only with another `DECIMAL`, of any digits, since no literal writes one yet. Every non-WASM
`SHOW ... STATE` statement shares these clauses, the flat `StateTablePage` envelope, continuations
and refusals; [State Tables](state-inspection.md) describes how a read is answered across them.

Every successful read carries `CommandOutcome.state`, a typed `StateInspection` envelope holding
`StateTablePage`. For a parametrized relay, its columns begin with `partition` (`U32`) and each
`branch.<field>`, followed by the `state.<column>` payload fields and the two `Datetime` ingestion
watermark columns. For an unparametrized relay, `partition` and `branch.` columns are absent and
referencing them in `WHERE` is refused as `invalid_condition`. A user payload field with a
watermark-like name retains its name and type; the appended watermark receives a distinct name.
`WHERE` may test a sensitive field or branch key, while returned sensitive cells remain `Redacted`
(rendered as `"<masked>"` in text). Stopped-state inspection reads stored state without starting
the domain and filters stored copies identically. A reply without a row carries `rows: 0` and no
frames. It still carries a continuation when the read has not come to its end. Unfiltered totals,
owner placement and resident memory remain in `DESCRIBE RELAY`.

Text prints the entity header, `table: record`, `rows: <n>`, one compact JSON line per row keyed by
column display name (`partition`, `branch.<field>`, `state.<column>`), and any `continuation`. JSON
is one document containing the same envelope with `outcome: "table"`; cells carry their types,
floating-point bits, datetime nanoseconds and base64 bytes, preserving values that ordinary JSON
numbers cannot express exactly. Programs should read the typed envelope rather than parse text.

Rows come by partition, and within a partition by the values of the branch key, so with a key of
`(tenant, user_id)` all users of `alpha` stand together. A condition on the first fields of the key,
such as `branch.tenant = 'alpha'`, goes straight to those branches. A large relay is read in pieces:
when a reply carries a `continuation`, send the same statement with `LIMIT n AFTER '<continuation>'`
to go on from there. Go on until a reply carries none. A reply can hold fewer rows than `LIMIT`, or
none at all, and still carry a continuation, for example when its time was up before it found a row.

A continuation names the last branch the read looked at, by its key's values. Records may arrive and
branches may begin and end before it is used. The next reply goes on behind that branch, so a row
that exists for the whole read is returned exactly once. A continuation ends with a change of the
relay's schema or of the parametrizer's partition count, and is then refused as
`stale_continuation`; start a new read. The replies of one read do not show one common moment,
because each looks at a branch when its turn comes.

A continuation is a token sealed with a secret only the cluster keeps: a client passes it back
verbatim and can neither read the position inside it nor change it. It continues the read through
any node and after restarts, and only the read it was issued for, with the same relay, table and
condition. A token changed in any character, shortened or used with another read is refused as
`stale_continuation`. `ROTATE CONTINUATION SECRET;` replaces the secret, so every token issued
before it is refused as `stale_continuation` and a new read starts from its beginning; see
[Continuations](state-inspection.md#continuations).

A partition that lives on another node is read there, one partition after the other. Its owner
selects the rows, so only those cross the network, as bounded native Arrow pages in the
interconnect's snapshot subquota. The node that answers the statement checks the complete reply and
its rendering against the session's reply bound; a row that can never fit is refused as
`reply_too_large`. Other typed refusals include `unknown_entity`, `not_materialized`,
`invalid_limit`, `invalid_condition`, `owner_unavailable`, `not_ready` and `deadline`. Refusals keep
the command's unsuccessful disposition and use the requested text or JSON format.

`DESCRIBE RELAY <relay>` reports the owner and state replicas immediately after `kind: RELAY`, then
the logical definition, the owner's buffer-utilization metrics and, for every node that runs or
feeds the relay, how its senders wait
([`relay_waits`](metrics-and-observability.md#describe-metrics)). An ordinary relay reports
`replicas: -`. Traffic metrics remain on the producing or consuming runtime-node edge. A partitioned
relay reports its partition count and then one line per partition in place of the owner and replica
lines, and its buffer metrics come from every partition owner. Each metric line names its partition:

```text
partitions: 4
partition 0: owner=node-2 replicas=-
partition 1: owner=node-1 replicas=-
partition 2: owner=node-3 replicas=-
partition 3: owner=node-2 replicas=-
```

For a materialized relay, this command also reports `branches:`, `rows:` and `state bytes:` for each
execution unit. For example, `partition 2: rows: 4` means partition 2 holds four materialized rows.
Each unit's owner counts what `SHOW RELAY ... MATERIALIZED STATE` would read, including stored state
when the domain is stopped, and sends no row. An owner that cannot answer produces a refusal for
each count, such as `partition 2: rows: unavailable (owner_unavailable)`. If the buffer-metrics
request fails, the description still shows the state summary and marks buffer metrics as
unavailable.

### Delete Materialized Records

A wrong record stays the relay's newest record of its branch until the source sends a newer one.
Delete it to take it away at once, or [correct it](#correct-a-materialized-record) where only some of
its values are wrong:

```plexus
DELETE RELAY events MATERIALIZED STATE record WHERE branch.tenant = 'alpha';
```

The relay drops the records the condition selects. The branches live on, and records already on their
way through the relay are not touched. The condition reads the columns that [`SHOW RELAY ...
MATERIALIZED STATE record`](#inspect-materialized-state) lists, so the same condition in a `SHOW`
lists beforehand the records that will go. Without `WHERE` every branch loses its record. A relay
without materialized state refuses the statement.

A branch without a record is one whose first record has not arrived yet. A consumer with `REQUIRED
WAIT` holds its next message until a record arrives, one with `REQUIRED SKIP` skips the message, one
with `DEFAULT` takes its default, and a generator finds nothing to sample. The next record of the
branch creates the entry again, whatever its timestamp is, because nothing is left to compare it
with. A record that arrives between the check of the condition and the removal stays when it is the
newer one.

The reply says how many records went in all, and gives one line for each partition where the relay
has partitions, with the branches it examined and the records that went. The statement waits while
the domain is stopped and for a partition whose node is gone. Ctrl-C, the end of the session or
`CANCEL AFTER <duration>` ends it early. The records that went by then stay deleted, and the reply
names the partitions that did not finish. The records go from memory at once and from the saved
state with the next snapshot, so a record can come back when the node that ran the partition is lost
before that. A [`SYNC`](domains-and-time.md#saving-a-domain-on-request) after the statement saves the
change at once. [Changing State](state-inspection.md#changing-state) describes this, alterations and
moves that meet the statement, and the complete reply. The statement cannot be part of a `BEGIN ...
COMMIT` transaction.

### Correct A Materialized Record

One wrong value does not have to cost the whole record. Say the newest profile of tenant `alpha` has
`enabled = true` by mistake. Correct the field where it is:

```plexus
UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = false WHERE branch.tenant = 'alpha';
```

Every graph node that reads the record sees `enabled = false` from its next batch on, and the other
fields and the other branches stay as they are. The record keeps its timestamp and its ingestion
watermarks, so the source stays the authority: its next newer record for `alpha` replaces the
corrected one, and an older one does not.

Nothing passes through the relay. Its consumers and subscriptions receive no message for the
correction, and no message that waits for a record of the branch is released, because the branch had
one already.

A value may read the record's own fields as `state.<field>`, the branch key as `branch.<field>`, and
constants. The assignments run in their written order, so `note` below names the doubled quota:

```plexus
UPDATE RELAY profiles MATERIALIZED STATE record
  SET quota = state.quota * 2, note = concat(branch.tenant, ': ', CAST::<STRING>(state.quota))
  WHERE state.quota < 100;
```

Types, `OPTIONAL` and `SENSITIVE` fields follow the rules of a route's `SET`, so a value read from a
sensitive field needs `leak_sensitive(...)` to reach a field that is not. A field of the branch key
and the watermarks cannot be set. All of this is checked before any record changes. If an expression
fails on one record, such as a division by zero, that record stays as it is, the reply names its
branch by fingerprint, and the other branches are corrected. [What A `SET` List
Writes](state-inspection.md#what-a-set-list-writes) has the complete rules.

In everything else the statement works as [`DELETE`](#delete-materialized-records) does: the
condition, the reply with one line for each partition, the waits, the three ways to end it early,
and no place in a transaction. A correction that was not saved yet goes with the node that ran the
partition when that node is lost. A [`SYNC`](domains-and-time.md#saving-a-domain-on-request) after
the statement saves and copies it at once.

### Describe A Relay's State

`DESCRIBE RELAY <relay> WHERE (...)` is answered only by the current owner of the key's partition
and reports owner-authoritative branch existence and buffer metrics. A partitioned relay
also reports the key's partition and the node that owns it, as `partition: <p>` and `owner: <node>`
after the existence line. A branch exists from the moment its parametrizer partition creates it
until the partition removes it, as the partition's table on the owner's node holds it, draining or
not. Relay metrics are not replicated. A planned owner move drains admitted work before cutover; an
owner failure loses buffered batches and relay metrics, while the branch itself lives on in its
parametrizer partition. Materialized records survive when a current state replica can become owner.
Prometheus exports aggregate relay metrics without branch-key labels, with a `partition` label
that names a partitioned relay's partition and is `-` for every other series;
see [Metrics And Observability](metrics-and-observability.md).

## Other Replicated Runtime State

Materialized state is only one example of replicated runtime state. Others include:

- Kafka offsets for `OFFSET BY DOMAIN`
- deduplicator state
- graph metric summaries

Kafka partition assignment for `OFFSET BY DOMAIN` is not runtime-local replicated state. The leader observes Kafka partition topology, computes instance assignment, and commits that assignment into the Raft-backed domain schedule. That committed schedule is then persisted through the control-plane storage path and applied by runtime nodes.

This is still recovery-oriented state, not transactional exactly-once storage.

## Runtime Capacity And Snapshots

Nervix resolves materialized row-view metadata against Data at both capture and restore. The same
bound applies to branch identity metadata; streamed record sections remain independently charged and
bounded. Temporary snapshots use the node's [staging
area](backup-and-restore-architecture.md#staging-room), and chunk readers and writers use the
executor bulk chunk bound. Configure these capacities and
remote delivery timing through [Node Settings](node-settings.md#data-plane-runtime-policy-and-capacity).
