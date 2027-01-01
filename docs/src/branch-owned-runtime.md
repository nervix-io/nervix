# Branch-Owned Runtime

In a [parametrized graph](parametrization.md), each branch holds its relay parts, buffers, tasks,
timers and state. The ownership rule assigns branch membership to the parametrizer partition,
which tells the parts when a branch starts or ends.

The partition also decides when a branch has been idle for its `TTL`, and only the nodes know what
the branch still has in motion. So each node keeps a count of that as one more part of the branch,
and the partition's owner asks for it before it removes the branch, as [What a branch has in
motion](data-plane-concurrency.md#what-a-branch-has-in-motion) describes. No processor, relay or
entry point decides that a branch is idle, and none keeps a list of keys to find out.

A record stays in the same parametrization and partition between its entry point and the
reingestor or emitter that ends the branch. A reingestor can enter a different parametrization by
computing its destination key, or send the record onward unparametrized. An emitter is not a part
of any branch: the rows it receives have left their branch, so it keeps no branch state and follows
no decision of the parametrizer partition, and a branch's removal never discards rows it holds.
Neither edge keeps anything per branch: the `COLLECT FOR` of a reingestor or emitter gathers all
branches of a source relay together, and each branch's rows leave the collection as a batch of
their own.
The registry compares the destination parametrizer with every input relay's parametrizer. The
scheduler can place the units that serve a partition on different cluster nodes.
[Partitioned Branches](partitioned-branches.md) describes how keys are divided into partitions and
how each partition runs.

A change of a direct parametrizer's partition count keeps one partition holding each branch at every
moment while keys move. A key the new count places elsewhere stays with the unit that held it until
the unit of its new partition claims it, which a record of the key or an offer of the holding unit
starts, and the parametrizer's epoch keeps its transition while any unit still holds or claims a key
outside its partition or has input waiting for one. The leader retires the transition as soon as the
nodes that run the parametrizer's keyed units answer that none does, as [Changing The Partition
Count](relay.md#changing-the-partition-count) describes. The owner of each partition then drops
everything it kept for the transition. [Partition transitions and key
claims](data-plane-concurrency.md#partition-transitions-and-key-claims) describes how a key moves.

The partition's owner tells every node that follows the partition about each branch it creates or
removes, and it answers the request that caused the change only after that. A node that misses such
news gets the complete table of branches instead, so no node goes on with a branch the partition
removed. When the node was out of reach, its return alone brings it the table, as soon as the owner
can reach it again. When the node restarted or the request ended too early, the owner's next answer
brings it the table, or else the owner's next regular look at its partition.
[Parametrizer Partition Decisions](interconnect.md#parametrizer-partition-decisions) describes how
the news travels.

An entry-point route (an ingestor or reingestor route feeding a parametrized relay) subscribes once
to the parametrizer's node-local change feed across all of that parametrizer's partitions, rather
than to a single partition service. Every partition service of the parametrizer announces branch
removals and drains, whole-table installs, and service replacements on that shared feed. The route
therefore releases ended branches across any partition count, declared or inherited, across any
ingestor or reingestor execution unit or instance count, and across partition owner failovers,
planned moves, and partition epoch changes. A route that starts from a handed-over branch snapshot
subscribes before restoring and skips any branch already absent from its partition's installed
table (or replaced by a newer incarnation); if a partition's table has not arrived yet, the route
retains the branch conservatively until the table arrives and then reconciles. Both
`nervix_entrypoint_branches` on `/metrics` and `DESCRIBE INGESTOR` / `DESCRIBE REINGESTOR` report
how many branches each entry-point route currently holds.

A node can't always tell that it missed something. A server that was paused, for example, does not
know that it stood still. Before a returning run (or a re-admitted run whose earlier grant was
revoked in consensus) restores branch state, runs passive recovery, publishes progress, or
activates any branch-owned unit, it must receive a fresh run-bound scheduler admission decision
after its own admission request, bound to its exact node identity, incarnation, and
`AdmissionGeneration`. Progress reports carry that `AdmissionGeneration` so late reports from an
earlier admission inside the same process cannot cross into the new admission. If the branch `beta` began meanwhile, and the server then takes over a
window that holds rows of `beta`, its own table doesn't name `beta`. So a unit that restored
branches asks the partition's owner first whether that table is current:

- Until the owner has confirmed the table, no restored branch ends because the table doesn't name
  it. The branch waits with its state, as it does on a node that has no table yet.
- Until then nobody on the node lists the partition's branches by that table either.
  `SHOW ... STATE`, `DELETE ... STATE` and `UPDATE ... STATE` wait for the owner's answer, so none
  of them leaves the rows of `beta` out.
- A node that missed something gets the owner's table with the answer. `beta` goes on with its rows,
  and a branch that ended while the node was away ends there too, together with its state.
- An owner that itself goes on from an older copy of its registry decides by that copy. A branch
  the copy lacks ends, as [Window Acknowledgements And
  Recovery](processors.md#window-acknowledgements-and-recovery) describes for a window.

A relay that keeps materialized state can meet the same problem with a single record. Suppose its
server has lost contact with the partition's owner, and the branch `beta` begins. A third server
that still reaches both delivers the first record of `beta`. The relay keeps the record, so nothing
is lost while the owner is away, and lets it go only once the owner has answered that `beta` ended.
From then on `SHOW ... STATE`, `DELETE ... STATE` and `UPDATE ... STATE` of that partition wait on
the server for the owner's answer as well, so none of them leaves the record of `beta` out. A record
that the relay takes over from another partition stays in the same way. They also wait once a relay,
or a processor that keeps state, begins to take over a branch that no table on its server tells of.
The server then asks the owner of every partition that the branch can be in, and asks each of them
twice, because the branch can move from one to another between two answers.

`DELETE ... STATE` and `UPDATE ... STATE` don't rely on a server noticing any of this. They tell an
operator that every branch was reached, so each of them [asks the owner by
itself](data-plane-concurrency.md#state-changes) whether the server's table is current, before it
goes over the partition's branches there. Nothing but the statement waits for that answer.

While a partition count changes, a server can also miss where a branch went. Say `beta` moves from
partition 1 to partition 5 while the server that holds the window of `beta` cannot reach the owner
of partition 5. With `PARTITIONS 8`, partition 1 keeps `beta` on its list until that server has
heard from partition 5. With inherited partitions nobody waits for a server out of reach, so it may
hear only that partition 1 no longer has `beta`. It keeps the window then, and asks the owners of all
partitions of the change where `beta` is. Their answers either show `beta` in partition 5, or show
that it has ended, and only then does the window end. Until the server knows, a statement that reads
or changes state also looks for `beta`, although none of the server's tables names it. When the
change of the count is over, only the table of partition 5 counts for `beta`. So these statements
then wait until the owner of partition 5 has confirmed that table to the server.

While a partition count changes, a key's former partition can also be the only one whose table names
the key's branch. That is so when the server of the key's new partition was lost for good before a
replica had the key. The partition's next owner takes the key over again. Until then a unit that
already has the key's state keeps it, because it ends a branch that the change brought it only once
[no partition's table names it](data-plane-concurrency.md#branch-processor-state).

A change of a parametrizer's partition count (declared or inherited from a topic, growing or
shrinking) installs the next epoch's partition owners on each node independently. The moment a node
builds a partition's next-epoch owner from the former owner's registry, the former owner rests in
the same critical section for new placements, TTL expirations, and branch-limit evictions so no
late-switching server can diverge from the successor, while forwarding activity reports for
already-known branches directly into the local successor before answering. While a late-switching
server still runs the old epoch, its routes wait on the resting former owner for new keys; when that
server applies the new schedule, its local in-place swap carries waiting batches in arrival order
onto the replacement route (dropping only abandoned confirmed broker acknowledgements whose source
will redeliver them) so the server switches without deadlocking, dropping, or refusing records. If
the switch fails and rolls back, restoring the former partition service clears its resting state and
wakes waiting callers with every branch it had decided intact. Meanwhile, the newly built next-epoch
owner defers branch TTL expiry until cluster activation retires the prior epoch, and then anchors a
full TTL grace window from activation so steady-use activity on a late server refreshes its branch
before any expiry scan runs.

A planned move gives a partition to another cluster node, as when a node is drained. The next owner
starts from a copy of the partition's registry. From that copy to the end of the move the owner
decides about no branch, so the next owner misses no decision. A key that first appears meanwhile
waits with its record where the record came in. Its branch begins at the next owner, or at the same
owner when the move is given up. Records of the partition's known keys wait as well. [Moving a
parametrizer partition](data-plane-concurrency.md#moving-a-parametrizer-partition) describes who
waits and what ends the wait.

A replica promoted in place of a partition's owner keeps only the branches its copy of the
partition's registry names, and the parts of every other branch end with their state. So the owner
stores its registry and offers it to its replicas as it creates branches, at most once every
`--runtime-state-publication-interval`, as [Naming a new branch to its
replicas](data-plane-concurrency.md#naming-a-new-branch-to-its-replicas) describes. A registry
belongs to the time in which its owner owned the partition, also one that an owner stores after
another node replaced it. An owner that comes back as a replica therefore takes its successor's
registry, as [When The Former Owner Is Gone](shutdown.md#when-the-former-owner-is-gone) describes.

The promoted owner's table also says which revision of the registry it went on from. A branch's
number is the revision that created it. So a node that holds a part of a branch the table does not
name can tell how the branch ended. If its number is higher than that revision, the copy never knew
the branch, and it is lost. If it is lower, the former owner had ended it. Say the former owner
created `acme` in revision 1 and `beta` in revision 3, and was lost while its replica's copy was at
revision 2. The new table names `acme` alone and says 2, so every node knows that `beta` was lost. A
processor that kept state of a lost branch [says so](processors.md#branches-lost-with-their-list).

Before a route of an entry point takes a record, it asks the partition's owner about the record's
branch: it has the owner place a new key, and tells the owner of a living branch that the branch
took input. A processor unit reads a record's branch from the count that holds the record on its
node, and asks the owner for its table only when no branch there counts the record. While they run,
they ask until the owner answers, however long the owner is away, because only the owner decides
whether the branch lives.

A processor unit and a reingestor's route always end when their node takes the domain down, whether
or not the owner answers. The node removes the domain's plan before it ends them, and without the
plan it no longer knows whom to ask. What is stopping then asks no longer. The branch table its own
node holds decides instead, and the node keeps that table until all of the domain's units and routes
have ended:

- A record whose branch the table names runs in that branch. A draining branch takes only what it
  already has in motion, so for a route's record, which is new to it, the table names no branch.
- A record whose branch the table does not name is refused, never dropped, so its source sends it
  again.

What a unit runs this late can still be refused by the relay behind it, which ends in the same
teardown. [Saving What The Node Holds](shutdown.md#saving-what-the-node-holds) tells what becomes of
such a record.

The routes of an ingestor end while the plan is still there. Such a route still asks the owner, but
it does not go on asking: when its question fails, or the owner rests for a planned move, the table
decides as well.

A route that ends in a change of a running domain keeps asking, and waits for a planned move of the
partition to end, since such a change refuses nothing the domain accepted. It turns to the table
only when the owner's node has left the cluster or [runs no
graph](control-plane.md#a-node-that-runs-no-graph), or its own node's transport has stopped: no
answer can come then, and the change that waits for the route is what installs the owner's
successor. That is also true when a move of the partition was committed after the change that ends
the route, but then the former owner still answers, with a refusal, and the route goes on asking it
until its node leaves the cluster. [Let a server finish dropping an ingestor after a partition moved
meanwhile](https://app.clickup.com/t/1k5v1m797r2) closes this gap.

A branch's entry also records, for each WASM processor the partition divides, the guest-state
generation a reset of that one branch began and the recovery attempt a refused lifetime of the
branch spends. Only the partition's owner changes them, at the request of the processor unit that
commits the reset or raised the refusal, and it saves its registry and publishes the changed entry
to every node's view before it answers, as [WASM State And Recovery](wasm-state.md#generations)
describes. The record belongs to the lifetime: it ends when the branch is removed, a returning key
starts without one, and the owner drops a processor's record once the processor leaves the
schedule. A key that moves to another partition starts there without one.

## Where a branch's parts live

Every cluster node keeps one view of each partition's branch table. Each entry of the view holds the
owner's decision about one branch and the parts this node has for it, found by their graph nodes:
one for each processor and generator of the branch that runs here, and one for each relay that takes
in or sends the branch's batches here. No processor, generator or relay unit keeps a list of
branches. It finds a branch's part through the view, and an unparametrized node has one part that
belongs to no branch.

- **A branch is created whole.** As soon as the partition's decision reaches a node, every unit
  that serves the partition there gets its part, empty, whether or not the branch's rows ever reach
  that unit. A batch that arrives before the part was built builds it, so input never waits for the
  decision to be followed. While the partition count changes, a key whose state may still be in
  another unit gets its part with that state, when its first batch claims it.
- **A relay's part is made by its first use.** The first sender, delivery or reading task that binds
  to a branch makes the relay's part of it on that node, and whoever binds keeps the part while it
  sends or reads. Once the partition has removed the branch, the part leaves the entry with its last
  use. [Relay branch parts](data-plane-concurrency.md#relay-branch-parts) tells what it holds.
- **A new lifetime has its own parts.** When a key returns after its branch was removed, the new
  lifetime gets a new entry, linked to the earlier one until each unit has ended the part it still
  held there.
- **A removed branch's entry stays until its last part has ended.** It no longer counts as a branch:
  inspection, limits and page reads list only the branches the owner holds.
- **A unit can hold a part the owner has not named.** A unit that restores its state before the
  owner's table arrives, or that keeps a key which moved to another partition until its claimant
  takes it, holds the part in an entry without a decision. Such an entry never creates a branch.
- **Parts survive a new table.** A complete table from the owner, a promoted owner and a new
  partition epoch each replace the decisions and keep the parts of every lifetime they still name.
- **A processor's or generator's parts end with their unit's task**, however the task ends, so no
  branch keeps a part that nothing runs.

A processor's or generator's part is changed only by the unit of its graph node. A relay's part is
shared by everything bound to it and has a short lock of its own. One short lock per branch orders
the accesses to the branch's entry. None of these locks is ever held across a wait.

The
[repository rule](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#a-branch-owns-its-runtime)
defines the ownership and partition contracts.
[Architecture Rules And The Debt Ratchet](architecture-enforcement.md) describes their enforcement
during the move to branch-owned runtime.

## The Branch Table

Each partition keeps its branches in one table. The partition's owner holds the table that decides,
and every other node that runs parts of the partition holds one that follows it. The table links its
branches in two ways. Hashing leads from a key to its branch, which is how a record finds its
branch, and a sorted order leads from one key to the next, which is how a [state
read](state-inspection.md#the-order-of-a-read) walks the table from any key on. Only the table's own
operations change the two, and each of them changes both, so a branch never stands in one and is
missing from the other. No other index and no list of keys stands beside the table.

Keys sort by their real values, field by field in the order the key schema declares them. With a key
of `(tenant STRING, user_id I64)`, all branches of tenant `acme` lie together, and among them user 9
stands before user 10. So a read of one tenant, or of a range of its users, goes straight to the
first of those branches and stops behind the last. Each field compares the way a
[reorderer](processors.md#reorderer) compares it: numbers by their value, decimals included, texts
by their UTF-8 bytes, times by their instant and lists element by element.

Two different keys never share a place, even when all their values compare equal. One instant
written with two offsets makes two keys, and so do `0.0` and `-0.0`. They stand next to each other.

The order only says where a branch stands. Which branch a full partition evicts, and when an idle
one expires, is still decided by the partition's registry, which keeps the branches in the order of
their last use. A branch that may not leave yet, because its key is moving to another partition or
has just come from one, can stand [outside that
order](data-plane-concurrency.md#partition-transitions-and-key-claims) until the move is settled.

A table is never changed in place. Each change makes a new version, which shares every other entry
with the one before. So a page of a state read takes the version of that moment and walks it
undisturbed while records arrive and branches come and go. The owner's own node reads the owner's
table and keeps no second one. A node that follows the partition applies a change to the version the
change was made from, and takes the complete table when it missed one.

Finding a branch compares its key with one key of the table at most, except where the hashes of two
keys are equal, however many branches the partition has. For the sorted order, a key's values become
bytes that sort the same way, so putting a branch into its place compares plain bytes, about 17
times among 100,000 branches. `just bench-branch-table` measures how long it takes to find, add and
expire a branch, and how much memory one takes.
