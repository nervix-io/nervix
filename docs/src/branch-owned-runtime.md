# Branch-Owned Runtime

In a [parametrized graph](parametrization.md), each branch holds its relay parts, buffers, tasks,
timers and state. The ownership rule assigns branch membership to the parametrizer partition,
which tells the parts when a branch starts or ends.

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

A node can't always tell that it missed something. A server that was paused, for example, does not
know that it stood still. If the branch `beta` began meanwhile, and the server then takes over a
window that holds rows of `beta`, its own table doesn't name `beta`. So a unit that restored
branches asks the partition's owner first whether that table is current:

- Until the owner has confirmed the table, no restored branch ends because the table doesn't name
  it. The branch waits with its state, as it does on a node that has no table yet.
- A node that missed something gets the owner's table with the answer. `beta` goes on with its rows,
  and a branch that ended while the node was away ends there too, together with its state.
- An owner that itself goes on from an older copy of its registry decides by that copy. A branch
  the copy lacks ends, as [Window Acknowledgements And
  Recovery](processors.md#window-acknowledgements-and-recovery) describes for a window.

While a partition count changes, the owner's answer also helps a unit to tell a branch that it has
claimed from an outdated copy of it, as [Settling an installed
claim](data-plane-concurrency.md#settling-an-installed-claim) describes.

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

Before a route of an entry point or a processor unit takes a record, it asks the partition's owner
about the record's branch: the route has the owner place the key, and both tell the owner that the
branch is active. While they run, they ask until the owner answers, however long the owner is away,
because only the owner decides whether the branch lives.

A processor unit and a reingestor's route always end when their node takes the domain down, whether
or not the owner answers. The node removes the domain's plan before it ends them, and without the
plan it no longer knows whom to ask. What is stopping then asks no longer. The branch table its own
node holds decides instead, and the node keeps that table until all of the domain's units and routes
have ended:

- A record whose branch the table names runs in that branch.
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

A processor unit that hands its work over to another node, or whose processor is dropped, keeps
asking as well. But it waits for no planned move, because its node may install the partition's next
owner only once the unit has ended. If the owner refuses the unit's report, because it rests or
another owner took its place, or if the owner's node has left the cluster or runs no graph, the
record runs in the branch the table names, and the branch's idle time runs on from the activity the
owner recorded last.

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
