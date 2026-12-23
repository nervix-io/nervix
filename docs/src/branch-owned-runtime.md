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

A change of a direct parametrizer's partition count keeps one partition holding each branch at
every moment while keys move. A key the new count places elsewhere stays with the unit that held it
until the unit of its new partition claims it, and the parametrizer's epoch keeps its transition
while any unit still holds, claims or parks a key outside its partition. The leader retires the
transition as soon as the nodes that run the parametrizer's keyed units answer that none does, as
[Changing The Partition Count](relay.md#changing-the-partition-count) describes. The owner of each
partition then drops everything it kept for the transition. [Partition
transitions and key claims](data-plane-concurrency.md#partition-transitions-and-key-claims)
describes how a key moves.

The partition's owner tells every node that follows the partition about each branch it creates or
removes, and it answers the request that caused the change only after that. A node that misses such
news, because it was out of reach, it restarted or the request ended too early, gets the complete
table of branches as soon as the owner can reach it. So no node goes on with a branch the partition
removed. [Parametrizer Partition Decisions](interconnect.md#parametrizer-partition-decisions)
describes how the news travels.

A replica promoted in place of a partition's owner keeps only the branches its copy of the
partition's registry names, and the parts of every other branch end with their state. So the owner
stores its registry and offers it to its replicas as it creates branches, at most once every
`--runtime-state-publication-interval`, as [Naming a new branch to its
replicas](data-plane-concurrency.md#naming-a-new-branch-to-its-replicas) describes.

## Where a branch's parts live

Every cluster node keeps one view of each partition's branch table. Each entry of the view holds
the owner's decision about one branch and the parts this node runs for it: one part for each
processor and generator of the branch that runs here, found by its graph node. A processor or
generator unit keeps no list of branches. It finds a branch's part through the view, and an
unparametrized node has one part that belongs to no branch.

- **A branch is created whole.** As soon as the partition's decision reaches a node, every unit
  that serves the partition there gets its part, empty, whether or not the branch's rows ever reach
  that unit. A batch that arrives before the part was built builds it, so input never waits for the
  decision to be followed. While the partition count changes, a key whose state may still be in
  another unit gets its part with that state, when its first batch claims it.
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
- **A unit's parts end with its task**, however the task ends, so no branch keeps a part that
  nothing runs.

Each part is changed only by the unit of its graph node. One short lock per branch orders those
units' accesses and is never held across a wait.

The
[repository rule](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#a-branch-owns-its-runtime)
defines the ownership and partition contracts.
[Architecture Rules And The Debt Ratchet](architecture-enforcement.md) describes their enforcement
during the move to branch-owned runtime.
