# Branch-Owned Runtime

In a [parametrized graph](parametrization.md), each branch holds its relay parts, buffers, tasks,
timers and state. The ownership rule assigns branch membership to the parametrizer partition,
which tells the parts when a branch starts or ends.

A record stays in the same parametrization and partition between its entry point and the
reingestor or emitter that ends the branch. A reingestor can enter a different parametrization by
computing its destination key, or send the record onward unparametrized. An emitter is not a part
of any branch: the rows it receives have left their branch, so it keeps no branch state and follows
no decision of the parametrizer partition, and a branch's removal never discards rows it holds.
The registry compares the destination parametrizer with every input relay's parametrizer. The
scheduler can place the units that serve a partition on different cluster nodes.
[Partitioned Branches](partitioned-branches.md) describes how keys are divided into partitions and
how each partition runs.

A change of a direct parametrizer's partition count keeps one partition holding each branch at
every moment while keys move. A key the new count places elsewhere stays with the unit that held it
until the unit of its new partition claims it, and the parametrizer's epoch keeps its transition
while any unit still holds, claims or parks a key outside its partition. The leader retires the
transition as soon as the nodes that run the parametrizer's keyed units answer that none does, as
[Changing The Partition Count](relay.md#changing-the-partition-count) describes. [Partition
transitions and key claims](data-plane-concurrency.md#partition-transitions-and-key-claims)
describes how a key moves.

The partition's owner tells every node that follows the partition about each branch it creates or
removes, and it answers the request that caused the change only after that. A node that misses such
news, because it was out of reach, it restarted or the request ended too early, gets the complete
table of branches as soon as the owner can reach it. So no node goes on with a branch the partition
removed. [Parametrizer Partition Decisions](interconnect.md#parametrizer-partition-decisions)
describes how the news travels.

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
replicas](data-plane-concurrency.md#naming-a-new-branch-to-its-replicas) describes.

The
[repository rule](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#a-branch-owns-its-runtime)
defines the ownership and partition contracts.
[Architecture Rules And The Debt Ratchet](architecture-enforcement.md) describes their enforcement
during the move to branch-owned runtime.
