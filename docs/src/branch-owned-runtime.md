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
