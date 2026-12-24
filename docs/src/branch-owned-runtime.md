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
no more than once for each record: when that question fails, the table decides as well.

A route that ends in a change of a running domain keeps asking, since such a change refuses nothing
the domain accepted. It turns to the table only when the owner's node has left the cluster or [runs
no graph](control-plane.md#a-node-that-runs-no-graph), or its own node's transport has stopped: no
answer can come then, and the change that waits for the route is what installs the owner's successor.

A processor unit keeps asking in such a change as well, unless the change also gives the partition
to another owner. The node turns to the next owner only after the parts the change stops have
delivered what they hold, so until then a unit asks the former one. That owner may be gone, or it
may have made the change already and no longer answer for the partition, while the change waits for
the very record the unit asks about. The node therefore notes who keeps each partition next before
it stops anything. Once the former owner fails to answer, the first of these that applies decides
about the record:

1. The copy of the branch table this node holds from the former owner names the branch. The record
   runs in that branch.
2. The next owner keeps the partition already. Its table decides: the record runs in the branch it
   names, or is refused.
3. The node's copy is complete and does not name the branch. The branch ended, since an owner tells
   every node it reaches of a branch before the branch's first record travels, so the record is
   refused.
4. The node holds no copy and can read no table. A unit that leaves the node refuses the record,
   because whatever could still answer comes only after the unit has ended. A unit that stays asks
   again.

A refused record is reported, never dropped, so its source sends it again. For a record that runs,
the node tells the next owner once that the branch is active, since the next owner goes on with the
branch's idle lifetime. An owner that does not keep the partition yet cannot note it, and the
lifetime then goes on from what the former owner last heard. When the partition or its epoch ends
with the change, nobody is told.

The
[repository rule](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#a-branch-owns-its-runtime)
defines the ownership and partition contracts.
[Architecture Rules And The Debt Ratchet](architecture-enforcement.md) describes their enforcement
during the move to branch-owned runtime.
