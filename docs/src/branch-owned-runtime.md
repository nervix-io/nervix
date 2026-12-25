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
The registry compares the destination parametrizer with every input relay's parametrizer. The
scheduler can place the units that serve a partition on different cluster nodes.
[Partitioned Branches](partitioned-branches.md) describes how keys are divided into partitions and
how each partition runs.

A change of a direct parametrizer's partition count keeps one partition holding each branch at
every moment while keys move. A key the new count places elsewhere stays with the unit that held it
until the unit of its new partition claims it, which a record of the key or an offer of the holding
unit starts, and the parametrizer's epoch keeps its transition
while any unit still holds, claims or parks a key outside its partition. The leader retires the
transition as soon as the nodes that run the parametrizer's keyed units answer that none does, as
[Changing The Partition Count](relay.md#changing-the-partition-count) describes. The owner of each
partition then drops everything it kept for the transition. [Partition
transitions and key claims](data-plane-concurrency.md#partition-transitions-and-key-claims)
describes how a key moves.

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

The
[repository rule](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#a-branch-owns-its-runtime)
defines the ownership and partition contracts.
[Architecture Rules And The Debt Ratchet](architecture-enforcement.md) describes their enforcement
during the move to branch-owned runtime.
