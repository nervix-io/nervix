# WASM State And Recovery

*Plexus, the Nervix graph definition language.*

A WASM processor runs one guest instance per branch, and each guest keeps computation state
that Nervix saves for it. The host saves that state in the node's memory at the end of every guest
callback, restores the newest save into every instance it recreates, copies it to the processor's
replicas and to the disk afterwards, and replaces it when a command, the guest itself, or the
processor's rejected-state policy asks for a new lifetime. This chapter defines that contract end to
end: who owns each piece of state, which failure leaves how much of it, how a save becomes the state
a recreated instance restores, which identity fences out every earlier lifetime, and how a lifetime
is replaced.

The central rule is that a guest's state works like the state of a window or a deduplicator. An
input is answered once the callback that decided it succeeded, its output was delivered and the
guest's state is saved in memory. No message waits for a replica or for a disk, so a slow disk, or
a replica that is slow, failing or gone, never holds one up and never refuses one. The price is that a
copy is always a little behind: when the node that runs a branch is lost, the changes made since the
last copy are lost with it, and their inputs, which were answered, are not sent again. [What
Survives A Failure](#what-survives-a-failure) states how much that can be.

Guest state and message delivery are separate guarantees. Saving the state does not make the guest,
its output, and external emitters one transaction; [Replay, Duplicates, And
Exactly-Once](#replay-duplicates-and-exactly-once) says what follows from that.

In this chapter a *save* is the state a guest returned when the host asked for it, and a
*checkpoint* is a stored copy of a save, on the owner's disk or on a replica's.

[Execution Plans](./execution-plans.md) explains how the committed schedule carries a pinned
module and state-generation identity into node-local WASM preparation and recovery.

This chapter describes the architecture. [WASM Processor Guests](./wasm-processor-guests.md) owns
the guest ABI and the user-facing account of checkpoints, resets, and failure diagnostics, the [Rust
WASM Guest SDK](./wasm-guest-sdk.md) owns the Rust guest surface, and [Runtime
Nodes](./processors.md#wasm-processor) owns the Plexus statements.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | WASM state models | The guest-state generations of each unit, a reset's scope, phase, reason and generation, the recovery attempt a refused lifetime spends, what a branch records of each processor's guest state, and the typed state inspection. The processor's entry in the committed domain schedule carries each unit's generations, latest reset and the unparametrized execution's attempt; a branch's own generation and attempt are its partition entry's. |
| Language | Plexus | `ON REJECTED STATE`, `RESET WASM PROCESSOR ... STATE`, `DESCRIBE WASM PROCESSOR` and `SHOW WASM PROCESSOR ... STATE`, lowered into Models. |
| Engines and infrastructure | The WASM host | Compiling a pinned module, instantiating a branch store, the fuel and memory limits of every guest operation, the domain snapshot each operation reads, and answering a guest's reset request. |
| Engines and infrastructure | The guest SDK | The guest side of the ABI: the snapshot envelope, strict restore verdicts, and keeping its own execution state out of every save. |
| Engines and infrastructure | The runtime state store | Writing a save under its placement as the one checkpoint the node keeps of the branch. |
| Engines and infrastructure | The interconnect | Offering a checkpoint to a replica, its transfer and the replica's report of what it holds, the coordination requests a reset and a recovery send, and the bounded page a unit's owner answers a state read with. |
| Decisions | Registry and scheduling | Planning a reset as a transaction step, deciding which schedule publication starts a new generation, and binding the pinned module and generation identity to that scheduled processor revision. |
| Data plane | The branch task | Running guest callbacks one at a time, holding back the acknowledgements each callback decides, saving the guest's state in memory, and then releasing them. |
| Data plane | The branch's snapshot task | Offering the newest save to the replicas and writing it to the disk, each at its own pace, and the last write of a branch that stops. It is the task every other branch state has. |
| Data plane | The processor supervisor | Fencing the scope of an unfinished reset, preparing, aborting, and committing a reset on the owner, and running each branch in the generation it runs. |
| Data plane | The parametrizer partition | Recording, saving and publishing in each branch's entry the generation a reset of the branch began and the recovery attempt its refused lifetime spends, which end with the branch's lifetime. |
| Control plane | The reset coordinator on the leader | Validating a reset, gating its scope, preparing it, and publishing it through its `Publishing` and `Ready` phases. |
| Control plane | The recovery coordinator | Deciding whether a refused lifetime still has its one recovery attempt, recording the decision in the schedule on the leader for the unparametrized execution or in the branch's partition entry for a branch, and driving the reset it admits. |
| Edges | The session service and clients | Admitting a Plexus reset as a transaction step, and returning a state read's typed envelope beside its text or JSON. |

During normal execution, guest bytes stay in the data plane and state store. A backup is an
explicit control-plane export of guest saves to an archive; restore installs those bytes
under the generations of the newly published schedule. The data plane executes the lifetime the
committed schedule names and never decides one.

Registered representation properties compare complete guest snapshots, SDK restore values,
archive state descriptors and stored checkpoint headers. The oracle includes every raw guest byte,
typed name, schema, branch field, generation and revision; segmented headers retain their full
length and digest. These serial conversions establish value preservation. Callback completion,
replication and publication ordering retain the scenario and concurrency evidence of their
production owners. The [WASM representation register](https://github.com/nervix-io/nervix/blob/main/tests/wasm-representation-coverage.md)
records each conversion, its exact oracle and the limits of its claim.

## Backup And Restore

A normal backup holds a quiesced cut for each running domain. Once intake and acknowledged work
drain, each owner applies the selected cut revision and its runtime plan, then requests a fresh
branch lifecycle checkpoint from its active supervisors before
it reads its state. The cut asks no guest to save, because every callback already left its save in
memory. It takes the newest save of each branch, after the node's Kafka offsets and other
checkpoints: from memory while the disk does not hold it yet, and otherwise from the database. A cut
therefore waits for no replica and for no write, and a save the disk has not taken yet is in the
archive all the same. The archive stores a typed descriptor for each saved branch: processor, schema
fingerprint, typed branch key and its fingerprint, generation, and save revision. Raw guest bytes
occupy a separate section with a measured length and digest. `WITHOUT PAUSE` exports each branch's
newest save the same way while the domain goes on, with crash-consistent semantics: a node reads its
guests after its offsets, so a restored source can repeat an input a guest of that node had saved,
and skips none it had not. `WITHOUT STATE` omits them. Capture filters the current scheduled
identity and the live branches: those the active lifecycle names, and those whose guest is in memory
before a lifecycle names them. A branch evicted for its `TTL` or the branch limit takes its guest
state with it, so a backup never meets the save of an evicted branch. The owner checks the committed
generation before it selects a save, and stages one save at a time. It reads a stored one from the
cut's database view under an admitted Data charge
for the inline checkpoint and Quiesce working memory for two 64 KiB buffers beside the staged
writer's output buffer of one configured chunk. A staged guest save can be larger than those
buffers. A
save taken from memory needs no charge to read, because the node's state memory already counts it;
the cut keeps it until its section is staged, so a branch can hold that one save more while its
backup is written. The raw section and its descriptor take their bytes and revision from the same
save; a superseded generation is not selected. A failed or interrupted write leaves no published
archive, and retry takes a new cut.

A restore creates the target domain stopped and publishes its models and schedule before installing
state. It stages a complete replacement state set on each target node. It accepts a guest save
only when its entity and schema fingerprint match the restored schedule, maps the saved branch to
the generation that schedule names, and stages the checkpoint on the assigned owner and replicas.
Branch lifecycle is staged first. Each node streams saves into bounded chunks in an invisible
installation namespace, verifies the complete inventory, synchronizes the namespace and durably
selects it with one atomic pointer. Lifecycle, offsets and saves become visible together. Passive
handles are cleared only after pointer durability and bounded obsolete-namespace cleanup, under
the same installation authority. The installation and publication jobs reserve 2 MiB independently
of total guest bytes and checkpoint count; loading a saved guest at START still materializes its
bytes under the WASM host's own limits. Snapshot readers retain one complete selected generation,
and queued checkpoint writers cannot cross an installation namespace.
The every-node checkpoint maintenance owner also reclaims restored chunks after ordinary,
replica, handoff or recovery checkpoints replace their selected header, or after state purge.
It retains the exact revision a selected segmented header names, and preexisting snapshot readers
keep complete saves across deletion. [Backup And Restore
Architecture](./backup-and-restore-architecture.md#restore-staging-maintenance) owns the sweep's
bounded buffers, accounting, cancellation and separate database allocation limits.
The replicated start gate remains closed until every node completes publication, even if the
restore fails or its mutation lease is released. Authority binds leader tenure, execution, lease
and installation generation; stale local and remote requests cannot republish or clear handles. A
checkpoint from a different schema or an entity absent from the schedule is skipped with a
diagnostic. The source domain name and owner node are not carried into the restored placement.
The guest still validates its saved bytes when the restored domain later starts. The Rust SDK
allows the domain name to change when the branch key, domain type, and input and output schemas
match; a guest with its own snapshot format may apply stricter identity rules and reject the save.

## Branch Ownership

The runtime creates one guest instance per branch. Each instance has its own Wasmtime
store, linear memory, guest state, and timeout handles; a node shares only the compiled module
between them. See [Module Sharing And Branch
Memory](./wasm-processor-guests.md#module-sharing-and-branch-memory).

An unparametrized processor has exactly one execution, the explicit unparametrized instance. It is never a
branch with an empty key: its `BranchInit` payload carries no `branch_key`, its state placement
names no branch, and a reset selects it with the explicit `UNPARAMETRIZED` scope. A parametrized processor
never has an unparametrized instance.

The committed schedule gives each processor one owner and zero or more replicas. The owner runs
every branch's instance and is the only node that saves guest state. A replica holds stored copies
of the owner's saves. An ownership move for an active domain runs a guest at the
destination to prove it can restore a checkpoint, charged to the destination's state-read memory like
every guest ([Guest Memory On A Node](./wasm-processor-guests.md#guest-memory-on-a-node)). A passive
revision for a stopped domain carries the complete validated checkpoint inventory and preserves its
guest saves without executing guest callbacks or reading domain time. The guest validates the save
when `START` installs the running revision. A stopped clock is not a missing-checkpoint outcome
and cannot justify a state reset.
The control plane, the inspection, and the diagnostics and logs of a branch's guest name a branch
by its fingerprint, a fixed-size digest of the canonical branch-key text, never by its field
values.

A branch evicted for its `TTL` or the branch limit stops without a quiesce flush,
and its live instance and the work it buffered are dropped with it, as for every evicted processor
branch. Its guest state ends with it, as an evicted window's, deduplicator's or inferencer's state
does: the owner removes the branch's save from its storage, and each replica removes its copy once
the branch lifecycle it holds no longer names the branch. The same key appearing again begins a new
lifetime of the branch, whose guest starts empty.

Every save names the lifetime of the branch that made it, the incarnation its parametrizer
partition gave the branch, and a guest continues only from a save its own lifetime made. A copy of
an ended lifetime that a node kept, because it was down when the branch ended, is never restored
into a later lifetime of the key: that lifetime starts empty, and its first save replaces the copy.
A save a later lifetime of the key made is left alone when an earlier branch of the key ends.
Unparametrized work names no lifetime and is never evicted.

## What Is Saved

A guest saves only the computation state a recreated instance needs to continue: counters,
aggregates, open windows, or whatever else it derives from the input it has accepted. Everything an
instance uses to execute belongs to that instance.

| State | Where it lives | Survives |
| --- | --- | --- |
| Guest computation state, the bytes `nervix_dump_state` returns, with the lifetime of the branch that saved them | The owner's memory after every callback, and then the state store of the owner and of every replica | What [What Survives A Failure](#what-survives-a-failure) says; not the branch's eviction |
| Each unit's generations, the latest reset, and the unparametrized execution's recovery attempt | The committed record of each of the processor's units | Everything consensus survives |
| A branch's own generation and its recovery attempt | Its entry in its parametrizer partition's registry, saved and replicated with it and published in its branch table; the generation also in the branch lifecycle of the processor's unit | A restart and an owner change; not the branch's eviction |
| Save revisions | With each save and each checkpoint; the owner's next revision is derived from the one it restored | With the save |
| Input the guest buffers, with its ACK tokens, row sidecars, and input-column references | The instance | Nothing; the branch's end answers each such input as not processed |
| Output groups the guest has not emitted, and output already dispatched to relays | The instance and the relays | Nothing |
| Timeout handles | The instance's host store | Nothing |
| A guest's latched error state | The instance | Nothing |
| Acknowledgements held back for a save | The branch task | Nothing |
| Guest reset requests not yet coordinated, and raised rejected-state recoveries | The owner's memory | Nothing |
| What each replica reported holding, and whether the latest save failed | The owner's memory | Nothing |
| Compiled modules | Each assigned node's memory | Nothing; recompiled from the pinned version |

A recreated instance therefore starts without buffered input, pending output, pending timeouts, or
error state. The host discards the instance of every failed callback and saves nothing of it.
Whatever that callback changed goes with the instance, whole or half done, and the next instance
continues from the state after the last callback that succeeded, so nothing an answered input did is
undone. A Rust SDK guest that latched into error state starts again without it. Acknowledgement
trees and tokens are in-memory hot-path state everywhere in Nervix; see [Acknowledgement
state](./data-plane-concurrency.md#acknowledgement-state).

## What Survives A Failure

| What happens | What is left of a branch's state |
| --- | --- |
| A replica is lost or takes no copies for a while, or the owner's disk is slow | All of it. No message waits, none is refused, and the copies catch up when they can |
| A guest callback fails, or the guest cannot save | Everything up to the last callback that succeeded |
| A graceful stop or restart, a planned move, or a backup and its restore | All of it |
| The owner's process crashes, its [node database fails](./shutdown.md#local-database-failures) or an enforced stop ends it, and the same node goes on | The newest save that node wrote. The changes after it are lost: at most those of one `RUNTIME_STATE_SNAPSHOT_INTERVAL`, thirty seconds by default |
| The owner is lost, and another node of the processor holds a copy | The newest copy that reached such a node. The changes after it are lost: about those of one `--runtime-state-publication-interval`, one second by default, and of the time the copy takes to cross |
| The owner is lost, and no other node holds a copy | Nothing. The branch starts over with a fresh guest |
| A host loses power and comes back | The newest save its disk kept, which can be older than the newest one written, because a periodic write does not wait for the disk to synchronize |

The inputs whose changes a crash or a lost owner takes were already answered, so their sources do
not send them again. A copy the owner could not make for a longer time, because the disk was slow or
the replica took none, is that much older. These are the guarantees of a [window or a
deduplicator](./shutdown.md#what-survives), and the settings are the same ones.

## Guest Lifecycle

The host creates an instance when a branch has none and work arrives for it: the branch's first
input, the first input after a callback or a save failed, a node restart, an
ownership move, and a replaced lifetime. Creating one runs these operations in order:

1. The host instantiates the module into a new branch store. The guest's initial memory and table
   are charged to the node's state-read memory, and the instantiation waits for room when there is
   none; see [Guest Memory On A Node](./wasm-processor-guests.md#guest-memory-on-a-node).
2. It calls `nervix_init` with the branch configuration.
3. When the branch's newest save holds bytes, it calls `nervix_load_state` with them. A branch in a
   new lifetime has saved nothing yet, so the instance starts from its initialized
   state.

The instance then runs callbacks: `nervix_process_batch` for input, `nervix_on_timeout` for each due
timeout, and `nervix_flush` whenever the host force-flushes the branch, which every entity or domain
pause, ownership handoff, reset preparation, and shutdown drain does. After a callback succeeds the
host drains `nervix_read_emit` and saves the instance with `nervix_dump_state`. A guest asks for a
new lifetime with the `nervix_request_state_reset` import, which the host accepts only while one of
those three callbacks is running. The ABI also requires a `nervix_reset_state` export. The host
resolves it when it instantiates a branch and never calls it: every new lifetime starts in a new
instance. It requires a `nervix_describe_state` export too, which the host calls only on the scratch
instance a state inspection creates the same way, restores from the branch's newest save and
discards; see [Observability](#observability).

Every guest operation receives its own `MAX FUEL` budget and one explicit domain execution snapshot.
Instantiation, initialization, restore, each callback, and each save are separate operations; the
emit reads after a callback share that callback's budget. See [Execution
Limits](./wasm-processor-guests.md#execution-limits) and [Execution-Time
Snapshots](./domain-clock.md#execution-time-snapshots).

The FlatBuffers protocol decoder, Rust guest SDK callbacks, and Wasmtime host return typed
`error-stack` reports within their Rust layers. The guest SDK preserves protocol and application
causes through snapshot decoding and restore, then renders a reason at the ABI boundary. The host
keeps the typed call cause beneath the failed guest operation, including its export and execution
limit classification. Rendering does not change the ABI return codes, the global-error latch, or
the rejection verdicts; the same restore reason reaches the host, and a failed callback still
reaches the ACK decisions described below.

A zero-length save means the guest has no state: the next instance is initialized without a
`nervix_load_state` call. The Rust SDK wraps every save in a `GuestSnapshot` envelope that also
carries the branch configuration, so empty application state is still restored as state, and a
snapshot taken under another branch configuration is rejected.
For a restore into a differently named domain, the SDK accepts that name change while still
checking the domain type, branch key, and input and output schemas. The saved application
bytes are passed through unchanged.

A restore either succeeds, or the guest rejects the saved state with one of the two reserved verdict
codes, or it fails without a verdict: a trap, an exhausted limit, or another negative code. Only a
verdict classifies the saved bytes as unusable. Each outcome is reported at its own [failure
stage](./wasm-processor-guests.md#failure-diagnostics), the inputs that were waiting for the
instance are offered to the processor's own error arms as a [guest
failure](./wasm-processor-guests.md#guest-failures), and the saved state stays in place, so the next
input hands the same revision to a new instance. Only the processor's [rejected-state
policy](#rejected-state-recovery) acts on a verdict, and only a [forced recovery](#forced-recovery)
can discard state after a failed restore.

## Placements, Generations, And Revisions

### Placements

Every save is kept, stored, served, replicated, transferred, and restored under a placement: the
domain, the processor, its scheduled execution unit, the branch or the unparametrized
instance, the fingerprint of the schemas the processor's records are laid out by, and the branch's
guest-state generation. A node
places guest state only under the identity derived from the committed schedule in its applied typed
execution revision, and acts on a placement only while that placement is current. The same revision
carries each unit's guest-state generations and the processor's pinned module plan through a
rebuild or owner change. A replica's report of what it holds counts only toward the placement it
names. An installed replication route retains the same unit assignment publication the branch task
reads before each save, so neither reads execution maps. See [Checkpoint
Identity](./shutdown.md#checkpoint-identity) and [Membership, Consensus, And Bulk
Transfer](./interconnect.md#membership-consensus-and-bulk-transfer).

### Generations

A generation is one lifetime of a branch's guest state. Each execution unit counts generations for
itself. Its entry in the schedule holds the generation of every branch that has not started one of
its own, the newest generation the unit has handed out, and the latest coordinated reset, which
names the generation it begins. A new generation number is always the successor of the newest one
the unit has handed out, so within a unit a branch's generation only moves forward.

A branch that a reset of that branch alone started a generation of its own keeps it in its entry in
its [parametrizer partition](./branch-owned-runtime.md): the partition's owner records it, saves
it with the registry and publishes it in the branch table before the reset becomes ready, and the
record ends with the branch's lifetime. The schedule names no branch. A branch runs the newer of
its own generation and every branch's, so a transition of every branch supersedes every branch's
own without touching the partition, and a returning key starts in every branch's generation. The
unit's branch lifecycle lists the generation each running branch is in, which is what a replica
holds that branch's checkpoints against.

Each execution unit retains its own generations, reset and recovery attempt when it is
rescheduled. A changed module binding starts new lifetimes in every retained unit and clears the
attempt spent on its preceding lifetimes. A newly declared unit starts with its own initial
generations; it never borrows another partition's state. A key that moves to another partition
keeps its lifetime and runs the new unit's generation of every branch, as its state is placed
under that unit.

The numbers of two units say nothing next to each other. When four partitions are reset once and then
become eight, the first four are in generation 2 and the new ones in generation 1. A branch that
[moves between them](#branches-that-are-moving) keeps its state, which goes on in the generation of
its new partition.

| Event | Generation effect |
| --- | --- |
| The processor is created | Every branch starts in generation 1 |
| A reset of one branch | That branch moves to the next generation, recorded in its partition entry; every other branch keeps its own |
| A reset of every branch, or of the unparametrized instance | Every branch's generation moves to the next one, which supersedes each branch's own and also covers branches that exist only as stored checkpoints |
| A forced recovery after owner loss | Every branch moves to the next generation, in the publication that names the new owner |
| A binding change: another resource, version, or module file | Every branch moves to the next generation, in the publication that commits the change |
| A change of the partition count | No change; a partition that it adds starts in generation 1 |
| A change of the schemas the processor's records are laid out by | No change; the state moves to a placement under the new fingerprint, which starts without a checkpoint |
| A planned ownership handoff, a limits or policy change, a no-op rebinding | No change |

Only a committed schedule hands out a generation, so every transition is serialized with every
other mutation of the domain through the same alteration lease or automatic-decision fence as the
schedule itself; a partition records only a generation a committed reset handed out. Reapplying a
committed schedule, after a restart or a domain rebuild, publishes nothing new.

### Revisions

The owner stamps each save with the next revision of its placement, and an owner that restores a
placement continues from the revision it restored. A revision alone does not name a save, because an
owner that crashed continues from an older copy and hands out the same numbers again. Every copy
therefore also carries the history it was made in: the committed schedule starts a later history
whenever the owner changes or starts a new run, and a copy of a later history is newer whatever its
revision. No two saves share a history and a revision, so a save needs to reach no disk before a
replica may learn of it. A branch that moves to another partition takes its state into that
partition's history, so what it saves there is always newer than the state it arrived with. See
[Checkpoint Replication](./data-plane-concurrency.md#checkpoint-replication).

An inspection reports three revisions of a branch. The *published* revision is that of the newest
save in the owner's memory, which a recreated instance restores. The *persisted* revision is the one
the owner's disk holds, and each replica's *replicated* revision the one that replica reported. The
last two follow the first.

## The Save

A branch runs one callback at a time, and every callback that succeeds ends with a save of the
instance it leaves behind:

- an input batch;
- each due timeout callback, one save per timeout;
- a quiesce flush that emitted output;
- the save an ownership handoff takes of an idle instance.

No save follows a flush that emitted nothing, because it decided no input. No save follows a
callback that failed: the instance is discarded, and the newest save already holds the state the
next instance restores. No save follows a callback that asked for a new lifetime, because the state
it would save is the state the reset discards.

### Stages

1. **Output.** The callback's output is validated as a whole and dispatched to its relays.
2. **Authority.** Before the guest saves, the owner confirms that the placement is current and that
   the committed schedule still has this node execute the processor. A branch whose generation or
   ownership has moved on is refused here, before anything is saved. So is the branch of a processor
   that a [forced recovery took away](#forced-recovery) from this node, from the moment the node
   starts to apply that schedule.
3. **Save.** The guest saves with `nervix_dump_state`, and the bytes it returned become the branch's
   newest save under the next revision. The owner keeps that one buffer, and a new instance, the
   write to the disk, a description and a backup all read it where it is.
4. **Release.** The acknowledgements the callback held back are released, and the branch runs its
   next callback.

Nothing in these stages waits for a disk or for another node. The guest's own save is its work,
under `MAX FUEL` like any other operation. While a guest saves, the branch reports every input the
callback holds back alive to its ingestor every committed `REMOTE_ACK_ALIVE_INTERVAL`, 100
milliseconds by default, as a remote receiver reports an acknowledgement it holds; the save reads
the interval once it is under way and keeps it until it ends. An ingestor whose `ACK TIMEOUT` is
shorter than a large save therefore does not time those inputs out and send them again, whether it
runs on the owner's node or on another. Input the guest keeps undecided past its callback is not
held for a save and is not reported alive.

### Copies

A snapshot task of the branch copies its newest save outward. Every kind of branch state has this
task, and [Saving State](./shutdown.md#saving-state) describes what it does for all of them. It runs
under the runtime, so it still makes the last write of a branch whose own task is gone. For a guest
it works like this:

- **To the replicas.** The first save after an offer wakes the task, which offers the newest save to
  the replicas no sooner than `--runtime-state-publication-interval`, one second by default, after
  its previous offer. A new branch's first save is offered at once. Saves made in between are
  covered by the next offer, and a branch that saves nothing holds no timer.
- **To the disk.** The task writes the newest save when `RUNTIME_STATE_SNAPSHOT_INTERVAL`, thirty
  seconds by default, has passed since its previous write and the disk lacks a save it offered.
- **When a [`SYNC`](./domains-and-time.md#saving-a-domain-on-request) asks for it** the task offers
  and writes the newest save at once. A callback that runs at that moment may have dispatched its
  output already, so the task waits until it has ended and writes its save as well.
- **When the branch stops** the task writes the newest save once more, whether or not it was
  offered, and a graceful stop of the domain waits for that write. An enforced stop leaves the last
  write as it was.

A slow write or a replica that takes nothing refuses no input, discards no instance and changes
nothing in memory, and a replica takes the newest save once it is ready again. A write or a
synchronization the node's database fails is a [local database
failure](./shutdown.md#local-database-failures): the node stops at once, as for every kind of state,
and the branch's next owner continues from its newest copy.

One save of a branch is written at a time, and a write always takes the newest one, so a branch
holds its newest save and at most the one being written. Both count in the state line of the node's
memory, by the size of the buffer the guest returned, for as long as anything still reads them.

Each write replaces the branch's previous checkpoint: the state store writes the save in chunks of
at most 64 KiB and then selects it with its header, removes the revision-index entry of the
checkpoint it supersedes and adds its own in the same batch, so a branch's stored state stays one
checkpoint and one index entry however often it is saved. A write that is cut short leaves the
previous checkpoint selected. The writes are not synchronized to the disk one by one, as no periodic
checkpoint is; see [What Is Forced To Disk](./shutdown.md#what-is-forced-to-disk). [Generation
Storage](./backup-and-restore-architecture.md#generation-storage) describes the index the store
keeps.

### Replicas

A replica takes the processor's offers while the offering node is the owner its schedule names and it
keeps the processor's branches; otherwise it answers that it is not ready, and says it is ready again
once it installs that schedule or starts keeping them, which has the owner offer it the processor's
changes then ([Whether a replica takes
offers](./data-plane-concurrency.md#whether-a-replica-takes-offers)). An offer of a guest state the
replica's schedule does not name is no reason to refuse: after a reset or a rebinding that state may
have ended, or the replica has not installed the change yet and looks at the branch again once it
has.

The offer wakes the replica task that keeps the processor's branches current, which asks the owner
for the checkpoint in its next round. The owner stores its newest save before it answers, unless its
disk already holds what it offered last, so a replica never learns of a save the owner could lose,
and describes the stored checkpoint by its revision, length and digest.

The replica then fetches exactly that revision over a Bulk stream in configured transfer chunks, 64
KiB by default, and writes each chunk to its own store as it arrives. The checkpoint is installed
once its byte count and digest match. A save up to the host's 64 MiB guest buffer can therefore
cross the 2 MiB replication-message limit, and no side reserves memory for all of it. The owner
offers again no sooner than one publication interval later, so the revision it described stays on
its disk meanwhile; a replica whose fetch begins later than that asks for a new description in its
next round.

The BLAKE3 digest checks consistency with the selected checkpoint descriptor. The interconnect
authenticates the peer, and placement and generation admission determine which state may be
installed. The checksum is not a signature or an independent authority to install state; its
non-security purpose is recorded in [Cryptography](cryptography.md#classification-register).

The fetch's bulk stream grants the owner a 1 MiB receive window, so the owner keeps sixteen 64 KiB
chunks in flight. A save then crosses in one round trip per window rather than one per chunk, which
matters on a loaded node, where every round trip waits for several scheduled tasks on both sides.
A larger save takes longer to reach its replicas, which makes their copies older and nothing else.
See [Cluster Interconnect](./interconnect.md#wire-contract-and-payloads) for the window and the
memory that backs it.

Lifecycle, catalog and checkpoint requests each wait for the owner's answer, time waiting for
transport capacity included, for as long as the owner and its connection live, and one that fails on
the way is sent again when the connection to the owner returns. One whose owner leaves the cluster's
live set is sent again once the owner is back, unless the replica's task stops first. The replica
installs a revision newer than the one it holds, synchronizes its storage, and only then reports it;
a replica that already holds the offered revision or a newer one reports what it holds. A report
that the owner missed because membership dropped it is sent again once the owner is back. A node
without stable storage reports nothing.

A replica compares revisions of one lifetime only. A reset starts a lifetime whose revisions begin
again at one, so the replica copies the new lifetime's first save, however many saves of the ended
lifetime it holds, and reports for the new lifetime only what it holds of it.

Each node installs the schedule of a reset on its own. A replica's node that is busy with an earlier
change, or was cut off, can be later than the owner's, and the owner tells the replica of the new
lifetime before its node knows it. The replica then copies the newest save of that lifetime as soon
as its node has installed the schedule. The branch needs no further message for that.

Each round synchronizes the owner's branch lifecycle before it installs a branch checkpoint, and a
replica installs a checkpoint only while that lifecycle names the branch. The checkpoint of a branch
that just appeared waits for the lifecycle that names it, and that of an evicted branch is not
fetched any more. A unit that brings its branches back names them to its replicas as well
([Naming a new branch to its replicas](data-plane-concurrency.md#naming-a-new-branch-to-its-replicas)),
so a replica assigned since then takes their checkpoints too, although none of them is new.

### Acknowledgement Holds

A callback's output is validated as a whole and dispatched before its save; only the
acknowledgements wait. For every input the callback decided successfully — carried into an output
row, listed as `acked`, or handled by an error arm of a route — the branch task attaches one more
share to the input's acknowledgement and owns it until the save is made. The input succeeds once
every delivery the callback made for it succeeded and that share is released. `nacked` inputs are
negatively acknowledged at once. A failed callback decides nothing: what the processor's own error
arms make of its inputs holds at once, because no save follows it. See [Saves And
Acknowledgements](./wasm-processor-guests.md#saves-and-acknowledgements).

The processor's optional `ATTACHED | DETACHED` body clause follows its complete relay inputs and
collection policy, before its resource binding. The holds gate the ingestor only on an `ATTACHED`
processor, which is the default. A `DETACHED`
processor receives its input after relay fan-out has already acknowledged it upstream, so no ingestor
acknowledgement waits for its callbacks, although its guest state is saved the same way.

### When A Save Fails

| Stage | What failed |
| --- | --- |
| `state authority check` | The placement is no longer current on this node, or the schedule no longer has this node execute the processor. A schedule the node is still applying counts when a forced recovery took the processor away. |
| `state snapshot` | `nervix_dump_state` returned a negative code, trapped, exhausted a limit, or exceeded the host's 64 MiB guest buffer. |

Whatever the processor's error arms, the failure is reported as a runtime error at its stage. Every
input the callback decided, and every input the guest still buffers, is negatively acknowledged. The
newest save stays the one before it. The instance is discarded with its buffered input, pending
output, and timeouts, and the next input for the branch recreates the guest from that save.

## Failure At Each Boundary

A required export lookup keeps Wasmtime's complete typed engine diagnostic beneath the guest-call
context. The engine's error does not implement the standard error trait, so a report frame owns
that value and renders its chain. This diagnostic carrier changes neither the guest-state
generation nor the save or acknowledgement boundary.

A save decides when an input is answered, and its copies decide what a lost owner leaves behind.
Schedule publications are authority boundaries.

| The owner is lost | The callback's inputs | The state its branch continues from |
| --- | --- | --- |
| After dispatching output, before the save | Not acknowledged; an ingestor with acknowledgements sends them again | The newest copy, which does not reflect them |
| After the save, before the release | The same | The same |
| After the release, before the save was copied | Acknowledged, and not sent again | The newest copy, which does not reflect them: these changes are lost |
| After a replica stored the save | Acknowledged | That save, on every node that takes the branch over from the copy |
| After the owner's disk took the save | Acknowledged | That save, on a restart of the owner; without a replica, only there |

In the first two rows the callback's output may already have left the node, so an input that is sent
again produces it once more. Without replicas, only the owner's storage holds a branch's
checkpoints, so recovering without that node resets the branch. [Replay, Duplicates, And
Exactly-Once](#replay-duplicates-and-exactly-once) describes what a redelivered input does.

| Authority boundary | Failure before it | Failure after it |
| --- | --- | --- |
| A reset's `Publishing` schedule is applied | The previous lifetime stays authoritative; the owner restores the branch tasks it stopped | The new generation is authoritative and cannot be rolled back; the scope stays fenced until the same request reaches `Ready` |
| A reset's `Ready` schedule is applied | The reset is committed but not usable. Input of the scope waits while the reset goes on, and is refused [once it stopped](#input-during-a-reset) | The new lifetime is usable and the scope reopens |
| A recovery attempt is recorded | Nothing is spent; the next refusal raises the lifetime again | The attempt is spent whatever the reset achieves |
| A forced recovery schedule is published | Every checkpoint stays where it was, and the next recovery prepares again | The new owner continues in the new generation from the checkpoints it staged, or without state when its preparation failed |
| A binding change is published | The previous binding and its checkpoints stay current | Every branch starts the new binding without guest state |

## Ownership Fencing

### Recovered And Moved Owners

A restarted node executes nothing until a linearizable read proves it has applied the committed
schedule, so a former owner cannot resume a branch the cluster moved while it was away. See
[Recovered Ownership Is Fenced](./shutdown.md#recovered-ownership-is-fenced). During execution, the
authority check before every save refuses a save whose placement or ownership moved on while its
callback ran, and its inputs with it.

A planned ownership handoff keeps the generation. Intake and boundary admission close first.
Affected branches remain runnable until their admitted work and requested force flush complete;
only then does the participant freeze their state for capture. Each guest that runs saves once more
as it freezes, without another flush, and the source stores the newest save of every branch, one
branch at a time. A guest that has saved nothing moves with an empty copy. From then on the source
runs no timeout of these guests, also when one falls due before its branch ends. It asks a guest
for a last flush only if a callback ran since the one before, because the guest can then keep rows
that are in no save ([Data-Plane
Concurrency](./data-plane-concurrency.md#ownership-handoff-drain-before-freeze)). The source sends
the destination a small revision, length and digest description for each branch. The destination
fetches each exact checkpoint that capture retained in the source's stable storage through the bulk
stream and verifies it before restoring the guest. A fetch or restore failure ends the move without
switching it, before the schedule changes. The replacement instances then restore the transferred
checkpoints. The destination keeps the checkpoints it prepared, under the identity of the move, for
as long as the move is recorded, and installs them when it applies the move's switch, whichever
leader wrote it; a move that ends without switching discards them on every node that applies its
end. See [The Record Of A Move](./control-plane.md#the-record-of-a-move).

### Forced Recovery

When a unit's owner is lost, the leader publishes the new owner together with a new generation
for every branch of that unit. Other partitions keep their generations, saved checkpoints and
recovery state, including when the moved unit belongs to a hard colocation group. The destination
prepares the recovery within the committed `OWNERSHIP_FORCED_RECOVERY_BUDGET`, five seconds by default: for
each branch it collects the checkpoints of the generation being replaced from its own storage and
from every other node the new schedule assigns the processor, and stages the newest valid one. A
node that liveness ended is passed over; one that lives but has not answered when the budget passes
fails the attempt instead, because it may hold the newest checkpoint. Two different checkpoints at the
same highest revision are a conflict, and the branch is reset. A branch with no surviving checkpoint
is reset, unless it is moving between partitions: the unit it comes from [still holds
it](./shutdown.md#when-the-former-owner-is-gone), and the new owner takes it over from there.
The destination restores every staged checkpoint into a guest before the schedule is
published, a promoted replica from the module it compiled while it was a replica, and activation
publishes the staged checkpoints in the new generation. `SHOW CLUSTER STATUS` reports the transition
with `state_recovery=reset` and `resets=wasm_processor:<cause>` when it reset branches.

Before selecting the first saved copy, the destination waits for its in-flight replica
confirmations and holds further confirmations to the former owner for the unit. The hold includes
the branch list and every guest save, so a guest can keep saving during preparation without the
former owner being told that a copy the prepared takeover may replace is safe. If the preparation
is discarded, the replica confirms its newest durable copies. If it installs, it never confirms
the replaced checkpoint history to the former owner. A live replica that cannot answer or transfer
its copy makes the attempt retry; absence is established only by a reply that says the copy is
absent.

Before selecting checkpoints, the destination waits for its local execution schedule to finish
installing within the same budget. The installed schedule must match the requested fingerprint and
still assign the processor to the former owner. The replica task can load its saved branch
lifecycle after that installation finishes. If the task's lifecycle is still empty when recovery
looks for it, recovery reads the exact placement's selected checkpoint from the local store. The
saved lifecycle identifies which branch checkpoints recovery can restore.

A preparation that fails, through a guest that refuses or fails to restore a staged checkpoint or a
module the destination cannot compile, makes the leader publish the recovery with recreated state:
every state component of the processor is reset with the cause `missing_checkpoint`. A preparation
whose budget passes is not a failure of that kind and resets nothing: the leader does not publish
the schedule, every checkpoint stays where it was, and the next scheduling pass prepares the
recovery again. `ON REJECTED STATE` does not govern this path. A recovery that prepares successfully
continues each branch from the newest copy that reached a surviving node. What the lost owner saved
after it is gone, although the inputs were acknowledged: normally about one publication interval of
changes, as [What Survives A Failure](#what-survives-a-failure) says. See [When The Former Owner Is
Gone](./shutdown.md#when-the-former-owner-is-gone).

A former owner that was only out of reach still runs the guest when it learns of the recovery. From
then on it saves the guest no more. What the guest makes of the input that is still on its way goes
out, and the input itself is negatively acknowledged, so its ingestor sends it to the new owner.
Where the new owner went on from a copy of the guest's state, the former one runs no timeout of the
guest any more either. Should that node fail to apply the schedule, it saves the guest and runs its
timeouts again until its next try. See [The holds of a schedule
swap](./data-plane-concurrency.md#the-holds-of-a-schedule-swap).

A leader that has just started reconciling, as the first leader after a whole-cluster restart is,
makes no automatic scheduling decision for ten seconds while any voter is neither reported live nor
declared dead, so an owner that returns within that grace keeps its work and restores its own
checkpoints instead of being failed over. See [Whole-Cluster Restart Keeps
Ownership](./shutdown.md#whole-cluster-restart-keeps-ownership).

### Stale-Node Catch-Up

A node that was away installs the committed schedule before it accepts any runtime state, and then
synchronizes only the placements that schedule names. Applying the committed schedule of a running
domain removes every stored checkpoint whose placement is no longer current: state of a generation
every branch left, state laid out by a replaced schema fingerprint, and state of a node the schedule
dropped. A reset or a forced recovery therefore never sweeps the cluster to delete old bytes:
addressing by generation makes them unreachable at once, and each node removes them locally when it
applies the schedule. The generation a reset of one branch replaced ends on the owner once the
reset's initial checkpoint is committed, and on each replica once it installs the branch lifecycle
that lists the new one.

### Why State Does Not Resurrect

A lifetime that a reset, a forced recovery, or a binding change replaced cannot become current
again:

- a generation only moves forward, and only a committed schedule hands one out;
- every checkpoint is written, served, installed, transferred, staged, and restored under the
  generation its branch runs: the one the branch's partition records as its own while the unit's
  generations still admit it, every branch's otherwise. A snapshot of a generation every branch left
  is never current, whatever revision it carries, and a replica refuses and removes a snapshot of a
  generation older than the one its branch lifecycle lists for the branch;
- a branch that moves to another partition takes only state of the lifetime that the new partition's
  node knows as the current one in both partitions, so state from before a transition of both never
  goes on in a lifetime the transition began. A reset of one branch leaves [one
  gap](#branches-that-are-moving);
- a replica records what it holds of each placement apart, and its report counts only toward the
  placement it names, so a checkpoint of a replaced generation never speaks for the current one;
- a handoff preparation activates only through the switch of the recorded move that prepared it,
  which the move's begin and switch fence against every change of the unit's record and the
  domain's Models since the move was planned, so a preparation staged before a transition cannot
  activate after it; a forced-recovery preparation is bound to the fingerprint of the unit's target
  ownership, which covers every generation the unit's record names;
- a restarted former owner is inert until it has applied the committed schedule, and a save of a
  branch whose generation moved on is refused before the guest is asked for it;
- every save names the lifetime of the branch that made it, and a guest continues only from a save of
  its own branch lifetime, so a copy of a branch that ended never becomes a later branch's state.

These fences compare generations, branch lifetimes and schema fingerprints, and they order
checkpoints within one placement by revision. A schema change keeps the generation and moves the
state to a placement with the new fingerprint, and each node removes the replaced placement's
checkpoints when it applies the
committed schedule of the running domain. A node that did not apply that schedule while the domain
ran, because it was down or the domain was stopped, keeps them. When the processor's schemas later
return to the earlier fingerprint, that placement is current again, and so is every checkpoint kept
under it: an owner that kept one restores it, a replica that kept one with a higher revision than
the owner's acknowledges each new checkpoint with the revision it already holds, and a forced
recovery selects the kept checkpoint as the newest.

## Quiescence

A WASM processor participates in quiescing like every other stateful node. An `ENTITY_PAUSE` model
change, `RELOCATE`, a drain, and a planned handoff gate the processor's input relays, force-flush
its branches, which calls `nervix_flush` and saves what it leaves behind, and wait for the
acknowledgements of the work in motion. A guest that keeps input past `nervix_flush` leaves it
unacknowledged until the branch resumes. A branch that ends instead — evicted, stopped, handed to
another node, rebuilt or replaced — ends its instance and every token it issued, so it answers each
input its guest still holds as not processed at once, naming the processor and the branch, and an
ingestor with acknowledgements sends it again. See [ALTER Lock And Quiesce
Classification](./control-plane.md#alter-lock-and-quiesce-classification) and [Quiesce
Flush](./wasm-processor-guests.md#quiesce-flush).

A reset gates more narrowly: its branch-selective relay gate holds back only dispatches to the
selected scope, and sibling branches keep running. See [Dispatch-gate
engagement](./data-plane-concurrency.md#dispatch-gate-engagement).

## Coordinated Reset

A coordinated reset replaces the lifetime of one scope of one WASM processor: the explicit
unparametrized instance, one branch, or every branch. One operation on the leader
serves every trigger.

| Trigger | Reason reported | Request reference | Entry |
| --- | --- | --- | --- |
| `RESET WASM PROCESSOR ... STATE` | `TRANSACTION` | The statement's command execution reference | An ordered transaction step |
| A guest request | `GUEST` | `wasm-guest-reset.` followed by a digest of the domain, processor, branch, and generation | The owner hands the request to the leader |
| Rejected-state recovery | `REJECTED_SNAPSHOT` | `wasm-recovery.<generation>.` followed by the branch fingerprint or `unparametrized` | The owner raises the refusal to the leader |

`OPERATOR` names a reset requested of the coordinator directly rather than through a transaction; no
public interface issues one.

### Admission

A Plexus reset names its processor and scope, and acts on the domain its transaction is bound to:
the session's active domain, or the domain `BEGIN` bound. A guest request and a rejected-state
recovery start on the owner, where there is no session, and carry their domain with them.

The leader admits a reset only when the domain exists and is running, the processor is scheduled
with an owner, and the scope matches the processor's declaration: `UNPARAMETRIZED` only for an
unparametrized processor, and a branch or every branch only for a parametrized one. A branch is named with
`FOR BRANCH KEY { field = literal, ... }`, using exactly the declared branch-key
fields with exact typed values, and it must be a branch the owner is running. While a branch [moves to
another partition](#branches-that-are-moving), that is the owner of the partition it moves to. The
reset of that one branch is therefore refused until the branch has arrived there. The reset takes the
domain's exclusive alteration lock, so a concurrent
reset, lifecycle, model, placement, handoff, or rebinding operation is rejected rather than queued.
While a reset of the processor is `Publishing`, only the same request can proceed, and reusing a
request reference with a different scope or reason is rejected.

### Phases

1. **Gate.** The leader engages the reset's branch-selective gate on every live node for each input
   relay of the processor, bound to its coordination identity and scope, and waits for dispatches
   already admitted to that scope. It asks the nodes one after another, a node that sends batches
   into such a relay owned by another node before that owner
   ([Data-Plane Concurrency](data-plane-concurrency.md#dispatch-gate-engagement)). The gate holds
   back new input alone. What a relay accepted before still flows to the owner, and [waits
   there](#input-during-a-reset).
2. **Prepare.** The owner stops each selected branch at its callback boundary through the
   processor's command lane. The input that has reached the owner drains first, and completed
   callbacks with their buffered output are finalized once through the ordinary output, save, and
   acknowledgement paths. Work suspended on a materialized dependency is discarded and negatively acknowledged, and
   the old timeout handles are cancelled. The owner then creates a fresh instance for every selected
   branch, initializes it without `nervix_load_state`, and keeps its first save in memory. A failure
   here restores the stopped branch tasks and releases the gate; the previous lifetime goes on. The
   preparation waits for no disk either. The last write of a stopped branch goes on beside it, and
   stores nothing once the reset is published. The preparation runs on a task of its own beside the
   processor's unit, so the unit keeps taking the input of the branches outside the scope and
   answering its other commands while it runs ([Control Commands Beside Data
   Work](./data-plane-concurrency.md#control-commands-beside-data-work)).
3. **Publishing.** The leader commits the schedule that hands out the next generation and records
   the reset with its request, scope, reason, the generation it begins and the `Publishing` phase. Only the runs that hold the
   gate can activate it, so the commit is refused once one of them ended or the record of a unit of
   the processor changed, and the reset then fails like one that could not prepare. Once this schedule
   is applied the old checkpoints are unreachable and the reset cannot roll back. The coordinator asks
   every live replica to install the new placement before it asks the owner. A node learns of a commit
   a moment after the leader, and an owner that is asked before that has nothing new to install, so the
   coordinator asks it only once its node has applied the commit. It orders this activation
   itself rather than waiting for the ordinary cluster runtime-revision barrier, because an owner
   that cannot start its fresh guests is the node that would keep that barrier incomplete. Each node
   also installs the committed schedule on its own as soon as it can, so an owner may begin the new
   lifetime before a slower replica knows it ([Replicas](#replicas)).
4. **Start.** For a reset of one branch, the owner of the branch's partition first records the
   generation the reset began in the branch's entry, saves it with its registry and publishes it in
   its branch table before it answers; the reset is final once that owner has saved it, and waits
   for no replica of it. The unit asks for the record on a task of its own and keeps answering its
   other commands meanwhile. Then, for each selected branch, the owner makes the fresh instance's
   first save, which names the branch's lifetime, the newest save of the new generation, in memory,
   and starts the branch's new task in that generation. It waits for no replica and for no disk. The
   new lifetime's lifecycle and first saves reach the replicas and the disk afterwards, as those of
   any branch that appears. For an every-branch or unparametrized reset, or once a one-branch
   reset's partition entry has reached a surviving node, an owner lost before the first copy leaves
   the new lifetime empty, which is the same state: the next owner initializes a fresh guest in it;
   if the partition owner's node is also lost before its replicas hold a one-branch reset's entry,
   the promoted replica still lists the branch's earlier generation and can continue from its last
   save of that generation. Only the guest is new: the branch keeps its place in its partition, with
   its idle time and its share of the branch limit. Once the branches run, the owner ends the guest
   state of the generation a reset of one branch replaced.
5. **Ready.** The leader commits the same reset as `Ready` and activates it in the same order while
   the scope is still gated. It releases the gate only after the owner has carried the phase out, so
   an owner that learns of the commit late still finds its gate closed and keeps [the input that
   waits there](#input-during-a-reset).

The coordinator waits for an owner that is behind until the gate opens at `ENTITY_GATE_DEADLINE`. The
reset ends all the same: the leader commits `Ready` without that owner, and the owner carries both
phases out once it has caught up.

Sibling branches run throughout. A restart, a leader change, or an owner recovery reads the
published phase and keeps the scope fenced. A reset does not touch the domain clock: it changes no
lifecycle generation, mapping, authority, or frontier, and no deadline armed by the replaced instance
fires in the new lifetime. See [Execution-Time
Snapshots](./domain-clock.md#execution-time-snapshots).

### Input During A Reset

The gate stops new input of the scope at the relays, but what they accepted before can still reach
the owner while the reset runs. The owner keeps that input in its order, and what becomes of it
depends on how the reset goes on:

| The reset | The input of its scope that waits |
| --- | --- |
| Reaches `Ready` | Runs once, in the new lifetime |
| Fails before `Publishing` and is given up | Runs once, in the previous lifetime |
| Stops on the way, neither `Ready` nor given up | Is negatively acknowledged, and so is every further input of the scope until the reset goes on |

A reset has stopped once its gate is open although the owner has yet to complete it or give it up.
That takes a genuine failure after `Publishing`, a leader that is lost before it finished, or a reset
that takes longer than `ENTITY_GATE_DEADLINE`. After a lost leader, the next one goes on with the same
request, and an owner that had only learned of the reset too late goes on by itself. A reset that was
reported as failed [is not taken up again](#failure-and-retry). Input kept
while a reset is stopped would fill the relays, and the request that goes on could not close their
gate behind it. An ingestor with acknowledgements sends the refused input again.

An owner that ends during a reset refuses the input that waits in the same way, for example when its
node stops or a forced recovery has given the unit to another node. It does so as soon as it learns
that it ends, because its node goes on with the reset only after the change that ends it. Dropping
the processor releases that input as done, like everything else the processor holds.

What waits is bounded by what the relays keep. Once as many batches wait as the processor's input
relays may buffer for the unit (their `CAPACITY`), the owner leaves all further input in the relays
until the reset has ended, the input of sibling branches included. While the owner is still
preparing, one batch that waits is enough for that, until the preparation has ended.

### Branches That Are Moving

After a [change of the partition count](./partitioned-branches.md#repartitioning), a branch whose key
belongs to another partition now moves there, with its guest state. A reset of every branch covers
such a branch wherever it is at that moment, and does not wait until the move has ended:

| Where the branch is when the reset reaches it | What happens |
| --- | --- |
| In its former partition | The reset replaces its guest there, as for any other branch. From the start of the preparation until the fresh guests have started, or the reset was given up, a partition hands over no branch of the scope. A move that asks meanwhile waits, and then takes the branch over in the lifetime it has by then |
| On its way: handed over, and not started in its new partition yet | The state under way belongs to the lifetime that ends. The new partition starts no branch of the scope while the reset replaces the guests there. After that the branch starts with a fresh guest. When the reset was given up, it starts with the state it brought |
| Started in its new partition | The reset replaces its guest there, as for any other branch |

The records that wait for the branch to arrive wait for the reset as well. After both have ended,
each of them runs once, and in their order.

The branch keeps its state whatever [generation numbers](#generations) the two partitions are in, so a
reset that ended before the move doesn't touch it. What decides is whether the state is of the
lifetime that its former partition is in now. Each node installs the schedule of a reset on its own,
so one of the two partitions can learn of a new lifetime before the other:

- When the former partition knows it first, the state it hands over waits until the new partition's
  node has installed the same schedule.
- When the new partition knows it first, it leaves the state it was handed behind and asks for the
  branch again. After a reset of every branch the former partition has nothing left to hand over, and
  the branch starts with a fresh guest. After a forced recovery of the former partition, its next
  owner hands over the state it recovered.

A reset of one branch begins a new lifetime only in the partition the branch belongs to now. Right
after a move, the former partition still keeps its copy, until it hears that the new one has stored
the branch. Until [WASM State 2-12](https://app.clickup.com/t/1k5v1m79bru), a crash of the new
partition's owner in that moment can bring the branch back from that copy, with state from before its
reset. A reset of every branch begins a new lifetime in both partitions and has no such gap.

A reset does not wait for a branch whose start waits for memory either, since it may need that memory
for its own fresh guests. The start is given up and begins again after the reset.

The gate in phase 1 waits for the batches that a relay is handing over at that moment. When so many
records wait for a moving branch that the processor takes no further batch, the gate waits for the
move too. If that takes longer than `ENTITY_GATE_DEADLINE`, the reset fails and has changed nothing.

### Failure And Retry

A genuine failure before `Publishing` reports an ordinary reset failure, and the previous lifetime
stays usable. A genuine failure after it reports that the reset was committed but its new lifetime
is not usable. Loss of Raft leadership while publishing is an interrupted application attempt,
rather than a terminal reset failure. The durable transaction step stays applying under the same
request reference. Recovery checks the committed schedule before preparing or publishing again:
an unpublished preparation is aborted, and an already published generation is resumed.
Recovery of an applying reset uses the same request reference to start the branches that have not
started and to publish `Ready`, without advancing the generation again. A Plexus reset
completes only at `Ready`; its transaction
step is recovered with its original execution reference after a leader change, a lost reply returns
the retained outcome, and an expired reference cannot start another reset. A definitive failure is
also retained: replaying that command returns its failure. See [Coordinated WASM
Reset Publications](./consensus-storage-and-replication.md#coordinated-wasm-reset-publications),
[Command Completion](./command-completion.md#lifecycle-and-ownership), and [Coordinated WASM
Guest-State Reset](./control-plane.md#coordinated-wasm-guest-state-reset).

A reset that was reported as failed can leave its scope stopped: one that failed after `Publishing`,
and one that ran into `ENTITY_GATE_DEADLINE` after an owner had begun to prepare. Nothing takes such a
reset up again. The owner keeps refusing the scope's input, every other reset of the processor is
refused, and a change of the partition count stays open. [Binding the processor to another version of
its module](#rebinding-and-rollback) ends that and starts every branch without guest state; the same
module uploaded as a new version is enough. Restarting the owner's node ends it only while the reset
has not reached `Publishing`, and then the previous lifetime goes on.

## Guest-Requested Reset

The host answers `nervix_request_state_reset` with `0` while `nervix_process_batch`,
`nervix_on_timeout`, or `nervix_flush` runs, and with `-9` during every other operation, which
schedules nothing. An accepted request is terminal for the callback that made it, whether the
callback then succeeds or fails:

- output the callback emitted is discarded;
- every input the branch holds, including input the guest still buffers, is negatively acknowledged;
- nothing is saved;
- the instance is dropped with its pending timeouts;
- effects earlier callbacks published stand.

The branch then fences itself: it refuses, and negatively acknowledges, every input until the reset
stops its task, so it can never instantiate the guest again from the lifetime being replaced. The
owner holds at most one request per branch in memory and hands it to the leader, and drops it
instead when the committed schedule, or for a branch its partition's record, shows the branch has
already left the generation it was made from. The request reference is derived from the domain, processor, branch, and generation, so every
request the guests of one lifetime make is the same reset, and the first request from the next
lifetime is a new one.

A reset that fails is reported as a runtime error naming the processor and domain. If it failed
before the owner stopped the branch, the branch stays fenced, and each input it refuses states the
request again. If the owner had stopped the branch, it restored it, and the guest continues in the
lifetime that could not be replaced and asks again from its next callback. A node that stops before
a request is coordinated loses it; the instance recreated from the same lifetime's newest save asks
again. Acceptance is never proof of a new lifetime: a guest learns that only by being initialized
without a restore. See [Guest-requested reset](./wasm-processor-guests.md#guest-requested-reset).

## Rejected-State Recovery

A guest's verdict on the snapshot it is handed is `-7`, when it cannot decode the snapshot envelope,
or `-8`, when it refuses the application state inside it. `ON REJECTED STATE PRESERVE`, the default,
keeps the refused snapshot: every later instance of the branch is handed the same revision and
reports the same failure until a reset or a binding change replaces the lifetime. `ON REJECTED STATE
RESET` replaces the refused lifetime once. No other failure reaches the policy, so compilation,
initialization, fuel, memory, trap, storage, replication, and authority failures never discard state
through it.

The owner raises a refused lifetime once per placement and holds the raise until it is answered; at
most 32 distinct refused lifetimes wait on one node, and a refusal beyond that is raised when the
branch is refused again. A branch's attempt is its partition's record, kept in the entry of the
branch's lifetime, so the owner of the branch's unit:

1. refuses the recovery when the processor's policy is not `RESET` or the domain is not running, and
   does nothing when every branch has already left the refused generation;
2. asks the owner of the branch's partition to record that this refused lifetime is spending its
   one attempt, before anything is reset. The partition's owner finds the attempt already recorded,
   or answers that there is nothing left to discard when the branch began a later generation of its
   own or its lifetime ended, and saves and publishes the record before it answers;
3. has the leader run the coordinated reset under the reference derived from the branch's
   fingerprint and the refused generation;
4. asks the partition's owner to record what the attempt achieved.

The unparametrized execution's attempt is the schedule's: a node that is not the leader forwards the
raise, and the leader records the attempt in the committed schedule, runs the reset and records what
it achieved. The attempt of a branch ends with the branch's lifetime, as a returning key starts with
its budget unspent.

A refusal or failure is reported as a runtime error naming the processor and domain.

| Recorded outcome | Meaning |
| --- | --- |
| `attempted` | The attempt is admitted and its reset has not reported yet. A resumed attempt drives the same reset. |
| `recovered` | The reset published a fresh lifetime and the branch resumed on it. A later refusal of that lifetime is a new failure with an attempt of its own. |
| `failed` | The attempt ended without a usable lifetime. The budget is spent; the branch keeps reporting its refusal instead of resetting again on every record. |

A reset that fails after `Publishing` leaves the scope fenced exactly like any other committed but
unusable reset. The attempts are control-plane state, so a restart, a leader change, and an owner
change read the same budget, and a binding change clears them because it starts every lifetime anew.
Only an instance the owner creates for live work raises a refusal: a planned handoff whose
destination is refused fails, and a refused forced-recovery preparation resets the processor as
described in [Forced Recovery](#forced-recovery). See [Recovering A Rejected
Snapshot](./wasm-processor-guests.md#recovering-a-rejected-snapshot).

## Rebinding And Rollback

A generation belongs to the module binding it was published for: the resource, its pinned version,
and the module file. A model change that binds another one starts a new generation for every branch
in the publication that commits it, which supersedes every branch's own, clears the processor's
latest reset and its recovery attempt, starts every branch's budget again,
and the replacement instances initialize from the new module without guest state. No state is
migrated between module versions. A change of the execution limits, the error arms, or the
rejected-state policy, and a rebinding that leaves the version unchanged, keep every generation.

The leader compiles the candidate module before the change commits, and activation prepares the
same pinned module from the committed schedule's typed resource plan. Running builds and entity
swaps prepare it before replacing execution; a retained compiled module is reused. The prepared
processor revision also includes the schedule's guest-state generations, so a reset or rebinding
cannot reuse a plan from the previous lifetime. A module that does not compile rejects the whole
statement before any effect,
while the previous binding and its checkpoints are still current. A rebinding is `ENTITY_PAUSE` for
a running domain: the processor and its downstream pause and each branch is flushed. A rebinding in
a stopped domain publishes the new generations as well, so the processor starts without guest state.
A reset after a rebinding starts another lifetime on the rebound module, and `DESCRIBE WASM
PROCESSOR` never presents a reset of the previous binding as a reset of the new one. See
[Classification And State Effects](./resource-versions.md#classification-and-state-effects).

## Shutdown And Restart

A graceful stop waits for a WASM branch's callback, its output and its save in memory included, as
work in motion. Once the branch's task has ended, its snapshot task writes the newest save, and the
stop waits for that write, so a start after it continues from the state every answered input left.
Runtime teardown waits for each processor task, and each processor task for each of its branch
tasks, until it has finished the work in its hands, with no limit of its own. A branch task never
outlives its processor task: one still in its callback when an enforced stop or a forced exit ends
its processor is ended with it, its unreleased acknowledgements are negatively acknowledged, and a
restart finds the newest save that was written before that. See [Saving What The Node
Holds](./shutdown.md#saving-what-the-node-holds).

A restarted node reopens each branch at the newest checkpoint on its own storage under the identity
the committed schedule publishes. After a graceful stop that is the newest save; after a crash it is
the last one the node wrote. A reset interrupted before `Publishing` leaves the previous generation
authoritative; one interrupted after it resumes the new generation on restart. Guest reset requests
and raised recoveries do not survive a restart; the next callback or refusal raises them again, and
a spent recovery attempt stays spent. See [What Survives](./shutdown.md#what-survives) for the kinds
of ending and the state each keeps.

## Replay, Duplicates, And Exactly-Once

Once an ingestor has received a successful acknowledgement for an input, the guest state that
reflects the input is saved in the memory of the branch's owner, and every later instance on that
owner continues from it. A stop, a restart, a move and a backup carry it on. That is not an
exactly-once guarantee for the guest or for external delivery:

- after a crash, or once its owner is lost, a branch continues from an older copy. An input answered
  after that copy is not sent again, so the state skips it, although its output may have been
  delivered;
- output is dispatched before its save, so an emitter can publish output whose input is later
  negatively acknowledged and redelivered, and the redelivered input produces it again;
- the state a branch continues from can already reflect a redelivered input: a guest counts buffered
  input as it accepts it, and a save can reach the disk or a replica before the acknowledgement of
  its inputs reaches their source;
- an ingestor that keeps redelivering while no owner accepts the input can deliver it to the recovered
  branch more than once;
- after a failover, a guest's output can reach a survivor that has not yet started the consumer it
  now runs; that survivor refuses the output, so the input the guest already accepted is negatively
  acknowledged and redelivered, once for every refused attempt (see [Planned Ownership Handoffs And
  Failover](control-plane.md#planned-ownership-handoffs-and-failover));
- an ingestor without acknowledgements redelivers nothing, so it also loses the input whose callback
  had not completed.

A guest therefore applies a redelivered input again unless it recognizes the input itself, and
exactly-once external effects need an emitter whose writes are idempotent. See [Recovery, Replay And
Duplicates](./wasm-processor-guests.md#recovery-replay-and-duplicates) and [ACK Semantics And
Effective Delivery](./emitters.md#ack-semantics-and-effective-delivery).

## Observability

`SHOW WASM PROCESSOR <name> STATE` reads a processor's guest-state facts through the typed [state
inspection envelope](./state-inspection.md) every `SHOW ... STATE` statement shares, with the same
optional clauses:
`FOR ALL BRANCHES`, `FOR UNPARAMETRIZED` or `FOR BRANCH KEY { ... }` selects branches, `LIMIT n`
bounds the branch entries of one reply and `AFTER '<continuation>'` resumes after the last entry of
an earlier reply, and `FORMAT TEXT` (the default) or `FORMAT JSONL` picks the rendering. An omitted
selection reads every branch. The page names the pinned module (`wasm_binding`: resource, version
and file) and lists every execution unit of the processor with its owner, replicas and read origin
and these typed facts:

| Unit fact | What it holds |
| --- | --- |
| Default generation | The lifetime of every branch that has not started one of its own |
| Latest reset | Its request reference, scope, phase, reason, the generation it published for its scope, and its readiness |
| Counts | Every selected branch entry; the selected branches that run in the unit, and how many of them have saved nothing in their current lifetime yet, made a newest save the owner's disk does not hold, made one an assigned replica does not hold, or failed their latest save; and the selected recorded recoveries by outcome. All of them include entries beyond the page, and one branch can count under several |
| Revisions | The newest published and persisted revision among the selected branches, and the newest replicated revision of each assigned replica in the schedule's order. Every branch counts its own saves, so each figure is a maximum over branches and never a revision the whole unit stands at |
| Branch entries | One per selected branch that runs in the unit or has a recorded rejected-state recovery, in branch order: the branch fingerprint (absent for the unparametrized execution), the generation, the published and persisted revision, the replicated revision of each assigned replica, whether the latest save failed, the recovery's refused generation, rejection, request reference and outcome, and the guest-state description of a branch that runs |
| Guest-state description | What the guest's [`nervix_describe_state`](./wasm-processor-guests.md#state-description) rendered of the branch's newest save on a scratch instance: the generation and revision it restored (no revision when the lifetime has saved nothing yet), and either each section's name, its fields with their types and optionality, and its row count, or the failure of the render with its stage and [diagnostic](./wasm-processor-guests.md#failure-diagnostics). Every field is reported sensitive and no value is carried, because guest state is always sensitive |

An evicted branch runs in no unit, so nothing is listed for it. Its guest state ends with the
branch.

The envelope's counts report a WASM unit's selected branches under `branches`; a WASM processor has
no row sections, so `rows` and `bytes` are zero. The text rendering prints, per unit, the summary
lines `DESCRIBE WASM PROCESSOR` prints followed, per returned entry, by one
`checkpoint branch=<fingerprint> generation=<g> published_revision=<r> persisted_revision=<r>
replicated_revisions=<node>:<r>,… latest_save_failed=<true or false>` line, with `none` for a
revision that does not exist yet and `-` for a unit without replicas, one `rejected state recovery:
branch=<fingerprint>` line, and the guest-state description: a `guest state branch=<fingerprint>
generation=<g> revision=<r>` line that states `values withheld, guest state is always sensitive` or
names the failed stage and its diagnostic, and one `guest section branch=<fingerprint> name=<name>
rows=<n> fields=<field> <TYPE>` line per section, with `OPTIONAL` after an optional field's type. In
JSON Lines, each line contains one record. A `read` record names the processor, its pinned binding
and unit count. Each `unit` record carries its facts and counts, followed by one `branch` record per
completed entry. Each branch has a continuation that resumes after it. The final `complete` record
carries the complete counts and the page's continuation when more entries remain. Guest descriptions
carry the restored generation and revision, the `described` or `failed` outcome, and the sections or
failure.

Guest state is always sensitive. A WASM guest can hold anything, including private keys it derives
itself, and Nervix cannot tell which part of its state derives from sensitive data, so no read ever
carries a value a guest described, whatever the processor's inputs and branch key are: a section
reports its name, its fields and their types, and its row count. There is no clause that reveals the
values; a separate permission to read guest-state values will come later.

The owner renders the description of every entry the page returns on a scratch instance: it
instantiates the pinned module, initializes it with the branch's configuration, restores the
branch's newest save from memory, calls `nervix_describe_state`, validates the sections like emitted
output, and discards the instance. The render runs behind the node's data-path semaphore under the
processor's `MAX FUEL`, `MAX MEMORY` and `MAX TABLE ELEMENTS`, the host's guest buffer limit and the
read's deadline, and charges the size of the save it restores, with the scratch guest's memory and
table, to the node's state-read memory while it runs. It never touches the instance that processes
input, takes its execution lane, or makes a save. A render that fails or traps before the deadline
reports its failure within that entry. It leaves the live instance, its saves
and error arms alone. A page carries at most the node's `state-inspection-max-sections` guest sections.
An entry whose description alone exceeds the complete reply's bounds carries a failed description.
A page ends before an entry that exceeds its remaining room and supplies a continuation.

The read has one deadline. Owners pass completed entries to the serving node as they finish, and
the serving node passes them on immediately. The deadline ends unfinished work and the record
stream. A reader keeps the records it already received and can resume using the last completed
branch's continuation. An interrupted command reports its typed refusal without claiming complete
counts.

| Signal | What it shows |
| --- | --- |
| `DESCRIBE WASM PROCESSOR <name>` | The pinned `resource`, `resource version`, and `file`, the `rejected state policy`, and per unit `state default generation`, the latest reset as `state reset: <PUBLISHING or READY>, <scope>, generation <n>` with its reason, readiness and request, a `rejected state recoveries` summary when any is recorded, the checkpoint counts, the unit's `published revision`, `persisted revision` and `replica <node> replicated revision` lines, and its live `guests` with their [`guest bytes`](./wasm-processor-guests.md#guest-memory-on-a-node) |
| `SHOW WASM PROCESSOR <name> STATE` | The unit facts above and a bounded, resumable read of branch entries with their guest-state descriptions, in text or JSON Lines |
| Client outcome | `CommandOutcome::state` carries the typed envelope of a state read beside either rendering |
| `DESCRIBE TRANSACTION` | The planned and actual effect of a transaction's `RESET WASM PROCESSOR` step |
| `SHOW CLUSTER STATUS` | A forced recovery's `state_recovery` outcome and the `wasm_processor` component it reset with the cause |
| Runtime errors | Every failure in the [diagnostic shape](./wasm-processor-guests.md#failure-diagnostics), a reset that could not replace a guest-requested lifetime, and a rejected-state recovery that failed or was refused; delivered to the sessions attached to any node |
| Server log | At `info`: `WASM guest-state reset generation published` and `WASM guest-state reset became usable` on the leader, `wasm guest requested a new branch state lifetime` and `raised a refused WASM guest-state lifetime for recovery` on the owner, and `WASM rejected-state recovery admitted` and `WASM rejected-state recovery settled` on the leader for the unparametrized execution and on the branch's owner for a branch |

Both reads are read-only. The owner of each unit answers a state read from the committed schedule at
the read's control revision and what it publishes of each branch: its newest save, the revision on
its disk, and what each replica reported. It takes no branch's execution lane, makes no save, and
has none offered or written, and it applies the selection, the entry limit and the description
bounds before anything crosses the interconnect. Only saves of a generation the committed schedule
still admits for their unit count, the newest of each branch, so a lagging owner or an in-flight
rebind is fenced out of the read. Each branch's recovery attempt comes from the owner's view of the
branch's partition.

A continuation holds for the processor, the selection and the pinned module it was issued under, and
names the last entry returned. The next read goes on with the entries after it, in the order of the
units and of the branch fingerprints, whatever happened to the state in between: saves and their
copies advance, branches begin and end, and a reset or a recovery starts a new lifetime. Each reply
reads one committed schedule, so two replies can show different lifetimes, and every entry names its
generation. A continuation is refused as `stale_continuation` once an alteration gave the
processor's state another identity, a rebinding gave it another module, the partition count changed,
or the [continuation secret](./state-inspection.md#sealing) was replaced.

A read over more entries than the node's `state-inspection-max-rows` capability, or
than one session reply can hold, is refused as `invalid_limit`; a read without `LIMIT` returns at
most that many entries and a continuation.

The revisions show how far the copies of a branch have come. The published revision is the newest
save in the owner's memory, and it is absent while the branch has saved nothing in its lifetime. The
persisted revision is the newest save on the owner's disk, and a replicated revision the newest one
that replica reported holding; a replica that has reported nothing to this owner reads as absent.
The two trail the published revision while a copy is on its way, and stay behind for as long as a
disk or a replica takes none, which holds up nothing. A failed latest save means the guest could not
save after its last callback: that callback's inputs were refused, and the published revision is the
save before it, from which the branch goes on.

Reset readiness is `RESETTING` while a fresh guest's first state is not saved in the owner's memory,
`AWAITING_USABLE_EXECUTION` when the selected single scope has that save but the reset is
still `Publishing`, and `READY` once `Ready` is published; an all-branches reset stays `RESETTING`
until then, because a sample of the current branches cannot prove every selected branch started.
Readiness is judged from every current branch of the unit, whatever the read selects.

Nervix exports no metric of its own for guest state. The saves a node holds count in the `state`
line of its [held memory](./metrics-and-observability.md) and, by processor, in
`nervix_graph_node_private_state_bytes`.

Checkpoint, recovery and entry counts use the vocabulary's fixed-width 64-bit archive
adapter, so an interconnect response preserves their complete native magnitude. Decoding refuses a
count the receiving target cannot represent. See [Archived Counts](./typed-states.md#archived-counts).

## Guarantees And Limits

Nervix guarantees:

1. **No answer before the save.** An `ATTACHED` WASM processor releases no successful
   acknowledgement until the guest's state, which reflects the input, is saved in its owner's
   memory.
2. **No message waits for a copy.** A slow disk, or a replica that is slow, failing or gone, delays
   and refuses no input and discards no instance. Its copy catches up once it can be made. A write or
   synchronization the node's database fails stops the node at once, as for every kind of state; the
   branch's next owner continues from its newest copy, see [Local Database
   Failures](shutdown.md#local-database-failures).
3. **A failure undoes nothing answered.** A callback that fails, or whose save fails, leaves the
   newest save in place, and the instance is discarded with everything the callback changed. The
   extra save an ownership handoff takes of an idle instance follows no callback and holds back no
   input. When it fails, the instance stays, and the handoff fails.
4. **Planned operations lose nothing.** A graceful stop, a restart, a planned move, and a backup
   with its restore continue each branch from its newest save.
5. **Branch isolation.** Every branch has its own instance, saves, holds, and lifetime; a
   reset of one branch leaves every sibling's generation and task intact.
6. **One lifetime per request.** Retrying, forwarding, or resuming a reset under its request
   reference never advances the generation twice, and a spent recovery attempt is never spent again.
7. **No resurrection by transition.** A lifetime replaced by a reset, a forced recovery, or a
   binding change never becomes current again.
8. **Strict restoration.** Only a guest's own verdict can make `ON REJECTED STATE RESET` discard a
   lifetime.
9. **Inspection leaves the branch alone.** A guest-state description is rendered on a scratch
   instance restored from the newest save and discarded afterwards; it never runs on, delays,
   latches or saves the instance that processes input.
10. **Guest-state values are withheld.** No read carries a value a guest described: guest state is
    always sensitive.
11. **A reset covers every branch of its scope.** Once it reported success, no branch runs with guest
    state from before it, a branch that was moving to another partition included.
12. **Accepted input waits for a reset.** What the processor's relays had accepted runs once and in
    order after the reset. A reset refuses only messages that wait for a materialized dependency
    ([Phases](#phases)), and input that reaches the owner while the reset [is
    stopped](#input-during-a-reset).

Nervix does not provide, and these limits apply:

- **Exactly-once processing or delivery.** See [Replay, Duplicates, And
  Exactly-Once](#replay-duplicates-and-exactly-once).
- **Guest state across module versions.** A binding change always starts a new lifetime.
- **State newer than the last copy.** A crash or a lost owner takes the changes made since the copy
  a branch continues from, and their inputs were answered; see [What Survives A
  Failure](#what-survives-a-failure).
- **One callback per branch at a time.** The branch's next input waits for the callback, for its
  output to be dispatched and for the save in memory.
- **A save of at most 64 MiB**, the host's guest buffer limit.
  The node's memory holds the newest save of every live branch, beside the memory of its instance.
- **A prepared handoff's disk use grows with its branch inventory.** The destination keeps every
  verified branch checkpoint in its state store until activation, in pieces that no memory holds;
  only the branch it restores holds its checkpoint's exact size in memory while it decodes it.
- **Loss of state without replicas.** Recovering a processor without its owner resets every branch
  whose only checkpoints were on that owner.
- **Forced recovery can reset state without a verdict.** A recovery preparation that fails
  recreates the processor's state. One that runs past its budget is prepared again by the next
  scheduling pass instead.
- **A whole-cluster restart keeps ownership** only for owners that answer the new leader's health
  probes before those have failed for the whole node-unavailability timeout, ten seconds by default.
- **A schema that returns to an earlier fingerprint** can make a checkpoint kept by a node that
  missed the intermediate schedule current again; see [Why State Does Not
  Resurrect](#why-state-does-not-resurrect).
- **A `DETACHED` processor gates no ingestor acknowledgement** on its callbacks.
- **Guest requests and recovery raises are volatile**, and are raised again by the next callback or
  refusal.
- **A description reflects the newest save**, which lags the live instance by at most the
  callback in progress, and renders the guest's state only as the guest chooses to describe it.
- **No permission reveals guest-state values yet.** A separate permission to read them will come
  later.

## Qualification Evidence

The WASM state qualification takes a replica, a disk, a guest or the owner away while interleaved
records of two branches run, on one node and on three nodes with one replica. A disk that holds
every write back and a replica that declines every offer are harness-only faults.

| Guarantee | Evidence |
| --- | --- |
| No message waits for a copy | `wasm_checkpoint_durability.feature`: a replica and a disk that take no copies hold up no answer and catch up afterwards, and losing the only replica refuses no message of a source that cannot send again; `branch_replica_catch_up.feature`: a replica that declines a guest's saves; the [simulation](./interconnect-simulation.md#whole-node-scenarios) `whole_nodes_count_on_through_a_partition_of_a_guests_replica`: the only replica is partitioned while two branches count; the external chaos scenario [`wasm-replica-loss`](./cluster-chaos.md): the only replica's container is killed under load, with a strict verdict |
| A failure undoes nothing answered | `wasm_state_qualification.feature`: a guest that traps continues from the state after its last successful callback; `wasm_processor.feature`: failed callbacks, failed saves, guest errors and refused output |
| Planned operations lose nothing | `wasm_state_qualification.feature`: an orderly restart, `STOP` and `START`, a stopped cut taken while last writes are slow, and a planned move; `backup_guest_saves.feature`: a save the disk has not taken is in the archive; `full_queue_waits.feature`: a `STOP` waits for the memory its last write needs |
| What a lost owner leaves | `wasm_state_qualification.feature`: a promoted replica continues each branch from the last copy it holds; `wasm_state_reset.feature`: it continues a reset branch from the saves of its new lifetime, and a replica that installs a reset later than its owner still copies the new lifetime; `forced_recovery_schedule.feature`: an unrelated change committed while the owner is lost and before failover publishes leaves the processor's guest-state generation untouched so the promoted replica continues each branch without resetting; the external chaos scenario [`wasm-reset-owner-loss`](./cluster-chaos.md#wasm-reset-owner-loss): the owner's container is killed after a reset under load, and no count goes back; the external chaos scenario [`wasm-change-before-failover`](./cluster-chaos.md#wasm-change-before-failover): the owner's container is killed while unrelated schema changes commit before failover, and no count goes back; `process_crash_recovery.feature`: a killed process continues each branch from its last periodic write |
| Eviction deletes guest state | `wasm_state_qualification.feature`: two branches are evicted at the branch limit, and each key that returns starts empty; the Shuttle check `shuttle_an_evicted_branch_ends_its_save_and_returns_empty` |
| Saves, copies and answers in any order | The Shuttle checks of `ReplicatedWasmProcessorState`, `WasmCallbackHolds` and `PublishedGenerations`: writes reach the disk whole and in order, a replica fetches the save it was described, a branch holds at most two saves, a reset never shows an ended lifetime's save, a `SYNC` leaves the save of every callback whose output had left on the disk, and a held input is answered once |
| No resurrection, no double reset | `wasm_state_reset.feature`: failover, retry, a lost reply across a leader change, an expired identity, rebinding, a reset that becomes ready while no copy can be made, an owner lost right after `READY`, and a reset branch that keeps running when another branch leaves its partition; the external chaos scenario [`wasm-reset-owner-loss`](./cluster-chaos.md): no count of the ended lifetime comes back |
| A reset covers moving branches and keeps accepted input | `wasm_state_reset.feature`: a branch whose move ends while the reset is prepared, a branch that is still moving when the reset ends, a record its relay accepted before the reset, and such a record on a node that learns of the reset late, each beside a sibling branch, and a reset whose gate opens before the owner's node knows of it; the external chaos scenario [`reset-moving-keys`](./cluster-chaos.md#reset-moving-keys): resets of every branch while a partition count goes up and down under load, with a strict verdict; the Shuttle checks of `ProcessorPartitionMoves` and of a claim step: a branch's build gives way to a reset, a release refused during a reset is answered after it, and a step waits for its own node to apply a reset; the Bolero target `wasm-reset-backlog`: whatever sequence of resets, claims and input reaches a unit, each row ends once and in order |
| Recovery budget | `wasm_state_recovery.feature`: preserve, recover once, and a failed fresh initialization that spends the attempt across a restart |
| Restart | `wasm_processor.feature`: guest state restored after a cluster restart and not resurrected by a returning former owner; `wasm_state_qualification.feature`: a reset committed but not usable across a cluster restart |
| Large backup and restore | `backup_guest_saves.feature`: two 40 MiB branch saves on one and three nodes, bounded bulk capture, interrupted capture cleanup, exact restored bytes and the next guest callback |
| Large saves reach their replicas | `large_wasm_state_replication.feature`: 40 MiB saves of interleaved branches reach the replica on three nodes with one replica; the interconnect check that a bulk response puts one whole bulk receive window in flight before its reader reads, backed by exactly one Transfer reservation |

The [WASM state qualification ledger](https://github.com/nervix-io/nervix/blob/main/tests/wasm-state-qualification-ledger.md)
names the executable evidence for every guarantee and what each failure leaves of a branch's state.
[State Replication 05](https://app.clickup.com/t/1k5v1m77hg0) retains the results: the tested
revisions, the commands, the chaos runs and the measurements of what a callback costs with and
without replicas.

## Retained State Assignment

A branch's guest-state owner retains its unit's assignment publication. Schedule installation
publishes the state identity with the unit's executors and replicas together, before a reset's fresh
guest can save. Every save reads that retained slot, so a replaced lifetime, a removed entity and a
node that no longer executes the processor are refused before the guest is asked to save. Removal
publishes absence before dropping registry interest, so a retained reader cannot
resurrect an assignment.

## Local Engine Capabilities

Each node explicitly configures Wasmtime from its validated local capabilities:
`--wasm-stack-bytes` bounds the stack a guest's own frames use in one call (512 KiB by default),
and each call runs on a stack of that size plus a fixed 1.5 MiB for the host functions the guest
calls. `--wasm-memory-reservation-bytes` selects the virtual address reservation per guest memory
(4 GiB on 64-bit hosts, 10 MiB on 32-bit hosts), `--wasm-memory-guard-bytes` the unmapped guard on
each side of it (32 MiB on 64-bit hosts, 64 KiB on 32-bit hosts), and
`--wasm-memory-growth-reservation-bytes` the extra address space a memory reserves when it grows
past its reservation (2 GiB on 64-bit hosts, 1 MiB on 32-bit hosts). A zero reservation permits
relocatable memory growth. These values do not change the processor's declared `MAX MEMORY`,
`MAX TABLE ELEMENTS`, fuel or recovery contract. The edge validates them before the node opens a
store, so Wasmtime is never handed a configuration it refuses.

Parallel compilation stays disabled because module compilation already occupies bounded Bulk
workers. This explicit derivation prevents nested compiler fan-out from bypassing the executor.
See [Node Settings](node-settings.md#engine-and-connector-host-capabilities) for environment
variables and validation.

Epoch tick interval, deadline ticks, invocation buffer capacity and optimization are explicit
runtime capabilities, as is the recovery request queue. Their defaults remain 1ms, one tick,
64MiB, optimization enabled and 32 requests. These do not change
the processor's language-level linear-memory contract or what this chapter says of its state. See
[Data-Plane Runtime Policy And Capacity](node-settings.md#data-plane-runtime-policy-and-capacity).
