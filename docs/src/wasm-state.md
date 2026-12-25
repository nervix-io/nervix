# WASM State And Recovery

*Plexus, the Nervix graph definition language.*

A WASM processor runs one guest instance per branch, and each guest keeps computation state
that Nervix makes durable. The host checkpoints that state at the end of every guest callback,
confirms it with the processor's replicas, restores it into every instance it recreates, and
replaces it when a command, the guest itself, or the processor's rejected-state policy asks for a
new lifetime. This chapter defines that contract end to end: who owns each piece of state, what is
durable and what is not, how a checkpoint becomes the state a recreated instance restores, which
identity fences out every earlier lifetime, how a lifetime is replaced, and what each kind of
failure leaves behind.

The central rule is that guest state and message delivery are separate guarantees. A checkpoint
makes the guest's computation state durable before the ingestor acknowledgements it covers are
released. It does not make the guest, its output, and external emitters one transaction, so a path
through a WASM processor is at least once.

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
| Engines and infrastructure | The runtime state store | Writing a checkpoint under its placement, and the durability barrier that synchronizes the node's storage for every writer waiting on it. |
| Engines and infrastructure | The interconnect | Replica synchronization and acknowledgements, the coordination requests a reset and a recovery send, and the bounded page a unit's owner answers a state read with. |
| Decisions | Registry and scheduling | Planning a reset as a transaction step, deciding which schedule publication starts a new generation, and binding the pinned module and generation identity to that scheduled processor revision. |
| Data plane | The branch task | Running guest callbacks one at a time, holding back the acknowledgements each callback decides, and checkpointing the instance the callback leaves behind. |
| Data plane | The processor supervisor | Fencing the scope of an unfinished reset, preparing, aborting, and committing a reset on the owner, and running each branch in the generation it runs. |
| Data plane | The parametrizer partition | Recording, saving and publishing in each branch's entry the generation a reset of the branch began and the recovery attempt its refused lifetime spends, which end with the branch's lifetime. |
| Control plane | The reset coordinator on the leader | Validating a reset, gating its scope, preparing it, and publishing it through its `Publishing` and `Ready` phases. |
| Control plane | The recovery coordinator | Deciding whether a refused lifetime still has its one recovery attempt, recording the decision in the schedule on the leader for the unparametrized execution or in the branch's partition entry for a branch, and driving the reset it admits. |
| Edges | The session service and clients | Admitting a Plexus reset as a transaction step, and returning a state read's typed envelope beside its text or JSON. |

During normal execution, guest bytes stay in the data plane and state store. A backup is an
explicit control-plane export of durable checkpoints to an archive; restore installs those bytes
under the generations of the newly published schedule. The data plane executes the lifetime the
committed schedule names and never decides one.

Registered representation properties compare complete guest snapshots, SDK restore values,
archive state descriptors and stored checkpoint headers. The oracle includes every raw guest byte,
typed name, schema, branch field, generation and revision; segmented headers retain their full
length and digest. These serial conversions establish value preservation. Callback completion,
replica durability and publication ordering retain the scenario and concurrency evidence of their
production owners. The [WASM representation register](https://github.com/nervix-io/nervix/blob/main/tests/wasm-representation-coverage.md)
records each conversion, its exact oracle and the limits of its claim.

## Backup And Restore

A normal backup holds a quiesced cut for each running domain. Once intake and acknowledged work
drain, each owner applies the selected cut revision and its runtime plan, then requests a fresh
branch lifecycle checkpoint from its active supervisors before
reading durable WASM saves together with its other state from one database snapshot. The cut asks no
guest to save: the checkpoint that completed each branch's last callback is the save it archives,
so a cut never waits for a new save to reach the replicas.
The archive stores a typed descriptor for each saved branch: processor, schema fingerprint, typed
branch key and its fingerprint, generation, and checkpoint revision. Raw guest bytes occupy a
separate section with a measured length and digest. `WITHOUT PAUSE` exports the latest published
checkpoints with crash-consistent semantics; `WITHOUT STATE` omits them. Capture filters the
current scheduled identity and active lifecycle before reconstructing branch keys. A branch evicted
for its `TTL` or the branch limit takes its guest state with it, so a backup never meets the save of
an evicted branch.
The owner checks the committed generation before opening each selected save from the cut's
database view. It reads and stages one save at a time under an admitted `restore_metadata` charge
for the inline checkpoint and a bulk charge of two 64 KiB buffers beside the staged writer's output
buffer of one resolved bulk chunk, so an accepted guest save can exceed the node's bulk budget. The
raw section and its descriptor take their bytes and revision from the same read; a superseded
generation is not opened. A failed or interrupted write leaves no published archive, and retry
takes a new cut.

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
every branch's instance and is the only node that checkpoints guest state. A replica holds durable
copies of the owner's checkpoints. An ownership move for an active domain runs a guest at the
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

## What Is Durable

A guest saves only the computation state a recreated instance needs to continue: counters,
aggregates, open windows, or whatever else it derives from the input it has accepted. Everything an
instance uses to execute belongs to that instance.

| State | Where it lives | Survives |
| --- | --- | --- |
| Guest computation state, the bytes `nervix_dump_state` returns, with the lifetime of the branch that saved them | The state store of the owner and of every replica that confirmed it | A restart, and an owner loss when a replica holds it; not the branch's eviction |
| Each unit's generations, the latest reset, and the unparametrized execution's recovery attempt | The committed record of each of the processor's units | Everything consensus survives |
| A branch's own generation and its recovery attempt | Its entry in its parametrizer partition's registry, saved and replicated with it and published in its branch table; the generation also in the branch lifecycle of the processor's unit | A restart and an owner change; not the branch's eviction |
| Checkpoint revisions | Stored with each checkpoint; the owner's next revision is derived from the one it restored | With the checkpoint |
| Input the guest buffers, with its ACK tokens, row sidecars, and input-column references | The instance | Nothing; the branch's end answers each such input as not processed |
| Output groups the guest has not emitted, and output already dispatched to relays | The instance and the relays | Nothing |
| Timeout handles | The instance's host store | Nothing |
| A guest's latched error state | The instance | Nothing |
| Acknowledgements held back for a checkpoint | The branch task | Nothing |
| Guest reset requests not yet coordinated, and raised rejected-state recoveries | The owner's memory | Nothing |
| Checkpoint progress observations | The owner's memory | Nothing |
| Compiled modules | Each assigned node's memory | Nothing; recompiled from the pinned version |

A recreated instance therefore starts without buffered input, pending output, pending timeouts, or
error state. The host keeps an instance whose callback failed unless the failure exhausted `MAX
FUEL`, `MAX MEMORY` or `MAX TABLE ELEMENTS`, so a Rust SDK guest that latched into error state stays
latched, and keeps
saving its computation state, until its instance is recreated. Acknowledgement trees and tokens are
in-memory hot-path state everywhere in Nervix; see [Acknowledgement
state](./data-plane-concurrency.md#acknowledgement-state).

## Guest Lifecycle

The host creates an instance when a branch has none and work arrives for it: the branch's first
input, the first input after a callback exhausted a limit or a checkpoint failed, a node restart, an
ownership move, and a replaced lifetime. Creating one runs these operations in order:

1. The host instantiates the module into a new branch store. The guest's initial memory and table
   are charged to the node's state-read memory, and the instantiation waits for room when there is
   none; see [Guest Memory On A Node](./wasm-processor-guests.md#guest-memory-on-a-node).
2. It calls `nervix_init` with the branch configuration.
3. When the branch's committed checkpoint holds bytes, it calls `nervix_load_state` with them. A
   branch in a new lifetime has no checkpoint yet, so the instance starts from its initialized
   state.

The instance then runs callbacks: `nervix_process_batch` for input, `nervix_on_timeout` for each due
timeout, and `nervix_flush` whenever the host force-flushes the branch, which every entity or domain
pause, ownership handoff, reset preparation, and shutdown drain does. After a callback the host
drains `nervix_read_emit` and saves the instance with `nervix_dump_state`. A guest asks for a new
lifetime with the `nervix_request_state_reset` import, which the host accepts only while one of
those three callbacks is running. The ABI also requires a `nervix_reset_state` export. The host
resolves it when it instantiates a branch and never calls it: every new lifetime starts in a new
instance. It requires a `nervix_describe_state` export too, which the host calls only on the scratch
instance a state inspection creates the same way, restores from the committed checkpoint and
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
reaches the checkpoint and ACK decisions described below.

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

Every checkpoint is stored, served, replicated, transferred, and restored under a placement: the
domain, the processor, its scheduled execution unit, the branch or the unparametrized
instance, the fingerprint of the schemas the processor's records are laid out by, and the branch's
guest-state generation. A node
places guest state only under the identity derived from the committed schedule in its applied typed
execution revision, and acts on a placement only while that placement is current. The same revision
carries each unit's guest-state generations and the processor's pinned module plan through a
rebuild or owner change. A replica
acknowledgement counts only toward the placement it names. Installed replication routes retain the
same unit assignment publication as guest checkpoint execution. Reset lifecycle confirmation
retains its route, follows replica reassignment, and refuses replacement or loss of primary
ownership before declaring confirmation; neither that wait nor its announcer reads execution maps.
See [Checkpoint
Identity](./shutdown.md#checkpoint-identity) and [Membership, Consensus, And Bulk
Transfer](./interconnect.md#membership-consensus-and-bulk-transfer).

### Generations

A generation is one lifetime of a branch's guest state. Each execution unit's schedule entry holds
the generation of every branch that has not started one of its own, the newest generation the unit
has handed out, and the latest coordinated reset, which names the generation it begins. A new
generation number is always the successor of the newest one handed out, so a branch's generation
only moves forward.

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

| Event | Generation effect |
| --- | --- |
| The processor is created | Every branch starts in generation 1 |
| A reset of one branch | That branch moves to the next generation, recorded in its partition entry; every other branch keeps its own |
| A reset of every branch, or of the unparametrized instance | Every branch's generation moves to the next one, which supersedes each branch's own and also covers branches that exist only as stored checkpoints |
| A forced recovery after owner loss | Every branch moves to the next generation, in the publication that names the new owner |
| A binding change: another resource, version, or module file | Every branch moves to the next generation, in the publication that commits the change |
| A change of the schemas the processor's records are laid out by | No change; the state moves to a placement under the new fingerprint, which starts without a checkpoint |
| A planned ownership handoff, a limits or policy change, a no-op rebinding | No change |

Only a committed schedule hands out a generation, so every transition is serialized with every
other mutation of the domain through the same alteration lease or automatic-decision fence as the
schedule itself; a partition records only a generation a committed reset handed out. Reapplying a
committed schedule, after a restart or a domain rebuild, publishes nothing new.

### Revisions

The owner stamps each capture with the next revision of its placement. A revision is never reused,
including the revision of a checkpoint that failed, because this node's storage or a replica may
still hold it. An owner that restores a placement continues from the revision it restored.

Each branch keeps two checkpoints on its owner. The committed checkpoint is the last one that
reached its boundary; a live instance that the owner recreates restores it. The published checkpoint
is the newest one on the owner's stable storage; replicas fetch it, and a restarted owner reopens
it. The two differ only after a checkpoint that reached the owner's storage failed at its replicas.

## The Checkpoint

A branch runs one callback at a time, and every callback that leaves an instance behind ends with a
checkpoint of that instance:

- an input batch, whether the callback succeeded or failed;
- each due timeout callback, one checkpoint per timeout;
- a quiesce flush that emitted output;
- the checkpoint an ownership handoff takes of an idle instance.

No checkpoint follows a flush that emitted nothing, because it decided no input. No checkpoint
follows a callback whose instance exhausted a limit: the instance is discarded, the committed
checkpoint already holds the state the next instance restores, and the callback's decisions are
released at once. No checkpoint follows a callback that asked for a new lifetime, because the state
it would save is the state the reset discards.

### Stages

1. **Boundary.** Before the guest saves, the owner confirms that the placement is current and that
   the committed schedule still has this node execute the processor. The replicas the schedule
   assigns at this moment are the checkpoint's boundary; with none, which is always the case with a
   replica count of `0`, the boundary is the owner's storage alone. A branch whose generation or
   ownership has moved on is refused here, before anything is saved, persisted, or replicated.
2. **Captured.** The guest saves with `nervix_dump_state`, and the bytes are stamped with the next
   revision. The owner shares the buffer with persistence and replication rather than copying it.
3. **Locally durable.** The state store writes the checkpoint in an ordinary blocking call, never on
   the worker running the guest, and returns once a synchronization of the node's storage covers the
   write. The owner then announces the revision to its replicas.
4. **Replica confirmed.** Every replica in the boundary has the revision on its own stable storage.
5. **Committed.** The checkpoint becomes the committed checkpoint, and the acknowledgements the
   callback held back are released. Only then does the branch run its next callback.

The whole checkpoint, from the guest's save to the last replica's confirmation, has no deadline of
its own: the owner's storage and replicas that are slow while they live cost the callback latency,
never the checkpoint. A replaced replica is replaced in the wait, and only a replica plan that
shrinks below the replicas the checkpoint was captured for, or the owner losing the placement's
lifetime or ownership, fails it.

While it is under way, the branch reports every input that waits for it alive to its ingestor every
committed `REMOTE_ACK_ALIVE_INTERVAL`, 100 milliseconds by default, as a remote receiver reports an
acknowledgement it holds. The checkpoint reads the interval once it is under way and keeps it until
it ends. Two kinds of input wait for a checkpoint:

- **The inputs the callback decided**, whose success the callback holds back. The branch reports
  them as the checkpoint starts, and again every interval.
- **The inputs the guest still holds undecided.** The guest can decide none of them until its next
  callback, which waits for the checkpoint. The branch reports them from the first full interval on,
  so a checkpoint that ends sooner, as one ordinarily does, reports none of them.

A checkpoint is progress of both. An ingestor whose `ACK TIMEOUT` is shorter than the checkpoint does
not time them out and send them again while the checkpoint can still commit, whether the ingestor runs
on the owner's node or on another.

A checkpoint never holds back an input its guest keeps undecided past the callback, and the branch
stops reporting that input when the checkpoint ends. How long the guest then takes to decide is the
guest's own time: an ingestor on the same node sends the input again when nothing reported it for
its `ACK TIMEOUT`.

The replica first receives a small revision, length, and digest description, then fetches that
revision through the bulk pool in configured bulk chunks, 64 KiB by default. It verifies the complete byte count and digest
before writing the checkpoint to its own storage. A save up to the host's 64 MiB guest buffer can
therefore cross the 2 MiB replication-message limit. The bulk fetch waits for its chunks for as long
as the owner and the connection to it live.

The BLAKE3 digest checks consistency with the selected checkpoint descriptor. The interconnect
authenticates the peer, and placement and generation admission determine which state may be
installed. The checksum is not a signature or an independent authority to install state; its
non-security purpose is recorded in [Cryptography](cryptography.md#classification-register).

The fetch's bulk stream grants the owner a 1 MiB receive window, so the owner keeps sixteen 64 KiB
chunks in flight. A save then crosses in one round trip per window rather than one per chunk, which
matters on a loaded node, where every round trip waits for several scheduled tasks on both sides.
A larger save takes its replicas longer to confirm, and the acknowledgements its callback holds
back wait for them: a replica that falls behind its owner costs the callback latency, never the
checkpoint. Provision the guest-buffer capacity for the saves a processor keeps. See
[Cluster Interconnect](./interconnect.md#wire-contract-and-payloads) for the window and the memory
that backs it.

### Local Durability

The state store's durability barrier issues a ticket to every writer after its write is applied. At
most one writer runs a synchronization at a time; it covers every ticket issued before it started,
and the writers still waiting elect the next runner when it did not cover them. Branches that
checkpoint before a synchronization starts therefore share it, and those that checkpoint while it
runs share the next one, instead of queuing one each. No lock is held across the wait; see
[Bounded Synchronization Outside The Open
Path](./data-plane-concurrency.md#bounded-synchronization-outside-the-open-path).

Each guest checkpoint replaces the branch's previous one: the state store writes it inline, removes
the revision-index entry of the checkpoint it supersedes and adds its own in the same batch, so a
branch's stored state stays one checkpoint and one index entry however many callbacks it has
checkpointed. A replica installs the checkpoints it receives through the same write. [Generation
Storage](./backup-and-restore-architecture.md#generation-storage) describes the index the store
keeps.

A failed synchronization is not retried. The operating system may have dropped the writes it failed
to flush, and the database refuses every later synchronization, so from then on no write on that
node is reported durable and every later checkpoint there fails until the node restarts.

### Replica Confirmation

A replica takes an offer only while the placement is current on it and the offering node is the
owner its schedule names; otherwise it answers that it is not ready, and says it is ready again once
it installs that schedule or starts keeping the processor's branches, which has the owner offer it
the processor's changes then. The offer wakes the replica task that keeps the processor's branches
current, which fetches the checkpoint in its next round. Lifecycle, catalog and checkpoint requests
each wait for the owner's answer, time waiting for transport capacity included, for as long as the
owner and its connection live, and one that fails on the way is sent again when the connection to
the owner returns. A busy replica costs latency, never a lost checkpoint. The subsequent bulk fetch waits for its chunks the same way,
and the owner's whole checkpoint waits for the replica's confirmation for as long as the replica
lives.
The replica installs a revision newer than the one it holds, synchronizes its storage, and only then
acknowledges; a replica that already holds the announced revision or a newer one synchronizes and
acknowledges what it holds. An acknowledgement that an owner missed because membership dropped it is
sent again once the owner is back. Each
round synchronizes the owner's branch lifecycle before it installs a branch checkpoint, and the
replica refuses a checkpoint only when that lifecycle does not name the branch, as for an evicted
branch. A node without stable storage acknowledges nothing.

While the checkpoint waits, it wakes on each replica report and on each change of a state assignment
this node publishes, and rereads the unit assignment publication the branch retains. The
wait follows a replacement replica when a new schedule installs. It fails when the
schedule assigns fewer replicas than the checkpoint was captured for, and when this node no longer
executes the processor. A live replica that cannot install the checkpoint logs the refused
installation, and one whose store failed a write declines the processor's offers from then on; the
callback's acknowledgements wait for it until it confirms or the schedule replaces it.

### Acknowledgement Holds

A callback's output is validated as a whole and dispatched before its checkpoint; only the
acknowledgements wait. For every input the callback decided successfully — carried into an output
row, listed as `acked`, or handled by an error arm, a route's or, after a failed callback, the
processor's own — the branch task attaches one more share to the input's acknowledgement and
owns it for the length of the checkpoint. The input succeeds once every delivery the callback made
for it succeeded and that share is released. `nacked` inputs are negatively acknowledged at once.
See [Checkpoints And Acknowledgements](./wasm-processor-guests.md#checkpoints-and-acknowledgements).

The processor's optional `ATTACHED | DETACHED` body clause follows its complete relay inputs and
collection policy, before its resource binding. The holds gate the ingestor only on an `ATTACHED`
processor, which is the default. A `DETACHED`
processor receives its input after relay fan-out has already acknowledged it upstream, so no ingestor
acknowledgement waits for its checkpoints, although its guest state is checkpointed the same way.

### When A Checkpoint Fails

| Stage | What failed |
| --- | --- |
| `state authority check` | The placement is no longer current on this node, or the schedule no longer has this node execute the processor. |
| `state snapshot` | `nervix_dump_state` returned a negative code, trapped, exhausted a limit, or exceeded the host's 64 MiB guest buffer. |
| `local state persistence` | The write or its synchronization failed. |
| `state replication` | The schedule assigns fewer replicas than the checkpoint was captured for. |

Whatever the processor's error arms, the failure is reported as a runtime error at its stage. Every
input the callback decided, and every input the guest still buffers, is negatively acknowledged. The
committed checkpoint stays where it was. The instance is discarded with its buffered input, pending
output, and timeouts, and the next input for the branch recreates the guest from the committed
checkpoint.

## Failure At Each Boundary

A required export lookup keeps Wasmtime's complete typed engine diagnostic beneath the guest-call
context. The engine's error does not implement the standard error trait, so a report frame owns
that value and renders its chain. This diagnostic carrier changes neither the guest-state
generation nor the checkpoint or acknowledgement boundary.

A checkpoint's stages are durability boundaries, and schedule publications are authority boundaries.
Where an owner stops relative to them decides which state survives.

| The owner stopped | Its storage holds | A replica holds | A restart of that node continues from | After owner loss, the branch continues from |
| --- | --- | --- | --- | --- |
| After dispatching output, before the save | The previous checkpoint | The previous checkpoint | The previous checkpoint | The previous checkpoint |
| After capture, before local durability | The previous checkpoint | The previous checkpoint | The previous checkpoint | The previous checkpoint |
| After local durability, before every replica confirmed | The new checkpoint | The previous or the new one | The new checkpoint | Whichever the promoted node selects as newest |
| After every replica confirmed, before release | The new checkpoint | The new checkpoint | The new checkpoint | The new checkpoint |
| After the acknowledgements were released | The new checkpoint | The new checkpoint | The new checkpoint | The new checkpoint |

In every row but the last, the callback's output may already have left the node and its inputs were
not acknowledged, so an ingestor with acknowledgements redelivers them. Without replicas, only the
owner's storage holds a branch's checkpoints, so recovering without that node resets the branch.
[Replay, Duplicates, And Exactly-Once](#replay-duplicates-and-exactly-once) describes what a
redelivered input does.

| Authority boundary | Failure before it | Failure after it |
| --- | --- | --- |
| A reset's `Publishing` schedule is applied | The previous lifetime stays authoritative; the owner restores the branch tasks it stopped | The new generation is authoritative and cannot be rolled back; the scope stays fenced until the same request reaches `Ready` |
| A reset's `Ready` schedule is applied | The reset is committed but not usable, and input of the scope waits in its relays | The new lifetime is usable and the scope reopens |
| A recovery attempt is recorded | Nothing is spent; the next refusal raises the lifetime again | The attempt is spent whatever the reset achieves |
| A forced recovery schedule is published | Every checkpoint stays where it was, and the next recovery prepares again | The new owner continues in the new generation from the checkpoints it staged, or without state when its preparation failed |
| A binding change is published | The previous binding and its checkpoints stay current | Every branch starts the new binding without guest state |

## Ownership Fencing

### Recovered And Moved Owners

A restarted node executes nothing until a linearizable read proves it has applied the committed
schedule, so a former owner cannot resume a branch the cluster moved while it was away. See
[Recovered Ownership Is Fenced](./shutdown.md#recovered-ownership-is-fenced). During execution, the
boundary check at the start of every checkpoint, and the rereads of the retained unit assignment
while it waits for replicas, refuse a checkpoint whose placement or ownership moved on while its
callback ran.

A planned ownership handoff keeps the generation. Intake and boundary admission close first.
Affected branches remain runnable until their admitted work and requested force flush complete;
only then does the participant freeze their state for capture. The capture reads the completed
checkpoints without asking a frozen guest to flush. The source sends the destination a small
revision, length and digest description for each branch. The destination fetches each exact
checkpoint that capture retained in the source's stable storage through the bulk stream and
verifies it before restoring the guest. A fetch or restore failure ends the handoff before the
schedule changes. The replacement instances then restore the transferred checkpoints. See
[Planned Ownership Handoffs And
Failover](./control-plane.md#planned-ownership-handoffs-and-failover).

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
is reset. The destination restores every staged checkpoint into a guest before the schedule is
published, a promoted replica from the module it compiled while it was a replica, and activation
publishes the staged checkpoints in the new generation. `SHOW CLUSTER STATUS` reports the transition
with `state_recovery=reset` and `resets=wasm_processor:<cause>` when it reset branches.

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
recovery again. `ON REJECTED STATE` does not govern this path. When the
processor has replicas, a replica holds every checkpoint whose acknowledgements the lost owner
released, so a recovery that prepares successfully continues each branch from at least the state its
acknowledged inputs produced. See [When The Former Owner Is
Gone](./shutdown.md#when-the-former-owner-is-gone).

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
- a replica acknowledgement counts only toward the placement it names, so an acknowledgement for a
  replaced generation never satisfies the current one;
- a handoff or forced-recovery preparation is bound to the fingerprint of the unit's target
  ownership, which covers every generation the unit's record names, so a preparation staged before a
  transition cannot activate after it;
- a restarted former owner is inert until it has applied the committed schedule, and a checkpoint of
  a branch whose generation moved on is refused before it is saved;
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
its branches, which calls `nervix_flush`, checkpoint them, and wait for the acknowledgements those
checkpoints hold. A guest that keeps input past `nervix_flush` leaves it unacknowledged until the
branch resumes. A branch that ends instead — evicted, stopped, handed to another node, rebuilt or
replaced — ends its instance and every token it issued, so it answers each input its guest still
holds as not processed at once, naming the processor and the branch, and an ingestor with
acknowledgements sends it again. See [ALTER Lock And Quiesce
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
fields with exact typed values, and it must be a branch the owner is running. The reset takes the
domain's exclusive alteration lock, so a concurrent
reset, lifecycle, model, placement, handoff, or rebinding operation is rejected rather than queued.
While a reset of the processor is `Publishing`, only the same request can proceed, and reusing a
request reference with a different scope or reason is rejected.

### Phases

1. **Gate.** The leader engages the reset's branch-selective gate on every live node for each input
   relay of the processor, bound to its coordination identity and scope, and waits for dispatches
   already admitted to that scope. It asks the nodes one after another, a node that sends batches
   into such a relay owned by another node before that owner
   ([Data-Plane Concurrency](data-plane-concurrency.md#dispatch-gate-engagement)).
2. **Prepare.** The owner stops each selected branch at its callback boundary through the
   processor's command lane. A selected branch first runs the input that already waits for it, and
   completed callbacks with their buffered output are finalized once through the ordinary output,
   checkpoint, and acknowledgement paths. Work suspended on a materialized dependency is discarded
   and negatively acknowledged, and the old timeout handles are cancelled. The owner then creates a
   fresh instance for every selected branch, initializes it without `nervix_load_state`, and keeps
   its first save in memory. A failure here restores the stopped branch tasks and releases the gate;
   nothing durable has changed. The preparation runs on a task of its own beside the processor's
   unit, so the unit keeps taking the input of the branches outside the scope and answering its
   other commands while it runs ([Control Commands Beside Data
   Work](./data-plane-concurrency.md#control-commands-beside-data-work)).
3. **Publishing.** The leader commits the schedule that hands out the next generation and records
   the reset with its request, scope, reason, the generation it begins and the `Publishing` phase.
   Only the runs that hold the
   gate can activate it, so the commit is refused once one of them ended or the record of a unit of
   the processor changed, and the reset then fails like one that could not prepare. Once this schedule
   is applied the old checkpoints are unreachable and the reset cannot roll back. Live replicas install
   the new placement before the owner, in an activation ordered by the coordinator rather than the
   ordinary cluster runtime-revision barrier, because an owner whose initial checkpoint fails is the
   node that would keep that barrier incomplete.
4. **Initial checkpoint.** The owner installs the fresh branch tasks in the new generation and
   republishes the branch lifecycle that names them in it. For a reset of one branch, the owner of
   the branch's partition then records the generation in the branch's entry, saves it with its
   registry and publishes it in its branch table before it answers. The owner waits for its replicas
   to hold the lifecycle, writes each fresh instance's first save as the initial checkpoint of the
   new generation, waits for every assigned replica, and ends the generation the reset of one branch
   replaced.
5. **Ready.** The leader commits the same reset as `Ready`, every live node applies it while the
   scope is still gated, and the gate is released.

From `Publishing` until `Ready`, input of the selected scope waits in the processor's input relays,
and the new lifetime runs it; sibling branches run. A restart, a leader change, or an owner recovery
reads the published phase and keeps the scope fenced. A reset does not touch the domain clock: it
changes no lifecycle generation, mapping, authority, or frontier, and no deadline armed by the
replaced instance fires in the new lifetime. See [Execution-Time
Snapshots](./domain-clock.md#execution-time-snapshots).

### Failure And Retry

A genuine failure before `Publishing` reports an ordinary reset failure, and the previous lifetime
stays usable. A genuine failure after it reports that the reset was committed but its new lifetime
is not usable. Loss of Raft leadership while publishing is an interrupted application attempt,
rather than a terminal reset failure. The durable transaction step stays applying under the same
request reference. Recovery checks the committed schedule before preparing or publishing again:
an unpublished preparation is aborted, and an already published generation is resumed.
Recovery of an applying reset uses the same request reference to resume the missing initial
checkpoints and `Ready` publication without advancing the generation again. A Plexus reset
completes only at `Ready`; its transaction
step is recovered with its original execution reference after a leader change, a lost reply returns
the retained outcome, and an expired reference cannot start another reset. A definitive failure is
also retained: replaying that command returns its failure. See [Coordinated WASM
Reset Publications](./consensus-storage-and-replication.md#coordinated-wasm-reset-publications),
[Command Completion](./command-completion.md#lifecycle-and-ownership), and [Coordinated WASM
Guest-State Reset](./control-plane.md#coordinated-wasm-guest-state-reset).

## Guest-Requested Reset

The host answers `nervix_request_state_reset` with `0` while `nervix_process_batch`,
`nervix_on_timeout`, or `nervix_flush` runs, and with `-9` during every other operation, which
schedules nothing. An accepted request is terminal for the callback that made it, whether the
callback then succeeds or fails:

- output the callback emitted is discarded;
- every input the branch holds, including input the guest still buffers, is negatively acknowledged;
- no checkpoint is taken;
- the instance is dropped with its pending timeouts;
- effects earlier callbacks published stand, because their checkpoints completed.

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
a request is coordinated loses it; the instance recreated from the same committed checkpoint asks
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

A node's save at shutdown waits for a WASM branch's callback until its checkpoint reaches its
boundary, as work in motion, for as long as its replicas take to confirm it. Runtime teardown waits
for each processor task, and each processor task for each of its branch tasks, until it has finished
the work in its hands, with no limit of its own. A branch task never outlives its processor task:
one still in its checkpoint when an enforced stop or a forced exit ends its processor is ended with
it, its unreleased acknowledgements are negatively acknowledged, and a restart finds whatever that
checkpoint had already written. See [Saving What The Node Holds](./shutdown.md#saving-what-the-node-holds).

A restarted node reopens each branch at the newest checkpoint on its own storage under the identity
the committed schedule publishes, which covers every input its acknowledgements released. A reset
interrupted before `Publishing` leaves the previous generation authoritative; one interrupted after
it resumes the new generation on restart. Guest reset requests and raised recoveries do not survive
a restart; the next callback or refusal raises them again, and a spent recovery attempt stays spent.
See [What Survives](./shutdown.md#what-survives) for the kinds of ending and the state each keeps.

## Replay, Duplicates, And Exactly-Once

Snapshot recovery guarantees one thing: once an ingestor has received a successful acknowledgement for
an input, the guest state that reflects the input is on the stable storage of the branch's owner and
of every replica the checkpoint was confirmed by. It is not an exactly-once guarantee for the guest
or for external delivery:

- output is dispatched before its checkpoint, so an emitter can publish output whose input is later
  negatively acknowledged and redelivered, and the redelivered input produces it again;
- the state a branch continues from can already reflect a redelivered input: a guest counts buffered
  input as it accepts it, and a checkpoint that failed at its replicas, as one whose replica plan
  shrank does, stays on the owner's storage, where a replica can already hold it too;
- an ingestor that keeps redelivering while no owner accepts the input can deliver it to the recovered
  branch more than once;
- after a failover, a guest's output can reach a survivor that has not yet started the consumer it
  now runs; that survivor refuses the output, so the input the guest already accepted is negatively
  acknowledged and redelivered, once for every refused attempt (see [Planned Ownership Handoffs And
  Failover](control-plane.md#planned-ownership-handoffs-and-failover));
- an ingestor without acknowledgements redelivers nothing, and loses the input in every window before
  local durability.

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
| Counts | Every selected branch entry, the selected checkpoints of the current lifetimes by stage, and the selected recorded recoveries by outcome, including entries beyond the page |
| Branch entries | One per selected branch with a checkpoint in its current lifetime or a recorded rejected-state recovery, in branch order: the branch fingerprint (absent for the unparametrized execution), the checkpoint's generation, committed and latest revision, stage and required and confirmed replica counts, the recovery's refused generation, rejection, request reference and outcome, and the guest-state description of a branch with a checkpoint |
| Guest-state description | What the guest's [`nervix_describe_state`](./wasm-processor-guests.md#state-description) rendered of the branch's committed checkpoint on a scratch instance: the generation and committed revision it restored (no revision when the lifetime has committed nothing yet), and either each section's name, its fields with their types and optionality, and its row count, or the failure of the render with its stage and [diagnostic](./wasm-processor-guests.md#failure-diagnostics). Every field is reported sensitive and no value is carried, because guest state is always sensitive |

The envelope's counts report a WASM unit's selected branches under `branches`; a WASM processor has
no row sections, so `rows` and `bytes` are zero. The text rendering prints, per unit, the summary
lines `DESCRIBE WASM PROCESSOR` prints followed, per returned entry, by one
`checkpoint branch=<fingerprint>` line, one `rejected state recovery: branch=<fingerprint>` line, and
the guest-state description: a `guest state branch=<fingerprint> generation=<g> revision=<r>` line that
states `values withheld, guest state is always sensitive` or names the failed stage and its
diagnostic, and one `guest section branch=<fingerprint> name=<name> rows=<n> fields=<field> <TYPE>`
line per section, with `OPTIONAL` after an optional field's type. In JSON Lines, each line contains
one record. A `read` record names the processor, its pinned binding and unit count. Each `unit`
record carries its facts and counts, followed by one `branch` record per completed entry. Each
branch has a continuation that resumes after it. The final `complete` record carries the complete
counts and the page's continuation when more entries remain. Guest descriptions carry the
restored generation and revision, the `described` or `failed` outcome, and the sections or failure.

Guest state is always sensitive. A WASM guest can hold anything, including private keys it derives
itself, and Nervix cannot tell which part of its state derives from sensitive data, so no read ever
carries a value a guest described, whatever the processor's inputs and branch key are: a section
reports its name, its fields and their types, and its row count. There is no clause that reveals the
values; a separate permission to read guest-state values will come later.

The owner renders the description of every entry the page returns on a scratch instance: it
instantiates the pinned module, initializes it with the branch's configuration, restores the
committed checkpoint, calls `nervix_describe_state`, validates the sections like emitted output, and
discards the instance. The render runs behind the node's data-path semaphore under the processor's
`MAX FUEL`, `MAX MEMORY` and `MAX TABLE ELEMENTS`, the host's guest buffer limit and the read's
deadline, and charges the
size of the checkpoint it restores, with the scratch guest's memory and table, to the node's
state-read memory while it runs. It never touches the instance that
processes input, takes its execution lane, or advances a checkpoint. A render that fails or traps
before the deadline reports its failure within that entry. It leaves the live instance, checkpoints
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
| `DESCRIBE WASM PROCESSOR <name>` | The pinned `resource`, `resource version`, and `file`, the `rejected state policy`, and per unit `state default generation`, the latest reset as `state reset: <PUBLISHING or READY>, <scope>, generation <n>` with its reason, readiness and request, a `rejected state recoveries` summary when any is recorded, and the checkpoint counts |
| `SHOW WASM PROCESSOR <name> STATE` | The unit facts above and a bounded, resumable read of branch entries with their guest-state descriptions, in text or JSON Lines |
| Client outcome | `CommandOutcome::state` carries the typed envelope of a state read beside either rendering |
| `DESCRIBE TRANSACTION` | The planned and actual effect of a transaction's `RESET WASM PROCESSOR` step |
| `SHOW CLUSTER STATUS` | A forced recovery's `state_recovery` outcome and the `wasm_processor` component it reset with the cause |
| Runtime errors | Every failure in the [diagnostic shape](./wasm-processor-guests.md#failure-diagnostics), a reset that could not replace a guest-requested lifetime, and a rejected-state recovery that failed or was refused; delivered to the sessions attached to any node |
| Server log | At `info`: `WASM guest-state reset generation published` and `WASM guest-state reset became usable` on the leader, `wasm guest requested a new branch state lifetime` and `raised a refused WASM guest-state lifetime for recovery` on the owner, and `WASM rejected-state recovery admitted` and `WASM rejected-state recovery settled` on the leader for the unparametrized execution and on the branch's owner for a branch |

Both reads are read-only. The owner of each unit answers a state read from the committed schedule at
the read's control revision, its published checkpoint observations and, for the descriptions of
`SHOW ... STATE`, its committed checkpoints, without taking a branch's execution lane, requesting
synchronization, or advancing a checkpoint, and it applies the selection, the entry limit and the
description bounds before anything crosses the interconnect. Only checkpoints of a generation the
committed schedule still admits for their unit count, the newest of each branch, so a lagging owner
or an in-flight rebind is fenced out of the read. Each branch's recovery attempt comes from the
owner's view of the branch's partition. A continuation names the processor, the selection and the committed control
revision it was issued for; a resume after any later schedule change, such as a reset or a recovery
that starts a new lifetime, is refused as `stale_continuation` rather than mixing lifetimes. Checkpoint
progress inside the same lifetimes does not invalidate a continuation, because entries resume by
branch fingerprint. A read over more entries than the node's `state-inspection-max-rows` capability, or
than one session reply can hold, is refused as `invalid_limit`; a read without `LIMIT` returns at
most that many entries and a continuation.

A stage is `EMPTY` while the branch has no checkpoint in its lifetime, `CAPTURED` before local
storage, `LOCALLY_DURABLE` before its boundary is complete, `REPLICA_CONFIRMED` once it is, which
without replicas reads `0` of `0`, and `FAILED` when the latest checkpoint failed, with the previous
committed revision still current. A checkpoint the owner restored rather than took reports
`LOCALLY_DURABLE` with unknown replica counts, because its earlier boundary cannot be reconstructed.
Reset readiness is `RESETTING` while the new lifetime's checkpoint is unfinished,
`AWAITING_USABLE_EXECUTION` when a selected single-scope checkpoint is confirmed but the reset is
still `Publishing`, and `READY` once `Ready` is published; an all-branches reset stays `RESETTING`
until then, because a sample of the current branches cannot prove every selected branch completed.
Readiness is judged from every current checkpoint of the unit, whatever the read selects. Nervix
exports no WASM-specific metric.

Checkpoint stage, recovery and entry counts use the vocabulary's fixed-width 64-bit archive
adapter, so an interconnect response preserves their complete native magnitude. Decoding refuses a
count the receiving target cannot represent. See [Archived Counts](./typed-states.md#archived-counts).

## Guarantees And Limits

Nervix guarantees:

1. **No acknowledgement before durability.** An `ATTACHED` WASM processor releases no successful
   acknowledgement until the checkpoint covering it is synchronized on the owner and on every
   replica its boundary requires.
2. **Failed checkpoints change nothing committed.** A checkpoint that fails leaves the committed
   checkpoint in place, negatively acknowledges what it covers, and discards the instance. A write
   or synchronization the node's database fails instead stops the node at once, with nothing
   acknowledged; the branch's next owner recovers whichever checkpoint reached the disk, see
   [Local Database Failures](shutdown.md#local-database-failures).
3. **Branch isolation.** Every branch has its own instance, checkpoints, holds, and lifetime; a
   reset of one branch leaves every sibling's generation and task intact.
4. **One lifetime per request.** Retrying, forwarding, or resuming a reset under its request
   reference never advances the generation twice, and a spent recovery attempt is never spent again.
5. **No resurrection by transition.** A lifetime replaced by a reset, a forced recovery, or a
   binding change never becomes current again.
6. **Strict restoration.** Only a guest's own verdict can make `ON REJECTED STATE RESET` discard a
   lifetime.
7. **Inspection leaves the branch alone.** A guest-state description is rendered on a scratch
   instance restored from the committed checkpoint and discarded afterwards; it never runs on,
   delays, latches or checkpoints the instance that processes input.
8. **Guest-state values are withheld.** No read carries a value a guest described: guest state is
   always sensitive.

Nervix does not provide, and these limits apply:

- **Exactly-once processing or delivery.** See [Replay, Duplicates, And
  Exactly-Once](#replay-duplicates-and-exactly-once).
- **Guest state across module versions.** A binding change always starts a new lifetime.
- **One callback per branch at a time**, whose acknowledgements are held until its checkpoint
  reaches the last replica, however long a slow but live replica takes; a checkpoint fails only when
  its replica plan shrinks or the owner loses the placement.
- **A save of at most 64 MiB**, the host's guest buffer limit.
- **A prepared handoff's disk use grows with its branch inventory.** The destination keeps every
  verified branch checkpoint in its state store until activation, in pieces that no memory holds;
  only the branch it restores holds its checkpoint's exact size in memory while it decodes it.
- **Loss of state without replicas.** Recovering a processor without its owner resets every branch
  whose only checkpoints were on that owner.
- **Forced recovery can reset state without a verdict.** A recovery preparation that fails
  recreates the processor's state. One that runs past its budget is prepared again by the next
  scheduling pass instead.
- **A failed storage synchronization is permanent** until the node restarts.
- **A whole-cluster restart keeps ownership** only for owners that answer the new leader's health
  probes before those have failed for the whole node-unavailability timeout, ten seconds by default.
- **A schema that returns to an earlier fingerprint** can make a checkpoint kept by a node that
  missed the intermediate schedule current again; see [Why State Does Not
  Resurrect](#why-state-does-not-resurrect).
- **A `DETACHED` processor gates no ingestor acknowledgement** on its checkpoints.
- **Guest requests and recovery raises are volatile**, and are raised again by the next callback or
  refusal.
- **A description reflects the committed checkpoint**, which lags the live instance by at most the
  callback in progress, and renders the guest's state only as the guest chooses to describe it.
- **No permission reveals guest-state values yet.** A separate permission to read them will come
  later.

## Qualification Evidence

The WASM state qualification pins each checkpoint window with a harness-only pause and ends the
owner there, on one node and on three nodes with one replica, with interleaved records of two
branches.

| Guarantee | Evidence |
| --- | --- |
| Crash windows and replay | `wasm_state_qualification.feature`: the four checkpoint windows on a single-node restart, owner loss at the windows it can tell apart, a cluster stopped while its owner holds a checkpoint, and a reset committed but not usable across a cluster restart |
| No acknowledgement before durability | `wasm_checkpoint_durability.feature`, and the Shuttle checks of `ReplicatedWasmProcessorState`, `WasmCheckpointHolds`, and `DurabilityBarrier` under random, PCT, and DFS schedules |
| No replay while a checkpoint is under way | `wasm_checkpoint_durability.feature`: a checkpoint held past its ingestor's `ACK TIMEOUT` on one node and on three nodes with one replica commits its input without the ingestor sending it again. The same holds for an input the guest has not decided yet, with the processor on its ingestor's node and on another. The `WasmCheckpointHolds` Shuttle checks race the reports of both kinds of input with the end of the checkpoint and with the input's other deliveries. The external chaos scenario [slow-replica](cluster-chaos.md#slow-replica) freezes the replica's node database while the guest holds a row of each of two branches |
| No resurrection, no double reset | `wasm_state_reset.feature`: failover, retry, a lost reply across a leader change, an expired identity, and rebinding |
| Recovery budget | `wasm_state_recovery.feature`: preserve, recover once, and a failed fresh initialization that spends the attempt across a restart |
| Restart | `wasm_processor.feature`: guest state restored after a cluster restart and not resurrected by a returning former owner |
| Large backup and restore | `backup_guest_saves.feature`: two 40 MiB branch saves on one and three nodes, bounded bulk capture, interrupted capture cleanup, exact restored bytes and the next guest callback |
| Large saves reach their replicas | `large_wasm_state_replication.feature`: 40 MiB saves of interleaved branches reach the checkpoint boundary on three nodes with one replica; the interconnect check that a bulk response puts one whole bulk receive window in flight before its reader reads, backed by exactly one `bulk_window` reservation |

The [WASM state qualification map](https://github.com/nervix-io/nervix/blob/main/tests/wasm-state-qualification-ledger.md)
records crash windows, guarantees and their executable evidence.
[WASM State 11](https://app.clickup.com/t/86bc22g2q) retains the historical validation results,
audit findings and durable-checkpoint cost measurements, with their commands and tested revision.

## Retained Checkpoint Assignment

A branch's guest-state owner retains its unit assignment publication. Schedule installation
publishes state identity and checkpoint executors/replicas together before a reset callback can
checkpoint. Each callback and replica-boundary replan reads that retained slot. Replacement
lifetimes and removed entities are rejected before guest capture; losing local execution ownership
also rejects the checkpoint. The captured replica count keeps its meaning. Removal publishes absence before dropping registry interest, so a retained reader cannot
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
the processor's language-level linear-memory or checkpoint contract. See
[Data-Plane Runtime Policy And Capacity](node-settings.md#data-plane-runtime-policy-and-capacity).
