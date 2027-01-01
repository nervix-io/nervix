# Inferencer State And Recovery

*Plexus, the Nervix graph definition language.*

An inferencer that declares `STATE SCHEMA` runs a model whose state lives between invocations: a
recurrent detector, a forecaster whose residual is the score, a streaming model with a key-value
cache. The model carries that state as explicit ports, and the inferencer names it with the fields
of an internal schema. `INITIALIZE` gives every field of a fresh branch its first value, an
`INPUTS` binding `state.<field>` hands a field to a model input, and `SAVE` names the model output
that holds each field's next value. Nervix carries the record from one message of a branch to the
next. This chapter defines that contract end to end: who owns each piece of the carried
state, what is durable and what is not, how a published generation becomes a snapshot, a replica
copy, a handoff transfer and an archive section, which identity fences out every earlier
declaration, and what each kind of failure leaves behind.

Two rules shape the design. First, compute and memory are separate, as in the WASM host. The ONNX
session is compute: it holds no state between runs. The carried tensors are memory: a typed value
the branch owns, that a run takes as input values and returns as output values. Second, the state is
[saved and copied like that of every other branch](./shutdown.md#saving-state), and nothing waits
for a save. Inference releases its input acknowledgements once its output is dispatched. The state
therefore reflects every input admitted before its last saved copy, and recovery can skip inputs
admitted after it. A path through an inferencer is at least once.

There is one inferencer implementation, and carried state is a variation of it, not a second path.
Every inferencer runs its model once for each batch it admits, before any route, and a
`STATE SCHEMA` makes that run go one message at a time and carry the record from message to
message.

This chapter describes the architecture. [Inferencer](./processors.md#inferencer) owns the Plexus
statements and the user-facing account of execution, carried state and inspection; [Shutdown And
Recovery](./shutdown.md) owns the shutdown phases and what each kind of ending keeps; [Backup And
Restore](./backup-and-restore.md) owns the archive's statements, sections and limits.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | Inferencer Models and state facts | The state declaration: the state schema's name, the `INITIALIZE` value and the `SAVE` output of every field, and the `INPUTS` bindings that read a field whole; `InferencerModelFingerprint`, the identity of one model binding and its declarations; the typed state summary a description reports; the reset causes a forced recovery records. |
| Language | Plexus | The `STATE SCHEMA`, `INITIALIZE` and `SAVE` clauses of `CREATE INFERENCER` and its `state.<field>` input bindings, their canonical text and completion, `SHOW CREATE INFERENCER`, `DESCRIBE INFERENCER` and `SHOW INFERENCER ... STATE`, lowered into Models. |
| Engines and infrastructure | The inferencer snapshot frame (`src/inferencer_state_snapshot.rs`) | The one current frame: its signature, the revision it was published at and the revisions it can be stored under, the branch incarnation, ordered tensor shapes and exact float bits, the conservative footprint every bound is derived from, and typed refusals of a frame it does not recognize. |
| Engines and infrastructure | The runtime state store | Writing a snapshot under its placement, the durability barrier, the latest-snapshot index, keeping a replaced snapshot readable for as long as something holds it, and removing snapshots of a replaced placement. |
| Engines and infrastructure | The interconnect | The branch-local runtime-state kind tag `6`, its placement envelope, checkpoint descriptions and bulk fetches, unit observation for descriptions and owner pages for state inspection. |
| Engines and infrastructure | The backup archive | The inferencer state descriptor and the raw `state.bin` section of ordered little-endian `F32` bits. |
| Decisions | Registry validation and planning | The state schema reference and its field types, complete `INITIALIZE` and `SAVE` coverage, exact port shapes, distinct model ports, deterministic `INITIALIZE` values of each field's exact type, the derived snapshot bound, the model fingerprint computed once per scheduled revision, the typed state plan and the archive plan a restore must match. |
| Data plane | The branch task | The branch's native session and carried tensors, the model run of each admitted batch, installing successors and publishing a generation for each batch that advanced the state, before the batch's outputs leave the branch. |
| Data plane | The shared periodic branch-state owner | The published generations of one branch, their revision sequence, replica progress, checkpoint-catalog registration, and persistence through the inferencer snapshot codec. |
| Data plane | The described copies of a branch (`src/runtime/described_copies.rs`) | Which stored copy each replica was told of last, the turn in which the branch's stored copy is replaced, and keeping a replaced copy for the replicas that still have to fetch it. |
| Data plane | The snapshot task and the replica task | Requesting a changed branch's publication, persisting the newest publication on the snapshot interval, when a `SYNC` asks for it and once more when the branch stops, offering it, and fetching offered checkpoints onto replicas. |
| Control plane | Ownership handoff and forced recovery | Capturing the frozen publication, transferring and restoring it before activation, and staging the newest surviving snapshot or recording a reset. |
| Control plane | Backup and restore | Capturing each branch's tensors at a cut, checking their identity, and installing restored bits under the scheduled fingerprints. |
| Control plane | Observation | Composing `DESCRIBE INFERENCER` from configuration, placement and typed owner reports, and paging `SHOW INFERENCER ... STATE` from the owners. |
| Edges | The session service and clients | Returning a description as text, and a state read as the typed state inspection envelope beside its text or JSON rendering. |

The data plane never reads the inferencer Model. The decision layer converts the declaration once
into a typed state plan and computes the model fingerprint once; the branch task, the snapshot
codec and every transfer act on those typed values.

## Branch Ownership

Every branch of an inferencer has its own native ONNX session and, with `STATE SCHEMA`, its own
carried record. The branch task owns both and is the only task that changes them. The session
keeps working memory from one model run to the next only under `WORKING MEMORY RETAINED`; see
[Working memory](./processors.md#working-memory). Carried state never lives there: it enters a
run as model input and leaves as model output. A session is
loaded on the branch's first admitted batch from the one resource version the inferencer pins,
behind the node's data-path semaphore; held permits make the branch wait, because it already holds
the batch that needs the session. Every branch shares the inferencer's prepared definition: its ports, its
execution mode and the initial generation `INITIALIZE` declares. A model run moves the session into an
admitted job behind the node's data-path semaphore, and the job hands it back with the run's
outcome, so no lock guards it; a job withdrawn while it waits for a permit hands it back too. See [Execution](./processors.md#execution) and [Executor Admission And
Draining](./execution-primitives.md#executor-admission-and-draining).

An unparametrized inferencer carries one state sequence. A parametrized inferencer carries one
sequence for each branch key. The branch belongs to one partition of its
[parametrizer](./parametrization.md), and the inferencer's unit for that partition owns its tensors.
When the partition count changes, the partition the new count places a key in claims the key with
its tensors, as it claims the key's other state, before the key's next record runs; see [Changing
the partition count](./relay.md#changing-the-partition-count) and [Branch-Owned
Runtime](./branch-owned-runtime.md). A key can come back to a partition that still stores an earlier
snapshot of it. The snapshot that comes with the key is then stored under a later revision than that
one, as [Checkpoint replication](./data-plane-concurrency.md#checkpoint-replication) describes, and
the branch goes on with the tensors it brought.

The committed schedule gives each unit one owner and zero or more replicas. Only the owner runs the
branch and publishes its tensors. A replica keeps durable copies of the owner's generations. The
control plane, the inspection and the logs name a branch by its fingerprint, never by its
field values.

## What Is Durable

The carried tensors are the only inferencer state Nervix makes durable.

| State | Where it lives | Survives |
| --- | --- | --- |
| The newest published generation of a branch's tensors | The owner's memory | Nothing by itself: the snapshot task persists it, a replica fetches it and a planned handoff captures it |
| Saved copies: the owner's persisted snapshots and the generations each replica fetched | The state stores of the owner and of each replica | A restart, and an owner loss when a surviving node holds one. A power failure can take [the owner's newest ones](./shutdown.md#what-is-forced-to-disk) |
| The branch incarnation | The branch lifecycle, which the unit checkpoints separately | With the lifecycle; see [Shutdown And Recovery](./shutdown.md#what-survives) |
| The ONNX session and its allocations | The branch task | Nothing; reloaded from the pinned version |
| Input a route buffers, output a route has not dispatched, and their acknowledgements | The branch task | Nothing |
| A replaced copy the owner keeps for a replica that still has to fetch it | The owner's stable storage | Nothing: a restarted owner deletes it, and the replica asks again |
| Snapshot progress, replica observations and which copy each replica was told of | The owner's memory | Nothing |

A model run never leaves state in the session. The state enters a run as model input values and
returns as model output values, which become the branch's next generation without passing through
Arrow. Route construction never reads a state port.

## The Carried State's Lifecycle

### Initialization

Preparing the inferencer for a processor revision materializes the initial generation once, before
the plan is published: zeros, or each field's constant `INITIALIZE` value, evaluated by the VM as a
configuration constant and checked against the declared shape. The bound is checked before any
tensor is allocated. Every new branch starts from that shared generation.
The node counts this backing once while a branch or snapshot holds it as carried state.

### Execution

Each admitted batch runs as follows on the branch task:

1. `FILTER WHERE` rows are removed and materialized dependencies are resolved before the batch is
   admitted, so a filtered row never reaches the model.
2. `INPUTS` are evaluated over the batch. A message whose evaluation fails, or whose mapped values
   do not form the declared tensors, fails alone through each route's error arms.
3. The model runs one message at a time, in arrival order. Each message's call reads the carried
   tensors as its state inputs. A call is accepted only when every public output and every state
   successor is valid; then all successors advance together and become the state the next message
   reads. A message the model refuses, or whose outputs the declaration does not describe, fails
   alone and leaves the preceding state in place. A batch too large for one charge runs as several
   admitted jobs in order, each starting from the state the earlier jobs' accepted messages left.
   When a job fails as a whole, its messages and every later one fail together and advance
   nothing, while the messages earlier jobs accepted keep their outputs.
4. The jobs' outputs are joined into the batch's outputs, and only then does the state the accepted
   messages left become the branch's carried state. When the join fails, every accepted message
   fails with it and the carried state stays where the preceding accepted message left it.
5. When the batch advanced the carried state, the branch publishes the carried tensors as one
   new immutable generation, stamped with the next revision of its placement. No output of the batch
   has left the branch yet, so whoever sees one finds its state in the next save.
6. Every route receives the accepted outputs, and the inferencer releases its acknowledgement
   share of a message once every route has taken or buffered its own.

A batch in which no message advanced the state publishes nothing. A message's working set includes
the carried state, so the state counts against the relay operation limit every message is held to.

### Publication

Publishing replaces one pointer. The published generation retains the native tensors themselves:
publication copies nothing, and later model runs build their successors in new tensors while a
snapshot, a replica fetch, a handoff capture or an inspection keeps the generation it loaded for as
long as it needs. See [Periodically snapshotted branch
state](./data-plane-concurrency.md#periodically-snapshotted-branch-state).

### Restore At Branch Creation

A branch that is created reads the newest snapshot of its placement before it admits any work: the
newest on the node's own storage, which is also where a planned handoff or a forced recovery left
the copy it transferred. The snapshot is decoded as a charged job behind the node's data-path
semaphore, and its tensors must have exactly the declared shapes. It names the revision it was
published at. That can be an earlier one than it is stored under, when another partition published
it and the key moved here since. The branch goes on from the revision the snapshot is stored under,
which is the one its replicas know. A snapshot that names a later revision than that is refused. The
branch then compares the snapshot's incarnation with its own:

- the same incarnation: the branch continues from the restored generation;
- an earlier incarnation: the branch starts from `INITIALIZE`, and the generation is withdrawn by
  publishing an empty generation, so a returning key never reads its predecessor's tensors;
- a later incarnation: the branch starts from `INITIALIZE` and leaves the generation as it is, for the
  branch it belongs to. Its checkpoints and its eviction publish nothing over it;
- no snapshot: the branch starts from `INITIALIZE`.

The incarnation is the branch's lifetime as the unit's branch lifecycle records it. A key that was
evicted and returns is a new incarnation, so it never matches a snapshot its predecessor left, even
after a restart. A unit restored from a lifecycle saved before the key's present branch began opens
the incarnation that branch replaced, and finds the present branch's generation as a later one. When
the key's next record arrives, the unit builds the present branch again, and it continues from its
generation. A branch the unit builds for a key withdraws a generation of any other incarnation, a
later one included, because a partition that lost its branches numbers them anew. [The lifetimes of
a branch key](./data-plane-concurrency.md#the-lifetimes-of-a-branch-key) states the rule a
deduplicator and a window follow too.

### Eviction And Drop

A branch evicted for its `TTL` or its branch limit discards its tensors and publishes an empty
final generation before its replication route retires, unless a later incarnation of its key
published the tensors, which stay with that incarnation. A returning key therefore starts from
`INITIALIZE`, as a window does, and quiet keys never accumulate state. Dropping the inferencer removes
its stored snapshots.

## Identity

Every snapshot is stored, served, replicated, transferred, archived and restored under a
placement: the domain, the inferencer, its scheduled unit, the branch or the unparametrized
instance, and the runtime state `Inferencer { schema, model }`.

- `schema` is the fingerprint of the schemas the inferencer's records are laid out by, as for every
  schema-bound state.
- `model` is the `InferencerModelFingerprint`: a SHA-256 digest, from the `nervix-crypto` boundary,
  over the resource, the pinned version, the file, the complete state declaration (the state
  schema's name, every `INITIALIZE` value and every `SAVE` output) and the `INPUTS` bindings that
  read state. The decision layer computes it once for the scheduled
  revision. It is a non-security cache and placement identity, recorded in the [classification
  register](./cryptography.md#classification-register).

A stateless inferencer has no model fingerprint and no state placement. A rebinding to another
version, a different file, a redeclared state, or a change of the inferencer's schemas, the state
schema included, therefore addresses a placement that has no snapshot, and every branch starts
from `INITIALIZE`. Applying the
committed schedule of a running domain removes snapshots under a replaced fingerprint, so a restart
never reopens them. A node that did not apply that schedule while the domain ran keeps them until it
does. See [Checkpoint Identity](./shutdown.md#checkpoint-identity).

Within one placement, the revision orders generations. The owner stamps each publication with the
next revision of its placement, and a restored branch continues from the revision its snapshot is
stored under.
For replication and recovery, that local revision is paired with the committed owner history. A
restarted owner can resume from an older local save without letting a replica's higher number from
the previous run hide its new tensors. A former owner that rejoins with a high-numbered old tensor
snapshot loses to the current owner's history. The history orders copies; the committed schedule
still decides which node may run the inferencer.

## Snapshots

### The Frame

A snapshot is the 16-byte signature `INFERENCER STATE` followed by an rkyv archive of the revision
it was published at and, for a branch that has state, its incarnation and one entry per state field,
in the state schema's field order:
the tensor's shape and its values, every `F32` bit preserved, signed zeros and NaN payloads
included. An evicted branch's snapshot carries no branch. A frame with another signature fails with
an instruction to recreate the stored state; there is no second frame version and no conversion.

Decoding checks the frame length against its bound before alignment, the frame's revision against
the one it is stored under and the archived lengths before allocating any owned tensor, and the
decoded tensors before installation. Encoding and decoding run
behind the node's data-path semaphore under a Quiesce charge of twice the snapshot footprint, the two
representations held at once, and check cancellation between tensors.

### The Bound

The bytes one branch's state occupies follow from the declared shapes: four bytes for each declared
element. The snapshot footprint adds the frame's fixed header and, for each tensor, its shape axes
and the descriptors encoding and decoding hold. A declaration must fit one runtime snapshot
section, the executor's `snapshot_section_bytes` operation limit of 8 MiB. `CREATE INFERENCER`
checks the derived footprint before storing the inferencer, and preparing `INITIALIZE` checks it again
before the processor plan is published. The bound derives from that section size; inferencer state
has no limit or setting of its own. Total memory is the per-branch bytes times the live branches,
which the parametrizer's `MAX BRANCHES` bounds. See [Capacity Planning](./capacity-planning.md).

### Publication, Persistence And Replicas

Each stateful branch has a snapshot task that runs under the runtime, not under its branch task:

1. The task wakes when the branch's state first changes after a publication and when the branch
   publishes. It asks the branch to publish a changed state no sooner than
   `--runtime-state-publication-interval` (one second by default) after its previous request, and
   a branch whose state is not changing holds no timer.
2. When the cluster's `RUNTIME_STATE_SNAPSHOT_INTERVAL` (thirty seconds by default) has elapsed since
   its previous write, it encodes the newest published generation, if it is newer than the last one
   persisted, writes it to the state store under the branch's placement and announces the revision
   to the unit's replicas. A generation the store holds already, because a replica asked for it, is
   announced without being written again. Installing the cluster parameters wakes it, and a changed
   interval starts a fresh period.
3. When a [`SYNC`](domains-and-time.md#saving-a-domain-on-request) asks for a save, the task does
   both at once: it has the branch publish a changed state and writes what was published. See [Saves
   on request](./data-plane-concurrency.md#saves-on-request).
4. When the branch stops, the task makes its last write of what the branch published last,
   including when an enforced stop already ended the branch task; an evicted branch's last
   write is its empty generation. A graceful domain stop completes only after these writes. When
   the runtime stops, the task writes what was published last.
5. An enforced stop leaves the last snapshot as it was, because the generation published since may
   hold the effect of work the stop cut.

A failed write never advances persistence progress, and writing an older generation never moves
it backwards. Every failure counts in `nervix_inferencer_snapshot_failures_total` and logs at
`warn` at most once per unit per snapshot interval.

A replica learns of changed branches from the owner's checkpoint catalog, which records every
publication, in rounds that run when the replica task starts, when the owner offers a checkpoint,
when a `SYNC` finds the replica's [copy](./data-plane-concurrency.md#copies-a-sync-follows) behind,
and when the owner offers what changed among the entity's branches, which it does at most once every
publication interval while they change. For each changed branch the replica asks the owner, which
offers it a generation at least as new as the branch was when the question arrived: the newest one at
that moment, or a later one that the store took while the question waited its turn. The owner stores
the generation before it describes it, and the replica fetches it over a Bulk stream from the
owner's store, writing each chunk to its own store as it arrives; the copy becomes the replica's
checkpoint once its length and digest match. A replica can therefore hold a generation newer than the
owner's last periodic write, and no copy of it lives only in either node's memory.

A replica can fetch the generation it was offered however far the branch goes on meanwhile. A busy
branch publishes after every batch, so two replicas that ask in the same round are offered different
generations, and storing the second one replaces the first. The owner keeps a replaced generation
that a replica still has to fetch in its store beside the newer one, so both replicas get their copy
in that round. While a branch keeps changing, a replica that has finished its previous round starts
the next one in every publication interval. The owner deletes the kept generation once the replica
has opened it, asks again or is no longer assigned to the unit, so its store holds at most one
replaced generation of a branch for each replica. Replicas that ask while the branch publishes
nothing new share one stored copy.

What is kept for a replica ends with the branch's state on that owner: when the unit moves, when
another partition claims the branch, when the branch is evicted and when the owner restarts. A fetch
that such a change overtakes is refused, and the replica asks again in its next round.

A rebinding or a redeclaration starts a branch's generations from the beginning, and the replica takes
those of the new state whatever number the copy it held of the state before had. See [Cluster
Interconnect](./interconnect.md#membership-consensus-and-bulk-transfer).

## Planned Handoff

A planned handoff, by `RELOCATE`, a node drain or a placement change, moves each branch with every
input the source admitted. The handoff gates the inferencer's input relays and freezes its
branches once their admitted work completes. Freezing makes the routed publication current: it
reflects every input the source admitted before the hold, while the store can still hold an earlier
one. The capture therefore stores that publication unless the store holds it already, and falls back
to what the store holds only for a branch without a routed state, as in a stopped domain. Until the
schedule changes, a replica that was offered an earlier generation can still fetch that one.

The source describes each stored snapshot by its revision, length and digest. The
destination fetches it through the bulk stream into its own store and verifies it, keeps it there
as the prepared copy until activation, and restores it when the branch starts, reading it once
under one Data charge of its exact length. A fetch, verification or restore failure ends the move without switching it, before the schedule changes.
The destination keeps the prepared copy, under the identity of the move, for as long as the move is
recorded, across its own restarts, and installs it when it applies the move's switch; a move that
ends without switching discards it on every node that applies the end, and a destination that
applies the switch without a copy runs the branch only once the move's executor records an explicit
reset of its tensors. A later handoff onto a node that previously owned the unit replaces every
snapshot it stored for that unit, so it never resumes from tensors it held before. See [The Record
Of A Move](./control-plane.md#the-record-of-a-move).

## Forced Recovery And Restart

When a unit's owner is lost, the destination stages, within the recovery's budget,
`OWNERSHIP_FORCED_RECOVERY_BUDGET`, and for every branch of the lifecycle it recovers, the newest valid
snapshot that survives on its own storage or on another node the unit is assigned to. Ties at the
same revision with different bytes are a conflict. A node assigned the unit that lives but has not
answered when the budget passes fails the attempt rather than being passed over: nothing is reset,
every node keeps its snapshots, and the next scheduling pass prepares the recovery again. The branch
then starts:

| What survives of a branch | The branch continues from | The unit's transition in `SHOW CLUSTER STATUS` |
| --- | --- | --- |
| A valid snapshot on the destination or another assigned node | The newest of them | No inferencer reset for this branch |
| No snapshot | `INITIALIZE` | `state_recovery=reset` with `resets=inferencer:missing_checkpoint` |
| Only snapshots that fail validation | `INITIALIZE` | `state_recovery=reset` with `resets=inferencer:invalid_checkpoint` |
| Two different snapshots at the newest revision | `INITIALIZE` | `state_recovery=reset` with `resets=inferencer:conflicting_checkpoint` |
| No snapshot, and the branch is [moving between partitions](./shutdown.md#when-the-former-owner-is-gone) | The unit that still holds it, or `INITIALIZE` if none does | No inferencer reset for this branch |
| No branch lifecycle either, as after losing an owner without a replica | `INITIALIZE` for every branch | `state_recovery=reset`, with `resets` naming `branch_lifecycle:missing_checkpoint` and `inferencer:expired_branch_metadata` |

A promoted replica holds at least the generation it last fetched. A former owner that returns is
fenced by both the committed schedule and its run-bound scheduler admission decision (which never
authorizes a `Switched` former source) and runs none of the recovered branches. See [When The
Former Owner Is Gone](./shutdown.md#when-the-former-owner-is-gone) and
[Recovered Ownership Is Fenced](./shutdown.md#recovered-ownership-is-fenced).

The list of the parametrizer partition's branches comes back apart from the snapshots, and can be
older than they are. A branch it does not name ends with its tensors, also on a node that was never
down. A key that returns then starts from `INITIALIZE`. The inferencer [reports these
branches](./processors.md#branches-lost-with-their-list) once at `info` and counts them.

A restarted node reopens each branch at the newest snapshot on its own storage under the identity
the committed schedule publishes, subject to the incarnation rule above. `STOP` followed by `START`
retains the final generation the graceful stop persisted.

## Backup And Restore

A backup carries each branch's tensors as a descriptor and a raw section:

- `domains/<domain>/state/inferencer/<inferencer>/<unit>/<branch>/descriptor.rkyv` holds the
  domain and inferencer names, the scheduled unit, the schema and model fingerprints, the typed
  branch key and its fingerprint, the nonzero branch incarnation, the revision, the ordered shapes
  and the raw section's exact length and digest;
- `state.bin` beside it concatenates the fields in the state schema's field order, each row-major, as
  little-endian `F32` bit patterns.

A quiesced cut forces each branch to publish and captures that generation; `WITHOUT PAUSE` captures
the latest publication without a common quiesced boundary; a branch without a live owner, as in a
stopped domain, is captured from its stored snapshot. Capture checks that the placement names the
scheduled schema and model fingerprints and that the tensors have the declared shapes, and stages
one branch at a time. The encoder takes its block size from `--execution-bulk-chunk-bytes`, capped
by the size of the branch's raw tensor section, and encodes whole F32 values. The staging writer
also applies the byte limit, including when a chunk is smaller than one value. `WITHOUT STATE`
omits the sections.

A restore accepts a descriptor only when its fingerprints and shapes match the restored schedule's
inferencer. It reads the raw values in chunks of up to `--execution-bulk-chunk-bytes`, checking for
cancellation before each read, and releases the read buffer before building the native frame. It
installs the identical bits on the scheduled owner and replicas without running the model.
Restored branches start from those tensors at `RESUME` and at a later `START`. See
[Backup And Restore](./backup-and-restore.md#archive-format) and
[Backup And Restore Architecture](./backup-and-restore-architecture.md).

## Rebinding And Redeclaration

A carried-state lifetime belongs to one model binding and one state declaration. `REBIND RESOURCE`
to a different version starts every branch from its `INITIALIZE`, even when the new version
holds identical ONNX bytes, because the version is part of the fingerprint. Uploading a newer
version alone, rebinding to the version already pinned, and a rebinding the leader rejects because
the model does not match its declaration leave the existing tensors in place. Dropping and
recreating the inferencer with another state declaration starts from that declaration's
`INITIALIZE`. A change to the state schema is a change of the inferencer's schemas: the schema is a
dependency of the inferencer, so an alteration that leaves the declaration invalid is refused, and
a valid one starts every branch from `INITIALIZE`. A rebinding keeps its `ENTITY_PAUSE` classification. No state is migrated between
bindings. See [Classification And State
Effects](./resource-versions.md#classification-and-state-effects).

## Replay, Skips And Duplicates

The state reflects every input the owner admitted before the newest durable copy the branch
continues from: the newest snapshot on the node's own storage after a restart, the newest surviving
copy after an owner loss, everything admitted before the freeze after a planned handoff, and everything admitted
before a graceful stop. It is not an exactly-once guarantee:

- inference hands an input's acknowledgement share on with the output row it dispatches for it, so
  after a restart or an owner loss an input admitted after the restored snapshot is not replayed,
  and the state skips it, when that row and every other attached consumer of the input had already
  finished; an input whose work was still in motion is redelivered;
- an input that is redelivered invokes the model again, even when the restored state already
  reflects it, as it does when the branch was lost after it published a batch's state and before it
  had sent the batch's outputs;
- after a failover, a survivor can refuse the output of a branch whose state already advanced,
  because it has not yet started the consumer the failover gave it; the ingestor redelivers that
  input, and every refused attempt counts as an update (see [Planned Ownership Handoffs And
  Failover](./control-plane.md#planned-ownership-handoffs-and-failover));
- an ingestor without acknowledgements redelivers nothing.

This is the window and deduplicator contract ([Window Acknowledgements And
Recovery](./processors.md#window-acknowledgements-and-recovery)), and it suits a derived model
state. A model that must not count an input twice recognizes it itself, and exactly-once external
effects need an emitter whose writes are idempotent.

## Observability

| Signal | What it shows |
| --- | --- |
| `DESCRIBE INFERENCER <name>` | The pinned resource version and file, the working memory, the execution mode, the static state bytes per branch, the state schema and each state field's type, `INITIALIZE` value, reading input and `SAVE` output, the complete declaration, the parametrization and routes, and per unit its owner and replicas, the branches in its published state and their native tensor bytes (also shown as `private state bytes`), the loaded model sessions its branches run, each once, and the native memory those hold, and the working memory of their runs in progress, and publication, persistence and replica progress, rendered as text; any node serves it by asking the unit owners for their typed facts |
| `SHOW INFERENCER <name> STATE <table>` | Through the shared state-table envelope: the `header` table, one row per selected branch with its fingerprint, incarnation, publication and persisted revisions, tensor bytes, replica counts and persistence stage; the `state` table, one row per branch with one typed column per state field, which `WHERE state.<field>` filters |
| `DELETE INFERENCER <name> STATE state` and `UPDATE INFERENCER <name> STATE state SET ...` | Through the [shared state-change path](./state-inspection.md#changing-state): `DELETE` removes each selected branch's carried record and publishes empty state so the branch's next accepted message starts from `INITIALIZE`; `UPDATE` replaces named fields with exact `F32` bits between two model calls and publishes the next generation for snapshots, replicas, restarts and planned moves; `header` stays read-only and stateless inferencers are refused |
| Metrics | `nervix_inferencer_state_bytes`, `nervix_inferencer_sessions`, `nervix_inferencer_session_bytes`, `nervix_inferencer_run_bytes`, `nervix_inferencer_snapshot_failures_total`, `nervix_inferencer_restored_branches_total` and `nervix_inferencer_reset_branches_total` per unit, and [`nervix_graph_node_lost_branches_total`](./metrics-and-observability.md#lost-branches) for the branches lost with their list |
| `SHOW CLUSTER STATUS` | A forced recovery's `state_recovery` outcome and the `inferencer` component it reset, with the cause |
| Server log | A failed snapshot publication or persistence at `warn`, at most once per unit per snapshot interval; the branches lost with their list at `info`, once per unit each time the list came back older |

Both reads are read-only. A description reads published generations and owner observations; a
state read pages the immutable generation each selected branch published. Neither takes a branch's
execution lane, requests publication or advances a snapshot. Revisions are branch-local: a unit's
revision at a stage is the highest branch revision observed there, not a checkpoint of every
branch. State values never appear in logs, errors or `DESCRIBE`, and a state read redacts a field's
cell when the field is declared `SENSITIVE`, and every field's cell when any input or branch-key
field is sensitive. See [Inspect inference configuration
and state](./processors.md#inspect-inference-configuration-and-state), [Inspect Carried Inference
State](./processors.md#inspect-carried-inference-state) and [Inferencer
State](./metrics-and-observability.md#inferencer-state).

## Guarantees And Limits

Nervix guarantees:

1. **One implementation.** An inferencer with `STATE SCHEMA` runs through the same admission-time
   run as every inferencer; carried state adds only one-message-at-a-time execution, the refusal of
   `BATCH` and the carried record.
2. **Arrival order per branch.** Each branch applies its messages to its state in arrival order,
   one model call per message, and every field advances together from the outputs `SAVE` names.
3. **A failed message changes nothing.** A message the model refuses, that fails alone, or that
   fails because its batch's outputs cannot be joined leaves the state as the preceding accepted
   message left it, and a filtered row never reaches the model.
4. **Branch isolation.** Every branch has its own tensors, publications and snapshots, and its own
   runs of the one session its node loads of the model, each with its own inputs and outputs; no
   branch reads another's state.
5. **Bit-exact transport.** Every snapshot, replica copy, handoff transfer, archive section and
   restore preserves each tensor's shape and every `F32` bit.
6. **No state across identities.** A tensor-state lifetime is never reopened under another model
   binding, state declaration, schema or branch incarnation.
7. **Nothing lost by a planned move or a graceful stop.** A planned handoff carries the state of
   every input the source admitted, a key that moves to another partition takes its state along, and
   a graceful stop persists the final generation before it completes.

Nervix does not provide, and these limits apply:

- **Exactly-once state updates.** See [Replay, Skips And Duplicates](#replay-skips-and-duplicates).
- **Updates after the last durable copy** are skipped after a restart or an owner loss.
- **Loss of state without a surviving copy.** A branch whose snapshots were only on a lost owner
  restarts from `INITIALIZE`, with the reset reported.
- **State across model versions.** A rebinding to another version always starts from `INITIALIZE`.
- **Dense `F32` state with fixed axes**, within one 8 MiB snapshot section per branch.
- **No batched stateful execution.** A stateful inferencer cannot declare `BATCH`.
- **No separate reset command.** Deleting a branch's carried record with
  `DELETE INFERENCER <name> STATE state [WHERE ...]` is the reset (the next accepted message starts
  from `INITIALIZE`); `UPDATE INFERENCER <name> STATE state SET ... [WHERE ...]` corrects fields in
  place with exact `F32` bits between model calls. Rebinding, redeclaration, a state schema change
  and eviction also start fresh state.
- **Evicted branches lose their state.** A key that returns after eviction starts from `INITIALIZE`.
- **An enforced stop** keeps the last snapshot taken before it, not the state at the moment of the
  stop.

## Qualification Evidence

The inferencer state contract is proven through the public interface on one node and on three
nodes with interleaved records of two branches, and through checks over the production owners.

| Guarantee | Evidence |
| --- | --- |
| One implementation, arrival order and branch isolation | `inferencer_admission.feature` "Routes with different FLUSH policies receive the result of one model run"; `inferencer_state.feature` "Stateful inference carries one ordered sum per branch across independent routes" |
| A failed message changes nothing | `inferencer_state.feature` "A model refusal preserves the preceding state and routes the original input" and "Unparametrized inference skips filtered and failed inputs without advancing its constant initial state"; `inferencer_admission.feature` "A row the model refuses fails alone while the rows around it are delivered"; the owner test `messages_that_fail_because_their_jobs_outputs_cannot_be_joined_leave_the_carried_state`, for a batch that runs as several jobs whose outputs cannot be joined |
| Restart and graceful stop | `inferencer_state.feature` "Stateful inferencer snapshots preserve interleaved branch sums across a cluster restart"; `inferencer_state_lifecycle.feature` "Stateful inference resumes both interleaved branch sums after STOP and START"; `inferencer_state_handoff.feature` "A graceful cluster stop writes the final inference generation of both branches" |
| No state across identities | `inferencer_state_lifecycle.feature` "Recreating an inferencer starts both branch sums from INITIALIZE", "TTL eviction starts returning inferencer branches from INITIALIZE" and "Capacity eviction cannot restore a previous inferencer lifetime after restart"; `inferencer_state_rebinding.feature` "Rebinding resets both branches while uploads, unchanged versions and refused models preserve them" |
| Planned handoff | `inferencer_state_handoff.feature` "Relocating a stateful inferencer moves both branch sums exactly", "A drained owner hands both inferencer branch sums to its successor" and "An entity-paused alteration upstream of a stateful inferencer keeps both branch sums"; the Shuttle check `shuttle_inferencer_publication_keeps_captured_tensors_stable_through_handoff_freeze`; the owner tests `a_handoff_carries_an_inferencer_publication_newer_than_its_stored_snapshot` and `a_handoff_without_a_routed_inferencer_state_carries_the_stored_snapshot` |
| A key that moves to another partition | `parametrizer_repartition.feature` "Growing a running branch continues each moved key's inference state", "A branch that began anew in another partition keeps its inference state when it comes back" and "A backup cut before a moved key's inference state is claimed restores the state in the key's partition under the new count"; the owner tests `a_branch_goes_on_from_a_copy_stored_under_a_later_revision_than_its_own`, `a_copy_stored_under_an_earlier_revision_than_its_own_is_refused` and `a_cut_archives_a_taken_over_branch_at_the_revision_its_unit_stores` |
| Owner loss and fencing | `inferencer_state_lifecycle.feature` "A promoted inference replica continues both branches from at least their confirmed checkpoints"; `inferencer_state_handoff.feature` "Losing the owner without a replica restarts both branches from INITIALIZE and reports the lost lifecycle" and "A returning former owner is fenced and receives its successor's sums when ownership moves back"; `inferencer_state_rebinding.feature` "The state a rebound model carries survives the loss of its owner"; the owner test `forced_recovery_resets_an_inferencer_branch_without_surviving_tensors_to_initial`, for a branch whose lifecycle survives without its tensors; the [`stateful` chaos scenarios](./cluster-chaos.md#stateful), whose `chaos_running` count after the fault must hold at least each branch's records before the milestone; the [`replaced-state` chaos scenario](./cluster-chaos.md#replaced-state), whose sums after the loss go on from what the rebound model carried |
| Acknowledgements | `inferencer_state_acknowledgement.feature` "A stateful inferencer acknowledges every record of the batches it admits", "Records a promoted inference replica emits are acknowledged to their source" and "A stateful inferencer's source stays unacknowledged until its emitter's broker takes the results" |
| Every replica gets the generation it was offered | `inferencer_state_replicas.feature` "Two replicas take a copy of both branches in every publication interval of an inferencer that takes batches all the time, on 3 nodes"; the Shuttle checks `shuttle_replicas_fetch_the_copy_they_were_told_of_while_the_branch_goes_on` and `shuttle_an_ownership_move_and_a_node_that_leaves_take_no_described_copy_away`; the owner tests in `src/runtime/inferencer_state_tests.rs` and `the_first_replica_fetches_the_copy_it_was_told_of_after_the_second_one_asked` |
| Replica transfer under partition | The Turmoil scenario `transport::materialized::inferencer_branch_state_transfers_reconnect_to_the_replacement_owner` |
| Backup and restore | `inferencer_backup.feature`; the Shuttle check `shuttle_a_forced_inferencer_publication_holds_every_row_acknowledged_before_the_cut` |
| The derived bound | `inferencer_state_lifecycle.feature` "An inferencer whose declared state exceeds a snapshot section is refused before storage"; `inferencer_named_state.feature` "An incomplete, non-constant or mistyped named state declaration is refused before activation" and "Model inputs read named state fields whole, exactly once and at their exact shape" |
| Named fields | `inferencer_named_state.feature`: two branches starting from the same nonzero total and resuming their own totals after a restart; a refused call keeping every field of a two-field record whose ports are named unlike its fields; every refusal of an incomplete, non-constant or mistyped declaration, of a missing, repeated or unknown target, of a `SAVE` value that is not a model output and of a mismatched port shape; `SHOW CREATE` and `DESCRIBE`; the state schema as a dependency changed only together with its inferencer |
| Inspection and redaction | `inferencer_describe.feature`, `inferencer_state_inspection.feature`, and `inferencer_state.feature` "Stateful model diagnostics keep private values out of the server log under trace logging" |
| Operator delete and update | `inferencer_state_changes.feature` (1-node and 3-node delete-to-`INITIALIZE`, bit-exact `UPDATE`, refusals, restart, planned move and replica failover); the Shuttle check racing a change against a model call and its publication over the branch task |
| Eviction racing replacement | The Shuttle check `shuttle_inferencer_eviction_racing_replacement_keeps_the_successor_route` |
| Bit-exact representations | The registered Bolero targets `inferencer-state-snapshots`, `inferencer-state-snapshots-malformed`, `inferencer-native-snapshot-projection`, `backup-inferencer-values`, `inferencer-tensor-columns`, `inferencer-describe-envelope` and `interconnect-state-table-page` |

The [inferencer state qualification ledger](https://github.com/nervix-io/nervix/blob/main/tests/inferencer-state-qualification-ledger.md)
names the executable evidence for every guarantee and the qualification record behind it.
[Stateful Inference 09](https://app.clickup.com/t/86bcyakvx) and
[Processor Keys 06](https://app.clickup.com/t/1k5v1m77hx6) retain the qualification results,
with their commands and tested revisions.
