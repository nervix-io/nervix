# Backup And Restore Architecture

*Plexus, the Nervix graph definition language.*

A backup copies a whole cluster, or one domain, into one archive file on the machine of the client
that ran it. A restore recreates what an archive holds in a fresh cluster, in the cluster it came
from, or under a new domain name. This chapter defines how both work end to end: which layer owns
each part, the archive contract and its compatibility rules, how a domain is cut and its state
captured, how sections travel and become an archive, how a restore receives, plans and records its
progress, how restored state is staged and published as one complete generation on every node, how
a restored domain resumes, and what every failure leaves behind.

Three rules shape the design. The unit of consistency is the domain: a cluster backup is the users
plus every domain, each captured at its own cut, because Nervix has no semantics that span domains.
The archive is the one external contract the alpha stability rule permits: it is decoupled from
every internal storage representation, and its readers validate everything before they trust it.
And a restore never makes partial state visible: every node stages the complete state set of a
restored domain and selects it atomically, and a replicated gate keeps the domain from running until
every node has done so.

This chapter describes the architecture. [Backup And Restore](./backup-and-restore.md) owns the
statements, their options, the command-line and console surfaces, the archive's section and record
tables, the operator limits and the reported failures. [WASM State And Recovery](./wasm-state.md),
[Inferencer State And Recovery](./inferencer-state.md), [Consensus Storage And Replication](./consensus-storage-and-replication.md), [Cluster
Interconnect](./interconnect.md), [Data-Plane Concurrency](./data-plane-concurrency.md) and
[Shutdown And Recovery](./shutdown.md) keep the contracts of the mechanisms backup and restore use.

Canonical emitter documents use Plexus connector/entity heads and complete typed destination bodies.
Restore reads those documents through the current composed grammar into semantic Models. Each
entity owns its publishing policy and exact external locator; Iceberg retains its storage-client
reference for planning. The registry's binary Model record header identifies this current stored
shape, and restoration uses the same validated Model-to-plan boundary as ordinary configuration.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | Backup and restore models | The cut kinds and the quiesce counters a quiesced cut records, the archive summary a finished backup reports, a restore archive's declared identity (its size and BLAKE3 digest), the restore installation authority, and the restore report with its steps. |
| Language | Plexus | `BACKUP`, `RESTORE` and `DESCRIBE BACKUP`, lowered into Models. |
| Engines and infrastructure | The archive crate, `nervix-backup` | The archive format: the manifest, section paths, record kinds and their versions, the validated records the sections decode into, the manifest-first tar layout, the streamed record writers and the streaming reader that verifies an archive. It names the vocabulary, rkyv, tar and BLAKE3, and nothing of consensus, the registry, the runtime or where an archive is staged or sent. |
| Engines and infrastructure | The staging room crate, `nervix-staging-room` | Who is given room in an area of bounded size, and in which order: files, the promises operations were given, and copies kept only to save work. It knows no file, backup or restore. |
| Engines and infrastructure | Node staging | The node's staged files: archives, a node's share of a cut, checkpoints on their way into the state store. Each takes its room before it is created and gives it back when its last reader ends. |
| Engines and infrastructure | The runtime state store | Listing a domain's checkpoints in one database snapshot, taking a restored checkpoint chunk by chunk into an invisible generation namespace, durably selecting a complete generation through one pointer, and bounded reclamation under the restore staging quota. |
| Engines and infrastructure | Consensus | The restore execution record and its recorded steps, the commands that apply a step together with its record, the installation authority it admits, and the replicated installation gate. |
| Engines and infrastructure | The interconnect | The cut questions of the drain exchange, and the typed staging-room, capture, inventory, section-fetch, release and state-installation operations, with their pools, subquotas, deadlines and coordination identity. |
| Decisions | The restore planner | A pure plan from the archive description, the statement, the existing users and domains, and the steps already recorded: the user policy, the name checks, the resource versions a restore imports and the versions every model pins, the stopped domain state and the `RESUME` activation. |
| Decisions | The transaction planner | Each restored domain's model run, planned against the domain as the restore will create it. |
| Data plane | Owner capture | For the placements the node is the scheduled primary of: forcing branch publications and lifecycle checkpoints, the capture fence, sealing ingestor offsets and lifecycle durably, one database snapshot, and producing each section into node staging. |
| Data plane | Branch restore | Installing every branch a restored lifecycle names, rebuilding windows from their retained rows, and binding restored state as a branch starts. |
| Control plane | The backup coordinator on the leader | Executing an admitted `BACKUP`: each domain's cut and the nodes it must reach, the staging room it needs on each of them, owner capture, section transfer, assembly, retention under the execution reference, and the report. |
| Control plane | The restore coordinator on the leader | Waiting for staging room, staging and verifying an archive, preparing and planning it, admitting the restore, applying its steps in order, and installing state. |
| Control plane | Archive retention on every node | Releasing the backup and restore archives, the shares of cuts and the promised staging room the node keeps once nothing can take them any more, ending the uploads of restored state whose coordinator's run ended, and the retained restore archive bytes it publishes. |
| Control plane | Restore checkpoint maintenance on every node | The rounds that reclaim abandoned restore attempts, unreferenced checkpoint chunks and released copies, and the staging measurements its sweeps publish. |
| Edges | Archive assembly and restore preparation | Rendering committed Models as canonical Plexus text and parsing it back, and parsing archived text into Models. Both name the language parser, which is an edge dependency. |
| Edges | The session service | The `DownloadBackup` and `RestoreBackup` calls over gRPC and the console's WebSockets, and their typed replies. |
| Edges | Clients | `nervix-cli backup`, `restore` and `DESCRIBE BACKUP`, the Rust client's command wait, download and resend, and the web console's Backups dialog. |

A backup reads the committed control plane and the state stores of the owners that hold a domain's
state, and writes nothing back except its command record and the domain lifecycle changes of its
cut. A restore writes the control plane through consensus commands and writes state only into an
invisible namespace until publication selects it. Neither changes how the data plane runs: owners
capture under the same publication fences and assignment barriers that order ordinary checkpoints,
and a restored domain starts through the same execution plans as any other.

Membership, cordons, admission fences, mutation leases, transactions and their reports, command
executions and the retry fence, clock authority assignments and computed placements are never
backed up or restored. A restore recomputes placements for the cluster it runs in, and a restored
domain's clock authority is chosen there.

## The Archive Contract

An archive is one tar stream whose sections are of four kinds: canonical Plexus text for each
domain's models, the original bytes of a resource version's upload, a WASM guest's own saved bytes,
and records the archive crate owns. Records are rkyv; materialized relay rows, deduplicator keys and
window rows travel as Arrow IPC under the user's own schemas beside an rkyv descriptor. There is no
JSON in an archive. [Archive Format](./backup-and-restore.md#archive-format) lists every section and
record.

The manifest records the source cluster's configured `cluster_id` and permanent `cluster_uid` for
display. The UID is a version-4 UUID in manifest record version `5`. The archive carries no cluster
private key, identity record or licensing state. A restore is a clone: it retains the target's own
identity, including when the source cluster still runs. Recovery of a licensed installation
requires an administrative transfer to the rebuilt cluster. Consensus snapshots preserve identity
independently of this archive format.

### Records Mirror The Contract

Archive records embed vocabulary types, such as names, timestamps, typed scalar values, branch keys
and schema fingerprints, and never a consensus, registry or runtime structure. The conversions
inside the archive crate and its callers are the only place an internal shape reaches the format, so
a change to an internal type changes those conversions and leaves the archive alone. Models travel
as canonical text because the canonical renderer and parser are the existing round-trip-tested
encoding of every model kind, independent of how the registry stores Models; an archive-owned Model
tree would duplicate the whole vocabulary, and the stored representation would couple every archive
to it. A backup renders each domain's models, parses the rendered text back, and refuses the archive
unless it yields exactly the committed models.

Wire schemas in those records use each format's current Plexus vocabulary, and codec text carries
its explicit `RFC3339` or `BASE64` rules. Restore parses and validates that text through the current
language and registry boundaries. A vocabulary change needs no archive-owned Model encoding or
format change. Each archived parametrizer carries its positive `MAX BRANCHES` value in its
canonical declaration. Text that cannot form a current Model fails restore preparation.

Every record section opens with a twelve-byte header: the magic `NVXBKREC`, then the record kind
and its format version as little-endian 16-bit integers. A reader checks the magic, then the kind,
then the version for exact equality, copies the payload into an aligned buffer and validates it with
bytecheck before it reads a value, and then validates each vocabulary value in the record's
conversion. A changed shape therefore fails at its header instead of validating as garbage.

Kafka unit checkpoints include the explicit-start generation and both committed positions and
any canonical start positions still awaiting adoption. Those pending positions remain on
instance zero until their recipient has persisted its slice. Backup publication fences cover
selection, adoption and seed release. Restore retains the pending cut, so a delayed unit can
resume it after the lifecycle advances. Count redistribution prepares the newest canonical
generation and each actual owner's progress on every target primary and replica.

The current archive uses format major `10` and manifest record version `5`. Its domain record is
version `3` and carries the domain pace, lifecycle, and labels. Named placement rules are
canonical Models in the model document. Each unit-bearing record owns an eight-byte primitive
rank with four-byte alignment. Rank zero is `Single`, ranks one through `2^32` select the full
32-bit partition range, and subsequent ranks select instance indices from zero. Every rank is a
valid unit, and the instance range includes every ingestor index an allocation can materialize.
The record version fences this shape before decoding; restore then validates that the unit belongs
to the restored schedule.

### Layout And Verification

The writer lays an archive out completely before it writes a byte: every section's length and
BLAKE3 digest is known, so the total size is too. The manifest is the first entry and lists every
other section in the order the stream holds them, with its path, content kind, length and digest.
Every section entry is a regular file with owner-only permissions, owner and group zero, and a zero
modification time; a path longer than a tar header's name field is carried by a GNU long-name entry
before it.

A reader verifies an archive as a stream, without seeking:

1. The first header must be the regular `manifest.rkyv` entry within the 64 MiB record limit;
   anything else is refused before the manifest is read.
2. The manifest must hold archive format major version `10`, valid domain names, no duplicate path,
   and a known record kind for every record section.
3. Every following entry must be the next section the manifest names, with that exact length,
   within its content kind's bound, and with that digest once its bytes are drained. A missing,
   extra, misplaced or non-regular entry is refused.
4. A record that owns other sections comes before them: a resource version record before its upload,
   a WASM descriptor before its guest save, an inferencer descriptor before its tensor values,
   and a materialized, deduplicator or window descriptor
   before its groups. Within a descriptor's groups, and between the two sections of one group, the
   order is free. Each record must sit at the path its own contents name.
5. Once the stream ends, every domain must hold its domain record and models, every descriptor every
   group and every group both of its sections, and a cluster archive its users record.

A section a reader does not decode is still read whole for its length and digest. `DESCRIBE BACKUP`
runs this verification before it prints anything, and a restore runs it before it plans anything.

Verification establishes structural validity and consistency with the archive's own manifest.
Its BLAKE3 digests detect corruption and mismatched sections; the unsigned manifest does not
authenticate an archive or prove that no one deliberately changed it. An operator establishes
the provenance of a restore input. Command authentication and the interconnect own access and peer
authentication, as the [cryptography register](cryptography.md#classification-register) describes.

### Compatibility

The archive supports exactly one shape of each record: its current kind and version. There is no
migration, dual read or older-version path. Configuration records refuse the archive when their
header differs: the manifest, users, domain and resource version records are required to restore
anything. The eight state record kinds are optional: a state record whose header names a different
state kind than the manifest declares, or a version the reader does not support, is skipped with
its owned sections, and the restore reports a warning naming it so that entity starts without that
checkpoint. Any other defect in a state record, and an unknown kind tag in the manifest itself,
refuses the archive. Arrow sections must be one canonical IPC stream of the expected schema; the
restore scans each one before Arrow's reader sees it, as described under [Restore Intake And
Preparation](#restore-intake-and-preparation).

An archive holds password hashes, client secrets, TLS private keys, payload rows and branch keys.
Archive files are written owner-only, and no diagnostic, log or report echoes their contents.

## Cut Kinds

A backup captures each domain at one cut, in sequence, and records which kind it took:

| Cut | When | What it guarantees |
| --- | --- | --- |
| Quiesced | A running or paused domain, by default | Every input acknowledged before the cut is reflected in the archive and no admitted work remained at the cut. Inputs that were not acknowledged are redelivered by acknowledged ingestors after a restore, or lost for ingestors without acknowledgements, exactly as after a restart. The cut records when it engaged and released and what intake buffered, dropped and rejected meanwhile. |
| Stopped | A stopped domain | The domain's stored checkpoints, read from one database snapshot on each owner. The domain needs no pause. |
| Live | `WITHOUT PAUSE`, whatever the domain's status | The latest published checkpoints, captured without pausing a running domain: at least what a `SIGKILL` restart would recover. A WASM guest's save is its newest one, taken after the Kafka offsets the same owner captured. State and configuration need not be from one quiesced moment, but all of it belongs to one schedule of the domain: a domain that changes while its owners read it [is captured again](#the-live-cut). |
| Configuration only | `WITHOUT STATE` | Models, the domain record and resources, with no state sections. |

A quiesced cut and a stopped cut hold the domain's replicated mutation lease, owned by the backup's
execution reference, so no transaction, alteration or other command changes the domain while it is
captured. A live cut and a configuration-only capture take no lease.

A stopped cut reads what the domain's stop left on disk. That stop completes only once every
deduplicator and window branch it ended has written what it published last, including a branch an
enforced stop ended whose snapshot task was still writing, and every materialized relay has written
what it held once the tasks that change it ended, however long that write takes, as [Saving What
The Node Holds](./shutdown.md#saving-what-the-node-holds) describes. A stopped
cut that begins as soon as `STOP` returns therefore holds the same keyspaces, windows and
materialized generations a quiesced cut taken just before the stop held.

## The Quiesced Cut

A quiesced cut freezes a domain for one drain and one publication round, and the transfer happens
after the freeze ends. The leader's backup coordinator runs it in this order:

1. **Budget.** The cut's deadline is the statement's `TIMEOUT`, or the cluster's
   `DOMAIN_DRAIN_TIMEOUT`, 30 seconds by default, when none is given, counted from before the lease
   wait.
2. **Tenure and lease.** The coordinator records its leader tenure, then acquires the domain's
   mutation lease for the execution. While another command holds it, the coordinator waits for
   the committed change that lets it try and writes no requests into the log. The same execution
   rejoins a lease it already holds. If the coordinator's leader lease lapses, it waits for proof
   that it can write again in that tenure. On a running domain it then takes the node-local
   alteration guard, which keeps reconciliation from resuming the paused domain and placement
   from moving its work. If another operation has the guard, releasing it wakes the waiter. Both
   waits use the cut's deadline and report the phase where it expired.
3. **Reach.** From the domain's committed schedule, which the lease now holds still, the
   coordinator takes every node the schedule assigns the domain's work to, and the scheduled
   primary of every placement whose state the archive captures. When the cluster does not report
   one of them live, the coordinator refuses the cut before anything pauses, naming the domain, an
   entity of that node and the node. It could neither observe that node's admitted work nor
   capture its state: a crashed node lost what it held, and a partitioned one may still admit
   work. It refuses as well, naming the domain and the entity, when the schedule places an entity
   whose state the archive captures on no node, as when every node that could host it is cordoned
   or down: that entity's last state lies on a node the cut cannot name.
4. **Pause.** A replicated pause stops intake as each ingestor's `ON QUIESCE` declares, and every
   live node applies the paused state. Applying the pause spends the cut's budget, as every step
   before it does, and the cut's deadline ends it: the coordinator waits for an installation slot,
   and for every live node to prepare and then ready the paused revision, only until the deadline.
   When the deadline ends one of those waits, the coordinator resumes the domain at once and the
   cut is refused in its drain phase, naming the wait the deadline ended. A local installation or
   activation the coordinator had begun finishes first, so no node is left holding part of a
   revision, and every node's own reconciliation goes on applying the newest committed revision,
   which is now the resume: a node that already applied the paused revision applies the resume
   after it, and one that had not yet installed it installs the resume instead. The replicated
   pause write itself is not cut short. A write abandoned after it was proposed may still commit
   and leave the domain paused with no cut left to resume it, so the coordinator waits for the
   write's outcome; a pause that commits after the deadline is resumed without the coordinator
   waiting for the cluster to apply it. This refusal names the installation wait even if its slot
   is already available or reconciliation already installed the pause: an elapsed cut deadline
   is observed before polling that wait, independently of the timer driver's next tick.
   An alteration's pause keeps waiting for as long as the
   cluster's own revision budget allows.
5. **Drain.** The coordinator asks every live node and every node the schedule assigns the domain's
   work to, all at once, for each of three steps.
   A node reads the admitted work it still holds: ingestors still admitting or [finishing the read
   they were in](./data-plane-concurrency.md#when-an-ingestor-has-stopped-admitting), admitting
   generators, outstanding ingestor acknowledgement roots, relays that admitted a batch while the
   node read its view, relay and node buffers, and emitter buffers and publishes. That is the view
   the shutdown drain uses.
   The node registers with the owners of that work before it reads it, and reads again whenever one
   of them announces that work left, so it answers within one read of the moment it reaches the
   step, and a slow node delays only its own answer. A question installs no runtime state: the
   pause had every live node apply the paused state before the first question, and a node that had
   not yet stopped its intake would report its ingestors still admitting. A node answers only a
   coordinator it sees leading, and holds the question until it does. A scheduled node that is not
   live, or whose question ended without an answer, is asked again once it is live, so it keeps
   the step open until the deadline.
   - **Quiet.** A node announces the admitted work it holds each time it changes, until the
     coordinator sees every node announce none and withdraws the questions. While it holds some,
     it starts a force-flush generation to release it, unless one is already running, and another
     only once work moved since its previous one; a node that holds none starts none. The question
     stands rather than being answered, because work another node's flush sends a quiet node still
     reaches it, and the node releases that work too.
   - **Confirm.** Once every node answered that it is quiet, each starts a confirming force-flush
     generation and answers once that generation finished on it.
   - **Still quiet.** Once every node finished its confirming generation, each answers what it
     holds, at once, or once a generation another operation started on it finished. The cut is
     taken when every node holds no admitted work and runs no generation; otherwise the round
     starts again with the quiet step.

   Messages parked by `REQUIRED WAIT` are exempt, because their acknowledgements wait for input the
   paused domain does not admit and the cut captures them as state. The rows a window retains are
   not admitted work at all: the window confirmed each as it admitted it, and the cut captures them
   as window state. Each force-flush generation re-evaluates the parked messages against the state
   present, and a message whose dependency is still absent stays parked through that read, so the
   re-evaluation adds no admitted work and cannot restart the round, however slowly the state is
   read. A domain that holds no admitted work therefore re-evaluates its parked messages for the
   confirming generation alone, so a slow dependency read holds the cut for that read, after any
   periodic re-evaluation already under way when the confirmation arrives. A generation started for
   a node with nothing to release would be superseded by the confirmation after its participant had
   taken it, and the participant would read the dependency for both. Every step waits until the
   cut's own deadline at the latest. The drain never measures a budget of its own before the pause
   and restarts it once every node has applied the pause, so a pause the cluster applies slowly
   leaves the drain less time instead of lengthening the freeze.
6. **Capture.** Under the remaining budget, the coordinator checks its tenure, reads the domain's
   configuration at the applied revision, which becomes the revision and Raft log entry the archive
   records, and asks every scheduled state owner to capture at that revision, as described in
   [Capture On The Owners](#capture-on-the-owners). It refuses the cut when one of them is no longer
   reported live, and checks its tenure again afterwards. Keys may go on moving between the owners
   meanwhile; [Keys That Move During The Cut](#keys-that-move-during-the-cut) says how the archive
   holds each of them. An owner without staging room for its share says so instead, and the backup
   starts over once it has the room ([How A Backup Takes Room](#how-a-backup-takes-room)).
7. **Resume.** The coordinator always resumes the domain, outside the deadline, and records the
   release time and the quiesce counters.
8. **Release.** It always releases the lease, and checks its tenure a last time.

A pause, drain, resume or lease release that loses proposal authority leaves the admitted backup
applying under its execution reference. This includes a leader that keeps its term but cannot
confirm its lease, and a cut whose coordinator tenure changes. The client receives
`OutcomeUnknown(LeadershipLost)` and its retry, or the leader's command reconciliation, runs the
backup again with the same reference. The next attempt rejoins any mutation lease that execution
still holds and takes its cuts again. Every cut uses the declared per-domain budget. An expired
cut budget remains a definitive refusal, including expiry while lease admission was being refused
by an unconfirmed leader lease.

When a cut and its resume or lease release both fail, a definitive cut failure takes precedence
over the cleanup failure. Conversely, an uncertain cut cannot hide a definitive cleanup failure.
Both typed reports are logged with the execution reference before the selected failure reaches
command finalization. Losing authority during cleanup cannot turn an expired cut budget or a
storage failure into a recoverable attempt.

A pause already confirmed by consensus can fail while it is being applied or drained. If resuming
that abandoned pause also fails, the combined report remains definitive. A pause-application or
drain expiry still projects to `CaptureTimeout`, with the active phase and completed measurements,
even beneath the combined lifecycle context. The resume's authority loss does not replace it.

A pause the cluster has not applied by the deadline fails the backup with the wait the deadline
ended and resumes the domain. A drain that does not finish by the deadline fails the backup with the
counts each node still held and resumes the domain; an unavailable emitter keeps its publish and
acknowledgement counts outstanding until then. A tenure change at any check refuses the cut, still
attempts the resume and the release,
and leaves the command applying. The next leader holds no alteration guard for the domain, so its
reconciliation resumes the domain if it is still paused, and it re-executes every applying backup
under its execution reference: it rejoins the command's lease, pauses again, cuts, resumes,
releases, and retains its own archive for the client that retries the reference.

A stopped cut takes the lease and asks the scheduled state owners to capture without guard, pause
or drain, and refuses, as a quiesced cut does at its capture, when the cluster does not report one
of them live or the schedule places an entity whose state it archives on no node. Only then are the captured sections transferred, so neither the archive's size nor a
client's download rate lengthens a freeze.

### The Capture Fence

Branch lifecycle publications, Kafka offset commits and WASM guest saves register on a per-domain
generation before they change what they have published. When a quiesced capture starts on an owner,
it closes that generation in an instant in which no publisher is registered; a publisher that
arrives afterwards waits for the next generation. Every publication that registered before the cut
therefore completes into the database view the cut opens, and none that registered after it can
change that view. A guest's save registers before the guest is asked for it, because the rows of the
callback it follows are already on their way: the cut waits for a guest that is saving, and archives
it from after those rows. A live capture does not close the generation.

The generation stays open for as long as the capture waits. A publisher can have to wait itself
before it leaves: a guest that is saving gives its worker thread up when it runs for long or needs
memory, and the owner of a parametrizer partition waits for its followers on other nodes. If the
capture kept every new publisher out meanwhile, they would hold the worker threads they wait on, and
with every worker held the one publisher it waits for could never leave. The wait ends with the
cut's budget. A capture whose cut has ended can go on reading for a moment, and the next capture
waits until it has opened the generation again.

Two publications would make the archive wrong if they entered while the capture waits. They wait
until its cut has ended, and give their worker thread up for that:

- **The save of a guest that had not begun it.** The owner's windows have published their rows for
  the cut by then, and a window's timer can still hand a result on. A guest that counted this result
  would lie in the archive beside the rows it was made of.
- **A parametrizer partition that lets a [moved key](./partitioned-branches.md#repartitioning) go.**
  The key's new partition may have been captured on its own node before the key arrived there.

[Data-Plane Concurrency](./data-plane-concurrency.md) defines the fence's orderings; its Loom models
are listed under [Qualification Evidence](#qualification-evidence).

## The Live Cut

A cut `WITHOUT PAUSE` holds nothing, so its domain can change while its owners read it: a branch is
reset, a unit moves to another node, the domain stops. An owner that applied such a change stages
what it finds then. That can be the state of a lifetime that ended, an older copy of a unit that
moved away, or nothing of a materialized relay whose rows left the node's memory. Or the owner
fails, because the task it asks has ended.

The coordinator therefore compares the domain before and after its owners read it:

1. It reads the domain's committed records: the domain's own state, the revision of its models, and
   for every placed unit the revision of its record and of its ownership. After them it reads the
   configuration the archive will hold.
2. It asks every scheduled state owner to capture, and waits until all of them answered or failed.
3. It confirms the records through the leader's strict read, the one a [restarted
   node](./shutdown.md#recovered-ownership-is-fenced) waits for. An owner can apply a change before
   the coordinator does, and this read covers everything any owner had applied.
4. When the records are still the same, every owner read the domain as one schedule places it. The
   cut is complete, or it fails because an owner failed. A key on its way to its new partition is
   not in these records, so a live cut taken while a [partition count
   changes](./partitioned-branches.md#repartitioning) can [miss one](#guarantees-and-limits).
5. When a record differs, nothing the owners answered counts, a failure included. The coordinator
   has every owner it asked release what it staged, and starts again at the first step. An owner
   whose late answer belongs to an attempt that was overtaken never keeps it in place of a later
   one: it keeps the share it was asked for at the newest revision.

All attempts share one budget, the cluster's `DOMAIN_DRAIN_TIMEOUT`, since `TIMEOUT` belongs to a
quiesced cut. A domain that changes during every attempt until the budget ends fails the backup,
which names the last change beneath the timeout. A write that moves nothing, such as a new label or
a replica assigned to another node, repeats the capture as well. A coordinator that loses its
leadership during the read leaves the backup to the next leader, as in every other step.

### Keys That Move During The Cut

While a parametrizer's [partition count changes](./partitioned-branches.md#repartitioning), keys
move between the nodes that are captured. A backup neither waits for the change to end nor stops it.
The pause holds intake only. A unit goes on taking over the keys its catalog names, and a
processor's timer can still emit a record that needs a key from another unit.

Each owner captures in its own time. So one owner can capture before it takes a key over, and the
owner the key came from can capture after it forgot the key. Neither capture would hold the key, and
a restore would begin its branch anew.

A quiesced capture therefore leaves a key where it came from. From the moment a node begins its
capture until the domain runs again, the node makes no new request to forget a key:

- A key whose former unit was asked before that moment is already stored on this node, so this node's
  capture holds it. That request goes on, and is sent again if it fails.
- A key the node takes over later stays in its former unit as well. The capture of that unit holds
  it, however late it is taken. Where an inherited key lies in several units, all its copies stay.

The coordinator resumes the domain once every owner has captured, or once the cut failed. The archive
needs no further capture by then. As each node applies the resume, its units ask for the forgets they
withheld, and the count change goes on and ends.

The hold begins with a node's own capture and not with the pause, because a drain can depend on a
key that is moving. The former partition of an inherited key refuses the key's older records from
its release until the key's new partition has it, and the drain waits for such a record.

A partition's capture waits until the partition has finished what it is doing at that moment:
reading the other partitions' lists of keys, or taking one key over. During the hold neither a
partition nor a unit of a materialized relay begins to take over a key that no record needs. So the
pause does not wait for the keys that still have to move.

An archive can hold a key in both units for this reason. A restore keeps the copy in the key's own
unit, as [State Installation](#state-installation) describes. [Data-Plane
Concurrency](./data-plane-concurrency.md#partition-transitions-and-key-claims) owns the steps of a
claim. A cut `WITHOUT PAUSE` has no such hold, and [Guarantees And Limits](#guarantees-and-limits) says
what it can miss.

## Capture On The Owners

A parametrizer partition is a scheduled state owner. Its branch registry is stored as the
partition's branch-lifecycle checkpoint, including each key's incarnation and last activity.
A quiesced backup asks the owner for its current registry under the backup publication fence,
then archives that checkpoint with the other node-owned state. Handoff captures the current
registry before the old owner releases its unit; a successor restores the checkpoint before it
accepts new-key place requests. The branch table is reconstructed from this registry rather than
stored as a second source of truth.

The coordinator sends one capture request, naming the domain, the cut revision, whether the cut is
quiesced and whether the node stages its share or only counts it, to every node the committed
schedule names as the primary of a placement whose state the archive captures: a WASM guest save,
Kafka domain offsets, the branch lifecycle of an ingestor, a reingestor or a processor, a
materialized relay, a deduplicator keyspace or a window. The rows a reorderer holds are the one
state of a branch task that is replicated and not captured: after a restore their source sends again
every row it was not answered for, so an archived row would come out twice. [Graceful Lifecycle
05](https://app.clickup.com/t/86bd1jrzn) archives them together with their acknowledgements. Each
owner stages what its own applied schedule assigns it, at the cut revision or, for a [live
cut](#the-live-cut), at a later one. A cut whose scheduled state owner the cluster does not report
live fails, naming the domain, the entity and the node, and so does a cut whose schedule places such
an entity on no node, naming the domain and the entity; neither assembles an archive without that
state. A node that [runs no graph](./control-plane.md#a-node-that-runs-no-graph) has applied no
schedule, so a cut that needs state from it fails with its refusal. A remote request's deadline is
what remains of the cut's budget, because staging a domain's state takes as long as that state is
large. The coordinator's own share of a stopped or live capture is not cut off at the budget, but a
cut whose share ends after it fails.

An owner accepts a capture only from the current leader. It waits to apply the cut revision, with
no bound of its own because the cut's budget bounds the whole capture, brings its runtime plan
current, checks the sender is still the leader, and reads the domain's status. An owner whose
applied-state authority closes before it reaches the revision refuses the capture, which fails the
backup.

For a quiesced cut, the owner first asks each ingestor, reingestor and processor it executes to
checkpoint its current branch lifecycle, including branches created since the periodic snapshot.
An ingestor unit suspended by a partition count mismatch runs no entry point; its checkpoint is the
lifecycle it kept when its readers stopped.
Each deduplicator and window branch publishes on that request: a deduplicator its keyspace, a
window its retained rows when they changed. The archive records a quiesced cut's window as a final
copy, because the drained domain gave the window nothing to confirm after it; a live or stopped
capture archives the copy kind the branch last published, final or running with the domain time it
was published at. A WASM branch publishes nothing for the cut and its guest is not asked to save:
the save that ended its last callback is already its newest one, and the cut takes it from the state
store when that holds it and from the owner's memory otherwise. A live capture requests publication
only from inferencer primaries, including their current branch lifecycles, so newly active branches
do not depend on the periodic snapshot interval. Intake keeps running and those branch publications
need not describe one quiesced moment. Capture then runs as one storage job:

1. A quiesced capture closes the domain's capture fence.
2. Every Kafka offset state and branch lifecycle checkpoint assigned to the node is sealed into the
   state store and synchronized to disk. A lifecycle that has not published its first checkpoint
   contributes none.
3. One database snapshot lists the domain's checkpoints, except the WASM guests' own, by placement
   and stored size without reading their payloads. Everything the capture later reads from the store
   for them comes from this snapshot, however late it is read.
4. Only then does the cut read the guests. It keeps the newest save of every WASM branch whose save
   the store does not hold yet, by sharing it with the branch, and lists the stored saves in a second
   database snapshot. An input's offset moves only after its guest has saved, so a save is never
   older than an offset the same owner captured, also when a live cut lets both go on meanwhile. A
   save that leaves memory between the two reads is stored by then, so the second snapshot holds it.
5. A branch lifecycle is read only when a WASM, deduplicator, window or inferencer branch of its entity needs a
   typed key, one lifecycle at a time, and only the needed keys are kept. A branch its lifecycle no
   longer holds was evicted and contributes nothing, even when its checkpoint remains for local
   reappearance.
   A guest in memory names its branch itself, so a live cut also takes the save of a branch that is
   too new for the lifecycle it read.
6. A running or paused domain contributes the deduplicator keyspaces, windows and inference tensors its branch tasks
   published, each superseding its stored checkpoint, and the fresh materialized relay generations
   it captures under each relay's assignment barrier. A stopped domain contributes stored
   checkpoints only, materialized relays included.
   A guest save the cut kept in step 4 supersedes its stored checkpoint. The copies a correlator's
   branches saved are among the stored checkpoints, and no capture selects them: the declaration
   of that state leaves it out of the archive until
   [Graceful Lifecycle 06](https://app.clickup.com/t/86bd1jt22).
7. Each selected state becomes archive sections in the one staged file that holds the node's share
   of the domain, one checkpoint at a time.

The cut keeps what it captured while it stages it, and staging takes more of the same memory
classes, so the cut and its staging are one attempt within an owner's shares of `restore_metadata`
and then `bulk`. The owner starts with the largest known conversion charge for its scheduled
primary units' stored branch lifecycle and Kafka offset checkpoints. It reads their sizes without
opening their bodies. Each of these checkpoints converts on its own, so their charges do not add
together. The bulk share starts from the fresh materialized generations the cut would capture now,
beside the staging working set. Every charge of the attempt, the stored views it maps and the
readers it opens included, is drawn from these shares.

A changed checkpoint or a later reader can reveal a larger working set. The attempt releases its
charges and its staged file before retrying within a larger share. The owner waits for room in the
class whose share it needs to grow after releasing that share. The lifecycle checkpoints a quiesced
cut asks its entities for run before the owner takes its shares, on tasks that take charges of their
own.

| State | How it becomes sections |
| --- | --- |
| Inferencer tensors | Current inference routes provide immutable published generations. The cut freezes one generation per active lifecycle key, superseding its stored checkpoint. Quiesced and live captures request the scheduled primary's branch checkpoint, publishing its current session and lifecycle without running the model; live capture keeps intake running and retains crash-consistent semantics. Stopped cuts read the selected native checkpoint under bounded admission. Capture projects shapes and streams exact F32 bits into `state.bin`; its descriptor records the same publication revision and incarnation with the staged length/digest. The archive exposes no native snapshot frame. |
| WASM guest save | The save stays in the cut's snapshot until its scheduled generation has been checked, so a superseded save is never opened. The storage job records a segmented header's bounded size, and staging admission uses that size without a database read on an async worker. Saves are opened one at a time: the inline checkpoint conversion is charged to `restore_metadata`, and the raw bytes stream into the share's file under a bulk working charge of two persisted 64 KiB checkpoint segments beside the staged writer's output buffer, 192 KiB at the default bulk chunk, so neither another save nor an encoded guest section is held whole during the write. One read supplies the bytes and the descriptor's revision, and the staged writer seals the section's actual length and digest. A save the cut kept from memory streams from there under the bulk working charge alone, and the cut lets go of it once its section is staged; a branch that saves again meanwhile holds one more save until then. |
| Kafka offsets and branch lifecycle | The checkpoint is read once into an aligned allocation charged to `restore_metadata`, its entries convert one at a time, and the record streams through the staged writer's output buffer, one resolved bulk chunk charged to `bulk`, into the share's file, which seals its exact length and digest. Serializer scratch of one resolver per entry is charged beside it. The file takes staging room as the record's bytes reach it. |
| Materialized relay | Shared Arrow row views, typed branch keys, per-row watermarks, revision, ownership fence and branch generation, taken under the relay's assignment barrier with at most 8 MiB of row metadata charged first. Capture reads the entries current at the cut, including updates since the periodic snapshot, and never waits for that interval; a live capture takes the same complete generation under the barrier. An empty relay contributes an explicit empty generation. A stopped relay is read from its stored checkpoint view, one bounded group at a time, retaining the original Arrow bytes. |
| Deduplicator keyspace and window | Every key with its first-seen time and the branch incarnation the keys belong to, or every retained row with its aggregate arguments, admission sequence, watermarks and branch incarnation, every linear histogram's pending delayed removals and the window's copy kind, written as an rkyv descriptor beside bounded Arrow groups. A branch with no live publication on its owner, an inactive window with a sealed publication included, contributes its stored checkpoint. |

A stored keyspace or window selection retains the cut's database view until its scheduled owner and
schema are checked. The owner opens one selected checkpoint at a time, takes staging room for it
beside the share's file, streams it there in 64 KiB blocks, and admits an immutable mapping of it
after unlinking its temporary name; the checkpoint's revision comes from the same read as its bytes.
Before opening a stored branch checkpoint, the owner reserves three persisted segments and 8 KiB of
framing alongside the output buffer sized by the node's resolved bulk chunk. The output share has a
64 KiB minimum. Inferencer capture reserves twice the snapshot footprint and two fixed 64 KiB blocks
alongside the same output share. A stored inferencer's retained charge grows without waiting for a
second grant. Keyspace validation compares borrowed native keys for uniqueness and records their
sizes, and only the next archive group is converted into owned key parts. A stored window validates
its header, sequences, identities and delayed removals, indexes its native column sections, decodes
one native group at a time to find the canonical archive boundaries, releases those columns, and
then reads only the sections each input or argument group overlaps. The descriptor and every group's
order, bytes, length and digest follow the same archive contract as a live publication's.

Capture fills each Arrow group to at most half of its bound, so a group's encoding never exceeds it;
a single larger row or key takes a group of its own. Cancellation is checked between stored chunks,
identities, keys and entries, and an interrupted conversion drops its files and returns their room.
An owner whose staging area has no room for the share now answers so and keeps nothing: it holds
memory while it writes, so it never waits for room there. The share stays registered under the
backup's coordination identity until the coordinator received the domain's sections and releases it,
or until the owner's [archive retention](#archive-retention) does, as soon as the coordinator's run
ends or at the instant the full `COMMAND_RETRY_VALIDITY` has passed since it was staged.

Only the node the committed schedule names as a unit's primary captures its placements. An owner
runs the capture steps above for the placements it is the primary of and for no others, so the
archive holds each placement once. A replica's copy is never sealed, listed, read or charged, so a replica's
admission refusal cannot fail a cut. Owners agree on the primary because the cut's mutation lease
keeps the domain's schedule from changing, automatic placement included, while the cut is held; a
replica owns a placement only once failover promotes it, after a cut has released the lease. An
entity that executes on every cluster node, such as an HTTP or WebSocket endpoint ingestor or a
Syslog listener, still has a scheduled primary: the first node by name that the schedule assigns
it to, and only that node archives its branch lifecycle. After an owner has staged its sections,
the coordinator asks it for its inventory: the path, length, digest and kind of every section it
staged for this capture.

## Staging Room

Every node keeps the files it stages in one area of bounded size,
`--runtime-snapshot-staging-bytes`. A file takes its room before it is created and gives it back
once its last reader ended. Room is counted in whole MiB, so an empty file takes one. A full area
makes its users wait; it refuses only what is larger than the whole area.

| Who takes room | How long it is held | When it is taken |
| --- | --- | --- |
| A file that ends by itself: a save on its way into the state store, or a copy of another node's state | Until the file was stored or read | All of it at once, before the file is created. The file never needs more. |
| A backup or a restore, whose files stay for as long as the operation needs them | Until a backup's archive is collected or expires, or until a restore ends | As a *promise*: the area keeps that much for the operation, which creates its files within it. |
| The file of a relay's last save, kept to be offered to other nodes | Until someone else needs the room | It is given up, the oldest first, whenever that lets someone who needs room have it. |

A promise would leave room idle until its owner writes. So the area lends it to files that end by
themselves, and the owner of the promise waits for exactly those files before it writes. Room is
given in this order:

1. what an operation was promised and now needs;
2. files, in the order they asked. A file that is certain to fit once the files before it end is
   waited for. A file that first needs a promise to end is passed over, so it holds up no smaller
   file behind it for as long as a backup or a restore takes;
3. new promises, in the order they were asked for, once the area could keep every promise and still
   hold any single file that waited longer.

Two rules keep these waits free of cycles. Whoever waits for room holds no share of a memory class
and no stream to another node, since a file that must end first may need either. And an operation
that keeps several files asks for all of them in one promise, instead of waiting for one while it
holds another. The `nervix-staging-room` crate owns the order, and its proofs, property and Shuttle
checks hold it to them.

A save never waits for room, because a stop, a planned move and every other change of a node wait
for the save. [Generation Storage](#generation-storage) describes what it does without room.

### How A Backup Takes Room

A backup asks for nothing while there is room. Its first attempt takes room as its files grow, where
the area can promise it at once, and waits for nobody. When a node has no room for more, the attempt
ends:

1. The backup gives back everything it staged, on every node.
2. It counts its files. Every owner reads its share again and stages none of it, and the coordinator
   lays the archive out from the counts. The count reads a running domain as a live cut does, so it
   pauses nothing. A stored checkpoint has to be copied into a file before its sections are known;
   an owner without room for that file counts the checkpoint's own length instead.
3. It asks one node after another, in the order of their names, to promise the room it counted
   there. An owner captures one domain at a time and gives each share back once the coordinator
   received it, so it needs its largest share and the largest checkpoint copy beside it. The
   coordinator needs its own shares, the largest copy it reads itself, and the one file that holds
   every section it receives from other nodes together with the archive's frame.
4. It starts over and writes within what it was promised.

State can grow between the count and the attempt, so a promise can fall short. The backup then
counts again, and asks the node that fell short for at least twice as much, up to its whole area. A
backup that needs more than a node's whole area is refused, with the room it needs and the size of
the area.

While it waits, the backup holds the promises it already has and nothing else: no file, no memory
and no domain, so every domain it backs up keeps running. The wait ends without room when the retry
validity of the backup's execution reference ends, from when on nobody could download the archive;
when the coordinator stops leading; and when the node that is asked leaves the cluster. Every backup
asks the nodes in the same order, so it only waits for a node after the nodes it already holds room
on, and two backups never wait for each other.

A node keeps its promises beside its shares, under the backup's coordination identity, and gives
both back as [Archive Retention](#archive-retention) describes. What the coordinator's own node
keeps ends with the attempt itself, however it ends, the stop of that node included.

### How A Restore Takes Room

A restore waits once, before it reads a chunk of its archive, for all the room it will ever need.
That is the room of its archive and, if it installs archived state, up to 8 MiB beside it, which the
restore converts checkpoints in. It asks for no more than the area has, so an archive close to the
size of the area gets a smaller room beside it. One MiB is enough; the plan refuses an archive that
holds state to convert and leaves nothing beside it, before anything changes. A dry run and a
restore `WITHOUT STATE` ask for the archive's room alone.

The wait ends without room when the leader stops leading, which redirects the client; when the retry
validity of the restore's execution reference ends; and when the caller goes away. The client is not
told that it waits, so its own limits still run: a client's limit for handing over one frame and the
listener's limit for one call can cut a call that waits. A cut call loses nothing. The client sends
the restore again under the same execution reference, and the new call takes a new place in the
line.

From then on nothing the restore writes waits for room, or fails for want of it. Its conversion room
is never lent. A converted checkpoint takes more than that room when the area can spare it at that
moment, and is otherwise [written in pieces](#checkpoints-in-pieces). The nodes that receive the
checkpoints write them into their state stores as they arrive, and need no staging room at all.

## Transfer, Assembly And Retention

Backup uses these interconnect operations, all bound to a coordination identity that names the
coordinator's node, its process epoch and a sequence, which the transport ties to the authenticated
sending process:

| Operation | Direction and form | Pool and subquota | Deadline | What the receiver checks |
| --- | --- | --- | --- | --- |
| Drain | The coordinator to every live node and every node the schedule assigns the domain's work to, all at once, one question per node and step, over the [drain exchange](interconnect.md#drain-exchange) that carries every question to a peer in one stream; the coordinator answers itself in-process | Management, Progress | The cut's deadline ends every question; a question waits for its node for as long as the node lives | The node takes the question once it sees the sender lead, and holds it until it does. Without installing runtime state, which the pause already applied, it announces its admitted work at the quiet step until the coordinator withdraws the question, starting force-flush generations to release what it holds, answers the confirm step once the confirming generation it starts finished, and the still-quiet step with what it holds then. |
| Staging room | The coordinator to one node after another, in the order of their names; the coordinator answers itself in-process | Commands, Staging Room | The end of the retry validity of the backup's execution reference, or of the coordinator's tenure | The sender is the current leader. The node answers once its staging area can promise the room, and waits for that as long as whoever holds it needs it. It refuses only more room than its whole area has. |
| Capture | The coordinator to every scheduled state owner, concurrently; the coordinator answers itself in-process | Management, Shared | What remains of the cut's budget | The sender is the current leader, the node has applied the cut revision, which it waits for with no bound of its own, its runtime plan is current and the sender is still the leader. The reply says that the share is staged, how much room it would take, or that the node has no room for it now. |
| Capture inventory | The coordinator to each node, unary | Management, Shared | What remains of the cut's budget | The sender is the current leader. The reply lists that capture's sections in path order within one management message of at most 68 KiB. |
| Section fetch | The coordinator to the node that staged a section; a streamed response with its exact length | Bulk, Shared | None: the cut has ended, so the stream opens and is read for as long as the node and its connection live | The sender is the current leader and the capture's coordinator. The section is read in 1 MiB reads from the file of the node's share, which keeps its room until the last of these reads ends. |
| Section release | The coordinator to each node that staged sections, unary, once its fetch of the domain's sections ends, whether or not the fetch completed; to each node a live cut asked, once an attempt is taken again; and to every node the backup reached, once it needs nothing more there | Management, Shared | None: it waits for the node for as long as the node lives | The sender is the capture's coordinator. The node drops its share of the domain, or everything it keeps for that coordination, its promised room included; what a request it still works on comes to is dropped at once. A failed release leaves everything to the node's archive retention. |

The coordinator fetches a domain's sections after it resumed the domain, before it cuts the next
one. A fetch takes the bulk pool's shared stream and admission rather than the Snapshot subquota
that materialized readers, replica checkpoint transfers and consensus snapshot transfers share. The
cut publishes new checkpoint revisions, and a replica catching up a state above the bulk budget
holds the one Snapshot stream toward its owner for as long as that transfer takes, which on a loaded
node can be long. A section waits for its stream as long as its owner lives; any failure of the
transfer ends the backup. The coordinator takes the staging room of an owner's whole share before it
opens the first stream, so it never holds a stream while it waits for room. It writes each chunk
from the stream's receive window straight to the archive's own file, without a copy in bulk memory,
and checks each section's length and digest against the inventory. Sections the coordinator staged
itself are taken as they lie.

Once every domain is captured, the coordinator assembles the archive. Each domain's models are
rendered as canonical text and parsed back, and must equal the committed models. Each included
resource version's upload is read from the coordinator's resource store, once to check its size
against the catalog and once to copy it, verified again. The manifest names the producer and
language releases, the cluster, the capture time, the scope, whether resource bytes are included,
and each domain's revision, Raft log entry and cut; the layout then fixes every section's place. An
archive is not one file. Sections the coordinator captured itself stay in their own files, while
every section received from another node and what lies between the sections—the manifest, the
entries' headers and the sections the coordinator produces itself, resource uploads included—share
one file. A download reads all of them in the archive's order, as one stream of bytes. So a
captured section takes room on the coordinator once, and an archive needs hardly more room than its
own size.

A finished backup records its outcome in its command execution: the archive's size, digest, capture
time, retention deadline, whether resources are included, its user count and each domain's
revision, cut, section count and section bytes, and the process incarnation of the node that
assembled the archive and retains it. The archive itself, the staged sections and the manifest are
never written to consensus.

The coordinator retains the archive in memory, under the execution reference, until the first
download that queues its last frame or until the reference's retry validity ends: 15 minutes by
default, counted from the time the reference was issued. A restart loses every archive a node
retained. A download is served only to the user who ran the backup, and only by the node the
recorded outcome names: leadership can move after a backup completes, and the client can recover
the outcome from any node, so the leader is not necessarily the node that holds the archive.

- A node that the recorded outcome names streams the archive while it retains it, and refuses the
  download once a download collected it.
- Any other node that applied the outcome sends the client to the named node, with that node's
  endpoints, while the named process incarnation is live, and refuses the download once it
  restarted or left the cluster.
- A node that has not applied the outcome redirects the download to the leader, which answers from
  it. An outcome reaches a client only once every live node applied it, so this happens only for a
  reference no backup recorded or one still applying.
- An archive a node retains under a reference whose recorded outcome names another node belongs to
  a run whose outcome was not recorded. It is released when a download asks for it, and never
  streamed. A run whose outcome the cluster refuses to record releases its archive at once.

The download streams chunks of at most 256 KiB with four frames queued
ahead of the client, and each frame must reach the client within its request timeout; the
download as a whole has no deadline, because an archive can take far longer to transfer than a
command takes to run. [Sessions](./sessions.md#backup-downloads) and the [Client Session
Protocol](./client-session-protocol.md) define the call, and [Backup And
Restore](./backup-and-restore.md#downloading-the-archive) what each client does with the bytes.

## Restore Intake And Preparation

A restore streams its archive to the leader through the `RestoreBackup` call. The first frame names
the statement, which must be exactly one `RESTORE`, and the archive's declared size and BLAKE3
digest; every later frame is a chunk. A follower answers with the leader before it reads a chunk,
for a dry run too. The leader waits until its staging area has [room](#how-a-restore-takes-room)
before it reads one, and refuses at once an archive larger than the whole area. It charges each
chunk to bulk memory, and refuses a stream that carries more or fewer bytes, or other bytes, than it
declared. Staging runs inside the request, so a stream the client abandons drops its writer and
returns its room, and nothing is admitted. Once the whole archive arrived, the restore runs in a
task of its own, and a client that disconnects no longer stops it. A call that waited for room asks
again what became of its restore before it reads a chunk, because an earlier call for the same
execution reference can have gone on meanwhile. A restore that ended is then answered with its
outcome, and one this node is applying as still applying.

Preparation then verifies and describes the archive under admitted memory, on worker threads:

1. **Manifest preflight.** A 512-byte read, charged to bulk memory, validates the first tar header
   as the regular `manifest.rkyv` entry within the record limit. The manifest then decodes under a
   `restore_metadata` charge of sixteen times its length plus 2 MiB.
2. **Measuring pass.** One verifying read of the whole archive sizes the retained preparation
   reservation: sixteen times every record's bytes, the manifest included, sixty-four times every
   model text's bytes, and 2 MiB of fixed overhead. Resource uploads, guest saves and Arrow groups
   stay on disk and are charged separately when they convert. The measuring pass gives its own
   charge back first, and the reservation is then waited for in the `restore_metadata` class, 2 GiB
   per node by default, while the restore holds nothing of it: a full class holds the restore back,
   and a description larger than the whole class is refused at once, before anything changes.
3. **Description.** A second read decodes every record into the archive description under that
   reservation, with each domain's model text, at most 64 MiB.
4. **Parsing.** Each domain's text is parsed behind the node's control semaphore. Every statement must create
   one model, without `IF NOT EXISTS`; a failure names the domain, the statement's number and its
   line.

The description, the parsed Models and the reservation share one lifetime, and every later
conversion job retains that owner through cancellation. Later reads of a verified archive open
sections at their recorded offsets without digesting them again. A section read whole is read in one
storage job, in blocks of the node's bulk chunk, under a bulk charge of exactly its bytes, taken from
the share its conversion holds.

Unless the restore is `WITHOUT STATE`, preparation then converts state as installation will: every
archived branch key, including a parametrizer partition owner's registry key, is checked against the
parametrization its restored entity declares, and every materialized relay, deduplicator keyspace
and window is converted under the shapes the restored models give it. Planning only counts what a
conversion writes and keeps none of it, so it takes no staging room. A dry run runs the same
conversion, so a dry run that succeeds plans an archive whose state installs. [Archived Branch
Keys](./backup-and-restore.md#archived-branch-keys) defines the key check.

Every Arrow section is scanned before Arrow's reader sees it, whatever digests the archive carries
for its own bytes: it must be one stream of a schema message, one record batch and the end marker,
each message opening with the continuation marker and every declared length within the section, with
only field types Nervix carries, no dictionary encoding and no compression, and a record batch whose
field nodes and buffers match its schema. A section whose framing does not hold is refused as
misframed and any other mismatch as undecodable, before anything is allocated from a length the
section only declares.

### Converting Archived State

Archived state reaches each node's native checkpoint encoding through bounded conversions.
Materialized relays, deduplicator keyspaces, windows and inferencer tensors validate in planning, a dry run included,
and again in installation; branch lifecycle and Kafka offsets convert when installation stages
them:

- **Materialized relays.** Planning verifies each group's Arrow schema, row count and unique typed
  branch identities, checking every record identity's branch as it reads it. Conversion writes each
  group's native identity and column sections into the checkpoint as soon as they are encoded, and
  fills in the header, which counts them, at the end. The checkpoint is installed like a guest save,
  including a container larger than the 32 MiB bulk budget. Typed branch uniqueness has an
  independent 8 MiB commands reservation. Loading draws the native row views and the decoded columns
  it keeps through installation from one `state_read` share, which it waits for while it holds
  nothing of that class; a load that outgrows its share gives everything back and loads again within
  the share it needed, rather than refusing further groups. Row projection and Arrow encoding share
  one admission and one bounded job behind the control semaphore, so projected columns never wait
  for a second grant while retaining the first, and typed native identities convert only after their
  allocation is charged.
- **Deduplicator keyspaces.** Every key group decodes under the exact Arrow schema the restored
  named key schema declares, one bounded group at a time, charged to bulk memory only while it
  converts. The restoring task admits a group's keys in cooperative units of 1,024 rows, yielding
  between them. The conversion holds the keyspace as the runtime holds a restored one, every key
  normalized in an expiry map, which is how a key the archive holds twice is found and refused; each
  key's entry, parts, values and serializer resolver are charged to `restore_metadata` as its group
  is admitted. The native checkpoint then streams from the resident keyspace into a staged file one
  entry at a time, in exactly the encoding the runtime writes for the same keys. The bulk grant
  covers the node's resolved writer buffer with a floor of 2 MiB.
- **Inferencer tensors.** Planning checks the scheduled unit, schema/model fingerprints, declaration
  shapes, exact length/digest, typed branch fingerprint and lifecycle incarnation. The restored
  parametrization checks the descriptor's key and names the branch in a refusal. The same conversion
  runs again during installation. One admitted storage job reads only the verified archive slice
  through a cancellable 64 KiB reader and wraps its identical ordered F32 bits in the current native
  snapshot frame. No ONNX invocation, cast or shape normalization occurs. The job reserves twice
  the model's snapshot footprint, the fixed 64 KiB reader and the configured writer buffer with a
  64 KiB minimum output share. The result streams through the existing authority-fenced installer
  to the scheduled owner and replicas.
- **Windows.** Each archived group's input rows, then its argument columns, decode under the
  window's input and argument schemas and are written into the checkpoint as soon as each is
  admitted, so a conversion holds one archived section and its decoded batch at a time and never the
  whole window. Conversion checks row counts and each delayed histogram bucket against the restored
  histogram's bucket count. When a group's row identities fit one 1 MiB identity record, its
  archived input and argument sections become the checkpoint's Arrow sections unchanged; otherwise
  the group splits into groups that fit, whose columns are projected again. The delayed removals
  follow the rows in bounded typed sections. The window header, which counts the rows and the nested
  containers' bytes, and the header of each nested container are written last, into the places left
  for them.
- **Branch lifecycle and Kafka offsets.** Each converts entry by entry directly into a staged file.
  The bulk grant covers the resolved writer buffer with a floor of 2 MiB, including when branch
  lifecycles are regrouped to match the restored partition count. The restore metadata charge covers
  one serializer resolver per entry and the largest entry's nested resolvers. Completed native files
  retain their actual length, digest and rounded room until their last reader exits.
- **Guest saves** need no conversion and stream from the staged archive.

The preparation reservation covers overlapping owned archive values, aligned decode buffers, model
parsing and planning copies, branch text and typed-key conversion, and native serializer resolvers.
A window descriptor's record already carries each retained row's watermarks, so its record charge
covers the per-row identities a window conversion builds one group at a time. Resolver scratch
therefore grows with entry count, while strings and encoded checkpoint output stream. Archive
readers retain their staged file and its room through the storage job that reads them, including its
cancellation.

A full memory class or held CPU permits never fail a restore. Each conversion is one attempt within
its own share of bulk memory, which it waits for while it holds nothing of the class: a keyspace's
share for its groups and its encoding; a window's, and a materialized relay's conversion or
regrouping, for everything. Every bulk charge the attempt takes is drawn from its share, the
archived sections it reads included, so the attempt never waits for bulk memory, and each group
gives its charges back to the share before the next. An attempt that needs more than its share gives
everything back, its unfinished file and admitted keys included, and the conversion runs again from
its first group within a share at least twice as large. The starting share comes from the largest
archived group and the native encoding working set, so a conversion rarely runs twice for want of
memory. A request larger than a whole memory class, and content that does not fit the restored
shapes, end it at once.

A keyspace's keys take their restore metadata at once and never wait for it, because the restore
holds its archive's description in the same class. What the class has free holds them in the ordinary
case, and they give it back when the conversion ends. Keys the class has no room for now end the
conversion, and the restore then gives back everything it holds of the class: the keys, the archive's
description, the parsed Models and the plan. It waits, holding nothing, for one charge of its
description and the room its conversions can take, opens the archive again and goes on:

- **Planning** plans the whole restore again, with its conversions drawing from that room, and gives
  the room back once the restore is planned.
- **A restore that applies** keeps the steps it recorded and what its installation staged, goes on
  with the keyspace that found no room, and gives the room back when that step's last keyspace has
  converted.

So another operation that waits for the class, or another restore, is never held up by a restore that
waits for it. The room is what the archive says the largest keyspace concerned can take: each key's
entry, parts and resolver, the 32 bytes each of its decimal parts holds its value in, which a decimal
column of up to 38 digits does not cover, the bytes of its groups, which bound its other values, and
the encoding of its largest entry. It is at most what the class holds beside the description. Keys
that need more than that can never fit, so they refuse the restore at once while it is planned,
before anything changes, with the bytes they need and the bytes the node has.

## Planning

The restore planner is a synchronous pure function. Its inputs are the statement, the archive
description with its parsed Models, the existing users and domains, and the steps the restore
already recorded; its output is the plan, or a typed refusal. It runs behind the node's control
semaphore.

- **Scope.** `RESTORE CLUSTER` takes a cluster archive and every domain in it; `RESTORE DOMAIN` one
  domain of a cluster or domain archive, under its archived name or `AS` a new one.
- **Users.** Each archived user under the `ON EXISTING USER` policy. Under `FAIL` every existing name
  refuses the restore before anything changes; a step already recorded is not planned again.
  A replacement uses the destination's applied Raft revision for its credential identity. The
  stored user and the recorded import step change in the same write. Applying that state invalidates
  earlier authentication locally, including after a snapshot. It preserves the destination owner of
  retained commands, uploads, transactions and archives. If the restore replaces its own account's
  credential, the guarded transport ends while the accepted restore and its outcome remain owned by
  that account.
- **Names.** A target domain name that exists refuses the restore, unless the restore already
  recorded creating it.
- **Resource versions.** Only completed versions are imported, under their archived numbers; a
  version the source assigned to a failed or unfinished upload stays a gap. Each imported version's
  archived upload must match its root checksum, which the plan compares with the upload section's
  verified digest, and must lie within its resource's declared sequence.
- **Pinning.** Every binding of every model must name an imported completed version by number.
- **Lifecycle.** The target is created stopped, with its archived pace, start
  generation and latest start point, and no clock mapping. With `RESUME`, the plan also carries the
  activation: running, with the archived clock mapping. A paced archive without a committed mapping
  cannot resume and is refused.
- **Model run.** Each domain's models are planned with the transaction planner against the domain as
  the restore will create it: stopped, without models, and with exactly the imported versions as
  completed uploads. A dry run reports that run's [transaction impact
  report](./transaction-quiescence.md) for each domain and every step as planned.

## Admission And Durable Progress

A restore is a persistent command under its execution reference, like every command that changes
the cluster; see [Command Completion](./command-completion.md). Its request identity is the BLAKE3
digest of the statement and the archive's declared size and digest. The leader admits it only after
it verified, prepared, planned and converted everything, and the admission binds a domain mutation
lease to the execution for every target domain, so no other command changes those domains while the
restore applies. Concurrent attempts with one reference on one node serialize on that reference.

Consensus keeps the restore's progress in its execution record: the statement, the archive identity,
the steps already applied, and the user outcome. A step is applied through a consensus command that
names the restore and the step, and consensus refuses a step whose prerequisite is not recorded and
a step recorded with a different effect. A recorded step is never applied twice:

| Step | How it is applied and recorded |
| --- | --- |
| Import users | One command imports every user under the policy and records the step. |
| Create domain | One command creates the stopped domain with its declared resources and their next version numbers, closes its installation gate, and records the step. Every live node then applies the stopped domain. |
| Import resource versions | Each version is installed from its archive section on the leader and published under its archived number through one command per version, keyed by the restore so that a repeat finds it imported, and the restore waits until every live node installed it, exactly as an upload completes. One more command records the step. |
| Apply models | The models are applied as one batch under the restore's lease, with full graph validation and the leader's content checks, unbounded by a transaction's statement and source-byte limits; an attempt that finds exactly these models already applied skips the batch, and any other models fail the step. State installation follows, and one command records the step together with the installed generation, which opens the installation gate, and, with `RESUME`, the activation. |

At the model step, one consensus snapshot supplies the target's Models, completed resource versions
and committed parameter record. Resource pinning and graph validation use that snapshot's values;
binding and content preparation retain its publication inputs through their waits. Schedule
preparation consumes those inputs, and both application preflight and replicated apply compare
the complete parameter record and revision before publication. A limit changed since archive
preparation can therefore refuse this model step before any of its Models become committed. The
restore's domain lease excludes competing domain mutations; global parameter publications remain
independent and are fenced by that captured record.

A step that fails ends the restore. The steps recorded before it stay applied, and a domain the
restore created stays stopped with what it committed; when the domain was created but did not become
usable on every live node, the create step itself stays applied and is reported as failed.

Client configuration inspection within the accepted apply-models step waits for command-memory
capacity and use a blocking thread for I/O. Temporary admission pressure does not fail a step
after its earlier effects have committed. The node retains the restore's archive and domain lease
through this wait; it holds no inspection copy before its memory charge is admitted. The service
task's shutdown cancellation drops the wait, and a worker already running retains its charge until
it exits. Oversized charges, a closed executor and actual configuration failures still fail the step.

Only the leader the archive was streamed to holds it. When leadership moves while a restore applies,
the restore stays applying. A leader that holds the restore's archive resumes it at its first step
not recorded; otherwise a client that sends the archive again under the same execution reference
gives the new leader what it needs, and the Rust client does so when it is redirected or its
connection fails. A repeat with the same reference while the restore applies on that leader is
answered at once, and one after it finished receives its recorded outcome and report. If no client
sends the archive before the reference's retry validity ends, the leader ends the restore as failed
after the steps it recorded, at the instant that validity ends. Every node that holds a copy of the
archive releases it as soon as the restore no longer applies, wherever it ended: the leader that
records the outcome releases its copy then, and another node, such as a former leader the client
streamed the archive to, as soon as it applies the record that ended the restore. A copy whose
restore still applies is released when the reference's retry validity ends. An attempt still
reading the archive keeps its file until that read ends, and a dry run releases its archive when it
answers. [Archive Retention](#archive-retention) describes how a node notices each of these.

## State Installation

State installation runs inside the apply-models step, after the models published the domain's
stopped schedule, so state is staged under the placements the restored schedule computes for this
cluster.
Decoded materialized containers keep their metadata and column charges in the independent
`state_read` pool until a unit's state is built from them or their last source reader ends. A unit's
state is built as soon as its container is open, so a relay of several units never keeps one unit's
charges while the next one opens. Its capacity is its own, 1/16 of the node's memory by default,
leaving Data to the work that evaluates, encodes and dispatches while those source columns remain
admitted.

Partitioned processors restore each archived branch under the partition unit the restored count
places its key in, including that unit's generation and ownership fence. Each unit starts its own
supervisor, state writer and replica poller. Moving or restoring one unit retains the sibling units'
tasks and state identities.

An archive carries each key and the unit that held it. A direct key's field fingerprint is its
partition seed; an inherited key retains its external coordinate, admitting epoch and actual unit.
For every entity a parametrizer's partitions divide, restore resolves each archived key against the
restored layout and stages every piece of the key's state for its authoritative unit:

- each deduplicator, window and WASM section is installed under the key's unit;
- each unit's branch lifecycle holds the archived entries of the keys it owns, from every archived
  lifecycle of the entity, at the newest revision any of them had, which is at least the
  incarnation of every entry;
- each unit of a materialized relay holds the archived rows of the keys it owns, regrouped from
  every archived unit into the unit's own checkpoint.

A backup cut [while the branch's keys moved between units](#keys-that-move-during-the-cut) can hold a
claimed key twice: in the unit the count current at the cut places it in, where its claim installed
it, and in the unit that released it and had not forgotten it yet. The restore keeps the copy in the
key's own unit, since the released copy stopped changing when it was released; a lifecycle entry
archived in neither keeps the one last active. A direct parametrizer begins its first partition
epoch with every key in its partition. An inherited parametrizer's `partitions.rkyv` restores the
captured external observations, partition epochs, holding units and installed intake counts before
discovery. Copy selection retains the newest admitted origin; equal-authority ambiguity is refused.
A retained direct key during an inherited transition stays in the actual holding unit the capture
records until a later input claims it.

Running generators enumerate only their own source partition and keep remote source views only in
their task-local read cache. They describe
the selected owner's complete sealed identity before each reuse and replace a changed view even
when its revision equals or precedes the one they observed before restart or restore. Cached
rows carry their admission charges in the separate bounded `state_read_cache` pool, 1/16 of the
node's memory by default. Optional retention never
waits for space: a full pool returns the complete current read uncached. Cached references are
released before replacement admission and on
quiescence or failure. They neither persist nor select a restore generation; complete publication,
handle clearing and the installation gate remain the authority for resumption.

Snapshot metadata and Arrow decoders request their scratch memory without queueing while their
encoded input occupies the bulk pool. A refusal releases that input and preserves the typed
admission cause; a generator tries a complete source read again on its next occurrence. It does
not treat the refusal as absent or corrupt state. Small framing reads end before the next read,
so a stored snapshot does not retain a preceding frame's storage working charge across it.

### The Installation Authority

The coordinator first admits an installation generation through consensus. The admission is refused
unless the leader tenure is current, the domain is stopped, the restore holds the domain's lease and
its prerequisites are recorded, and no other execution owns the domain's installation. The admitted
authority names the leader, its term, the restore execution, the lease's revision and the
generation, which is the log position that admitted it, and the gate records it as installing. A
retry or a resumed restore always admits a new, higher generation.

Every storage mutation of the installation, local or on another node, runs under the consensus
applied-state read guard, which it holds while it checks that the tenure is still the authority's,
that the gate still records exactly this authority as installing, that the execution is still an
applying restore, that its lease and lease revision still match and that the domain is still
stopped, and then performs the mutation. Advancing the applied state, and with it releasing the gate
or admitting a newer generation, needs that lock's write guard, so no stale coordinator, however
delayed its request, can stage into, publish or clear a domain whose installation has moved on. The
state store separately refuses a publication with another authority whose generation is not newer
than the one it selected.

### Staging

The coordinator checks every archived branch key again against the schedule it installs under, then
stages each compatible checkpoint on every node the schedule assigns it to, owner and replicas, branch
lifecycles first. It skips, and the report later warns about, a section whose entity the schedule
does not hold or holds under another schema fingerprint, and a window whose restored processor is not
the archived window model or whose branch incarnation is not the one the restored lifecycle holds,
and a deduplicator branch whose incarnation is not that one. A
WASM save is staged under the guest-state generation the restored schedule names for its branch.
`WITHOUT SOURCE OFFSETS` stages no Kafka offsets, and `WITHOUT STATE` stages nothing.

Every node takes a checkpoint chunk by chunk straight into its state store, one checkpoint of a
domain at a time. The coordinator takes its own copies through the same steps, reading them from its
staged file, and sends each remote copy through the state-installation operation:

| Action | What the receiving node does |
| --- | --- |
| Begin | Names the placement, branch fingerprint, revision, length and digest. The node removes what an earlier attempt left of the same checkpoint, and admits the whole checkpoint against its [restore staging quota](#restore-staging-maintenance) before a chunk is sent. An upload the domain still had in progress there ends. |
| Chunk | Carries the next 1 to 64 KiB at exactly the next offset, within the declared length, under the same authority. The node writes it into the domain's restored namespace. Chunks are sent one at a time, each awaited; every one but the last is 64 KiB. |
| Finish | The node checks the complete length and digest, then commits the checkpoint's header, index and receipt together. |
| Publish | Names the complete inventory the node must hold. The node publishes it as one 2 MiB storage job, its authority validated again. |

Each request uses the bulk pool's Snapshot subquota and waits for the node's answer for as long as
the node lives, carries the authority, and is accepted only from the authority's leader once the
node applied the authority's generation, which it waits for as long as it takes. A chunk that does
not continue its upload, a write that fails and a digest that does not match end the upload. So do
the domain's next upload, the publication of the domain, the end of everything that retains the
upload's generation, and the end of the coordinator's run ([Archive Retention](#archive-retention)).
The node then reclaims the chunks the upload wrote. Guest saves are sent from the archive file
itself. No path assembles a checkpoint in a second file or a full-size buffer, on either side.

### Checkpoints In Pieces

A checkpoint's nodes are told its length and digest before its first byte. Where the leader's
staging area can spare room for the whole converted checkpoint, the conversion runs once, into one
file, whose length and digest are then known. Without that room the restore converts the checkpoint
in pieces:

1. The first run fills a file with as much of the checkpoint as there is room for: the largest half,
   quarter and so on that the area can spare now, or the restore's own conversion room where that is
   more.
2. The next run keeps nothing and measures the checkpoint. A checkpoint whose header counts what
   follows it, as a relay's and a window's does, needs one run before that, which keeps only those
   late parts, within the memory the archive's description already holds.
3. Each further run fills the next piece, again with as much as there is room for. Every piece goes
   to all assigned nodes and is dropped before the next is made.

A conversion writes the same bytes each time it runs, and the receiving nodes compare the whole
checkpoint with its digest, so a conversion that did not would be refused. Pieces cost time, not
success: a restore under a full area goes on in its own room, even with a checkpoint larger than the
area leaves beside the archive. Restoring one relay unit of 1 GiB in the smallest usual room of 8
MiB takes about 130 runs.

### Publication And The Gate

Publication runs on every live node, the coordinator first, each with the inventory of checkpoints
it was sent, so a node without assigned checkpoints publishes an empty set. A node validates that it
holds exactly that inventory under the authority, synchronizes the staged data, durably selects the
generation, and only then clears the domain's in-memory state handles; [Generation
Storage](#generation-storage) describes the sequence.

The installation gate is a replicated record per restored domain, from the step that creates it.
While it is closed, consensus refuses `START` and every replicated
domain or schedule change that would make the domain anything but stopped, so the domain cannot run
on any node until every node published its complete set. It survives failure, lease
release and node restart. Recording the apply-models step together with the installed authority
removes it; with
`RESUME`, the same command makes the domain running with its archived clock mapping, leaving its
start generation and latest start point exactly as archived. A failure before that leaves the gate
closed: every node keeps its complete previously selected set, and a failure during distributed
publication can leave nodes at different complete generations, but the domain cannot run. A domain
whose gate a failed restore left closed is restored again under another name, since a restore never
creates a domain whose name exists.

## Generation Storage

Each node's state store keeps a domain's checkpoints in namespaces. The initial namespace holds the
checkpoints a domain writes in ordinary operation; each restore attempt writes into a restored
namespace named by its installation generation, invisible to every reader until selected. One
publication pointer per domain names the selected restored generation; a domain without one reads
its initial namespace. A checkpoint is either inline or segmented: a segmented checkpoint's header
records its revision, length and BLAKE3 digest, and its bytes lie in chunks of exactly 64 KiB, the
last one shorter, keyed by placement, revision and offset. A restored checkpoint also has a receipt
binding it to the authority that staged it. A placement's encoding, with its domain and namespace, is
at most 60 KiB, which keeps every key within the database's key limit. A segmented header consists
only of its fixed archived root, so a reader checks a header's stored size before it copies or
decodes it, and a larger valid value is an inline checkpoint. A namespace's generation is separate
from a WASM branch's guest-state lifetime and from a checkpoint's revision.

A namespace keeps one revision-index entry for each placement, naming the revision of its selected
checkpoint, inline or segmented, so the index a placement occupies does not grow with the number of
checkpoints it takes. A checkpoint write replaces the header, removes the entry of the revision it
supersedes and adds its own in one database batch under the installation barrier; a segmented
checkpoint does so only once its chunks are durable. The selected header, never the index, decides
which chunk set stays referenced, so maintenance reclaims a superseded chunk set whether or not an
entry names it.

Ordinary checkpoints use the same segmented form when they are large. A materialized relay, a window
whose retained rows exceed one 8 MiB snapshot section, and a reorderer's held rows beyond one
section are encoded part by part, never held whole in memory, in one of two ways:

- **Through a file**, while the [staging area](#staging-room) has room for it at that moment. The
  checkpoint is encoded once, then copied into its chunks. A relay keeps the file, and other nodes'
  reads stream it.
- **Straight into its chunks**, when it does not. The keys of the chunks name the checkpoint's
  digest, so the checkpoint is encoded once to measure it and once to write it, and once more before
  that if its header counts what follows it.

So a save never waits for staging room and never fails for want of it, whether it is a periodic one,
the last one of a stop, or the one a planned move sends. Either way, a segmented checkpoint is
replaced only after the new one's chunks are durable. A native checkpoint reader keeps one database
snapshot and at most one 64 KiB stored chunk across all its section reads.

Staging a restored checkpoint first removes any earlier attempt at the same placement in that
generation, complete or not, and admits the checkpoint's whole footprint against the restore staging
quota. It then writes the chunks in order as they arrive, and at the end verifies the digest and
commits the header, index and receipt together. Each of these steps takes the installation barrier
and the applied-state guard for itself, so a large checkpoint never holds up another writer or the
node's log for longer than one chunk takes. Staging writes are not synchronized; publication is the
durability point:

1. Every receipt, header and chunk the namespace holds is checked, from one database snapshot,
   against the expected inventory: the exact authority, every checkpoint's length and digest, and the
   counts and bytes the coordinator sent.
2. The staged data is synchronized to disk.
3. The pointer, holding the authority and the inventory, is committed and synchronized.
4. Obsolete namespaces of the domain, and receipts of this and earlier generations, are removed in
   bounded deletion batches.
5. The domain's in-memory state handles are cleared, and the job reports publication.

An exact retry under the same authority finds its pointer and repeats only durability and cleanup;
it cannot select different counts or another authority under the same generation. Cancellation or
failure at any point before the record of the step leaves the gate closed.

Every read selects the pointer, headers and chunks from one database snapshot, so a reader that
opened a view before a publication keeps its complete prior set while obsolete keys are deleted.
Checkpoint writers capture the namespace they will write into before they are admitted and compare it
again under the installation barrier, one node-wide blocking lock that ordinary and segmented
checkpoint writes, replica installation, handoff activation, forced-recovery replacement, purge,
restore staging and publication, and maintenance all take; a write queued for a namespace that
publication replaced becomes inert instead of writing into the restored set, and reports success.
Publication, a segmented checkpoint and a sweep that deleted anything hold the barrier across their
synchronizations. The store's storage format marker must be current: a different marker, or a
missing one beside nonempty checkpoint storage, fails with an instruction to recreate the node's
state directory.

Every installation, publication and maintenance job reserves 2 MiB of bulk memory for itself,
independent of how many checkpoints it handles and how large they are; a chunk another node sent is
charged its own bytes alone. The generation publisher has no admission limit on a set's aggregate
payload. The reservation bounds the job's own buffers, not the database's reads, caches, memtables,
snapshot retention and compaction, nor a branch's materialization of its state at `START`, which
keep their own owners; a database size query, for instance, can still read and cache a value
maintenance only measures.

## Archive Retention

Every node runs archive retention, independently of leadership: a backup archive stays on the node
that assembled it, and a restore archive on the node its client streamed it to, whoever leads. It
releases what the node retains once nothing can take it any more:

- a backup archive at the instant the retry validity of its execution reference ends, unless a
  download collected it first;
- a restore archive as soon as the restore's command execution no longer applies in the replicated
  records, because it finished, expired or was reclaimed, wherever it ended, and otherwise at the
  instant the retry validity of its execution reference ends;
- a share of a cut, and the staging room promised for one, as soon as the run of the coordinator it
  is kept for ends, as membership and the interconnect decide, and otherwise at the instant the full
  `COMMAND_RETRY_VALIDITY` has passed since it was staged or promised;
- an upload of restored state as soon as the run of its coordinator ends. An upload has no instant
  of its own: a coordinator that lives can still be sending it, and [the state store](#staging) ends
  it in every other case.

Retention never polls. A pass runs when an owner retains an archive or a share, promises room or
begins an upload, which moves the earliest instant it waits for, when a command execution changes,
when a coordinator run that any of these waits for ends, and at the earliest instant something
retained expires. Releasing a staged file returns its room, but an attempt still reading the file
keeps it, and its room, until that read ends. Each pass publishes `nervix_restore_archive_bytes`,
the staged bytes of the restore archives the node retains for a restore to read or resume.

## Restore Staging Maintenance

Every node runs restore checkpoint maintenance, independently of leadership, in rounds. No round
runs on a timer, so a node where nothing changes scans nothing. A round runs:

- once at startup, as a whole sweep, for what the node's previous run left;
- as a whole sweep when what committed restore retention reads changes: a domain's restore
  installation, or whether the execution of a restore that is installing still applies;
- as a whole sweep when an upload of restored state completes or fails in this node's state store or
  a restore is published there, because what nothing retains any more can then lie anywhere in the
  domain's restored namespaces;
- as a targeted reclamation when the last hold on a checkpoint chunk set is released, as when a
  receive, an upload, a prepared handoff or forced recovery, or a copy offered to another node ends.
  A chunk write that still runs at that end holds the set until it landed;
- as a targeted reclamation when a purge removed the header that selected a chunk set: the state of
  a node the schedule dropped, state of another schema or model, and the saves of a WASM guest's
  ended lifetime, which a reset or another module version ends.

A targeted reclamation removes exactly the chunk sets it was told of, each only where nothing holds
it again and no header selects it, rather than sweeping the store. It takes the installation barrier
once for each of them, so a purge that left many holds a checkpoint writer up for the removal of
one. It covers every namespace: what an abandoned upload wrote goes at once, although the restore it
belonged to still applies and retains its generation.

Each round also reports as reclaimed the chunk sets a header switch removed when a newer checkpoint
replaced them. A round that owes both reclaims the released chunk sets first, because a whole sweep
passes over the generations something retains. A round that fails is reported, and the next of these
inputs runs another.

A round takes its 2 MiB only from room the bulk class has free when it begins, and otherwise is
skipped: it reclaims and measures nothing and publishes no series. It never waits in the class's
queue. A place there takes every byte the class releases until it is satisfied, so it would hold
every other bulk charge on the node behind it, including the next charge of an operation that holds
part of the room it waits for. Nothing announces that room returned, so a skipped round keeps the
work it was owed and runs again after `--control-plane-restore-staging-memory-retry-interval`, one
second by default, a retry armed only while one is owed. Additional admission for a materialized
snapshot's request envelope, staging operations, stored section reads and captured-group
conversion therefore refuses without queueing while its input or reader remains charged.
Refusal releases the operation's retained memory and preserves its typed admission cause;
incomplete capture publishes no inventory, and a later backup can capture afresh once room
returns. Consensus Bulk storage independently admits working sets through store-local turns,
so a second storage working set leaves the rest of the class available for progress. Under sustained
bulk contention, reclamation therefore waits for room instead of delaying the node's bulk work. A
bulk class smaller than the working set refuses every round at once instead, counting the refusal
and logging it as a warning, because no free room could ever admit one.

An admitted sweep borrows one applied consensus revision under the applied-state read guard, and
takes the installation barrier. It ends the uploads into generations nothing retains. It retains the
selected publication, the exact generation of an installation that belongs to a restore still
applying, even when leadership or its lease has changed, every generation ahead of the node's
applied log, and, on a node without an applied log, every generation. It reclaims every other
restored namespace: terminal, expired, missing and superseded attempts, including chunks written
before their receipt existed. In the selected namespace it removes receipts, and checks one header
per placement and revision to remove chunk sets the selected header does not reference, because the
header is absent, inline or names another revision; ordinary checkpoints, replica installation,
handoff, forced recovery and purge therefore release unreachable restored chunks without another
restore. Its cursors seek past the initial and selected headers, indices and receipts and past
retained generations, and in the selected chunk namespace one header check lets a cursor skip a
whole referenced set. Deletion runs in bounded batches and synchronizes what it removed, and a
cancelled or interrupted sweep resumes from the keys that remain. A targeted reclamation takes the
installation barrier and a database snapshot for each released chunk set. It checks the set against
the store's selected publication, its holds and its header, and deletes it in the same bounded
batches. It synchronizes once, after the last set. Maintenance never releases a gate or changes a
selected publication, and never removes a domain's initial namespace, which only a publication's
cleanup removes.

The restore staging quota, `--restore-staging-max-bytes`, by default the smaller of 128 GiB and the
size of the volume that holds the node database, bounds the key and value bytes of every unpublished
restored namespace on the node, across all domains, including partial chunks, headers, indices and
receipts; published data is outside it. A node measures that usage by reading every unpublished
entry once, one chunk at a time, and keeps the measurement while it stays exact: every chunk an
upload writes, and the entries its end commits, are added to it as they are written. An upload in
progress counts with its whole footprint from its begin, beside what it already wrote, so uploads of
several domains can never exceed the quota together. A write that fails, an attempt that replaces an
earlier one, and a publication leave the measurement forgotten, so the next admission or sweep
measures again, as the first one after a start does. A round that deletes anything a measurement
counts forgets it before deleting, and a sweep measures again once it finished. Admission and a
sweep that deletes nothing therefore read no staged entry, however much another restore left
unpublished on the node, and a restore staged beside a generation that is still retained costs what
it stages itself. The measurement is taken, kept and changed only under the installation barrier.
Lowering the limit refuses further staging until usage fits and reclaims nothing by itself. [Backup
And Restore](./backup-and-restore.md#restore-checkpoint-storage-quota-and-metrics) lists the metrics
a completed sweep publishes.

## Lifecycle Resumption

A restored domain runs only after its gate opens. With `RESUME`, it runs at its archived start
generation and latest start point, so activation behaves like a whole-cluster restart: every kind of
restored state is retained. A paced domain's archived wall and logical origin and time rate are
installed verbatim, the mapping projects the time the domain was down, and the leader chooses a
fresh clock authority for this cluster; the archived logical frontier is inspection metadata, not a
new clock origin. An unpaced domain needs no mapping.

Without `RESUME`, the domain stays stopped. A later `START` advances its start generation, which
clears materialized relay state, because a materialized placement's identity mixes in the start
generation, and continues the restored WASM state, ingestor positions, branch lifecycle, deduplicator
keys, windows and inferencer tensors, whose identities do not. To begin a new clock at the archived logical frontier, an
operator leaves the domain stopped and uses `START AT` with a time rate explicitly.

As the domain starts:

- A Kafka ingestor resumes from its restored next offset for every partition of its current
  assignment, clamped to the partition's live low and high watermarks; a partition without a
  restored offset starts as the ingestor declares.
- A materialized relay binds the rows restored under the exact schema fingerprint and archived start
  generation before a branch or generator starts, with their typed keys, watermarks, revision and
  branch generation; the restore sets the ownership fence to zero and the new assignment establishes
  its own. A restored row lives exactly as long as the parametrizer partition holds its branch: the
  partition restores each branch's incarnation and last activity from its own archived registry, and
  the relay deletes the row when the partition removes the branch, never by a lifetime of its own.
- A deduplicator branch holds every archived key, normalized as the restored `DEDUPLICATE ON SCHEMA`
  expressions key it, with the time it was first seen in the source cluster, so a key expires its
  `MAX TIME` after that first sighting. A branch whose incarnation differs from its restored
  lifecycle's starts without keys.
- A window branch task re-admits the archived rows in admission order, which rebuilds every aggregate
  structure, sketches included, and then restores each linear histogram's pending delayed removals.
  A branch whose incarnation differs from its restored lifecycle's starts its window empty.
- An inferencer branch restores every tensor under its pinned model fingerprint and exact
  incarnation; omitted state starts from the declared `INITIALIZE` record.
- A WASM branch restores the guest save its generation names, and the guest validates the bytes.

Archived Kafka positions follow acknowledged records, and a window acknowledges a row as soon as it
admits it. A quiesced cut's final copy holds every row its window confirmed, so the resumed ingestor
reads none of the retained rows again. A window restored from a running copy, which a live or
stopped capture can archive, continues without the rows its window confirmed after that copy: no
source sends them again, so nothing is counted twice, and the branch reports the recovery when it
reopens, as [Window Acknowledgements And
Recovery](./processors.md#window-acknowledgements-and-recovery) describes.

## State Placement Identities

Restored state is addressed by what the restored domain computes, never by where the source cluster
kept it. A placement names the target domain, the state kind, the entity's kind and name, the
scheduled unit and, for branch-local state, the branch key; the source domain's name and the nodes
that owned the state are not carried. Every placement except Kafka domain offsets and
branch-aggregated metrics includes the
entity's schema fingerprint, the BLAKE3 digest of the schema Models it depends on, so identical
Models restored elsewhere address the same state, and a restore installs a section only under the
fingerprint the archive recorded; the archive records a Kafka ingestor's schema fingerprint beside
its offsets, and the restore checks it before installing them. A materialized placement's
fingerprint also mixes in the domain's start generation, and a WASM placement names the guest-state
generation its schedule assigns. Inferencer placements additionally carry the decision layer's
pinned model fingerprint; the archive descriptor retains that identity and the branch incarnation.
The archive descriptors and section paths retain the unit, so
two units of one entity stage and install separate checkpoints. Restore stages state of an entity a
parametrizer's partitions divide, inferencer state included, in the unit the restored count places
each key in, as [State Installation](#state-installation) describes; any other state section is
accepted only when its unit exists in the restored schedule. Each staged checkpoint is sent to its
unit's assigned nodes.

Kafka offset checkpoints and their archive records also retain the exact optional generation of an
already applied explicit start. Restore installs it beside the next offsets, so resuming an archived
`START AT` generation does not rewind acknowledged records. An absent marker stays absent; deriving
it from the domain's start count would incorrectly claim that an incomplete ingestor initialization
had finished. A later explicit start uses its new generation and resets the positions normally.

Branch keys are typed. Every archived key must belong to the parametrization its restored entity declares,
exactly, with no value converted to fit, so no installed checkpoint names a branch the entity's
routing could not reach. A section path names a branch by the BLAKE3 fingerprint of its key, or
`unparametrized`; installation checks that a key's fingerprint matches the one its section names.

## Failure Semantics At Every Boundary

Section conversion, executor admission, checkpoint reads and staging keep their typed causes in
local reports. Capture and restore handlers project those reports into the fixed interconnect
failure only when returning their reply; its reason renders the context chain. A staging refusal
that the restore stream projects into its fixed intake outcome is also reported at its recovery
decision, so a failed write or seal retains an operator-visible cause.
A retained archive's read failure is reported before its download sends the fixed read refusal.

| Boundary | Failure | What remains | Recovery |
| --- | --- | --- | --- |
| Backup admission | The statement is batched, queued in a transaction, or sent to a follower | Nothing admitted | Send it alone, to the leader the redirect names. |
| Cut budget | A lease, guard, counters read, application of the pause, drain, configuration capture or owner capture does not finish within the cut's budget, or the domain of a live cut changes during every attempt until the budget ends | The refusal names its typed active phase, that phase's age, total elapsed cut time and completed phase durations. A pause is undone and the lease released; an application of the pause also retains the wait the deadline ended, and a failed drain what each node still held. A live cut names the last change of its domain, if one overtook it | Inspect the phase and owner logs, then send the backup again with an appropriate `TIMEOUT` or after the stalled operation recovers; for a live cut, once the domain stops changing, or without `WITHOUT PAUSE`. |
| Cut reach | A node the schedule assigns the domain's work to is not reported live when a quiesced cut starts, a scheduled state owner is not reported live when any cut captures, or the schedule places an entity whose state the archive captures on no node | Nothing paused when a quiesced cut refused before its pause, otherwise the pause is undone; the lease is released and no archive is assembled | Send the backup again once the node is back, or once failover has moved its placements or a node can host the entity again. |
| Leader change during a cut | The tenure check fails | The domain is resumed, by the coordinator or by the next leader's reconciliation, and the command stays applying | The next leader re-executes the backup under the same reference; the client retries the reference to receive its archive. |
| Outcome recording | Leadership moves, or the leader cannot confirm that it still leads, before the backup's outcome is recorded | The command stays applying, and the client receives `OutcomeUnknown` | The leader that resumes the command, or the client's retry of the reference, runs the backup again with new cuts; the client receives that run's outcome and archive. |
| Owner capture | An owner cannot apply the revision, convert a checkpoint, or write a section, and the domain of a live cut did not change meanwhile | No archive is assembled. The coordinator drops its own files and has every node the backup reached release what it keeps; what a release cannot reach goes when the coordinator's run ends or `COMMAND_RETRY_VALIDITY` passes | Send the backup again; it takes a new cut. |
| Staging room of a backup | A node's staging area has no room now for the backup's files | Nothing. The backup gives everything back and [waits for room](#how-a-backup-takes-room) | None: the backup starts over once it has the room. It fails only if it needs more than a node's whole area, or if the retry validity of its reference ends first. The failure names the node; give it a larger `--runtime-snapshot-staging-bytes`, or back up fewer domains at once. |
| Section transfer or assembly | A fetch fails, or the archive cannot be written or encoded | No archive is retained | Send the backup again. |
| Retained archive | The node restarts, the retry validity ends, or a download collects it | The recorded outcome remains; its download is refused | Take a new backup. |
| Archive download from another node | Leadership moved after the outcome was recorded, or another run lost the race to record it, and the client asks a node that does not hold the archive | The archive stays retained on the node the outcome names. A losing run's archive is never streamed; it is released when a download asks for it, or at once when the cluster refuses its outcome | The download is sent on to the named node while its process is live; once that process restarted or left the cluster, the download is refused: take a new backup. |
| Restore intake | The stream is abandoned, oversized, truncated or has another digest, the archive is larger than the leader's whole staging area, or the retry validity of its reference ends before that area has [room](#how-a-restore-takes-room) | Nothing changed; the room is returned | Send the archive again from its first byte, as a new restore. An archive larger than the area needs a larger `--runtime-snapshot-staging-bytes` on the leader first. |
| Restore preparation and planning | Verification, preparation memory, parsing, the plan, a branch key or a conversion is refused, or the archive holds state to convert and fills the leader's whole staging area | Nothing changed | Correct the archive, the target or the options, or enlarge the area. |
| A step | A consensus refusal, a version that does not install, a model batch the leader refuses, or state that does not convert or install | The recorded steps stay applied; a created domain stays stopped with its gate closed if installation did not complete | Restore the archive again under another name. |
| Distributed staging or publication | A node fails or a request is refused | Each node keeps its complete previously selected set, possibly at different generations; the gate stays closed | A resumed restore admits a new generation and installs it again. |
| Leader change while a restore applies | The archive's holder is no longer the leader | The restore stays applying; a delayed request of the earlier coordinator cannot mutate storage | Send the archive again under the same reference before retry validity ends; otherwise the restore ends as failed after its recorded steps. |
| Unpublished attempt | A terminal, expired or superseded attempt left staged data | Its namespace stays unpublished and the gate stays closed | Maintenance reclaims it once the node applied its generation. |
| Node-owned staging storage | The storage under the node's snapshot staging area fails while it writes, syncs, reads or maps a staged section, received snapshot, sealed checkpoint, retained backup or restore archive, including a disk that fills during the write | The node ends its process at once with status `1` and saves nothing further, as [Storage Faults In Node-Owned Files](./shutdown.md#storage-faults-in-node-owned-files) describes. Staged files are lost with the process; a retained backup archive can no longer be downloaded | Restart the node on healthy storage. Peers recover its work under the usual rules; send the backup or the restore archive again. A full staging area is no storage fault: its users [wait for room](#staging-room). |

No failure message carries archive contents, password hashes, resource bytes or branch-key values;
[Errors And Diagnostics](./errors-and-diagnostics.md) owns the typed errors of each boundary and how
they are reported.

## Guarantees And Limits

Backup and restore guarantee that:

- an archive is verified completely, section by section, before `DESCRIBE BACKUP` prints it or a
  restore plans it, and a restore changes nothing before it verified, prepared and planned the whole
  archive;
- a quiesced cut reflects every input acknowledged before it, with no admitted work at the cut, and
  freezes the domain only for one drain and one publication round;
- a quiesced cut made while a partition count changes holds every branch at least once with its
  state, its materialized rows included, wherever its key was on its way. Only a branch whose TTL or
  limit ended it before its owner captured is missing, as it is from the running domain;
- a quiesced or stopped cut archives the state of every placement its committed schedule assigns,
  each from its scheduled primary, or fails naming the domain, the entity and the node it could not
  reach, and refuses while its schedule places an entity whose state it archives on no node; it
  never assembles an archive that lacks a placement's state;
- a full staging area makes a backup and a restore wait, and fails neither of them; no save of a
  running domain, a stop or a planned move depends on its room;
- no step of a restore is applied twice, whatever retries, disconnects and leader changes occur;
- a restored domain never runs with partial state: every assigned owner and replica publishes its
  complete set, and the gate refuses `START` until every node has;
- no delayed coordinator can stage into, publish or clear a domain after its installation moved on;
- restored state is bound to the exact schemas and branch shapes of the restored models, and
  everything else is skipped with a warning or refused.

They hold within these limits:

- **Reachable owners.** A cut whose scheduled state owner is down fails until that node is back or
  failover has moved its placements, which happens only once the cut has released its lease; a
  replica's copy is never archived in the owner's place. A quiesced cut likewise refuses while a
  node the schedule assigns the domain's work to is down, and every cut while the schedule places
  an entity whose state it archives on no node, which lasts until a node can host the entity
  again. Liveness is the cluster's availability
  view, gossip bridged by application health: a node it still reports live is asked, and fails the
  backup if it does not answer, and a stopped node leaves it once its health probes have failed for
  the node-unavailability timeout, 10 seconds by default.
- **Live cuts over several owners.** The owners of a live cut capture at the same time and share no
  common moment. When a source and the graph node that keeps its rows run on different nodes, the
  archived offsets can be ahead of the archived state, and a restore does not read those rows again.
- **Live cuts while a partition count changes.** Keys then move one by one between the units a
  parametrizer divides its entities into, and no committed record says which key has moved. When two
  units run on different nodes, the new owner can read its state before a key arrives and the old
  owner after it let the key go. The archive then lacks the key, and a restore begins its branch
  anew. A live cut is open to this for as long as its owners read. Only a quiesced cut [keeps a
  moving key where it came from](#keys-that-move-during-the-cut). The change is over once
  `DESCRIBE PARAMETRIZER` reports no previous partitions.
- **Staging room.** A backup needs about its archive's size on the coordinator, and a node whose
  whole staging area is smaller refuses it. A retained archive holds its room until a download
  collects it or its retry validity ends, 15 minutes by default, while others wait for it. A backup
  that had to wait cuts every domain again, so a quiesced one pauses each of them once more. Its
  `TIMEOUT` bounds each of those cuts and never the wait between them.
- **Quiesced backups close to a whole area.** A drain can need staging room of its own, for a read
  of another node's materialized state. When the files the backup already staged leave less than
  such a read needs, the drain cannot finish and the cut ends at its budget. An area with room for
  the largest relay unit beside the backup avoids that.
- **A backup beside an interrupted restore.** After a leader change, a restore can wait for room to
  receive its archive again while a backup that holds this room waits for the lease of the domain
  the restore still applies to. The budget of the backup's cut ends that wait, and the restore goes
  on.
- **Memory.** One record section is at most 64 MiB. Restore preparation is bounded by the
  `restore_metadata` class, 2 GiB per node by default; capture conversion charges to it as well.
  Individual materialized relays, keyspaces, windows, guest saves and native metadata records may
  exceed the 32 MiB bulk budget; the [Limits](./backup-and-restore.md#limits) table states each
  bound.
- **The applied-state guard.** A publication job and a maintenance sweep hold the consensus
  applied-state read guard for their whole duration, so the node's next applied revision is
  published only after the job finishes. A sweep that measures much unpublished data therefore
  delays that node's application of consensus state while it runs. A checkpoint that is being staged
  holds the guard for one chunk at a time.
- **Owner-local cut shares.** In a stopped or live capture, the coordinator's own share is not cut
  off at the budget, while a remote owner's request ends there. The cut fails either way.
- **Archive collection.** A download collects the archive once it has queued the last frame, before
  the client confirms it, and a node restart loses every archive it retained.
- **Windows restored from a running copy.** A live capture, or a stopped one after an enforced stop,
  can archive a window branch's running copy. The restored window lacks the rows its window
  confirmed after that copy, which no source sends again; the branch reports the recovery when it
  reopens.
- **Restored state on the move.** Replica catch-up and a planned ownership handoff carry each
  checkpoint as a description followed by a bulk-pool fetch of any size: the sender reads each
  chunk from its store, and the receiver writes it to its own as it arrives, so a restored keyspace,
  window or guest save larger than one replication message still reaches its replicas and new
  owners. A handoff destination keeps an entity's prepared checkpoints in its store until
  activation, and the handoff's metadata
  boundary admits a materialized relay's resident checkpoint entry against the bulk budget;
  [Cluster Interconnect](./interconnect.md) defines both transfers.
- **Dry runs.** A dry run reports no skipped-state warnings, because they are derived from the schedule
  an applied restore publishes.
- **Faults inside publication.** The external chaos entries fault a restore while it stages, which a
  delay on the coordinating leader's links holds open in the release image. A fault inside
  publication itself needs a testing hook, so the Cucumber scenarios that pause a restore before
  state publication carry that boundary, and the refusal of a delayed coordinator's request is
  judged in a real process only by the traffic of the domain it would have replaced: the image
  exposes no publication generation and no count of refused requests.

## Observability

A backup reports its archive's size and digest, capture time and, per domain, the revision, the cut
kind, when a quiesced cut engaged and released, what intake buffered, dropped and rejected meanwhile,
and its section count and bytes. A restore reports each step's outcome, applied, planned, failed or not
attempted, each domain's status and start generation, a dry run's impact reports, and the warnings
for every skipped state section. `DESCRIBE BACKUP` inventories an archive without contacting a node.
[Backup And Restore](./backup-and-restore.md) shows each report.

Backup command diagnostics and restore step reasons render the owning context and its complete
cause chain. A coordinator's direct checkpoint calls retain the same runtime-state and staging
causes as an installation through the interconnect; interrupted guest and native-metadata captures
retain their cause in the backup failure. These diagnostics name operations and entities without
including archive contents.

Each domain cut logs its administrative phase entry and completion at `info`, with the domain,
execution reference, phase duration and total elapsed time. The timeout refusal retains the active
phase and ordered completed durations, including lease admission, alteration guard, opening
counters and drain. The drain phase includes the pause's application, and a refusal that ended
that application names, beneath the phase, the wait it ended and the revision it waited for. The
controlled boundary after drain is `capture`; configuration capture, owner
capture and closing counters have distinct phases. A live cut's `domain_recheck` phase reads whether
its domain is as it was, and an attempt that a change overtook logs that change at `info` before the
next one starts from the configuration. Resume and lease release remain cleanup outside
the cut's deadline and do not receive a new capture budget. Every failed backup attempt logs its
execution reference and complete typed cause chain before command finalization can pause or record
its result, including an authority refusal whose execution remains recoverable. This distinguishes
a cut that never starts from a missing observation of a cut that did.

Owner capture logs identify the node and coordination identity and distinguish revision wait,
cluster-state application, lifecycle checkpoints, the wait for files that borrowed the promised
staging room, storage capture, staging and inventory. The capture operation returns a terminal
reply, so a coordinator waiting for an owner reports owner capture rather than claiming to know that
node's current internal phase. Retained owner logs give that finer attribution. Phase diagnostics
carry no archive contents or branch-key values and do not change archive records or node-to-node
messages.

A backup and a restore that wait for staging room log that wait at `info` as it begins, with the
room in MiB, a backup for each node it waits for.

The leader logs at `info` when it assembled an archive, when a download collected one and when a
restore completed, with the execution reference and the domains; skipped state is logged at `warn`
on the leader. Maintenance failures are logged at `warn` on the node. There are no backup-specific
metrics: transfers appear in the interconnect's bulk byte and subquota series, and conversions in
the `bulk` and `restore_metadata` memory classes of `nervix_execution_memory_*`. Every completed
maintenance sweep publishes the `nervix_restore_staging_*` gauges, its count of sweeps and the
shared checkpoint keyspaces' disk allocation; until the first sweep completes they read zero.
`nervix_restore_staging_reclaimed_bytes_total` counts every byte maintenance reclaims: what
completed sweeps removed, the released and purged chunk sets targeted reclamations removed and the
chunk sets header switches removed. Every archive retention pass publishes
`nervix_restore_archive_bytes`.

## Qualification Evidence

| Guarantee | Evidence |
| --- | --- |
| Archive fidelity | Registered Bolero properties over complete archives, records and descriptors, streamed records against rkyv's encoding, Arrow groups, native lifecycle and Kafka conversion, the capture section mapping, and the restore installation and staging records, each with a malformed-input target; [Property Testing And Fuzzing](./property-testing-and-fuzzing.md) lists them. |
| Cut and capture | `backup.feature` and `backup_wait.feature` on one and three nodes: configuration-only, stopped, live and quiesced cuts, a quiesced cut of an idle domain taken as soon as every node confirms it is quiet and one taken as soon as the publish its drain waited for completes, parked `REQUIRED WAIT` work, including work whose every re-evaluation reads its state slowly, a drain whose every node holds its runtime installation, an unavailable emitter, alone and after a pause application held for most of the cut's budget, whose drain is refused at the cut's own deadline, a committing transaction's lease, also after a lapsed leader lease refused that commit's first publication, a leader change during a cut and between cuts, and a leader change while the leader holds a backup's outcome before recording it, after which the backup runs again under its reference, holds its delayed cuts again and returns the second domain's expiry again; `backup_owners.feature` on three nodes, where a quiesced and a stopped cut, with no replica and with one, refuse once their deduplicator's scheduled owner has stopped and the leader no longer reports it live, a quiesced cut refuses before it pauses once the deduplicator's owner, or a node that only runs the domain's work, has stopped, and a quiesced and a live cut refuse while no node can host the deduplicator; `live_backup.feature`, where a branch is reset, a domain stops and a processor moves while the owner of its state is held before its copy, on one and three nodes, and the live archive then holds what a paused backup holds, and where a domain that changed until the budget ended fails the backup with that change; the coordinator's tests of an attempt that is taken again after a change or an owner's failure, and of one that is not; `backup_stored_branch_capture.feature`, `backup_metadata.feature` and `backup_guest_saves.feature` for stored and large state within the bulk budget. |
| Keys that move during a cut | `backup_moving_keys.feature` on three nodes: during a partition count change one node captures, then its units take keys over, and only then does the node they came from capture, once for the parametrizer's partitions and once for a materialized relay; the restored domain drops the repeated record of every key and has every row; the owner tests of partitions, processors and materialized relays that take a key over during a capture; the Shuttle checks that one of two partitions' copies holds a key taken over, or demanded by a record, around a pause, and that the hold of a capture ends with its pause; the external chaos entry [`backup-moving-keys`](./cluster-chaos.md#backup-moving-keys). |
| Capture fence | The Loom models `server.backup.cut-includes-publication` and `server.backup.cut-generation`, each qualified by weakenings that must fail, and the Shuttle checks of the fence, which also hold that a waiting cut lets other publishers in and keeps a guest's save out that begins after it asked, of forced deduplicator and window publication at the cut, and of materialized capture against eviction. |
| Downloads and retention | `backup.feature` and `backup_delivery.feature`, and the Shuttle checks that a download stays bounded, a lost client releases its hold once, and concurrent downloads collect an archive once. |
| Restore progress | `restore.feature` on one and three nodes: verification refusals, a failed step, an interrupted upload, joined retries and a leader change while applying; the Shuttle checks that a resumed restore never repeats a recorded effect, an abandoned upload releases its quota once, concurrent retries join one execution, and a restore that ended releases its archive's quota once, after any read still in progress. |
| Staging room | `staging_room.feature` on one and three nodes: a backup larger than half of the staging area completes and is restored through the same area with every record equal, a backup and a restore wait while an archive nobody downloaded fills the leader's area and complete once a client took it, and rows accepted while the area is full survive an orderly restart; the owner tests that hold the area full, `application::backup::staging_tests` and `application::restore::staging_tests`, which also check what ends a wait without room and the refusals of what the area can never hold, and those of the saves of relays, windows and held rows; the proofs, the registered property and the Shuttle checks of the order the area gives room in ([Kani Proofs](./kani-proofs.md), [Data-Plane Concurrency](./data-plane-concurrency.md#staging-room)); the external chaos entry [`full-staging`](./cluster-chaos.md#full-staging). |
| Conversion memory | `backup_branch_state_room.feature` on one and three nodes: a keyspace that converts beside an operation waiting for the whole `restore_metadata` class, a keyspace and a window that convert within the bulk share each holds while the class has room for nothing else, and a keyspace the class could never hold beside its archive's description; the owner tests of `application::restore::memory_tests`, which also plan two restores that fill the class and read a section within its conversion's share; the registered keyspace property, which checks the room counted from an archive against what its conversion takes. |
| Complete-set publication and the gate | `backup.feature`, `backup_generation.feature`, `backup_materialized.feature`, `backup_branch_state.feature` and `backup_branch_state_large.feature`: interrupted installation through a checkpoint staging failure, durable-publication failure, each including one whose coordinator loses leadership before recording it and whose recovery under the same execution reference fails again, restart and delayed coordinators; the consensus Shuttle checks that publication and handle clearing precede resume and fence delayed publishers. |
| Staging quota and maintenance | `backup_staging.feature`, which also observes that the node a restore's archive was streamed to retains it while the restore applies and releases it once the restore ended after a leadership change, long before its retry validity ends, the state store's storage regressions, the kept-measurement property, the consensus Shuttle check that reclamation holds its revision through queued installation, and the Shuttle checks of the store's staging announcements: a chunk set released between a round's take and its wait ends the wait, and an owed sweep is taken once whichever round sees it. |
| Interconnect operations | The Turmoil scenarios for a fenced section fetch across a partition, window sections above the bulk budget, a bounded inventory under a held link, a restart during transfer, and a whole node restarting between a cut's confirming flush and its last look, with their committed seeds; [Deterministic Interconnect Simulation](./interconnect-simulation.md) lists them. |
| Snapshot receive admission | `snapshot_receive_admission.feature` on one and three nodes uses archived identities of two interleaved branches to fetch actual native checkpoints over authenticated interconnect streams. A receive that finds the probe holding the node's whole Bulk capacity waits for room instead of being refused, and answers nothing while the hold lasts; once the hold ends it transfers the complete original checkpoint. |
| Tracked locks | The restore storage owner tests and the `@restore_installation` and `@backup_wait` scenarios in the Deloxide selections, with their `stress.` twins in the stress selections; [Data-Plane Concurrency](./data-plane-concurrency.md) records what the detector does and does not see. |
| Real processes | The external chaos soak entries for backup under load, backup cycles, backup under owner crash, leader crash and partition, a rolling restart during a backup stream, and restore into a fresh cluster; and the [restore faults](./cluster-chaos.md#restore-faults) held in staging through a SIGKILL of the coordinating leader, an isolation of that leader from its peers and the client, a SIGKILL of a state owner, and a SIGKILL of a state owner while a restore whose coordinator and client were lost awaits its failure. Each restore completes under its execution reference or fails with `START` refused and a restore under another name completes; a completed restore equals its archive, a domain resumed after its coordinator's isolation consumes exactly from its archived offset, and staging returns to zero on every node through completed sweeps. The [staging volume](./cluster-chaos.md#restore-staging-volume) entry measures three concurrent restores of guest saves above the bulk budget. [External Cluster Chaos](./cluster-chaos.md) defines them. |

The bounded native recovery outline in `backup_wait.feature` holds the first cut for either two
or twelve seconds with a ten-second client wait, on one and three nodes. An exhausted wait can
precede the second cut without cancelling the admitted backup. A fresh client recovers its original
execution and downloads an archive retaining both quiesced cuts and the first cut's measured hold.

The lease-release recovery outline in that feature refuses the first domain's release proposal
once as a lapsed leader lease, on one and three nodes. The native client recovers the same admitted
reference, reaches the second domain and downloads both quiesced cuts. Boundary tests distinguish
pause, resume and release authority loss from definitive cut expiry and storage failures, retaining
their typed causes. The outline also runs in the active, order and restore-stress Deloxide selections;
those runs cover the existing client and storage locks, not the asynchronous refusal or retry waits.

The harness releases every test lease, drain and capture gate before it shuts nodes down, including
after a failed body. `just test-backup-cut-cleanup` supervises deliberately failed public backup
cases at the lease and capture boundaries on one and three nodes: the bodies must retain their
failures and every node must stop within the existing cleanup budget. Retained public backup tasks finish before their peers
stop, sharing that same deadline with node shutdown. [Integration Test Lifecycle](./integration-test-lifecycle.md#what-cleanup-releases)
owns that independent supervision verdict and its retained source and logs. It changes no backup
completion or cancellation guarantee.

### Representation Checks

The registered [archive properties](./property-testing-and-fuzzing.md) compare complete current
manifests, users, domain lifecycle and clocks, resource catalogs, WASM descriptors and guest saves,
Kafka offsets, ordered branch lifecycle entries, materialized generation descriptors and every
identity group's typed branch keys and watermarks. Valid synthetic Arrow groups include nullable,
sensitive, nested, byte and floating-point columns. They exercise the production record validators,
the manifest-first tar writer, the streaming reader and the restore-content reader, checking every
section's membership, order, length, digest and bytes, and re-exporting verified extracted values
produces the same archive bytes. Canonical Plexus documents reparse to their complete ordered Models
across several domains. Synthetic payloads cover empty data, tar block boundaries and long section
paths, and entry permissions stay owner-only.

Separate malformed-input targets check current record headers and fields, inconsistent metadata,
missing or reordered sections and truncated streams before verified contents reach installation.
Materialized cases also reject inconsistent row and group counts, missing identity or column
sections, invalid keys and watermarks, and damaged Arrow bytes. Deduplicator and window properties
compare complete descriptors, typed branch keys, row sequences and watermarks, delayed histogram
removals and every Arrow group's bytes. The restore conversion property streams every rebuilt
keyspace and checks it against the runtime's own encoding of the same keys byte for byte, and
rebuilds windows both from archived sections kept whole and from groups split by a narrow identity
record; its malformed cases reject reversed watermarks, impossible sequences and group counts, a zero
incarnation, missing key, input or argument groups, misplaced group numbers and descriptors that name
more groups than the archive holds. The owning runtime column property separately checks
exact-schema encoding, restore conversion and complete native generation equality. The registered
keyspace and window properties also open admitted native checkpoint views and compare every complete
emitted Arrow group byte for byte with the resident path; the window oracle decodes the same native
checkpoint, since persistence can normalize unused Boolean buffer bits of a live carrier, and
restoring the bounded reader's output compares every significant row value and validity with the
live publication, together with revisions, counts, group boundaries, sequences, watermarks and
delayed removals.

Kafka offsets and branch lifecycle records are written by one streamed writer, whose output a
registered property compares byte for byte with rkyv's encoding of the complete wire shape, and two
more properties stream records from stored native lifecycles and from Kafka offset checkpoints in any
partition order, with partitions recorded twice, comparing every archived value. These
representation checks do not establish capture-fence or installation-ordering correctness, which
keep their production-owner concurrency and recovery evidence, and schema agreement with the
restored schedule remains the restore planner's contract, exercised by the public scenarios.

### Public Scenarios

- The one-node and three-node WASM and Kafka restore scenario compares every archived field and raw
  resource and guest byte before the restored domain starts, then proves later `START` behavior and
  two-branch isolation. It asserts domain renaming, the stopped lifecycle and the new guest lifetime
  explicitly; capture metadata belongs to each new backup.
- The moving-keys outline on three nodes changes a parametrizer from four to eight partitions and
  holds the takeovers of one entity. A quiesced backup is held before one node's copy, the other node
  makes its copy, and only then do that node's units take the moved keys over. The held node copies
  last. The restored domain must drop a repeated record of every key and show every materialized row,
  while the count change of the source domain ends after the backup.
- The materialized one-node and three-node restore scenario re-exports the stopped domain before
  `START`, comparing every descriptor field, identity and Arrow byte, including generations larger
  than the bulk budget. Its acknowledged materialized inputs keep an explicit event timestamp across
  retries, and an identical successful replay must preserve the exact revision count and every
  archived field, even when a failed earlier attempt reached only part of the relay fan-out. The
  restore resets the source ownership fence to zero in the stored checkpoint, while revisions and
  branch generations stay exact.
- The native metadata backup scenario restores lifecycle and Kafka metadata above the bulk budget
  stopped, interrupts its first re-export partway through a section, which publishes no archive, and
  re-exports it again with every value identical while each node stays within its bulk budget. It
  then restores that archive with `RESUME` and backs up the running domain, whose every lifecycle
  branch and partition offset is the same. The native metadata restore scenario also restarts the
  restored owner and replicas, preserves their placements and exact stored values, and checks later
  Kafka input and isolated output for both tenants. `just test-native-metadata-restore-repeat`
  qualifies its three-node example ten consecutive times with no retries; each
  attempt keeps its source revision, source patch, scenario output and node logs under
  `target/native-metadata-restore`, and only ten passing examples produce a completion record.
- The guest-save scenario uses two 40 MiB branch saves on one and three nodes, made while no disk
  takes a write, so the archive can hold them only from the owners' memory. It measures every
  owner's bulk reservations during a public backup, interrupts a guest section after two chunks and
  verifies that no archive appears, then retries, restores with `--resume`, compares the guest bytes
  exactly and checks each branch's next output. A mismatch names each differing save with its
  lengths, digests, first differing offset and the bytes there, never the whole saves. A resumed
  restore replays the inputs whose acknowledgements its archive does not hold, so the exact
  comparison relies on every input of the source cut being acknowledged; a guest's save this
  large can outlast the ingestor's `ACK TIMEOUT` under load, which the branch's keepalive of the inputs
  it holds back keeps from becoming a replay. See [WASM State And Recovery](./wasm-state.md#stages).
- The deduplicator and window scenarios on one and three nodes re-export a stopped restore with
  identical descriptors and Arrow groups, stop an installation before its first deduplicator or
  window checkpoint, which leaves `START` gated, and release a delayed coordinator's publication after
  a resumed restore, which is refused without changing the active keyspaces and windows. The running
  restore scenario re-exports its deduplicator state after the endpoint accepts a metric probe and
  before admitting new payments, comparing exact descriptors and Arrow groups, each key's original
  `seen_at` included, with the source archive; the restored window's retained rows are checked by
  their later output for both branches. A focused keyspace test checks that a restored duplicate
  stays suppressed until its original three-minute deadline and is accepted at that deadline; the
  public scenario observes eventual delivery after that boundary, because a loaded runner may delay
  the first post or the read beyond the deadline.
- The stopped cut outline on one and three nodes makes the last write of every window branch
  take longer than the rest of the stop, takes a stopped backup as soon as `STOP` returns, and requires the same
  deduplicator and window sections a quiesced backup took before the stop. A difference names each
  section only one archive holds and the first differing byte of a shared one, never the bytes.
- The stored-branch capture outline exercises a stopped domain and a stopped restore with a keyspace
  and a window above 32 MiB beside 24 small branches, checks exact re-export, and reports sampled
  per-node bulk and metadata reservations separately from harness allocator statistics. Mappings are
  included in their admission class; jemalloc's resident figure excludes mappings outside jemalloc
  and is not the process's complete resident set.

The handles that read, originate and install Kafka offset and materialized relay state carry
rustdoc examples beside the current API, run by `just test-capability-docs`. The compiling examples
name every handle and show that each may be cloned except a materialized relay's originator, which
owns its branch records exclusively and moves; the paired `compile_fail` example rejects cloning that
originator. The other `compile_fail` examples call operations that are private to the runtime crate,
so they fail whichever handle calls them and do not establish which handle may call which operation.
That is fixed by the type each operation is defined on, and the runtime authority that admits each
operation under the capability its binding grants is checked by the assignment authority's Shuttle
checks and Loom models. Quiesced capture, restore, offset, generation and ownership behavior is
established by the ordinary, public and model evidence above, not by those examples.

The reusable Bolero workflow runs the ordinary randomized properties only for a pull request
labeled `bolero-random`, and the sanitizer campaigns, the preferred Bolero evidence, only for one
labeled `fuzz`. Check excludes that workflow only for a verified prose-only pull request carrying
neither label. A skipped run is neither execution nor coverage evidence. Coverage uses the
LLVM tools the toolchain declares, and patch coverage is advisory. The measured freeze durations,
archive throughput and restore times, with their commands and image identities, are recorded on
[Backup 07](https://app.clickup.com/t/86bc8dbxv); the freeze grows with a domain's branches and
state, from a tenth of a second for a few branches to about three seconds for a thousand branches on
one node and seven on three. The restore fault campaign and the staging volume measurements, with
their runs, commands and image identities, are recorded on [Backup: Qualify restores through a
leader crash, a partitioned coordinator, an owner restart and concurrent staging
volume](https://app.clickup.com/t/86bckvq84): three concurrent restores of 40 MiB guest saves staged
at most about 0.3 GB on a state owner, finished in under 20 seconds each on a GitHub-hosted worker,
and left no unpublished staging five seconds after they ended.

## Capturing Instance-Owned Intake

A cut enumerates each locally owned `NodeUnitRef` of an ingestor, checks its readiness/drain
summary, and captures its exact offset and branch-lifecycle placements. A logical ingestor can
therefore contribute checkpoints from several owners. Restore retains the global instance index
when staging and publishing those generations; final placement does not renumber it. The current
archive major also identifies this interpretation of canonical fixed-count and per-partition
Models. Manifest and individual state-record versions retain their own current contracts.

### User Credential Records

A users record has version 3, checked before its payload is decoded. It carries each user's labels
and complete typed password credential, including algorithm, bounded iteration count, salt and
digest.
Restore preserves those values without re-deriving a password. Importing users raises the
consensus verification-work count in the same publication, so restored costs and local users
share one uniform authentication workload. Header or cost validation failures occur before
installation, and diagnostics never include salt, digest or password values. [Password
Credentials](cryptography.md#password-credentials) owns the credential profile and its verification
work.

### Inference Archive Verification

`tests/features/cluster/inferencer_backup.feature` exercises two interleaved branch sums on one
and three nodes with a ten-minute periodic snapshot interval. Quiesced/live/stopped capture,
`RESUME`, normal `START`, either `WITHOUT STATE` option, branch-name refusals, remote installation
on an owner and replica before startup, and complete stopped re-export equality use the public
CLI and authenticated checkpoint probes. `backup-inferencer-values` and its malformed pair cover
full descriptor values, scalar and multidimensional shapes, special float bits and raw boundaries.
The registered inference cut Shuttle check races acknowledged rows, forced publication and frozen
capture. Deloxide workload records register the state-store installation and publication paths in all
four selections; pointer publication, native tensors, async admission and transport waits are
outside its detector. The [stateful inference qualification](https://app.clickup.com/t/86bcyakvx)
owns chaos qualification.

A node's shares of cuts, and the staging room it promised for them, expire after the full command
retry validity, `COMMAND_RETRY_VALIDITY`, fifteen minutes by default, or earlier once their
coordinator's run ends. An owner's wait for the capture revision and a node's wait for a restore
authority's generation have no bound of their own: a node that applies the leader's log slowly costs
the step latency, and only the end of its applied-state authority ends either wait sooner.

Captured-section chunks use sixteen executor bulk chunks capped at half the immutable bulk
pool, preserving the default 1 MiB transfer piece and room for two live read/transport buffers.
The bound reads no admission counters, and a large configured bulk quantum cannot demand more
than the pool can admit. Header reservation and materialized identity caps use the executor snapshot header and
section limits. Client download queue depth follows session memory and frame limits; archive chunks
use one sixteenth of the frame bound. These changes retain complete archive verification,
installation authority, final-chunk handover, quota ownership and per-attempt cancellation.
