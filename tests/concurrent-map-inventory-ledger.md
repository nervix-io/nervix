# Concurrent map inventory ledger

This ledger is the reviewed inventory of every concurrent map, and of every lock that guards a map,
that the data plane owns or reaches, which
[Typed Ratchet 01](https://app.clickup.com/t/86bc9eqfu) of the
[typed architecture lints epic](https://app.clickup.com/t/86bc9eph0) delivers. Later repairs
consume it: each map reached on a recurring record, batch, remote-frame, acknowledgement or
steady-poll path has a concrete disposition and names the delivery that removes the access.
[Data-Plane Concurrency](../docs/src/data-plane-concurrency.md) owns the rules applied here. A change
that adds a concurrent map, or changes how often one is reached or what disposes of it, updates this
ledger in the same change.

The inventory covers the runtime, connector contract and connector crates, interconnect, metrics,
authored primitive wrappers, and the application, consensus and client maps next to them.

The compiler synchronization gate derives execution contracts and operation-specific exceptions
from current source annotations. This inventory supplies the ownership review; executable policy
belongs at the owning function, trait, type, module or exact exceptional operation.
[Typed Ratchet 02A](https://app.clickup.com/t/86bcau18u) delivers generated calibration and
qualification evidence, and [Data-Plane Concurrency](../docs/src/data-plane-concurrency.md#ratchet-and-review)
states the current compiler contract. The executor-saturation lookup is testing fault control.
Replica catch-up retains the entity's lifecycle handle and the replica task's own record of each
branch (see [Replica catch-up](#replica-catch-up)); Typed
Ratchet 15 owns the remaining state-replication frame, synchronization, listing and announcer
reads, including the lifecycle lookup those requests share. The primary's synchronization request
handler remains recurring debt. Source hosts retain an exact instance readiness handle; installation and observers alone reach
the readiness registry. Relay channels, transport selection and domain publications use the
immutable tables and retained lifetimes described below.

## Unit allowance keyed stores

`crates/rate-limit/src/keyed.rs::KeyedStore` owns a configured number of blocking-mutex shards,
each holding `ExpiryMap<KeyFingerprint, Entry>`. One `Limiter` execution unit owns its clause's
store, with exclusive admission spanning all clauses. Fingerprints are 128 bits; no original key
value is retained or rendered. A lease on an established key holds one shard. First installation,
global LRU eviction, statistics and snapshots lock shards in ascending order. An established-key
lease takes no further lock. Keys are bounded globally by `MAX KEYS` and released at `TTL` from
last accepted use. A refused payload restores cell debt and publishes no new key or eviction.
Each synchronous operation is bounded by the declared shards and retained entries and awaits
nothing. These accesses implement allowance accounting itself, rather than configuration or
ownership discovery; they are the bounded protocol described in
[Unit Allowance Transactions](../docs/src/data-plane-concurrency.md#unit-allowance-transactions).
The store is dropped with its unit. Observer statistics expires keys before counting occupancy.
The Shuttle check drives actual leases; the all-selection Deloxide owner record reaches actual
tracked shard locks, including restoration. Neither claims coverage of governor internals.

## Diagnostic acquisition history

`nervix-primitives::deadlock::OrderHistory::edges` is a diagnostic-only
`DashMap<EdgeKey, EdgeRecord>`. An order-enabled attempted nested acquisition reaches it once per
held source context; the findings owner reads it when correlating a historical cycle. It retains
at most 16,384 directed run-local instance edges and 1,024 contexts per edge until process exit,
including ended locks. Refusal is explicit overload. No borrowed shard crosses a tracked lock
acquisition. Runtime-disabled order checking skips edge access; the compiled instrumentation and
actual-guard tracking still remain. Ordinary execution contains neither the map nor its access.

The existing diagnostic live registry retains construction, waiting-attempt and thread-name maps
for their corresponding lifetimes. The order selection also reads construction/name entries while
recording nested attempts and copies bounded source context into history before they disappear.
This is retained diagnostic bookkeeping, outside ordinary recurring data-plane execution, not a
repair or suppression of a product map. The canonical
[diagnostic contract](../docs/src/data-plane-concurrency.md#diagnostic-deadlock-detection) states its
upstream graph, callback and modeled-scheduling limits.

## How accesses are classified

A `DashMap` synchronizes on every access. `get`, `contains_key`, `len` and iteration take a shard's
read side; `get_mut`, `entry`, `insert`, `remove`, `retain` and `alter` take its write side even
when the key is absent or already present; a borrowed `Ref` holds its shard until it is dropped.
Method names are not evidence: each access below was traced from its call site to the loop that
drives it.

Forced ownership schedule swaps make one additional lifecycle read of `RuntimeInner::executions`
to resolve the affected relays' retained services after closing their dispatch gates. The typed
plan identifies those relays; channel-generation retirement and record delivery use the retained
handles, without another recurring map lookup. Publication or domain teardown keeps ownership of
the registry entries. The read guard ends before waiting for dispatch quiescence.

`SHOW EMITTERS` is an observer path: it lists the selected domain's emitter identifiers and reads
each current Model once through the registry, with the command work budget checked per entry.
It adds no recurring data-plane access or retained map guard; concurrent deletion skips the
vanished emitter, matching other configuration listings.

`InferencerStateMetricSeries::children` in `src/metrics/inferencer.rs` is a lifecycle-only weak
cache keyed by the existing `MetricKey`. Unit startup registers all six of its gauge and counter
children at zero; a branch resolves its recorder once, for its carried state and its model session,
and passes the retained handle to its snapshot writer. Recording bytes, runs, initializations and
snapshot failures performs no map lookup. A unit's `sessions_in_use` map counts each loaded session
its branches run once: a branch enters it once when it binds to its node's session of its model and
leaves it when it ends, each under one entry guard, and the last branch of a session removes the
session's entry. A read of the unit's session bytes, by `DESCRIBE INFERENCER` or by the scrape that
renders `nervix_inferencer_session_bytes` from the live units, iterates that map and reads each
session's count. `DESCRIBE INFERENCER` is an observer path: it reads one unit's session count
through one borrowed lookup, whose guard ends before the upgraded recorder is dropped, and registers
nothing. The last retained recorder removes its exact cache identity and Prometheus labels under one
entry guard. Resolving a dead weak entry withdraws its labels before registering a replacement;
retirement compares weak identities so a delayed destructor cannot withdraw that replacement.
Entries are bounded by live unit/reporting lifetimes, and no branch key is a label or cache key. The
standalone warning-cadence mutex never nests another guard or crosses a wait.

`MessageErrorMetrics::nodes` in `src/metrics/message_errors.rs` is a lifecycle-only weak cache of
every graph node's `nervix_message_errors_total` cells, keyed by domain and `NodeRef`. A domain's
routing snapshot resolves the cells of every node of an installed revision once, and an ingestor's
intake resolves its own for decode and `RATE LIMIT` rejections when it starts; counting an error
adds to one relaxed atomic cell of the retained handle and performs no map access. The last
retained handle removes its exact entry, compared by identity, so a delayed destructor never
withdraws a replacement, and resolving a dead weak entry registers a fresh one. A scrape reads the
map as an observer, upgrading the live entries before it renders any of them, so no shard guard is
held when a destructor retires an entry. Entries are bounded by the nodes of installed revisions and
their live intakes; no branch key or payload value is a key or a label.

`DESCRIBE INFERENCER` reads the execution registry once to validate its current unit and pinned
identity. The guard ends before admission or transport. Its charged, cancellable worker visits one
immutable replication-routing publication and reads only scalar counts, revisions and confirmed
replica progress. It does not collect keys or tensor bytes and adds no recurring lookup.

Kafka domain-offset resume clones its committed partition schedule from `RuntimeInner::executions`.
A normal resume reads it once; accepting an explicit start adds a canonical reread, for at most two
reads per resume attempt. Each guard ends before persistence, replica waits or native connector I/O.
Consumer polling and offset commits retain their existing state handles.

Partitioned processor installation and replacement keep task and prepared-plan maps local to the
domain execution, keyed by `NodeUnitRef`. They bind the existing state registries once per concrete
unit and retain those handles for branch execution, checkpointing and replica polls. Replacing one
unit disposes of only its local task and placement handles; domain teardown still owns registry
disposal. Partitioned `DESCRIBE` visits each distinct owner once; each owner's observer reads its
installed execution and reports only its locally executing units. Ownership-gate preparation clones
the execution revision before reading relay fan-outs, so those map guards never nest or cross a wait.

The frequency of a map is its hottest access:

- **per record**: once per accepted record, row or delivered message
- **per batch**: once per relay, processor, ingest or emitter batch
- **per remote frame**: once per inbound or outbound interconnect payload or request
- **per ACK**: once per acknowledgement created, forwarded or resolved
- **steady poll**: once per iteration of a steady-state loop or timer
- **lifecycle**: task, branch or connection start and stop, registration, schedule application,
  snapshot cadence
- **observer**: `DESCRIBE`, `SHOW`, metric scrapes, console snapshots, drain reads
- **test-only** or **client-side**

Dispositions:

- **Typed Ratchet 01** — relay branch membership publication.
- **[Typed Ratchet 03](https://app.clickup.com/t/86bc9eqjv)** — retain generation-aware relay,
  channel, route and connection-selection handles instead of recurring shared-map discovery,
  preserving cancellation, replacement and single-slot creation.
- **[Typed Ratchet 04](https://app.clickup.com/t/86bc9eqp3)** — publish materialized branch state
  from its mutable owner and give readers retained publication handles, preserving timestamps,
  fences, eviction and snapshots.
- **[Typed Ratchet 05](https://app.clickup.com/t/86bc9erep)** — give remote acknowledgement,
  admission and grant state bounded protocol owners.
- **[Typed Ratchet 11](https://app.clickup.com/t/86bc9v74y)** — retain task status, accounting,
  freeze and clock handles resolved when the task or branch starts, and write display-only status
  only on transitions.
- **[Typed Ratchet 12](https://app.clickup.com/t/86bc9v76a)** — publish endpoint intake routes as
  one immutable route table.
- **[Typed Ratchet 13](https://app.clickup.com/t/86bc9v77p)** — gave state-replication progress and
  checkpoint notifications bounded owners; see
  [Checkpoint replication](#checkpoint-replication).
- **[Typed Ratchet 14](https://app.clickup.com/t/86bca1wch)** — caught replica branch states up once
  per entity from the owner's catalog of branch checkpoints instead of once per branch; see
  [Replica catch-up](#replica-catch-up).
- **[Typed Ratchet 15](https://app.clickup.com/t/86bca1web)** — resolve state-replication frames,
  synchronization and listing requests, and announcer steps through retained, generation-fenced
  handles instead of node-wide registry reads.
- **retain: bounded protocol** — the access is an ordering fence or bounded protocol with the named
  requirement.
- **retain: lifecycle registry**, **retain: observer**, **retain: single owner** — no recurring
  path reaches it, or only its one owner does.

## Relay branch parts

The relay owner task keeps the part of each branch it delivers and follows its unit's parametrizer
partition; it publishes no membership of its own. Presence is the partition's branch table: the
one view each node keeps of it is the only branch-keyed collection observers read, and they load
its immutable publication. An established branch's batch takes no lock and reads no table. See
[Relay branch parts](../docs/src/data-plane-concurrency.md#relay-branch-parts).
[Typed Ratchet 01](https://app.clickup.com/t/86bc9eqfu) retains the source audit and validation
record of the membership publication that Branch Ownership 03 removed.

## Checkpoint replication

Each replicated state owns one checkpoint replication from `nervix-checkpoint-replication`: the
Kafka offset state, the deduplicator, window and WASM branch states, the materialized relay state,
the branch-aggregated state, and the branch lifecycle handle that `replicated_branch_lifecycles`
keeps for each branch-keyed entity. It records each replica's highest reported revision, offers the
newest checkpoint through one announcer at a time, and carries the owner's announcements to a
replica's synchronization task, and it retires with the state, ending its announcer. See
[Checkpoint replication](../docs/src/data-plane-concurrency.md#checkpoint-replication).

| Access | Current owner and access |
| --- | --- |
| Owner checkpoint announcement | The replication handle the checkpointer or committer holds; one placement's lock |
| Replica acknowledgement | The placement's state route and retained replication owner |
| Checkpoint-available frame | The placement's state route; a placement without state wakes nothing |
| Kafka quorum and lifecycle confirmation | Register before reading monotonic progress keyed by `ClusterNodeName` |
| Branch checkpoint installation | The lifecycle's branch set, decoded once per lifecycle checkpoint |
| Replica checkpoint replacement | Compare revisions and move the payload under the snapshot guard |

[Typed Ratchet 13](https://app.clickup.com/t/86bc9v77p) retains its audit and run results.

Kafka offset replica polling first describes the revision through the immutable published state
routes. An advancing revision opens one Snapshot stream and resolves its placement once more; an
unchanged revision opens none. The stream retains that exact admitted state and its quota-owned
artifact through bounded chunk reads, without consulting a concurrent registry per chunk. The
replica task retains its assignment-qualified installer and checkpoint progress. These two route
resolutions add no access to the lifecycle-only `replicated_kafka_offset_states` registry and no
concurrent map.
Each successful poll sends the held revision back, including when no checkpoint advanced. The
acknowledgement resolves the owner's immutable replication route once per poll and uses the
retained replica assignment for its report; it neither opens the Kafka state registry nor adds a
lookup per partition or transport chunk. Repeating this progress recovers a lost acknowledgement.

## Replica catch-up

One replica task per entity owns everything it learns of the entity's branch checkpoints and
retains the entity's lifecycle handle. The owner catalogues the newest replicable revision of every
branch state it owns with the entity's lifecycle, and a round reads only what changed after the
cursor its previous read returned. Announcements are left with the entity's lifecycle and taken by
the task in its next round. See
[Replica catch-up](../docs/src/data-plane-concurrency.md#replica-catch-up).

| Access | Current owner and access |
| --- | --- |
| An unchanged catch-up round | One lifecycle synchronization and one catalog listing |
| State identity | Catalog entries name branch state; resolve the lifecycle at task startup |
| Held branch revisions | The replica task's own record, initialized when it first reads a branch |
| Lifecycle discovery | The retained lifecycle handle |
| Owner synchronization answer | The registry for the placement's kind; storage only without state |
| Branch checkpoint announcement | One short entity-scoped lock on pending lifecycle announcements |

[Typed Ratchet 14](https://app.clickup.com/t/86bca1wch) retains its audit and run results.

## Recurring sites and their dispositions

| Map | Hottest access | Delivery |
| --- | --- | --- |
| `ReplicatedMaterializedRelayState::entries` (immutable publication) | retained row views for reads and captures; membership changes at branch installation, deletion or snapshot installation | completed: Typed Ratchet 04 |
| `RuntimeInner::replicated_materialized_stream_states` | cold installation, public observation and active-domain lifecycle backup capture (running or paused); stopped backups select immutable checkpoint readers; dependency readers and generators retain the per-relay publication | retain: lifecycle registry |
| `RuntimeInner::state_identities` | cold assignment registration, observation and a read per retained checkpoint at backup capture; materialized placement reads use the shared immutable assignment publication | retain: lifecycle registry |
| `RuntimeInner::checkpoint_lineages` | one read as a state is placed: a branch's as it begins, a unit's list of branches as it is saved or offered; one as a replica looks again at an offer it let go, refuses an owner's offers for good or takes a refusal back; a running state and a partition's owner retain the handle | retain: lifecycle registry |
| `RuntimeInner::replica_acknowledgement_gates.units` | one lookup when a replica starts an acknowledgement; preparation, discard and installation address one unit; an open gate with no users is removed | retain: bounded per-unit confirmation protocol |
| `RuntimeInner::relay_state_epochs` | domain routing retains the epoch once; branches load their routing epoch directly | retain: lifecycle registry |
| each `RelayPeerProtocol` inbound collections | grant, body, cancel, progress and terminal transitions under the retained authenticated peer owner | completed: Typed Ratchet 05 |
| each `RelayPeerProtocol` outbound collections | register, reconcile and terminal retirement under the retained peer owner | completed: Typed Ratchet 05 |
| `RemoteDispatchRegistry::slots` record owners | exact delivery generation and row routing; progress, outcome and sweep mutate only that delivery | completed: Typed Ratchet 05 |
| `RemoteDispatchRegistry::slots` admission owners | exact position and generation routing; replaceable progress and one terminal reply | completed: Typed Ratchet 05 |
| `RuntimeInner::in_flight_by_domain` | source and relay construction retain the domain tracker; observer and teardown accesses only | retain: lifecycle registry |
| `RuntimeInner::in_flight_by_ingestor` | ingest executions, groups and endpoint bindings retain the tracker pair resolved at startup | retain: lifecycle registry |
| `RuntimeInner::ingestor_statuses` | sources and endpoint bindings retain one status holding a failure/retry publication and a last-decode-rejection publication; healthy operations read it without a registry access or publication write; a codec refusal stores one rejection through the retained status; observers load one complete status | retain: lifecycle registry |
| `RuntimeInner::emitter_statuses` | emitters and their event tasks retain one failure/retry publication; healthy clears read it; task teardown removes its registration | retain: lifecycle registry |
| `RuntimeInner::pool_waits` | register/remove once per pooled emitter; only a borrow returning Pending publishes its retained wait slot, cleared on completion or cancellation | retain: lifecycle registry |
| `RuntimeInner::emitter_confirmation_waits` | counters resolve at emitter spawn and are removed with the task; flush/commit guards use the retained counter | retain: lifecycle registry |
| `RuntimeInner::replicated_branch_aggregated_states` | tasks and replication routes retain metric placement and progress; the registry handles registration and observation | retain: lifecycle registry |
| `RuntimeInner::frozen_ownership_handoff_entities` | tasks, parametrizer partition services and a `SYNC`'s save of a unit bind one publication per scheduled unit; watches register before reading it and that unit's handoff release publishes before waking; a partition's owner reads the retained publication before each decision | retain: lifecycle registry |
| `RuntimeInner::handoff_releases` (`HandoffReleases::followed`) | a waiter that met a unit held by a planned move joins the follower of each release it waits for, or starts one, and so does another node's question that this node answers by following a third one; the follower removes the entry once nobody waits or the node cannot be followed | retain: lifecycle registry |
| `RuntimeInner::carried_route_items` | an ingestor or reingestor route stopped for an in-place replacement parks waiting batches once under its route key; the replacement route drains them once on startup, and domain teardown, rebuild, or entity drop clears any remainder | retain: lifecycle registry |
| `RuntimeInner::domains` | task startup binds the lifecycle allocation; ingestion reads pause and clock from one publication, Kafka reads its generation, and generators use their retained clock; accepted clock progress reads one entry per report, at most one report per tick period, domain and authority node, coalesced to one request in flight | retain: lifecycle registry |
| `RuntimeInner::executions` | schedule installation and observation bind clock, routing and state assignment publications; Kafka resume clones its committed partition schedule in at most two initialization phases; a forced-recovery request checks for its domain under the application sequence and waits on installation changes within its existing deadline; announcers retain their installed route and assignment slot | retain: lifecycle registry |
| `DomainForceFlush::state` mutex | participant idle and claimed polls read their readiness hint; an available obligation acquires the coordinator for its authoritative generation claim | retain: bounded generation protocol |
| Prometheus `MetricVec` children | client outcome children, emitter destination attempts and payload preparation/work children, quiesce payload counters/gauges, a source host's unfolding refusal, transport redelivery and oversized payload counters, subscription drop counters, and the four persistent-command refusal reasons resolve once with their owner | retain: lifecycle registry |
| `RuntimeInner::endpoint_intake_routes` | one immutable publication; borrowed host/path resolution per HTTP request, retained route per WebSocket connection | completed publication: Typed Ratchet 12 |
| replicated-state registries, `RuntimeInner::replicated_branch_lifecycles` | state installation binds the actual state to published routes; frames and announcers use those retained handles; one cold step ends the entries of a placement in all of them, with the placement's identity | retain: lifecycle registry |
| `RuntimeInner::passive_runtime_state_snapshots` | non-branch handoff staging and cold promotion; branch copies and pruning belong to the retained entity lifecycle | retain: lifecycle registry |


## Inventory by owner

### Relay boundary and remote dispatch

| Map | Readers and writers | Frequency | Handle, owner and generation | Guard and bound | Disposition |
| --- | --- | --- | --- | --- | --- |
| `RuntimeInner::relay_boundary_fanouts` | inserted at domain build; read by capacity changes, gates, generators, drain reads | lifecycle, observer | services keep the fanout; never removed | values cloned out | retain: lifecycle registry |
| `RemoteDispatchRegistry::slots` record owners | registration, admission, ordered parked progress, Alive, terminal resolution, sweep and shutdown | per delivery or ACK; sweep once a second | one charged delivery owns its rows; full registrar identity and exact slot generation | 8,192 delivery positions; row memory charged to Relay; 300 s before admission, 15 silent sweeps after admission; ACK outcomes after the short guard | retain: bounded delivery protocol, Typed Ratchet 05 |
| `RemoteDispatchRegistry::slots` admission owners | registration, replaceable progress, one terminal reply, waiter withdrawal and shutdown | per remote frame or ACK | one admission position and exact generation; full registrar identity | separate 8,192 positions; one watch value; 5 s inactivity and 300 s total; closed waiters reclaimed by progress or sweep | retain: bounded admission protocol, Typed Ratchet 05 |

### Materialized and replicated state

| Map | Readers and writers | Frequency | Handle, owner and generation | Guard and bound | Disposition |
| --- | --- | --- | --- | --- | --- |
| `ReplicatedMaterializedRelayState::entries` (immutable persistent index) | lifecycle publishes branch row slots; readers and captures load them | membership changes only | one exclusive originator task; assignment fence, branch generation and installed revision | established replacements mutate task-local selection and publish one Arrow view; capture holds the assignment barrier while sharing views; backup admits at most 8 MiB of generation metadata before capture | completed publication: Typed Ratchet 04 |
| `RuntimeInner::replicated_materialized_stream_states` | installation, cold recovery, public observation and active-domain lifecycle backup capture (running or paused); stopped backups select immutable checkpoint readers; an entry ends with its placement's identity, at the purge of a running domain's application or when its unit leaves the schedule | lifecycle, observer | writers, snapshots and relay routing retain installed state; assignment identity fences replacement | cloned out only at cold boundaries | retain: lifecycle registry |
| `RuntimeInner::restored_materialized_stream_states` | lookup before native preparation, of a unit this node places only; insert of the unpublished state built after the bounded asynchronous open of a pinned checkpoint reader; take at build; replaced by a snapshot moved to the unit; withdrawn with the unit's, relay's or domain's installed state, with the placement's identity and after durable restore publication | lifecycle | schedule application and generation replacement | short; no await under a guard | retain: lifecycle registry |
| `RuntimeInner::relay_state_epochs` | created during domain routing installation; bumped at schedule application | lifecycle | routing retains the shared epoch; each branch caches the observed number | no branch dispatch registry access | retain: lifecycle registry |
| `RuntimeInner::state_identities` | schedule installation publishes one assignment slot per unit; state construction binds it; observation and backup read identity, including stopped materialized checkpoints | lifecycle, observer | each node and unit slot publishes identity, primary, executors and replicas; frames, catch-up and materialized placement use immutable routing | no recurring registry guard; removing one unit retires its exact slot and ends what every state registry holds for the unit, and a swap removes units only once it can't fail any more | retain: lifecycle registry |
| `RuntimeInner::replicated_deduplicator_states`, `replicated_window_processor_states`, `replicated_wasm_processor_states`, `replicated_kafka_offset_states` | get-then-insert at branch or source start; Kafka start requests resolve and recheck the exact current offset owner at initialization and seed-transfer boundaries; cold replacement, recovery and teardown; an entry ends with its placement's identity, at the purge of a running domain's application or when its unit leaves the schedule; a deduplicator or window branch that its partition removes has its entry removed once by the unit's supervisor, and a WASM branch's entry stays without the save's bytes once the store holds them; a page of a state table looks each deduplicator or window branch it comes to up by its placement, keeps the branch's immutable generation and releases the guard before reading it; the count behind a `DESCRIBE` walks one registry once, behind the control semaphore, keeps each branch's generation by pointer and counts after the walk; a WASM processor's inspections and descriptions scan the WASM registry, read each branch's revisions and clone the handle of its newest save; a backup's cut scans the deduplicator, window and WASM registries for the units it captures and releases each guard before it reads the store; frames use installed route handles | lifecycle, observer | executing tasks and resolved replication routes retain the actual state; fingerprint and guest generation fence assignment; exact intake ends before withdrawal | no frame registry acquisition; a page holds one shard guard for one lookup, and a count's walk is charged and cancellation-checked; no guard is held across a wait | retain: lifecycle registry |
| `RuntimeInner::replicated_branch_aggregated_states` | registration, recovery and observation; frame routes retain the metric state; an entry ends when its unit leaves the schedule | lifecycle, observer | exact metric state, progress and one encoded checkpoint retained per placement; inventory capture occurs once per dirty revision under the placement's cold snapshot guard | no frame registry acquisition; repeated reads of a captured revision reuse bytes without scanning the metrics inventory | retain: lifecycle registry |
| Each replicated state's `CheckpointReplication` (not a map: one placement's replica progress and announcement) | the originator offers per checkpoint or commit; one announcer steps every 100 ms while a replica lags; acknowledgements record; waits register before they read | per batch, per ACK | owned by the replicated state, which retires it and ends its announcer | one lock scoped to the placement, never held across an await; WASM 10 s, Kafka 5 s and reset deadlines | retain: bounded protocol (one placement's announcement and replica progress) |
| `RuntimeInner::replica_acknowledgement_gates.units` | an acknowledgement resolves its unit gate once and retires an open unused gate; forced recovery begins, discards or installs one unit's phase | per ACK, plus recovery lifecycle | one gate per touched unit; an installed gate retains the highest fenced lineage for each former owner name so late replica tasks cannot confirm a replaced copy; the runtime drops all gates at shutdown | one short map guard per lookup or removal, never across a wait; the gate's semaphore waits outside the map; installed entries are bounded by units recovered during this process and owner names seen for each unit | retain: bounded per-unit confirmation protocol |
| `RemoteUnitWatches::owners` (`RuntimeInner::materialized_unit_watches`, `partition_holdings_watches`) | a parked `REQUIRED WAIT` read joins the entry of the node that owns the materialized relay unit it waits on, and a waiting claim step the entry of the node that owns its holder, starting the entry's one asking task when the node has none; the task removes the entry under the same entry once its set of units is empty | once per wait that joins a unit, never per record, batch or remote frame | one entry per owner node, whose units are keyed by unit, never by branch; each wait counts itself in its unit and leaves by the entry identity it joined | one short entry acquisition per join; the asking task holds no guard across its held request | retain: bounded protocol (one held question per pair of nodes) |
| `RuntimeInner::passive_runtime_state_snapshots` | cold non-branch handoff and recovery staging; taken at activation; cleared with the placement's identity and at entity or domain teardown | lifecycle | coordination and placement; branch passive copies belong to their entity lifecycle | no recurring installation or pruning | retain: lifecycle registry |
| `RuntimeInner::checkpoint_lineages` | schedule application follows each unit's committed owner history and removes units it no longer names; assignment publication, state placement and a replica's look at a refusal read one unit | lifecycle, observer | two histories per unit, the committed owner's and that of this node's own run; placements, a run's states and a partition's owner retain the handle of theirs | one handle cloned out of a borrowed read; no await under a guard | retain: lifecycle registry |
| `RuntimeInner::replicated_branch_lifecycles` | get-or-insert at owner publication, branch creation or replica task start; schedule application takes the lifecycles of units whose owner goes on in a later history there and offers them again; backup iteration and cold teardown; an entry ends with its placement's identity, at the purge of a running domain's application or when its unit leaves the schedule, so a returning identity publishes a new entry and its route; a replica task that starts again for an identity a swap replaced in place ends the entry it would find first | lifecycle, observer | replica tasks and resolved routes retain the lifecycle; each branch retains its catalog registration | no frame or listing registry acquisition | retain: lifecycle registry |
| Each entity's `BranchCheckpointCatalog` (not a map: one published immutable catalog) | each owned branch state registers at creation, records every revision it offers its replicas, and leaves when it is dropped; a catalog listing loads it | per branch publication or offer (record); per remote frame (load) | owned by the entity's lifecycle handle; a registration fences a replaced branch state; an epoch fences another catalog's cursor | one read-copy-update per change, lock-free loads; at most 1,024 removals kept | retain: bounded protocol (one entity's catalog; a change never waits for a reader) |
| `ReplicatedBranchLifecycle::announcements` mutex | an owner's announcement of the entity's lifecycle or of a branch checkpoint adds the newest per branch; the entity's replica task takes all at the start of each round | per remote frame | one replica task per entity takes them | never held across an await; one entry per branch | retain: bounded protocol (one entity's pending announcements) |
| `StateReplicationRouting` (immutable publication, not a concurrent map) | cold state and assignment installation publishes resolved handles; frames select them; teardown ends routes before withdrawal | lifecycle writes; per remote frame loads | existing assignment slot; exact state intake lifetime; no second identity | persistent maps share unchanged paths; no registry guard | retain: published state |
| `RuntimeInner::partition_holdings` | each unit's owner of a parametrizer in a partition transition (a processor supervisor, a materialized relay state task or the owner of a parametrizer partition) registers once when it begins its moves and withdraws its exact registration when its moves end, as its task ends or its transition retires, keeping a successor's; the owner republishes its value through the handle it keeps, never through the map; a peer's catalog page reads one unit, and a holdings answer for `DESCRIBE PARAMETRIZER` or the leader's retirement iterates the node's units | lifecycle (registration, withdrawal); per changed holding, claim or forget through the retained handle; observer (catalog pages, holdings answers) | one entry per local unit of a keyed entity in a transition; the owner retains its `Arc<ArcSwap<UnitHoldings>>`, and withdrawal removes only that pointer | no record, batch, frame or acknowledgement path reaches the map; a catalog page carries at most a branch checkpoint listing page of keys; entries are bounded by the node's units | retain: lifecycle registry with owner-published values |
| `ReplicatedBranchLifecycle::passive` (immutable publication, not a concurrent map) | the entity replica task moves newer copies in and prunes unnamed branches; assignment cleanup discards superseded generations; promotion takes a copy | per changed branch or lifecycle; cold assignment cleanup and promotion | one entity; retained assignment and LSM monotonicity | persistent publication; no shared map shard or payload copy during installation | retain: published entity state |
| `RuntimeInner::prepared_runtime_state_handoffs`, `activated_runtime_state_handoffs`, `prepared_forced_runtime_state_recoveries`, `prepared_runtime_state_snapshots` | handoff and recovery protocol steps address each node and unit separately; an interrupted shutdown drain repeats only remaining moves through the next leader after the interrupted attempt finishes its abort cleanup path | lifecycle; retries share the stopping node's remaining drain budget | coordination, unit and handoff identities; committed moves remain in the current schedule | the prepare `entry` spans the comparison of the copies it references and store writes | retain: lifecycle registry |
| `RuntimeStateStore::copy_holds` (`CopyHolds`) | a receive, a save written into the store chunk by chunk, a stored handoff or forced-recovery preparation, a Kafka start offer or seed, an ingestor layout's projected slice, a restored checkpoint's upload, from its first chunk to its last, and a replaced copy of an inferencer branch that a replica still has to fetch register a hold on the chunk set they keep, under the store's installation barrier; dropping the last clone of a held copy releases it; the restore-staging sweep and a header switch read it under that barrier before they remove a chunk set; opening the store re-registers every stored preparation's holds | lifecycle: once per copy received, saved in chunks, prepared, offered, projected, uploaded or kept for a replica, once per removed chunk set | one count per chunk-set prefix; each held copy keeps the handle that releases its own count | a shard guard for one count change or read, never across a wait or a storage call; entries bounded by the copies held at once | retain: lifecycle registry |
| `DescribedCopies::described` (`Mutex<BTreeMap>`), one for each branch of a stateful inferencer | a replica's question removes the node's entry and records the stored copy the node is told of; its fetch reads the entry when the store selects a newer copy, and removes it once the copy is opened; whoever replaces the branch's stored copy, which is a question, the snapshot task or a handoff's capture, first turns the entries of that copy into a held one and removes those of nodes that are no longer replicas | per remote frame, one question and one fetch of a replica for each branch that changed since it asked before; once per stored copy; never per record or batch | keyed by replica node, never by a branch; owned by the branch's published state and dropped with it | one lock scoped to one branch's state, for one read or change, never across a wait and never while a held copy is released; at most one entry for each replica the unit's assignment names | retain: bounded protocol (what one branch's replicas still have to fetch) |
| `KafkaStartCoordination::seeds` | the start coordinator writes a unit's pending seed to its store the first time it describes it, fetches of that seed read it, the unit's acknowledgement of its start generation removes it, and a newer seed for the same selection replaces it | once per start generation and selection | one entry per ingestor instance selection of the coordinating source; the value holds the seed's stored copy | a shard guard for one read or replacement, never across a wait; entries bounded by the source's instances | retain: lifecycle registry |
| `RuntimeInner::projected_ingestor_unit_copies` | an ingestor layout handoff's projector writes each projected slice to its store once, when it describes it, and records it; fetches of that slice read it; a newer projection of the same unit state and selection replaces it, and removing the unit's state removes its slices | lifecycle: once per projected slice and per fetch | keyed by the projected unit, state kind and selection, never a branch; the value holds the slice's stored copy | a shard guard for one read or replacement, never across a wait; entries bounded by the units a layout change projects | retain: lifecycle registry |
| `RaisedWasmStateRecoveries::raised` | claim per refused restore; released by the coordinator | failure path, per batch | generation in the key | ≤33 entries | retain: bounded protocol (one outstanding recovery per refused lifetime) |
| `PendingGuestWasmStateResets::requests` | insert per fenced batch; drained by the coordinator | failure path, per batch | generation in the value | one request per fenced branch | retain: bounded protocol (its per-batch `info!` belongs at `debug`) |
| `ReplicaReadinessLedger::notes` | a replica notes its answer to an owner whose offer it let go, under the `entry` that looks once more whether it takes the offer; the one task that tells that owner reads the newest answer and drops the note once the owner heard that the replica takes its offers again; the readiness pass of a committed revision's owner histories, an installed schedule or a started replica task reads which notes refuse | per offer let go, per catch-up round that fetched a copy it could not keep, per answer heard and per applied revision, never per record, batch or accepted offer whose copy was kept | key `OwnerOffers`: a `ReadinessScope` (unit and state kind, never a branch) and the node that offered; one entry per owner this node answered in this run and has not told since that it takes its offers | one shard operation per access; the second look under the guard reads published assignments and routes and one shard of `checkpoint_lineages`, whose guards are never held while a note is taken, and never waits; no guard across an await; bounded by the unit-level states this node was offered while it could not take them, and by their owners | retain: bounded protocol |

### Runtime tasks, gates and routing

| Map | Readers and writers | Frequency | Handle, owner and generation | Guard and bound | Disposition |
| --- | --- | --- | --- | --- | --- |
| `RuntimeInner::executions` | schedule installation and observation; Kafka resume clones its committed partition schedule; the publication of a revision's routes takes every execution's definitions once, and a gate engagement for a statement that rewires a domain copies the ingestors which that domain's plan names as dropped, normally none; a unit that saves its changed branch lifecycle asks whether it is one of them; a claim of a WASM processor's key reads the guest-state generations of the key's two units, once per attempt to take over the state that its holder released; input retirement snapshots locally owned unit indices and common previous/replacement declarations once before source stop; MQTT preparation retains one immutable rendered-client and validated connector-plan entry per declaration in the execution-owned cache; forced recovery waits for an absent execution under its operation deadline; an expiry scan of a parametrizer partition clones the revision to find the partition's reorderer and window units, and a node asked about the partition's branches reads whether those units have their rows back; a pass over a running or stopping domain records its revision and tells the domain's processor units to run on, each step of a paused domain's drain reads that revision and puts the units on their course, and whoever takes an execution off the node publishes each unit's course under the guard that removes it; tasks bind clock, routing and assignment handles | lifecycle, observer; at most two reads per Kafka resume attempt; one additional read per rebuild or entity swap; one read per expiry scan, one per page of draining branches the scan may remove, and one per question about a partition with reorderers or windows; one write per applied pass and domain; one read per step of a paused domain's drain; MQTT cache lookup per local unit preparation and a single fill per declaration, never per record | start version and published lifecycle generation; retirement keeps immutable typed plans | no record or batch guard for the repaired sites; Kafka schedule guards end before persistence or connector I/O; the retirement snapshot releases its guard before network cleanup | retain: lifecycle registry |
| `RuntimeInner::domain_routings` (`ArcSwap` persistent table) | installed at successful publication, withdrawn at domain removal and cleared on shutdown; tasks retain the selected domain publisher; fresh intake and eviction read the immutable table | per fresh request or source intake group; one group per delivery for RabbitMQ ACK PARALLEL; per eviction | one stable routing publisher per installed domain | changed key copies a persistent path; reads acquire no discovery shard | retain: immutable publication |
| `RuntimeInner::parametrizer_partitions` and `previous_parametrizer_partitions` (`ArcSwap` persistent tables) | schedule application installs a partition's service, sets the preceding epoch's aside and retires or restores it; a domain's removal and shutdown withdraw theirs; an entry point finds its key's partition, a node that takes in another node's batch finds the partition the batch names, a part of a branch finds its key's partition once, as it is built, the owner's scan checks that its service is still the installed one, while a partition count changes a unit that holds a key of another partition looks up every partition of the change when it checks whether the key's branch goes on (and once more when it finds none, and the node does so when it finds out about branches that left their partition), and a page of a state table looks up the partition it walks, or each partition its keys can move between, before it reads the first branch | per batch and key at an entry point; per relay payload that names its branch; per part built; per step of an expiry scan; per check of a branch that can have moved; per page of a state read; lifecycle, observer | one service per `DomainNodeUnitRef`, and per epoch among those set aside; a reader keeps the service for one lookup, because an installation can replace it between two batches | changed key copies a persistent path; reads acquire no shard | retain: immutable publication |
| `RuntimeInner::domains` | committed lifecycle installation by graph installation, authority-only fence installation by the domain clock owner on each committed domain change, task binding, acceptance of each domain clock progress report, the start of a processor unit, which reads whether its domain is paused, each step of a paused domain's drain, which notes there whether the domain's units rest, and the end of a reorderer's branch, which reads whether an enforced stop ended its domain | lifecycle, observer; one read per accepted clock progress report, at most one per tick period, domain and authority node; one read per starting processor unit, per step of a paused domain's drain and per ending branch of a reorderer | pause, generation and start point publish with clock installation; each entry records the committed revision of its lifecycle so an older installation never replaces a newer one | no ingest-group, Kafka-poll or generator-record guard; a progress report holds its shard guard only through the progress watch's synchronous compare and replacement | retain: lifecycle registry |
| `RuntimeInner::ingestors`, `ingestor_quiescence`, `client_ingestors` | start, stop and swap; intake-only and full alteration hold engagement/release; the first local intake close snapshots quiescence keys before shutdown ownership handoffs; drain reads and `DESCRIBE` | lifecycle, observer; one scan on the open-to-closed intake transition, repeated closes return before scanning | unit-keyed hosts and both overlapping holds retain the exact control; client endpoints remain logical Single owners; releasing one hold removes only its share from that control and reaches none of these maps; an `ingestor_quiescence` entry stays from one copy of its unit to the next and leaves at the ingestor's drop, at its domain's or the node's teardown, and when an applied schedule no longer runs the unit here | short; the intake-close scan copies keys before engaging their controls | retain: lifecycle registry |
| `RuntimeInner::mqtt_session_retirements` | three maps behind one owner. `committed`, by domain: schedule application replaces it with the committed debts of each runtime state it applies, before any instance of that application starts. `settled`, by domain and instance unit: a rebuild or swap cleanup records the sessions it retired, an instance records the payment the cluster committed, and schedule application drops every settlement the committed debts no longer hold under the same generation. `payments`, by domain and instance unit: an instance that retired its session leaves its one payment and waits for the answer, and the application's payment task takes every waiting payment when a `Notify` wakes it | lifecycle; one read per local MQTT unit start, one write per retired session or committed payment, one replacement per applied runtime state, never per record | `committed` one entry per domain the cluster owes a retirement for; `settled` and `payments` at most one entry per MQTT instance unit, and a payment leaves when the task takes it | values copied or cloned out; no guard held across a retirement's connection or a payment's commit; entries bounded by the committed debts and the node's MQTT instances | retain: lifecycle registry |
| `RuntimeInner::client_emitters` | a client emitter's task inserts its endpoint as it starts, and the replaced endpoint, if any, ends its consumers; the task removes exactly its own endpoint, by pointer identity, when it ends; a client consumer reads the endpoint once as it opens; `DESCRIBE EMITTER` reads its metrics | lifecycle, observer | an opened consumer retains its endpoint; a later endpoint replaces the entry and ends the earlier one's consumers | values cloned out; no guard held across the open's await | retain: lifecycle registry |
| `RuntimeInner::ingestor_readiness` | prepare and retire one scalar per `DomainNodeUnitRef`; readiness observers read the exact scheduled unit | lifecycle, observer | source host retains its instance scalar; retirement is final | source polling acquires no registry guard; predecessor retired before replacement | retain: lifecycle registry |
| `RuntimeInner::ingestor_statuses` | sources retain a coherent failure/retry publication and the last decode rejection; healthy clears do not write, and a refused payload replaces the rejection through the retained status | lifecycle, observer | one status per exact `DomainNodeUnitRef`; endpoint bindings retain their Single source lifetime | task preparation installs the slot; stop removes it | retain: lifecycle registry |
| `RuntimeInner::emitter_statuses` | emitters retain a coherent failure/retry publication; healthy clears do not write | lifecycle, observer | emitter and event-loop readers share status; retry remains drain work even without buffered messages | task registration and teardown; no recurring map guard | retain: lifecycle registry |
| `RuntimeInner::emitter_confirmation_waits` | resolve at emitter spawn; guards increment/decrement the retained scalar | lifecycle, observer | registration follows emitter task lifetime | removed at task end with pointer identity | retain: lifecycle registry |
| `RuntimeInner::emitter_buffers`, `generator_activity_by_domain`, `node_quiesce_counters` | `entry` at task or branch start, an ingestor host's included, which retains its unit's counters so a payload waiting for a data-path permit counts as admitted work; source-only drain reads before full subgraph drain reads; a paused domain's drain looks up the counters of its guests once as they come to rest and, while the units rest, reads those of its windows and guests with each reading; exact-operation ownership drain-status queries inspect local affected work before publishing the freeze, and look up the counters of the WASM units they move once more | lifecycle, observer | hot paths use the retained atomics, an emitter's two counts of what it holds included; source counters are keyed by exact unit | single-winner installation | retain: lifecycle registry |
| `StateMemoryObservations` (mutex and ordered registry) | state owners register immutable read handles when bound, and retained snapshot publications register their own lifetime; observations copy the handles before reading them | lifecycle, checkpoint publication and observer | the exact owner or retained snapshot unregisters its own handle on drop | live state updates reach retained counters or publications directly, and a scrape releases the guard before it reads any state | retain: lifecycle and snapshot observation registry |
| `RuntimeInner::stop_ledgers` | the teardown of a domain whose stop just ended inserts its entry once as it begins and replaces it once with what it cut; the stop's owner reads it through the node's report request; the domain's next start removes an earlier stop's entry | lifecycle, observer; one insert and one replacement per stop teardown, one read per report request | one entry per domain, keyed by the start version its stop ended | short; no guard held across the report's encoding | retain: lifecycle registry |
| `RuntimeInner::shared_clients` | an entry guard admits each starting emitter and releases its interest at cancellation, failure or teardown | lifecycle | one interest per emitter retains its exact pool slot through startup and use | one entry guard per admission or release; decrement and removal at zero share a guard; the guard ends before the open wait | retain: lifecycle registry |
| `RuntimeInner::pool_waits` | register at pooled emitter creation, remove at emitter drop; DESCRIBE reads publication | lifecycle, observer | one serialized borrow per emitter; a pending borrow retains its guard | no ready-borrow publication or registry guard; cancellation clears pending | retain: lifecycle registry |
| `RuntimeInner::in_flight_by_domain` and `in_flight_by_ingestor` | source and relay construction retain drain tracker handles; drain observes and domain teardown removes | lifecycle and observer | relay services and admitted ACK roots keep the exact domain tracker; source executions retain their domain and exact-unit tracker pair | one cold registration; per-row accounting uses retained atomics | retain: lifecycle registry, Typed Ratchet 05 |
| `RuntimeInner::force_flush_by_domain` and `DomainForceFlush::state` | register participant/request generation at intake-only and full hold engagement; claim, complete, release or unregister an obligation; a drain's read requests a generation only once every participant finished the previous one; a question to deliver graph nodes' rows asks the participants of their units alone, each of them once at a time, and a swap asks those of the processors of a stage it ends, once as it begins to wait for them, and those of the error arms of a part it stopped, once for each part whose arms batch for a relay whose owner leaves the node | lifecycle and flush transitions | participant retains an idle/available/closed scalar hint | only available polls acquire the authoritative mutex; idle and claimed polls acquire none | retain: bounded generation protocol |
| `RuntimeInner::message_error_routes` | a published revision installs one delivery worker for each error arm that batches what it sends, and retires those the revision no longer selects; a swap reads the keys once for the nodes whose arms batch for a relay whose owner leaves the node; the drop of a node and a domain's teardown remove their own | lifecycle | the bound error route retains its worker, which a failed record reaches without the map | keys copied out of the iteration before any wait; one entry per batching arm of the installed revisions | retain: lifecycle registry |
| `StateSnapshotTasks::domains` | `entry` once as a deduplicator or window branch task starts and once as a placement starts each checkpoint writer, counting the task while the entry is held; a domain's stop reads its entry once every task of its execution has ended, waits on the cloned tracker with no guard held, and removes the entry only while it counts no task | lifecycle | the runtime's snapshot task owner; each tracker counts one domain's snapshot tasks and is closed as it is created | one short shard guard per branch start, per checkpoint writer start and per domain stop, none across the wait; an entry lives only while its domain has snapshot tasks | retain: lifecycle registry |
| `StateSnapshotTasks::abandoned_last_writes` (`ArcSwap` persistent set) | an enforced stop's teardown adds its domain before it signals the domain's tasks and removes it once its snapshot tasks ended; each branch snapshot task reads it once as its branch stops | lifecycle, observer; one read per branch snapshot task stop | one domain per enforced stop teardown | reads acquire no shard; writes copy the small set | retain: immutable publication |
| `RuntimeInner::entity_gate_holds`, `active_domain_alters` | gate engagement, exact-operation drain status, which takes a drained planned move's hold up with its handoff freeze, and release; the request for a settled hold's end, and the listing of the planned moves' holds by the handoff reconciliation, and by a question to deliver graph nodes' rows as it registers, which leaves the units those holds cover to them; a processor unit's lookup of the hold of a WASM state reset that reached it, with the capacity of the relays that hold closes, once and once more when that hold ends; ALTER exclusion and subscription to a held domain's guard release; one active-alter observation after a standalone paused-domain refusal and durable progress recheck; an alteration with affected ingestors and shared relay gates retains an intake-only operation until the full operation engages | lifecycle, control plane | distinct coordination identities for overlapping operations and pointer identity on retirement; guard drop, receiver-owned release, the deadline of a lease no coordinator took up and runtime teardown, which ends every lease the node holds, dispose of each exact operation; removing a dropped alteration guard closes that guard's release watch | the exact-operation drain `Ref` spans status observation and freeze publication; the listing copies each hold's identity and scope and keeps no guard; the reset's lookup clones the one operation it finds and keeps no guard; the orphaned-pause observation ends before consensus and takes no alteration guard; the waiter subscribes under the occupied entry and releases it before awaiting | retain: lifecycle registry |
| `RuntimeInner::frozen_ownership_handoff_entities` | register watches per node and unit; exact-operation drained status publishes each handoff freeze; capture verifies its identity, and the copy of a parametrizer partition's registry marks the unit as copied in its own freeze; Kafka startup binds that unit's freeze before its cold admission check; a parametrizer partition's service binds its unit's freeze when it is built, and its owner reads the retained publication before each decision; a `SYNC` binds the freeze of a unit once before it saves the unit and once before it follows its replicas, and reads the retained publication; release removes that unit's freeze and its mark; observation reads retained publication | lifecycle, observer | a unit slot stays stable through repeated freezes and through a partition service's replacement; domain removal drops registry interest | register-before-read; publish-before-wake | retain: lifecycle registry |
| `RuntimeInner::handoff_releases` (`HandoffReleases::followed`) | a waiter that met a unit held by a planned move joins the follower of each release it waits for through one `entry`, or starts that follower, and so does another node's question that this node answers by following a third one; the follower removes the entry with `remove_if` once nobody waits, and drops it once the node cannot be followed | lifecycle, once or twice per refusal during a planned move and once per question answered for another node | one follower and one outstanding question per followed release, which its kind, the node that counts it and the node that is asked name; waiters retain the follower's `watch` receiver and read nothing from the map | one short shard guard per join and per end, none across an await; bounded by one entry per node for changed services, and for released holds by one per node whose owner rests and node asked about it | retain: lifecycle registry |
| `RuntimeInner::carried_route_items` | an ingestor or reingestor route stopped with `RouteStop::ReplaceInPlace` appends or prepends non-abandoned waiting batches under `CarriedRouteKey { domain, owner, root_relay }`; the replacement route removes the entry once on startup, and domain teardown, rebuild, or entity drop removes and refuses any remainder | lifecycle, once per local in-place route swap | keyed by route (domain, owner, root relay), never by branch; abandoned `TrackerRelease::AfterConfirmation` batches are dropped before insertion | one short shard guard per swap stop, replacement start, or teardown, none across an await; bounded by active ingestor and reingestor routes on the node | retain: lifecycle registry |
| `RuntimeInner::endpoint_intake_routes` (`ArcSwap`) and each `EndpointBindingLifetime::intake` (`ArcSwapOption`) | definitions of every domain replaced once per installed revision and withdrawn at a domain's teardown, a held hostname's routes replaced once at its switch; exact lifetimes bound at source start and ended before unbind | one table load per HTTP request or WebSocket upgrade; intake borrows for preflight and payload dispatch | request retains its route; WebSocket retains its route and signaling protocol; an admitted request retains its intake lease | whole-table RCU preserves unrelated writers; ended lifetimes refuse later intake through retained tables | retain: immutable publication, Typed Ratchet 12 |
| `RuntimeInner::compiled_domain_udfs`, `compiled_wasm_modules`, `domain_instantiation_errors` | domain installation; observers | lifecycle, observer | content identity | short | retain: lifecycle registry |
| `RuntimeInner::loaded_models` (`SharedLoads` slots) | a branch's first batch takes the node's session of its model, or loads it while later first uses of the model wait on the load's watch without a guard; a failed or withdrawn load removes only its own slot; the last branch of a session removes the slot of that exact session | lifecycle (one acquisition per branch's first batch) | each branch keeps the shared session; the map holds it weakly; slot identity fences a release racing a new load | no await under a guard; one slot per distinct model file and working memory in use on the node | retain: lifecycle registry |
| `RuntimeInner::wasm_guests` (`SharedLoads` slots) | a branch guest's instantiation takes its unit's tally; `DESCRIBE WASM PROCESSOR` reads one unit's tally; the unit's last live guest removes the slot of that exact tally; growth charges update the retained tally's atomics | lifecycle, observer | each live branch guest keeps its unit's tally; the map holds it weakly | no await under a guard; one slot per WASM processor unit with a live guest on the node | retain: lifecycle registry |
| `IngestorQuiesceControl::buffer` (`Mutex<IngestorQuiesceBuffer>`) | locked only after the published decision selects buffering; a drain locks it to take the oldest payload out for delivery and again to end that delivery | per record, only while quiesced or draining what a quiesce retained | one exact unit host and its endpoints; a delivery borrows that unit control until it ends | `MAX SIZE` per instance, counting a payload out for delivery; no guard crosses an await | retain: bounded protocol (retained-payload buffer) |
| `RelayConsumerQueue::batches` (`ConcurrentQueue`) | one push per batch per consumer; one receiver pops | per batch | receiver owns its queue | lock-free, bounded by admitted count | retain: bounded protocol (relay fan-out queue) |
| `RelayConsumerFanout::unit_audiences` (`Mutex<BTreeMap>`) | first audience registration per declared relay unit; reused during execution rebuild and consumer installation; selected-unit drain observation reads transit and dedicated queue counts | lifecycle and drain observation | the relay fan-out caches fixed audience handles; services retain them directly for delivery; fan-out teardown disposes of the registry | no await under the guard; bounded by declared unit identities; no record, batch or state-poll lookup | retain: lifecycle registration and drain observation |
| `DeduplicatorKeyspace::recent_keys` (`ExpiryMap`), `BranchRegistry`, `WasmAckMap` | their one task mutates them through `&mut self` | per record, single owner | branch or task owner | no locks | retain: single owner |

Endpoint `MODE ACK` creates one acknowledgement root per admitted request through the binding's
retained domain/ingestor tracker pair; request dispatch does not acquire either lifecycle registry.
Remote ACK-bearing deliveries use the existing charged delivery-owner rows and their limits. The
declared `MAX` bounds held response waits, not downstream work that outlives an HTTP timeout; that
work retains its existing acknowledgement ownership and registry bounds.

### Relay channel publications

| Publication | Readers and writers | Frequency | Handle, owner and generation | Guard and bound | Disposition |
| --- | --- | --- | --- | --- | --- |
| `RelayChannels::branches` (`ArcSwap` persistent table) | producer binding, exact branch withdrawal | first use and explicit branch invalidation; fresh fanout selection | retained branch allocation; receiver and producer endings are distinct | CAS gives first-use races one winner; withdrawal cancels before removing the exact allocation; persistent changed-key path | retain: immutable publication |
| `RelayBranchChannels::routes` and `BranchRoutes::destinations` | producers select route generation and destination slot | per batch; insertion only on first use or route replacement | owner/consumer publication cancellation parent, branch lifetime and exact slot token | one ordering gate per channel; cancellation bounds gate and transport waits; no per-batch table rebuild | retain: immutable publication and bounded ordering |
| `RoutingGeneration::consumer_withdrawals` (`ArcSwap` persistent table) | a new branch slot binds the destination signal; the forced installer withdraws removed destinations | first destination use in a branch or forced route retirement | one signal shared across branches, owned by a relay unit's routing generation | one entry per configured destination; CAS preserves the winner when binding races withdrawal; each subsequent delivery uses its retained slot | retain: immutable publication and bounded withdrawal |
| `BranchRoutes::subscriptions` | observed gossip snapshot replaces the live advertisement selection | first observed snapshot; stable fanout reads | node incarnation and advertisement version; exact subscription generation | equal advertisements retain slots; changed live set cancels the preceding generation; table bounded to advertised peers | retain: immutable publication |

### Interconnect

| Map | Readers and writers | Frequency | Handle, owner and generation | Guard and bound | Disposition |
| --- | --- | --- | --- | --- | --- |
| `targets` (`ArcSwap` persistent table) | health, gossip and bootstrap publish endpoints; leases read immutable targets, and one bulk stream opening resolves its peer receive claim | per operation | target retains a fixed array of slots for each pool class | one target per peer the application publishes or authenticates, with no count limit; persistent changed-key path | retain: immutable publication |
| `OutboundPool::capabilities` (`ArcSwapOption` of one committed record) | one control-plane reconciler publishes; the already leased relay pool reads | one retained publication read per relay send; no additional shared-map lookup | same target pool, slots, connections and stream-release lifetime | one optional incarnation-bound claim per bounded peer pool | retain: immutable publication |
| `SlotControl::connection` (`ArcSwapOption`) | one claimed slot worker publishes authenticated connections and clears on loss | per lease, connection lifecycle | endpoint/TLS cancellation lifetime and authenticated peer epoch; lease retains exact connection | one current connection per slot; one atomic worker claim; fixed pool scan | retain: immutable publication |
| `connections` | connection registration, exact retirement, statistics and shutdown | lifecycle, observer | cancel-token and allocation identity prevent predecessor teardown from removing its replacement | one connection per slot key; no recurring selection guard | retain: lifecycle registry |
| `peer_connections`, `inbound_pool_connections` | connection open and close | lifecycle | registration paths | the pool layout caps each peer's connections per class; a count and its removal change under one entry | retain: lifecycle registry |
| `RelayPeerProtocol::grants`, `attempts`, `active_channels`, `admissions` | grant, body, cancel, terminal and peer ending use the retained authenticated peer owner | per remote frame or ACK; progress every 100 ms | exact authenticated epoch, channel, sequence and full admission identity; exact record pointer on retirement | one short peer guard then record guard, no await; each collection <= incoming capacity Q; 5 s grant lifetime; idle records bounded at 10 min | retain: bounded peer protocol, Typed Ratchet 05 |
| `RelayPeerProtocol::watermarks` | terminal retirement, grant/status/cancel consultation and a sweep at a tenth of the shortest retention | per remote frame or ACK; steady poll | retained peer owner; channel sequence and typed terminal outcome | every watermark and retired-channel floor reserved in the node's total, a full total holding the next new delivery back; each kept for twice the longest total relay timeout its deliveries captured; never forgotten early to make room | retain: bounded peer protocol, Typed Ratchet 05 |
| `RelayPeerProtocol::outbound_attempts`, `outbound_admissions` | send, status/cancel reconciliation, exact terminal reply, refusal cleanup and peer ending | per remote frame or ACK | retained peer owner; receiver epoch and full registrar identity | at most 2Q of each; idle retention 10 min; exact correlation retires once | retain: bounded peer protocol, Typed Ratchet 05 |
| `RequestState::handlers` (`ArcSwap` of an immutable map) | copy-on-write registration; one load per request | per remote frame, lock-free | fixed at startup | none | retain: bounded protocol (copy-on-write table) |
| `MemberLinks::members` (one `watch` publication of each member's link) | a waiter subscribes once when it starts to follow a member: `Transport::link`, each `PeerRetry::until_answered`, each `PeerRetry::until_delivered` once a send of its envelope has failed, and one subscription for a clock-progress delivery's whole attachment; connection registration and unregistration, slot retirement and target installation, restoration and withdrawal publish the member's link again; target replacement and departed-connection retirement prune it | lifecycle; no request, frame or ACK send reads it, a record acknowledgement, report or outcome envelope subscribes only after its send failed on the way, and a waiter waits on its own receiver | the waiter retains its `watch::Receiver`; an entry lives while its member has a target or a receiver | one entry per member with a target or a waiter; a publication reads the member's slots under the entry's shard guard and never awaits, and wakes waiters only when the link changed | retain: lifecycle publication |
| `JointStreams::entrances` | a typed request whose kind shares one stream per peer finds the stream's entrance, or opens the stream, with one `entry`; the stream's task removes the entrance as the stream ends, stops taking requests or breaks | lifecycle: only the releases and forgets that move a processor's keys in a partition transition use such a kind, once for each step of a key's claim; no record, batch, relay frame or ACK reaches it | a caller keeps the queue and the wakeup of the stream it found; the task alone takes its own entrance away, before its queue closes, so a caller that finds the queue closed looks again | at most one entrance per peer and joint request kind; its guard is held without an await | retain: lifecycle registry |

A consensus data-stream start with an unconfirmed preceding log identity adds one management
prefix request before replication admission. That setup request reads the immutable target and
handler publications through their existing owners. A matching preceding empty probe in the same
input supplies the confirmation directly. Admitted data and later commit updates retain their
duplex handles; prefix verification adds no discovery lookup per batch or acknowledgement and no
concurrent map.

Generator source reads still issue one description per occurrence, but issue a snapshot fetch only
when the selected owner, placement or complete sealed envelope changes. An unchanged generation
therefore avoids the fetch handler's immutable-table load and bulk connection lease. Connection
registries retain their lifecycle-only access. The generator's retained decoded view is one
task-owned optional generation with its admission, released on replacement or task/read ending;
it adds no map or lock and does not change relay-frame or ACK protocol maps.

### Metrics

| Map | Readers and writers | Frequency | Handle, owner and generation | Guard and bound | Disposition |
| --- | --- | --- | --- | --- | --- |
| `MetricSeries::counters`, `histograms` | `entry` when a task or branch resolves its series; relay teardown and snapshot replacement; observers | lifecycle, observer | recorders keep the resolved series | observer iteration holds shard read locks over summaries | retain: lifecycle registry |
| `ConnectorInteractionMetrics::emitters` | one typed target entry at emitter installation; lookup of one target during owner-routed inspection | lifecycle, observer | tasks retain operation/outcome and payload counters, histograms and work gauges; each buffer, prepared store and write owns its gauge contribution; recording and withdrawing a contribution reach no map | target histories remain for the process lifetime; inspection clones handles and releases the shard guard before rendering; an ending owner withdraws only its work, preserving overlapping owners | retain: lifecycle registry |
| `IngestorReadFamilies::scopes` | one typed exact-unit registration, ordered operator inspection and unit withdrawal | lifecycle, observer | read/poll, acknowledgement-settlement and lifecycle loops retain atomic children; raw payload accounting, poll and transport timing reach no map; the transient-failure gauge samples a task-bound projection at scrape time | one scope per registered unit/node/entity kind; observers clone handles before formatting; retirement removes exact-unit children, unregisters the unit's failure collector and leaves siblings | retain: lifecycle registry |
| `EventFamilies::ingestors` | exact-unit registration and operator inspection | lifecycle, observer | connector construction resolves a declared event once; recording keeps the resolved atomic child and reaches no registry | only units declaring events create entries; one child per declared enum identity and unit/node/entity kind; histories remain process-local after unit retirement; observers clone handles and release the shard guard before sampling rates | retain: lifecycle registry |
| `MetricSeries::branch_counters`, `branch_histograms` | `entry` per branch appearance; removed only with a relay | lifecycle, observer | branch recorders keep the series | processor branch series are never removed | retain: lifecycle registry (unbounded growth recorded under follow-up findings) |
| `MetricSeries::branch_references` | reference count per branch create, remove and detach | lifecycle | key rebuilt per event | removed at zero | retain: bounded protocol (per-key reference count) |
| `StateChangeMetrics::nodes` in `src/metrics/state_changes.rs`, a weak cache keyed by domain and graph node | one `entry` per graph node that keeps a changeable state table when a revision is installed; one per node its last holder leaves; a scrape iterates | lifecycle, observer | the installed revision's `StateChangeCounters` retains each node's counters; a finished statement and `DESCRIBE` find them through the domain's installed revision, and counting adds to a retained atomic cell | bounded by the deduplicators and relays of installed revisions; the last holder removes its exact entry, compared by identity; a scrape upgrades the live entries and ends its iteration before it renders any; no branch key is a key or a label | retain: lifecycle registry |
| `HistogramSeries::rolling_histograms` mutex | one lock per recording through a retained handle | per batch | shared by every branch of a node | bounded accumulator, no await | retain: bounded protocol (documented accumulator fence) |
| Prometheus `MetricVec` children (`RwLock<HashMap>`) | resolve client outcome, emitter destination attempts and payload preparation/work, quiesce, source host, subscription and persistent-command refusal children at owner startup; `DESCRIBE INGESTOR` resolves the ingestor's counters it reports | lifecycle, observer | task or node metrics retain children; increments and owner-balanced work updates perform no label resolution | third-party metric registry reached only at registration and describe | retain: lifecycle registry |
| `InterconnectionCollector::sources` | installed once; read per scrape | observer | write-once | read lock per scrape | retain: observer |
| `InferencerStateMetrics` `sessions_in_use` | a branch's bind enters its session once; its end leaves it and the last branch of the session removes the entry; a unit's figures and the session-bytes scrape iterate it | lifecycle (once per bind and end), observer | the branch keeps its session use; the entry is keyed by the address of the session's count, which the entry keeps alive | one entry guard per bind or end; one entry per distinct session the unit's branches run | retain: lifecycle registry |

### Connectors and host maps reached through them

`RuntimeInner::emitter_readiness` is a cold lifecycle registry: one insertion per emitter task,
one identity-checked removal at retirement, and observer lookups for health. Host readiness
callbacks touch only their retained scalar atomic, never the map or a recurring record path.

`emitter_statuses`, `emitter_readiness`, `emitter_confirmation_waits`, `emitter_buffers` and
`pool_waits` are keyed by `DomainNodeUnitRef`, so each instance of an emitter registers its own
entry when its task starts and removes it with its task: one entry per running instance instead of
one per emitter, with the same lifecycle and observer frequencies and no recurring access. Draining
an emitter reads the entries of its local instances.


The connector crates and the connector contract crate own no concurrent map, cache or lock over a
map in product code. Their plan- and task-local maps have one owner. RabbitMQ's one-slot
`ConcurrentQueue` hands one broker stream to the client library per connection: retain: bounded
protocol. The host maps connectors reach through the contract are the runtime maps above:
`pool_waits` is resolved once by Redis, MySQL and Postgres pooled emitters; their pending borrow
publishes through a retained slot. Sources and emitters retain `ingestor_statuses` and
`emitter_statuses`, so success and error reporting do not reach their registries. Kafka offsets
retain their domain lifecycle handle. A Kafka commit
awaiting replicas offers its revision through the offset state it retains and reaches no map.

### Primitive wrappers and application owners

| Map | Frequency | Disposition |
| --- | --- | --- |
| `nervix_primitives::collections::DashMap` | the boundary itself | retain: boundary. The Shuttle adapter models one lock over the whole map, which serializes more than production's per-shard locks and iterates in a deterministic order. |
| `nervix_primitives::collections::ConcurrentQueue` | the boundary itself | retain: boundary |
| `nervix-execution::PoolShared::state` (`Mutex<Workers>` over an ordinary `BTreeMap`) | one insert per admitted consensus job, one selection per worker callback, one keyed removal per queued cancellation; observer snapshots read the active count; interrupted workers take the retained queue before dropping it | retain: bounded protocol keyed by the consensus store's ordered lane and its configured worker count. The same fence orders submission against the last worker becoming idle. No callback, job destruction, notification, charge release or await occurs under it; queued entries are disposed on exact cancellation, selection or interrupted-worker cleanup. Source contracts, Shuttle submit/exit and cancellation checks, and the registered Deloxide management/restore workloads cover the owner. |
| gossip `routes` | per gossip datagram, management plane | retain: bounded protocol (route learning) |
| gossip `outgoing` | `entry` per gossip datagram, management plane | retain: lifecycle registry (idle workers recorded under follow-up findings) |
| `ProducerLinks::links`, `SubscriptionInterests::leases` | producer and subscription open and close | retain: lifecycle registry |
| session service maps, command execution locks, retained backups and restore archives | per command, control plane; 250 ms sweeps | retain: lifecycle registry |
| `StateChangeRuns::askers`, reached through `SessionServiceInner::state_change_runs` | control plane, for `DELETE … STATE` statements other nodes coordinate: one `entry` per request to start, stop or let go of a run, one `get` per question for a run's end, one `remove` when the asking process ends | retain: bounded protocol keyed by the asking process. Each value keeps the runs that process started and has not let go of, by the sequence of their identities, and the highest sequence it settled, so a late or repeated request starts nothing twice. A decision under a guard is synchronous: it registers a run or cancels its token, and the run itself, the wait for its end and the watch for the process's end hold no guard. A statement keeps at most one run per unit here; the first request of a process starts the one task that removes its entry when the interconnect reports the process gone. No record, batch or acknowledgement path reaches it. |
| `ApplicationProgressState::reported` (a watch over an ordinary `BTreeMap` keyed by process incarnation) | control plane: one replacement per progress report the leader holds, at most one report in flight per reporting node and one per phase advance or leadership change; one clone per wake of each waiting revision barrier and per completion-peers request the leader answers | retain: bounded protocol keyed by the reporting incarnation. Each held report replaces the map under the watch's lock, merging the incarnation's phases without moving one back and keeping only the incarnations the leader's availability view holds live besides the reporter, so the map is bounded by the live cluster plus one. No await, report or notification happens under the lock; no record, batch or acknowledgement path reaches it. A production-owner Shuttle check explores reports racing a barrier that registers before it reads. |
| `DomainClockAttachments` published domain index and per-authority attachment watches | control plane: the single clock controller publishes domain slots on authority installation/removal; a request resolves one slot per attachment attempt; each producer retains its slot and observes its own target watch per wake or tick, without another root lookup | retain: bounded protocol keyed by domain, authority fence and receiver incarnation. Each watch retains one attachment per current member or live joiner name, prunes replaced incarnations and departed nonmembers, and ends a replaced lifetime before publishing its successor. Only its own domain producer wakes for an attachment. A producer retains one in-flight progress request and one replaceable pending report per available target; inactive metadata retains neither task nor payload. Authority retirement and terminal teardown end every held slot. No record, batch or acknowledgement path reaches the index or watches; the production-owner Shuttle check covers observation racing attach, replacement and stop. |
| consensus `incoming_snapshots` | per snapshot chunk, consensus bulk traffic | retain: bounded protocol (one transfer per peer) |
| client-core `previews`, `servers`, `submissions` | client-side | retain: client-side |
| client-core `PendingReplies::Open::waiters` (`crates/client-core/src/exchange.rs`) | one registration before sending a request; one keyed removal for its reply or cancellation; ending the exchange drops all remaining entries | retain: client-side protocol registry, one entry per outstanding registered request. Each entry also retains the kind of the request it answers, and a command entry its expected execution reference, with no second map or queue. A reply of another kind or a foreign outcome closes this registry under the same mutex that removes its waiter, retaining the first ending cause. Reader-future finalization, including abortion, closes any remaining entries before ending its exact attachment generation. A restore captures its channel and generation together; an unreadable or semantically invalid reply also ends that exact registry and reader through the exchange lifetime owner, preserving replacements. Codec rejection adds only this terminal disposal path, with no steady-state lookup or map. No blocking guard crosses an await. |
| `FaultInjectionState::executions` | registered once per testing-node startup; queried by explicit execution occupancy, saturation and release controls and harness cleanup. The snapshot receive probe clones its registered executor once per placement and ends that guard before its bounded admission attempts; it owns its exact reservation directly, so release does not read the map. The bulk responsiveness fixture occupies every node, then cleanup reads each retained node once before diagnostics and node stop, including after a failed body; explicit release removes the node from that retained set. Cleanup then iterates every registered node once and releases whatever a scenario still holds there, a CPU semaphore's permits and the memory of every class it holds, so a failed step never leaves permits or charges parked behind a node's shutdown; a release that names a class or semaphore keeps the node's holds of every other one | test-only; entries remain owned by the scenario's injector |
| `FaultInjectionState::application_progress_queries` | Registered once per testing-node startup, a restart replacing its node's entry; each scenario progress query clones the querying node's sender and releases the guard before sending; the entry remains until that world's injector is dropped; absent from product builds | test-only progress query responders in `fault_injection/application_progress.rs` |
| `FaultInjectionState::resource_reconciliation_passes` | A testing resource owner increments its node's scalar before each pass; explicit scenario observations read it to verify that an idle owner stopped checking. An entry lasts for that scenario's injector and is absent from product builds. No guard crosses a wait. | test-only resource-owner observation in `fault_injection.rs` |
| `FaultInjectionState::resource_fetch_attempts` | The testing archive receiver increments its node's scalar at each fetch attempt; explicit scenario assertions compare failed-copy retries with healthy copies. The scalar lasts for the injector's scenario and is absent from product builds. No guard crosses a wait. | test-only archive-fetch observation in `fault_injection.rs` |
| `FaultInjectionState::resource_fetch_failures` | The testing resource owner increments a node's scalar after a fetch has failed. A whole-node simulation waits for that fact before restoring its partition, so a later ready copy proves recovery from an actual failed transfer. An entry lasts for that injector and is absent from product builds. No guard crosses a wait. | test-only fetch outcome observation in `fault_injection.rs` |
| `FaultInjectionState::blocked_resource_fetches` | A scenario arms a node's fetch refusal and removes it after observing repeated failures and unchanged committed status. The resource owner reads it once per fetch; the entry lasts only until the scenario removes it or drops the injector. No guard crosses a wait. | test-only persistent fetch fault in `fault_injection.rs` |
| `FaultInjectionState::emitter_faults` | explicit scenario arming/release; existing fail/stall checks at flush and one check per nonempty record-answer boundary for an armed unknown-record answer. That one-shot entry is removed when delivered; fail/stall entries last until explicit release or the world's injector drop | test-only emitter mode control in `fault_injection/emitter_mode.rs`; ordinary builds use a no-op answer hook and hold no map |
| `FaultInjectionState::processor_forward_faults` | Armed for one exact domain, processor and relay by the public acknowledgement scenario; a testing build reads that key once per processor output forward and marks its first refusal fired, releasing the map guard before the dispatch continues. The scenario observes the fired state; the entry remains until that world's injector drops it. Ordinary builds have no lookup or map. | test-only processor route refusal in `fault_injection/processor_forward.rs` |
| `FaultInjectionState::relayed_voter_gossip` | Armed after cluster stop; direct-link controls and digest heartbeat freezing read receiver-scoped entries; the observer clones its reconciliation gate once, and the fixture releases it once after establishing that node's leadership; the first scheduling barrier reads the entry, and release removes it after that pass completes | test-only relayed gossip fault in `fault_injection/restarted_voter.rs` |
| `FaultInjectionState::guest_save_interruptions` | Armed by a guest-save backup scenario and consumed once as that entity's owner starts its selected section; never reached during ordinary product execution | test-only capture fault control |
| `FaultInjectionState::domain_clock_authority_proposal_rejections` | Armed by a clock takeover scenario or unit test and consumed once as that node, as leader, proposes an authority reconciliation; never reached during ordinary product execution | test-only clock fault control |
| `FaultInjectionState::refused_clock_attachments` | Armed for each scenario node before the host restores its session relay; a testing build consumes the node's entry once at the cold ordered clock-attachment boundary, releasing the guard before answering. The host's teardown action clears unused node entries even after a failed assertion; the world's injector drop disposes the map. Absent from ordinary builds and recurring data-plane paths. | test-only clock restoration refusal in `fault_injection/clock_attachment.rs` |
| `FaultInjectionState::command_pauses` | A testing build checks a node-scoped one-shot subscription-opening reply pause after opening the subscription and before announcing its schema; the guard is released before waiting, a later session proceeds past an already-claimed pause, and ordinary scenario cleanup releases it. Client inspection in a testing build clones a domain first-poll observation once per storage job, releases its guard before polling, and publishes after the first unchanged poll. Scenario-controlled one-shot boundaries include standalone transaction lookup, preflight and failed commit interpretation, and a domain resume proposal and its refusal on a selected node; the forced-recovery startup fixture also records a missing destination schedule and releases that node's held initial installation. Transaction reconciliation in a testing build checks a node/domain cleanup pause for each retained finished transaction before its removal sweep; arming every node preserves the public expiry observations across leadership transfer, and release permits ordinary cleanup. Command reconciliation in a testing build snapshots its node's deferred execution references once after reading each pass's applying executions, releasing every map guard before execution proceeds. An owned set skips only those references on that pass; other executions, caller retries and other nodes remain free to execute. Explicit release or cleanup removes holds for later passes. Application-revision handlers clone a node's response pause after sampling each reply, and application progress reporters clone a node's report pause before each report they send; these repeatable controls remain until explicit release and cleanup, including when a request is cancelled. Resource reconciliation checks a node-scoped source-discovery control only after finding a usable replication source for an absent or unusable local copy; the control observes and hides that source view until explicit release removes it. Testing standalone commit failures read their node/domain boundary once before classifying the attempt report. Testing explicit COMMIT failures read their exact node/transaction boundary once after execution releases its lock and before classifying the report. State-transfer controls hold a node's next transfer of a graph node's state from another node after its first chunk is stored; a testing build reads the receiving node's boundary once per transfer, and they reuse this one-shot owner. Processor-flush controls hold the actual runtime completion and release it through this same bounded one-shot owner. Processor-claim controls hold one domain entity after release and before installation, and after installation and before forget; they reuse this one-shot owner and ordinary scenario cleanup. A partition-takeover control holds every takeover by one entity's units before it asks another unit for a moved key; a testing build reads it once per takeover pass of a parametrizer partition and once per claimed materialized row, and it stays until its scenario releases it. Materialized-row controls hold one relay's holding unit before it encodes the row a claim asks it to release, its claiming unit before it decodes the row it was handed, and its checkpoint writer before it seals rows that changed; a testing build reads each boundary once per release, claim or checkpoint of changed rows, and they reuse this one-shot owner and ordinary scenario cleanup. State-change controls hold one unit's next page of a statement's change before the page takes the unit's turn; a testing build reads the boundary once per page of at most 1,024 branches, and the claimed pause, which also records that the page left it, stays until the scenario arms the unit again or scenario cleanup. Each shard guard ends after cloning the pause, before its watch wait, and the resumed coordinator removes the one-shot point after release. Scenario cleanup releases and clears the retained observations. A testing build's domain rebuild looks its domain's teardown pause up once, after it took the domain's execution out of the node and before it stops that execution, and releases the guard before waiting; an unarmed lookup finds nothing, and a rebuild whose caller dropped it while held leaves the claimed pause for scenario cleanup. A node's background reconciliation claims its node's reconciliation hold at most once per attempt, only after the hold's committed domain is stopped, and removes it when the scenario releases it. | test-only command and startup fault control |
| `FaultInjectionState::backup_cut_gates` | Armed by a backup scenario before its cut; every backup cut of a domain reads its lease, committed-pause, drain or capture gate once as it reaches that boundary, and in a testing build every node's wait for the cluster to ready a runtime revision reads the pause-application gate of each domain that revision pauses once; each waits on the gate's own watch channel, and a step reads the gate to time, observe or release it. A testing build also reads two node-scoped gates once per capture of one owner, at its start and at its end, which a scenario arms to order the captures of two owners. A gate stays for later cuts of a backup that runs again under its execution reference. The after hook releases every gate before clearing the map, including after a failed step; already borrowed gates observe release and later cuts find no hold. Final disposal is that world's injector drop; absent from product builds | test-only backup cut gate in `fault_injection/backup_cut.rs` |
| `FaultInjectionState::refused_model_publications` | Armed by a pause recovery scenario or owner test; a testing build's coordinator looks its domain up before each transaction model step publication and each domain pause release, delivers the publication refusal and then the release refusal once each, the latter also arming the domain's one-shot drain timeout when the scenario asked for it, and the entry stays marked delivered for the scenario's assertion; absent from product builds | test-only model publication fault control |
| `FaultInjectionState::partition_observation` (`PartitionObservationFaults::refused_commits`) | Armed by a topology publication scenario for one domain and removed when the scenario has the leader accept commits again; a testing build's leader looks its domain up once in each try to publish a partition topology, behind the try's gates; absent from product builds | test-only topology publication fault control |
| `FaultInjectionState::partition_observation` (`PartitionObservationFaults::reported_partitions`) | Armed by a simulation without a broker for each source of one domain and kept for its run; a testing build's leader looks a source up once in each look at its topics; absent from product builds | test-only topology observation control |
| `FaultInjectionState::refused_interest_visibility` | Armed by a subscription refusal scenario for one node; a testing build's subscription interest visibility handler looks that node up once before it answers each check, delivers the refusal once, and the entry stays marked delivered for the scenario's assertion; absent from product builds | test-only subscription interest fault control |
| `FaultInjectionState::link_breaks` (`LinkBreaks::breaks`) | Armed by a link-break scenario for one receiver and request kind, for one request or several in a row; a testing build's clock-progress delivery, subscription interest check, record acknowledgement and application progress report look their receiver and request kind up once before each send, and a transfer of a graph node's state from another node looks its holder up once, after it stored its first chunk. Each takes one armed break and records when its link broke, and the scenario reads the entry to prove that the links broke. Entries stay until that world's injector is dropped; absent from product builds | test-only interconnect link breaks in `fault_injection/link_breaks.rs` |
| `FaultInjectionState::refused_subscription_openings` | Armed by a subscription restoration scenario for every node; a testing build's session removes its node's entry once before it opens each subscription, refusing that one opening as unavailable. A host suite's fault-fixture teardown explicitly removes unused entries on every node through its confirmed cleanup action, including after a failed test. Other unused entries stay until that world's injector is dropped; absent from product builds | test-only subscription opening refusal in `fault_injection/subscription_opening.rs` |
| `FaultInjectionState::withheld_request_progress` | Armed by a scenario for one node before a client's bounded wait on that node and restored by the same scenario once that wait ended; a testing build's session progress task reads its node's entry once per due report round, a cold per-interval read off every data-plane path, releasing the guard before sending anything. Unrestored entries stay until that world's injector is dropped; absent from product builds | test-only progress report silencing in `fault_injection/request_progress.rs` |
| `FaultInjectionState::handoff_engagement_transport_failures` | Armed by a drain scenario; a testing build's coordinator looks its domain up before each remote ownership-handoff gate engagement request and delivers the failure once, and the entry stays marked delivered for the scenario's assertion; absent from product builds | test-only handoff transport fault control |
| `FaultInjectionState::lost_handoff_gate_engagements` | Armed by a drain scenario for one coordinator-to-node link; a testing build's coordinator looks that link up before each attempt to send it an ownership-handoff gate engagement request, loses and counts every such request, and the count stays for the scenario's assertion; absent from product builds | test-only handoff link fault control |
| `FaultInjectionState::owner_relay_fanout_delays` | Armed by the slow busy relay scenario; a testing build's relay owner looks its domain up before every batch it fans out and waits the armed delay; absent from product builds | test-only relay delivery fault control |
| `FaultInjectionState::owner_relay_partition_fanout_pauses` | Armed by the relay partition capacity scenario for one partition of one relay; a testing build's owner of a partition unit looks its domain, relay and partition up before every batch it fans out, claims the pause once and waits for the scenario's release outside the map guard; the entry stays for the scenario's observations until that world's injector is dropped; a whole relay's owner never reads it; absent from product builds | test-only relay partition delivery fault control |
| `FaultInjectionState::delayed_materialized_dependency_reads` | Armed by the slow parked-wait backup scenario for one junction; a testing build's relay processor looks itself up before every read of its materialized dependencies, including each re-evaluation of a message it parked on `REQUIRED WAIT`, and waits the armed delay; it remains until that world's injector is dropped; absent from product builds | test-only materialized dependency read fault control |
| `FaultInjectionState::materialized_snapshot_fetch_holds` | Armed by the relocated-generator bulk contention scenario for one node; a testing build's materialized snapshot fetch on that node looks the node up once per fetch, after its first chunk arrived and before it stages that chunk, and the first such fetch waits there; that node's restore checkpoint maintenance looks the node up once per sweep, after the sweep has reclaimed staging, and releases a reached hold; the resumed hold remains until that world's injector is dropped; absent from product builds | test-only materialized snapshot fetch hold in `fault_injection/materialized_fetch_hold.rs` |
| `FaultInjectionState::ingestor_holds` | Armed by an HTTP polling scenario for one ingestor before or while it runs, and marked released by the same scenario; in a testing build the paced ingestor loop looks its ingestor up once per loop turn, before it prepares a poll, releasing the guard before it engages or releases the entity hold on its quiesce control, and removes a released entry when it hands out the release; unreleased entries remain until that world's injector is dropped; absent from product builds | test-only ingestor entity hold in `fault_injection/ingestor_quiesce_hold.rs` |
| `FaultInjectionState::ingestor_intake_pauses` | Armed by a stop, alteration or drain scenario for one ingestor; in a testing build that ingestor's host looks it up once per intake of what its loop read, before it counts the input or reads the quiesce decision, releases the guard, claims the pause once and waits for the scenario's release, then removes the entry; an entry nothing claims remains until that world's injector is dropped; absent from product builds | test-only ingestor intake pause in `fault_injection/ingestor_intake_pause.rs` |
| `FaultInjectionState::wasm_state_page_faults` | Armed by a WASM state inspection scenario or owner test for one processor and replaced by a later arming; in a testing build the owner of a WASM state page looks its processor up once each time it checks whether the page's reply fits, copying the overflow and releasing the guard before judging the reply; the entry remains until that world's injector is dropped; absent from product builds | test-only page reply overflow in `fault_injection/wasm_state_page_reply.rs` |
| `FaultInjectionState::wasm_reset_publication_authority_losses` | Armed for one scenario domain; looked up once before a generation publication and by explicit harness observations; its bounded remaining/delivered counts remain until that world's injector is dropped; absent from product builds | test-only WASM publication fault control |
| `FaultInjectionState::failed_wasm_reset_publications` | Armed before ordinary graph publications; only reset generation publication reads it, and delivery is recorded after unpublished preparation is aborted; it stays enabled through uncertain outcome recording, then is explicitly cleared before exact replay; observations distinguish pending/delivered from disabled; disposed on clear or that world's injector drop and absent from product builds | test-only scoped WASM publication failure in `fault_injection/wasm_reset_publication.rs` |
| `FaultInjectionState::failed_wasm_reset_readiness_publications` | Armed by a WASM reset scenario for one domain before its reset; in a testing build the reset's coordinator removes the domain's entry once, after it activated the committed generation and before it publishes the reset as ready, so the same reset asked for again becomes ready; absent from product builds | test-only scoped WASM publication failure in `fault_injection/wasm_reset_publication.rs` |
| `FaultInjectionState::refused_runtime_installations`, accessed by `src/fault_injection/runtime_installation.rs` | Armed by a scenario before a node restarts; one lookup/decrement per admitted installation attempt, with delivered state retained for the scenario assertion; disposed with that world's injector; absent from product builds | test-only bounded construction refusal, outside record/batch paths |
| `FaultInjectionState::background_reconciliation_holds`, accessed by `src/fault_injection/runtime_installation.rs` | Armed by a scenario for one node before it stops a domain; that node's background reconciliation looks its node up once before each attempt, a cold per-attempt read off every data-plane path, and releases the guard before it reads the committed domain or waits; the entry is removed once the scenario released the hold it reached, and an unreached entry stays until that world's injector is dropped; absent from product builds | test-only background reconciliation hold, outside record/batch paths |
| `FaultInjectionState::failed_restore_state_publications` | Armed before a restore for one restored domain; a testing build's state owner looks the domain up once after each durable publication of that domain's restored state and records the delivery there; it stays enabled through uncertain outcome recording and a resumed restore, then is explicitly cleared; observations distinguish pending/delivered from disabled; disposed on clear or that world's injector drop and absent from product builds | test-only scoped restore publication failure in `fault_injection/restore_publication.rs` |
| `FaultInjectionState::failed_restore_checkpoint_stagings` | Armed before a restore for one restored domain and one checkpoint kind; a testing build's state owner looks the domain and kind up once before it stages each WASM, materialized, deduplicator or window checkpoint of that domain's restored state, and records the delivery there; it stays enabled through uncertain outcome recording and a resumed restore, then is explicitly cleared; observations distinguish pending/delivered from disabled; disposed on clear or that world's injector drop and absent from product builds | test-only scoped restore checkpoint staging failure in `fault_injection/restore_staging.rs` |
| `FaultInjectionState::forced_entity_drain_timeouts` | Armed for one scenario domain; a testing build's coordinator checks the domain once per entity drain status round and, only while a timeout is armed or claimed there, reads the domain's mutation owner and claims, refuses with or ends the entry: the first observation binds it to that drain of the owning durable execution, later observations of the same drain by that execution are refused, and the entry is removed once another execution or none owns the domain, or after one refusal no execution owned; disposed then or on that world's injector drop and absent from product builds | test-only entity drain timeout control in `fault_injection/entity_drain.rs` |
| `FaultInjectionState::live_view_gaps` | Opened by a scenario for one observing node and one missing node; in a testing build every look of that observer's acknowledgement watchers at a registrar reads the exact pair once, every 100 milliseconds per held acknowledgement, and advances an open gap from opening to open to read or observes its captured incarnation throughout a restart; the scenario removes the entry when it closes the gap, and that world's injector drop disposes any left; absent from product builds | test-only live view gap in `fault_injection/live_view_gap.rs` |
| `FaultInjectionState::remote_acknowledgement_holds`, accessed by `src/fault_injection/remote_acknowledgement_hold.rs` | Armed by a stop scenario for one resolving node, one registering node and one step of the way back; a testing build reads both of a pair's keys once before it sends a record's final acknowledgement, and one key once before it applies a final acknowledgement envelope, cloning the hold and releasing the guard before it waits for the scenario. An entry stays, released, until that world's injector is dropped; absent from product builds | test-only acknowledgement delivery fault control |
| `FaultInjectionState::replica_acknowledgement_holds`, accessed by `src/fault_injection/replica_acknowledgement_hold.rs` | Armed by a replication scenario or owner test for one replica and the owner of the state it copies; a testing build reads their link once each time the replica sends an acknowledgement and once more when one ends undelivered, cloning the hold and releasing the guard before it waits for the scenario. An entry stays, released, until that world's injector is dropped; absent from product builds | test-only replica acknowledgement delivery fault control |
| `FaultInjectionState::replica_copy_delays`, accessed by `src/fault_injection/replica_copy_delays.rs` | Armed by a replication scenario for one replica, one kind of state and one of the two requests with which a replica copies a state; in a testing build the node that is asked reads one key once as each such request arrives, copies the delay out and releases the guard before it waits. An entry stays until that world's injector is dropped; absent from product builds | test-only replica request delay fault control |
| `FaultInjectionState::refused_resource_publications` | Armed for one node before an upload; a testing build checks the entry before each installing upload's version publication and when reconciliation takes an applying upload up. The refusal's watch holds the original reply until recovery takes it up; explicit scenario observations read that retained state. The entry remains until that world's injector is dropped; absent from product builds | test-only resource publication refusal in `fault_injection/resource_publication.rs` |
| `FaultInjectionState::lost_resource_upload_replies` | Armed for one node before an upload; a testing build's gRPC upload transport looks the node up once per upload call whose reply reports that it installed a version, after the installation completed, and records the delivery there; explicit scenario observations read that retained state. The entry remains until that world's injector is dropped; absent from product builds | test-only installed upload reply loss in `fault_injection/resource_upload_reply.rs` |
| `FaultInjectionState::refused_resource_upload_starts` | Armed for one node before an upload; a testing build looks the node up once per upload installation that reaches its upload start, before the start is proposed, and records the delivery there; explicit scenario observations read that retained state. The entry remains until that world's injector is dropped; absent from product builds | test-only resource upload start refusal in `fault_injection/resource_upload_start.rs` |
| `FaultInjectionState::command_reply_scripts` | Armed for one domain and exact query; testing session commands read that domain once after execution and either substitute three bounded uncertainty causes, retaining at most four execution references, or answer once with another execution's failure or with a listing of the domain, a reply of another kind, each retaining at most two. Scenario observations read those references; arming the domain again replaces its script, and the world's injector drop disposes the entry. Absent from ordinary builds | test-only command reply script in `fault_injection/command_reply.rs` |
| `FaultInjectionState::observed_emitter_opens` | Armed only for explicit scenario emitter names; the cold emitter composition boundary increments an existing scalar entry before opening its connector, releasing the guard before awaiting. Explicit harness observations read it. No recurring publication, acknowledgement or retry scheduling reads it. Entries end with the scenario injector; absent from ordinary builds. | test-only construction observation in `fault_injection/emitter_lifecycle.rs` |
| Other `src/fault_injection.rs` maps, consensus `append_stream_counts`, the test DNS authority | Test-only. The consensus probe separately counts caller-gated replication attempts (including initial management probes), actual data-setup attempts and successful data opens for explicit harness observations; ended caller input counts none. Promotion-interruption arming clones each current node's probe once; explicit witness observations read those retained controls outside product execution. The delayed-heartbeat scenario reaches the existing `consensus_probes` map once to arm each follower and during its bounded condition poll to read each follower's atomic request count; no product heartbeat reads that map. A failed-append fixture clones its consensus probe once when arming and once per explicit failure observation, releasing the registry guard before awaiting; submissions retain their scoped control and reach no map. All such entries end with the scenario's fault injector. | test-only |
| `OrphanedDomainPauses::pauses` | Armed for one domain; a testing model command checks it after acquiring its mutation lease and before preflight, claims it once and records delivery only after the pause proposal is confirmed. Every map guard ends before the consensus wait. A refused proposal rearms the entry; the scenario observes delivery after the reply, and the world's injector drop disposes it. Absent from ordinary builds and recurring data-plane paths | test-only command admission fault in `fault_injection/orphaned_domain_pause.rs` |

A leader's transaction reconciliation takes one replicated snapshot for cleanup eligibility in
addition to the transaction-list snapshot. `StoreInner::state` releases its read guard after the
snapshot clone and before the pure eligibility decision. Replicated removal rechecks the same
references when it applies. The pass reaches `transaction_bindings` only to remove the binding of
a transaction it expires, a control-plane write. It no longer sweeps finished transactions: a
finished transaction's binding stays with the session that holds it until that session's next
request for the transaction is answered from the recorded outcome and releases it, a COMMIT or
REVERT finds its tombstone removed and releases it, that session attaches the transaction and finds
it finished or unknown and releases it, the session closes, or leadership changes. An attach
whose own touch finds the transaction finished, as when an overdue transaction expires at attach,
removes the binding too. Binding removal compares the bound session atomically with removal, so an
earlier session cannot withdraw a later session's takeover. A session holds at most one binding,
so the map stays bounded by live sessions. Retaining a tombstone does not retain a session binding.

### Rust client attachment recovery

Client I/O 03 extends the client registries below. These are client-side lifecycle maps, outside
the server's recurring data-plane paths. Producer submission and consumer delivery retain their
attachment directly; neither discovers it through a desired-handle map. Registry guards are
released before notifications, handle transitions or network awaits. A reconnect takes a snapshot
of live handles under the guard and restores that snapshot after releasing it.

| Map | Frequency and key | Disposition and disposal |
| --- | --- | --- |
| `ProducerRegistryState::producers` (`crates/client-core/src/producer.rs`) | client-side: open reply registration, admission-change event lookup, attachment close/end and exchange loss; keyed by exchange generation and `ProducerId` | retain: client-side lifecycle registry. Each entry retains its exchange generation so reused attachment IDs cannot alias it. Close, endpoint end and loss of that exchange remove its entries. |
| `ProducerRegistryState::current` (`crates/client-core/src/producer.rs`) | client-side: attachment binding, endpoint end, close and exchange loss; keyed by exchange generation and `ProducerId` | retain: client-side lifecycle registry. Weak application handles connect a wire attachment to its desired owner; unbinding, close, endpoint end and exchange loss remove the attachment entry. |
| `ProducerRegistryState::desired` (`crates/client-core/src/producer.rs`) | client-side: open/bind, close/drop and reconnect snapshot; keyed by application-handle address | retain: client-side lifecycle registry. Entries are weak and scale with application-retained handles. Close/drop removes the desired entry; reconnect and exchange-loss snapshots also prune expired weak entries. |
| `DesiredConsumers::desired` (`crates/client-core/src/consumer.rs`) | client-side: open, close/drop and reconnect or exchange-loss snapshot; keyed by application-handle address | retain: client-side lifecycle registry. Entries are weak and scale with application-retained handles. Close/drop unregisters the handle, and snapshots prune expired weak entries. Delivery and ACK use the retained original attachment. |

The maps do not retain payloads, delivery attempts or server reservations. Wire attachment entries
are limited by the server's granted attachments; desired entries have the lifetime of application
handles. Per-handle lifecycle owners fence restoration against close and another exchange loss;
see [Rust client attachment recovery](../docs/src/data-plane-concurrency.md#rust-client-attachment-recovery).
Reader-future finalization ends its exact generation even when aborted. Its cleanup reaches these
registries once and cannot remove the attachments of a replacement generation.

## Follow-up findings outside the hot paths

These maps are not reached on a recurring data-plane path, so they have no repair delivery in this
epic, but tracing them found defects:

- Processor branch metric series in `branch_counters` and `branch_histograms` are never removed
  when their branch is evicted or expires, and global series of dropped graph nodes stay until
  their relay is removed.
- `transaction_executions` and `resource_replication_executions` in
  the session service keep entries after failed or completed work.
- The gossip `outgoing` map keeps one idle worker per address forever.
- `relay_boundary_fanouts` is never removed with its domain.
- The Shuttle `DashMap` adapter documentation claims it observes every shard acquisition; it models
  one lock over the whole map.

### Backup and restore cold paths

| Owner and map | Access and lifecycle | Classification |
| --- | --- | --- |
| `ResourceUploadExecutions::entries`, reached through `SessionServiceInner::resource_upload_executions` | One entry operation registers each installing, importing, recovering or waiting attempt; one releases it on completion, cancellation or any return. A busy recovery probe uses one entry lookup and creates no lease; a successful probe registers under that entry guard. The async guard ends before release, and the final attempt removes its entry under the same guard as admission. The map holds only active or waiting keys, independently of durable outcomes. | cold control-plane upload and restore ownership; no record, batch or acknowledgement lookup |
| `RuntimeInner::state_identities` | Backup capture reads current scheduled identities before decoding retained checkpoints. Restore clears domain state handles only after complete publication under the consensus authority guard. | observer and stopped-domain lifecycle |
| `CoordinatedCaptures::kept`, reached through `SessionServiceInner::coordinated_captures` | One entry for each backup coordination that promised itself staging room or captured a domain's share here: the promise, and the shares by domain. A room request, a capture and a release change it once each; an inventory and each section fetch read it once. It empties when the coordinator releases the coordination, when the run of that coordinator ends or, at the latest, when the backup command's retry validity ends; a released coordination stays as an empty mark until no request it gave up on still runs. A shard guard covers one lookup or change and no await. | cold control-plane backup transfer; bounded by the backups in progress |
| `RestoredUploads::in_progress` (a map behind one mutex, not a concurrent map) | At most one restored checkpoint's upload for each domain a restore installs. Each step of an upload takes it out and puts it back; a finish, a publication, a sweep or the end of the coordinator's run ends it. The guard covers one lookup, take, return or removal and no database call or await. | cold control-plane transfer; bounded by the domains being restored |
| Test command pauses and failed restore checkpoints | Armed by a scenario and consumed at restore publication or staging, the route polling boundary, and handoff force-flush publication. | test-only fault observation |

## Task dependency qualification

`just bench-task-handles` measures the retained owners and their allocations.
The [measurement report](https://app.clickup.com/t/86bc9v74y) records the host, operation timings,
allocation samples and limits. Status and freeze transition sequences use the registered
`task-status-transitions` and `entity-freeze-transitions` Bolero properties. The
production freeze release, status observer and force-flush generation checks run through the
Shuttle inventory. The idle/claimed force-flush regression counts coordinator acquisitions and
requires zero for repeated idle polls. Pool regressions cover ready, pending, completed, cancelled
and replaced emitter lifetimes. Public slow-domain force-flush coverage interleaves alpha and beta
branches on one and three nodes; DESCRIBE, handoff and connector suites qualify their public
outcomes. External smoke and soak integration belongs to Typed Ratchet 10.

## Endpoint intake publication evidence

Configured definitions and the seats of their ingestors are published through
`EndpointIntakeRoutes`. HTTP resolves a borrowed host/path once; an established WebSocket keeps its
route, the seats on it and its signaling protocol, including signaling data intake. Each seat
publishes who takes its ingestor's requests, so a retained route follows the ingestor from one
source to the next, and a vacated seat fences admission through it. A lease already admitted may
finish; closing a preceding source gives up only the seats that exact source has. Intakes need not
implement `Clone`. An installed revision publishes the definitions of every domain in one
replacement. A hostname that waits for its next owner keeps its routes in that replacement and
changes whole in one more.

`endpoint_requests_reuse_bound_routes` dispatches real JSON requests and observes the prepared
output-route reference count during header capture, requiring it to stay steady across requests.
The registered `endpoint-route-table` Bolero target exercises whole revisions with held hostnames,
switches, bind, unbind, hand-over, the end of an ingestor, domain withdrawal and clear against an
independent visible-route, seat and retained-lifetime reference. Unit regressions cover shared
intake allocations, other-domain preservation, exact unbind identity, teardown and retained
signaling allocation.

The production owner uses the existing opaque `ArcSwap` boundary, and its changes take turns on one
thread-blocking lock no request takes. Shuttle checks whole-revision publication, a held hostname's
switch against requests, open connections, a hand-over and the end of the next owner's source,
concurrent replacement and unbind with a retained request, a hand-over and a rebuild with a retained
connection, and teardown with a retained table. Loom does not model those publication internals.
Listener and network contracts remain with their existing owners.

[Typed Ratchet 12](https://app.clickup.com/t/86bc9v76a) retains the validation counts, coverage,
sanitizer-build limitations and same-host routing measurements. `just bench-endpoint-routing`
measures request resolution and retained intake admission separately; neither workload measures
codec work or end-to-end relay throughput.

## Restore generation installation

The restore failure-control maps are `failed_restore_checkpoint_stagings`, keyed by domain and
checkpoint kind and holding a guest, materialized or branch-state staging failure, and
`failed_restore_state_publications`, keyed by domain and holding a durable-publication failure.
Each failure stays armed until cleared. The first is reached once before each guest,
materialized, deduplicator or window checkpoint is staged and the second once after each durable
generation publication, as test-only lifecycle control. Neither is reached from record or
acknowledgement execution. The receiver upload map retains its
existing per-transfer lifetime and cadence; finalization moves the sealed file into the admitted storage job
and keeps its disk-quota owner there. Successful generation publication clears runtime state maps
under the same applied authority guard after durable pointer publication and bounded storage
cleanup. Checkpoint reads and writes add no concurrent map lookup.

## Initial live parameter discovery

The command-pause fault map also gates one initial live-parameter discovery lookup per node
launch, after public listeners start. The observer borrows that one testing control once;
release permits the ordinary live-policy lookup to finish. This is a startup control, absent
from product builds and never reached from record or acknowledgement execution.

## Failed authentication names

`AuthenticationPacing::names` owns an access-ordered `ExpiryMap` under an async mutex, scoped to
one node's session service. Credential-call admission checks the selected name, a judged refusal
records its quota, and a success removes that name. Each operation may reclaim one oldest full
bucket; a new name enters only after a judged refusal. The largest burst-recovery working set and
live attempts bound retained state, and active debt is never evicted for another name.

All accesses are control-plane call admission. Guards end before password work and quota sleeps.
The expiry map renews existing entries without replacing their key or value allocations, and
indexed removal hashes its query once. An admitted attempt shares its bucket's immutable key;
pointer identity distinguishes its receipt from a bucket recreated after success or full recovery.
The receipt pins only that key allocation and relies on no reference-count ordering. Node teardown
owns final disposal. No record, batch or
acknowledgement path reaches this state; the async mutex is untracked by Deloxide.

The node-capability rolling scenarios arm `FaultInjection::relay_before_grant_pauses` for one domain. The test-only probe records at most 32 accepted relay-piece observations under one short mutex. These lookups and the pause are compiled out of ordinary builds; neither carries product state.

Stateful inferencer checkpoints retain their exact `ReplicatedInferencerState` in the existing immutable state-replication route index. Cold branch creation resolves that index once; a page of a state read looks one branch at a time up in the current immutable index, by the branch's placement, and keeps the native generation it finds by pointer. Admission retains the carrier and publishes native generations by pointer. No concurrent map is added. Assignment identity includes the typed model fingerprint; stale-schema/model purge and entity/domain teardown retire these routes. TTL/capacity eviction persists its empty final generation before retiring its exact unit and branch route.

The copies of the rows a reorderer holds keep their `ReplicatedReordererState` in the same immutable
route index, resolved once when a branch is created, and no concurrent map is added. A batch reaches
none of it: the branch marks its generation changed and publishes it when its snapshot task asks.
The branches of a reorderer unit that wait for their partition's list after a restore live in the
unit's own branch registry, which its supervisor task alone holds, and each waits on a signal of its
own. Assignment identity includes the fingerprint of the input schema and the order key; the purge
of a stale fingerprint, the end of a branch and entity or domain teardown retire these routes as
they do an inferencer's.

Session subscription usage/overflow maps keep the same event-queue owner and access frequency.
A generation installs byte allowances from its authenticated peer announcement and the client's
configured retained-frame and full-subscription counts under the existing queue lock. Defaults
remain one frame per subscription and four full subscriptions. Unrepresentable arithmetic
refuses the new opening before taking the lock or replacing its generation. A stale generation is
rejected before any queue or usage access; close and replacement clear the same retained maps.
Producer link registry ownership is unchanged; first-answer publication uses its bounded channel
and adds no concurrent map or recurring configuration lookup.
