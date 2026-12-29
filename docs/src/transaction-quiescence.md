# Transaction Quiescence And Impact Inspection

*Plexus, the Nervix graph definition language.*

Nervix plans the effect of a transaction before it changes the running graph. One typed impact
report explains what each accepted operation contributes, what each atomic execution step requires,
and what the transaction requires as a whole. The same report follows the transaction through
commit, application, failure, and retained inspection. A planned pause and a pause actually engaged
are separate facts.

This chapter owns impact planning, scoped quiescence, actual engagement reporting, inspection, and
retention. [Control Plane](./control-plane.md#replicated-plexus-transactions) owns the broader
transaction lifecycle and registry mutation rules; [Command Completion](./command-completion.md#transactions)
owns when a command is usable and acknowledged. [Domain Clock](./domain-clock.md),
[Cluster Interconnect](./interconnect.md), [Consensus Storage And Replication](./consensus-storage-and-replication.md),
and [Shutdown And Recovery](./shutdown.md) own their respective time, transport, durability, and
process recovery boundaries.

## From Accepted Operations To Execution Steps

`BEGIN` opens one transaction for an existing selected domain. Every queued statement must belong
to that domain. A successful append receives a stable, one-based operation number in written order
and advances the accepted position. Transaction controls, inspection, and rejected admission consume
no number. An exact retry of an admitted append returns its original number and identified preview;
it does not append again or extend transaction activity. The original source is retained for
display, while execution uses the structured statement.

The planner and executor partition that ordered sequence the same way:

| Content | Execution boundary |
| --- | --- |
| Consecutive model `CREATE`, supported `ALTER`, `DROP`, `SET LABELS`, and `REBIND RESOURCE` operations | One atomic model run. Its statements are applied in written order to the candidate Models, and its one graph is built from what the whole run leaves. |
| `CREATE RESOURCE`, a resource's label edit, or `RESET WASM PROCESSOR ... STATE` | One step each; each ends a preceding model run. |

`START` and `STOP` are never transaction content. They switch the domain's processing on and off
and change none of its configuration, so queuing one is refused when it is queued, naming the
statement, and the transaction keeps what it already holds. They run on their own, after
`COMMIT`, and a transaction plans every step against the domain's committed lifecycle state:
running, paused or stopped as the domain record says when the step is planned. A
[`SYNC`](./domains-and-time.md#saving-a-domain-on-request), which changes nothing, is refused the
same way.

A model run's configuration and schedule are published in one authoritative step. Its *base-to-final*
diff determines the effective impact: an intermediate change can be cancelled, a drop followed by
recreation can change the schema or wiring, and several individually valid operations can jointly
require a wider pause.

Nervix applies every statement in a model run to the candidate Models in written order. Checks on
the Models a statement addresses happen as it runs, including duplicate names, missing targets,
and supported alterations. This is also how a `DROP` followed by a `CREATE` of the same name
replaces that entity. Only the completed run can supply Models to the graph builder. Nervix builds
one graph from that result and validates the resulting configuration, including loops and references
to entities the run drops. Two orders of statements that both apply and leave the same Models
receive the same graph verdict.

- Creating `b → a` and dropping `a → b` reverses a link, whichever statement comes first. A run that
  leaves a loop is refused in either order, and the refusal names the loop.
- An entity may be dropped before the statement that releases it, such as an ingestor before the
  `ALTER PLACEMENT` that stops naming it, or a relay before the graph node that reads it. A run
  whose result still uses an entity it drops is refused in either order, and the refusal names every
  remaining user, the ones the run itself creates included.

A resource step ends the preceding model run. That run must leave a valid graph because its
result is published and can run before the resource step. A model run after the resource step
produces a separate graph and receives its own verdict. A reset step likewise separates runs.

A failure before publication writes none of the run's candidate Models. Other steps retain their own
atomic effect boundaries; the transaction as a whole is **not** atomic. Commit stops at the first
definitive failure and retains its applied prefix. A step can have an authoritative effect while
runtime activation is still `APPLYING`; completion is recorded separately.

Labels are owned by the entity in that candidate, including entities without configuration
`ALTER`. Their edits participate in the same base-to-final diff, captured policy and conflict
fences. A metadata-only aspect is control-plane-only and `DYNAMIC`: it contributes no pause,
activation, rebuild, state purge, ownership move or forced flush. A model run whose every change
is metadata-only keeps the current schedule's placement instead of placing the domain again, so a
unit whose owner is unavailable or cordoned stays where it is and the run plans no ownership move.
A mixed run keeps all effects of its actual configuration changes, its placement included. A
logical resource's label edit is an ordered, metadata-only catalog step. It needs no pause and
leaves every version, binding and running task intact.
`SHOW LABELS` on a Model or resource reads the staged candidate of the attached transaction and
reports its preview identity. The read does not advance the queue.

Queue admission replays the accepted prefix in this exact order. An unfinished *final* model run
may be admitted with an `INCOMPLETE` candidate and planning diagnostics when a later operation in
that same run can make it valid. An intervening resource-catalog or reset step ends the run, so a
later run cannot repair the earlier one. An incomplete candidate is never a complete empty scope,
and `COMMIT` requires every step to plan completely.

```mermaid
stateDiagram-v2
    [*] --> OPEN: BEGIN for one domain
    OPEN --> OPEN: admit numbered operation / inspect coherent candidate
    OPEN --> OPEN: reject incomplete or stale commit / no effect
    OPEN --> COMMITTING: validate complete identified preview / freeze plan
    COMMITTING --> COMMITTING: record authoritative effect, then application completion per step
    COMMITTING --> COMMITTED: every step completed and terminal result visible
    COMMITTING --> FAILED: first definitive failure / retain applied prefix
    OPEN --> REVERTED: REVERT or clean session close
    OPEN --> EXPIRED: unbound idle timeout
    COMMITTED --> [*]: aged and no applying command needs it
    FAILED --> [*]: aged and no applying command needs it
    REVERTED --> [*]: aged and no applying command needs it
    EXPIRED --> [*]: aged and no applying command needs it
```

## Three Levels Of Impact

An **operation contribution** records its typed operation, ordered reasons, and effects attributable
to that statement. It has no independent effective quiesce level or execution outcome. In
particular, the ordered clauses of one `ALTER` remain ordered reasons, while shared affected items
can name several contributing operation numbers.

An **execution step** records its inclusive operation range, completeness, required pause, planned
effects, actual engagement history, actual effects, and `UNATTEMPTED`, `APPLYING`, `APPLIED`, or
`FAILED` outcome. A range's last operation never comes before its first: a stored or transmitted
range that puts it there is refused as it is read, with `OperationRangeReversed`. The effective requirement comes from the whole model run or the single
non-model step, including schedule changes. The **transaction summary** combines the effective
requirements of all steps: no pause contributes nothing, entity subgraphs combine their nodes and
gates, and any domain pause makes the summary domain-wide. This is the *planned* maximum. A commit
result reports the highest level actually engaged by executed steps, which can be lower after a
pre-engagement failure.

| Required level | Typed scope | What it requires before the step's effect |
| --- | --- | --- |
| `DYNAMIC` | `NO_PAUSE` | No execution gate or domain drain. Configuration, listener, or activation work may still be required. |
| `ENTITY_PAUSE` | One named subgraph, its branch coverage, and admission relay gates | Hold new admission at those boundaries and drain the affected work while unrelated graph traffic continues. |
| `DOMAIN_PAUSE` | The owning domain | Stop domain intake and generators, drain all attached execution work, and let windows and WASM processors rest before publication. |

The pause requirement is a typed `NO_PAUSE`, `SUBGRAPH`, or `DOMAIN` value. The displayed level is
derived from that value, so a domain level cannot carry an entity-only scope. A model change's
entity gate is installed on every live node for the affected relay and branch coverage. An
ownership-handoff gate is installed on the live nodes that run part of the moved unit's boundary,
as [Control Plane](./control-plane.md#planned-ownership-handoffs-and-failover) defines them. A model
change that moves units, and neither replaces nor drops an entity, installs that gate alone. The
planner includes downstream consumers and every member of an affected hard placement group.
Engaging any entity gate also requests a force flush of the full current execution graph;
**force-flushed work is not the set of paused entities**. A domain pause covers all execution nodes
on both sides of the change. [Data Plane](./data-plane.md) explains the runtime work these gates
protect; [Control Plane](./control-plane.md#alter-lock-and-quiesce-classification) lists the model
changes that normally contribute each level. An ingestor's `ON QUIESCE` mode controls its
external system's behavior under a hold; it is distinct from the step's quiesce level.

An endpoint ingestor can retain a complete request during a model alteration. With
`RESPOND AFTER RESUME`, it keeps the response open and takes the retained body in when it resumes.
Requests that leave or reach their acknowledgement deadline while waiting are removed. A stop
ends waiting requests and discards their bodies. The quiesce setting in effect when the pause
begins governs that pause. See [Quiesce Modes](ingestors.md#quiesce-modes).

An entity drain's `node_work_items` includes unfinished force-flush obligations as well as
admitted and parked data. One batch parked on `REQUIRED WAIT` therefore counts as one item after
its processor's flush settles, and as two while that flush's completion remains outstanding.
The parked-wait scenario holds that completion explicitly before checking the exact combined count;
it releases the hold before supplying the missing state and proving that the alteration can finish.

A [client ingestor](./ingestors.md#client-ingestors) under a hold suspends admission: its producers
are told admission is suspended, batches that were queued but not admitted are refused as
`suspended`, and batches that arrive during the hold are refused the same way. The drain waits for
the acknowledgement roots of the batches admitted before the hold, which the admission fence
guarantees it counts: a batch either has its root tracked before the hold is observed, or is refused
with nothing dispatched. Whether producers survive the step is decided by the ingestor's endpoint
contract, not by the quiesce level: an alteration that keeps the contract reopens admission with
every producer attached once the step is applied, one that changes it ends them as
`endpoint changed`, and a failed drain releases the hold and reopens admission with the previous
execution and every producer still attached.

When a model alteration pauses an ingestor and gates a shared downstream relay, the coordinator
first engages an ingestor-only admission hold on every node. It force-flushes the current graph
and waits for those ingestors' route work and admitted ACK roots while the relay gates remain
open. A partial branch batch can therefore reach its relay and acknowledging emitter. While it waits
for those roots, every node that can hold one of the ingestors' records keeps delivering them,
although its own part of the hold drained ([Planned Ownership Handoffs And
Failover](control-plane.md#planned-ownership-handoffs-and-failover)). A record another node sends on
therefore does not rest in the next graph node until that node's own cadence.

A paused node that delivers into a gated relay drains before that gate closes as well. This is the
case when a node outside the pause writes into the same relay. A phase gates the relays the paused
node reads and waits until it has drained, and a later phase gates the relay it delivers into. A
chain of such nodes takes one phase for each of them, in the order [Execution
Plans](execution-plans.md#incremental-changes-and-rebuilds) describes.

A node outside the pause can also read one gated relay and deliver into another. It takes nothing
more in once the second relay is gated, so a phase gates the first one and waits until that relay is
empty, and a later phase gates the second one. Such a phase pauses no node. When the pause covers more
than one cluster node, each phase waits until every one of them handed on what it held before it asks
whether they drained, so a row one node hands on to another cannot slip past the next phase.

Each phase, and then the full hold, engages the cluster nodes one after another. A batch that a node
still has on its way to a relay's owner waits there and holds the node's own part of the hold back in
no way ([Data-Plane Concurrency](data-plane-concurrency.md#dispatch-gate-engagement)). A node can still
run an ingestor that the domain dropped, because it answers a hostname until the hostname's next owner
does. It ends that ingestor before its part of the first hold ([Execution
Plans](execution-plans.md#hostnames-that-pass-between-domains)). The nodes that own none of the gated
relays go first, so the last batches of such an ingestor enter relays that are still open.

Every phase stays engaged until the full subgraph hold is, so neither admission nor a gate reopens
between the phases. They share the alteration's physical deadline and retain separate exact
coordination identities. Failure releases the attempted holds and keeps the committed contract;
dropping the coordinator leaves their existing owned release and lease cleanup responsible.
For a planned subgraph pause, transaction inspection records the scope of each phase separately
from the full subgraph scope, with each scope's actual engagement, drain failure, and release
outcomes. An already engaged domain pause covers its ingestors throughout these phases.

Emitter publication policy belongs to the concrete destination Model. Impact comparison observes
that policy separately from the destination definition, so changing only `MODE` retains the
publishing-policy aspect and entity-pause scope. Comparing destination definitions ignores the
client and policy while comparing the actual locator and entity options. The envelope an emitter
writes belongs to its destination, so a changed envelope is a destination change with entity-pause
scope. A complete Plexus `SET TO` can change its payload selection, envelope and explicitly written
construction as part of the same atomic alteration; its head and replacement must retain the stored
connector/entity kind.

Adding, changing or removing an emitter's batching limits contributes `EMITTER_BATCH_POLICY` to
the same impact report and requires entity pause. The old task drains its partial buffers and
unanswered prepared output under the policy that admitted them before the replacement starts.
A failed pre-commit drain keeps the previous policy and its owning task. A flush-only alteration
continues to change the running task's cadence dynamically.

Changing an emitter's `INSTANCES` contributes `EMITTER_INSTANCES` and requires entity pause. Every
old instance drains its partial buffers and unanswered prepared output under the instance layout
that admitted them before the replacement instances start, each registered for the partitions it
serves. A failed pre-commit drain keeps the previous layout and its tasks.

A native client emitter keeps its prepared IPC bytes, source members and application ACK wait as
emitter work. Force flush releases rows into that same wait; a read or network delivery does not
finish the drain. A consumer settlement runs beside the session's ordered command lane, so an
engaged transaction can receive the ACK that allows its own drain to finish. A flush-only ALTER
changes only the running task's cadence. A contract-changing replacement or failed drain follows
the same retained-work and rollback boundaries as other emitters: the previous execution remains
the owner until the change commits, and a canceled attempt cannot resolve a new owner's ACK.

Dropping an entity is `DYNAMIC`, the drop of a relay, a hash map, a source, a processor or an
emitter included: neither the drop nor the schedule it publishes pauses, drains, flushes or
rebuilds anything. Every node applying the revision first destroys each entity the revision no
longer declares, before any other change of that revision runs there: it disconnects the entity
from the relays it reads, destroys it at once with what it holds, releases the entity's share of
every held message as done, and records what it discarded for the change's answer (see the drop
statements in the [Plexus Overview](plexus-overview.md)). A node that
catches up to a later revision destroys the entity the same way, against what its own execution
runs. In a run that also pauses an entity or the domain, a dropped entity inside that pause area
is drained with the pause, as before this change commits, and then destroyed with whatever it
still holds; a run that only drops entities waits for nothing they hold.

The relay's discard count includes batches in its own buffer, deliveries in transit inside a
relay, and queued copies it was still holding for consumers removed by the drop. It counts
individual messages. A message contributes once even when several local queues or several nodes
held it. A consumer that already took its copy leaves only the work still held by the relay's
other destinations in that relay count.

The report keeps separate effect sets for configuration creation/change/drop, resource catalog and
version bindings, ownership moves, activations and deactivations, rebuilds, state resets, force
flushes, and affected topology. An HTTPS `VHOST` version refresh can therefore
be `DYNAMIC` while every live node still installs a new listener certificate. A running-domain
primary move raises an otherwise dynamic model or placement change to `ENTITY_PAUSE`; replica-role
changes alone do not. Schedule reassignments identify the moved node and unit, and so does each
ownership move in the report: a move of one partition of a partitioned relay names that partition,
rendered as `unit=partition:<p>` after its node, while a node with one unit names no unit. The
transaction report folds those identities to their logical node when attributing ownership and its
affected subgraph, so moving one partition gates its relay. A schedule rebuild can raise a narrower
model change to `DOMAIN_PAUSE`. `ALTER PARAMETRIZER ... SET MAX BRANCHES` is a `ParametrizerLifecycle`
change, as a changed `TTL` is, and pauses the domain while its execution is rebuilt around the new
shares. `ALTER PARAMETRIZER ... SET PARTITIONS` is a `ParametrizerPartitions` change,
which pauses only the entities its parametrizer reaches: the schedule's next partition epoch
replaces the parametrizer's relays, the processors and generators it divides into partitions and
every node that reads, writes in whichever way or reads the materialized state of one of those
relays in an `ENTITY_PAUSE` swap, and a stopped domain
plans it as `DYNAMIC`; see [Relay Partitions](./relay.md#changing-the-partition-count). Any
`ENTITY_PAUSE` hold — a partition count change or an alteration covering a generator together with
the writers of the relay it samples — closes the sampled relay once every writer of it has drained,
so the generator flushes its buffered rows and pauses while relays strictly downstream of it stay
open. The leader's
retirement of a transition is an automatic `DYNAMIC` schedule change: every unit that keeps running
ends its claims in place, and the holding units, which hold nothing by then, end without pausing
anything. In a stopped domain, a model or resource rebinding has no running work to pause and
reports `DYNAMIC`, although the changed configuration still matters at the next start. A transaction
holds no `START` or `STOP`, so whether its model steps plan against a running or stopped domain is
the domain's committed state, not a step of the same transaction. [Resource Versions And
Bindings](./resource-versions.md#classification-and-state-effects) owns what each pinned resource
version loads and which rebindings reset state.

An automatic schedule change that moves work away from a node the leader has recorded lost retains its
planned and actual impact. Completion waits for the leader's current required runtime
participants, including the connected local node, and does not wait for preparation by that
unavailable node. If the node rejoins, its later catch-up is a separate application of the current
revision; it does not change the committed step's impact report.

### Concrete joint and mixed-scope examples

| Accepted sequence in one domain | Effective plan and interpretation |
| --- | --- |
| On a running graph, change a relay's capacity, then add an optional field to its schema in the same consecutive model run. | Capacity alone is dynamic, but the run changes a schema. Its single step is `DOMAIN_PAUSE`, with both operations attributed to the affected result. |
| Add an optional schema field, then drop that field in the same model run. | The base and final graph match. The run is a `DYNAMIC` no-op even though the operations keep their individual contributions and ordered reasons. |
| Change the keys of two deduplicators on independent relay paths in one run. | Both contribute `ENTITY_PAUSE`; the step's subgraph is the union of the two path scopes. If both paths share an admission relay, that gate appears once with both operation numbers. Unrelated paths stay outside the paused subgraph. |
| Reset one branch of a WASM processor, then change an unrelated deduplicator key across every branch of its parametrizer. | These are separate `ENTITY_PAUSE` steps. The reset retains selected-key coverage while the model step covers every key of its own branch; the transaction summary unions their two subgraphs without broadening the reset to all branches. |

The qualification scenarios in `tests/features/runtime/plexus_transactions.feature` and the
planner checks in `src/registry/transaction/tests.rs` exercise the first and second patterns. The
scoped topology and shared-gate checks also exercise branch and relation identity.

## Affected Topology And Attribution

Each step carries affected topology **before** and **after** its effect. These are snapshots of
the relevant graph at that step, not a lookup into today's live graph. The before side retains
dropped nodes and disconnected or rewired relations; the after side shows the graph activation
installs. A transaction view composes steps in order, so an entity created and dropped in different
steps can be transient even if absent from the transaction's final graph.

Nodes have typed model-kind and name identities. Execution nodes additionally state whether their
coverage is all executions, the unparametrized execution, every key of one parametrizer, or
selected concrete keys. Selected key values are represented by fingerprints; the report does not
expose raw, potentially sensitive branch fields. Configuration-only nodes have no execution
coverage. Relations distinguish configuration dependency, dataflow, message-error, correlation-
timeout, and materialized-state edges. Parallel relations between the same two nodes remain
distinct. A configuration dependency explains a model relationship; downstream pause traversal
follows record or state effects, so it is not simply a traversal of every dependency in the
displayed graph.

The topology includes shared admission gates, branch coverage, hard-group members, moved owners,
and the source and destination of each move. Every affected node, edge, gate, and effect retains
the operation numbers that contributed to it. This is why a change to an emitter connector, for
example, can show a changed emitter, upstream gate, force-flushed work, and replacement activation
as different roles rather than as one ambiguous list of “affected nodes.”

## Coherent Preview And Guarded Commit

The complete committed cluster-parameter record, including its revision, is part of the captured
planning inputs and the preview's planning-basis fingerprint. Model validation uses its typed limits
and the Models from that same consensus schedule. Application preflight and replicated publication
compare that exact record before applying an effect. A parameter publication makes an earlier
capture stale even when later assignments return its values to the same settings. `ALTER CLUSTER SET`
runs outside domain transactions, through durable command execution; its transition validates all
current Models and resource versions before publishing one parameter record. [Node Settings](node-settings.md)
owns its syntax, bounds and live installation contract.

The planner uses one captured view of the domain, models, resource versions, schedule, placement,
membership, and liveness inputs for an ordered prefix. Its planning-basis fingerprint identifies
the inputs relevant to that report. The report also carries the accepted-operation position and
`COMPLETE` or `INCOMPLETE` with non-sensitive diagnostics. An identified preview combines the
transaction id, accepted position, and planning basis. It names the **whole transaction**, even
when inspection focuses on one operation. A coherent preview is current for the inputs it read;
it does not promise that no other command will change those inputs after inspection.

The captured schedule eligibility records every live voter incarnation and the destination
candidates after applying termination and consensus cordons. A cordoned voter's terminating
advertisement changes neither set. A preview is current for all of it. A commit depends on less:
the incarnation, membership, vote, cordon, loss verdict and committed record of [the nodes its
changes place units on or move them
from](consensus-storage-and-replication.md#what-a-change-of-a-domain-depends-on), and the run of
each other node that the gate of its ownership handoff holds something on. A restart or a cordon of
any other node leaves an admitted commit to apply. The frozen plan of each step keeps what the step
depends on besides what it writes: those runs, and the units its node rules constrain otherwise.

`COMMIT` can name the expected preview. Before engaging a gate or applying an effect, admission
checks its position and captured inputs. A stale expected preview is refused with both expected
and current identities; the transaction remains `OPEN` with the same binding and no effect. The
caller inspects the attached transaction again and decides whether to retry. A commit with no
expected identity applies the transaction's current complete preview. Once admitted, consensus
stores the report, exact execution plan, captured inputs, and domain mutation fence together with
the transition to `COMMITTING`. Every step then executes that frozen plan; leader replacement or
restart does not replan it against later configuration. A conflict discovered after admission is
reported as a step failure, not a silent widening or substitution of the frozen plan.

An external topic observation waits while the admitted plan has a step left to commit in that
domain. The last step's commit frees the observation even while the servers are still applying
that step. An open transaction allows observations to continue. If an observation changes what a
preview read before commit admission, the existing preview freshness check applies.

The report also carries what the change adds to the memory of each server, beside the room the server
has for it ([Planning Memory For A Graph](memory-planning.md)). The servers are asked for their room
when `DESCRIBE TRANSACTION` or `COMMIT` plans the transaction, and only when a statement in it can
give a server more to hold. The room changes with every batch, so it is no part of the planning
basis: it makes no preview stale, and a commit is never refused for it. Two plans of one preview can
therefore show another room, and place a new unit on another server. Everything else in the report
follows from the basis. So that this holds for moves too, the plan decides without any reading where
a unit goes that takes over work, and only then places the new units. The plan made when a statement
is queued asks nobody and carries no memory figures.

`COMMIT` plans the transaction once more with fresh readings before admission, and the plan it admits
is the one it executes. Its answer carries the [warnings](memory-planning.md#when-nervix-warns) of that
last plan, as typed values beside its other results. They are stored with the transaction's outcome,
so a repeated `COMMIT`, a reconnecting client and a new leader all give the same ones.

A standalone command, one statement outside `BEGIN … COMMIT`, has no reviewed preview. When an
allowed planning change, such as a committed parameter, a schedule publication or a membership
change, moves its transaction's preview between its statement's preflight and its commit, the
command plans its commit again against the inputs that now stand. It answers that plan's outcome,
its commit or its own refusal, and never a stale preview no one was shown.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session and planner
    participant R as Replicated control plane
    participant G as Runtime gates and owners
    C->>S: append statement with request reference and expected position
    S->>S: plan coherent ordered prefix
    S->>R: durably admit numbered operation and preview identity
    R-->>C: operation number and whole-transaction identity
    C->>S: DESCRIBE TRANSACTION or OPERATION n
    S->>S: read and plan without mutating transaction
    S-->>C: one typed report, text or JSON projection
    C->>S: COMMIT with reviewed identity
    alt identity stale or report incomplete
        S-->>C: refuse before effects; retain OPEN transaction
    else complete and current
        S->>R: freeze report, plan, inputs and mutation fence
        loop each ordered execution step
            S->>R: record requested engagement
            S->>G: engage exact gate or domain pause
            G-->>S: confirmed, failed or uncertain
            S->>R: record engagement and authoritative effect progress
            S->>G: activate or rebuild, then release held scope
            S->>R: record application complete or failed
        end
        R-->>C: terminal outcome and actual aggregate
    end
    C->>S: inspect retained transaction by id
    S-->>C: frozen plan plus recorded actual outcomes
```

## Actual Engagement And Application

The actual history records each pause attempt in order: `REQUESTED`, then `CONFIRMED`, a
diagnostic `FAILED`, or `UNCERTAIN` when a remote response cannot prove whether the gate engaged;
cleanup records `RELEASED`. A request followed by a definitive failure *before* engagement
contributes only `DYNAMIC` to the actual aggregate. A confirmed or uncertain engagement contributes
its possible scope even if the step subsequently fails or the gate is released. The report never
rewrites the planned requirement to make a later outcome appear expected.

Ownership-handoff engagement confirms the closed admission hold and requested flush. The
coordinator observes each exact operation's pending drain before capture; a drained response
publishes the participant's capture freeze. A drain timeout keeps the pending node and work counts
and releases attempted holds before independent schedule units continue. Retrying a bounded
engagement reply timeout, or a request whose interconnect stream broke, waits on the same
receiver-owned identity, adds no pause attempt and extends no lease. Preparation retains its original deadline, and cleanup releases every attempted
participant.

Entity-gate and paused-domain drain replies follow work leaving the nodes they wait for: the
coordinator asks every node at once, over the [drain exchange](./interconnect.md#drain-exchange). A
node answers an entity gate once its part drained, and announces its part of a paused domain each
time it changes, releasing what it holds, until every node's part drained. A node that can hold the
records an entity gate's ingestors wait for delivers them while a participant waits, and is asked
for no reading. A node announces nothing of a paused domain before it applied the revision that
paused the domain on the coordinator, and answering never installs runtime state. A paused domain
that runs windows or WASM processors is asked again after its records settled: they rest then, and
the drain ends once [none of them has a result under
way](./data-plane-concurrency.md#a-paused-domain-at-rest). A domain pause for a change that
replaces a reorderer's ordering key, an edit of its key schema's fields, names that reorderer in its
drain: its branches release the rows they hold in the order of the key that admitted them during the
drain, while the rest of the domain still carries them on, and the replaced execution ends holding
none of them. An entity pause that replaces the key releases them as the reorderer's unit hands its
branches over, before the replacement takes input. A pause that ends without the change leaves the
reorderer holding its rows again. Participant exchanges use their remaining operation budget and the
applicable transport deadline. Local retry cadence and recovery concurrency remain node
capabilities. [Node Settings](node-settings.md#control-plane-and-session-capabilities) owns these
values and their change procedures.

The step changes from `UNATTEMPTED` to `APPLYING` when its authoritative effect transition is
recorded. It becomes `APPLIED` only after required activation, ingestor readiness, handoff, and
gate release complete. A failure records a diagnostic and the transaction's completed prefix;
it does not erase a pause already observed. A committed model effect can remain visible despite a
later activation failure. The special case is a model step that took no pause and whose HTTPS
listener installation fails: its failure record restores the preceding models and schedule before
the command reports failure. [Command Completion](./command-completion.md#transactions) owns the
durable completion boundary; [Errors And Diagnostics](./errors-and-diagnostics.md) owns typed
failure propagation and public diagnostic rendering.

A new leader resumes a `COMMITTING` transaction from its recorded applying step and frozen plan as
soon as it is elected. Each recovery waits for any commit attempt still running the transaction,
including the attempt that admitted the commit, which holds the transaction's executor from before
the transaction is committing; then, while the transaction is still committing, for one of its
node's transaction recovery permits
in the order recoveries asked for them, and a recovery whose domain drain spent
`DOMAIN_DRAIN_TIMEOUT` starts again at once; [The Leader's Maintenance](./control-plane.md#the-leaders-maintenance)
describes what else wakes it.

For a WASM reset step, typed loss of publication leadership leaves that same step applying in both
its initial attempt and recovery. Its reset coordinator releases the attempt's entity gates, and
the next attempt uses the retained reset reference and committed generation; a genuine reset
failure still becomes the step's failed outcome.

Before recording application completion, the coordinator resolves every engaged domain pause in
that step's actual report under the transaction's mutation lease. A resume refusal leaves the step
applying, including when its effect has a definitive failure to report. Recovery releases the pause
before retaining the terminal result, so a completed transaction cannot strand its domain paused.
A step whose earlier coordinator engaged the domain pause and stopped before publishing the step
leaves that engagement only in the domain's status. The coordinator that runs the step again
records the pause it adopts as a new `REQUESTED` and `CONFIRMED` attempt in the step's actual
report before anything can end the step, drains it, and checks the frozen inputs against the
domain as the pause left it. The adopted attempt is then released like any other engaged pause,
before the step's outcome is retained, whether the step applies, fails or meets changed planning
inputs.
An orphaned model-alteration pause that no `COMMITTING` transaction owns may instead be recovered
before a model command's standalone preflight or commit planning. The coordinator first rechecks
its transaction for progress and observes that no local alteration is active. Its conditional
consensus proposal then checks the exact command mutation lease, restore gate and absence of any
same-domain committing transaction in one applied revision. Recovery changes only the domain's
paused status and starts fresh planning. It neither claims a transaction's pause nor takes a new
local alteration guard. A backup's distinct mutation lease and alteration guard keep its cut
protected. Only a confirmed status change emits `resumed orphaned ALTER pause`.

Completed effects are not repeated. If an owner had not answered when the gate's ceiling passed, or
liveness ended it first, inspection can show `UNCERTAIN` rather than falsely declaring that no gate
engaged. An entity swap that cannot complete on a node never
widens into a rebuild of the domain: the node puts back the entities it had begun to replace,
before their gate opens, and keeps running its previous revision. The change answers with that
node's failure and its reason, the actual history keeps the entity attempt and its release, and the
runtime retries the same complete typed schedule revision on its reconciliation cadence, as
[Execution Plans](./execution-plans.md#incremental-changes-and-rebuilds) describes. Node
shutdown and restart use their own intake, drain, and former-owner fences, described in
[Shutdown And Recovery](./shutdown.md); the transaction report does not redefine them.

| What inspection shows | Operator interpretation |
| --- | --- |
| `INCOMPLETE` on an `OPEN` final model run | The candidate is stageable but does not yet supply a complete commit scope. Inspect its planning diagnostics, finish the same run, and inspect again. |
| Stale-preview refusal | Nothing engaged or applied. The transaction remains open; refresh the attached preview before another identified commit. |
| Planned `ENTITY_PAUSE`, actual `DYNAMIC`, `REQUESTED, FAILED` | Gate engagement failed definitively before pausing work. The planned scope remains useful for diagnosing the attempted change. |
| Planned `DOMAIN_PAUSE`, actual `DOMAIN_PAUSE`, `REQUESTED, CONFIRMED, FAILED, RELEASED` | A domain drain failed after the pause engaged; the hold was then released. |
| `UNCERTAIN` remote engagement | The remote node may have gated admission. Include that scope in actual impact and inspect the retained result after leadership or connection recovery. |
| A failed later step after earlier `APPLIED` steps | The earlier steps are the applied prefix. Inspect both their historical topology and the failing step; do not infer transaction-wide rollback. |

## Persistence, Retention, And Delivery

The control plane persists report identity, operation summaries, step plans, applying and terminal
outcomes, and the topology needed to reconstruct before and after views. Header, operation, and
step records are keyed; topology is content-addressed into bounded node and edge records shared
across report revisions. A finished transaction retains its frozen report with its tombstone for
at least the configured retention period, **15 minutes by default**, including after subsequent graph
changes. An applying command request that targets the transaction, or an applying ordinary
command named by its mutation owner, retains the tombstone, commit plan and report beyond that
age. This includes an ordinary command's planning refresh attempts. Once no applying execution
needs the transaction, its original terminal timestamp determines cleanup eligibility.
Retention cleanup removes the transaction's report records and topology content no other
retained report references. Once its tombstone is reclaimed, inspection by id returns unknown.

Transaction positions and operation numbers, commit-plan step counts, accepted and applied
operation counts, report operation and execution-step counts, and topology node and edge counts
use fixed-width 64-bit archives with checked native decoding. Durable record replay and snapshots
retain every bit of those counts. Their representation is owned by
[Archived Counts](./typed-states.md#archived-counts), and their current storage namespace is defined
in [Consensus Storage And Replication](./consensus-storage-and-replication.md).

These are control-plane facts. Arrow record batches, payload attempts, relay or connector buffers,
handoff data, ACK guards, tokens, and maps remain volatile data-plane state. Inspection cannot
recover or reconstruct any of those payloads. Bounded Raft log reading and snapshot transfer carry
large stored reports without imposing a 2 MiB semantic cutoff; an inspection reconstructs the
**complete** referenced report before returning one result. Text, JSON, typed API, and console
responses do not paginate or silently truncate nodes, edges, operations, or steps. Encoding or
transport failure yields an error rather than a successful partial report. Consumers should budget
response memory and rendering time in proportion to the accepted operations and affected graph.
The multi-mebibyte replay, restart, and response evidence is recorded in
`tests/transaction-quiesce-qualification-ledger.md`.

## Inspection Through Plexus And Clients

The public form is:

```plexus,ignore
DESCRIBE TRANSACTION [ '<id>' ] [ OPERATION <positive-number> ] [ FORMAT TEXT | JSON ];
```

An omitted id reads the transaction attached to the caller's session. An explicit id can read
another transaction owned by the same authenticated user, including one in another domain, without
attaching or taking it over. The owner check is the same one attach uses. Inspection never changes
the inspected transaction's activity time, queue position, or content. Explicit-id inspection also
cannot change the caller's binding or selected domain, or the commit basis for the caller's
attached transaction. The statement runs on its own beside an open transaction, before queue
admission; it consumes no operation number or durable execution reference. Combining it with
another statement in one request is refused before either runs.

`OPERATION n` selects an accepted number for presentation, leading text with that operation's
contribution and containing step. The typed result and JSON still contain the **whole** report.
The server renders `TEXT` (the default) and `JSON` from the same typed inspection. That envelope
holds the inspected transaction's status, optional selected operation, and report; it is distinct
from the command outcome's transaction-status field, which continues to describe the caller's own
session binding. The session protocol carries the envelope as typed FlatBuffers fields, including
in the command outcome; text and JSON are server-rendered projections, not a second semantic wire
report. Subscription Row frames and ordinary live-graph snapshots have separate contracts. A
refusal reports no attached transaction, unknown or expired id, wrong owner,
unknown operation number, or unavailable report, including a transaction that ended before any
operation was planned. A report is complete or the read fails; no refusal carries a partial graph.

The Rust client's inspected attached report refreshes its cached whole-transaction preview only
at the attached transaction's current accepted position. An explicit inspection of another id, an
older position, or a stale-commit refusal cannot replace that basis. Request correlation also
prevents delayed or out-of-order responses from updating the wrong waiter. Reconnect and leader
redirect recover the same admitted command by execution reference; a side-effect-free inspection
can instead be read again. [Rust Client Library](./client-library.md#inspecting-a-transaction),
[Command Line Client](./client-tools-cli.md), and [Plexus Overview](./plexus-overview.md) own usage;
[Client Session Protocol](./client-session-protocol.md) owns client reconnection, correlated
response handling, and the exact recovery of transaction requests.

The web console uses the typed envelope directly. Its outline selects the whole transaction, an
effective execution step, or one operation's contribution. The graph combines each step's before
and after topology at stable positions, then offers **Before**, **Changes**, and **After** and
**Planned** or **Actual** views. Details show reasons, operation attribution, branch coverage,
parallel relations, shared gates, ownership moves, rebuilds, and state resets. A domain-wide pause
gets an explicit domain outline; a force flush outside the pictured subgraph remains visible in
the domain summary. The outline lists the [memory plan](./memory-planning.md#read-the-plan) of the
chosen scope and marks each server that lacks the room for it. An incomplete or stale preview is
marked, and a refresh obtains a new basis.
A complete report of the attached transaction is the commit basis for the position it names, even
when it arrives before the outcome of the append that reached that position, as a report read on
the session's concurrent lane can; the console commits against it once its status reaches that
position. A report of a position the attached status has already passed supplies no basis.
The console reads a report again only when the inspector opens or changes its target, when the
attached transaction's position, state, or applied count changes, or when the operator refreshes;
a delivered report never requests itself again.
Historical retained topology is drawn from the report rather than a live graph snapshot. Selecting
one operation still sends the whole-transaction preview identity on commit. See
[Web Console](./client-tools-web-console.md#inspecting-a-transaction) for the controls.

## Observing A Transaction

For an open transaction, inspect its accepted position, planning basis, completeness, effective
step scopes, and transaction summary before deciding to commit. For a committing transaction,
compare the frozen planned effects with the applying step's engagement history and application
outcome. For a finished transaction, use its retained report to distinguish the applied prefix
from a failed or uncertain later step. `SHOW TRANSACTIONS` gives a compact state and progress
listing; `DESCRIBE TRANSACTION` gives the full historical explanation. The report's diagnostics
name planning, topology, quiescence, ownership, activation, application, or recovery failures
without carrying sensitive payload values. Per-record details and hot-path buffers are outside
this inspection contract. Ingestor quiesce buffer metrics and current live observations remain in
[Metrics And Observability](./metrics-and-observability.md); retained impact is the source for
what this transaction required and actually engaged.

## Unit-Qualified Intake Scope

Persisted gate plans retain `EntityGateTargets`. A model mutation selects complete entities and
expands every current instance, including retained work during publication. A schedule handoff
selects the exact moved units and expands their exact placement component. Ingestor instance `p`
and relay partition `p` can therefore share one gate without selecting a sibling instance.
Engagement, drain counters, ACK roots, capture authorization and release all preserve that unit
selection. Logical entity names remain the inspection projection; they do not replace the stored
selection or widen an ownership handoff. A change to an ingestor's declared unit set selects the
union of preceding and target units. Its state transition consumes every preceding unit's cut,
so an unchanged physical owner participates in that capture and receives a prepared target cut.
Source confirmation checks the units the source actually owned; a newly introduced target
instance is never treated as an existing source instance.
