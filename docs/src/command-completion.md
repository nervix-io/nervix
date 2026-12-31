# Command Completion

*Plexus, the Nervix graph definition language.*

Nervix treats a successful Plexus administrative response as a completion boundary. When a command
returns `OK`, its declared effect is durable, applied, and usable through every current live node
that participates in that effect. A caller can issue the dependent command immediately through
another session or node. Runtime data flow, subscription delivery, connector acknowledgements, and
timer-driven work continue asynchronously under their own contracts.

A command can therefore remain pending while Nervix validates configuration, replicates control
state, distributes resources, prepares runtimes, starts ingestors, drains old ownership, releases
entity gates, and makes the final outcome visible. Transport loss only detaches the waiter after
admission. The cluster continues the work and retains its terminal result for the command retry
validity, 15 minutes by default. A `SYNC` alone ends with the request that waits for it, because the
cluster records nothing of it.

## Lifecycle and ownership

Every persistent ordinary command carries an execution reference. The reference is a UUIDv7, and
its embedded creation time bounds how long the request may be retried. The reference is scoped to
its authenticated owner and selected domain and is bound to one semantic request while its record
remains present. Reusing it with changed content, credentials, owner, or domain fails. Repeating
the same request joins the applying execution or returns the retained terminal result.

A new reference is admitted only when its creation time lies after the cluster's retry fence and
no more than five minutes ahead of the leader's clock. The fence trails the leader's clock by the
retry validity. It is part of the replicated state and never moves back, so restart, leader change,
and snapshot installation all preserve it. A reference without a UUIDv7 creation time, one created
at or before the fence, and one created too far ahead are refused before any effect.

An applying execution never expires. A terminal result is retained for the retry validity after the
command finishes. The record then shrinks to a tombstone holding only the reference, and the
tombstone is removed once the fence passes the reference's creation time. From then on the fence
refuses the reference by itself, so a reclaimed reference returns the typed
`ExecutionReferenceExpired` disposition and never starts its effect again. The leader makes each of
these changes at the instant it becomes due. A conflicting reference
found during replicated admission returns `ExecutionReferenceConflict` with the kind that differed.
Report retention is a separate contract: a transaction's report follows
the transaction tombstone retention, so inspection can still read it after its command reference
has expired, and a report that inspection no longer knows does not make its reference executable.
Transaction tombstone retention is a minimum age: an applying request retains its finished target,
and an applying ordinary command retains every internal transaction whose mutation owner names
that command, including its planning refresh attempts. Their plans and reports follow the same
lifetime. This protection ends when the last execution that needs the transaction finishes; an
already aged tombstone can then be removed without another retention window. A command therefore
keeps the recorded transaction outcomes it needs even when a leaderless interval exceeds the
configured transaction retention.

Finalization accepts a terminal command result. An `OutcomeUnknown`, leader redirect, or detached
transaction leaves the execution applying and preserves the disposition and diagnostics for its
current waiter. Reconciliation and repetition under the same reference resume that execution: a
new leader's reconciliation resumes it as soon as that leader is elected, once any attempt that
still owns the reference has ended, and never skips it. An interrupted attempt never supplies a
definitive failure for the execution ledger. An attempt
whose proposal the leader refused because it lost its leadership, or could not confirm it, is
interrupted in this sense. A leader whose lease lapsed refuses that way while it still leads. The
attempt answers as a node that does not lead, never as a failure. A resumed
transaction request whose transaction already finished answers each of its operations from what
the finished transaction recorded: the same transaction for its opening, each append's recorded
admission, and the transaction's terminal outcome for its commit or revert. The result it finalizes
therefore describes the effects the interrupted attempt applied, and none of them applies again.

`ACTIVATE LICENSE` records the command's successful effect in the same Raft entry that installs
the activation. If leadership changes before the command's final reply is recorded, reconciliation
and client retries use that recorded success to finish the command. A release that ran in the
meantime stays in effect, including any confirmation still owed to the licensing service.

A WASM state reset follows this rule in both its first application and recovery. A typed loss of
Raft leadership during generation publication leaves the transaction step applying. The same
reset request resumes against the committed schedule and completes only at `Ready`, without
advancing an already published generation again. A genuine reset failure remains a retained
failure; repeating its command reference returns that outcome.

The retained history is bounded. Once it holds as many applying, finished, and expired executions as
its capacity allows, a new reference is refused with an explicit capacity error. Admitted work is
never evicted to make room, and repeating an admitted request still joins it or returns its
retained result.

| Setting | Environment variable | Default |
| --- | --- | --- |
| `--command-retry-validity` | `NERVIX_COMMAND_RETRY_VALIDITY` | `15m` |
| `--command-outcome-retention-capacity` | `NERVIX_COMMAND_OUTCOME_RETENTION_CAPACITY` | `65536` |

An ordinary configuration command applies through a frozen internal transaction attempt. If its
captured planning inputs change before the effect is recorded, the command retains that failed
attempt and starts a revision-derived attempt under the same execution reference. An explicit
transaction remains frozen after `COMMIT` admission and reports the conflict instead of replanning.

More than one coordinator can act on the same attempt: the leader that admitted the command and,
after a leadership change, each leader whose reconciliation resumes the applying execution. A
coordinator decides each preflight, queue, and commit-planning refusal against its own observation
of the attempt, and another coordinator may have opened, committed, or paused the domain for that
same attempt since then. Before a refusal becomes the command's outcome, its coordinator reads the
attempt again. When the attempt moved since the observation the refusal was decided against, the
coordinator recovers that progress under the same execution reference, joining the commit or
returning its recorded outcome. Only a refusal decided against the attempt as it still stands
becomes the command's outcome. A command's own domain pause therefore never fails that command.

A coordinator also inherits the attempt's own domain pause. A leader whose lease lapsed refuses
writes while it still leads, so the coordinator that paused the domain for a model step can stop
before it publishes the step or releases the pause, and the next coordinator, on the same leader or
a new one, finds the domain paused. That pause belongs to the step: the coordinator records it as
engaged in the step's actual quiescence, drains it, checks the step's frozen inputs against the
domain as the pause left it, and releases it before the step records any outcome, a planning-input
refusal included. The pause therefore never refuses the attempt's revision-derived successor or
the next command. When a coordinator stops on any other failure while the attempt is still
committing, the command stays applying: it answers `OutcomeUnknown` with the `StillApplying` cause
and keeps its domain mutation lease, which the committing attempt needs to finish its application
and release its pause. Reconciliation, or a repetition under the same reference, finishes the
attempt before the command records its outcome.

A paused-domain refusal can also reveal an orphaned model-alteration pause before the command's
transaction begins committing. After rechecking the whole transaction for progress, its
coordinator may recover that pause under the command's exact mutation lease. One conditional
consensus operation validates the current lease and restore start gate and checks that no
transaction in the domain is `COMMITTING` before changing `Paused` to `Running`. A local active
alteration prevents the attempt; recovery acquires no additional alteration guard. A confirmed
resume, or confirmation that no pause remains, starts fresh planning under the same execution
reference. Unconfirmed recovery keeps the command applying and its lease retained. A transaction
that adopts the pause keeps it until its own step cleanup, including when it belongs to this command.

Resource uploads follow the same replay rule with an upload identity instead. It is scoped to the
user, domain, and resource, bound to the verified archive digest, and retained without expiry; see
[Resource Versions And Bindings](./resource-versions.md#assignment). Transaction appends
additionally carry their expected queue position. This makes a replay an exact append check rather
than a request to append another copy.

```mermaid
stateDiagram-v2
    [*] --> Admitted: durable identity and semantic effect
    Admitted --> Applying: execution owner starts or recovers
    Applying --> Applying: durable effect progress / retryable attempt
    Applying --> Completed: all required application and visibility complete
    Applying --> Failed: definitive failure recorded
    Completed --> Expired: retry validity elapsed
    Failed --> Expired: retry validity elapsed
    Expired --> Expired: replay reports expired
    Expired --> Reclaimed: retry fence passes the creation time
    Reclaimed --> Reclaimed: retry fence refuses the replay
```

The control plane owns command identity, durable effect progress, terminal outcomes, and recovery.
The registry and scheduling decisions validate and produce authoritative state. Each node publishes
its [application progress](#application-progress) to the leader, and a barrier queries a node whose
report it lacks. Sessions and clients route requests and wait; they do not decide completion.

```mermaid
flowchart LR
    Client[CLI / Rust client / web console] --> Session[Session service]
    Session --> Identity[Replicated execution identity]
    Identity --> Decision[Registry and scheduling decisions]
    Decision --> Raft[Durable authoritative state]
    Raft --> Runtime[Per-node runtime application]
    Raft --> Resources[Per-node resource installation]
    Runtime --> Progress[Incarnation-bound progress reports and queries]
    Resources --> Replicas[Replicated per-incarnation replica records]
    Progress --> Barrier[Command-scoped completion barrier]
    Replicas --> Barrier
    Barrier --> Outcome[Replicated terminal outcome]
    Outcome --> Client
```

Commands in different domains and independent resource uploads have separate execution ownership.
Conflicting work in one domain uses that domain's alteration or handoff ownership. Other sessions,
health, subscription delivery, and transport control frames continue while a command waits, and so
do the waiting session's completion, choice, domain, and inspection requests. That session's later
commands wait for it, because a session runs its commands in order; see [Requests, Lanes, And
Cancellation](./client-session-protocol.md#requests-lanes-and-cancellation).

`REBIND RESOURCE` completes only after its entire selected model set has been validated, committed,
and activated under this same barrier. The successful response is therefore the boundary at which
every selected usage observes the new pinned version. A validation or activation failure cannot
report a partially rebound set. [Resource Versions And Bindings](./resource-versions.md#rebinding)
defines the rebinding contract.

`BACKUP` uses the same durable execution reference and retained outcome. Its success means the
archive was assembled from each domain's own applied revision, verified, and retained under that
reference on the leader that ran it, and its outcome carries the archive's size, digest, and
per-domain revisions, and names the node process that retains it. The execution reference is also
the key the client downloads the archive by, from whichever node it reaches. Its request binding
includes the original selected domain, scope, resource inclusion and capture options. The client's
local archive destination is excluded from this binding, so recovery may choose another file or
stdout. A bounded client wait can end while the command remains applying; the original reference
recovers that work without admitting a second backup. Repeating the reference returns the recorded
outcome, and the client downloads the archive again while it is retained,
which lasts until a download collects it or the reference's retry validity ends. See
[Backup And Restore](./backup-and-restore.md#downloading-the-archive).

`RESTORE` uses the same durable execution reference and retained outcome, and its request identity
includes the size and BLAKE3 digest of the archive the client streams with it, so the same
reference with another archive is a different request. The leader admits a restore only after the
archive verified and the whole restore planned, and records every step the restore applies in the
restore's execution as the step's effect commits. Its success means every step applied: the users,
each domain created stopped, its resource versions completed under their archived numbers on every
live node, its models applied, and its complete compatible state set durably published on every
target node. A failure names the step, and the steps before it stay applied. An unfinished domain
retains a replicated start gate even after failure releases the execution's mutation lease.
Retrying the reference while the restore applies on the leader returns `OutcomeUnknown` with the
`StillApplying` cause at once, and after it finished returns the recorded outcome with the typed
restore report. Only the leader the archive was streamed to holds it, so a leader that holds it
resumes an applying restore from its first step not recorded, another leader does so when a retry
streams the archive again, and a leader without the archive ends the restore as failed once the
reference's retry validity passes without one. See
[Backup And Restore](./backup-and-restore.md#retries-disconnects-and-leader-changes).

`RESET WASM PROCESSOR ... STATE` uses the same durable execution reference and retained outcome.
The ordered transaction records the reset as an effect even though it changes no Model. Success
waits for the selected guest-state generation to be durable and its replacement execution usable.
Retrying an admitted reference resumes or reads the original outcome; an expired reference cannot
start another destructive reset. See [Coordinated Reset](./wasm-state.md#coordinated-reset).

`DELETE ... STATE` and `UPDATE ... STATE` are no part of a transaction and record no outcome. A
statement that is sent again runs again, on the rows that match then. A client that lost the reply to
a `DELETE` with its session sends it again. It does not send an `UPDATE` again and reports its
outcome as unknown instead, because a second `SET quota = state.quota + 1` would raise a quota twice.
See [Ending A Change Early](./state-inspection.md#ending-a-change-early).

## Application progress

Each node owns one record bound to its full process incarnation. Its four phases record the newest
revision that incarnation reached, with absence until it reaches one:

| Phase | Writer | What the phase establishes |
| --- | --- | --- |
| Authoritative | Consensus applied-state observer | The incarnation applied the authoritative revision |
| Runtime prepared | Runtime applicator | The incarnation prepared the coherent execution revision |
| Runtime ready | Runtime applicator | The incarnation activated that revision and made it usable |
| Domain clocks installed | Domain clock installer | Every installed domain clock matches the committed runtime revision, including its authority fence |

Each phase only advances. This is volatile readiness evidence: a new process starts with every
phase absent, while the durable command identity, effect progress and outcome remain in the
replicated execution ledger. A replacement incarnation must establish its own readiness.

Beside its phases, the record keeps the newest runtime revision the incarnation failed to prepare,
with the reason the incarnation rendered for it, until the incarnation prepares that revision or a
later one. The runtime applicator records it when applying a revision fails, for example when an
[entity swap](./execution-plans.md#incremental-changes-and-rebuilds) cannot complete, and the
incarnation keeps retrying on its reconciliation cadence. A failure of an earlier revision never
replaces a later one, and the reason names domains and entities, never the records they carry.

The record also keeps the latest installation of the incarnation's HTTPS listener: the runtime
revision it was made for, and whether it installed or failed, with the reason the incarnation
rendered. The listener installs a revision's certificates just before its incarnation reports that
revision prepared, so the runtime applicator records the installation in the same change as the
revision prepared, or as the failure to prepare it, and one report carries both. An installation of
a later revision replaces the one held, and a new incarnation starts with none.

Until the incarnation prepares its first revision, the record also keeps the newest runtime revision
whose graphs it could not build. Such an incarnation [runs no
graph](./control-plane.md#a-node-that-runs-no-graph). The runtime applicator records it when the
build is refused. An incarnation that has prepared a revision keeps running its graphs when it
refuses a later one, so its record never says this again.

The local owner publishes advances through a watch. A node pushes its newest record to its
observed leader, which retains reports by full incarnation and merges late reports monotonically.
A barrier combines its own record, the reports its leader received and authenticated revision-query
replies. Gossip contributes to discovering participants and their availability; it carries no
application progress and cannot establish that a participant reached a revision. The
[interconnect contract](./interconnect.md#application-progress) owns report admission, query
fallback, request classes and deadlines.

The installed-clock phase also lets a receiver open
[delivery from its authority](./domain-clock.md#tick-production-and-progress-delivery) before graph readiness.
It does not replace the prepared and ready barriers. A server notice is a separately delivered
[display event](./client-session-protocol.md#what-a-session-is-told); the command's retained terminal
outcome establishes completion.

## All-live-node barriers

A completion barrier continuously derives the required set from the current leader's effective
application-health view. Followers request that view through an authenticated management operation
and accept it only while their Raft leader and term still match the response. If the leader or its
view cannot be confirmed, they keep waiting. Every node also requires its own current incarnation
to finish locally. The set keys each member by node name and process incarnation. A node joining
while the effect is still applying joins the required set. A process restarting under the same name
must apply the effect in its new incarnation. A node leaves the set only when the leader's
availability policy retires it; a stale observation or one failed probe does not waive its work.
This shared view lets a connected follower finish control commands even when its own health probes
still see another follower that the leader has already retired. The retired process catches up on
reconnection before it can participate again.

A barrier learns each required incarnation's progress from its report or from a direct query, and is
told when either changes, so it never asks again on a timer. Every node reports its record to the
leader it observes whenever a phase advances, and the leader's barrier wakes as each report
arrives. A report that does not reach the leader stays owed: it is sent again when the link to the
leader returns, or to the next leader the node observes. A follower's barrier reads the reports the
leader holds through the same leader view that names its participants. Its node keeps one request
for that view open with the leader, shared by all of its barriers: the leader answers once its view
differs from the one the follower holds, as a report arrives, its own record advances or its
availability view changes, and the follower then leaves the next request open. A barrier also
follows the record of every required incarnation it still waits for, other than the leader's, which
the leader's view carries, through one request per node, shared the same way, which the node
answers once its record advances or records a failure, so a participant completes through
whichever of its report and its own answer arrives first.
If transport membership temporarily withdraws a peer, a view, record or report that still follows
it waits for its return to that membership before sending again. A returned record is still checked
against the followed incarnation, and a returned leader view is checked against the observed tenure.
While nothing changes, a waiting barrier sends nothing. A barrier that knows no leader, or whose
leader changes while it waits, wakes on the election and moves to the new leader's view. Its
deadline is the only timer for a bounded request. Every wake checks the current leader tenure,
required process incarnations and fixed revision. [Application
Progress](./interconnect.md#application-progress) describes the exchanges and the progress slots
they hold.

A required incarnation whose record, held report or query reply shows that it failed to prepare the
barrier's runtime revision, or a later one, and has not prepared it since, ends a prepared or ready
barrier at once with that node and its reason, instead of leaving it to the deadline. The command
answers with them, and a later success of the node replaces the failure in its record.
An authoritative barrier reads no runtime failure. The HTTPS listener barrier of a VHOST change reads
each incarnation's latest listener installation instead: one made for the barrier's revision, or a
later one, completes the incarnation when it installed and ends the barrier at once with that node
and its reason when it failed, and an earlier one, or none, leaves the incarnation pending.

A required incarnation that runs no graph, because it could not build the graphs of the barrier's
runtime revision or of a later one, has nothing to do for that revision, and never runs it. It
completes a prepared, a ready and an HTTPS listener barrier, so it holds up no change of the nodes
that run graphs. A revision it has not refused may give it graphs, so a barrier of a later revision
waits for it until it prepares that revision or refuses it. It applies the authoritative revision
like any other node, and an authoritative barrier waits for that.

A subscription refused for incomplete runtime readiness uses the same barrier to watch for
readiness of the revision it checked. A reported failure keeps that node pending until it reaches
readiness or leaves the live set. The watch follows progress and membership events. It ends when
the notice is sent, the registration is replaced, the subscription opens, or the session ends. See
[Refused Opens And Their Announcements](client-session-protocol.md#refused-opens-and-their-announcements).

A `DESCRIBE` that asks a node for the counts of a unit the node has yet to install uses it as well.
It waits for the nodes it asked, and no others, to prepare the revision its counts were planned by,
and then asks again. The wait has no deadline. It ends early when one of those nodes failed to
prepare the revision, waits no longer for one that left the live set, and ends with the command when
that is cancelled or its session ends. See [Summaries In
DESCRIBE](state-inspection.md#summaries-in-describe).

A coordinated reset of WASM guest state uses an authoritative barrier among the nodes that own the
state. Before the leader asks these owners to act on a phase of the reset it has committed, it waits
until each of them has applied that phase. The wait ends with the reset's gate, and an owner that is
still behind then acts on the phase on its own. See [Coordinated
Reset](wasm-state.md#coordinated-reset).

Runtime activation has two explicit phases. First, every required node applies the authoritative
models, schedules, clocks, resource bindings, and stopped or running lifecycle state and reports
`prepared` for that revision. Only after the preparation barrier may running-domain ingestors and
listeners start. Each node then reports `ready`, and success waits for the readiness barrier. This
prevents an ingestor from publishing into a peer that still has the preceding graph. A hostname that
the revision passes from one domain to another stays with its previous owner through the first phase.
Each node hands it over at the start of the second, once the next owner's ingestors run there
([Hostnames That Pass Between Domains](./execution-plans.md#hostnames-that-pass-between-domains)).

A command whose committed change waits for every live node waits in rounds: `START`, the applying
step of a committed transaction and the visibility of the transaction's finished outcome. Each
round's barriers wait until their deadline, the node-unavailability timeout followed by the
cluster's readiness propagation bound. A round whose barrier reached its deadline with a required
incarnation still short of the revision is followed at once by the next one. `START` and a model
step apply the committed state again first, and the next round's barriers wait again, woken by what
they wait for. No pause runs between two rounds, so a node that catches up while the leader is
between two rounds is seen by the next one. The leader reads its leadership before each round; once
it no longer leads, `START` answers with a redirect and a commit with `LeadershipLost`, and the
leader that resumes the change waits for it. An election does not cut a round short: its barrier
follows the new leader's view until it completes or reaches its deadline. A barrier whose deadline
cannot be represented as an instant fails the command instead of beginning another round.

These barriers belong to commands. The ownership move a stopping node asks for during graceful
shutdown is not a command, and the stopping node's shutdown timeout bounds it. Each unit it moves
activates once the live participants of the unit's hold have prepared the revision, and the other
nodes complete the revision through their own installation; see
[Moving The Node's Units](./shutdown.md#moving-the-nodes-units).

Revision progress is cumulative. If a newer runtime revision arrives while a node is waiting at
either barrier, that node applies the newer coherent state instead of waiting to finish the older
revision first. Preparing or becoming ready at the newer revision also completes every earlier
revision for that process incarnation. This lets a newly admitted process catch up to the current
state without forming a cycle with peers that entered adjacent revision barriers before it joined.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant R as Raft state
    participant A as Node A incarnation
    participant B as Node B incarnation
    C->>L: command + execution reference
    L->>R: admit semantic effect
    R-->>L: committed revision
    par prepare exact revision
        L->>A: apply authoritative state
        L->>B: apply authoritative state
    end
    A-->>L: prepared(revision, incarnation)
    B-->>L: prepared(revision, incarnation)
    par activate ingestors/listeners
        L->>A: activate
        L->>B: activate
    end
    A-->>L: ready(revision, incarnation)
    B-->>L: ready(revision, incarnation)
    L->>R: retain terminal outcome
    R-->>L: outcome visible on live set
    L-->>C: OK + same execution reference
```

The barrier targets the command's authoritative revision and required effect. Later changes in an
unrelated domain do not move that target. Local observations never repair state as a side effect;
recovery and application owners perform repair before declaring readiness.

### Waiting for another node's part

Every node also applies each committed revision in the background, and that application waits at the
same two barriers. Suppose one of three nodes cannot swap a processor. The other two have prepared
the revision, and their preparation barrier ends with the first node's failure. They did their part,
so starting over would change nothing.

Such a node waits instead, with no deadline and no retry timer. It follows the same records through
every failure they report, and goes on with the revision once all live nodes prepared it, or made it
ready if this node already did. It waits the same way after a barrier that ended at its deadline. An
election or a change of the live nodes makes the wait look again, and ends it only when nothing is
left to wait for. A newer commit ends the wait too, because the node then applies the newer
revision. The node that failed keeps retrying on its own reconciliation cadence, so the change
completes on every node as soon as one of its attempts succeeds.

A node that cannot build the revision's Models into a graph retries nothing, because only [the next
change](./control-plane.md#the-registry-view) can help it, and that change ends the others' wait as
well. If it runs no graph at all, it [has no part](#all-live-node-barriers) of the revision, and no
node waits for it.

## Transactions

[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) defines the frozen
step plan, required and actual pause scopes, applying progress, and historical report. This chapter
defines when each authoritative effect and its runtime application finish.

`BEGIN` creates an `OPEN` transaction for one existing selected domain. A queueable statement is
validated by planning the ordered candidate formed by the existing prefix, then durably appended
with its request reference, expected position, admitted result, stable operation metadata, and
identified preview revision. The plan uses one captured set of relevant control-plane inputs and the
exact execution-step segmentation used at commit. Queue success means validation and staging only.
It does not replace a live graph, start or stop a domain, install a resource, or engage a runtime
gate. Other sessions continue to see the committed configuration. Retrying the exact append returns
the retained admitted result and preview without touching the transaction. Finishing the
transaction keeps the request identity and admitted result of every statement it accepted with its
tombstone, so the exact append is still answered with its admitted result after the transaction
committed, failed, reverted, or expired, while an append it never accepted is refused.

`COMMIT` first computes a side-effect-free complete preview from replicated content and a new
coherent snapshot. Its admission validates the identified basis and atomically freezes the report,
ordered plan, and captured inputs before changing the transaction to `COMMITTING`. A commit may name
the identity it expects to apply, which a client obtains from an accepted append or from inspecting
the transaction. A stale basis leaves the transaction `OPEN` and returns a typed refusal naming both
the expected and the current identity, so the caller can decide again against the transaction as it
is. That refusal is part of the recorded outcome, so recovering the same request by its reference
still names both identities rather than only reporting that the commit failed. Reading a transaction through inspection is itself side-effect-free: it changes no binding,
domain, activity time, or queue position. `DESCRIBE TRANSACTION` is such a read, so it records no
execution: repeating the request under the same reference reads the transaction again rather than
returning a retained result, and it completes as soon as the report is read. Consecutive model mutations are one frozen step;
lifecycle, domain, and resource statements each end a model run and form their own step. Durable
effect progress changes the retained step from unattempted to applying, while completed application
records applied or failed separately. A step whose authoritative write is committed remains applying
until activation, handoff, drain, ingestor readiness, lifecycle work, and command-owned gate release
are complete. Only then can the next step advance. The transaction becomes `COMMITTED` after the
final application record and terminal visibility barrier.

For a transaction containing a WASM state reset, the frozen preview describes the planned reset
effect, while the retained actual step separately records quiescence engagement and whether
application completed. `DESCRIBE TRANSACTION` renders those same typed facts in text or JSON; an
uncertain engagement remains uncertain on inspection. `SHOW WASM PROCESSOR <processor> STATE` is a
separate read-only observation of the current scheduled lifetime and owner checkpoint progress. Its
client outcome carries the typed state inspection envelope beside the text message, and reading it
does not advance checkpoint durability or change a retained command outcome. `FORMAT JSON` renders
that same envelope as JSON while retaining it in the client outcome. `DESCRIBE WASM PROCESSOR`
prints the per-unit summary as text only.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session
    participant R as Raft transaction
    participant E as Effect owner
    C->>S: statement + reference + expected position
    S->>S: validate against staged prefix
    S->>R: append semantic statement
    R-->>C: staged OK
    C->>S: COMMIT + execution reference
    S->>R: OPEN -> COMMITTING
    loop each ordered step
        S->>E: prepare and apply
        E->>R: durable effect progress
        E->>E: activate, drain, release gates
        E->>R: application complete
    end
    R->>R: record COMMITTED outcome
    R-->>C: terminal commit result
```

A leadership change resumes a `COMMITTING` transaction from its recorded applying step and frozen
plan. It does not replan, repeat a completed effect, or advance past an incompletely applied effect.
An engaged domain pause belongs to that applying step until its mutation owner releases it and
the resumed runtime state becomes usable. A refused resume proposal keeps the step recoverable;
it cannot finish the transaction or release its mutation lease while leaving the domain paused.
This cleanup boundary applies to successful steps and definitive application failures alike.
A step whose coordinator paused the domain and stopped before publishing the step's effect is not
yet applying, so the coordinator that runs it again finds the pause engaged. It adopts the pause as
the step's own, as recorded engaged quiescence, drains it, and validates the frozen inputs against
the domain as that pause left it. Every outcome of the step, a planning-input refusal included,
then releases the adopted pause under the transaction's lease before it is recorded.
A reconnecting commit waiter attaches to the transaction and continues waiting for that terminal
result. A definitive failure records one `FAILED` outcome, the failing step, and the committed
prefix. The final operation and topology report remains with the transaction tombstone until the
configured retention boundary.

## Effect-specific completion

Domain, user, resource-catalog, model, and lookup creation waits for authoritative visibility.
Stopped domains and empty graphs still apply their definitions on every live node. Hash-map lookup
creation also waits for local resource loading and index construction, so its first `LOOKUP` may be
issued immediately after success. A malformed source resource fails the creating command.

Model creation, alteration, and removal waits for the classified quiescence and activation work.
Dynamic changes preserve live execution, entity changes drain only affected entities, and topology
changes pause and drain the domain. Success follows schedule application, ownership handoff, runtime
readiness, and gate release. A no-op reapplies the current required state before returning.

`START` waits until every listener and assigned ingestor has completed its startup boundary. It is
a lifecycle command of its own, not an internal transaction: the one write that starts the domain
records its revision in the command's execution, so a coordinator that resumes the applying `START`
waits for that revision instead of starting the domain again, and one that finds no revision
recorded checks, places and commits the start afresh
([Starting A Domain](./control-plane.md#starting-a-domain)). `STOP`
waits, with no limit of its own, until the domain's work in motion has come to rest, then for
remote ingestor and listener teardown, including when it stops the cluster's last running domain,
for the last state write of every deduplicator and window branch it ends, for the last checkpoint
of every materialized relay and Kafka domain offset, written once the tasks that change it have
ended, and for every node's report of what its teardown cut. Its answer says how the stop ended
and what it cut, as text and as a typed stop report; the durable command record keeps both, so a
retry under the same execution reference recovers them. A `STOP` whose `ENFORCE AFTER` acts ends the
tasks at once; one whose `CANCEL AFTER` acts fails with the cancelled answer. See [Stopping A
Domain](./domains-and-time.md#stopping-a-domain).
`SYNC` waits, with no limit of its own, until every partition of the domain is as safe as the
statement asks, then until a majority of the cluster confirms that the node that ran it still leads.
It is no durable command. The leader runs it in memory and under no lease, and records neither the
request nor the outcome, so repeating its execution reference runs it again. It fails when it is
called off, when its request is cancelled or its session ends, when the domain begins to stop, when
leadership moves, and when a partition can no longer reach the level. Its answer says how far each
partition came, as text and as a typed sync report. See [Saving A Domain On
Request](./domains-and-time.md#saving-a-domain-on-request).
A `DROP` of an entity that runs on nodes, alone or in a committed transaction, waits for the
revision that drops it to be applied on the live nodes, then collects what each live node
discarded as it destroyed the entity. A node that still answers a hostname through a dropped
ingestor, until another domain's ingestors take the hostname over, has not applied the drop yet. The
answer names a node as not reporting if it missed the
domain drain deadline, left or restarted, or replaced the earlier collected report during a later
drop. For each dropped entity, the text and typed drop report say what was discarded and that its
state was removed. The durable command record keeps both. A step that drops an entity and creates
it again waits for no report of it. Each completed drop step retains the revision that dropped its
entities and their names in statement order. When leadership changes before the command outcome is
recorded, the successor collects the same report using those revisions, even if the transaction
already finished. Nodes may include the drop in a later installation. The collection ends at the
transaction's completion revision so a later command's discards cannot enter this report.
Paced-domain clock authority is part of the same revision. TLS-changing model effects wait for
every affected listener to install the configuration. Each node installs the TLS VHOSTs of a
runtime revision before it reports that revision prepared, records the installation with it, and
the command then confirms the installation on every live process incarnation through a barrier over
their progress records. A failed installation fails the command. A batch
that did not pause is rolled back by the same record that stores the failure, and the command waits
until every listener presents the restored certificates; a paused batch keeps its committed models
like any other activation failure. See
[The `DYNAMIC` TLS Refresh](./resource-versions.md#the-dynamic-tls-refresh) for what the listener
presents and when.

An upload is complete after the entire declared body is admitted, its archive and manifest verify,
and the exact digest is atomically installed on every live node incarnation. A complete admitted
upload continues after caller disconnect. An interrupted partial body has not admitted an effect
and may be retransmitted with its identity. The final result reports one assigned version and the
same upload identity. Resource descriptions expose current per-incarnation installation diagnostics
for observation, rather than serving as an extra completion step.
[Resource Versions And Bindings](./resource-versions.md#version-lifecycle) defines how the live
set is derived, how nodes that join while an upload applies are included, and what a completed
version may be bound to.

Cordon and uncordon wait for the eligibility change to become authoritative. Drain and relocation
wait for ownership transfer, destination activation, source drain, and handoff release. Node removal
waits for membership and all resulting schedules to become authoritative and usable.

## Disconnects, deadlines, and recovery

The gRPC and WebSocket transport loops keep control frames, server events, subscription delivery,
and close detection moving while an ordered command worker waits. Disconnecting either transport
ends the session's waiters. An unclean end releases the session's transaction binding, and a clean
close with no request in flight reverts the open transaction bound to it. Service-owned command,
commit, and fully admitted upload tasks keep running. [Client Session
Protocol](./client-session-protocol.md) defines how a client recovers each of them by its identity.

```mermaid
sequenceDiagram
    participant C1 as Original connection
    participant S1 as Leader before change
    participant R as Replicated progress
    participant S2 as Current leader
    participant C2 as Reconnected client
    C1->>S1: command + stable reference
    S1->>R: admit and begin applying
    C1-xS1: disconnect / deadline
    S1-xR: leadership lost
    R-->>S2: applying effect and progress
    S2->>S2: resume remaining application
    C2->>S2: same command + same reference
    S2->>R: join existing execution
    S2->>R: record terminal outcome
    R-->>C2: exact retained result
```

A caller deadline limits that caller's wait. It does not cancel admitted work or create a terminal
failure. Clients preserve the same reference through redirects, reconnects, and uncertain transport
outcomes. An expired reference produces an explicit result and never causes automatic re-execution
under a new identity.

Ending a caller's wait and ending an operation are two different things. A caller deadline, a closed
session and the protocol's `CancelRequest` end only the wait for an admitted durable command.
`CANCEL '<id>'` ends the waiting operation itself, and `ENFORCE '<id>'` forces it through; both name
the operation by the execution reference its command was sent under, and act from any session. A
`SYNC` is not durable, so a closed session or a `CancelRequest` ends it as `CANCEL '<id>'` does, and
`ENFORCE '<id>'` refuses it. [Ending A Waiting Operation By
Hand](./domains-and-time.md#ending-a-waiting-operation-by-hand) owns the two commands.

The public behavior is specified in
[Plexus command completion](https://github.com/nervix-io/nervix/blob/main/docs/specifications/plexus-command-completion.md).
The corresponding public scenario inventory is maintained in the repository's command-completion
acceptance ledger.

## Language completion

Interactive language completion derives its expectations from the composed top-level Plexus
grammar. Kinded endpoint, codec and connector heads are offered as one item, such as
`HTTP ENDPOINT`, `WIRE JSON CODEC` or `KAFKA TOPIC INGESTOR`. Once selected, only that kind's body clauses and
reference kinds are offered. Clients do not merge independent statement parsers' suggestions.
The [statement-head contract](architecture.md#statement-heads-and-body-properties) defines those
boundaries; the [CLI completion guide](client-tools-cli.md#completion) describes cursor edits
and transaction-aware choices. [Visual Creation And Shared
Completion](./visual-creation.md#text-completion) describes how the server resolves these
expectations and the console's typed choices.

Inside an option block, the composed grammar offers the declared names the current block can
still accept. After `ALTER HTTP CLIENT orders SET CONFIG {`, it can offer `timeout_ms` in its
exact lower-case spelling. Once that key is present, it offers the remaining keys instead.
Declared quoted driver keys keep their quotes in suggestions. Delegated namespaces expose an
expectation for a property name. Closed emitter mappings offer the names for the selected emitter
and signal. See the [option-name contract](architecture.md#names-inside-option-blocks).

These authoring requests remain available while an earlier administrative command is pending;
they do not acknowledge or complete its effect. Command completion above retains its durable
execution-reference and readiness contract.

## Parameter Changes

`ALTER CLUSTER SET` uses ordinary durable command admission and exact recovery. Its effect records
the applied parameter revision in the same replicated write as the publication, before a terminal
result. Recovery waits for current runtime readiness rather than repeating a published change.
The successful response covers the live participants of the existing readiness barrier; unavailable
nodes adopt the current live publication when they return.
