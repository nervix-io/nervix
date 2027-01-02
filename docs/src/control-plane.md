# Control Plane

*Plexus, the Nervix graph definition language.*

The control plane is where Nervix applies strong consistency.

It is responsible for:

- storing Plexus models
- validating references, compatibility, and placement claims
- computing domain schedules
- tracking domain lifecycle
- handling cluster coordination
- exposing control operations like `SHOW CREATE`, `DESCRIBE INGESTOR`, and `SHOW CLUSTER STATUS`

The most important property is that control-plane state is authoritative. A runtime node only exists because the control plane says it exists.

Control-plane loops follow the [event-driven wait contract](data-plane-concurrency.md#event-driven-waits).
They subscribe before reading committed state, activation progress, or the peer conditions
they need. Explicit deadlines remain part of the wait when time affects the decision.

Session admission consumes pure statement-routing decisions for request-domain, existing-domain,
leader and persistence requirements. These decisions depend only on typed statements; the session
edge performs registry reads and dispatch. `DESCRIBE CLIENT` requires an existing request domain
and reads its committed declaration without leader or persistent-command admission.

Execution graph configuration is part of this control-plane state. Plexus models, domain schedules, and lifecycle transitions are persisted with strong consistency guarantees before runtime nodes execute them. The committed schedule becomes an in-memory typed execution revision at the application boundary; [Execution Plans](./execution-plans.md) describes its installation and recovery.

The control plane commits each parametrizer's declaration and the partition layout used in its
domain's schedule. The registry validates that relays and processors use compatible parametrizers
and that entry routes can build the declared keys. The schedule assigns the units that will serve
those partitions. The data plane applies that layout as keyed records arrive. See
[Parametrization](./parametrization.md#from-the-statement-to-the-running-graph).

Schedule planning counts on the members whose recorded run is not lost, and captures the voters among
them, each under its current run, separately from destination candidates. A run's loss is the
committed verdict [Judging A Run Lost](./interconnect.md#judging-a-run-lost) describes; gossip
liveness is no input. A node's current run is the one its committed record names, or a later one
that answered this node's probe. Candidates exclude lost, silent and terminating runs and the
captured consensus cordons. Revalidation uses the same composed candidate set. A cordoned former
owner beginning to terminate leaves that set unchanged, while its loss or replacement incarnation
still invalidates the plan. The consensus publication fence independently checks the captured
membership, cordons, node records and loss verdicts.

Consensus announces changes to committed cordons, node records and loss verdicts through the
placement-input watch. Node-record publication, runtime admission, failure detection and the
loss judge use it to read the new committed facts. Membership and leadership come from the
separate Raft topology watch.

In practice, the control plane covers:

- domain creation and selection
- model creation and deletion
- scheduling decisions, including named corridor and domain-wide placement rules and the node rules
  that select the cluster nodes runtime nodes may run on
- explicit node removal with `DROP NODE <node_id>`
- node cordon and uncordon with `CORDON NODE <node_id>` and `UNCORDON NODE <node_id>`
- node drain with `DRAIN NODE <node_id>`, which cordons the node and moves scheduled graph nodes away one at a time
- explicit relocation with `RELOCATE <selection> ONTO NODE <node_id>`, which moves a selected subgraph onto a named cluster node, and `DESCRIBE RELOCATION`, which shows the plan without executing it
- the continuation secret that seals state inspection continuations, committed by the leader's maintenance and replaced with `ROTATE CONTINUATION SECRET`
- primary and replica assignment
- Kafka `OFFSET BY DOMAIN` partition-to-instance assignment and rebalance
- domain `START` and `STOP`

This is the part of Nervix where Raft-backed consistency matters. It keeps cluster-wide definitions coherent.

## Durability And Recovery

Reconciliation cadences, retry delays and local concurrency are node capabilities. Scheduling and
application-health probing use the immutable settings of their node incarnation. Membership
reconciliation wakes when the live admission candidates, Raft topology or committed admission
fences change. A leader advances a newcomer from learner to voter as soon as its log has caught up.
If an attempt times out, the leader can retry when membership commits, the learner makes replication
progress, or its replication link returns. The mutation deadline still bounds each attempt.

Resource replication wakes when a version or replica status commits, node availability
changes, leadership changes, or an in-flight upload installation ends while the leader waits to
recover it. Only a failed copy with no recovery notification uses the node's resource replication
retry interval. Resource replication keeps its independent concurrency bound. The leader's
maintenance has no cadence, as [The Leader's Maintenance](#the-leaders-maintenance) describes.
[Node Settings](node-settings.md#control-plane-and-session-capabilities) owns the declarations,
defaults and inspection of these capabilities.

Coordination guarantees use the committed parameter record: forced-recovery budgets, handoff
reconciliation polling and readiness propagation. An operation captures its
applicable values at admission. A polling tick never restarts or extends the operation's deadline.
An entity gate, a paused domain's drain, a backup cut's drain, a DROP's report, a STOP's drain, a
STOP's report and a SYNC ask every node they wait for at once, and each node replies, or announces
its reading, as soon as it reaches the state they wait for. An exchange an operation sends
waits for its peer for as long as the peer lives, bounded only by the operation's remaining budget, as
[Liveness And Deadlines](./interconnect.md#liveness-and-deadlines) states. Startup subscribes to
gossip when it needs settings from a running peer and to committed parameter changes when it needs
its own copy to catch up. Both waits end on shutdown. A new cluster's first node fails startup with
the underlying error if it cannot prepare the cluster signing key.

A control-plane mutation returns its semantic result only after Raft has committed it and the
leader has durably applied it. The applied write stores the changed semantic records together with
its final log position, membership, transaction progress, and revision. Recovery therefore finds a
complete applied range or replays its committed entries; it never reconstructs an acknowledged
command from a partial state-machine update.

[Errors And Diagnostics](./errors-and-diagnostics.md) owns how validation and planning failures
accumulate context and become client diagnostics. This chapter owns the command's durability and
transaction outcome.

Consensus uses a dedicated database and journal under `<node-data-directory>/consensus`. Runtime
state remains in the node database at `<node-data-directory>`, so consensus synchronization does not flush or
wait behind data-plane journal writes. The registry keeps no stored copy of the graph definitions:
consensus is their one durable home, and the registry is a view built from it (see
[The Registry View](#the-registry-view)). The full durability boundary, append-stream pacing, log
reader bounds, retention policy, snapshot lifecycle, storage layout, and operator settings are
defined in [Consensus Storage And Replication](./consensus-storage-and-replication.md).

Observers see a coherent state revision only after durable success. Change notifications identify
committed revisions and may coalesce intermediate revisions; readers retrieve a coherent current
view. A storage or transport error can arrive after the durable write completed, so it does not
prove that the command was uncommitted. Persistent administrative requests keep the same execution
reference across an uncertain result and join the admitted execution or retrieve its retained
terminal result.

Each node applies a published cluster revision once. A revision at or below the one it has already
applied carries nothing newer and is ignored, and the first revision a node sees always applies. No
revision value is reserved to mean that a node has applied nothing yet, so every revision a cluster
can publish, including the largest one, still suppresses the stale revisions that follow it. A
revision whose application fails is not recorded as applied, so the node applies that revision again
instead of treating the failed attempt as its current state. A revision that hands a hostname from
one domain to another is recorded once the hostname passed on this node ([Hostnames That Pass
Between Domains](execution-plans.md#hostnames-that-pass-between-domains)).

### The Registry View

The registry holds every domain's Models and active graph as one admitted revision holds them, with
that revision's committed cluster parameters, and nothing else. A node publishes no view until it
has caught up with a majority since it started: its runtime admission proves a strict read through
the leader, applies the log up to it, and only then builds the view of the state it applied. The
view replaces the previous one in one step, so a reader always sees one revision, and every domain
that revision no longer holds is gone from it. Building a view rebuilds, one domain per
cooperative unit, only the domains whose Models changed; every other domain keeps the graph the
previous view built. A view is never replaced by one of an older revision, nor by one of the same
revision, however the installations that built them interleave.

Before its first view, a node keeps serving what recovery needs: Raft, the interconnect, the cluster
status and the listeners. It makes no graph decision. A read command that answers from the
registry waits for the view; `SHOW CLUSTER STATUS` answers at once and leaves out the node-rule
judgements it cannot make yet, and completion and choices report their lookup failed. Decisions the
leader plans from committed inputs build the graph of those inputs' Models, taking the view's graph
when it holds exactly those Models.

A node is not ready before its first view: its `/readyz` answers 503 until it has published one. A
cluster with no domains has a view too, an empty one, so its nodes become ready like any other. A
node that has published a view stays ready while it runs, whatever a later revision holds.

The committed Models of a domain that do not build into a graph fail the installation that reads
them. A cluster can hold such Models when a node runs a version whose rules are stricter than those
of the version that committed them, as during a rolling update. One view holds every domain, so one
domain that does not build keeps the whole revision from being installed on that node:

- A node that has published a view keeps it and runs the graphs of the revision it had.
- A node that has published none, because it has just started, runs no graph and is not ready.

A build reads nothing but the revision, so building the same revision again would fail the same way.
The node tries again when the next change commits, and never on a timer. It logs the domain and the
reason once, and again when either changes.

The `[graphs]` section of `SHOW CLUSTER STATUS` says which revision's graphs the answering node has
loaded, and the domain that kept it from loading a newer one. `[warnings]` gives the reason:

```text
[graphs]
- node=node-3 loaded_revision=none refused_revision=43 refused_domain=orders
[warnings]
- node 'node-3' has loaded no graph: domain 'orders' does not build: <reason>
```

The section describes the answering node alone, so ask the node in question. The `[schedule]`
section lists each scheduled unit's owner and assigned replicas; when a unit keeps replicated state
and the committed schedule assigns fewer replicas than the committed `RUNTIME_STATE_REPLICA_COUNT`,
its line appends `requested_replicas=<n>` immediately after `replicas=<...>` (units that keep no
replicated state, such as non-materialized relays, never carry `requested_replicas=`). On a
single-node cluster with the default replica count of `1`, stateful units report
`replicas=- requested_replicas=1` as a status fact without repeated log spam. The same facts travel
in the typed result of the command (`ClusterStatus.under_replicated_units`), described in [Cluster
Status](client-session-protocol.md#cluster-status), and are counted per domain by the
`nervix_placement_under_replicated_units{domain}` gauge.

#### A Node That Runs No Graph

A node that started with committed Models it cannot build answers, votes and applies the log, and
runs nothing. To everything that runs graphs, the cluster treats it like a node that is down, so the
others keep running and changing their graphs without it:

- **Changes.** The node tells the leader which revision it refused, in its [progress
  record](command-completion.md#application-progress). A change waits for every live node to apply
  it, and this node has nothing to apply for a revision it refused, so the change does not wait for
  it any longer.
- **Placement.** The scheduler gives it no work and no replicas, and moves the work it owned to
  nodes that run graphs, as it does for a [lost run](#planned-ownership-handoffs-and-failover). A
  unit with a live replica continues from it. A unit without one starts again on another node
  without the state the node holds. The records other nodes send to a relay it still owns wait there
  until the move, and then go to the relay's new owner exactly once.
- **Branches.** The owner of a [parametrizer
  partition](interconnect.md#parametrizer-partition-decisions) answers a record once every follower
  knows its branch, and waits for no follower that runs no graph. The records of a partition this
  node owned wait until the partition has moved.
- **Clocks.** It produces no domain clock.
- **Backups.** A [backup](./backup-and-restore.md) asks only the nodes that own state of its domain in
  the committed schedule. This node is given no work, so a healthy domain is backed up without it.
  While the schedule still places state of the domain on it, its refusal fails the backup.
- **State reads.** A [read of the state](state-inspection.md#refusals) of a unit this node still
  owns is refused as `owner_unavailable` until the unit has moved.
- **Leadership.** It still votes, so an election can make it the leader. A leader without graphs
  moves no work and answers a committed change of a graph as failed, so it asks the voters to elect
  another node: the first in name order that is live, is not stopping and has reported that it runs
  graphs. Every node reports its progress to a new leader at once, so this follows the election
  directly. If that node does not win, the others elect a leader once their election timeout has
  passed, as after a leader's crash.

This lasts until the node prepares a revision that builds, and then it takes work like any other
node. Two things bring that about:

- A change of the refused domain that leaves Models this node can build. Only a leader that accepts
  the domain as it is can commit one. The refusing node then loads every graph without a restart.
- Starting the node on a version that accepts every committed graph.

While no voter runs graphs, nothing could take the work and no other leader could do more, so
everything stays where it is.

### The Leader's Maintenance

Every node runs the leader's maintenance, which never polls: it sleeps until an input changes what
it would do, or until the exact instant something it read becomes due. A node notices its own
leadership changing from the Raft topology watch, which reports each election. It then clears the
transaction bindings it holds, because only the leader routes transaction commands and only for its
own tenure. A leader resumes and expires work only once this node has published the registry view
of an admitted revision, which every resumed command and commit can read; the publication of that
first view wakes it.

On the leader, the maintenance also wakes when a transaction change commits, a command execution
changes, the committed cluster parameters change, a restore archive arrives on this node, this
node's application progress changes, or a resumption or recovery it started ends. A leader whose
committed state holds no continuation secret, as a newly formed cluster's does, commits one: 256
random bits that seal [state inspection continuations](state-inspection.md#sealing). The first
secret committed wins, so a later leader that finds one installed changes nothing, and a leader
whose write was refused tries again when what refused it clears, as below. Without such an input it
wakes only at the earliest instant something it read becomes due:

- the inactivity deadline of an open transaction, `TRANSACTION_IDLE_TIMEOUT` after its last
  activity;
- the instant a transaction tombstone ages out, `TRANSACTION_TOMBSTONE_RETENTION` after the
  transaction finished;
- the instant the oldest entry of the command history ages out: a finished command's retained
  result `COMMAND_RETRY_VALIDITY` after the command finished, and a command's tombstone
  `COMMAND_RETRY_VALIDITY` after its reference was issued;
- the end of the retry validity of an applying restore whose archive this node does not hold.

An idle transaction therefore expires at its deadline. A pass reads only the work that is due,
through the indexes consensus keeps of open transactions by inactivity deadline, committing
transactions and finished transactions by the instant each finished, so it never reads every
retained tombstone.

A new leader resumes every command a previous leader left applying, and recovers every `COMMITTING`
transaction, as soon as it is elected. A resumption first waits for any attempt that still owns the
command's execution reference, and never skips the execution. The attempt that admits a commit
holds the transaction's executor from before the transaction is committing until its execution
ends, so the recovery that the committing transaction wakes never runs a commit in place of the
attempt that admitted it. A recovery first waits for any commit attempt still running the
transaction, holding no permit, and only a transaction that is still committing then waits for one
of the `--control-plane-transaction-recovery-concurrency` permits in the order the recoveries asked
for them, so a lower concurrency delays recoveries and skips none, and a session's own commit holds
back no other recovery. A restore whose archive this node does not hold waits for its client to
send the archive again, as [Restoring A Backup](#restoring-a-backup) describes.

A failed step waits for what can clear it. A leader without a confirmed write lease, such as one cut
off from the majority, attempts no maintenance write and logs nothing on a timer: it waits until
consensus confirms its lease again or another node leads. A retained log without room for a write
holds the maintenance's writes until a purge or truncation makes room. A recovery whose domain drain
spent its `DOMAIN_DRAIN_TIMEOUT` starts again at once. Any other failed step runs again when one of
the inputs above changes. An expiry, a tombstone removal, a history reclamation, a commit recovery
or a resumed command that fails in one of two ways is reported once, as an error, and never retried
by the tenure that saw it: a failure that only a defect in Nervix can cause, such as recorded commit
progress that contradicts its plan, a commit or maintenance task that panicked, or consensus
answering a write with a response of the wrong kind; and a failure of consensus storage. Its work
stays where it stopped until a later leader tenure or a restart takes it up. A resumed command keeps
the consensus failure beneath the outcome its client would see: when consensus refuses the record of
its outcome, or the recovery of an orphaned domain pause it needs, the command waits for log room or
is reported and parked as above, while its client still sees it applying.

## Replicated Plexus Transactions

Plexus command grouping is explicit. `BEGIN` creates a Raft-replicated control-plane transaction and
returns its id. Following eligible statements are preflighted and then appended to that transaction
in written order; `COMMIT` applies them and `REVERT` discards them. `BEGIN` inside an active
transaction is rejected, as are `COMMIT` and `REVERT` without one. A request containing multiple
statements outside an explicit transaction is rejected instead of becoming an implicit batch.

A transaction belongs to exactly one domain. `BEGIN` binds the transaction to the session's
selected domain, which must already exist; without a selected domain, or with one that does not
exist, `BEGIN` fails and no transaction is opened. Every statement queued afterwards must select
that same domain, and a statement submitted for another domain is rejected without changing the
pending count. A transaction therefore cannot create the domain it configures, and cannot span
domains.

The cluster owns the transaction, not the TCP or WebSocket connection. Its owner, timestamps,
state, structured semantic statements, and commit progress are replicated. The original statement
source is retained for display, but execution never reparses that text. `BEGIN`, queueing,
`COMMIT`, and `REVERT` are leader operations; clients transparently follow the normal leader
redirect, including for the initial `BEGIN`. [Transactions Over The
Protocol](./client-session-protocol.md#transactions-over-the-protocol) describes how a transaction
travels over the client session protocol and how clients recover its requests exactly.

A transaction is `OPEN`, `COMMITTING`, or finished as `COMMITTED`, `FAILED`, `REVERTED`, or
`EXPIRED`. A client retains the transaction id and attaches it after reconnecting. Attach is
restricted to the authenticated owner. Attaching from a second live session takes over the
transaction, so the displaced session's next transaction operation reports that it was taken over.
The transaction reports the domain it is bound to, and an attaching or reconnecting session adopts
that domain as its selected domain. An unclean transport loss or leadership change leaves an open
transaction available for attach. Binding is leader-local soft state, so a leader that does not
hold it reports the session as detached; clients treat that as a routing condition, attach the
transaction again, and replay the command. A session that its client closes cleanly, with no
request in flight, reverts the open transaction bound to it on the leader; a revert the leader
cannot record leaves the transaction open until it expires.

Only the bound domain's replicated configuration effects may be queued:

- model `CREATE`, supported model `ALTER`, and model `DROP` statements;
- `REBIND RESOURCE`, as one atomic model-mutation batch;
- `CREATE RESOURCE` and `SET LABELS ON RESOURCE`.

`START` and `STOP` switch the domain's processing on and off and change none of its configuration,
so they never run inside a transaction. Queuing either is refused at once with
`START cannot be queued in a transaction; START and STOP run on their own, after COMMIT` (or the
same for `STOP`); the refusal consumes no operation number and the open transaction keeps every
statement it already holds. Each runs on its own as a lifecycle command under its own execution
reference: `STOP` as described in [Stopping A Domain](#stopping-a-domain), and `START` as described
in [Starting A Domain](#starting-a-domain).

Completion on the bound session resolves identifiers against the configuration the queued
statements produce, applied in written order, so a client is offered the models and resources its
own transaction defines and is no longer offered a model whose `DROP` it has queued. Only the
create and drop sequence decides a name, so an intermediate configuration that does not yet resolve
still completes. Sessions that are not bound to the transaction, including other sessions of the
same user, are offered committed configuration alone.
For a `REBIND RESOURCE ... FOR` list, completion further limits each kind to queued-result models
that bind the named resource.

Read-only `SHOW`, `DESCRIBE`, and `LOOKUP` statements are rejected at queue time. A single
`SHOW LABELS` request reads beside the queue. `CREATE DOMAIN`, `CREATE USER` and domain or
user label edits are administrative commands that run outside the transaction.
Session subscriptions, `UPLOAD RESOURCE`, `BACKUP`, `RESTORE`, `ROTATE CONTINUATION SECRET`,
`DELETE ... STATE`, `UPDATE ... STATE`, and node scheduling or membership operations (`CORDON`,
`UNCORDON`, `DRAIN`, `DROP NODE`, and `RELOCATE`) are also immediate, non-transaction content. Run
those statements outside `BEGIN`/`COMMIT`.

Queue admission is not a blind append. The leader replays the replicated transaction prefix into a
side-effect-free ordered plan, then checks the new statement against that plan. The planner uses one
captured set of domain, model, resource, schedule, placement, membership, and liveness inputs. It
simulates lifecycle and placement changes, resource declarations, and model candidates in written
order, with the same execution-step boundaries `COMMIT` uses. This catches such errors as duplicate
configuration, a missing `ALTER` target or field, invalid domain lifecycle, invalid external
bindings, and invalid UDF or schedule inputs before the statement is replicated. A successfully
queued model mutation reports the effective quiesce level of its complete consecutive model run at
that prefix. Extending the run can raise that level or make cancelling changes a no-op.
`REBIND RESOURCE` resolves its target and usages from that same prefix. `LATEST` and its impact are
provisional at admission and are planned again from the captured commit basis. All selected models
pass ordinary creation and external-resource validation before the one model step can commit.
[Resource Versions And Bindings](./resource-versions.md#latest-resolution) defines `LATEST`
resolution and the rebinding contract.
A rejected statement does not change the pending count or the transaction's activity time, so the
client can correct it and continue the same transaction. The admitted result is stored with the
statement. The same consensus update also stores its stable operation number and the report revision
for the resulting prefix. A report identity contains the transaction id, accepted queue position,
and a fingerprint of the coherent planning basis. An exact retry with the same request reference,
source, semantic statement, and expected position returns that admission and identity without
rerunning preflight or extending activity. A reused reference with different content is rejected.
Limits are checked before preflight.

Side-effect-free preview planning always reads the replicated semantic transaction content and one
coherent set of authoritative inputs. `COMMIT` requires a complete identified preview. Admission
validates its position and captured inputs, then stores the report, exact execution plan, and domain
mutation fence in the same transition to `COMMITTING`. A stale preview returns the typed refreshed
identity while the transaction remains `OPEN`; no gate or external effect has begun. Once admitted,
each step uses the stored decisions and captured inputs. A restart or new leader does not replan it
from newer configuration.

An eligible statement sent outside `BEGIN`/`COMMIT` applies through an internal transaction of its
own under the command's execution reference, with the same preflight, queue admission, and commit
admission. Each of those decisions is made against the coordinator's own observation of that
transaction, and a leader that resumes the applying command after a leadership change can open and
advance the same transaction meanwhile. A refusal therefore becomes the command's outcome only
while the transaction still stands where it was observed; otherwise the coordinator continues from
the recorded progress, as [Command Completion](./command-completion.md#lifecycle-and-ownership)
describes.

A `COMMIT` request may name the preview it expects to apply. The expected identity covers the
transaction id, its accepted queue position, and the whole planning basis, whether the client read
that identity from an accepted append or from an inspection. When the preview no longer describes
the transaction, the commit is refused with both the expected and the current identity, nothing
applies, and the transaction stays `OPEN` with its session binding intact. A client that decides to
proceed anyway commits again against the identity the refusal reported. A `COMMIT` that names no
expected preview applies whatever the transaction's own latest preview describes. Naming an expected
preview fences only a commit of a transaction the same request did not change, because an append in
that request moves the transaction past the preview the client is holding.

The plan records affected topology on both sides of every execution step. The before side retains
nodes and edges that the step drops or rewires; the after side records the graph that activation
will install. Edges distinguish configuration dependencies, normal delivery, message-error and
correlation-timeout routes, and materialized-state reads. Downstream pause traversal follows only
relations that can carry records or state effects, while the reported topology also retains the
configuration dependencies needed to explain those nodes. Parallel relations between the same two
nodes remain separate, and every node and edge retains all operations that contributed to it.

An entity pause names its branch coverage and the admission relays from the current
schedule. Shared relay gates and every member of an affected hard placement group are included in
that scope. Schedule entity swaps raise the effective scope to an entity pause, while a schedule
rebuild raises it to a domain pause before activation begins. A domain pause covers every execution
node in the before and after graphs. Changed, paused, force-flushed, ownership-moved, activated,
rebuilt, and state-reset nodes remain separate effects in the report; because engaging any entity
gate requests a domain-wide force flush, that flush effect covers the full current execution graph.
A VHOST TLS version change is reported as an HTTPS listener refresh activation of that VHOST, with
no paused subgraph and no rebuilt node.
Commit uses the gate plan and schedule delta captured for this report, so execution cannot silently
widen the planned scope with a second decision.

[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) is the full reference
for the operation, execution-step, and transaction report levels; typed pause scopes; topology and
attribution; preview freshness; actual engagement; and retained inspection.

An accumulated model run that already forms a complete graph receives the full registry, binding,
UDF, and scheduling preflight. Cross-model completeness may remain provisional only for the
unfinished final model run. An intermediate schema/codec mismatch or temporarily referenced model
may be repaired by a later statement in that same run. Once a lifecycle, domain, or resource step
ends the run, a later model run cannot repair it. Statement-local mutations must still be valid
against the prefix, and `COMMIT` requires every run to pass every check. This keeps coordinated
multi-model migrations possible without allowing a later execution step to make an earlier step
valid retroactively.

Within a transaction, each consecutive run of model mutations can mix `CREATE`,
`ALTER SCHEMA`, `ALTER WIRE ... SCHEMA`, `ALTER RELAY`, `ALTER JUNCTION`, `ALTER DEDUPLICATOR`,
`ALTER REORDERER`, `ALTER <CONNECTOR> <ENTITY> EMITTER`, `ALTER <CONNECTOR> <ENTITY> INGESTOR`, `ALTER REINGESTOR`,
`ALTER GENERATOR`, `ALTER PLACEMENT`, `ALTER <CONNECTOR> CLIENT`, and `DROP`. Nervix applies that run as one registry
mutation: all operations are applied in written order to one candidate model map, the complete
domain graph is built and validated once, from the result, and one atomic storage batch persists the
base-to-final result. The order of the operations never decides whether that graph is accepted.
[Transaction Quiescence](./transaction-quiescence.md#from-accepted-operations-to-execution-steps)
states which checks follow the written order. Drop/recreate and multi-ALTER sequences are therefore classified jointly; cancelling
changes can produce a no-op. A drop that the base-to-final diff keeps is a hard operation: it is
`DYNAMIC`, every node destroys the dropped entity at once with what it holds, and the answer reports
what was discarded, as the drop statements in the [Plexus Overview](plexus-overview.md) describe.
A failure writes nothing and does
not swap the active registry state. This supports coordinated wire-schema, internal-schema, codec,
relay, processor, emitter, ingestor, generator, placement, and dependent-node migrations without
exposing an invalid intermediate graph.

Other eligible statements apply individually. `COMMIT` records authoritative effect progress and
completed application separately and stops at the first definitive failure. A transaction remains
`COMMITTING` after a step's authoritative state is durable while runtime activation, ingestor
readiness, ownership handoff, or gate release is outstanding. It becomes
`COMMITTED` only after the final step is usable on the current live-node set and its outcome is
authoritatively visible. Its successful output is only the highest quiesce level actually executed
across the transaction; it does not repeat the individual command outputs.

The retained report starts with every frozen step unattempted. The authoritative effect transition
records that step as applying with its planned and actual impact, and application completion records
it as applied or failed. Operation summaries and before/after topology are independent of the
executable statement payload, so clearing statements at a terminal outcome does not erase the facts
an inspection reads. Reports use keyed header, operation, and step records. Topology graphs are
content-addressed, stored as bounded node and edge records, and shared by every report revision that
names the same content instead of being copied into one growing transaction value.

Those storage bounds do not narrow the public report. Raft log readers and snapshot transfer read
large stored ranges in bounded chunks, while inspection reconstructs every referenced operation,
step, node, and edge before returning one typed result. Text and JSON responses are not paginated or
silently truncated, including when an expanded report is larger than one Raft replication batch. A
client therefore budgets one response proportional to the accepted operation count and affected
graph; an encoding or transport failure yields no successful partial inspection.

Actual quiescence is an ordered engagement history, distinct from the frozen plan. Each attempt
records its request and then whether engagement was confirmed, definitively failed, or remained
uncertain; a confirmed cleanup records release. A request that ends unanswered, at the gate's own
deadline or with its connection, is uncertain when the remote node may already have engaged its
gate, so it contributes its possible scope to the executed aggregate.
A definitive failure before any engagement leaves the actual level `DYNAMIC`. If runtime activation
cannot perform the planned entity swap on a node, that node puts back what the swap had replaced and
the report keeps the entity attempt with the activation's failure; nothing widens into a rebuild.
Later validation, publication, activation, or leadership failure never erases engagement already
observed. The transaction result derives its aggregate from these actual histories rather than the
planned scopes.

### Inspecting A Transaction

Inspection reads one transaction's impact report and changes nothing about that transaction. It
reads either the transaction bound to the calling session or one named by identity, and may name a
positive one-based operation to read about. Inspecting by identity never attaches or takes over the
transaction, adopts its domain, touches its activity time, appends content, or moves its next queue
position, and it never overwrites the commit basis cached for a different attached transaction.
Ownership is the same check attach uses: a transaction belonging to another user is refused.

Which report an inspection reads follows the transaction's state. An `OPEN` transaction has no
frozen revision yet, so it is planned from a coherent read of the control plane and reports the
planning basis and completeness of that read. A repeated inspection plans again rather than joining
durable mutation admission, so two reads of an unchanged transaction agree because the inputs agree.
Inspecting a `COMMITTING` transaction reads the frozen revision its commit admitted, with the
actual outcomes its steps have recorded so far, including the step that is still applying. A
committed, failed, reverted, or expired transaction answers with the same frozen revision and its
recorded outcomes for as long as its tombstone is retained.

An inspection returns the whole report or an explicit refusal; it never truncates topology and never
mixes revisions from different reads. Naming an operation selects what a reader leads with and does
not narrow the report that operation belongs to. A refusal says which of these it is: the session
has no attached transaction, the identity is unknown or already reclaimed, the transaction belongs
to another user, the operation number is past the operations the transaction accepted, or the
transaction has no readable report, which is the state of one that ended before any operation was
planned. The inspected report travels in its own typed envelope; the transaction status a command
result carries continues to describe the caller's own session binding.

Plexus reaches inspection through `DESCRIBE TRANSACTION [ '<id>' ] [ OPERATION <n> ] [ FORMAT TEXT |
JSON ]`. The session answers it before transaction queueing: sent while a transaction is attached,
it neither becomes queued content nor consumes an operation number, and it takes no queue position,
durable admission, or execution-reference replay, so repeating it reads the transaction again. It
must be the only statement of its request, because sharing a request with an append would make it
part of that append's durable admission. A request that pairs it with any other statement is
refused before anything in it runs. Other read-only statements remain rejected inside a transaction.
`TEXT` renders identity and state, progress, completeness and planning basis, the transaction-wide
quiesce level and pause scope, each operation with its execution step and reasons, and each
execution step with its planned scope, effects, actual quiescence, and outcome; naming an operation
moves that operation, its own contribution, and its step to the front. `FORMAT JSON` renders the
same inspection as one JSON document holding the status, the selected operation or `null`, and the
whole report. Every format carries the same typed envelope in the command result.

A new leader automatically resumes every `COMMITTING` transaction from its recorded applying step
as soon as it is elected, as [The Leader's Maintenance](#the-leaders-maintenance) describes.
Completed effects are not repeated, and a failed remaining step records its statement number and
error while preserving the applied prefix. A model step whose earlier coordinator paused the domain
and stopped before publishing it runs again under the pause it finds: the step adopts that pause as
its own, drains it, checks its frozen inputs against the domain as the pause left it, and releases
it before recording any outcome. An ordinary command whose internal transaction is still
`COMMITTING` stays applying and keeps its domain mutation lease until that transaction finishes. A model step that did not pause and whose VHOSTs an HTTPS
listener could not install is the one step whose failure removes its own effect: the record of that
failure also restores the schedule the step replaced, so the applied prefix ends before it. Both
the first attempt and a resuming leader apply this rule. Repeating the outstanding `COMMIT` joins
this execution and waits for the retained terminal result. Atomicity still does not span the whole
transaction.

Before its internal transaction commits, a model command may encounter an orphaned alteration
pause. After its whole-transaction progress recheck, a typed paused-domain refusal triggers a
conditional recovery under its admitted mutation lease. The applied consensus operation checks
that exact fence, the restore activation gate and the absence of a same-domain `COMMITTING`
transaction atomically. An active local alteration prevents the attempt; no new alteration guard
is acquired. A confirmed recovery replans the command; an unconfirmed one keeps its identity and
lease available for retry. This leaves ordinary transaction cleanup and backup cuts unchanged.

Finished transactions remain as small tombstones containing the outcome, step progress, errors,
and executed quiesce levels. Each completed drop step keeps the runtime revision it published and
its effective drop targets so a successor can collect the report for the original change. A
tombstone also keeps the request identity, position, source digest
and admitted result of every statement the transaction accepted, without the statement itself. An
exact repetition of an accepted append, including a command execution that resumes it after the
transaction finished, is answered with that admitted result; an append the transaction never
accepted is refused. A finished transaction's final report revision remains available for
committed, failed, reverted, and expired outcomes even after later graph changes. Removing the
tombstone removes its plan and report records and any topology content no retained report
references. During retention, attach reports the exact outcome and aggregate commit output; after
removal the id is unknown. The configured retention is a minimum age from the terminal decision.
A finished transaction remains retained while an applying command request targets its identity,
or while its mutation owner names an applying ordinary command. The latter includes every internal
planning refresh attempt of that command. Its commit plan and report records remain with it.
Once all such executions finish, an already aged transaction is eligible for cleanup, which the
leader runs as soon as the last of them finishes; finishing the command does not start another
retention window. Cleanup checks these references in the same replicated state that applies
removal, so leadership changes and recovery cannot remove the outcome an applying execution still
needs. The leader proposes cleanup only when at least one transaction is eligible for removal, and
otherwise waits for the instant the next tombstone ages out.
`SHOW TRANSACTIONS;`
can be served by any node from locally applied replicated state and lists the id, owner, domain,
state, pending count, progress, age, and idle time for live transactions and retained tombstones.
It also runs on its own beside an attached transaction without entering its queue or changing its
session binding.

An `OPEN` transaction expires once it has been inactive for its idle timeout, whether or not a
session is bound to it; the leader expires it at that deadline. Attaching it, appending to it, and a
commit's admission or failure renew that deadline; an open connection, a session binding, and reads
of the transaction do not. The deadline is a durable UTC instant, so time the cluster spends
stopped counts toward it. A `COMMITTING` transaction never expires. Defaults and server settings
are:

| Setting | Environment variable | Default |
| --- | --- | --- |
| `--transaction-idle-timeout` | `NERVIX_TRANSACTION_IDLE_TIMEOUT` | `15m` |
| `--transaction-tombstone-retention` | `NERVIX_TRANSACTION_TOMBSTONE_RETENTION` | `15m` |
| `--transaction-max-statements` | `NERVIX_TRANSACTION_MAX_STATEMENTS` | `256` |
| `--transaction-max-source-bytes` | `NERVIX_TRANSACTION_MAX_SOURCE_BYTES` | `1048576` |
| `--transaction-max-open` | `NERVIX_TRANSACTION_MAX_OPEN` | `1024` |

These limits are enforced by replicated state, so every leader observes the same admission result.
Transaction state changes do not force schedule publication or a runtime barrier.

Data-plane records remain outside this control-plane atomicity.

## Node Health, Membership, And Scheduling

Each node publishes application-health observations independently as its probes complete. The
scheduler reads the current observation snapshot and applies the configured node-unavailability
policy. A peer leaves the live scheduling set only after a current sequence of application probe
failures has lasted for that policy's interval. A stale observation is unknown, and probe-capacity
exhaustion remains distinct from a peer failure, so neither condition alone makes a healthy node
unavailable.

Automatic scheduling runs independently of the health-probe sweep, resource downloads, and Raft
learner catch-up. It does not wait for any of them to finish. Slow health responses, learner
admission, and bulk progress can therefore overlap scheduling and unrelated administrative work.
Scheduling checks the member runs it counts on again after preparing a candidate: which members keep
their work, the current run of each, and which may take new work. A lost run that answers the
leader again during preparation, a node whose later run answers, and a candidate that begins to
terminate each discard the prepared schedule before its publication. What gossip lists, and the
health targets it establishes or retires, are no input, so neither changing discards one.

The leader's effective availability view also defines the required process incarnations for
authoritative visibility, runtime preparation and readiness, and HTTPS listener installation.
Connected followers follow that view, with the leader's Raft term, through a request the leader
answers each time the view changes, and use it only while that leader and term are the ones they
observe ([Application Progress](interconnect.md#application-progress)). If
the leader has retired an unreachable node, a follower's independent healthy observation of that
node does not keep its runtime barrier open. The local incarnation must still finish its own work.

The current leader owns membership changes and serializes them one at a time. Learner admission or
catch-up and voting-membership changes each have a ten-second wait deadline. When that deadline
expires, Nervix stops waiting and observes effective committed membership again before a later
retry. It does not infer that the change was rolled back: an admitted learner may continue catching
up after the timed wait ends, and an applied joint configuration may still need its uniform step.
Reconciliation completes that recorded transition before calculating another change. A voter union
alone never establishes convergence; the expected uniform configuration must be committed. See
[Follower Catch-Up And Learner Promotion](consensus-storage-and-replication.md#follower-catch-up-and-learner-promotion)
for the quorum and status contract.

An automatic schedule candidate carries the leader identity and term under which it was computed,
and [what it depends on](consensus-storage-and-replication.md#what-a-change-of-a-domain-depends-on):
the domain, its Models, the units it moves and the nodes they leave and take. Publication succeeds
only during the same leader tenure and while all of that is as it was read. A change of one of those
inputs invalidates the candidate and makes the scheduler compute again from a coherent current view.
A change of anything else, such as a restart of a node the candidate does not use, leaves it valid.

## Placement Activation

Placement coverage is derived from the complete candidate execution graph rather than stored as a
fixed runtime-node list. During every graph activation, the control plane recomputes path-gated
rule claims and domain-wide coverage, applies rank resolution, rejects equal-rank policy
conflicts, and validates the winning policy against each hop's unit correspondence. Identity and
fiber hops admit colocation; single-to-many hops also admit separation; data-dependent hops admit
only neutral policy. Exact unit bonds form the effective `REQUIRE COLOCATION` groups before the
schedule is published. Instancing, parametrization, partition-count and route mutations all pass through
this same candidate-graph check. A rejected candidate writes nothing
and leaves the prior models and schedule active.

Schedule publication preserves the existing primary and replicas of every single-owner ingestor,
client ingestors included, while all cluster nodes in that assignment are live.
`WEBSOCKETS CONNECTION` ingestors follow this rule along with the other client ingestors, so
unrelated graph changes, cluster-node joins or uncordons, and soft placement changes do not restart
their external sessions. `HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT`, and `SYSLOG LISTENER` ingestors
are the only ingestors whose assignments follow live membership, because their listeners execute
on every cluster node. A unit of any kind that has fewer replicas than
`RUNTIME_STATE_REPLICA_COUNT` asks for keeps its primary and its replicas and gains the missing ones
from the scheduler's present choice, as [Placement](placement.md#runtime-behavior) describes.

Every relay unit is scheduled with one primary owner. Several declared partitions produce
independent units. Ordinary relays have no replicas.
Materialized relays use the same relay schedule entry: additional assigned nodes are replicas of
materialized state only, not relay buffers, branch presence, fan-out, or metrics.

Node rules are a scheduling input of their own. The planning snapshot captures the committed
record of every schedulable node alongside its capacity claim, and the scheduler evaluates each
node rule's selector over those records once per candidate. Each unit's candidates are restricted
to the nodes its winning requirements admit, for every assignment slot, and ranked by node
preference before the colocation score, upstream locality, capacity-weighted load, round robin and
name. A hard colocation group is restricted to the intersection of its members' admitted nodes.
Failover and drain choose destinations within that restriction. A unit whose owner is lost with no
admitted destination keeps its last assignment and is reported `waiting_for=<rule>`, and the
stickiness merge keeps a live assignment whose owner no longer qualifies, reported
`violates=<rule>`.

On a running domain, a candidate schedule that would put an executing unit on a node its rules do
not admit, or leave a unit with no admitted node, refuses the change that produced it, naming the
rule and the unit; a breach the schedule already held does not refuse an unrelated change. On a
stopped domain a node rule is accepted, and `START` places every unit on an admitted node before
it commits the start, moving a misplaced unit with its state through the planned ownership handoff.
While a unit has no admitted node, `START` waits under the domain's mutation lease and checks again
every scheduling interval. See
[Placement Policies](placement.md#node-rules).

Hard colocation groups constrain every scheduler. A newly effective require group is consolidated
through the normal ownership handoff path, and failover or drain moves the exact unit group
together. Corresponding partition indices form separate groups; a healthy sibling retains its
ownership, branch state and WASM generation.
Soft policies affect only future placement decisions and do not relocate existing assignments.
`CREATE PLACEMENT ... DOMAIN WIDE` covers every eligible hop and uses the same rank precedence
and validation as a corridor. Exact `PARTITION` and `INSTANCE` relocation selectors move one
unit's group through the existing gate, drain and publication boundary. See
[Placement Policies](placement.md) for corridor coverage, precedence,
carve-outs, lifecycle commands, and introspection.

## ALTER Lock And Quiesce Classification

Every model-mutation batch acquires one exclusive leader-local ALTER lock for its domain before
validation. The lock remains held through candidate planning, quiescing, persistence, schedule
publication, rollback when required, and resume. Validation covers every candidate binding that
reaches outside the registry: domain pace, VHOST TLS material, hash-map content, inferencer tensor
metadata, and WASM module compilation. A binding that fails there rejects the batch while the models
it would have replaced, and the node-owned state keyed by them, are still the current ones. A concurrent mutation is rejected instead of
queued. Raft still serializes the durable domain lifecycle and schedule, while the registry's
base-model comparison remains a final consistency check.

Nervix classifies the validated base-to-candidate model diff, not the spelling of the statements
that produced it. The batch uses the highest level contributed by any changed entity:

Quiesce level and ingestor quiesce mode are separate contracts. `DYNAMIC`, `ENTITY_PAUSE`, and
`DOMAIN_PAUSE` determine which graph work must pause before a change commits. The required `ON
QUIESCE` clause on each ingestor determines what that ingestor's external system experiences while
an entity or domain pause is active. Memory-pressure shedding consults the same mode. There is no
operator `PAUSE` or `RESUME` statement.

- `DYNAMIC` changes do not pause ingestion. Relay capacity; processor filters, source predicates,
  collection, route construction, route flush, and error arms that keep the same error relays;
  deduplicator/reorderer `MAX TIME`; emitter flush policy; placement definitions; and a VHOST
  moving to another version of the TLS resource it already binds are hot-applied while retaining
  buffered and branch-local state when ownership stays fixed. A placement definition is a dynamic
  model change, but its effective command level rises to `ENTITY_PAUSE` when the resulting schedule
  moves a running runtime node. A VHOST TLS version change is applied as an HTTPS listener refresh
  on every live node, including for a stopped domain, and no execution node pauses or restarts. If
  the listener of any node cannot install the change, the batch fails and restores the previous
  models. [The `DYNAMIC` TLS Refresh](./resource-versions.md#the-dynamic-tls-refresh) defines what
  every listener presents and when.
- `ENTITY_PAUSE` changes gate only the affected relays on every live node, force-flush affected
  work, and wait until these relays, their deliveries between nodes and the target nodes' work have
  drained before commit. Other domain traffic continues. A processor topology change then swaps only
  the affected node tasks and hands pending materialized-state work to their replacements.
  Deduplicator key changes also purge the old keyspace before the replacement starts; a reorderer
  key change releases the rows each branch holds, in the order of the key that admitted them, as the
  old task hands over. Relay materialized-state changes update membership in place. Emitter
  source-predicate, emitter, publishing-mode (including any confirmation window, timeout, or
  retry-policy variable), client, codec, envelope, construction, input-collection, attachment and
  error arm changes drain and replace only the affected emitter task, whether `SET TO` restates the
  destination or an operation changes one part of it in place. Every ingestor alteration quiesces
  and drains only the affected ingestor instances under their declared ingestor mode, then starts
  their desired ingestor configuration from the published schedule. A `SET QUIESCE` operation still
  uses this level; the mode active when the hold began governs that hold. A client ingestor suspends
  admission for the hold, and its producers stay attached across the swap unless the alteration
  changed their endpoint contract; see [Client Ingestors](./ingestors.md#client-ingestors).
  Reingestor alterations replace their relay consumers and branch-entrypoint wiring; generator
  alterations quiesce and replace their timed task after flushing pending route output. Correlator,
  window-processor, inferencer, and WASM-processor structural changes use this level as well. A WASM
  processor participates like every other stateful node: the host gates its input relays, asks the
  guest to release what it buffers, checkpoints it, and restores that checkpoint into the
  replacement instance. A change of the module a processor binds instead starts a new guest-state
  generation for every branch, so its replacement starts without guest state; see [Resource Versions
  And Bindings](./resource-versions.md#classification-and-state-effects).
- A schedule change that only adjusts replica roles is `DYNAMIC`. A planned primary-owner change
  uses `ENTITY_PAUSE`, even when no model changed. `RELOCATE` is classified this way: it reports
  `ENTITY_PAUSE` when it moves at least one runtime node in a running domain, and `DYNAMIC` when it
  moves nothing or the domain is stopped. Both reach every live node as narrow activations:
  a runtime node whose primary owner and replica set stay fixed does not stop, restart, restore a
  snapshot, or reopen an external session. Its in-flight batches, retained `REQUIRED WAIT` work,
  branches, branch-local state, and ingestor session continue. Producers and materialized
  state readers rebind to a moved node at the published revision. A cluster node that gains or
  loses only a replica role starts or stops replication without restarting the primary. A hard
  colocation group moves in one narrow activation, and a model batch applies its model and schedule
  changes together.
- `DOMAIN_PAUSE` changes stop ingestion and generators across the domain and fully drain attached
  work before commit. Windows and WASM processors then [rest until the domain runs
  on](./data-plane-concurrency.md#a-paused-domain-at-rest), so a result that falls due during the
  rebuild leaves once, after it. Relay schema or parametrization changes and schema or wire-schema
  definition changes use this level. Changing the membership of an emitter's `FROM` relay list also
  uses this level because it changes graph topology. Configuration entities use this level too:
  codec, client, endpoint, signaling-protocol, hash-map, and UDF definitions, vhost hostnames,
  adding or removing a vhost's TLS, binding a vhost to another TLS resource, and changing a
  parametrizer's key schema, TTL or eviction settings. Their consumers read that configuration when
  they are built, so the domain rebuilds around the new models.

For an HTTP emitter, the method and path expressions are part of its emitter definition. Replacing
them, the client reference, body selection, or retry mode takes `ENTITY_PAUSE`; a `FLUSH`-only
alteration remains `DYNAMIC`. The gate keeps the admitted request with its original destination
and prepared bytes until the old task drains. If it cannot drain, the mutation remains unapplied.
A transaction that drops and recreates the same emitter evaluates its complete candidate as one
model change and still drains the old emitter before replacement. Changes to a client's own
definition, including an `ALTER <CONNECTOR> CLIENT` configuration patch, use the configuration-entity
`DOMAIN_PAUSE` above.

An entity-paused model change also gates everything downstream of the affected model, so a
dependent node cannot observe a half-applied change through its input relay.

## Coordinated WASM Guest-State Reset

The control plane owns one reset operation for a WASM processor. Its target is always one of three
typed scopes: unparametrized work, one branch, or every branch. For a parametrized processor, the
request selects either one branch by key or all branches. For an unparametrized processor, it
selects unparametrized work. The operation takes the domain's
exclusive alteration lock, so reset, lifecycle, model, placement, ownership-handoff, and resource
rebinding decisions cannot publish competing schedules.

The coordinator engages a branch-selective gate on every live node for each input relay of the
processor. A one-branch gate waits for dispatches already admitted to that branch and leaves sibling
branches open; the unparametrized and all-branches forms select their complete declared scope. The owner
then drains the input that has reached it and stops each selected branch task at its serialized
callback boundary. Completed callbacks and their buffered output are finalized once through the
ordinary output, save, and acknowledgement paths. Work still suspended on a materialized dependency is
discarded with the old task and negatively acknowledged, and old timeout handles are cancelled.
Input that a relay had accepted before the gate closed and that reaches the owner later [waits for the
reset](./wasm-state.md#input-during-a-reset) and then runs once, in order. A reset of every branch
covers a branch that is [moving to another partition](./wasm-state.md#branches-that-are-moving) as
well.

Before changing durable state, the owner creates a fresh guest for every selected live branch,
runs initialization without restoring saved state, and captures its initial save in memory. A
failure here restores the stopped branch tasks and releases the gate; the schedule, generation,
stored checkpoints, and branch lifetimes remain unchanged.

Publication is a two-phase schedule transition identified by the administrative command's stable
execution reference:

1. `Publishing` advances the selected branch generation in the Raft-backed schedule. The coordinator
   asks every live replica to install the new state identity before it asks the owner, while the
   selected relay scope remains gated, and it asks the owner only once the owner's node has applied
   the commit. This ordered local activation does not wait on the ordinary
   cluster runtime-revision barrier, because an owner that cannot start its fresh guests leaves that
   same barrier incomplete. Every node also installs the committed schedule on its own, so an owner
   can be ahead of a slower replica, which copies the new generation once it has installed it too.
   This is the point of no return: checkpoints and replica state of the replaced generation can no
   longer address current state.
2. The owner makes each fresh guest's first save the newest save of the new generation, in memory,
   and installs the selected fresh branch tasks. The coordinator then publishes `Ready`, activates it
   in the same way, and releases the gates once the owner has carried it out. An owner whose node is
   still behind when the gates open by themselves at `ENTITY_GATE_DEADLINE` ends the reset on its own.
   No replica and no disk is waited for: the lifecycle and the saves of the new lifetime are copied
   afterwards, as those of any branch.

A failure before `Publishing` preserves the previous lifetime. A failure after it reports that the
reset is committed but not usable and leaves the scope fenced: once the gate has opened, the owner
refuses the scope's input. Repeating the same execution
reference resumes the same generation and starts the branches that have not started; it does not
start another lifetime. Restart, leadership change, and owner recovery read the published phase and
follow the same path. Offline replicas catch up under the new generation, and a stale former owner,
replica, or handoff preparation cannot reinstall bytes from the generation that was replaced. This
one operation serves both internal triggers: a guest's request for a new lifetime of its own
branch, and `ON REJECTED STATE RESET`. See [Coordinated Reset](./wasm-state.md#coordinated-reset).

## Starting A Domain

`START` is a lifecycle command of its own, never a transaction. Its admission records the
statement under the command's execution reference and takes the domain's mutation lease, which it
holds until the command answers, so the domain's other changes are refused meanwhile. Its execution
runs these steps:

1. **Checks.** It refuses a domain that is already running, stopping, or paused by a model
   alteration, one whose restore has not finished installing its state, every domain while the
   licensing stop gate is closed, and a start generation that would overflow. A domain left paused
   by an alteration whose command no longer exists is resumed through the orphaned-pause recovery
   under the command's lease, and is then refused as already running.
2. **Placement.** It places every unit on a node its node rules admit, moving a misplaced unit with
   its state through the planned ownership handoff, and waits while some unit has no admitted node
   ([Placement Policies](placement.md#node-rules)).
3. **Resolution.** It captures the domain's planning inputs, selects a live voter as the clock
   authority of a paced domain, and resolves the start point and paced mapping
   ([Domain Clock](domain-clock.md)).
4. **Commit.** One consensus command starts the domain under the command's exact mutation lease. It
   checks the restore gate, the licensing gate and [what the start depends
   on](consensus-storage-and-replication.md#what-a-change-of-a-domain-depends-on) again, marks the
   domain running at its next start version with the resolved start, and records its own applied
   revision in the command's execution. When one of those inputs changed meanwhile, the refusal is
   typed and `START` goes back to its checks and placement. A change of a node that keeps no unit of
   the domain and will not own its clock changes none of them.
5. **Readiness.** It waits until every live node runs the domain at that revision. A failure to
   reconcile the runtime right after the commit is reported to the attached sessions as a
   control-plane notice. A node that is not ready by the readiness deadline keeps it waiting: the
   revision is applied again and the next round of the wait begins at once, with no pause between
   two rounds ([All-live-node barriers](command-completion.md#all-live-node-barriers)). Nothing
   undoes the commit; any other activation failure answers failed with the domain running.

The answer is `starting domain '<domain>'`. A leader that takes over an applying `START` resumes it
from its execution record: with a recorded start revision it only waits for readiness, so the
domain never starts twice, and without one it begins again at the checks.

## Stopping A Domain

A domain's stop is committed state. One consensus decision admits each stop request: it begins the
stop of a running domain that no other execution holds, or of a paused one only under the mutation
that pauses it; it joins the stop a stopping domain is already in, needing no lease; and it changes
nothing for a stopped domain. The `STOP` statement therefore takes no mutation lease of its own, so
a second `STOP` joins the first rather than waiting for a lease the stop never releases, while a
`STOP` that meets another execution's lease is refused as before. The committed record of a
stopping domain holds each request: an operator's under the execution reference it was admitted
with, the instant it was admitted and its `ENFORCE AFTER` or `CANCEL AFTER` clause, and the
licensing stop gate's under its expiry. A stopping domain refuses every other mutation lease, so
`START`, `ALTER`, transactions, `DROP`, `BACKUP` and relocation are refused until the stop ends or is
called off; the refusal names every operator request that waits.

`CANCEL '<id>'` and `ENFORCE '<id>'` take no lease either: they act on a domain its stop already
owns. Each is a durable command whose one consensus entry finds the stop that holds the named
request, withdraws the request or ends the stop, and records what it did with the command itself.
A withdrawal, the command's or a `CANCEL AFTER`'s, is recorded with the withdrawn `STOP` in the same
entry. A leader that resumes either command answers with the recorded decision, and one that resumes
a withdrawn `STOP` answers that it was cancelled and never requests the stop again. The log orders
these entries with the owner's own ending, so a request is cancelled, enforced or completed exactly
once.

One leader task owns each stopping domain, and the next leader resumes it from the committed
record. It drains in rounds over every live node and every node the schedule assigns the domain's
work to, as a backup cut does, until no node holds work in motion and a confirming round saw
nothing move, and then commits the stop's completed ending. It commits an enforced ending once the
earliest `ENFORCE AFTER` has passed, counted from each request's admission, or once committed
licensing time reaches the licensing stop's fixed minute after the expiry; and it withdraws each
request whose `CANCEL AFTER` passed, the last withdrawal calling the stop off. An ending names the
stop it ends by the revision that began it, so a stop called off and begun again is never ended by
the owner of the first. An owner whose ending fails to commit keeps the stop and ends it again
rather than leaving it without an owner until something else changes. The owner applies nothing it
commits: every node, the leader among them, tears the stopped domain down by applying the
committed ending as it applies every committed change, so the owner's task, which ends as soon as
that ending is applied, never takes a teardown with it. Once the domain is stopped, a task of its
own collects every node's report of what its teardown cut and commits it beside the ending, and
each request's `STOP` answers from that record. A `STOP` that a leader change interrupts is resumed
under its execution reference: its request is already held, its stop already ended, or, when the
domain has started again since the command was admitted, the stop it requested is long over.
[Stopping A Domain](./domains-and-time.md#stopping-a-domain) describes the statement and its
answers, and [A Domain's Stop](./shutdown.md#a-domains-stop) the drain and the teardown.

## Saving A Domain On Request

A `SYNC` commits nothing. The leader runs it inside the request that sent it and keeps it in memory
alone, so it takes no mutation lease and holds up no other change of the domain, and a domain's stop
ends it instead of waiting for it. A leader that loses the leadership ends every `SYNC` it runs.
What was saved by then stays saved and the statement can be run again, so the next leader has
nothing to resume.

Before it admits one, the leader waits until its state holds everything the leaders before it wrote
to the log, so it misses neither a graph node nor a server that a unit moved to. The statement
covers the graph nodes the domain has then, and of a graph node that runs on every server the part
each of those servers keeps. The leader asks the servers of all covered partitions at once over the
[drain exchange](./interconnect.md#drain-exchange), each to save its partition and to have the
replicas confirm it, and it follows the committed schedule while the statement waits: a unit that a
planned move hands over whole is asked about on its new server. A unit whose server left or
restarted, or that a failover or a forced recovery placed elsewhere, is lost to the statement, which
ends there. So is the part of a graph node on every server once its server restarted, shut down or
was recorded as lost. A cordoned server goes on running its part and saves it. The restart of one
server never changes what the leader asks the others.

A unit waits while the leader prepares another server to take it over without a hand-over, because
its own server is [recorded lost](./interconnect.md#judging-a-run-lost) or
[runs no graph](#a-node-that-runs-no-graph). The next server goes on from a copy that is chosen
during the preparation. The present one may still answer the leader all that time, but what it saves
or hands to its replicas after the choice is not in that copy. So the leader keeps a list of the
units it prepares a takeover of, each from before it asks the next server until the schedule is
applied or given up. A schedule that is given up ends the wait. One that is applied gives the unit
another owner, which loses it to the statement. A verdict alone holds nothing back, because the copy
is still to be chosen then. The part that a server keeps of a graph node on every server never waits
for a takeover, because no other server goes on from a copy of it.

Once every partition reached the level, the leader has a majority confirm its leadership and then
judges the newest committed schedule once more. A leader that was deposed without hearing of it
would otherwise report a copy whose server the cluster had already replaced. Each look reads the
list of prepared takeovers before the schedule. A takeover that is applied between the two reads
shows in the schedule then, and one that begins after the look still finds every copy that the
success rests on. A failure needs no such confirmation, because it promises nothing.

`CANCEL '<id>'` of a running `SYNC` is a durable command like any other, but the leader ends the
`SYNC` itself and commits nothing about it. `ENFORCE '<id>'` is refused. An id under which the
leader runs no `SYNC` is decided by the consensus entry that [Stopping A Domain](#stopping-a-domain)
describes. [Saving A Domain On Request](./domains-and-time.md#saving-a-domain-on-request) describes
the statement and its answers.

## Backing Up A Domain

A normal domain backup acquires a replicated mutation lease under its persistent command
execution. The leader also takes its node-local alteration guard, pauses and drains the domain,
reads the configuration at the cut, and asks the scheduled state owners to stage their checkpoints.
A cut refuses, naming the domain, the entity and the node, when the cluster does not report a
scheduled state owner live, or, before a quiesced cut pauses, a node that runs the domain's work,
and naming the domain and the entity when the schedule places an entity whose state it archives on
no node. It resumes
the domain and explicitly releases that domain's lease before transferring its sections into the
archive. A cluster backup repeats this process per domain, so one domain's archive transfer does
not hold another domain paused or mutation locked. A stopped domain is confirmed under its lease
and has no intake to pause; `WITHOUT STATE` takes no mutation lease, and `WITHOUT PAUSE` takes none
either and reads a live checkpoint without quiescing, again when the domain changed meanwhile ([The
Live Cut](./backup-and-restore-architecture.md#the-live-cut)). A retry still uses the command
execution's stable identity and outcome, and a new leader re-executes an applying backup under it.
[The Quiesced Cut](./backup-and-restore-architecture.md#the-quiesced-cut) describes the protocol.
The backup drain reads admitted work on every live node and every node the schedule assigns the
domain's work to, and uses a separate confirming force-flush
round after the cluster first appears quiet. A parked materialized-state wait is reported but does
not keep the cut open. The rows a window retains hold no acknowledgement, and the cut captures
them as window state, a final copy of each window. If work reappears, the leader drains and
confirms again. Each drain request
is bound to the authenticated coordinator process; a successor cannot reuse its cut identity.
The cut captures each materialized relay's fresh Arrow views and scalar identities under its
assignment barrier. Paused generators release their admitted-work guard after flushing, so the
drain can reach zero while their branch tasks remain paused.

## Restoring A Backup

Before admission, restore verification measures the manifest and obtains a separate retained
Data reservation for archive descriptions, parsing, planning copies and native
conversion scratch. Its ceiling is the node's configured Data limit. Raw resources and guest saves stay on
disk. The verified description, parsed Models and reservation share one owner that encoding jobs
retain until they finish, including cancellation. Parsing and the pure restore planner run behind
the node's control semaphore. Native checkpoints are converted in the staging room the restore was
promised before it read its archive, and use the same bounded installation path as guest saves. The
description and conversion buffers are admitted together in Data. Installation uses fixed
2 MiB storage jobs. [Restore Intake And
Preparation](backup-and-restore-architecture.md#restore-intake-and-preparation) owns the preparation
estimate, and [Backup And Restore](backup-and-restore.md#limits) its allocation limits.

A restore is a persistent administrative command whose progress is replicated state; the operator
view is in [Backup And Restore](./backup-and-restore.md#restoring), and [Admission And Durable
Progress](./backup-and-restore-architecture.md#admission-and-durable-progress) describes how each
step is recorded. The leader admits a restore
under its execution reference only after the archive verified and the whole restore planned, and
admission takes the mutation lease of every domain the restore creates. The admitted execution
records the `RESTORE` statement, the size and digest of its archive, every step the restore has
applied, and what its users step did. The terminal result stores the typed restore report beside
the outcome, so a retry after the restore finished returns the same report.

Three consensus commands change the cluster on a restore's behalf. Each is refused unless the
execution it names is an applying restore:

- **Apply restore step** applies one step's effect and records the step in the restore's execution,
  in one command. The users step imports every archived user with its password hash under the
  user policy, and checks every user before it writes any. A domain step creates the domain stopped,
  with its declared resources and their version sequences, only under the restore's lease and only
  where neither the domain nor a catalog of those resources exists. Creating the domain also
  records a durable pending installation. The resource step records completion of its imports.
  The model step carries the exact installation authority and releases the start gate only when
  the currently admitted generation has published its complete state set everywhere. A step already recorded changes nothing, and a step whose
  prerequisite is not recorded is refused: a cluster restore imports its users before it creates a
  domain, and each domain is created, then given its resource versions, then its models.
- **Begin restore state installation** admits a fresh generation for an applying restore after
  resources complete and before models complete. It requires the stopped domain and authoritative
  mutation lease and binds the generation to the committed entry, execution and leader tenure.
  Local and remote storage mutations validate this authority while holding the applied-state read
  guard through publication and handle clearing.
- **Import resource version** publishes one completed version under its archived number, as
  [Restored Versions](./resource-versions.md#restored-versions) describes. It is refused before
  the domain is created, and, for a version not imported yet, once the domain's resource step is
  recorded.

A domain's models are applied as one direct model batch under the restore's lease, with full graph
validation and the leader's content checks, and without the statement and source-byte limits of a
transaction. The lease keeps every other command from changing the domain while the restore holds
it, so a leader that finds exactly the archived models already committed knows that an earlier
attempt applied them. It stages all compatible state before any node replaces its published set,
then has every node durably select its complete set through one publication pointer. Only after
every publication succeeds does it record
the model step and release the start gate. For `RESUME`, this same consensus effect sets `Running`
and installs the archived clock mapping, preserving the archived start generation and start point.
State installation includes materialized checkpoints bound to that generation before any branch
or generator activates. Default restoration remains stopped. Terminal failure releases mutation leases but retains
the gate, so an incomplete restored domain cannot start after failure or restart.

A step's effect and its record commit together, and an import or a model batch that committed
before its step was recorded is recognized rather than repeated, so a leader that resumes a restore
never applies a step's effect twice, whether or not an earlier leader's last proposal committed.
Only the node a client streamed the archive to holds it. Reconciliation therefore leaves an
applying restore alone on a leader without its archive, and the restore resumes from its first
step not recorded when a retry streams the archive to that leader. Once the retry validity of the
execution reference ends without one, the leader finishes the restore as failed at that instant,
and the steps it recorded stay applied. Every node that holds a copy of a restore's archive releases
it as soon as the restore no longer applies, on whichever leader it ended, and an attempt still
reading the archive keeps its file until that read ends.

## Planned Ownership Handoffs And Failover

Node drain, the ownership move of a graceful-shutdown drain, placement consolidation, and `RELOCATE`
are planned ownership handoffs. Each one is a recorded move:
[The Record Of A Move](#the-record-of-a-move) states what the cluster records of it, who runs it and
how a new leader continues it.
The schedule names each moved execution by its logical node and `Unit`: one `Partition` unit per
partition for a relay of a partitioned parametrizer, each moving on its own, and one `Single` unit
for every other node. Capture, preparation, activation, freeze and forced-recovery records carry
that unit, so a sibling unit's checkpoint or prepared transition cannot satisfy the move. A gate
freezes every unit of the entities it holds, and a handoff that checks its gate reads the freeze of
the unit it moves.
Nervix computes the complete target schedule before it engages a hold. It then fences dispatch at
the affected subgraph boundary on every live node that runs part of it, stops new intake for each
moved ingestor, and drains work already admitted to the moved unit. Ownership-handoff intake does
not consult `ON QUIESCE`: an already admitted payload continues through its routes, while polling
and endpoint admission stop. An `ALTER` that changes an ingestor's `INSTANCES` layout is distinct
from a node-to-node relocation: departing instances first drain under a departing-unit hold while
the graph is still open (disabling quiesce buffering and unsubscribing cleanly from the broker),
and the subsequent layout-change ownership freeze (`IngestorLayoutChange`) preserves surviving
instances' declared `ON QUIESCE` mode while still freezing and projecting unit ownership state into
the new layout. The drain includes relay rings, processor work, moved-ingestor ACK roots, emitter
buffers and active publishing, and an Iceberg emitter's staged commit.

A hold fences every relay the moved units take their work from, and every relay it moves, with one
exception. A relay stays open when everything that writes into it moves too and its rows never leave
one cluster node: the units that write into it, the relay and the moved units that read it all run
there. What those writers still hold then reaches the readers inside that node, whose one drain
reading counts all of it. For a partitioned relay only the partitions the moved units read decide,
and each on its own, because a partition exchanges rows with the same partition alone. A producer is
any entity that writes rows into the relay, whichever way it writes them: along a route, through an
error arm of a route, of the entity itself or of an emitter, or along a correlation timeout
([Execution Plans](execution-plans.md#incremental-changes-and-rebuilds)). A relay that a moved
generator samples is always fenced, because a generator goes on producing for as long as that relay
is open. A relay from which an entity the move leaves alone carries rows on into another fenced one
is fenced too, because it has to empty before that one closes.

The hold covers what the current schedule runs: the moved units and the other members of their hard
groups. An entity the same change creates can join such a group, as an ingestor with `INSTANCES PER
TRANSPORT PARTITION` joins the partitions of every relay it writes, and its creation can be what
moves the group. It runs nothing yet, so it has nothing to drain and nothing to hand over: no phase
of the hold waits for it and no freeze covers it. It starts beside the group once the change is in
place.

The hold closes its relays upstream first, ordered per running unit rather than per whole graph
node. When a moved unit delivers into a relay unit the hold fences, that moved unit drains and
freezes before that relay unit closes, so it never waits at the hold that waits for it, and no
timer of its own lets it deliver there later. Each phase closes a fenced relay only for the moved
units whose relay units are ready to close in that step, and drains only moved units, so no phase
holds more than the move itself does.

A unit the move leaves alone can read one fenced relay unit and carry rows on into another. Once
the second relay unit is closed, that staying unit soon takes nothing more in, and the first one
could never hand on what it still has, also not to the moved unit that reads it. The first relay
unit therefore closes in a phase of its own, for the moved units that read or move it, and the
second closes only once the first has handed on every batch it accepted. How far its readers are
with those batches does not matter by then.

A graph node moved in part — for example when a drain or relocation moves some partitions of a
processor or some instances of a multi-instance emitter with an error arm while leaving the other
units in place — acts as both at once: its moved units drain before any fenced relay unit they
deliver into closes, and its staying units cause any fenced upstream relay unit they carry into a
fenced downstream relay unit to close and empty first. Along a same-parametrizer corridor, partition
*p* exchanges rows only with partition *p*, so emptying is narrowed to the partitions where both
sides are fenced; a staying reingestor runs as one unit across every partition of its input and
output relays, so every fenced upstream partition empties before any fenced downstream partition
closes. Alterations always hold whole graph nodes and use the whole-node order.

Two units of one graph node can wait for each other as well. While a change of a Kafka or Pulsar
topic's partition count moves keys, a record can wait in the unit of one partition until the unit of
another one has taken its key over ([Data-Plane
Concurrency](data-plane-concurrency.md#records-of-one-key-in-two-partitions)), and a frozen unit
takes no key over. So a move that takes units of several partitions along fences every relay that
such a graph node reads, and a moved relay that keeps materialized rows, without the exception
above. Before the first of those units drains, every fenced relay on the way to them closes and
empties on every cluster node, in phases of its own. After that no further record can come to wait
for a frozen unit, and the drain waits for the ones already there while all these units still run. A
move of one partition needs no such phase: no record that its drain waits for can wait for a unit
that the move freezes.

Moved ingestors go first when their rows reach a fenced relay. They only have to hand on what they
read: their rows may still wait in a moved entity, which a later phase drains, and their
acknowledgements settle under the whole hold. Where an entity the move leaves alone could hold their
rows on the way to a fenced relay, nothing would let it deliver them once that relay is closed, so
such an ingestor's phase lasts until everything it read is acknowledged. Moved ingestors also go
first, until everything they read is acknowledged, when another node runs a moved entity that can
still hold one of their records, so that entity cannot freeze while a record is on its way to it.
A relay that keeps materialized rows is such an entity while keys move, because a record then waits
in its unit until the row of its key is there.
A move keeps one hold, which its record ends, so the hold grows phase by phase instead of taking a
hold per phase: each phase extends it by the relays and units the phase adds and drains them in the
steps of that phase, nothing it already holds reopens, so what a phase froze stays frozen until the
whole hold freezes it, and the move's end releases it whole. The hold's last scope is the whole move,
whose frozen state is captured. A frozen unit holds nothing, so it answers each force flush at once,
without releasing anything: a later step of the same hold can need the domain's next flush, which
starts only once every participant answered the one before.
A move without such a relay or entity closes everything at once.

When failover or reconciliation leaves an active consumer unit assigned to no node because every
remaining node is cordoned or stopping (`owner=-`), the committed schedule still records that unit
as unplaced rather than dropped. Each relay owner that feeds an unplaced consumer unit pauses
fan-out for that unit through backpressure (releasing its hand-on permits while waiting so the
later schedule update that places or drops the unit installs cleanly) and resumes delivering the
held batches automatically as soon as placement is restored.

The hold's participants are the live nodes on which the current or the target schedule runs a
moved entity, a relay the hold drains, or an entity that writes rows into a relay the hold fences,
in any of the ways above. The hold drains the relays it fences and every other relay a moved entity
reads. An ingestor that
runs on every node counts on each node it is assigned to. Only those nodes can admit work into the
moved unit, hold work of the unit itself, or run the unit once the handoff activates. The coordinator
asks no other node to hold anything and waits for none of them, so a live node that runs none of
the unit cannot spend the preparation deadline, however slowly the coordinator reaches it. A
participant that leaves the cluster while the hold drains, as when every node stops at once, is no
longer one: it admits nothing more and has nothing in motion for the hold to wait for, so once the
cluster's membership finds that it left, the coordinator stops asking whether it drained, as it
never asks a node that had left before the hold engaged. A participant the coordinator cannot reach
while it stays a member still fails the unit when that deadline passes.

The coordinator asks the participants to engage one after another, first the ones that own none of
the fenced relays. A participant confirms without waiting for any other. A batch it still has on its
way to a relay's owner waits there, holds none of the participant's own gates back, and enters the
relay after the hold ([Data-Plane Concurrency](data-plane-concurrency.md#dispatch-gate-engagement)).

**A moved unit freezes only when nothing can still reach it.** Its capture carries what the unit has
taken in by then, and nothing that arrives later. One participant cannot tell that moment on its
own: it can hold nothing while the owner of a fenced relay, on another node, still has accepted
batches to hand on to it. So when the rows of a move can pass between cluster nodes, the coordinator
asks every participant to drain twice:

1. **Hand on.** Each participant requests a force flush and drains its local affected work, with the
   intake and boundary gates already closed. It freezes nothing, so it takes in what the other
   participants hand on meanwhile. Once every participant answered, no fenced relay holds a batch
   anywhere, and none can accept another one.
2. **Settle.** Each participant takes in what reached it after its first answer, and its moved
   ingestors wait for their acknowledgements. The reading that finds nothing left freezes the units
   this node moves.

In either step a participant requests another force flush whenever its part of the hold moved since
the last one, also when work arrived in a graph node that had already flushed, as when an ingestor
hands its route a batch it was still dispatching, or a record reaches a moved emitter from a relay on
another node. Routes and processors can therefore finish the obligations that make their state ready
to capture.

A reading counts, in the order rows travel, the batches each relay of the moved units holds on that
node, the batches queued for those units, and the work the units have in hand, a timer that is
running included. It reads each relay's admission sequence before and after, so a batch that moves on
while it reads is never missed. An open relay between two moved units of one node counts in the same
way, which is what lets it stay open. The backlog of another reader of one of these relays does not
count, because that reader stays where it is. A slow emitter beside a moved window holds the move up
only when its own queue is full, so that the relay cannot hand on what the window still needs. A relay
that moves itself is no exception: a reader's queue stays on the reader's node, and what the relay's
next owner sends there joins it behind what is already in it.

A model change that moves units, and neither replaces nor drops an entity, takes this hold alone, so
it waits for no more than `RELOCATE` does. A new placement rule is such a change. A change that also
replaces an entity holds the moved units in its own pause first, because rows they still have may have
to pass a relay that the pause closes. A change that also drops one does the same, because a dropped
reader ends with the rows it has queued. That pause empties every relay it closes for all of the
relay's readers.

When one cluster node runs every moved unit, every fenced relay and everything that writes into one,
no row can arrive from elsewhere, so the coordinator asks the second question alone. The wait for the
first answers ends the way the drain itself does, at the same preparation deadline, and adds no timer.

A moved ingestor's part drains once every record the ingestor admitted is finished, and a node that
runs nothing of the move can hold one of them: in an emitter that publishes every ten minutes, or in
a junction that collects for an hour. So while a participant waits for acknowledgements, the
coordinator asks every node that can hold those records to deliver them, and withdraws the request
once no participant waits any more. Those are the nodes that run a graph node the records can reach
while their acknowledgement is open. The acknowledgement ends at a `DETACHED` graph node, at a
terminal one such as an emitter or a window, and at an error arm, so nothing behind one of those is
asked ([Pass-through and terminal nodes](data-plane-concurrency.md#pass-through-and-terminal-nodes)).
Being asked gives a node no part in the move. It fences and freezes nothing for it, every other
graph node on it keeps its cadence, and the drain ends with the participants' answers alone. A
record can reach it after it delivered everything it held, sent on by another node, so it goes on
delivering until the request is withdrawn. Delivering means flushing early, which a flush deadline
always permits ([Plexus Overview](plexus-overview.md#statement-catalog)): a collecting input, a
route and an emitter send on what they hold, and a WASM guest is [asked to
flush](wasm-processor-guests.md#quiesce-flush). What a reorderer keeps until `MAX TIME` and what a
correlator keeps until a partner arrives are not flushed, and a move waits for them within its
deadline. An alteration or a change of a partition count that holds an ingestor asks the same nodes.
This rule holds until a planned move carries pending acknowledgements and buffered batches with it
instead of waiting for them ([Graceful Lifecycle 04](https://app.clickup.com/t/86bd1jrxw) and
[23](https://app.clickup.com/t/86bd26317)), and the entity gate deadline bounds the whole hold until
a move waits without a limit ([Graceful Lifecycle 32](https://app.clickup.com/t/86bd6m1yb)).

Until [Graceful Lifecycle 22](https://app.clickup.com/t/86bd2630y) and
[23](https://app.clickup.com/t/86bd26317) let a move carry them, a move drains the batches and the
pending acknowledgements of its units this way. It carries none of them along with the state.

A held handoff denotes that completed drain and the installed freeze; frozen owners retain their
state until capture and activation finish. Preparation retains its original deadline, which bounds
neither the hold nor the activation. An engagement request waits for its participant's answer until
the gate's own deadline, and a repeated one uses the same coordination identity and scope, observes
the operation, and creates no other flush.

The coordinator prepares the moves of one handoff at the same time, not one after another. It
captures each moved unit's state and prepares it on its destination and replicas. A reader whose
unit layout changes, as when an inherited topic grows, makes every new unit a move whose state comes
from every old unit. The coordinator then captures each old unit once and projects that capture for
each new unit. A destination reads all of a preparation's sources at the same time. Confirmation of
the prepared moves proceeds the same way. One preparation deadline bounds all of it, so a handoff
takes about as long as its slowest chain of requests, not the sum of every move's requests. A
capture or a confirmation only reads, so the first one that fails ends the handoff at once. A
preparation persists on its recipients, so after one fails the coordinator lets the others finish.
It then ends the move without switching it: each recipient discards the copy once it applies the
end, and each participant's hold ends with it.

Capture reads what each frozen branch publishes, not the last periodic snapshot. The freeze asks
every branch of a moved processor to publish its live state, so a deduplicator's keys, a window's
rows and a stateful inferencer's tensors reach the destination with every input the source
admitted before the hold, even when no periodic snapshot covers them yet. A WASM guest saves once
more as its branch freezes, and that save goes with the branch. A branch with nothing published, as
in a stopped domain, carries the newest checkpoint on the source's storage. The destination stages
the transferred checkpoints durably before the schedule changes, installs them when it activates the
new revision, and each branch restores from them when it starts again. What falls due in a moved
unit after its capture is sent [once, by one of its two
owners](./data-plane-concurrency.md#ownership-handoff-drain-before-freeze): a window's result by the
new one, from the copy, and a row a reorderer or a correlator holds by the old one, because no copy
carries it. When the same planned move also closes the relay that processor writes into (because
that output, correlation-timeout, or error-arm relay moves alongside the processor or a downstream
reader of it moves), the old server's swap hands those due rows over to the relay's deferred
handoff queue (`DeferredOwnerDeliveries`) before the closed gate so the old server finishes
preparing the committed revision without waiting on the move's own hold or sending to a former
relay owner that already moved. Once the old server publishes the new routes and the coordinator
releases the planned move's hold after all participants have prepared the revision, the relay's
drainer delivers the held rows once in per-branch FIFO order onto the new owner.

Nervix writes the new schedule only after that drain succeeds. A drain writes and activates one hard
group or independent node at a time. Placement consolidation gates all of its moved groups together
and publishes its model and assignments in one schedule update. Only moved runtime nodes restart;
unaffected nodes and branches keep their sessions, buffers, state, and in-flight work. The gate is
released after the destination owners activate the published runtime revision. Before they
activate, the hold's participants must have prepared that revision, so each of them routes by it
once its fence opens. `DRAIN NODE`, `RELOCATE`, and placement and model changes wait longer: they
activate the destination only once every live node has prepared the revision and is ready at it,
the barrier [Command Completion](command-completion.md#all-live-node-barriers) defines for every
command. The ownership move of a graceful-shutdown drain waits only for the participants, within
the stopping node's unit deadline, so a node that runs none of the unit cannot spend that node's
drain budget. Any other planned move waits for its activation one entity gate deadline after the
commit, whatever its earlier phases took. A fence or drain timeout releases the old graph without
writing the candidate schedule.

The hold lasts for as long as the move needs it, and no deadline ends it once its participant
drained. [The Hold Of A Planned Move](#the-hold-of-a-planned-move) defines who ends it and when.

If activation fails after the switch, because a participant cannot apply the committed revision or
the destination does not confirm activation, the command answers with that failure, naming the node
and its reason, and the move stays switched. The executor of the move takes it over: it activates
the destination once the destination applies the switch, and then ends the move. The moved unit's
records wait at its gate meanwhile, so none is routed to a node that does not run the unit,
negatively acknowledged or sent again, and the participant that failed keeps its previous execution
and retries on its reconciliation cadence. Each participant ends its hold once it applies the move's
end and runs the move. A node that stops ends the holds it keeps with its runtime, as
[Ownership Handoff During Shutdown](shutdown.md#ownership-handoff-during-shutdown) describes.

Pending `REQUIRED WAIT` materialized records cannot finish a planned drain because the dependency is
absent. They do not block the handoff; destroying the old task negatively acknowledges their
attached work. Replicated state is available immediately when the destination was already a replica.
Otherwise the state kind starts from its normal empty or local recovery boundary. When the schedule
has a replica slot, the live former owner is the first replica candidate after the new primary.

### What Each Graph Node Keeps

Every kind of graph node declares once, in the vocabulary beside the ownership state components,
each state it keeps and whether a replica keeps a copy of it. Forced recovery, planned handoff,
replica polling, backup capture, `SYNC` and `DESCRIBE` read that declaration, and none of them keeps
a list of kinds of its own. The declaration names every kind, so a new kind does not compile until
it says what it keeps. A graph node keeps some states only under the configuration the table names.

| Graph node | State its replicas keep | State only its owner holds |
| --- | --- | --- |
| Parametrizer | branch lifecycle | none |
| Relay | materialized rows, `WITH MATERIALIZED STATE` | none |
| Generator, hash map | branch-aggregated metrics | none |
| Ingestor | branch-aggregated metrics, branch lifecycle, Kafka positions read `OFFSET BY DOMAIN` | what its `RATE LIMIT` still allows |
| Reingestor, junction | branch-aggregated metrics, branch lifecycle | messages a `REQUIRED WAIT` retains |
| Deduplicator | branch-aggregated metrics, branch lifecycle, the keys it has seen | messages a `REQUIRED WAIT` retains |
| Window processor | branch-aggregated metrics, branch lifecycle, its open windows | messages a `REQUIRED WAIT` retains |
| WASM processor | branch-aggregated metrics, branch lifecycle, its guest's saves | messages a `REQUIRED WAIT` retains |
| Inferencer | branch-aggregated metrics, branch lifecycle, its tensors with `STATE` | messages a `REQUIRED WAIT` retains |
| Reorderer | branch-aggregated metrics, branch lifecycle, the rows it holds | messages a `REQUIRED WAIT` retains |
| Correlator | branch-aggregated metrics, branch lifecycle, the records it holds | messages a `REQUIRED WAIT` retains |
| Emitter | branch-aggregated metrics | records it has not completed, rows staged for an Iceberg commit, messages a `REQUIRED WAIT` retains |

Nothing saves a state only its owner holds, and no replica copies it, so a forced recovery cannot
continue it. Each such state is known debt that only shrinks: the declaration names the open task
that gives it a replica, and a test fails when one is added. [When The Former Owner Is
Gone](shutdown.md#when-the-former-owner-is-gone) describes how a recovery reports it, and a `SYNC`
[names it in its answer](shutdown.md#what-has-no-saved-form). What passes through relays, route
buffers and collect buffers is not state of any kind here.

The copy of the rows a reorderer holds serves only an ending nobody planned so far: the loss of its
server, or a stop that was enforced. A planned handoff, a graceful stop and a change of the
partition count cut those rows, and a backup leaves them out, although replicas keep them. [Graceful
Lifecycle 05](https://app.clickup.com/t/86bd1jrzn) makes the planned operations and the backup carry
them, together with their acknowledgements. [Held Rows When A Node Is
Lost](processors.md#held-rows-when-a-node-is-lost) describes what each of them does.

`RELOCATE` differs from the others in one respect: it holds and commits its whole unit at once,
because the unit is the plan the operator inspected and approved. A hold that cannot complete
leaves the domain on its previous schedule and moves nothing. `RELOCATE` holds the domain's
exclusive alteration lock from planning through release, so it and a concurrent model change,
placement change, or `DRAIN NODE` of the same domain are mutually exclusive.

The leader refuses the relocation's schedule write when it lost its leadership or cannot confirm
it. A leader whose lease lapsed cannot confirm it, and refuses a new write before appending it. Such
a refusal does not fail the relocation. The relocation answers `OutcomeUnknown` with cause
`LeadershipLost`, and its execution stays applying. Its move stays recorded until the executor of
whoever leads ends it, which leaves the domain on its previous schedule, or finishes it when the
write did switch it. The leader that resumes the relocation, or a repetition under the same execution
reference, first waits until no move the relocation asked for is still recorded. It then answers
with the units those moves switched, `relocated N of M`, whichever leader ended them, and plans the
unit again only when none of them switched. When the move's begin or schedule write is refused
because a node it counted on left, restarted, changed eligibility or membership, or a unit's record
changed since planning, `RELOCATE` plans again from the updated cluster state instead of ending the
command; it fails only when the new plan says the move is no longer possible (for example, because
the destination left). Any other refusal of the write — such as a change to the domain's Models,
configuration, resources or parameters — fails the relocation immediately with the consensus
refusal's reason. A cordon, a join, a restart or a new record of any other node refuses no
relocation.

`RELOCATE` is immediate, non-transaction content, like `CORDON`, `UNCORDON`, `DRAIN`, and
`DROP NODE`, because its plan depends on live cluster state that a queued transaction cannot pin.
`DESCRIBE RELOCATION` is read-only content served by any cluster node. See
[Placement Policies](placement.md#relocating-runtime-nodes) for the statements, the selection
forms, and the plan output.

`DRAIN NODE` cordons first, visits domains and schedule units in canonical order, and continues with
remaining groups and independent units after one times out or when placement node rules admit no
other live, schedulable node for a group or unit. Any unmovable group or unit stays assigned to the
drained node with its state replicas untouched, and the drain moves every other movable unit in the
domain before finishing. Its result lists every successful move, every failure, and each unmovable
group or unit with the placement node rule(s) keeping it on the node. Any failed or unmoved unit
makes the command unsuccessful, while a later `DRAIN NODE` retries the units still owned by the
cordoned node (for example, after another eligible node joins). A drain moves the units the node
runs, whether or not a hard colocation group joins them, and leaves the replicas the node holds. A
node that is left with replicas alone is drained: with one state replica, for example, a moved unit
keeps the drained node as its replica. Endpoint and Syslog listeners bind on every live node and are
not schedule units.

[Shutdown And Recovery](shutdown.md) is the complete account of stopping a node and recovering from
a forced ending. This section states how a graceful shutdown uses the planned handoff above.

A server process begins graceful shutdown when it receives its first `SIGINT` or `SIGTERM`. It
registers both signals before it starts any other work and supervises them until it exits, so a
signal received during startup takes effect once startup completes. Every later `SIGINT` or
`SIGTERM` abandons graceful shutdown: the process logs the phase it had reached and exits at once
with status 128 plus the number of the signal that forced it, without running its remaining
phases. The rest of the cluster observes that exit exactly as it observes a crash.

Graceful shutdown declares one limit, the shutdown timeout, set by `--shutdown-timeout`
(`NERVIX_SHUTDOWN_TIMEOUT`, default `10m`). It bounds only the moves of the node's units to other
nodes, measured on the process monotonic clock from the end of the node's save, and domain pacing
never changes its physical length. The save before it has no limit of its own: it waits only for
work in motion, and a save that never ends is ended by the platform that supervises the node. Units
that could have moved and did not within the shutdown timeout are a cluster disruption: the node
logs it at `error`, runs its remaining phases, and exits with status 1.

When graceful shutdown begins, the process advertises that its current incarnation is terminating.
The incarnation remains live for Raft and for ownership handoffs that move units away from it, while
placement and explicit relocation exclude it as a new destination. A leader whose gossip has not yet
observed the advertisement can still choose the incarnation, so the incarnation itself refuses to
prepare, or to confirm, a planned handoff for which it is the destination; see
[Terminating Incarnation And Placement Eligibility](shutdown.md#terminating-incarnation-and-placement-eligibility).
The advertisement is transient state of
that process incarnation, so a restarted incarnation is eligible again unless the stable node name
is cordoned in Raft. The process then stops accepting on its public gRPC, connector, observability,
and console listeners and closes the client connections they had accepted. Closing a connection
cancels the requests it carries, such as a session stream or a resource upload that is waiting for
its client, so no client can delay the save or the process exit. Once its listeners have closed,
the node is turning off and takes part in no service work: a transaction commit or other command
still running ends at its next await, the node waits for each to end before it saves, and the
recovery that completes a stopped node's work resumes it, after a restart or by the leader that
follows. A leader that is turning off answers another stopping node's request to move its units as a
node that does not lead.

The node then saves what it holds. It stops new intake on all of its ingestors, whatever their `ON
QUIESCE` mode, and its generators stop producing, and every domain it runs reads as stopping on it,
as a domain's `STOP` makes it read. Work already admitted keeps flowing while the node's relays,
processors, emitters, and acknowledgement paths stay alive: Nervix repeatedly force-flushes ingestor
routes, processor collections and route buffers, message-error routes, reingestors, and emitters,
whatever their `FLUSH EACH` cadence, until no work in motion remains, and one more force flush
confirms that nothing is still moving, so work an upstream flush publishes after a downstream node
finished its own flush is not left behind. Held work, which only a timer or further input could
move, never holds the save open: a pending `REQUIRED WAIT` record, the records an emitter holds for
a retry, and the rows a reorderer or correlator holds. The save cuts the held work, reports each cut
by domain, entity and kind, and then stops every domain's execution, which writes its final
checkpoints. What it cut is negatively acknowledged: an ingestor with external acknowledgements
redelivers it after restart, and a `MODE NO ACK` ingestor loses it. The rows a reorderer holds and
the records a correlator holds have saved copies and are cut all the same. The final checkpoint of
their branch is empty, because those copies serve the loss of the owner, not an ending in order.

Then the node's units move. When another live, schedulable Raft voter exists, the node asks the
leader to move them through the planned handoff above, with what remains of its shutdown timeout,
and its moves report `Moved` once every unit moved. When none exists, such as on a single node, on
the last schedulable node of a cluster, or when every node stops at once, nothing moves: the units
stay saved on the node, a restart restores them, and its moves report `NowhereToMove`, a successful
stop.

Graceful shutdown records whether that stable node name was already cordoned before it invokes the
moves. Its cleanup clears the drain cordon only when shutdown began with an uncordoned node, and it
runs after successful, failed, timed-out, or unanswered moves. A pre-existing operator cordon
therefore remains set across shutdown and restart. When the shutdown timeout passes before the node
observes a leader to request its moves from, nothing was cordoned and no cleanup runs;
[Releasing The Drain Cordon](./shutdown.md#releasing-the-drain-cordon) owns the cleanup's bound and
what a cleanup that cannot complete leaves behind. A follower requests both the moves and the
cleanup from the leader over the cluster interconnect, authenticated by its node certificate rather
than by a user credential; see [Topology Cases](./shutdown.md#topology-cases).

Terminal teardown begins once the moves end. It gives each background task at most two seconds to
stop, and finally stops the runtime, consensus, cluster membership, and the interconnect and
releases the node's storage.

`DROP NODE` records the stopped process incarnation before removing its Raft membership. It reads
the newest identity from both live gossip and the failure detector's dead process identities, so a
node can still be removed after Chitchat stops reporting it as live. Delayed gossip cannot admit
that process again. Starting the node again creates a newer incarnation, which can join the cluster
normally.

Unexpected owner loss remains a termination and uses the failover path. The failed task and its
volatile buffers disappear immediately, attached work is negatively acknowledged, and the scheduler
promotes a live replica or chooses a fresh owner. Failover does not wait for the planned handoff gate.
If a former owner disappears while a planned hold is active, that hold aborts without publishing its
candidate; ordinary failover then relocates from the last committed schedule. A placement or model
change planned after a run was recorded lost moves none of that run's units: its schedule keeps them
where the committed schedule places them — owner, copies, ownership transition and WASM guest-state
generations alike, aside from an intentional module rebinding or reset — and failover moves them
once the change ends. Leaving a lost owner's WASM processor unmoved without speculatively failing it
over ensures an unrelated change neither pauses the processor nor advances its guest-state
generation ahead of failover, so surviving replicas keep their stored checkpoints for forced
recovery. A planned
handoff from that run could not complete, since the run can neither drain nor hand its state over,
and its hold would first wait, until the gate deadline, for work in motion to the run, which no
answer ends. The leader starts no failover of a domain while a transaction or an alteration of that
domain is under way, so the change delays the failover of its domain by its own commit.
In a running domain, a model run that keeps the graph nodes, placement rules and unit topology
also leaves a lost replica's replacement to failover. An unused schema can commit before failover
replaces the lost copy. Listeners that run on every node still follow live membership.

Every survivor applies the failover revision on its own, and a partitioned parametrizer promotes
each unit's replica separately, so a relay unit and an attached consumer it routes to can continue
on different survivors. A survivor can then route a batch to a survivor that has not yet started the
consumer the revision gives it. A routed batch that finds no attached consumer of its relay on the
node it reaches is refused: its record acknowledgements fail, and an ingestor with acknowledgements
redelivers the records. Failover is therefore at least once, not exactly once. A stateful processor
that applied a record before its output was refused applies the redelivered record again, as the
[WASM replay contract](wasm-state.md#replay-duplicates-and-exactly-once) and a stateful inferencer's
[forced recovery](shutdown.md#when-the-former-owner-is-gone) describe; see also [Replay, Skips And
Duplicates](inferencer-state.md#replay-skips-and-duplicates).

A survivor can also accept a batch before its own installation of the failover revision reaches the
new route, and forward it to the lost owner. Such a batch never reached the lost owner, so it is
neither refused nor redelivered: once the survivor has installed the route, the batch goes to the
unit's new owner exactly once, without a negative acknowledgement. This holds as well when the
survivor learns from membership that the lost owner left before it installs the route: the batch
waits for that route, holding back nothing the installation needs. A lost owner that returns before
its work moved keeps it and receives the batch itself. A batch the lost owner may have
received before it stopped is still failed for redelivery.

A batch forwarded to a voter that [runs no graph](#a-node-that-runs-no-graph) does reach that voter,
which holds it and never takes it in. Once its work has moved, the voter confirms that it took none
of the batch, and the batch goes to the unit's new owner exactly once as well. In either case the
new owner can be the survivor that has not installed the revision yet. It then holds the batch until
it has, rather than refusing it; see [Cancellation And Branch
Changes](./interconnect.md#cancellation-and-branch-changes).

Failover acts on a voter whose run is recorded lost, on one that said it
[runs no graph](#a-node-that-runs-no-graph), and on nothing else. The leader records the first
verdict through Raft once its own health probes of the run have failed for the whole
node-unavailability timeout, as [Judging A Run Lost](./interconnect.md#judging-a-run-lost) describes.
A voter that answers the leader's probes and runs graphs keeps its work whatever gossip says of it.
Before it acts on a recorded loss, the leader also requires its own latest probe of the run to have
failed. A new leader therefore moves nothing on a verdict it finds until its own probes bear that
verdict out, and withdraws one they refute.

A run recorded lost takes no new work from that moment, and its work moves to nodes that may take it.
A run that answers again before its work moved keeps that work: the leader withdraws the verdict, and
a schedule it was preparing meanwhile is discarded before publication, or refused by the publication
fence, which compares the verdicts the schedule was planned under. A newer run of the node ends the
verdict when it commits its record, and its work is the node's as the committed schedule assigns it.

A leader that has just started, as the first node to lead after a whole cluster restarts has, has
probed nobody yet. No voter is lost until that leader's own probes of it have failed for the whole
timeout, so a voter that returns within it keeps its work and the state that node holds, and there is
no other grace. A voter that never returns is recorded lost when the timeout ends, so genuine owner
loss still makes progress.

Forced recovery stages the destination's checkpoint inventory under the destination process
incarnation and the fingerprint of the unit's target ownership, which covers what the unit's node is
declared as and the record of the unit as the recovery commits it. Applying staged checkpoints accepts
only that exact preparation. A relay that only forwards records owns zero durable checkpoints. Its
committed move can install with an empty inventory if a restart leaves its preparation absent or
bound to the earlier process. A stateful move with missing or mismatched preparation fails and
leaves every saved checkpoint unchanged unless the schedule authorizes a reset of every component.
After activation, the durable completion belongs to the ownership transition itself, so
reapplying its retained schedule after a destination restart or a later domain rebuild preserves any
newer checkpoints the destination has published. A state reset occurs only when the accepted recovery
decision either stages the recreated checkpoint inventory or reports a reset outcome for every state
component owned by the entity.

When current eligibility or leader tenure invalidates an automatic candidate, the coordinator
logs why and asks each destination to discard its exact preparation. An explicit rejection by the
commit fence also triggers discard. If publication returns an uncertain result, such as a leadership
change while the proposal was pending, staging stays available for the schedule that may have
committed. A destination records the rejected round before discarding its unit's staged state, so a
delayed prepare cannot recreate it. A repeated discard matches the same transition, destination
incarnation and ownership fingerprint, preserving newer preparations and activated state.

A forced recovery of a WASM processor also starts a new guest-state generation for every branch, in
the schedule publication that names the new owner, and that schedule is the one the recovery
preparation is fingerprinted against. The destination stages the checkpoints of the generation being
replaced and activation publishes them in the new generation. A snapshot of any earlier generation,
whether it is held by the lost owner, a replica that was offline, or an older preparation, is never
selected, installed, or restored again, even when its revision is higher than every current one. A
planned handoff keeps the generation. Generation transitions are published only by a committed
schedule, so they are serialized with every other mutation of the domain through the same lease or
automatic-decision fence as the schedule itself.

A destination keeps each copy it prepared, durably and keyed by the move, for as long as the move is
recorded. A lost prepare response, the cancellation of the requester's task, a leader change and a
participant's restart, which also ends the hold the participant kept, therefore leave nothing a
sweep has to find: a copy whose move switched to the destination activates when the destination
applies the switch, and a copy whose move ended without switching goes when the destination applies
the end. A participant that restarts is recorded again under its new run, and a switch planned
against its earlier record is refused once that record is committed. Replacement, discard and
activation compare the complete transition of the move, its runs and the unit, so duplicate or
reordered work is idempotent and cannot affect another move's copy.

A copy that a destination reloads at startup names the earlier run of that node, and still
activates: the switch of its move, a transition the move's identity names, installs it as it
installs every recorded move, in the domain's first build at startup, or in place when the switch
commits later. An activation step never rebuilds a destination's running domain; it waits until the
node's schedule application has activated the move, so the domain's other entities keep running with
what they hold.

The entity-gate lease of an alteration, a partition-count change or a WASM state reset is
deadline-bound. It releases its relay fences and ingestor holds at the configured entity-gate
deadline even if the coordinator disappears. A node that joins during a hold applies the published
schedule through its normal revision path.

An unchanged candidate contributes no aspect. An all-no-op batch therefore performs no storage
write or schedule publication and reports `DYNAMIC`, even when the running domain has work that
could not currently drain. A `DROP` followed by `CREATE` of the same key in one batch is compared as
one modification, so recreating a relay with a different schema cannot bypass domain quiescing.
An immediate model command reports the level it executed. A queued model command reports its own
preflighted model level before execution. `COMMIT` reports the maximum effective level actually
executed and the total planned relocations when the transaction moved owners. Nervix recalculates
the effective level and target schedule from the complete candidate at commit time.

An immediate model alteration writes nothing of its own before its schedule publication commits it:
the registry of every node changes only when that node installs the committed revision. If schedule
publication fails, Nervix republishes the previous models and schedule at every quiesce level,
since a publication whose outcome the leader did not observe may have committed; a domain-paused
batch additionally resumes the domain. A model batch that creates, changes, or drops a VHOST also waits until the HTTPS listener
of every live node has installed the resulting certificates, and fails with the node and reason
when one cannot. A batch that did not pause is then rolled back, and the command waits until every
listener presents the restored certificates before it reports the failure. A paused batch has
already resumed by then, so it keeps its committed models like any other failure after activation.
During a replicated transaction commit, the new schedule and transaction progress become visible in
one Raft operation. Each step is planned against the Models the committed planning inputs hold, so
a commit resumed by a later leader reads exactly what the earlier steps committed.

What it does not do is provide transactional semantics for the actual records flowing through the graph. Message batches and ACK state are data-plane hot-path state and are never persisted by the control plane.

### The Record Of A Move

Every planned move is a fact in the cluster's record, written in three steps:

- **Begin.** The requester records the move in the record of every unit it moves or reads, under
  the requester's own domain mutation and fenced by everything its plan read, so a begin is refused
  once any of that changed. A unit takes part in one move at a time: a move recorded later for a unit
  is refused until the earlier one ends, and its requester plans again then.
- **Switch.** The units are placed on their destinations under the move's transition, and the move
  is recorded switched. The requester's own write switches it: `RELOCATE`, `DRAIN NODE`, a stopping
  node and `START` under their domain mutation, a model change or a transaction's `COMMIT` in the one
  indivisible write of its Models, and the partition watcher in its topology update. Consensus
  accepts the switch only while the move is recorded and preparing, and only under the leadership
  that runs it, so a leadership that lost its leadership and leads again never switches a move it
  planned before, whose source may have run on since.
- **End.** The executor ends the move, and the record no longer holds it. An end decided while the
  move prepared never ends one that switched meanwhile. The end records what the move moved, and
  whether it switched, on the command that asked for it, while that command applies.

What a unit's record holds of its move is the move's identity, a UUID that also names the ownership
transition the switch writes; its kind, `planned`; its phase, `preparing` or `switched`; the runs of
the source and the destination; the generation of the unit's record the move was planned against;
and the command that asked for it. Units that move together, every unit one `RELOCATE` moves or a
hard colocation group, share one move. Execution plans read only where the units are, never the move.
`SHOW CLUSTER STATUS` shows `move=<id> move_kind=planned move_phase=preparing|switched` on the line of
every unit that takes part in a move.

One executor on the leader runs every recorded move. The requester that records a move runs its
steps in its own task, and that run carries the move. Once the run ends without ending the move, as
when the requester is cancelled or its write may still be recorded, or once the leadership changes,
the executor takes the move over: it finishes a move that switched, activating each moved unit on
its destination and then ending the move, and it ends a move that did not switch, so its source keeps
its units, unless the command that asked for the move still applies. The leader resumes such a
command, and the run it resumes continues the move under the leader's own leadership when it plans
the same move: the same units, from the same runs of their owners to the same runs of their
destinations. Its steps name the revision that began the move, which the record keeps, so it records
no second begin and a node that has applied the begin answers them, however far behind the newest
revision it is. A run that plans otherwise ends the move it left and begins a new one, and the
executor ends a move whose command no longer applies. No command has to run for a switched move to
finish. The executor reads the record again when it changes, when a run ends, when leadership
changes and when a command execution changes, so a node that starts to lead finds the moves it has
to take over at once. A takeover that fails, as one whose destination cannot run its units
yet does, keeps the move until something that can clear its failure changes, and is then tried
again: the move's record, leadership or the voters, the cluster's live state, which changes when a
participant joins, leaves, returns or becomes unavailable and also as members gossip, or a
participant's report that it prepared or applied another revision. A takeover whose write the
leader's unconfirmed lease refused waits instead until a majority acknowledges the leader again
([waiting to write](consensus-storage-and-replication.md#waiting-to-write)), and proposes nothing
before.
One whose write found the consensus log over its byte cap for the write's whole admission wait is
tried again at once, its next write waiting for room in the log. No timer repeats a takeover.

Every step a node is asked to take for a move (the gate and its drain, capture, preparation,
confirmation and activation) names the move, the leadership that runs it and the revision that
began it. A node answers a step only once it has applied that revision and only while its applied
record holds the move, and refuses a step from a leadership it knows to be over. Each node keeps what
a move left on it by the record alone:

- A destination keeps the copy it prepared while the move is recorded, across its own restarts and
  the end of a hold, and activates it when it applies the move's switch. A leadership that continues
  the move prepares it again, and its copy replaces the one an earlier leadership prepared. It discards the copy once
  it applies a revision whose record no longer holds the move. An activation step activates
  nothing: it asks whether the destination's application of the switch activated the copy, so the
  destination answers it by the record and the copy it holds, whichever of its runs prepared the
  copy. A destination that restarted after the switch answers once its new run applies the switch.
- A former owner keeps the state it froze until its hold ends.
- A hold of a move ends once its node applied the move's end and runs the held units where the
  committed schedule places them.

A destination that applies a switch while it holds no copy of a moved unit, and has not activated
one, does not run the unit, and its answer to the activation step says that the copy is missing. The
executor then records an explicit reset of every state component of the unit, which
`SHOW CLUSTER STATUS` shows as `state_recovery=reset` with the components it reset and which the
command's answer reports, and the destination starts the unit from that reset. A unit never starts
without its state silently.

A command that a new leader resumes waits until no move it asked for is still recorded switched,
continues a move of its that did not switch, and answers with what those moves made, so it answers once whichever leader finished it: a `RELOCATE` answers
`relocated N of M` with the units its moves switched, and a `DRAIN NODE` lists the units moved
before the leader change beside the moves its run makes.

### The Hold Of A Planned Move

A move's source gives its state away when it is captured, and its destination starts from that
capture once the move switched. The hold keeps the source from running past the capture and the
producers from reaching the source, so it lasts for as long as the move needs it and no length of
time ends it. Each participant's hold begins with the preparation deadline, so an engagement that
reaches a participant after its move was given up, or that never drains, ends by itself.
Once every participant handed on what it held, the drain reading that finds a participant settled
freezes its state for capture and takes the hold up, and from then on no deadline ends it. A
participant lets only the leadership it sees leading engage or take up such a hold, because only the
executor of the leader runs recorded moves.

A leader asks for a hold as soon as it leads, and a participant can learn of that election later. A
participant that has applied the move's record therefore keeps the engagement waiting until it sees
the step's leader leading, and refuses it only once the preparation deadline it carries has passed. A
coordinator whose leadership ends while it still engages participants gives the move up at once,
which ends the requests that wait for it, and the next leader continues the recorded move through
the resumed run of the command that asked for it, or the executor takes it over. The hold of a
later move over a unit lasts beside an earlier move's hold over it until that move's end ends it, and
a destination's preparation checks only its own move's hold. An operator's
`RELOCATE` that a new leader runs again after an election therefore does not fail because one node
heard of the election last, or caught up with it last.

A hold ends with its move's end:

- **The move's record ends it.** Every node ends the hold of a move once it applied a revision
  whose record no longer holds the move, whichever leader wrote the end. This covers an executor that
  lost its leadership and one that stopped.
- **The move's executor releases it.** Once the end it wrote is recorded, the run that ended the
  move releases its holds, naming the revision of the end, which only asks each participant sooner
  for what the record already decided.

A moved parametrizer partition reads no relay that the hold could fence, and any node can ask its
owner about a branch. The owner keeps its side of the hold itself: it decides about no branch from
its capture to the end of the hold ([Moving a parametrizer
partition](data-plane-concurrency.md#moving-a-parametrizer-partition)). A node that waits for that
end need not take part in the move, so each node counts the holds it releases and tells whoever asks
([Following Handoff Releases](interconnect.md#following-handoff-releases)).

A move that switched ends only once its destinations activated it and every destination prepared
the revision that runs the moved units. A participant whose hold ends sends what it held to where
the record places the unit, so the node that runs the unit must route by the switch first. A
destination that keeps failing to prepare that revision keeps the move switched and every hold in
place until it prepares it, and no record reaches a node that does not run its unit.

Only the run that records a move writes its switch. A run that gives its move up before any write
that switches it, and cannot record the move's end, as a stopping leader that lost its majority
cannot, ends its own node's hold at once: the move can no longer switch, so its source keeps its
units whatever the next leader records. Every other node's hold ends with the end the next leader
records.

A coordinator can also give a move up while its source still captures a processor. The source then
stays frozen a little longer than the hold, until the branch that is just [handing
over](data-plane-concurrency.md#ownership-handoff-drain-before-freeze) is done.

A participant ends a hold only once it has applied the revision its end names and runs every held
unit where the committed schedule places it. Until then its source stays frozen and its producers
stay fenced, however slowly the participant applies the move. A participant that is cut off from the
cluster's majority learns of no end and keeps the moved part held until it reaches the majority
again; its records wait meanwhile, and none is lost.

A refusal of the switch known to precede the log, or one the applied state decided, ends the move
without switching it. When the outcome of the switch is unknown, because the leadership ended or the
requester's task was cancelled while the write was in flight, the move stays recorded and its holds
stay: the executor of whoever leads then reads from the record whether it switched, and finishes or
ends it.

## Cluster Identity Bootstrap

The membership loop asks the local leader to install a permanent cluster identity whenever applied
state has none. It samples creation time once, submits a generated candidate, and waits for the
commit before seeding initial cluster parameters. Generation or executor admission failures remain
retryable. A later leader can finish an interrupted bootstrap without replacing an installed
identity. First-commit-wins application needs no graph notification or new coordination protocol.
[Consensus Storage](consensus-storage-and-replication.md#permanent-cluster-identity) owns persistence
and recovery; [Node Settings](node-settings.md#permanent-cluster-identity) owns public inspection.

## Continuation Secret Rotation

`ROTATE CONTINUATION SECRET;` replaces the cluster's continuation secret without a selected domain.
It runs outside domain transactions, as an admitted command under its execution reference. The
leader draws 256 new random bits and commits them under the next generation of the secret; the
command answers `continuation secret rotated` once every live node applied the change, so a
continuation sealed before it is refused as `stale_continuation` through any node, and a read that
starts after it pages normally. The write that replaces the secret records the new generation in
the command's execution, so a command the next leader resumes after a leader change only waits for
that generation and never rotates again. [State Inspection](state-inspection.md#sealing) owns how a
continuation is sealed and [Consensus
Storage](consensus-storage-and-replication.md#the-continuation-secret) owns the record.

## Cluster Policy Administration

`ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 250ms;`
changes Nervix cluster policy without a selected domain. It runs outside domain transactions.
Assignments are structured Plexus Models, validated together against the current parameter record,
every committed model and completed resource metadata. Publication compares those captured inputs
again in the replicated apply step. Domain plans carry their parameter record and obtain their
Models from that same consensus snapshot, so a concurrent cap change invalidates their basis.

The command's authoritative effect and applied parameter revision are recorded atomically.
Recovery of an earlier execution observes that progress and never reapplies its values over a
later command. Success waits for the existing runtime readiness barrier.
[Node Settings](node-settings.md#committed-parameter-changes) owns the values and bootstrap contract.

## Licensing Notification Coordination

The licensing coordinator owns separate refresh attempts and an activation/key-bound stream task.
It aborts and joins both on a leadership-tenure change. The stream owns its reconnect cursor and
publishes a bounded coalescing wakeup; only the coordinator starts a refresh, through the existing
serialized request owner. A notification can expedite a foreground or background refresh retry,
while stream reads and backoff never occupy that request turn. The turn counts the operator
statements waiting for it, from the moment one asks until it holds the turn or stops waiting, so
the attempt holding the turn sees every one of them however their requests interleave. While one
waits, a release holding the turn gives it back, and a refresh between retries retries at once:
once when it takes the turn with operators already waiting, and once for each operator request made
while it holds it, so its backoff still spaces every later retry. An operator's own request never
hurries the attempt it makes. A notification hurries a refresh retry the same way but never makes
a release give its turn away, and a queued attempt consumes the notification that preceded its
turn. Failed refreshes retain their pending work and respect retry timing.
Every operation decides from a basis: the tenure its node leads, and the committed licensing state
read after that node [caught up](consensus-storage-and-replication.md#a-leaders-catch-up) with
everything its predecessors committed. The operation asks the service under that tenure and ends
with it, and the cluster's refusal of one of its writes decides it only while the node still leads
that tenure. An operator's statement, its preparation before admission, a resumed command, the
coordinator's own attempts and the stream's connections take their basis the same way, so none
repeats or contradicts what a predecessor already stored. A durable command's record is read after
the wait too, when the command is admitted, resumed and decided, so one a predecessor already
admitted is completed from its record, and one it ended is answered from the record and changes
nothing. The wait for a basis also ends with the node's stop.

An operator's release commits without the turn, so it never waits behind a request in flight. The
commits that end or depend on the activation (the release, the start of a key rotation and a
refreshed decision) take one commit order instead, held only around their consensus writes and the
reads that decide them, and never while a request waits for the service. A release that finds a key
rotation pending takes the turn and finishes the rotation first. A refresh ends once the cluster no
longer holds the activation it was for, and its decision applies only while the cluster still holds
that activation, so a release that committed first is never reported as a refused decision.
The coalesced hint retains its activation and the revisions reported by a sync. After acquiring
the request turn, an automatic refresh compares that requirement with the fresh committed
observation. A foreground response that already covers those decision, conditions and trust
revisions satisfies the sync without another service request. A refused response commits nothing
and covers nothing, so a sync that reports the decision the service issued for it still
refreshes. Neither does a response the leader could not write because it lost its leadership or
could not confirm its lease: an automatic refresh keeps its pending work and asks again. An explicit
refresh still runs.
A notification-revision gap, decision or trust event remains an invalidation, including a change
that arrived after an in-flight response was issued; a due deadline or revoked signing key also
continues to require refresh.
The independent deadline timer and normal due polling continue while the stream
is silent or reconnecting. [Cluster Licensing](node-settings.md#cluster-licensing) owns the public
contract and settings; [Shared Licensing Protocol](licensing-protocol.md#notification-payloads)
owns the hint payloads.

## Run-Bound Scheduler Admission Decisions

A returning server run — or an existing process whose previous admission grant was revoked after
being recorded lost — cannot activate standing placement solely from its node name on disk after
linearizable catch-up. After its own `NodeRecord` commits and a fresh strict quorum read applies
locally, the node commits a `RequestRunAdmission` naming its exact `ClusterNodeIdentity`,
non-zero `AdmissionGeneration`, and strict-read log index.

The leader scheduling loop evaluates pending run-admission requests after reconciling schedules and
server listener lists (building committed graphs directly from consensus inputs when the leader's
own registry view is not yet published, so bootstrap, learners catching up, joint membership,
single-voter clusters, and whole-cluster restarts always make progress). Before proposing
`CommitRunAdmissionDecision`, the leader validates its leadership tenure, live run eligibility
(excluding lost, terminating, or superseded runs), and canonical authorized units (honoring move
phases so a `Switched` former source is never re-authorized). Commit-time fencing checks leader
tenure, `placement_generation`, `runtime_revision`, and `node_record_revision`; if inputs moved,
the scheduler immediately refreshes and retries. A returning server may be reaffirmed for identical
placement, revision, and model digest, or authorized for zero units without rewriting unchanged
Models.

Every local publication and execution boundary — registry view publication, route installation,
passive recovery, prepared and ready reports, ingestor activation, domain clock installation and
tick publication, planned move activation, and WASM state resets — rechecks that the locally held
decision still matches the committed consensus decision. Within a single process, revoking a grant
advances `AdmissionGeneration` and resets `ApplicationProgress` so late progress reports from an
earlier admission cannot satisfy a later barrier. Remote statement entity gates also carry the
statement's base `required_revision` so a returning server waits until it has prepared that
revision before closing relays.
