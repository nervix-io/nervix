# Consensus Storage And Replication

*Plexus, the Nervix graph definition language.*

Nervix uses Raft to replicate the control-plane state described in the
[Control Plane](./control-plane.md). Each node keeps its own durable log, applied state, votes,
membership, and snapshots. This chapter defines when those records are durable, how a leader paces
replication, how storage and memory stay bounded during catch-up, and what recovery may observe.

Consensus traffic uses the authenticated pools and admission classes described in
[Cluster Interconnect](./interconnect.md). Consensus storage is node-local: a quorum makes a command
committed, while every node independently persists and applies the committed log.

The replicated transaction report and its content-addressed topology use this durable path;
[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) defines which planned
and actual facts that report retains. This chapter owns log reading, snapshot transfer, and the
storage bounds that carry large reports.

Consensus request and append-stream responses carry the fixed `ConsensusRequestError` wire
outcome, classified at its source owner for the compiler failure-contract gate. Local storage and
Raft failures retain their contextual reports before this projection. Opening the node database
also preserves the typed storage cause below startup context; a consensus keyspace in that
database returns the separate layout context. [Errors And Diagnostics](errors-and-diagnostics.md)
owns the compiler and propagation rules.

## Durable Write Path

Every consensus mutation uses a full synchronization barrier that asks the filesystem to persist
both data and filesystem metadata. The device and filesystem must honor that request for the
host-power-loss guarantees in this chapter to hold. This durability promise, `fsync every append`,
is fixed by the build and is a prerequisite every node publishes: a node that promised anything else
would give its acknowledgements another meaning, so it is refused at join, as
[Node Settings](node-settings.md#the-prerequisite-list-is-closed) describes.

The path from a proposal to its reply has four distinct boundaries:

```text
client        leader log             follower logs          leader state machine
  |               |                       |                         |
  |-- propose --->|                       |                         |
  |               |-- SyncAll append ---->|-- SyncAll append       |
  |               |<----- quorum has the committed entry ----------|
  |               |------------------------------------------------>|
  |               |                      SyncAll applied range       |
  |<------------------------- applied response ---------------------|
```

| Boundary | What it proves |
| --- | --- |
| Appended | This node synchronized the complete log batch. It does not by itself mean that a quorum committed the entry. |
| Committed | A Raft quorum durably appended the entry. A node that has not applied it can replay it from the log or receive it again from the leader. |
| Applied | This node atomically synchronized the semantic changes, final applied position, membership, transaction progress, and revision for the applied range. |
| Client acknowledgement | The leader durably applied the command and produced its semantic response. Nothing acknowledged at this boundary is lost by process or host failure on storage that honors synchronization. |

### Appended Batches

Entries already ready for storage are encoded into the fewest reservation-bounded atomic writes.
One write performs one synchronization. A larger submission is split only when the next complete
entry would exceed the write's admitted memory; an entry is never split between writes.

The append call returns to Raft after the storage job has been admitted to the single ordered
consensus worker. Its I/O-completion signal is delivered later, after the write and synchronization
finish. Raft can keep its core responsive while storage works, but it cannot count the append as
durable before that signal. A vote, truncation, purge, or later append queued behind it observes the
same worker order.

A genuine failure of the consensus database stops the node at once: an open or recovery, a read or
an iteration, a commit, which writes and synchronizes together, the synchronization the node makes
before it closes the database, and the storage engine's own background work. The owner reports the
failure where the storage engine returns it, and the process exits with status `1` before it
acknowledges anything more; see [Local Database Failures](./shutdown.md#local-database-failures).
The store also marks itself failed, so a node without a process watchdog, such as one a test runs
in its own process, refuses later writes with
`consensus storage stopped after a failed write; restart the node to recover`. The error can arrive
after the device completed the write, so a failed or disconnected request is an uncertain outcome,
not proof that the command was absent, and the node never retries the write or reads it back to
find out. Recovery reads the durable state to decide, and the other members see the node leave
through their ordinary liveness, electing another leader if it led. The decision stays local: no
decision of the replicated state machine depends on it.

Consensus startup, proposal, and membership operations carry contextual error reports locally.
Database open failures retain their I/O cause; Raft configuration, startup, and handler
registration failures retain the failure beneath the startup context. A rejected proposal keeps
its Raft cause while classifying a known redirect as leadership loss, a fatal storage failure as
storage, and other Raft write failures separately. A leader whose lease lapsed, because no quorum
acknowledged a heartbeat or append it sent within the maximum election timeout, refuses a proposal
before appending it with a redirect that names no leader. That refusal is leadership loss as well,
although the node can still lead, and nothing of the refused proposal reached the log. It is
observed as an unconfirmed lease when the node led the same term when it proposed and after the
refusal, and otherwise as no known leader. A
state-machine refusal remains a typed conflict, distinct from a storage or leadership failure.
These classifications determine whether the control plane redirects, retries, or reports an
uncertain failure; it does not parse the error message to decide.

Transaction mutation checks also create local reports. Raft's applied response retains its
existing serialized `TransactionMutationError` outcome, so report frames are local to the state
machine evaluation. The proposer creates a new report from the exact typed outcome received over
Raft and adds transaction context when the control plane takes ownership. The response encoding,
client acknowledgement boundary, and recovery rules in this chapter are unchanged.

### Applied Ranges And Client Replies

Committed entries are applied in order. Entries already available together share an atomic write
until adding the next entry's changes would exceed the reservation. That write contains the final
semantic records and metadata for the whole range. After synchronization succeeds, the node
publishes the resulting coherent revision and then answers every entry in the range.

One command may expand when its archive becomes independently keyed transaction report, commit-plan,
and topology records. An applied command therefore reserves 16 MiB from the Commands class: up to
8 MiB for the normalized records and keys, with the other half retained for Fjall's journal encoding
and moving batch descriptors. The reservation is released after synchronization. This keeps a
multi-mebibyte report atomic without making storage memory proportional to retained history.

### A Leader's Catch-Up

A node leads from the moment it is elected, and it may not have applied yet what its predecessors
wrote. It commits their last entries together with the first entry of its own tenure and applies
them after that. A leader that decides a proposal from its applied state in that moment may
contradict a change its log already holds, and the state machine refuses the proposal. Such a leader
first waits for its caught-up tenure, the `Proposer` operation the licensing operations and the
[judgement of lost runs](./interconnect.md#judging-a-run-lost) use.

A leader has caught up once the newest entry it applied is one its own tenure wrote. A new leader's
first entry follows everything its predecessors left in its log, and entries apply in log order. The
leader's node is part of an entry's leader identity, so two leaders of one term are told apart. A
process that restarts before anyone replaced it resumes the tenure it led and writes no first entry
again; it has caught up once it also applied the end of the log it found when it opened its store.

A leader that caught up is answered at once, from what its node knows about itself: it asks no other
node, and a cluster that cannot reach a quorum changes nothing for it. The wait has no limit of its
own. It ends once the node caught up, when its caller gives up, and, as a loss of leadership, with
the tenure and with the node's consensus. A leader cut off before its first entry commits therefore
waits until it reaches a quorum or its tenure ends. Reads through an `Observer` keep their contract:
they return what their node applied, and wait for nothing.

### Waiting To Write

The leader can accept a new write while its lease is confirmed. A lease is the period during
which the leader can record changes after a majority of voters acknowledged it.
The consensus crate reads the most recent majority acknowledgement from Raft and uses Raft's
configured lease length. The sole voter in a one-node cluster can write as soon as it leads.
Unrelated log and heartbeat metrics leave a waiting writer asleep.

The wait returns once the leader has a usable lease in the term the writer was waiting for.
A writer that was refused can require an acknowledgement newer than the one it used. A sole voter
needs none, so its refused write may be proposed again at once. Raft checks again when a write
reaches it. The wait ends with loss of the term, Raft shutdown, or caller cancellation.

| Why a proposal was refused | What lets the operation continue |
| --- | --- |
| Another node leads, a transfer forwards the write, or an election has left the leader unknown | The topology publication reports the next election. A clock move is reconsidered by the node that leads. |
| The same leader has an unconfirmed lease | A majority replies and confirms its lease in the same term. |
| The domain is held for a mutation | The committed-state publication lets the clock reconciler see the hold's release. It can keep reconciling other domains. |
| The retained log stays above its cap for the admission deadline | The store announces a successful removal after recording the new byte count. The same event covers purges and truncations. The waiter reads the current size and retries when it fits. |
| A voter promotion or another membership change times out | Membership reconciliation follows Raft's progress for the learner. |
| Raft stops after a storage failure or a fatal write failure | The local wait ends. A new leader or restarted node needs its usual readiness before it proposes. |
| The state machine returns a response that does not belong to the command | The operation ends with a diagnostic because its outcome is unknown. |

Before it proposes a domain lease acquisition, a backup reads the committed lease and domain
status together. The store keeps one notification with the latest mutation-lease revision and
publishes it when the set of leases changes. Command and transaction completion, explicit
release, and recovery all publish through the same store. An unrelated applied entry, including a
refused lease acquisition, leaves that notification unchanged. The domain status notification
also lets a waiting backup see when a stop finishes or is withdrawn. The backup's cut deadline
limits these waits and any wait for log room before it proposes.

### Storage Working Sets

Every storage operation charged to the Commands class reserves the same 16 MiB working set: an
appended batch, an applied range, a log chunk, a full log read, the log state read, the retention
boundary scan, a truncation and a purge. Every read of stored log entries is Commands work: the
database hands each stored entry out whole, even to a read that needs only its key, its length or
its log id, so the read holds the whole entry, up to one 1 MiB command. Decoding an entry adds its
validated copy and the values it decodes into. The log state read decodes the
last entry to learn the log id it ends at, and the retention boundary scan reads each covered entry
it passes to add up their lengths, so neither fits the management working set below. The
default 24 MiB Commands budget holds one such working set with 8 MiB beside it. The store admits
these operations through turns of its own, as many as the budget holds working sets while keeping
room beside them, which is one with the default budgets. An operation takes a turn first and asks
the Commands class for its working set only while it holds one.

An operation waiting for a turn holds no place in the class's queue. A place in that queue takes
every byte the class releases until it is satisfied, so a storage operation waiting there would
hold the class's remaining room for itself until the store's own earlier working set ended. Storage
operations instead wait for each other at the turn, and the rest of the class stays with its other
work: an ingestor's control call, a replication frame being encoded and a follower's answer find room
beside the working set the store holds. A working set returns its bytes before its turn passes, so
the next one is admitted without waiting in the class.

The turns hold no more working sets than the budget already held at once, and they do not change
the order in which the ordered storage worker runs admitted operations.

The log state read and the retention boundary scan take their turn like any other Commands
operation, and neither holds a turn, a working set or a log chunk when it asks for one. Raft reads
the log state only while it starts, between its other storage operations and never while it holds
a log chunk, and the retention task measures the covered log between its passes. Neither therefore
waits behind a turn its own caller holds. A Raft append that arrives while one of them holds the turn waits for it, as it waits for an
applied range, a purge or a log chunk.

Snapshot storage uses an independent turn. An operation admits one bounded section and its
working buffers in Data, with access to the Quiesce Extra. Further snapshot sections wait for the
storage turn without reserving memory. Commands storage keeps its own turn. Both return their
memory before passing their turn, and a cancelled wait releases its place in the queue.

Vote and committed-marker reads and writes, the check for stored Raft state and the store's idle
barrier are management work. Each reserves four management events from the Management class,
272 KiB with the fixed 68 KiB event, and takes no turn. A durable write charges at most half of that
reservation, two events, to the records and keys it writes, which holds a record as large as a whole
management event while its encoding buffer doubles; the votes and log positions it writes are far
smaller. The other half is retained for Fjall's journal encoding and moving batch descriptors, as in
the Commands working set. The check for stored Raft state reads the log only on a node without a
vote. Raft saves a vote before it appends any entry other than the single-node membership entry that
initialization appends first, so the log of a node without a vote holds at most that one small
entry. A node refuses to start with a Management budget smaller than this working set, so no
reservation of these operations can exceed its whole class
([Node Settings](node-settings.md#execution-capabilities)).

A crash after a log write and before application does not lose an acknowledged command. If the
entry was committed, recovery streams it from the log and applies it. If it was not committed, a
later leader may discard it. In either case, the client had not yet received an applied response.
A crash or lost connection after durable application but before delivery of the response can leave
the client uncertain even though the command took effect; persistent administrative requests use
their stable execution reference to join or retrieve that result.

An activation log entry carries its admitted command reference. The state machine reads the
signed decision and binding from that execution and stores the activation and the completed
effect together. Consensus recovery and snapshot installation preserve that effect even when
the license is later released and the activation's final reply is still being recorded.

Transaction tombstone removal evaluates age and the current applying command records together in
the state machine. An applying transaction request retains its finished target, and an applying
ordinary command retains its internal transactions, including planning refresh attempts, by their
mutation owner. Their commit plans and reports remain durable with the tombstones. The leader uses
the same eligibility decision to avoid cleanup proposals while every aged tombstone is retained;
application rechecks it so a proposal cannot race a newly admitted consumer. Once the last consumer
finishes, the original terminal timestamp determines eligibility, without an additional window.

Each revision keeps three indexes of its transactions in memory: open transactions by inactivity
deadline, the transactions whose commit is in progress, and finished transactions by the instant
each finished. Every mutation keeps them in step with the records and loading rebuilds them, so
they add nothing to the stored shape. The leader reads its due expiries, recoveries and removals
from them, so a pass costs the transactions that are committing or due, never every open
transaction or retained tombstone.

Transaction application completion persists the actual quiescence history and actual effects in
the same applied state-machine boundary that changes the step from applying to applied or failed.
Recovery therefore sees ordered requested, confirmed, failed or uncertain, and released outcomes
without inferring them from a client timeout. These records contain control-plane scope,
attribution, and non-sensitive diagnostics only. Runtime payloads, acknowledgement maps, connector
buffers, and handoff bytes remain volatile data-plane state.

### Restore Checkpoint Reclamation

Restore checkpoint reclamation borrows the applied state through `with_restore_state_reclamation`
and retains its read guard across node-local bounded storage deletion. Its caller takes the
checkpoint installation barrier after this guard, in the same order as staging and publication. The
retention view keeps the current generation of every applying restore and any generation ahead of
the applied log; without an applied log it keeps all generations. Leadership and lease expiry alone
do not end an applying execution's retry lifetime. Terminal, expired, missing or superseded
executions no longer retain an applied unpublished generation. The runtime store protects its
selected durable publication independently. Within the selected initial or restored namespace, the
store retains only chunk sets referenced by the same view's segmented header and exact checkpoint
revision; segmented or inline replacement, header purge and incomplete unpublished revisions permit
bounded chunk deletion. Snapshot retention preserves preexisting readers, while the installation
barrier serializes ordinary, replica and ownership writes with cleanup. This adds no consensus
record or log mutation and never removes a replicated incomplete-installation gate. Because the
sweep holds that read guard for its whole duration, as staging and publication jobs do, the node
publishes its next applied revision only after the job finishes. A targeted reclamation of released
chunk sets reads no consensus state and takes no such guard: it checks the store's own selected
publication, holds and headers under the installation barrier. See [Restore Staging
Maintenance](backup-and-restore-architecture.md#restore-staging-maintenance) for the node-local
cleanup boundary, and [Backup And
Restore](backup-and-restore.md#restore-checkpoint-storage-quota-and-metrics) for the quota and its
metrics.

### Coordinated WASM Reset Publications

A Plexus reset first records a typed ordered transaction step with what it read of the domain, its
statement identity, and reset scope. That record changes no processor Model or unit by itself;
the coordinator uses its retained execution reference for the `Publishing` and `Ready` mutations.
If the leader stops after recording the step, transaction recovery resumes that same reference.
An expired outer command reference is refused at admission rather than starting a new step.

A coordinated WASM state reset stores its command execution reference, exact branch scope, phase,
and advanced guest-state generation in the record of each unit the scope selects. The first applied
phase, `Publishing`, is the irreversible authority boundary: after that applied response, restart and
leader failover continue the new generation even when its fresh guest state is not usable
yet. Repeating the same request rejoins that publication rather than appending another generation.

A fresh guest's first save is runtime state: the owner holds it in memory, and its copies follow to
the replicas and the disk like those of every later save. Live replicas install the published
generation before the owner starts the fresh branches. The branch-lifecycle checkpoint names a
selected branch all the while the reset replaces its guest, and the start of the fresh branch
advances that checkpoint's revision. Once the owner holds the first save of every selected
branch in memory, a second consensus mutation changes the same reset to `Ready`; it waits for no
replica and no disk, because an owner lost before the first copy leaves the new generation without
state, which is where a fresh guest starts. An applied response proves the application of the leader
alone, so after each of the two mutations the coordinator waits until the owner's node has applied it
too, before it asks the owner to act on it. The selected relay scope remains fenced until then, at
most until its gate's deadline. Success is returned only after every live node has applied the
command's outcome, and `Ready` before it. A follower or offline replica that skips
the intermediate runtime activation still catches up through the ordered unit records and cannot
accept a checkpoint from the replaced generation. Thus a pre-publication failure leaves the old
schedule authoritative, while a post-publication failure is recovered as committed but not yet
usable rather than rolled back or acknowledged early. See [Coordinated
Reset](./wasm-state.md#coordinated-reset).

## Replication Pacing

The leader keeps one ordered append stream to each follower. That stream uses the replication pool;
heartbeats and leadership probes use a separate management connection so a slow or flow-controlled
log transfer cannot consume the path that maintains the leader lease.

When the leader cannot reach a follower, OpenRaft pauses before it replicates to that follower
again: 200 milliseconds at first, doubling to one second, set by `--raft-replication-backoff` and
`--raft-replication-backoff-maximum`. OpenRaft sleeps that pause itself, and only the end of the
replication stream cuts it short: the adapter supplies the series of pauses and cannot end one
that has started. The return of the follower's link therefore does not end the pause, unlike a
request the interconnect sends again ([Sending A Request
Again](./interconnect.md#sending-a-request-again)), and copying to a follower whose connection
returns resumes at most one pause later. It is the one retry towards another node that keeps its own
settings, a declared retry of the library.

Before opening an append stream, the network adapter consumes the caller's first request. OpenRaft
applies its retry delay and cancellation while producing that input; even an immediate local
admission rejection therefore passes through the caller's gate. An ended input opens no transport.
Leading empty requests, including finite catch-up probes, use the management heartbeat operation
and its deadline. Each answer confirms that request's previous-log boundary; a conflict, higher
vote or incomplete acceptance ends that input before any data stream opens. Before a first data
request whose previous-log boundary has not been confirmed by a preceding empty request in the
same input, the adapter checks that boundary with an empty management request. It carries the same
vote and previous-log identity, with the commit position capped at that boundary. A conflict,
higher vote or incomplete match is returned to Raft before data-stream admission. A request that
starts at the beginning of the log has no preceding entry to check.

The first data request remains charged during prefix verification and stream setup. Once its
prefix matches, its complete original vote, entries, previous-log identity and commit position
join the remaining requests exactly once on the ordered stream. Subsequent empty commit updates
stay on that stream alongside data batches. A data request's prefix check and stream admission
share its one setup deadline, `--raft-append-idle-bound`. The caller's leading empty probes retain their
heartbeat-derived deadline; their soft TTL does not constrain a data request's prefix check.
Waiting for the caller's next request belongs to the caller's lifecycle, rather than to connection
setup. Prefix confirmation is local to one input; it is not cached across stream generations.
A finite probing input and a subsequent pipeline input have distinct stream lifetimes even when
both complete successfully.

One replication batch targets 1 MiB and stops at 256 entries. Prefix verification lets a new leader
find a lagging follower's matching boundary without transferring rejected data batches over a slow
link. The entry and byte caps still bound each admitted batch. Commands remain whole, so the first
command may take a batch past the target; the encoded replication operation is bounded at 2 MiB.
Submissions and answers stay in log order. A conflict, higher vote, partial acceptance, stream
failure, or liveness failure ends that stream generation after its first result. Raft resumes from
the last progress the follower confirmed.

A batch the leader cannot write to the stream, because its encoding exceeds the operation limit,
the node's executor refuses to encode it, or the transport fails while sending it, is a stream
failure too. The batches submitted before it still receive their answers, and then the generation
ends with that failure. It never ends as if its input were exhausted while that input still held
unsent requests: OpenRaft takes an answer stream that ends without an error to mean that every
request it sent was answered, and would send the unanswered rest again from the follower's last
confirmed position under the same in-flight request. A new leader that has not yet confirmed any
position would then acknowledge its probe below the probe's own start, which OpenRaft treats as a
broken invariant: in a debug build its Raft core panics, and every later write on that node fails
with `raft write failed: panicked`.

The three-node failed-submission regression transfers leadership with a retained log and a
lagging follower. It arms the successor before the transfer, then fails exactly its next nonempty
submission to that follower at the sender's failure boundary. Empty management probes and other
followers continue; the selected follower's later traffic also continues. The captured request
must start above the first replay batch's end. With OpenRaft's initial midpoint
`floor(searching_end / 16) * 8` and a 256-entry batch, 528 retained entries are the first history
whose probe's previous index, 263, exceeds a replay's index 255. The scenario checks the actual
boundary, transaction attachment and commit, follower catch-up, subsequent writes, and a strict
read confirmed by the successor. These progress assertions also apply when debug assertions are
disabled. The one-shot control and captured request are in-memory test state; ordinary builds
retain only an inert zero-sized control.

The leader permits at most 16 unacknowledged batches for one follower. It also waits whenever its
unacknowledged bytes plus the next 1 MiB target would exceed 16 MiB. Because one complete command
may cross the target, measured outstanding bytes may exceed that target budget by the excess of one
encoded batch; the 2 MiB operation limit remains the hard bound on that batch. The node's Commands
memory budget separately bounds the aggregate encoded and decoded copies across all peers.

### Progress-Based Liveness

Opening an append stream has the `--raft-append-idle-bound` deadline, five seconds by default, a
Raft replication timer rather than a transport deadline. Once open, the stream has no age limit.
With a batch outstanding, it is considered stalled only after that same bound passes continuously
while both of these are true:

- no answer arrived;
- the follower accepted none of the leader's bytes.

An answer or transport flow-control progress restarts the idle window. A stream with no outstanding
batch can remain idle indefinitely. The time required for a follower to synchronize one batch is
therefore not treated as a failure while the transfer is still moving.
The interconnect frame writer records every nonzero flow-control grant as the follower accepting
bytes, including grants within one large append frame, and the append stream's idle window
restarts on it; the transport itself applies no read or write deadline to the stream. Catch-up at a
limited byte rate can therefore preserve its append stream across many idle-bound intervals.
The native writer checks both a moving and a stalled receiver. The public rate-limited follower
scenario sends opaque TLS bytes through a bounded test proxy at 32768 bytes per second and checks
the applied domain backlog within its assertion bound and the bytes carried by the paced path.
Append stream openings observe actual data-stream setup; initial empty probes do not open those
streams. A data-setup attempt includes its prefix check, even when that check fails before a stream
can open. The separate replication-attempt observation counts one caller input after its first
request passes the caller's retry gate, including a management probe refused before data admission.
Ended input counts no attempt. The departed-follower scenario uses that observation for its nonzero
attempt and retry-delay assertions; data-attempt and data-opening observations retain their separate
meaning. Native transport regressions cover finite probes, the transition to data, ordered empty
commit updates, rejected probes and a batch the stream cannot submit after an answered one. The
public catch-up scenarios retain their stream-count and
time assertions and change no product deadline.

One heartbeat request remains in flight per follower. Its worker and management request wait up to
the leader lease, the maximum election timeout (twelve heartbeat intervals, three seconds at the
default 250 ms heartbeat). An acknowledgement received inside that bound renews the lease by the
request's sending time. An answer that exceeds that request's lease-sized deadline is discarded;
the lease check still uses the acknowledged request's sending time. Initial empty replication
probes retain the shorter soft request deadline, capped at `--raft-append-idle-bound`, five seconds
by default; they do not maintain the heartbeat worker's lease. Replication answers also prove leader contact, so sustained writes
suppress redundant heartbeats for an automatically derived window. The window is no longer than the
heartbeat interval or half the gap between that interval and the minimum election timeout, which,
with the election timeouts derived at six heartbeats, is one heartbeat interval. This keeps the
heartbeat interval plus the suppression window below the minimum election timeout. The heartbeat
scheduling interval and both election timeouts are unchanged by the longer answer wait.

Nervix pins the maintained OpenRaft alpha.33 worker correction because that worker owns an
independent response timeout. Extending only the interconnect request would still lose the answer
when the worker stopped waiting after one heartbeat interval. The pin keeps the worker and
interconnect response waits within the same lease-sized bound while retaining the registry runtime
and macro support crates.

The independent paths matter when a follower has slow storage: its append answer may take much
longer than a heartbeat deadline, while management traffic still prevents an election. Changing the
heartbeat interval does not change the append stream's progress bound, `--raft-append-idle-bound`.

### A Quorum Over A Lossy Link

When only a bare quorum of voters is reachable, such as two of three while the third is down, every
commit needs all of them and the leader's link to each. When such a link loses packets but stays up,
TCP recovers them by retransmission under the host kernel's retransmission timeout, which grows
exponentially while the losses continue; Nervix does not tune it. An exchange whose deadline passes
before its retransmission arrives fails and is retried: a heartbeat at the leader lease, and an
append stream at its `--raft-append-idle-bound` setup or progress bound, five seconds by default. Commits can therefore stall, leadership
can move between the reachable voters, and a control command, which needs several commits in
sequence, can time out.

Nervix sets no bound on such a stall. It lasts until the loss ends or another voter becomes
reachable, and it loses no committed entry.

### Follower Memory And Backpressure

A follower takes a Commands-budget reservation before it decodes an append batch. It retains that
reservation until Raft has durably appended the batch and produced its answer. The default resident
window is four decoded batches per live stream. Reaching the window stops frame reads before another
batch is decoded, closes the HTTP/2 flow-control window, and makes the leader wait.

The default 24 MiB Commands budget is validated to hold the complete resident window beside one
command state storage working set, the room the durable append of those entries waits for, and
beside one maximum-size 2 MiB batch being encoded. A follower whose window is full therefore never
waits for room only its own window can release: its append waits only for room other work frees. Other command and replication work shares that aggregate
budget, so concurrent or superseded streams cannot grow memory without admission. Ending a stream
releases its queued batches and reservations; batches from a generation the leader abandoned do not
remain uncharged in the Raft core.

## Follower Catch-Up And Learner Promotion

A follower whose required log suffix is still retained receives bounded append batches over its
stream. If the leader has already purged part of that suffix, the follower receives the current
snapshot and then the remaining log. Client proposals and management heartbeats continue while the
catch-up runs.

A discovered node joins as a learner once the leader has read its published prerequisite record and
found it compatible with the record of every live voter whose run it accepted. The leader leaves any
other candidate outside the membership and logs why once while the reason holds: at `debug` while
the candidate has published no record the leader can read, and at `warn` with the voter and the
mismatch when it cannot run beside a voter. It refuses the run of a voter that cannot run beside an
older voter's run the same way, without changing the membership. A run outside the membership that
the leader refused stays outside, with the verdict it received, for as long as gossip shows it,
even once no live voter would refuse it. Licensing never refuses a run: it limits no base feature.
[Prerequisites At Join](node-settings.md#prerequisites-at-join) describes the verdicts the leader
publishes and what a refused node does. Each membership reconciliation gives a blocking learner
catch-up attempt ten seconds. Promotion to voter is proposed only after that attempt reports the
learner has confirmed a log prefix within the configured replication lag allowance. An absent
confirmation proves no catch-up, even on a short log whose numeric distance fits the allowance;
the current lag is checked again if the leader's log grows while confirmation waits. The
membership change has its own ten-second bound. A catch-up timeout leaves
the node a learner. A failed reconciliation records `raft membership reconciliation failed`, and
the one-second reconciliation loop tries again while ordinary replication continues.

A voter change first commits a joint configuration and then commits its uniform target. The joint
configuration requires a majority of each constituent voter set; its union is not a uniform quorum.
If the second step is refused or interrupted, reconciliation finishes the recorded target before
planning another admission or address update. It preserves existing learners and completes the
removal of voters excluded by a `DROP NODE`, rather than deriving a replacement target from the
joint union or from gossip. The maintained OpenRaft completion operation checks the effective
membership and proposes its continuation in one synchronous Core turn. A read before the request
is only an observation: another request or a peer update can finish that transition before Core
handles completion. An already uniform Core returns its effective and committed records without
proposing an entry. A still-joint Core flattens its current target through the ordinary membership
commitment, leader and lease gates, preserving independent learners and the existing removed-voter
policy. Nervix then waits for the returned uniform membership to be committed. A timed wait counts as
success only when the observed configuration is committed and uniform. Leadership changes and
retries can continue the same committed joint transition.

When discovery reports a different interconnect endpoint for an existing member, reconciliation
replaces that member's recorded Raft address. A returning voter keeps its voter role; it is not
re-added as a learner. Once the committed membership contains the advertised address, subsequent
reconciliation passes propose no further address change. The stored address supplies recovery
contact hints; Raft traffic resolves the authenticated node identity through the interconnect.

The consensus event stream and `info` log record `raft add learner`, `raft wait for learner`,
`raft update address`, `raft promote voters`, and `raft membership updated` transitions. Every
report on the consensus event stream reaches the node's sessions as a `Leadership` notice.
`SHOW CLUSTER STATUS` reports the local `raft.last_log_index`, `raft.last_applied`, and each member's
learner or voter role and recorded address. `raft.membership_joint` says whether the effective
configuration still requires multiple majorities; `raft.membership_committed` says whether that
effective configuration is committed. A converged voter list requires `membership_joint: false`
and `membership_committed: true`, as well as the expected voter identities.

### The Registry Is A View Of One Admitted Revision

Consensus is the one durable home of the graph definitions. Each domain's Models live in its schedule
records, and the registry keeps no stored copy of its own. A node, including a returning one or the
single voter of a one-node cluster, builds its registry view only after it has caught up with a
majority since it started: its runtime admission confirms a log boundary with a strict read,
waits until the local state machine applied it, and builds the view from the state applied there.
Log replay and snapshot installation both lead to the same admitted state, so a node rebuilds the
same view whichever brought it current. A domain the revision no longer holds is not in the view,
even when the node last saw it before it stopped.

The view replaces the previous one as a whole, never domain by domain, and never with a view of an
older revision. An installation that stops part way, as when the process dies, publishes nothing
and leaves nothing behind: the next start begins from consensus again. A node that has not caught
up builds no view from its local log alone, so it never judges a combination of definitions the
cluster did not commit. [The Registry View](./control-plane.md#the-registry-view) describes what
such a node still serves and what waits.

## Bounded Log Reading

Committed-range application, startup replay, and leader-bounded replication streams read the log in
successive admitted chunks. A chunk targets 1 MiB or 256 entries, whichever is reached first, and
one oversized first entry travels alone. The reader releases the ordered storage worker between
chunks and retains the chunk's working set, its memory charge and the store's Commands turn, until
its entries have been handed to the consumer. Handing out the final entry releases the exhausted
iterator allocation, its charge and its turn before that poll returns. A consumer that parks with
its final entry therefore holds no empty chunk that could keep another reader or an ingestor control
call out of the Commands class. A chunk that still holds entries, such as a replication stream's
while its follower has not answered, keeps its working set; another reader or storage operation
then waits for the turn rather than in the Commands class, so an ingestor control call still finds
room. The reader retains an explicit exhausted boundary, without the allocation, so a subsequent
chunk still yields before requesting the ordered storage worker.

There is no range-size failure at 2 MiB or at any other aggregate backlog size. A committed range
and a startup backlog may span any number of chunks. The state-machine worker applies the entries
already read before requesting another chunk, so a large backlog does not have to exist as one
allocation. A replication read also revalidates the leader's durable vote at every chunk boundary;
it stops rather than reading through a truncation performed under another leader.

## Log Retention And Admission

`retained_bytes` is the sum of the encoded values for the log entries the node currently holds. It
includes entries still in Fjall's memtable and excludes purged entries, tombstones, stale segment
space, snapshots, and other keyspaces. Append adds encoded entry bytes; purge and truncation subtract
the removed entries in the same ordered storage operation. Opening the database rebuilds the counter
by scanning the current log within the Commands working set the opening holds, so a process failure
between a durable mutation and its in-memory counter update does not skew the recovered value.

A node starts one snapshot after either of these thresholds is crossed:

- 10,000 committed entries since the completed snapshot;
- 64 MiB of appended entry bytes since the completed snapshot.

Only a completed snapshot permits covered log entries to be purged. By default the node retains the
newest 1,000 covered entries or 64 MiB of covered suffix, whichever bound is reached first. Entries
newer than the snapshot remain regardless of those settings. A failed or unfinished build therefore
does not remove the log needed to recover. The retention boundary scan walks back from the snapshot
index until it reaches either bound, reading each covered entry it passes, as Commands work
([Storage Working Sets](#storage-working-sets)).

Retention acts when the log changes and never on a schedule. The ordered storage operation that
changes a counter announces the change: the append whose bytes take the count since the completed
snapshot from below the byte threshold to it announces the crossing, and every purge and truncation
that removes entries announces the removal once it has recorded the bytes the log retains. Other
appends announce nothing and take no lock. The retention task waits for the crossing, for a removal
and for Raft's snapshot progress, which changes only when a snapshot completes, and ends when Raft
stops. It asks for a snapshot once the byte threshold is reached, at most once per completed
snapshot, and runs the boundary scan only after a snapshot completed or a removal finished, because
nothing else changes the covered suffix; an idle node runs none. Announcements that arrive while a
pass runs cost one more pass. A snapshot or purge request fails only once Raft has stopped, and Raft
defers a purge that a replication stream still reads and performs it itself. A scan that cannot read
the log, which only a device error or corrupt data causes, is reported and runs again at the next
snapshot or removal.

When `retained_bytes` is already above the 1 GiB admission cap, a new control-plane mutation waits
up to 30 seconds for snapshotting and purge to reclaim space. It subscribes to the store's removal
announcements before it reads the retained bytes, and proposes as soon as a removal leaves them at
or under the cap. If it remains above the cap, the write fails with:

```text
the retained raft log holds <retained> bytes against a <cap>-byte cap and did not reclaim within 30s
```

The check occurs before admitting the next mutation, so the mutation that crosses the cap may
complete. Reads, health checks, replication, snapshotting, and recovery remain available while new
mutations wait.

## Snapshot Lifecycle

### Sealing And Publication

A snapshot generation is a sequence of sections containing keyed state-machine records plus a
manifest that names the generation, applied log position, membership, section count, and total
bytes. The builder opens one consistent database view and seals it one section at a time. The
default section limit is 8 MiB. Each section acquires its working memory for one consensus-storage
turn, is encoded and synchronized, and releases that reservation before the next section starts.
Concurrent state-machine writes can proceed between sections without changing the pinned view.
The section builder charges each key and value together with its archived record envelope, root,
and alignment before accepting the record. The encoded section therefore stays within 8 MiB even
when it contains many small keyed report records; the complete generation grows by adding sections.

The manifest is synchronized only after every section is durable. Publishing that one record makes
the generation active atomically with its applied position and membership. A build interrupted
before manifest publication leaves the previous generation active.

### Generations And Pins

The newest published generation is always retained. An outgoing transfer pins the generation it is
reading. Multiple readers can share one pin, and at most one older generation may remain pinned
beside the active generation. If publication would leave a second older generation pinned, the
oldest transfer is made obsolete; its next read fails and Raft restarts it from the newest snapshot.

A superseded generation with no reader becomes unreferenced. Its sections are removed as part of a
later durable consensus batch. Startup discovers sections that no published manifest names and
marks those generations for the same deletion path. This keeps deletion ordered and durable without
treating an unfinished build or abandoned transfer as active state.

### Transfer And Installation

One complete snapshot transfer has a 30-second deadline. The sender reads one section at a time and
sends it in 64 KiB chunks on the bulk connection's `snapshot` lane. The receiver holds at most one
section in memory, validates its declared size and offsets, and synchronizes each completed section
into a newly claimed generation. A restarted transfer abandons the earlier staged generation.

The receiver stages at most one transfer from each sending node, and a new transfer from that node
supersedes it. Every transfer carries an identity its sender allocates, and the receiver refuses a
chunk or a finish whose identity is not that of the transfer it is staging, so a late chunk of a
superseded transfer never lands in its successor. Because the receiver only compares identities
from one sender, an identity is unique among the transfers one node sends: every Raft connection of
the node draws from the node's own sequence, which starts again when the node starts.

After every declared section arrives, Raft revalidates the vote and whether the snapshot still
applies. Installation then synchronizes the new manifest together with an installation marker. That
write is the recovery boundary: before it, the old snapshot and state machine remain authoritative;
after it, startup must finish installing the marked generation.

The installer clears the prior state-machine records, writes each staged section in order, and
finally removes the marker while publishing the new generation. Every step is idempotent. A process
that stops after the marker was published redoes the complete replacement on its next start,
regardless of how many clear or section writes had finished. It exposes no recovered state until
the replacement and current-shape validation succeed.

Ordinary startup reloads an installed state machine's records using Commands memory. When an
installation marker remains, recovery admits the staged snapshot one section at a time using
Data and the Quiesce Extra.

## Storage Layout And Compatibility

| Path | Contents and ownership |
| --- | --- |
| `<node-data-directory>` | Registry records and runtime-state checkpoints in the node database. |
| `<node-data-directory>/consensus` | The dedicated consensus database and journal: log entries, votes and log metadata, applied state-machine records, snapshot manifests, installation markers, and snapshot sections. |

The databases have independent journals, memtables, rotation, and synchronization. A consensus
`SyncAll` neither flushes runtime journal bytes nor waits behind a runtime journal write. Both
submit blocking calls through the executor. The consensus store owns one ordered lane with a
protected blocking thread so it can work even when file and connector calls use the shared pool.

The archived command and response shapes include conditional orphaned model-pause recovery under
an exact mutation lease, its typed outcome and its mutation-fence and restore-installation
conflicts. The operation checks lease authority, the restore start gate and all same-domain
committing transactions before resuming a pause in one applied revision. It changes only domain
status, keeping the start version, start mode, clock, schedule and incremental storage unchanged.

The archived command shapes also include the start of a domain, which only a `START` command
execution proposes. Under that execution's exact mutation lease, one applied revision checks the
restore start gate, the licensing stop gate and [what the start was placed
against](#what-a-change-of-a-domain-depends-on), refuses a domain that is not stopped, marks the domain running at its next start version
with the resolved start point, paced mapping and clock authority, and records its own applied
revision in the execution's `START` effect. A repeated proposal for an execution that already
recorded its start applies nothing, so a resumed execution never starts the domain twice. A start
whose reads changed is a typed refusal the execution answers by placing and proposing again.
Transaction commit plans and step effects hold no lifecycle step.

A change of a domain's schedule, and the transaction step that makes one, carry the leadership a
planned move's hold was taken under when they commit such a move. One applied revision refuses the
entry as a typed conflict unless that leadership's term wrote it, whatever the change read, so a
leader that was replaced and elected again commits no move [it held
before](./control-plane.md#the-hold-of-a-planned-move). A transaction step recorded before is answered
as recorded. A change that commits no planned move carries no leadership.

Two commands record and withdraw the verdict that a member's recorded run is lost, which the leader
[judges from its own probes](./interconnect.md#judging-a-run-lost). Each names the run and the
tenure that judged it, and one applied revision checks both: an entry the tenure's term did not
write, a node that is not a member, and a run the node's committed record does not name are typed
refusals that change nothing. Recording a verdict that stands keeps its time and term, and
withdrawing one that does not stand changes nothing. A verdict ends in the same applied revision
that replaces its run's record with a new run's, or that removes the record when the node's
admission is fenced.

The store's placement-input watch keeps one applied index. After the durable write, the store
publishes its final index if an entry in that range changed a cordon, node record or loss verdict.
It also publishes the index on store open and snapshot installation. Callers subscribe before
reading the current state. A burst coalesces into the latest published index, and a no-op command
or a write to an unrelated record does not notify this watch.

Three more watches each keep the applied index of the last publication that changed what they
announce: a command execution that was admitted, advanced, finished, expired or reclaimed; what
restore staging retention reads, a domain's restore installation or whether the execution of a
restore that is installing still applies; and the committed cluster parameters. The store derives
them when it publishes a revision, by comparing the persistent record maps' tree roots, the few
installations and the parameter record with the revision it replaces, so deriving them costs the
same at any state size. A mutation that leaves equal contents can still announce, which costs a
waiter one extra read. Callers subscribe before reading, and a burst coalesces in the same way.

The current emitter Models carry explicit key expressions, source-partition routing and
expression-only SQS FIFO groups. A deduplicator Model carries its named key schema and
construction, a correlator Model its named key schema and each side's construction, an inferencer
Model its state schema, `INITIALIZE` and `SAVE` records and the
`INPUTS` bindings that read a state field, and a call of `SUM`, `AVG`, `sum` or `mean` and a
`JSON_VALUE` or `TRY_JSON_VALUE` read the result type it wrote, if any. The dedicated database
owns exactly four current keyspaces: `raft_74b071ff49e69929_logs`,
`raft_74b071ff49e69929_meta`, `raft_74b071ff49e69929_state` and
`raft_74b071ff49e69929_snapshots`, named by the stored-shape marker `74b071ff49e69929` ([Keyspace
Names And The Stored-Shape Marker](#keyspace-names-and-the-stored-shape-marker)). Opening it
validates the complete keyspace namespace before reading any records. The committed
cluster-parameter record stores ordered typed TLS cipher suites and key-exchange groups. Recovery
validates their complete pair before returning the record. The parameters also carry the coherent remote acknowledgement
group, payload unfold policy and UDF compile budget. Their durations use validated, lossless seconds
and nanoseconds projections so ordinary Raft records keep their inline footprint bound. Admitted node
capabilities carry runtime capacities, the local branch expiration and replica cadences and the threshold at
which a stop still under way is reported. They also carry the control-plane cadences and the UDF watchdog among the engine capabilities, local shutdown budgets, listener bounds and the
size of the volume that holds the node's database directory.
This namespace also includes durable cluster identity rotation and activation release operations.
It identifies the current Model and stored transaction statement layouts, including
`DESCRIBE INFERENCER`, `SHOW WASM PROCESSOR ... STATE`, `SHOW INFERENCER ... STATE`,
a `DESCRIBE WASM PROCESSOR` that names only its processor, and the separate JSON
and CBOR wire type enums (CBOR has six types), AVRO representation types whose arrays declare their item type, explicit `BASE64` codec encoding, each codec's duration rules with their rounding words, exact `FIXED POINT <n>` decimal rules and kinded `ALTER WIRE JSON|CBOR|AVRO CODEC` statements, a Pulsar
subscription's required type, an owned Pulsar subscription's required start position, a Kafka
consumer group's required start position, the serialized Sentry platform field, an ingestor's
`TIMESTAMP AT metadata.<field>` source, the separate `NATS STREAM` ingestor and emitter entities,
the `SNOWFLAKE CLIENT` with its required `MAX REQUESTS` and the `SNOWFLAKE TABLE EMITTER`,
the `ELASTICSEARCH DATA STREAM EMITTER` with its typed stream destination and document mappings,
an SQS QUEUE emitter's `SEND` request shape, the receive
count an SQS QUEUE ingestor's `ACK PARALLEL MAX` declares, the session and quality of service an
MQTT TOPIC ingestor writes beside its delivery mode, the quality of service an MQTT TOPIC emitter
writes beside its publishing mode, its retained-publication flag and MQTT 5 property mappings, a
`REDIS PUBSUB` ingestor's `CHANNEL` or `PATTERN` subscription, the ordered `RATE LIMIT` clauses
an ingestor body writes, an emitter's `INSTANCES` declaration, the error arms each route and emitter
writes, the `DURATION` type with the duration literals expressions, subscription bindings and branch
selections hold, the `DECIMAL` type with the precision and scale each declaration writes,
whether a polled HTTP request's header holds a literal or names a client secret, the endpoint kind
whose signaling data exists only on its WebSockets variant, the parametrizer partition count every
resolved parametrization of the committed Models carries, and the partition epoch the
committed Models record for every parametrizer whose count changed. A graph node's Model carries its
`MEMORY REQUEST` if it wrote one, each step of a transaction report the memory planned for it, and a
command's stored result the memory warnings its reply gave. It identifies
the current statement shape as well, which the statements a transaction keeps are stored in:
`ALTER PARAMETRIZER`, connector-kinded `ALTER <CONNECTOR> CLIENT` and `DESCRIBE INFERENCER` among those statements, a `SET LABELS` whose one edit
sets and removes keys, an `ALTER INGESTOR` or `ALTER EMITTER` operation that
changes one part of its entity's body (`SET RATE LIMIT` and `DROP RATE LIMIT` among them), an envelope clause or the properties, one part of a
construction where it stands, or a list of error arms, including the typed `payload` expression scope (and without the removed `RESET WASM PROCESSOR ... STATE` statement, step effect, or commit plan step). That shape has a form for
every statement, a `SYNC` included, although no transaction queues one. The database also stores
committed node records under record-family tag `C`, each with the revision that committed it, its
incarnation-bound capacity claim, including transport, DNS, database (each database's open-file limit included), consensus, engine, connector
host, membership, CPU permit, runtime, shutdown, operational (trace export and web console pacing included) and listener capacities and the RAM of its server, its detected properties, with the permanent identifier of each GPU and hardware partition and the memory each works in, and its tags. The boxed node record
announcement keeps unrelated command variants within the inline payload-size bound. Record-family tag
`g` holds the verdict about each lost run under its node's name: the run, the time it was recorded
and the leader term that recorded it. Record-family tags `A` and `D` hold each node's pending
run-bound admission request (`CommittedRunAdmissionRequest`) and active scheduler admission
decision (`RunAdmissionDecision`), bound to the exact node identity, incarnation,
`AdmissionGeneration`, request/scheduler-basis/decision log indices, `runtime_revision`, and the
state machine's monotonic `placement_generation` (which advances on every membership, schedule,
recorded-move, domain, or placement change). Recording a run lost or replacing a node record with a
newer incarnation clears both entries so a returning run always requires a fresh post-return
scheduler decision across log replay and snapshot installation. Record-family tags `s` and `U` hold [each domain's Models and
the record of each of its units](#domain-schedule-records). Record-family tag `M` holds, under each domain's name, the
MQTT session retirements a write of its Models left owed: each owing ingestor instance with the
generation of the Models write the debt arose at, which a `PayMqttSessionRetirement` command naming
that generation clears. Its state metadata
requires the current `ClusterState` encoding, 137. It retains the `PAUSE` or `SKIP` behavior on every ingestor `RATE LIMIT` clause and the ordered `ON RESPONSE` arms of HTTP
poll ingestors and emitters, each with its `WHERE JAQ` condition and `CODE JAQ` program, the
`RESPONSE FORMAT` and `MAX RESPONSE SIZE` they read a body in, and the required `ANY` action. Stored
expressions carry the conversion function
and its optional written result type, and use ordinary `=` and `!=` equality without `IS [NOT] DISTINCT FROM`. The state carries the outcome a `CANCEL` or
`ENFORCE` by id records with its command and the withdrawal a `STOP` records with its own, the runtime publication
revision and effective targets of a completed drop step, the drop report, the stop report and the
memory warnings a command's stored result keeps, the `MEMORY REQUEST` a graph node's Model can carry
with the `ALTER` that sets or drops it, the memory planned for each step of a transaction report, the
endpoint pause response
choice, domain, resource and user labels, placement node rules, the label edit an administrative label command records, the cluster identity reference, committed cluster
parameters, the durable restore installation gate and the committed schedule, in which a relay of a
partitioned parametrizer is scheduled as one unit per partition.
The current shape also requires inferencer state bindings and their initial expressions, each inferencer's working memory,
the `DURATION` type with the duration literals its Models hold, the `DECIMAL` type with its digits,
typed ingestor and emitter instancing, exact-unit placement-group members
and entity-versus-unit transaction gate targets. Placement Models carry corridor or domain-wide
coverage; domain records carry pace, and relocation statements retain exact partition or instance
selectors. Native counts in commands, queued transactions,
progress, outcomes, and plan, report and topology
headers are archived as fixed-width 64-bit values with checked native decoding. Log replay, state
recovery and snapshot installation therefore retain their complete magnitudes. See
[Archived Counts](./typed-states.md#archived-counts).

The state metadata's encoding check rejects a database written in another shape before
state-machine recovery reads its records; the node's state must then be recreated.

This layout has one current shape. A consensus database containing an unknown keyspace, a malformed
current archive, or incomplete or inconsistent current state fails with `invalid consensus record
storage; recreate the node's stored state`. Recreate the node's stored state and let it rejoin from
the cluster.

Archive shape and nesting are validated before a durable batch or state record is read back.
Vocabulary values inside a valid shape are checked as each value is read. If one is refused after
earlier list or fixed-array elements or a boxed or shared value have been read, the archive reader
drops those values and releases their allocation. The whole record fails; no partial record is
installed or retained during replay, catch-up, or snapshot installation.

Recovery accepts exactly the records the state writer stores. Each state record sits under the
canonical encoding of its key, so a key spelled another way, or one with bytes after its encoding,
is refused instead of being read as a neighbouring record. A record whose value names its own
identity must name the key it is stored under: a domain, a domain's Models and each of their nodes,
a user, a resource version, node status or upload, a transaction, its commit plan header or impact
report header, and a command execution. A unit's record names a node the Models of its domain
schedule. A verdict that a run is lost names the run its node's record
names, and a node without a record has none. The state keyspace holds those records and the metadata and
nothing else, so a record no family owns is refused as well. Recovered resource records hold at
most one upload for each resource version, and an expired command execution's reference carries
the issue time its expiry is ordered by. A transaction is in a state its transitions reach: an
open or committing transaction queues exactly the statements and source bytes it accepted, a
finished one queues none and keeps the identity and admission of exactly as many statements as it
accepted, a commit's results apply consecutive statements from the first and its
progress stays inside the queue, and a failure names a statement the transaction accepted. Every
log read checks that a log record is stored under its own entry's index.

### Domain Schedule Records

The committed schedule of a domain is one record of its Models and one record for each of its units,
each under a generation that rises with every write of it:

| Tag | Key | Value |
|---|---|---|
| `s` | The domain | The domain's Models: each node's Model, resolved parametrization and schema fingerprint, the hard colocation groups, the partition epochs and the partition topology |
| `U` | The domain, the node and the unit | Where the unit is: its primary and assigned nodes, its ownership transition, and a WASM processor's guest-state generations, its latest reset and its unparametrized execution's recovery attempt (a branch's own generation and attempt are its partition entry's); and the recorded move the unit takes part in, while one is recorded |
| `M` | The domain | The MQTT session retirements its ingestor instances owe: each instance unit with the generation of the Models write the debt arose at |

The Models say nothing about where a unit runs, and a Model nothing schedules, such as a schema, has
no unit. The placement of a hard colocation group is the placement of its members. A domain left
without Models keeps the record, so one generation of the Models never names two writes of them. A
unit that is removed and created again starts at its first generation beside a later generation of
the Models, since only a change of the Models removes a unit.

One log entry makes one change of a domain. It carries what the change depends on and what it
writes: the Models only when it replaces or clears them, and each unit it places, alters or removes.
The state machine makes the whole change or none of it in one revision. Each record the change
writes takes its next generation, and every other record keeps the one it has: moving one unit
stores that unit's record, and editing a label stores the Models. A change that places a unit of a
node its Models do not schedule, or that writes the Models of another domain, was planned wrongly and
is refused whole.

The write that replaces or clears a domain's Models also derives, in the same revision, what its MQTT
topic ingestor instances owe their broker sessions. An ingestor whose sessions are persistent before
and after the change, and whose topic or quality of service changes, owes a retirement for every
instance index the preceding input had, at the generation of that write, since each session may still
hold the preceding subscription. An unchanged input keeps what it owes, and a clean session, a removed
ingestor or a domain left without Models owes nothing. A change that writes only placement leaves the
debts alone. The instance that retires its session records the payment with
`PayMqttSessionRetirement`, which clears the debt only when it names the generation the debt arose at,
so a payment never clears a debt a later change owes again. It also names the node that pays, and is
refused unless the committed placement runs the instance on that node: an instance a move or a
failover left behind cannot pay, so it never subscribes after the node now running the instance read
the debt as owed. A payment advances the runtime revision,
and every node reads the debts with the runtime state. [Connector Crates And The Connector
Contract](connector-contract.md) owns how an instance pays.

An applying transaction step keeps the domain's whole schedule as its effect found it, until the step
finishes. Undoing the step puts that schedule back, writing only the records that differ from it, and
conflicts when they changed while the undoing was decided. While the transaction owns the domain, only
an observed partition topology can be written beside the step. What it derived from the step's Models
goes with them and is observed again.

A unit's record holds the planned move the unit takes part in from the move's begin until its end:
the move's identity, kind and phase, the runs it moves the unit between, the generation the move was
planned against and the command that asked for it. A change writes a unit's move apart from where the
unit is. The record's generation counts the writes of where the unit is, which is what plans read: a
change that places the unit takes the next generation, once however many parts it writes, and a
move's begin or end leaves it as it is. A plan read before its move began therefore still holds at
the move's switch, and a later step of a transaction reads its units at the generations its plan
gave them:

- **Begin** records the move, preparing, on a unit that takes part in no move, and is refused on one
  that does.
- **Switch** records the move switched, only while the unit's record holds it preparing, or for a
  unit the same change creates while another unit of the domain holds it preparing, as a regrouped
  reader's new layout. The same change must place the unit on the move's destination under the
  ownership transition the move's identity names.
- **End** removes the move, only while the unit's record holds it in the phase the end names, so an
  end decided while the move prepared never ends one that switched meanwhile. The end records what
  the move moved, whether it switched and where each unit ended, on the applying execution of the
  command that asked for the move.

A change that writes a unit's move reads that unit, like a change that writes where it is. The
requester writes a move's begin and its switch in its own commands, under its domain mutation or,
for the partition watcher, in its topology update. A transaction's step that moves units switches
their move in the step's own write: the state machine takes the step as the one its commit plan
admitted when the step writes exactly the plan's writes and adds nothing but switches. `RecordMoveStep` is the executor's command: it
ends moves, or records the explicit reset of a switched unit whose destination holds no copy of its
state, which keeps the unit where its move placed it. It needs no domain mutation, and it applies only
under the term of the leadership that runs the move.

A node reads the committed records of one revision together: the Models of a domain beside where its
units run, and the recorded moves beside them. [Execution Plans](execution-plans.md) are built from
the Models and where the units run, which stay apart, and never from a move.

### What A Change Of A Domain Depends On

A change names everything it depends on, and the state machine compares exactly that when it applies
the change. It is refused with a typed conflict naming the first input that changed, and nothing it
did not read refuses it:

| Input | Read by |
|---|---|
| The domain's lifecycle and configuration, without its labels and its stop requests and reports | Every change |
| The generation of the Models | Every change |
| The generation of each unit the change writes, of every unit of an ingestor it moves a unit of, and of every member of a hard colocation group it moves a member of | Every change that writes units |
| The generation of every unit of a node the change defines otherwise, labels apart, of every unit of an ingestor whose source it observed otherwise, and of every member of a hard colocation group it forms | A change of the Models |
| The generation of every unit whose node rules admit other nodes than they did, which the plan judged where it is | A change of the Models of an executing domain |
| The generation of every unit of the processor | A guest-state reset |
| Each cluster node a unit leaves or takes, and when the unit's owner changes every node it is assigned to before or after: whether the node is a member and a voter, its cordon, the verdict that its run is lost, and its committed record | Every change that places or moves units of a node that stays in the Models |
| The run of every node the gate of the ownership handoff holds something on and of every node state is captured or prepared on for it: whether the node is a member, the verdict that its run is lost, and the run its record names | A change that moves units behind a planned handoff |
| The run of every node that holds the gate of the reset, which only those runs can activate | A guest-state reset |
| The generation of a unit, and the run of the node that owns it, for each unit whose owner answered a question the change was decided from | The end of a partition transition, and the admission of a recovery of refused guest state |
| The resource catalog | A change of the Models, and a change of the catalog |
| The cluster parameters | A change of the Models or of a placement, a change of the catalog, and a start |
| Every unit, and each cluster node that keeps one or will own the domain's clock | A start |

A change that records another guest-state lifetime of units that stay where they are, such as a
reset, places nothing on a cluster node. A listener that runs on every node has no owner that hands
anything over: a change of it reads the nodes it leaves and takes, and a start reads none of its
nodes. A node that holds only the gate of a model change is no input either, because each node
fences its own swap when it applies the change.

A cordon, a join, a restart or a new record of a node therefore refuses no change that neither uses
the node nor counts on its run. A cordon of a node, or a new record of the same run, refuses no change
that counts on the run alone, and a change of one unit refuses no move of a unit that does not move
with it. A definition of a node, or an observation of an ingestor's source, never commits behind a
move of its units that it was not planned for, so what a move prepared stays good. A transaction's
commit plan keeps what each of its steps depends on, each derived from what the steps before it
write, and a resumed commit is refused only when one of those inputs changed.

A change of the Models is also judged by the hostnames its vhosts claim, compared in ASCII
lowercase. A hostname a vhost of the domain did not serve before is a claim, and the change is
refused whole with the typed `Hostname` conflict, which names both vhosts and both domains, when a
vhost of another domain serves it: in that domain's Models, or in the Models an applying transaction
step of that domain found, which undoing the step gives back. A hostname the domain served before is
no claim, so a change that keeps a hostname where it was is never refused by it. The registry refuses
such a claim before the change is proposed; this check settles two domains that claim one hostname
at the same moment, so only the claim that commits first takes it.

An observed partition topology changes the generation of the Models. Consensus therefore defers
that publication while an admitted transaction for the same domain has an uncommitted step.
Raft orders the topology proposal and the transaction's commit progress, so this rule also holds
when the two race. The watcher retries on committed transaction progress after releasing any
holds from a deferred proposal. The last step releases the publication when its effect is
committed, before the servers finish applying it.

### Keyspace Names And The Stored-Shape Marker

Each keyspace of the consensus database is named `raft_`, then the stored-shape marker, then the
keyspace's role: `logs`, `meta`, `state` or `snapshots`. The marker identifies the shape of
everything the consensus database stores, and it is the only part of the four names that ever
changes. Opening refuses a database that holds any other keyspace, so a database written under an
earlier marker fails with `invalid consensus record storage; recreate the node's stored state`
before any of its records is read.

The marker is 16 lowercase hexadecimal digits, a random 64-bit value, so the longest name,
`raft_<marker>_snapshots`, stays 31 bytes long however many stored-shape changes follow. fjall
opens a keyspace only when its name is non-empty and at most 255 bytes long, and panics on any
other name. Consensus storage checks its four names against that limit when it compiles, so a name
fjall would refuse fails the build with an error that names the limit, instead of failing every
storage operation when the database opens. fjall also documents a set of characters a keyspace
name may use (alphanumerics, `_`, `-`, `.`, `#` and `$`) but does not check it; the four names use
only lowercase letters, digits and `_`.

The marker changes by these rules:

- A change to any shape the consensus database stores replaces the marker with a fresh random value
  in the same change. That covers a log entry, the vote, log metadata, a state-machine record or
  its metadata, a snapshot manifest or section, and every value one of them archives, such as a
  command, a Model, a statement a transaction keeps, a node record or a cluster parameter.
- A fresh marker is never an earlier one. An earlier marker would let a database written in that
  earlier shape open and be read as the current one.
- When a merge finds that both sides replaced the marker, the merged revision takes another fresh
  value, never either side's, because the merged shape differs from the shape each side wrote.
- A change that leaves every stored shape as it is keeps the marker.
- The names this chapter quotes change with the marker, as do the ones in the [Credential Storage
  Release Note](./developing-nervix.md#credential-storage-release-note), in [Typed States And
  Validation Boundaries](./typed-states.md) and in the [storage representation coverage
  map](https://github.com/nervix-io/nervix/blob/main/tests/storage-representation-coverage.md).

## Shutdown And Forced Endings

Consensus remains available throughout stop admission and graph drain. During terminal teardown,
the node stops Raft, which ends its append stream generations, then submits an idle barrier to the
ordered storage worker. Reaching that barrier proves every earlier submitted durable write returned
and released the consensus store before its database handle is dropped. Dropping it closes the
dedicated database, which finishes even when one of its background workers failed during the close;
see [Shutdown And Recovery](./shutdown.md#terminal-teardown). The interconnect is stopped after
consensus, so peers first observe the append protocol ending and later the transport closing.

A repeated signal or `SIGKILL` skips that barrier. Recovery then sees
the last complete atomic storage boundaries: an append batch is present or absent; an applied range
contains its records and final metadata together or not at all; and a marked snapshot installation
is redone in full. See [Shutdown And Recovery](./shutdown.md#terminal-teardown) for the exact
SIGTERM, SIGKILL, stream-teardown, and restart behavior.

The recovered applied state includes the last stored membership and its peer endpoints. Startup
discovery reads that membership before Raft has published its live topology metrics, so a former
bootstrap leader can use surviving peers as authenticated gossip seeds. The stored endpoints are
contact hints; current peer identity, incarnation, and endpoint still come from discovery. See
[Cluster Interconnect](./interconnect.md#listener-and-peer-topology).

The [whole-node Turmoil scenarios](./interconnect-simulation.md#whole-node-scenarios) start the
normal Raft members with seeded election draws and simulated time. A member also supplies its
seed when an inbound append stream starts a Raft worker. Each replacement host opens the files
of the member it replaces. Replayed scenarios establish the observed election,
replication and application progress under the named faults. The real-process recovery suites
establish behavior across the durability boundaries and forced process endings above.

## Observability

The command-history observer projects the applying, finished and expired index lengths and the
optional durable retry fence from one applied state revision. Scrapes read those indexes without
scanning records or changing retention. Every node exposes its own applied counts and fence;
admission refusal events are counted only by the application process that handles the refusal,
never by follower application or replay. See [Command Execution History](./metrics-and-observability.md#command-execution-history).

Opening a consensus node establishes a `consensus_node` trace span with its cluster name, typed
node name and concrete local interconnect address. OpenRaft captures that context when it starts
its core. Parallel isolated clusters may use the same node names; the listener address distinguishes
their core events in a shared log. The span belongs to that consensus lifetime and exposes no
command, record or credential values.
The unary append, vote and pre-vote receivers also establish debug-level contexts with the same
local node and listener address. When detailed tracing is selected, their existing OpenRaft API
events distinguish arrival at the Raft API from processing by that node's core. The annotations
change no request, deadline or retry policy.
Vote and pre-vote clients emit debug-level send and completion events with the local endpoint,
peer, vote, request deadline, elapsed transport time and result. The elapsed measurement spans
encoding, connection admission, the exchange and response decoding. An outer OpenRaft timeout may
cancel the request before its completion event; its timeout event remains the outcome in that
case. These infrequent requests take one additional monotonic-clock reading when they begin;
completion timing and result formatting are evaluated only when their debug event is enabled.
Selecting them therefore never needs a `trace` directive, which would make the process's log
bridge hand every dependency's `trace` record to the filter (see [the scenario tracing
default](integration-test-lifecycle.md#how-failure-reaches-ci-output)).

Durable record decoding and recovered catalog checks preserve decoding or nested report causes
inside the standard-error carrier that the storage trait accepts. The carrier's ordinary rendering
includes the entire chain when a later report names the I/O error as its context. Transaction
report and commit plan operations retain their store reports beneath the existing
transaction-conflict context;
testing success for a change flag does not consume a report still returned to the caller.
An append submission reports its transport failure with the complete chain before returning the
ordinary stream-stop decision. That diagnostic changes neither retry admission nor batch accounting.

| Signal | What catch-up or retention looks like |
| --- | --- |
| `SHOW CLUSTER STATUS` | On each node, `raft.last_log_index` advances as entries arrive and `raft.last_applied` follows durable application. Membership lines show learner or voter state. |
| `nervix_consensus_log_last_index` | The highest entry held locally. Compare nodes to see a log follower converge. |
| `nervix_consensus_log_snapshot_index` and `nervix_consensus_log_purged_index` | The snapshot coverage and removed prefix. A follower behind the purged index must use a snapshot. |
| `nervix_consensus_log_retained_bytes` | The exact encoded bytes in current log entries and the value used by admission. |
| `nervix_execution_memory_reserved_bytes{class="commands"}` | Includes decoded follower batches held until durable answers and replication payload admission. It stays bounded by the Commands capacity. |
| `nervix_interconnect_pending_operations{operation="append"}` | Live append-stream operations on the exporting node. |
| `nervix_interconnect_stream_resets_total{class="replication"}` | Abnormal replication stream endings, separated by deadline, capacity, peer, shutdown, or malformed reason. |
| `nervix_interconnect_requests_total{operation="snapshot"}` and `nervix_interconnect_request_seconds_total{operation="snapshot"}` | On the sending node, the start, 64 KiB chunks, and finish requests a lagging follower answered or failed. These bounded requests move on the `snapshot` lane and are counted in the request metrics. `nervix_interconnect_bulk_bytes_total` counts streamed bodies. |
| `nervix_consensus_snapshot_pinned_generations`, `nervix_consensus_snapshot_pinned_readers`, `nervix_consensus_snapshot_unreferenced_generations` | Generations retained for outgoing transfers and generations awaiting durable deletion. |

Normal membership changes appear at `info`. The first batch of a data stream logs its previous-log
boundary, first and last entry, and entry count at `debug`. A generation also logs whether a
follower conflict or a transport or liveness failure ended it. Compare those boundaries with the
follower's applied log and the public catch-up samples to distinguish repeated conflict search
from a stream that stalled. Invalid or foreign batches appear at `debug`; a stalled generation
reports that the stream neither answered nor accepted bytes for its idle bound, five seconds by
default. Snapshot requests
caused by the byte threshold appear at `info`, byte-retention purge requests appear at `debug`, and
a covered-suffix scan that cannot read the log appears at `warn`.

## Tuning

The server exposes heartbeat, snapshot, and retention policy as command-line arguments and matching
environment variables:

| Argument | Environment | Default | Effect |
| --- | --- | --- | --- |
| `--raft-heartbeat-interval` | `NERVIX_RAFT_HEARTBEAT_INTERVAL` | `250ms` | Period for leader liveness probes and basis for the randomized follower election timeout, which runs from six to twelve heartbeat intervals, `1.5s` to `3s` by default. The maximum election timeout also bounds each heartbeat answer and the leader lease. It does not set the append-stream idle bound. |
| `--raft-snapshot-entry-threshold` | `NERVIX_RAFT_SNAPSHOT_ENTRY_THRESHOLD` | `10000` | Applied entries since the last completed snapshot that request the next build. |
| `--raft-snapshot-byte-threshold` | `NERVIX_RAFT_SNAPSHOT_BYTE_THRESHOLD` | `64MiB` | Appended entry bytes since the last completed snapshot that request the next build. |
| `--raft-covered-log-entries-retained` | `NERVIX_RAFT_COVERED_LOG_ENTRIES_RETAINED` | `1000` | Newest snapshot-covered entries retained for log catch-up. |
| `--raft-covered-log-bytes-retained` | `NERVIX_RAFT_COVERED_LOG_BYTES_RETAINED` | `64MiB` | Newest snapshot-covered encoded bytes retained; the entry or byte bound reached first decides. |
| `--raft-retained-log-cap` | `NERVIX_RAFT_RETAINED_LOG_CAP` | `1GiB` | Current-log byte level above which later mutations wait up to 30 seconds for reclamation. |

Consensus runs its timings in whole milliseconds. Before a node opens a store or binds a listener,
it refuses a heartbeat below one millisecond, such as
`raft-heartbeat-interval (500µs) must be at least 1ms, the resolution consensus runs timings at`,
and a heartbeat so long that twelve of it do not fit the milliseconds consensus counts an election
timeout in, so consensus never opens with timings it would reject. The election timeouts are not
configured on their own, because deriving them by fixed factors keeps every pairing of nodes
safe: [Node Settings](node-settings.md) gives the class of each argument, and the heartbeat is a
prerequisite that every two nodes keep within a factor of two of each other, so that one rolling
change moves it by less than that. The snapshot and retention bounds are node capabilities.

Replication batch and memory limits, with the node capability that sets each one where it has one;
[Node Settings](node-settings.md#consensus-capacities) and [Sizing A Node](sizing.md) give their
validation and derivations, and the rest are fixed by the encoded operation and storage layouts:

| Limit | Default | Set by |
| --- | --- | --- |
| Replication batch target | 1 MiB or 256 entries; whole commands are never split | `--raft-append-batch-entries` for the entry count; the byte target is fixed |
| Encoded replication operation | 2 MiB | fixed |
| Leader window per follower | 16 batches and a 16 MiB target byte budget | `--raft-outstanding-append-batches` and `--raft-outstanding-append-bytes` |
| Follower decoded resident window | 4 batches per live append stream | `--execution-resident-replication-batches` |
| Commands memory budget | 1/32 of the node's memory, at least 24 MiB | `--execution-commands-memory-bytes` |
| Applied command storage | 8 MiB normalized payload in a 16 MiB working reservation | fixed |
| Vote or metadata storage | 272 KiB working reservation from the Management class | fixed: four 68 KiB management events, which `--execution-management-memory-bytes` must hold |
| Storage working sets held at once | One Commands turn and one snapshot storage turn | fixed |
| Append stream setup / progress idle bound | 5 seconds / 5 seconds | `--raft-append-idle-bound` for both |
| Snapshot section / transport chunk | 8 MiB / 64 KiB | fixed |
| Complete snapshot transfer | 30 seconds | `--raft-snapshot-transfer-timeout` |

The heartbeat sets the whole timing policy: lowering it shortens the election timeouts with it, and
raising it lengthens them. Change it across a cluster by less than a factor of two per rolling
restart; a node outside that bound of a live peer is refused as it joins. Raising the heartbeat
interval does not allow slower append storage because append liveness is progress-based and set
by `--raft-append-idle-bound`, five seconds by default.

Snapshot and covered-log settings trade storage and catch-up method. Smaller thresholds build and
transfer snapshots more often; smaller covered suffixes make a lagging follower switch to a snapshot
sooner. Larger thresholds and suffixes retain more log and require a retained-log cap large enough
for the working set. The cap should leave room for entries newer than the latest completed snapshot,
because those entries cannot be purged regardless of the covered-log settings.

## Restored Domain Installation Gate

The consensus state machine persists each restored domain's pending or installing state alongside
its restore execution and mutation lease. Creating the domain establishes a pending start gate;
admitting state installation records leader tenure, execution, lease revision and the committed
log index as its generation. Recording the model step removes the gate only for that exact
authority. The record is included in snapshots and restored after restart, independently of lease
release or terminal execution failure. Runtime state bytes remain in the node-owned state store.
A local storage mutation holds the applied-state read guard through its authority validation,
checkpoint mutation and handle clearing; a newer applied authority or start-gate release cannot
cross that boundary. The current state encoding requires these records and rejects a database
whose encoding does not match, requiring recreation under the alpha persistence contract. The current encoding also requires a restore's explicit lifecycle policy and its
installed-state effect's clock. RESUME changes the domain to running and removes its complete-set
installation gate in that single applied effect; it preserves the archived generation and mapping.

## Permanent Cluster Identity

The applied state owns one `ClusterIdentityRecord`: a version-4 `cluster_uid`, one leader-sampled
creation timestamp, a nonzero key generation, the current key, and optional retired and pending
keys with their lifecycle timestamps. Every key holds its shared protocol `kid`, public P-256 JWK
and private PKCS#8 DER. Its private allocation clears on drop and diagnostics show only public
identity fields. The data directory remains sensitive; this record adds no encryption at rest.

The local leader generates a candidate through `nervix-crypto` on the bounded control executor and
proposes `InstallClusterIdentity` before initial parameter publication. The first committed
candidate wins. Later proposals leave the complete installed record and graph revision unchanged;
their unused candidates are discarded. Ordinary observations expose only the public projection.
The leader coordinator obtains a separate signing-only handle and owns that handle's leadership
lifetime.

Rotation admission captures the public identity. `BeginClusterKeyRotation` checks that basis and
stores the pending key, target generation, operation UUID and native command reference. Activated rotation retains its
signed request before transport; `CompleteClusterKeyRotation` verifies the pending key binding
and atomically installs that key and its decision, preserving signed deadlines.
`AbandonClusterKeyRotation` drops only its matching pending operation. Free and Released modes
complete locally in the begin command. The retired key records the completed operation UUID and
native command reference. Completion and definitive refusal also record their typed outcome in
the original command execution effect in the same atomic apply. A recovered command therefore
retains its result even if later rotations have replaced the retired key before final response
storage. Generation overflow and stale identities conflict.

The singleton lives at state key `K`. Metadata carries its expected UUID, and both are written in
the same durable batch. Only an absent reference together with an absent record denotes an
uninitialized cluster. A missing or disagreeing record fails as invalid consensus record storage;
it cannot trigger generation of a replacement identity. Recovery validates the UUID and re-derives
each key's public JWK and RFC 7638 `kid` from its private key before publishing state. Normal open
and snapshot installation use this same validation. Snapshots include the complete singleton, so
restart, leader transfer and membership changes preserve its identity and signing key.

Backup archives carry the source UUID as display metadata. They carry no private key or licensing
state, and restore retains the target cluster's identity. Rebuilding from an archive is a clone;
recovering a licensed installation requires an administrative transfer to the rebuilt cluster.
[Backup And Restore](backup-and-restore.md#what-a-restore-recreates) owns that archive contract.

## The Continuation Secret

The applied state owns at most one continuation secret: 256 random bits under a nonzero generation,
from which every node derives the keys that seal its [state inspection
continuations](state-inspection.md#sealing). The secret lives at state key `S`, only in the
consensus store, its snapshots and memory. Its bytes clear when the record is dropped, and its
diagnostics show the generation only. No `DESCRIBE`, log line, metric, settings report or backup
archive carries it, so a restored cluster keeps sealing with its own.

`InstallContinuationSecret` installs the first secret, under generation 1. The leader's maintenance
proposes it whenever the committed state holds none, as a newly formed cluster's does, and the first
committed secret wins: a later proposal changes nothing and its unused bytes are dropped.
`RotateContinuationSecret` replaces the secret under the next generation for the applying `ROTATE
CONTINUATION SECRET` execution it names, and records that generation in the execution's effect in
the same write. A second proposal of the same rotation, by a leader that resumed the execution,
changes nothing, and one whose execution is not an applying rotation is refused with
`ContinuationSecretExecutionMissing`. Both commands draw their bytes from the cryptography boundary
before proposing, so applying them reads no randomness and every node applies the same secret. Their log
entries and the applied record carry the bytes; their labels and the record's diagnostics never do.

Recovery reads the singleton with the rest of the applied state, and snapshot installation carries
it like every other keyed record, so a restart, a leader transfer or a joining node keeps the secret
its cluster committed.

## Licensing Record

The first identity installation also creates one `LicensingRecord` at state key `L`, in the same
applied command and durable batch. Its licensing time is the installed identity's creation time,
its trust-document list is empty and its mode is `Free`. Repeated identity proposals retain both
installed singletons. Neither installation changes the graph revision.

The current storage shape requires the identity and licensing record to be absent together before
initialization or present together afterwards. Load refuses a missing partner or an invalid record;
it never creates replacement licensing state. The record has explicit load, keyed-record-count
and incremental-write ownership, and snapshots include it. Snapshot installation follows the same
record validation as ordinary open.

An activated record retains its independent binding and original compact JWS, decision and conditions
revisions, the conditions revisions referenced by its transitions, signed issue time, received time,
request UUID and accepted operation context. Rotation context lets recovery verify a new decision
whose unchanged refresh deadline was already due at issuance. It also retains original signed trust
documents. The immutable store environment fixes the service, build anchors and admitted document
capacity before open. Apply verifies each proposal under those inputs; open and snapshot install
rebuild a derived verification view. A semantic signature, chain or binding failure keeps the record
and exposes an unverifiable view, while structural decode and identity failures refuse open.
Revocation committed after a decision preserves its verified signature and marks its signing key
revoked. Derived parsed decisions and verification flags are never persisted.

`ActivateLicense` installs from Free or Released mode and sets the identity's ever-activated fact.
It replaces an existing activation only while that activation's stop gate is closed, and only with
another activation. Refresh proposals retain the independent binding and compare their expected
revision with the committed revision. An exact verified replay is a no-op even with another expected revision; a lower decision
or a higher decision from a stale expected revision conflicts. Rejection changes no committed state.
Trust installation verifies and appends complete document identities, refusing conflicting bytes.
Time advances retain the maximum committed observation. No apply or recovery path reads a clock or
opens a connection. The leader's independent timer and request owner propose those facts.

The stop gate is a predicate over the record, never a stored flag: an activated ephemeral binding
whose `ephemeral_expires_at` committed licensing time has reached. It reads the independent binding,
not the decision's verification view, so edited bytes cannot lift it. `ReleaseLicense` refuses an
expired activation through the same predicate, evaluated at the licensing time the release
establishes. While it is closed, apply
refuses `StartDomain`, `ResumeDomain`, a model-pause recovery that would resume a domain, and a
`PutDomain` that writes a running or paused record with the typed `LicensingStop` conflict, and
admits no new domain record. A restore's final step under the gate
leaves its domains stopped with the licensing cause instead of running. `StopDomain` carries the
cause of the stop, an operator's or licensing's, and the domain record retains it until the next
start clears it, so every node renders the cause after restart or snapshot installation.

Release admission captures the activation binding. `ReleaseLicense` compares that binding,
refuses expired ephemeral activation and commits Released mode before any service notification.
The record retains its original public identity, signing capability while awaiting confirmation,
operation UUID and native command reference, exact prepared request, transitions and latest grant deadline. Local key rotation
cannot invalidate that outstanding notification. `ConfirmRelease` is fenced by the release UUID
and verifies the service's released decision against the original binding. Confirmation never
extends grants; confirmed release becomes Free once its last grant ends. Free mode retains the
completed release UUID, and the original command effect records success atomically with release,
so replay after a later activation cannot release that newer binding. The former activation's
offline deadline no longer gates admission under the free policy. The current consensus namespaces identify
these complete shapes; another stored shape requires recreation.

An observer captures public identity, licensing record and applied revision from one committed
state. A node's single policy publisher derives an immutable value from that observation and
publishes it through the execution-primitive publication boundary. Consumers read that one value
without acquiring a policy lock or recomputing permissions.

Licensing limits no base feature, so domain creation, restore's domain insertion and membership
changes capture no quota and are never refused by licensing. The catalog declares no cluster quota,
so the cluster measures no usage that impact assessment could protect.

## Cluster Parameter Publication

Current state metadata includes the optional committed cluster parameter record; absence is only
the unseeded bootstrap state. The first bootstrap submits the complete seed through Raft. Later
parameter commands atomically compare their policy/model/resource snapshot, replace the record
and record durable command progress. Their apply advances the coherent runtime revision and its
existing schedule notification. What a [change of the Models or of a
placement](#what-a-change-of-a-domain-depends-on) depends on includes the parameter record. Every new
publication of one compares that complete record, including its revision, inside the
serialized state-machine application before changing the graph. A parameter publication that
applies first therefore conflicts with a plan captured before it, even if another publication
restores the same values. Transaction commit admission, new step effects, and rollback use this
same fence; an idempotent retry only rejoins retained progress and never reapplies its effect.

The metadata encoding has one current identity. Data from a different stored shape fails decoding
with a typed error asking for node-state recreation. Parameter durations and numeric bounds are
validated on archive recovery as well as construction. No migration or second decoder is present.

The current schedule archive includes the inferencer ownership-state component. Native tensor checkpoints remain node-owned runtime state, never consensus records. Their placement combines the schema fingerprint and the decision layer's typed fingerprint of the pinned resource, file, state declaration and the inputs that read state. Schedule application removes checkpoints whose model identity was replaced. The interconnect, consensus schedule and runtime storage identifiers name this one current shape; stored state in another shape must be recreated.

### Credential Publication

Users, admitted CREATE USER effects and finished-command password evidence hold the same typed
credential, with its validated cost and fixed salt/digest arrays. Metadata also persists the
largest admitted verification cost. A policy change, user creation or user import raises it in
the same state publication; a login captures the optional user and that cost together, with one
keyed lookup and no user scan. Recovery validates that the count covers both the committed
creation policy and every recovered user before publishing the state. Snapshot metadata and
user records preserve the complete values. The namespace and state-encoding checks above fence
this shape before rkyv reads any user record or log entry.

A committed user also records the Raft revision that installed its credential. A password change
replaces the credential and records the finished command under its original reference in the same
apply. The finished command keeps the submitted credential verifier for exact replay. A cluster
restore that replaces a matching user installs that credential at the restore step's revision.
An edit to user labels keeps the credential revision. The same holds when a restore skips the user
or only plans the restore.

A node compares the verified login's revision with the current record as it binds the login to a
local revocation notification. Apply revokes existing holders before publishing the new directory
to sign-ins. Snapshot installation uses that same publication path, so an earlier session ends
even when the node missed every intermediate change and the password now has the same spelling.
The notification belongs to the credential and wakes idle and backpressured sessions. When the
user changes their own password, the optional final reply belongs to the exact replaced revision
and execution reference. A snapshot can end an earlier session that skipped that revision without
granting it the reply. The
[client session protocol](client-session-protocol.md#authentication) owns what those calls end and
what the original user can recover.

Recovery checks every recovered label map against the committed label acceptance limits
recovered with it; a permissive node-local default cannot reinterpret the stored policy. The
consensus state and a backup domain cut carry their own committed policy publication, so
snapshot/replay and restore validate metadata under the policy captured with that configuration.

## Declared Engine And Database Capacities

[Node Settings](node-settings.md#consensus-capacities) lists the local consensus capacity and
pacing options. The composition root supplies them to storage, the append network factory,
retention and membership operations. The node and dedicated consensus database each receive
explicit cache, journal, worker and open-file options through their executor blocking jobs.
Every keyspace of both databases opens with a fixed 64 MiB memtable, which
the engine records when it creates the keyspace and reuses on every later open. The engine sets no
total memtable cap and Nervix does not limit either database at runtime, so memtable memory stays
outside the startup memory check.
Automatic journal persistence, full synchronization of every acknowledged Raft append, storage
ordering, independent databases and orderly shutdown remain unchanged.

The maintained OpenRaft configuration explicitly selects active queue capacities, API/append
batch bounds, retry backoff, purge size, pre-vote, tick/heartbeat/election operation, leadership
restoration, removed-member step-down and snapshot policy. Its snapshot chunk bound follows the
same executor bulk chunk owner as Nervix's transfer path. The library's retained deprecated
chunk-sender field is not used by Nervix. Replication lag follows twice the snapshot entry threshold
and remains greater than it. A whole snapshot transfer keeps one configured deadline.

The current capability record includes transport, resolver, database and consensus projections.
Its larger announcement is boxed within its one command variant, keeping the existing 256-byte
inline Raft payload guard for all commands. The bootstrap cluster-parameter seed also boxes its
complete policy, including all four entity-label limits, as authorized for this change,
adding one allocation for that command.
The current keyspace names and interconnect fingerprint identify this representation. A database
from another shape must be recreated; there is no alternate reader or migration path.

The complete cluster policy uses exact eight-byte seconds/nanoseconds projections for its bounded
duration settings. Public getters and JSON retain `Duration` semantics. The complete bootstrap
seed is boxed so ordinary Raft commands retain the existing 256-byte inline payload bound.
The current operational-policy keyspaces and interconnect fingerprint cover the complete
parameter record and required immutable node operational claim; other stored shapes require
recreation and have no second decoder.

The nine count parameters whose definitions already cap them within `u32::MAX` use four-byte
stored projections. Their public u64 values, defaults and admitted ranges remain unchanged;
full-width count and byte parameters retain eight bytes. Storage and JSON both validate through
the owning definition before publishing the complete policy.

A durable transaction request records an unqueueable statement as a typed refusal carrying only its statement label. It retains preceding operations and batch shape without retaining the refused Model or its source, so a preceding `BEGIN` remains open after refusal and credentials never enter that queued effect.
