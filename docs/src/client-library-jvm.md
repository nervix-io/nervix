# JVM Client Library

*Plexus, the Nervix graph definition language.*

Java applications use `io.nervix.client.Nervix`, the Java 21 library over Nervix's shared Rust
client. A session executes Plexus, reads relay rows, follows a domain clock, reads server notices,
and opens producers and consumers. The Rust client owns reconnection and recovery; the application
owns its handles and decides what to do with outcomes.

The examples are included from the library's JUnit suite. Its `Cluster` fixture supplies a server,
domain, credentials, certificate authority and test graph; replace those values with your own.
`Cluster.deadline()` creates a cancellation token with a 120-second test deadline. The
[Client Implementation Manual](client-implementation-manual.md#using-the-jvm-library) states the
normative Java ownership, threading and unsigned-width rules.

## Install

Build the jar from the Nervix repository with `just build-client-jvm`. The artifact is
`target/client-conformance/java/nervix-client.jar`. Add it to your application's classpath. The
jar contains its build target's native library and loads it itself; use a jar built for your
operating system and architecture. No Maven or Gradle dependency is published today. Java 21 or
newer is required.

`just test-client-jvm-api` runs the cluster-free JUnit tier with `-Xcheck:jni`;
`just test-client-jvm-cluster` runs the cluster tier on one and three nodes, over TLS and plaintext.
A fresh JVM's packaging check loads the jar without JUnit, an explicit native-library path or a second application library.

## Connect

Use a session URI, an existing domain and credentials. TLS listeners use `https://`. Pass the
certificate authority's PEM bytes to `caCertificate`: the client loads no system roots, so every
TLS connection needs that explicit authority. `REQUIRED` refuses a plaintext URI;
`PREFERRED` also supports a plaintext listener. Both requirements verify the peer when using TLS.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:connect}}
```

`ConnectOptions` is a handle: close it after connecting. The session retains the configuration it
needs. Seeds let it reach the cluster when the initial address is unavailable. Connection, request,
retry and backup-wait timeouts are seconds; the request and call timeouts count only time without
the answer or a server progress report, which restarts them. Cancellation deadlines can bound an
individual call. `keepaliveInterval` and `keepaliveTimeout`, also seconds (30 and 20 by default),
make the session ping its node after that long without hearing from it while a call is open, and
treat the connection as lost when the ping goes unanswered within the timeout; the session then
reconnects and restores its subscriptions as after any other dropped connection. `streamWindowBytes`
and `connectionWindowBytes` set how many bytes of one call, and of all calls on a connection
together, the node may send before the session reads them (2 MiB and 5 MiB by default). The other
connection limits are also options: `callQueueCapacity`, the calls that queue while a connection is
opened (1,024); `headerListBytes`, the largest header list the session accepts from the node on one
call (16 KiB); `sendBufferBytes`, the request bytes one call queues before it waits for the node to
read (1 MiB); `maxErrorResetStreams`, the calls reset for the node's protocol errors before the
session ends the connection (1,024); `rememberedResetStreams`, the cancelled calls remembered at
once so that frames the node had already sent for them are ignored (50);
`dataFrameBudgetPermille`, the framing overhead of small unread DATA frames a connection may hold,
in thousandths of its connection window (500); `maxEmptyDataFrames`, the empty DATA frames beyond
each call's allowance the node may send over a connection's life (100); and, in seconds,
`resetStreamDuration`, how long each is remembered (1), and `connectionAttemptDelay`, how long an
attempt to one address family of a node's host name runs before the other family is tried too (0.3,
from 0.01 through 2 as RFC 8305 bounds it).

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:seeds}}
```

A wrong password, an untrusted listener and a cluster no address reaches raise `ConnectException`.
Inspect its message for the complete reported cause; credentials are not included.

## Execute Plexus

Prepare a statement to obtain its execution reference, then execute it. A server answer is an
`Outcome`; inspect `disposition()` before using its result fields. `COMPLETED` and `FAILED` are
server outcomes, while a failed host call raises a `ClientException`. A recorded mutation names
its execution reference; a read or client-local result can leave that field `null`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:execute}}
```

Diagnostics carry a message and a two-element source span. Completion and diagnostic spans are
UTF-8 byte offsets, so convert them before indexing a Java string containing non-ASCII characters.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:diagnostics}}
```

A cancelled or expired wait does not prove that the command had no effect. Keep its prepared
`Execution` and execute that object again to recover the same operation. A new execution reference
could apply the statement again. The exception's `executionReference()` identifies the operation.
A `DELETE ... STATE` or `UPDATE ... STATE` keeps no outcome, and executing it again changes rows
again: see [Read What A State Change Did](#read-what-a-state-change-did).

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:recover_execution}}
```

Other dispositions include leadership or transaction changes, an unknown outcome, reference
conflict or expiry, and a stale preview. Follow the
[command completion contract](command-completion.md) for their recovery rules.

`UPLOAD RESOURCE <name> VERSION '<directory>';` streams a local directory as a new version of a
resource the domain declares. The session serves it itself, under the upload identity the prepared
`Execution` fixed, so executing that object again sends the same archive under the same identity
and completes without installing a second version. An upload the cluster refused is a `FAILED`
outcome whose `uploadFailure()` says why; it is `null` for a completed upload and for every other
command. `IDENTITY_CONFLICT` means the identity already names another archive: keep the original
bytes to recover that upload, and prepare the statement again for a different one.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:upload}}
```

### Inspect Entity Labels

`outcome.entityLabels()` returns an independently retained `EntityLabelsInspection`, or `null`
when the command returned no label view. Close that handle when finished. It exposes the exact
map for either presentation format, a committed revision or an explicit staged preview, and the
captured policy revision and acceptance limits. Revision values retain all 64 bits. `domain()` is
`null` for a cluster user.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/EntityLabelsTests.java:entity_labels}}
```

### Inspect Cluster Nodes

`outcome.nodeInspection()` returns an independently retained `NodeInspection` for either
presentation of `SHOW NODES`. It returns `null` when the outcome has no node inspection.
Read `names()` for the ordered matches and `json()` for the full membership, the verdict about a lost
node, the committed records with the memories of each server, and how much memory each live node's
graphs hold and how much room is left, as the node read it when it was asked. [Node
Inspection](client-session-protocol.md#node-inspection) describes the projection. Close the handle
when finished.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/InspectionTests.java:node_inspection}}
```

### Inspect Cluster Users

`outcome.userInspection()` returns an independently retained `UserInspection` for `SHOW USERS`,
`SHOW CURRENT USER`, `DESCRIBE USER`, `SHOW CREATE USER`, and their typed refusals
(`UserInspectionRefusal`), or `null` for unrelated commands. Close the handle when finished. It
exposes `kind()`, lossless `json()`, ordered directory `users()` and `nextAfter()`, distinct
`currentUser()` vs inspected `name()`, `status()`, exact `labels()`, `policyRevision()`,
password-redacted `declaration()`, and `refusal()` / `refusalDetail()`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/InspectionTests.java:user_inspection}}
```

### Read The Cluster Status

`outcome.clusterStatus()` returns a `ClusterStatus` record after `SHOW CLUSTER STATUS`, and `null`
otherwise. It describes the `node()` that answered and any scheduled stateful units that currently
have fewer assigned replicas than the cluster asks for. `loadedRevision()` is `null` while that
node has loaded no committed graph since it started and runs none. `refused()` is a `RefusedGraphs`
record while a newer revision does not build on the node, with its `revision()`, the `domain()` and
the `reason()`. `underReplicatedUnits()` lists each `UnderReplicatedUnit` in domain, entity and
unit order, with its `domain()`, `entityKind()`, `entity()`, `unitKind()`, `unitIndex()`,
`replicas()` and `requestedReplicas()`. `json()` is one lossless document of the same facts. The
records are copies, so they outlive the outcome, and a revision keeps unsigned bits.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/InspectionTests.java:cluster_status}}
```

### Read Drop And Stop Reports

`outcome.dropReport()` returns a `DropReport` record after a `DROP`, or the `COMMIT` of a transaction,
that dropped entities that run on nodes, and `null` otherwise. Each `DroppedEntity` has its kind as
Plexus names it, its name and a `discarded()` map from `DiscardedWorkKind` to the count the nodes
discarded, which is empty when nothing was. `unreported()` names the nodes whose discards are not
known. The records are copies, so they outlive the outcome, and their counts keep unsigned bits.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:drop_report}}
```

`outcome.stopReport()` returns a `StopReport` record after a `STOP` whose stop ended, and `null`
otherwise. `ending()` is a `StopEnding`, and `enforcingRequest()` is the execution reference of the
operator's request that enforced the stop. Each `StopNode` has its `cuts()`, or `null` when the node
did not report; each `StopCut` names the entity, a `StopCutKind`, a `StopCutReason` and a count. A node
has at most one cut of an entity for each kind, and the counts of the kinds that name a state of motion
overlap, so they do not add up to a number of records ([Drop And Stop
Reports](client-session-protocol.md#drop-and-stop-reports)).

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:stop_report}}
```

### Read What A State Change Did

`outcome.stateChange()` returns a `StateChangeReport` record after a `DELETE ... STATE <table>` or
`UPDATE ... STATE <table>` that began, also when it was cancelled or failed on part of the table, and
`null` otherwise. The disposition is `COMPLETED` only when every partition was changed as asked;
otherwise it is `FAILED`, and what the report counts as changed stays changed. `operation()` says
which of the two statements it was. Each `PartitionStateChange` has its
`partition()`, or `null` for a graph node that runs as one unit, how many branches the statement
examined and changed, how many rows it changed, how many it left alone because a message that brought
them is still in flight, and its `outcome()` with the `cancellation()` or the `failure()` behind it.
`failedBranches()` names at most a hundred branches by fingerprint, each with its
`StateChangeFailure`, and `failedBranchesNotShown()` counts the others ([Changing
State](state-inspection.md#changing-state)). The records are copies, so they outlive the outcome, and
their counts keep unsigned bits. `FailedBranchChange` compares its fingerprint array by identity, as
Java records do.

A token or a deadline ends only your wait. The statement goes on, and the session's next command
waits behind it, until it is done, its `CANCEL AFTER` passes or the session is closed. A statement
that meets a stopped domain or a partition whose node is gone waits for it, so write a `CANCEL AFTER
<duration>` where that must end.

The cluster keeps no outcome of it, so executing the same `Execution` again runs the statement again
on the rows that match then. After a `DELETE`, a `SHOW` with the same condition lists what is left.
After an `UPDATE`, a `SHOW` of the table lists the values its rows have. Look there before you execute
an `UPDATE` again: a second `SET quota = state.quota + 1` raises a quota twice. For the same reason the
client never sends one again by itself, and an `UPDATE` whose session was lost throws
`UncertainOutcomeException`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:state_change}}
```

### Read Sync Reports

`outcome.syncReport()` returns a `SyncReport` record after a `SYNC` that began, whether its outcome
completed or failed, and `null` otherwise. `level()` is a `SyncLevel`, and `levelReplicas()` the
number of replicas of a level that names one, or `null`. Each `PartitionSync` in `partitions()` has
its entity's kind as Plexus names it, its name, its unit as an `InspectionUnitKind` with an index,
the `owner()` that ran it, or `null` while no server did, how many replicas `confirmed()` it and how
many the level `asked()` for, and its `outcome()`. An ingestor that runs on every server has one
partition for each of them. `unsaved()` lists, as `UnsavedStates`, the graph nodes that keep a state
with no saved form, which no `SYNC` covers. The records are copies, so they outlive the outcome.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:sync_report}}
```

A `SYNC` that was called off, or that a partition can no longer fulfil, is a `FAILED` outcome whose
report says how far each partition came. `ending()` says what ended it, and `cancelAfterNanos()` is
its own `CANCEL AFTER` when that did, with unsigned bits, or `null`. A `CANCELLED` partition has a
`SyncWait` in `waitingFor()`: its `kind()` says what the partition still waited for, with the
`states()` its server had yet to save, the number of servers `assigned()` to keep a copy, or the
`nodes()` that had not confirmed theirs. The ones its kind does not name are `null`. A `FAILED`
partition has a `SyncFailure` in `failure()`. [Sync
Reports](client-session-protocol.md#sync-reports) describes every ending and every wait.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:sync_report_cancelled}}
```

### Read Memory Warnings

`outcome.memoryWarnings()` returns a `MemoryWarnings` record after a change that Nervix made although
the memory it is planned to need does not fit, or cannot be told yet, and `null` otherwise. The
disposition is `COMPLETED` in both cases, so a program that ignores the warnings loses nothing but the
advice ([When Nervix Warns](memory-planning.md#when-nervix-warns)).

Each `ServerShortfall` names a `server()`, its `room()`, what the change is `planned()` to add to it and
what it is `shortBy()`. Its `nodes()` are the graph nodes the change adds there: each `NodeShortfall`
has the `entityKind()` as Plexus names it, the `entity()`, the `units()` the server gets, what they are
`planned()` to hold together, the `basis()` of that figure, and `elsewhere()`, another server that has
the room, or `null`. A `PlannedMemory` counts `bytes()`; with `atLeast()` true, something it counts has
no size limit and the figure is a lower bound. A `MemoryRoom` says what `bound()` the room, with the
`controlGroup()` when it was one, and is not `complete()` when the server could not read a figure its
room depends on.

`awaiting()` lists the graph nodes whose input has not reported how many partitions it has, with what
is planned for all of them together. `crowded()` lists each `CrowdedParametrizer` whose input has more
`partitions()` than its `maxBranches()`. The records are copies, so they outlive the outcome, and their
bytes and counts keep unsigned bits.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:memory_warnings}}
```

### Read A Domain's Memory

`outcome.domainMemory()` returns a `DomainMemory` record after `DESCRIBE DOMAIN`: what the domain's graph
asks for, what limits it and what it holds now, on every server at once ([Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds)). It returns `null` for every other statement, and when
the plan could not be calculated, which the message then says.

A measured figure is a `MeasuredMemory`: its `bytes()`, and `atLeast()` when something it stands for was
not measured. `null` and `0` are different answers. A buffer whose `heldBytes()` is `null` was not
measured, and one with `0` was measured and is empty.

`graphNodes()` lists every graph node that has a plan or holds something. Each `GraphNodeMemory` has its
`entityKind()` as Plexus names it, its `entity()`, its `plan()` and its `totals()`, one `MemoryTotal` for
each `PhysicalMemoryClass`. A `GraphNodePlan` has the `requestBytes()` of one running copy, or `null`
where the statement writes no `MEMORY REQUEST`, what is `planned()` for all copies with the `basis()` of
that figure, and the `maximum()` they can hold. `servers()` shows the same graph node on each server: what
is `planned()` there, or `null` where nothing is, as on a server that keeps a replica, and its
`holdings()`, which are `null` when the server gave no answer.

One `GraphNodeHoldings` is what the graph node holds in one memory of the server. `ownBytes()` are its
alone. `sharedBytes()` are data it keeps by reference, which other graph nodes can keep too. Each
`LimitedUse` in `limits()` has the `limitBytes()` of one running copy beside the `copies()` that run, the
`usedBytes()` of all of them and the `fullestBytes()` of the fullest one. Each `ConnectorBuffer` in
`buffers()` has its `heldBytes()`, or says in `boundedBy()` what bounds it where nobody measures it.
Read `accounting()` for the measurement state and `declaredBound()` for the bound in words.
`owner()` names the physical owner and `ownerCount()` is `null` when the count is unavailable.
`sharedClient()` identifies a common database pool. Each entry in `limits()` has an `amount()`,
`unit()` and `scope()`.

`servers()` lists each server with a `reading()`, or with the reason it is `unavailable()`. A
`ServerReading` has the `heldBytes()` of all domains, the `dataLimitBytes()`, the `room()` that is left
and, in `memories()`, what this domain holds in each memory of the server. Data that several graph nodes
keep counts for each of them and once for the server, so a server can hold less than its graph nodes add
up to. `totals()` adds the servers up. `branches()` has the live branches of each parametrizer beside its
`maxBranches()`, and the partitions nobody `counted()`, and `crowded()` is the list the memory warnings
have. The records are copies, so they outlive the outcome, and their bytes and counts keep unsigned bits.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/CommandReportTests.java:domain_memory}}
```

### Inspect Materialized State

`Outcome.stateInspection()` returns an independently retained `Nervix.Inspection`, or `null` when
the command returned no inspection. Check `rejection()` against `Nervix.InspectionRejection` (and
optional `rejectionDetail()`, which lists offered tables on `UNKNOWN_TABLE` or columns on
`UNKNOWN_COLUMN`) before reading result fields. A refusal has `table() == null`, `counts() == null`,
and no units. `json()` preserves the complete typed envelope.

`SHOW ... STATE <table> [WHERE <condition>]` for materialized relays, deduplicators, reorderers,
correlators, window processors and inferencers returns a `Nervix.InspectionTable` in
`inspection.table()` (`name()`, `rows()`, `columns()` with `InspectionColumnScope` / `name()` /
`displayName()`, flat `schema()`, `frames()`, and optional `continuation()`). Unfiltered totals and
resident memory stay in `DESCRIBE`.

`DESCRIBE LICENSE;` and `SHOW OPERATIONS;` use the unit/section page view (`counts()`, `units()`,
`sections()`) on the same envelope. For `DESCRIBE LICENSE;`, `entityKind()` is `"LICENSE"`, while
`domain()` and `entityName()` are `null`. Its unit's `summary`, `capabilities` and `transitions`
sections describe the answering node's committed policy; `SHOW OPERATIONS;` uses `entityKind()`
`"OPERATIONS"` with `operations` and `waits` sections.

`SHOW INFERENCER <name> STATE <table>` returns `header` (publication and persistence/replica
progress) or `state` (one row per branch with one column per field of the inferencer's state
schema, typed as the schema declares it, with bit-exact `F32` values) as flat tables in
`inspection.table()`. A field declared sensitive is a redacted cell, and every field's cell is
redacted when any input or branch-key field is sensitive. See
[Inspect Carried Inference State](processors.md#inspect-carried-inference-state).

For page results, `counts()` cover the selected cut, units carry their own counts, owner, ordered
replicas, captured origin, `InspectionUnitKind` and `index()`, `InspectionStage` distinguishes live
and stored state, and sections expose schemas, omitted rows and positional watermark columns.
Resume an opaque `continuation()` with `AFTER` and the same table and `WHERE` condition (or
selector for WASM), and go on until it is `null`: a reply can hold few rows, or none, and still
carry one. A change of the state does not end a read; `STALE_CONTINUATION` requires a new one.

Each `InspectionFrame` retains one verified Row frame and schema. Inspection, table, unit, section, frame and schema handles close independently. A frame's read-only `ByteBuffer` and derived slices keep their native lease after every parent handle closes, including the frame itself.
These are exact session Row/Cell bytes, including types, nulls and redaction; they are not Arrow IPC.

Counts, origin coordinates and unit indices preserve unsigned 64-bit values in Java `long` bits;
use `Long.toUnsignedString` when displaying them.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/InspectionTests.java:inspection}}
```

A reorderer's `pending` table ends with the key each held row is ordered by, in columns of scope
`InspectionColumnScope.ORDERING_KEY`. Their `displayName()` is `ordering_key.<field>`, and each
keeps its key schema's field name even when the held row has a field of the same name, which stays
`state.<field>`. A `WHERE` condition reads them the same way. See
[Inspect Held Rows](processors.md#inspect-held-rows).

```java
{{#include ../../tests/client_conformance/java/suite/cluster/InspectionTests.java:ordering_key}}
```

A correlator's `left` and `right` tables end with the key each waiting record waits under, in
columns of scope `InspectionColumnScope.CORRELATION_KEY`. Their `displayName()` is `correlation_key.<field>`, kept apart
from the record's own `state.<field>` columns in the same way, and a `WHERE` condition reads them
the same way. See [Inspect Pending Records](processors.md#inspect-pending-records).

```java
{{#include ../../tests/client_conformance/java/suite/cluster/InspectionTests.java:correlation_key}}
```


## Complete A Statement

`suggest` returns a `Suggestions` page. Check its status, then apply each candidate's replacement
at its start/end byte range. A lookup can also report missing or stale context or a failed lookup.
Pass `continuation()` back with the same input, cursor and page size to fetch the next page.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:complete}}
```

## Subscribe And Read Rows

Create a subscription with Plexus and retain the returned name and generation. Its schema describes
row fields and branch-key fields separately, with every list level, nullability and sensitivity.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:subscribe}}
```

Read `nextEvent` with a deadline. `ROWS` carries typed columns, a batch and a frame. States
distinguish values, nulls and redaction; redacted bytes are not a usable value. Fixed-width bytes
use native byte order. A `DATETIME` and a `DURATION` are eight bytes each, read as a signed `long`
of nanoseconds, since the Unix epoch and as a length of time that `java.time.Duration.ofNanos` holds
exactly. Strings are UTF-8 and bytes can contain NUL. Read nested columns through `Batch` one level
at a time, with offsets into the next level.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:read_rows}}
```

A `DECIMAL` field's level names its `Digits`, the precision and scale. `Event.decimals` and
`Batch.decimals` read a decimal column as `java.math.BigDecimal` values, each exactly its number with
every digit of its scale, `19.99` with scale 2 for a `DECIMAL<10, 2>`, and `null` for a null or
withheld cell. `fixed` copies the unscaled integers, 16 bytes each up to 38 digits and 32 above.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:read_decimals}}
```

An `INTERRUPTED` event reports a session gap; the client restores its desired subscription in the
new server session. Generation numbers are scoped to that session and can repeat after restoration.
Use the handle the new event carries. Restoration sees subsequent rows and does not replay the gap.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:subscription_interrupted}}
```

`RESTORATION_FAILED` says the new server session refused for now to open the subscription again.
Its `restorationFailure()` carries the typed `RestorationCause`, the server's message and the
`RestorationWait` the client waits for before it tries again: `ANNOUNCEMENT` from the server,
`TRANSACTION_END` of the session's transaction, `REQUEST_ANSWERED` for another of its requests, or
a declared `RETRY`, the only wait whose `retryAfterNanos()` is not null; read it only for that event
kind. The subscription stays and the client keeps trying. The suite asks its scenario to refuse one
restoration with nothing to announce its end, checks those details, then reads rows after a later
attempt succeeds:

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:restoration_failed}}
```

`ENDED` is terminal for that generation. Its reason distinguishes a removed relay from a changed
relay. Delete a subscription with `DELETE SUBSCRIPTION <name>;`; creating that name again obtains
a new generation. `DELIVERY_LOST`, `ROWS_SKIPPED` and `CONSUMER_OVERFLOW` report delivery gaps.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:subscription_ended}}
```

## Follow A Domain Clock

Attach to the active domain's clock explicitly. `domainClock` returns an immutable snapshot, or
`null` when the session has no attachment. The mapping is available before the application consumes
its first tick.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClockTests.java:attach_clock}}
```

A paced snapshot projects UTC nanoseconds into domain logical time, calculates a physical wait,
and checks the admission window. Use the current generation's mapping when pacing an application.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClockTests.java:project_clock}}
```

`nextClockEvent` yields state, tick, interruption, restoration failure and end events. A tick's
boundary belongs to its generation; obtain a fresh snapshot after the clock changes.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClockTests.java:clock_ticks}}
```

A STOP followed by START creates a new generation and can change the origin and rate. Do not
combine its ticks with the preceding generation.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClockTests.java:clock_generations}}
```

A session gap reports `INTERRUPTED` and preserves the last snapshot while the session restores its
attachment. A temporary refusal reports `RESTORATION_FAILED` with a `RestorationFailure`: its
typed cause, message and wait. A transaction's refusal waits for `TRANSACTION_END` and has no retry
length; a session that holds no transaction sends it again at once. The library attaches the clock
again once the wait ends; read the restored `STATE` without attaching again. The suite provokes an
`IN_TRANSACTION` refusal of a session that holds no transaction before these checks:

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClockTests.java:clock_restoration_failed}}
```

Detach explicitly when the application no longer follows it.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClockTests.java:detach_clock}}
```

## Read Server Notices

A server notice is something the cluster tells a session without being asked: a node joined or
left, a leadership change, a committed cluster-parameter revision, a failure the runtime or the
control plane recovered from, or a licensing observation. `nextNotice` blocks until the session's
next notice arrives and returns it as a `Notice`, a plain value that holds no native resources and
needs no close.

Route each notice by `kind()`, never by `message()`: the message is display text, and its wording
can change. `level()` says how urgently the notice asks for attention: `INFO`, `WARNING` or
`ERROR`. A `RUNTIME` notice that reports a classified error of a graph node also carries that
error: `errorClass()` is the error's [class](errors-and-diagnostics.md#the-message-error-record),
such as `"evaluation"` or `"refused"`, `errorNodeKind()` the kind of node that produced it, such as
`"junction"`, and `errorNode()` that node's name. The three are present together; all three are `null` on every other notice, including
a runtime failure that is not a classified error of a graph node. Select errors by these fields.

The suite creates a junction whose division always fails. Its route writes no error arm, so each
failure is published as a runtime notice to every session on every node, and also negatively
acknowledges the failed row. The submission's result records that row as `REJECTED`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/NoticeTests.java:logged_error}}
```

The session was open before the row was published, so it reads that error among whatever other
notices arrive:

```java
{{#include ../../tests/client_conformance/java/suite/cluster/NoticeTests.java:read_notices}}
```

Pass a `Cancel` to bound the wait. A deadline token bounds a whole read loop: once its deadline
passes, the wait raises `DeadlineException`. A token another thread triggers ends the wait with
`CancelledException`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/NoticeTests.java:notice_waits}}
```

Notices are delivered on a best-effort basis; they are not a log to replay. The client holds at
most 128 notices and 1 MiB the application has not read. When one more does not fit, it drops the
notices it holds, and the next `nextNotice` raises `EventOverflowException`; the call after that
returns the notices that arrived after the gap, so keep reading. A notice reaches the sessions open
when it is published, and notices end with the session that delivered them, including any not yet
read: after a lost session, the stream continues with the notices of the next session the client
opens. `nextNotice` never opens a session itself; it waits for the one another call opens.
`ClosedException` means the session ended and the client knows no server to open another on. A
notice confirms no command; read the command's outcome for that.

## Publish Through A Client Ingestor

Open a producer against a `CLIENT PRODUCER INGESTOR` with its exact `Fields`, including sensitivity,
nullability and every list level. The negotiated description contains the grant, limits, contract,
attachment, ACK window and retry policy. The fields fixture in the suite declares the complete schema.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:open_producer}}
```

Build a batch by copying whole column levels through `BatchBuilder`, or import canonical IPC with
`Batch.fromIpc`. A `DURATION` field is `FieldType.DURATION`, and `BatchBuilder.fixed` takes its
signed nanoseconds as native-order bytes. A `DECIMAL` field is described with `Fields.addDecimal`,
or `elementDecimal` inside a list, and its column takes each value's unscaled integer, the number
times ten to its scale, as native-order bytes of its `Digits.width()`: 16 up to 38 digits and 32
above. `finish` refuses a value with more digits than its field holds with an
`InvalidArgumentException`, before anything is sent.

```java
{{#include ../../tests/client_conformance/java/suite/boundary/BoundaryTests.java:decimal_columns}}
```

Submitting a batch returns an identity. `pending()` lists
the identities still held and includes an outcome once it is known. `submitIpc` submits bytes
produced by other Arrow tooling.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:submit}}
```

`rejoin` waits for the retained result and returns credit. `SubmissionInfo.result()` gives
`COMPLETED`, `NOT_ADMITTED` with its refusal and optional defect, `ROW_OUTCOMES` with typed row
results, or `OUTCOME_UNKNOWN` with its uncertainty. For `ROW_OUTCOMES`, `rowCount()` gives the
submitted count and `incomplete()` gives the indexed rows whose result is `ACK_TIMED_OUT`,
`REJECTED`, `INTERRUPTED`, `THROTTLED` (carrying `retryAfterNanos()`), or `NOT_TAKEN` (when the
producer ended while holding rows paused by `RATE LIMIT … PAUSE`; otherwise the producer keeps and
resends paused rows ahead of later batches once admission opens). Indices start at zero. Rows
absent from that list completed. A failure or unknown outcome can already have effects. Java
represents causes absent from an outcome class as `null`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:rejoin}}
```

`release` gives up interest without undoing publication. It returns the known terminal `Submission`,
or `null` if that result was not available. Rejoin a submission whose wait was cancelled; resubmitting
its payload would create a different publication. A full credit window waits for credit and can be
cancelled before another identity is accepted.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:release}}
```

Admission can be suspended during quiescence. A session gap restores a producer only while its
domain generation and contract match. `REOPEN_REQUIRED` requires an explicit new open; inspect
`reopen()` for the reason. The client does not replay an unknown batch on its own. A batch it had
not sent when the session ended stays with its producer: the client reopens the session for it
without another call and sends it there.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:reopen}}
```

## Consume A Client Emitter

Open a consumer with the emitter's exact output schema and bounded credit. `next` returns a
`Delivery` containing its identity, attempt reference, relay, branch fingerprint, member count and
execution instant. Read columns through `batch()`, or exchange its IPC. `description()` exposes the
negotiated contract and policy.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:consume}}
```

Settle each attempt explicitly. `ack` confirms successful application handling; `retry` requests
another attempt with the same identity and a new reference; `reject` offers its rows to the
emitter's error arms. Closing or collecting a delivery settles nothing.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:retry}}
```

An interrupted consumer raises `ConsumerInterruptedException`. A delivery read before that gap can
no longer settle its attempt; the restored consumer can redeliver the same identity. Deduplicate
application effects by delivery identity. Use `end` with a token to wait for the attachment to end;
`close` releases the local handle.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:consumer_interrupted}}
```

## Back Up And Restore

A backup writes its archive locally and returns its byte count and digest. Retain the prepared
execution to recover an interrupted wait to the same operation.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:backup}}
```

A restore can plan with `DRY RUN` or install under another domain name. Its report states whether
it was a dry run, its domain/resource/model counts and whether it failed. Check the disposition as
well as the report.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:restore}}
```

## Errors

`AuthenticationRevokedException` means the credential that opened the session was superseded or the account was disabled. Open a fresh session with the current password once the account is enabled before using it again. If a command or upload outcome was uncertain, retain its original execution reference or upload identity and recover it from the same account after signing in. The command dispositions `USER_NOT_FOUND`, `PASSWORD_TOO_SHORT`, `PASSWORD_TOO_LONG`, `USER_ACCESS_SELF_TARGET`, and `LAST_ENABLED_USER` describe definitive user-management refusals, while `UNCHANGED` reports a permitted access-status request that already matched the account's current status. `UserAccessStatus` reports `ENABLED` or `DISABLED`.

Every classified failure derives from `ClientException`. Its `kind()`, optional execution reference
and optional open refusal let the application branch on typed information. Its message preserves
the complete reported cause; do not parse it to choose recovery.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:errors}}
```

| Failure | Application response |
| --- | --- |
| `InvalidArgumentException`, `TypeMismatchException` | Correct the argument or read the member appropriate to the value's kind. Malformed local IPC is an argument failure. |
| `ConnectException`, `TransportException` | Inspect connectivity, credentials and TLS; preserve the execution identity when one is present. |
| `UncertainOutcomeException` | Recover the same prepared execution; do not infer whether it had effects. |
| `RejectedException` | Inspect `openRefusal()` where present, or the rejected operation's message. |
| `DeadlineException`, `CancelledException` | The wait ended; retain the identity of any operation already accepted. |
| `EventOverflowException`, `ProtocolException` | Handle the overflow or invalid server data without inventing missing values. |
| `ClosedException` | Obtain a live handle before calling it. |
| `ConsumerInterruptedException`, `ReopenRequiredException` | Restore the desired attachment or explicitly open one with the current contract. |
| `FatalException` | A defect in the Nervix client poisoned the session: every call on it, and on what was opened on it, throws `FatalException`. Close what you hold, and stop the application. |

A fatal exception is never expected. The library never ends the JVM for one: another session keeps
working, and the application can clean up before it stops ([Fatal Client
Errors](./client-host-bindings.md#fatal-client-errors)).

## Threads, Cancellation And Deadlines

Several Java threads can share a session. No Java monitor is held while a native call waits, so
another thread can execute a command or trigger its cancellation token. A field builder or batch
builder is used from one thread at a time. A token's deadline is a number of seconds from one
millisecond through one day, the deadlines the Rust client accepts; any other is an
`InvalidArgumentException`.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:threads}}
```

A deadline against a silent listener still ends the wait. Cancellation may happen before or after
admission, so its exception's execution reference matters when recovering a command. This test
holds replies after another session observes the command's effect, then cancels and recovers its
original execution.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:cancellation_after_admission}}
```

## Lifetimes And Memory

Close every `AutoCloseable` handle with try-with-resources. `close` is idempotent, and later calls
on the same Java handle raise `ClosedException`. Cleaner supplies fallback release for an unreachable
handle. Producers, consumers and deliveries retain the shared session they need, independently of
the Java `Session` handle.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/RecoveryTests.java:owner_lifetime}}
```

A read-only direct frame or IPC buffer retains its native owner through slice and duplicate chains.
It remains readable after the originating handle closes and is collected. Arrays returned by bulk
readers are Java-owned copies. Java records use their normal component equality and hashing;
array-valued components use Java array identity, so compare their contents explicitly when needed.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:frame_lifetime}}
```

Unsigned 64-bit identities, counts, offsets and waits retain their bits in `long`. Use
`Long.compareUnsigned` and `Long.toUnsignedString`; fixed-width column buffers use native byte order.

## Arrow Interop

The library exchanges canonical Arrow IPC bytes. `Batch.fromIpc` validates the exact Arrow schema,
in which a `DURATION` field is `Duration(Nanosecond)` and a `DECIMAL<p, s>` a `Decimal128(p, s)`
up to 38 digits or a `Decimal256(p, s)` above, one batch and row count; `ipc` copies a
stream and `ipcBuffer` exposes a retained direct view. Arrow Java is an optional application
dependency and is not required to load the client jar. The suite round-trips through the client's
own reader without an Arrow Java dependency.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:arrow_ipc}}
```

## What The Library Does Not Expose

The JVM library runs the shared session state machine; it does not expose its native pointers,
spawn callbacks on Rust runtime threads, add a Java retry policy or convert arbitrary Java objects
into rows. It is a blocking API used from application threads. A binding's typed outcomes and
optional fields are described by the [implementation manual](client-implementation-manual.md#using-the-jvm-library).

It does not expose these parts of the [Rust client](client-library.md): the typed transaction
status, transaction attach and transaction inspection; the typed domain list, structured choice
lookups and the leadership view; upload progress and upload identities of your choosing; and
`DESCRIBE BACKUP`, which reads an archive without a server.

## A Complete Application

This end-to-end suite test opens both endpoint sides, submits a columnar batch, reads and settles
its delivery, then observes the completed publication. The scenario supplies the graph described
in [Client Ingestors](ingestors.md#client-ingestors) and
[Client Emitters](emitters.md#client-emitters); provision that graph before running the application.
The earlier connection and schema examples supply the `Cluster` fixture's values in a real program.

```java
{{#include ../../tests/client_conformance/java/suite/cluster/ClusterTests.java:application}}
```
