# Python Client Library

*Plexus, the Nervix graph definition language.*

`nervix_client` is the Python package of the Nervix client. It runs the
[Rust Client Library](client-library.md) inside your CPython process, so a Python program connects
to a cluster, runs Plexus, reads relay rows and server notices, follows a domain clock, and
publishes to and consumes from client endpoints with the same recovery as every other Nervix
client. This chapter tells you how to write that program. Every example below is a test of the
package's own suite, `tests/client_conformance/python/suite`, which runs against a real cluster, so
an example that stops working fails a test.

The rules a host must follow are stated normatively in the
[Client Implementation Manual](client-implementation-manual.md#using-the-python-package) as N-1 to
N-6; this chapter links them where they apply.

## Install

The package is built from the Nervix repository today; it is not published to a package index. In a
checkout, `just build-client-python` builds an abi3 wheel with maturin into
`target/client-conformance/wheels/` and installs it into a CPython environment beside pyarrow and
polars. Install the same wheel into your own environment with `pip install` or `uv pip install`.

- **Python.** CPython 3.12 or newer. One wheel serves every CPython release from 3.12 on.
- **Dependencies.** None. pyarrow and polars are optional: the package exchanges Arrow data with them
  through the Arrow PyCapsule interface when you use them, and imports neither.
- **Typing.** The wheel ships `nervix_client.pyi` and a `py.typed` marker, so mypy and pyright check
  every call against the package's real surface.

## Connect

A `Session` opens a session on one server and keeps it open: it follows the leader, reconnects after
a lost connection and restores what it held. Pass the server's session URI, the domain the session
works in, and the user's credentials. A listener that serves TLS is named with `https://`; pass the
certificate authority its certificate chains to as PEM bytes. The client loads no system roots,
so every TLS connection needs that explicit authority.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_connect.py:connect}}
```

Leaving the `with` block releases the session; see [Lifetimes And Memory](#lifetimes-and-memory).

`tls=Tls.REQUIRED` refuses any server or seed that is not `https://` before anything is sent, and
`tls=Tls.PREFERRED` uses TLS whenever the address asks for it. A session that starts on an
`https://` server never falls back to plaintext, whichever you pass.

```python
{{#include ../../tests/client_conformance/python/suite/boundary/test_connecting.py:tls_required}}
```

`seeds` lists further servers the session may reach, tried when the server does not answer and used
again when the session reconnects. Every timeout is in seconds: `connect_timeout` bounds opening one
connection, `request_timeout` one request, `retry_timeout` a call with all of its retries and
redirects, and `backup_wait_timeout` a backup's wait for its archive. The request and call timeouts
count only time without the answer or a server progress report, which restarts them, so a
long-running statement such as a waiting `STOP` is still answered. `keepalive_interval` and
`keepalive_timeout`, also in seconds (30 and 20 by default), make the session ping its node after
that long without hearing from it while a call is open, and treat the connection as lost when the
ping goes unanswered within the timeout; the session then reconnects and restores its subscriptions
as after any other dropped connection. `stream_window_bytes` and `connection_window_bytes` are
integers: how many bytes of one call, and of all calls on a connection together, the node may send
before the session reads them (2 MiB and 5 MiB by default). The other connection limits are integers
too: `call_queue_capacity`, the calls that queue while a connection is opened (1,024);
`header_list_bytes`, the largest header list the session accepts from the node on one call (16
KiB); `send_buffer_bytes`, the request bytes one call queues before it waits for the node to read (1
MiB); `max_error_reset_streams`, the calls reset for the node's protocol errors before the session
ends the connection (1,024); `remembered_reset_streams`, the cancelled calls remembered at once so
that frames the node had already sent for them are ignored (50); `data_frame_budget_permille`, the
framing overhead of small unread DATA frames a connection may hold, in thousandths of its connection
window (500); and `max_empty_data_frames`, the empty DATA frames beyond each call's allowance the
node may send over a connection's life (100). `reset_stream_duration` is how
long each is remembered and `connection_attempt_delay` how long an attempt to one address family of
a node's host name runs before the other family is tried too, in seconds (1 and 0.3 by default; the
delay takes 0.01 through 2, as RFC 8305 bounds it).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_connect.py:seeds}}
```

An option the session cannot use, such as a username without a password, a seed that is not a URL, a
negative timeout or a window, limit or delay outside its bounds, raises `InvalidArgumentError` and
sends nothing.
Opening a session tries the server and then each seed once, within `retry_timeout`. A server no
connection reaches, a certificate the session does not trust, a TLS requirement a plaintext address
cannot meet and a wrong password, which the server refuses before the session starts, raise
`ConnectError`, whose message never repeats the password.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_connect.py:wrong_password}}
```

Every call that waits, the constructor included, takes an optional `cancel` token; see
[Threads, Cancellation And Deadlines](#threads-cancellation-and-deadlines).

## Execute Plexus

`Session.prepare` captures a statement and a fresh execution identity before anything is sent, and
`Session.execute` runs it. The `Outcome` says what became of it: its `disposition`, the server's
`message`, and the `execution_reference` the command ran under.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_execute.py:execute}}
```

A command the server refused is an outcome, not an exception: its disposition is `FAILED`, and each
`Diagnostic` names its message and the `(start, end)` byte span of the source it concerns.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_execute.py:diagnostics}}
```

A call that ends before you learn the outcome, because its token was cancelled, its deadline passed
or its session was lost, raises an exception that carries the command's `execution_reference`. The
command may already have run. Execute the same `Execution` again: the session sends it under the same
identity, so the cluster runs it once and answers its one outcome. Preparing the statement again
would make a second command. A `DELETE ... STATE` or `UPDATE ... STATE` keeps no outcome, and
executing it again changes rows again: see [Read What A State Change
Did](#read-what-a-state-change-did).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_execute.py:recover_cancelled}}
```

An outcome also carries what its command opened: the `subscription` and `schema` of a
`CREATE SUBSCRIPTION`, the archive summary of a `BACKUP` and the report of a `RESTORE`. Each is `None`
for a command that opened none.

`UPLOAD RESOURCE <name> VERSION '<directory>';` streams a local directory as a new version of a
resource the domain declares. The session serves it itself, under the upload identity its
`Execution` fixed, so executing the same execution again sends the same archive under the same
identity and completes without installing a second version.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_execute.py:upload}}
```

An upload the cluster refused is a `FAILED` outcome whose `upload_failure` says why. It is `None` for
a completed upload and for every other command. `IDENTITY_CONFLICT` means the identity already names
another archive: keep the original bytes to recover that upload, and prepare the statement again
for a different one.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_execute.py:upload_conflict}}
```

### Inspect Entity Labels

`outcome.entity_labels` retains a typed, bounded metadata snapshot after `SHOW LABELS`, independent
of the selected text or JSON presentation and of the outcome's lifetime. Keys and values keep their
exact spelling; an empty value differs from an absent key. `EntityLabelViewKind` distinguishes a
committed revision from a transaction's staged preview. The policy revision and byte/count limits
describe the committed acceptance policy captured with that view. `domain` is `None` for a cluster user.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_entity_labels.py:entity_labels}}
```

### Inspect Cluster Nodes

`outcome.node_inspection` holds a `NodeInspection` for either presentation of `SHOW NODES`.
It returns `None` when the outcome has no node inspection. The report outlives the outcome
and gives the ordered `names` and full `json` projection of membership, the verdict about a lost node,
committed records with the memories of each server, and how much memory each live node's graphs hold
and how much room is left, as the node read it when it was asked. [Node
Inspection](client-session-protocol.md#node-inspection) describes the projection.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_inspection.py:node_inspection}}
```

### Inspect Cluster Users

`outcome.user_inspection` holds a `UserInspection` for `SHOW USERS`, `SHOW CURRENT USER`,
`DESCRIBE USER`, `SHOW CREATE USER`, and their typed refusals (`UserInspectionRefusal`). It returns
`None` for unrelated commands. The object outlives the outcome and exposes `kind`, lossless `json`,
ordered directory `users` and `next_after`, distinct `current_user` vs inspected `name`, `status`,
exact `labels` with captured policy limits, password-redacted `declaration`, and refusal details.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_inspection.py:user_inspection}}
```

### Read The Cluster Status

`outcome.cluster_status` holds a `ClusterStatus` after `SHOW CLUSTER STATUS`, and is `None`
otherwise. It describes the `node` that answered and any scheduled stateful units that currently
have fewer assigned replicas than the cluster asks for. `loaded_revision` is `None` while that node
has loaded no committed graph since it started and runs none. `refused` holds a `RefusedGraphs`
while a newer revision does not build on the node, with its `revision`, the `domain` and the
`reason`. `under_replicated_units` lists each `UnderReplicatedUnit` in domain, entity and unit
order, with its `domain`, `entity_kind`, `entity`, `unit_kind`, `unit_index`, `replicas` and
`requested_replicas`. `json` is one lossless document of the same facts. The status outlives the
outcome.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_inspection.py:cluster_status}}
```

### Read Drop And Stop Reports

`outcome.drop_report` holds a `DropReport` after a `DROP`, or the `COMMIT` of a transaction, that
dropped entities that run on nodes, and is `None` otherwise. Each `DroppedEntity` has its kind as
Plexus names it, its name and a `discarded` dictionary from `DiscardedWorkKind` to the count the
nodes discarded, which is empty when nothing was. `unreported` names the nodes whose discards are not
known. The report outlives the outcome.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:drop_report}}
```

`outcome.stop_report` holds a `StopReport` after a `STOP` whose stop ended, and is `None` otherwise.
`ending` is a `StopEnding`, and `enforcing_request` is the execution reference of the operator's
request that enforced the stop. Each `StopNode` has its `cuts`, or `None` when the node did not
report; each `StopCut` names the entity, a `StopCutKind`, a `StopCutReason` and a count. A node has at
most one cut of an entity for each kind, and the counts of the kinds that name a state of motion
overlap, so they do not add up to a number of records ([Drop And Stop
Reports](client-session-protocol.md#drop-and-stop-reports)).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:stop_report}}
```

### Read What A State Change Did

`outcome.state_change` holds a `StateChangeReport` after a `DELETE ... STATE <table>` or `UPDATE ...
STATE <table>` that began, also when it was cancelled or failed on part of the table, and is `None`
otherwise. The disposition is `COMPLETED` only when every partition was changed as asked; otherwise it
is `FAILED`, and what the report counts as changed stays changed. Its `operation` says which of the two
statements it was. Each `PartitionStateChange` has its `partition`, or `None`
for a graph node that runs as one unit, how many branches the statement examined and changed, how
many rows it changed, how many it left alone because a message that brought them is still in flight,
and its `outcome` with the `cancellation` or the `failure` behind it. `failed_branches` names at most a
hundred branches by fingerprint, each with its `StateChangeFailure`, and `failed_branches_not_shown`
counts the others ([Changing State](state-inspection.md#changing-state)). The report outlives the
outcome.

A token or a deadline ends only your wait. The statement goes on, and the session's next command
waits behind it, until it is done, its `CANCEL AFTER` passes or the session is closed. A statement
that meets a stopped domain or a partition whose node is gone waits for it, so write a `CANCEL AFTER
<duration>` where that must end.

The cluster keeps no outcome of it, so executing the same `Execution` again runs the statement again
on the rows that match then. After a `DELETE`, a `SHOW` with the same condition lists what is left.
After an `UPDATE`, a `SHOW` of the table lists the values its rows have. Look there before you execute
an `UPDATE` again: a second `SET quota = state.quota + 1` raises a quota twice. For the same reason the
package never sends one again by itself, and an `UPDATE` whose session was lost raises
`UncertainOutcomeError`.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:state_change}}
```

### Read Sync Reports

`outcome.sync_report` holds a `SyncReport` after a `SYNC` that began, whether its outcome completed
or failed, and is `None` otherwise. `level` is a `SyncLevel`, and `level_replicas` the number of
replicas of a level that names one. Each `PartitionSync` in `partitions` has its entity's kind as
Plexus names it, its name, its unit as an `InspectionUnitKind` with an index, the `owner` that ran
it, or `None` while no server did, how many replicas `confirmed` it and how many the level `asked`
for, and its `outcome`. An ingestor that runs on every server has one partition for each of them.
`unsaved` lists, as `UnsavedStates`, the graph nodes that keep a state with no saved form, which no
`SYNC` covers. The report outlives the outcome.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:sync_report}}
```

A `SYNC` that was called off, or that a partition can no longer fulfil, is a `FAILED` outcome whose
report says how far each partition came. `ending` says what ended it, and `cancel_after_nanos` is
its own `CANCEL AFTER` when that did. A `CANCELLED` partition has a `SyncWait` in `waiting_for`: its
`kind` says what the partition still waited for, with the `states` its server had yet to save, the
number of servers `assigned` to keep a copy, or the `nodes` that had not confirmed theirs. The ones
its kind does not name are `None`. A `FAILED` partition has a `SyncFailure` in `failure`. [Sync
Reports](client-session-protocol.md#sync-reports) describes every ending and every wait.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:sync_report_cancelled}}
```

### Read Memory Warnings

`outcome.memory_warnings` holds a `MemoryWarnings` after a change that Nervix made although the memory
it is planned to need does not fit, or cannot be told yet, and is `None` otherwise. The disposition is
`COMPLETED` in both cases, so a program that ignores the warnings loses nothing but the advice
([When Nervix Warns](memory-planning.md#when-nervix-warns)).

Each `ServerShortfall` names a `server`, its `room`, what the change is `planned` to add to it and what
it is `short_by`. Its `nodes` are the graph nodes the change adds there: each `NodeShortfall` has the
`entity_kind` as Plexus names it, the `entity`, the `units` the server gets, what they are `planned` to
hold together, the `basis` of that figure, and `elsewhere`, another server that has the room, or
`None`. A `PlannedMemory` counts `bytes`; with `at_least` set, something it counts has no size limit and
the figure is a lower bound. A `MemoryRoom` says what `bound` the room, with the `control_group` when it
was one, and is not `complete` when the server could not read a figure its room depends on.

`awaiting` lists the graph nodes whose input has not reported how many partitions it has, with what is
planned for all of them together. `crowded` lists each `CrowdedParametrizer` whose input has more
`partitions` than its `max_branches`. The object outlives the outcome.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:memory_warnings}}
```

### Read A Domain's Memory

`outcome.domain_memory` holds a `DomainMemory` after `DESCRIBE DOMAIN`: what the domain's graph asks for,
what limits it and what it holds now, on every server at once ([Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds)). It is `None` for every other statement, and when the
plan could not be calculated, which the message then says.

A measured figure is a `MeasuredMemory`: its `bytes`, and `at_least` when something it stands for was not
measured. `None` and `0` are different answers. A buffer whose `held_bytes` is `None` was not measured,
and one with `0` was measured and is empty.

`graph_nodes` lists every graph node that has a plan or holds something. Each `GraphNodeMemory` has its
`entity_kind` as Plexus names it, its `entity`, its `plan` and its `totals`, one `MemoryTotal` for each
`PhysicalMemoryClass`. A `GraphNodePlan` has the `request_bytes` of one running copy, or `None` where the
statement writes no `MEMORY REQUEST`, what is `planned` for all copies with the `basis` of that figure,
and the `maximum` they can hold. `servers` shows the same graph node on each server: what is `planned`
there, or `None` where nothing is, as on a server that keeps a replica, and its `holdings`, which are
`None` when the server gave no answer.

One `GraphNodeHoldings` is what the graph node holds in one memory of the server. `own_bytes` are its
alone. `shared_bytes` are data it keeps by reference, which other graph nodes can keep too. Each
`LimitedUse` in `limits` has the `limit_bytes` of one running copy beside the `copies` that run, the
`used_bytes` of all of them and the `fullest_bytes` of the fullest one. Each `ConnectorBuffer` in
`buffers` has its `held_bytes`, or says in `bounded_by` what bounds it where nobody measures it.
Read `accounting` for the measurement state and `declared_bound` for the bound in words. `owner`
names the physical owner and `owner_count` is `None` when the count is unavailable. `shared_client`
identifies a common database pool. Each entry in `limits` has an `amount`, `unit` and `scope`.

`servers` lists each server with a `reading`, or with the reason it is `unavailable`. A `ServerReading`
has the `held_bytes` of all domains, the `data_limit_bytes`, the `room` that is left and, in `memories`,
what this domain holds in each memory of the server. Data that several graph nodes keep counts for each
of them and once for the server, so a server can hold less than its graph nodes add up to. `totals` adds
the servers up. `branches` has the live branches of each parametrizer beside its `max_branches`, and the
partitions nobody `counted`, and `crowded` is the list the memory warnings have. The object outlives the
outcome.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_command_reports.py:domain_memory}}
```

### Inspect Materialized State

`outcome.state_inspection` returns an independently retained `Inspection`, or `None` when the
command returned no inspection. Check `rejection` against `InspectionRejection` (and optional
`rejection_detail`, which lists offered tables on `UNKNOWN_TABLE` or columns on `UNKNOWN_COLUMN`)
before reading result fields. A refusal has `table is None`, `counts is None`, and no units. `json`
preserves the complete typed envelope.

`SHOW ... STATE <table> [WHERE <condition>]` for materialized relays, deduplicators, reorderers,
correlators, window processors and inferencers returns an `InspectionTable` in `inspection.table`
(`name`, `rows`, `columns` with `InspectionColumnScope` / `name` / `display_name`, flat `schema`,
`frames`, and optional `continuation`). Unfiltered totals and resident memory stay in `DESCRIBE`.

`DESCRIBE LICENSE;` and `SHOW OPERATIONS;` use the unit/section page view (`counts`, `units`,
`sections`) on the same envelope. For `DESCRIBE LICENSE;`, `entity_kind` is `"LICENSE"`, while
`domain` and `entity_name` are `None`. Its unit's `summary`, `capabilities` and `transitions`
sections describe the answering node's committed policy; `SHOW OPERATIONS;` uses `entity_kind`
`"OPERATIONS"` with `operations` and `waits` sections.

`SHOW INFERENCER <name> STATE <table>` returns `header` (publication and persistence/replica
progress) or `state` (one row per branch with one column per field of the inferencer's state
schema, typed as the schema declares it, with bit-exact `F32` values) as flat tables in
`inspection.table`. A field declared sensitive is a redacted cell, and every field's cell is
redacted when any input or branch-key field is sensitive. See
[Inspect Carried Inference State](processors.md#inspect-carried-inference-state).

For page results, `counts` cover the selected cut, units carry their own counts, owner, ordered
replicas, captured origin, `InspectionUnitKind` and `index`, `InspectionStage` distinguishes live
and stored state, and sections expose schemas, omitted rows and positional watermark columns.
Resume an opaque `continuation` with `AFTER` and the same table and `WHERE` condition (or selector
for WASM), and go on until it is `None`: a reply can hold few rows, or none, and still carry one. A
change of the state does not end a read; `STALE_CONTINUATION` requires a new one.

Each `InspectionFrame` retains one verified Row frame and schema. Its `frame` memoryview and `memoryview(frame)` are read-only. They and their derived slices keep the native frame alive after parent objects are collected.
These are exact session Row/Cell bytes, including types, nulls and redaction; they are not Arrow IPC.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_inspection.py:inspection}}
```

A reorderer's `pending` table ends with the key each held row is ordered by, in columns of scope
`InspectionColumnScope.ORDERING_KEY`. Their `display_name` is `ordering_key.<field>`, and each
keeps its key schema's field name even when the held row has a field of the same name, which stays
`state.<field>`. A `WHERE` condition reads them the same way. See
[Inspect Held Rows](processors.md#inspect-held-rows).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_inspection.py:ordering_key}}
```

A correlator's `left` and `right` tables end with the key each waiting record waits under, in
columns of scope `InspectionColumnScope.CORRELATION_KEY`. Their `display_name` is `correlation_key.<field>`, kept apart
from the record's own `state.<field>` columns in the same way, and a `WHERE` condition reads them
the same way. See [Inspect Pending Records](processors.md#inspect-pending-records).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_inspection.py:correlation_key}}
```


## Complete A Statement

`Session.suggest` asks the cluster what may follow the cursor in a partial statement, from the
session's domain, so the suggestions include the names that exist there. A page's `status` says
whether it could be computed. Each `Suggestion` has a `value`, a `kind` and the edit that applies it:
replace the bytes of `span` with `replacement`.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_completion.py:suggest}}
```

A page holds at most `page_size` candidates. Its `continuation` is the token of the next page, and
`None` on the last.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_completion.py:suggest_pages}}
```

## Subscribe And Read Rows

A subscription is a statement: `CREATE SUBSCRIPTION <name> TO <relay>;` opens it, and its outcome
holds its `Subscription` handle and the `Schema` of its rows, with the relay's fields, its parametrizer
and the branch key's fields.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:subscribe}}
```

`Session.next_event` waits for the next event of any subscription the session holds. A `ROWS` event
reads each column as Python values: an `int`, `float`, `bool`, `str` or `bytes`, the nanoseconds
since the Unix epoch for a `DATETIME`, the signed nanoseconds of a `DURATION` as an `int`, a `list`
for a list, `None` for a null, and `REDACTED` for a value the server withheld because its field is
sensitive. `states` tells the three apart, and the branch key is read from its own `Part`. Keep a
duration as its `int`: a `datetime.timedelta` holds whole microseconds and would lose the rest. A
`DECIMAL` reads as a `decimal.Decimal` holding exactly its number with every digit of its scale,
`Decimal('19.90')` for a `DECIMAL<10, 2>`; its field's `Level` names the `precision` and `scale`,
and `fixed` copies its unscaled integers, 16 bytes each up to 38 digits and 32 above. Compute with a
`decimal.Context` whose precision covers the field's digits, since the default holds 28.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:read_rows}}
```

To read many rows without a Python object per value, read a fixed-width column as native-order bytes
with `fixed`, a string or bytes column as offsets and data with `varlen`, or the whole event as
`frame`, a `memoryview` of the verified frame it was decoded from.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:read_bulk}}
```

The other events report what happened to a subscription. `INTERRUPTED` says its session was lost and
the rows published until it is restored are not delivered; the session opens it again as a new
generation on its next session, without your doing anything. A generation is numbered within its
session, so the restored subscription keeps its name but can carry the number it had before.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:interrupted}}
```

`ENDED` is the last event of a generation that ended for good, and its `end_reason` says why:
`RELAY_REMOVED` when its relay or its domain was removed, and `RELAY_CHANGED` when its relay was
redefined with another schema. The server ends a generation its session holds when that happens;
subscribe again to read the relay under its current definition.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:ended}}
```

A subscription whose relay was removed or redefined while its session was lost ends the same way:
the new session finds it so when it opens the subscription again, and reports `ENDED` instead of
opening it.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:ended_while_lost}}
```

`RESTORATION_FAILED` says the new session refused for now to open the subscription again, for
example because the node it reached has not caught up with the cluster yet. Its
`restoration_failure` carries the `RestorationCause`, the server's message and the
`RestorationWait` the session waits for before it tries again: `ANNOUNCEMENT` from the server,
`TRANSACTION_END` of the session's transaction, `REQUEST_ANSWERED` for another of its requests, or a
declared `RETRY`, the only wait whose `retry_after_nanos` is not `None`. The subscription stays and
the session keeps trying. The suite asks its scenario to refuse one restoration with nothing to
announce its end, checks those details, then reads rows after a later attempt succeeds:

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:restoration_failed}}
```

`DELIVERY_LOST`, `ROWS_SKIPPED` and `CONSUMER_OVERFLOW` report gaps with their row counts in
`row_count`. A reader
handles each kind of event:

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:handle_events}}
```

`DELETE SUBSCRIPTION <name>;` closes a subscription and frees its name.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:delete}}
```

## Follow A Domain Clock

`ATTACH DOMAIN CLOCK;` follows the clock of the session's domain. `Session.domain_clock` reads the
clock the session holds without waiting, and right after the attach it is the clock the attach
reported, so you read a running clock's generation and mapping before its first tick.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:attach}}
```

A paced clock maps UTC to logical time at its `rate` from its `anchor`. Project with the clock instead
of computing yourself: `logical_time_at` reads the logical time at a UTC instant, `wall_duration_until`
the UTC nanoseconds until a logical instant, and `admission_window` and `admits` the event times a
`TIMESTAMP AT` ingestor admits.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:project}}
```

`Session.next_clock_event` waits for the next event about the clocks the session follows. A `TICK`
event's `Tick` names its generation, its number from one and the logical boundary it ends.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:ticks}}
```

`STOP` and `START` begin a new generation with a new mapping, reported by a `STATE` event. Read the
mapping of the generation an event names; a tick of one generation never follows the state of
another.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:generations}}
```

A lost session reports `INTERRUPTED`. The session keeps the last clock it read, without a tick,
attaches again on its next session, and reports the clock again with a `STATE` event.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:clock_interrupted}}
```

When the new session refuses for now to attach the clock again, a `RESTORATION_FAILED` event carries
the same `RestorationFailure` a subscription's does, with `IN_TRANSACTION`, `REJECTED` or `FAILED` as
its cause, the refusal message and its wait, never `ANNOUNCEMENT`. A transaction's refusal waits
for `TRANSACTION_END` and has no retry length; a session that holds no transaction sends it again at
once. Keep following the clock: the library attaches it again once the wait ends and reports `STATE`
when the attachment is restored. The suite provokes an `IN_TRANSACTION` refusal of a session that
holds no transaction before these checks:

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:clock_restoration_failed}}
```

A clock whose domain was removed ends with `ENDED`, and its `end_reason` is `DOMAIN_REMOVED`.

`DETACH DOMAIN CLOCK;` stops following it.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_clocks.py:detach}}
```

To pace a driver by the clock, read `domain_clock` before you publish, wait `wall_duration_until`
the next boundary, and stamp each event with a time `admits` accepts; the
[paced simulation driver](paced-simulation-drivers.md) does exactly this.

## Read Server Notices

The server tells a session about conditions worth an operator's attention that belong to no
request: a node that joined, left or restarted, a consensus transition of the serving node, a
committed cluster-parameter revision, a runtime or control-plane failure the cluster recovered
from, and licensing observations and warnings. Each arrives as a `Notice`. Its `kind`, a
`NoticeKind`, says what it reports: `MEMBERSHIP`, `LEADERSHIP`, `CLUSTER_PARAMETERS`, `RUNTIME`,
`CONTROL_PLANE` or `LICENSING`. Its `level`, a `NoticeLevel`, says how urgently it asks for
attention: `INFO`, `WARNING` or `ERROR`. Its `message` is text for display. Route a notice by its
`kind`, never by its text, as the
[Client Implementation Manual](client-implementation-manual.md#messages-at-a-glance) requires:

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_notices.py:route_notices}}
```

A `RUNTIME` notice that reports an error of a graph node carries that error as typed fields:
`error_class` is the lower-case name of its class, one of the eleven [error
classes](errors-and-diagnostics.md#the-message-error-record) such as `evaluation`, `limit` or
`refused`; `error_node_kind` is the snake_case kind of the node that produced it, such as
`junction` or `emitter`; and `error_node` is that node's name. They are the values an error route
reads as `error.class`, `error.node_kind` and `error.node`. The server publishes such a notice when
a `LOG` of a route's or a node's own error arms, a row none of them handled or a node's batch
failure logs a failure, on whichever node it happened. The three
fields are all set on such a notice and all `None` on every other notice, a runtime notice about a
connector failure the node recovered from included. Select errors by these fields, never by parsing
the text.

`Session.next_notice` blocks until the next notice arrives and takes a `cancel` token, so bound
it with a deadline or trigger the token from another thread; see
[Threads, Cancellation And Deadlines](#threads-cancellation-and-deadlines). A session receives the
notices published after it opened, so open it before the work whose notices you want to read. The
suite fails a row in a junction whose route logs the failure, then reads notices until the
junction's arrives:

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_notices.py:read_notice}}
```

Notices end with the session that delivered them, the ones you have not read included, and
`next_notice` never opens a session itself: after a lost session it continues with the notices of
the next session the library opens, for example for your next command. Read notices promptly, on a
thread of their own if the rest of the program blocks. The session holds at most 128 notices and
1 MiB you have not read; when more arrive, it drops the ones it holds and the next read raises
`EventOverflowError`. The stream stays open, and the reads after it return the notices that arrived
after the gap. The server itself skips the notices a session falls too far behind to receive, and
logs how many. A notice acknowledges no command: what became of a command is the `Outcome` that
`execute` returns.

## Publish Through A Client Ingestor

A producer publishes typed batches to a client ingestor. Describe the fields you expect the ingestor
to take, one level of each type at a time: a list is followed by its element, and a fixed-size list
names its length.

```python
{{#include ../../tests/client_conformance/python/suite/boundary/test_descriptions.py:describe_fields}}
```

A `DECIMAL` field names its digits: `add_decimal` adds one, and `element_decimal` adds one as the
element of a list. Digits no decimal declares, more than 76 or a scale above the precision, raise
`InvalidArgumentError`.

```python
{{#include ../../tests/client_conformance/python/suite/boundary/test_descriptions.py:describe_decimal_fields}}
```

`Session.open_ingestor` opens a producer with the credit you ask for, in batches and bytes. The
producer's `grant` is the credit the server granted and the largest batch it takes, its `policy` how
batches are acknowledged and retried, and `state` and `admission` whether it is attached and whether
its batches are admitted.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:open_producer}}
```

An open the cluster cannot serve raises `RejectedError`, and its `open_refusal` says why.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:open_refused}}
```

Build a batch with a `BatchBuilder` for the producer's `schema`, one level of a column at a time:
`states` for a nullable column, `offsets` for each list level, and `fixed` or `varlen` for the
values. A `DURATION` field is `FieldType.DURATION`, and `fixed` takes its signed nanoseconds as
64-bit integers in native byte order. A `DECIMAL` column takes each value's unscaled integer, the
number times ten to its scale, in native byte order: 16 bytes up to 38 digits and 32 above, such as
`int(value.scaleb(2)).to_bytes(16, sys.byteorder, signed=True)` for a `DECIMAL<10, 2>`. A value with
more digits than its field holds raises `InvalidArgumentError` before the batch is sent. Every call
copies what it is given. `Producer.submit` waits
for credit and returns the submission's id, and `pending` lists what the producer holds.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:submit_built}}
```

`rejoin` waits for a submission's outcome and takes it. A batch completes once the graph has handled
it, which for an ingestor whose output a client emitter carries means once that output was
acknowledged.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:rejoin}}
```

A program that writes canonical Arrow IPC itself submits the bytes; the server checks them.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:submit_ipc}}
```

Every outcome has a `result`. `NOT_ADMITTED` gives its refusal and the defect of an invalid batch.
`ROW_OUTCOMES` gives the `row_count` and `incomplete` rows, each with a zero-based index, typed
result (`ACK_TIMED_OUT`, `REJECTED`, `INTERRUPTED`, `THROTTLED`, or `NOT_TAKEN`), message, and
optional `retry_after_nanos` (populated for `THROTTLED`). Under `RATE LIMIT … PAUSE`, the producer
keeps `NOT_TAKEN` rows and resends them ahead of later batches once admission opens, exposing
`NOT_TAKEN` if the producer ends before they can be admitted. Rows absent from the list completed.
`OUTCOME_UNKNOWN` gives the uncertainty for the whole batch. Reading a batch-wide cause the class
does not carry raises `TypeMismatchError` (N-4).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:outcome_classes}}
```

`release` lets a submission go: the producer stops holding it, and a later `rejoin` of it is refused.
A submission beyond the granted credit waits for an earlier outcome, so pass a deadline to bound the
wait.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:release}}
```

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:credit}}
```

A batch that was sent and had no outcome when its session was lost has an unknown outcome: the
session restores the producer, never sends the batch again, and leaves the decision to you. A batch
that was not sent yet, such as one that waits while admission is suspended, stays with its producer.
The session reopens for it without another call and sends it there.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:outcome_unknown}}
```

When the ingestor's contract changes, for example its acknowledgement timeout, the producer has to
be opened again: `reopen` says why, and `submit` raises `ReopenRequiredError` until you do.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_producers.py:reopen}}
```

## Consume A Client Emitter

`Session.subscribe_emitter` opens a consumer on a client emitter, and `Consumer.next` waits for the
next `Delivery`. A delivery carries the emitter's output: its `identity`, which every attempt of the
same output keeps, the `reference` this attempt is settled by, the relay it came from, the fingerprint
of its branch, its row count and the domain's logical time when it was produced, and its `batch`.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_consumers.py:delivery}}
```

A batch reads a column as Python values with `column`, or one level of its type at a time.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_consumers.py:delivery_levels}}
```

Settle every delivery: `ack` confirms it, `retry` asks for it again after the emitter's backoff, and
`reject` offers it to the emitter's error arms. Each returns the server's `Settlement`. A
retried output comes back with its identity and a new reference, so make your effect idempotent by
identity. A delivery you never settle is delivered again once the emitter's ACK timeout passes.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_consumers.py:retry}}
```

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_consumers.py:reject}}
```

After a lost session the next `next` raises `ConsumerInterruptedError` once: output may have been
missed, and the consumer is restored. A delivery read before the gap can no longer be settled, and is
delivered again.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_consumers.py:consumer_interrupted}}
```

## Back Up And Restore

`BACKUP DOMAIN <name> TO '<file>';` runs through `execute` and writes the archive to the local file:
the outcome's `backup` holds its exact size and its 32-byte BLAKE3 digest, which the client checked
every downloaded byte against, and the file is complete when the call returns.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_backup.py:backup}}
```

`RESTORE ... FROM '<file>';` streams the local archive to the cluster. A `DRY RUN` verifies and plans
it and changes nothing; the outcome's `restore` counts the domains, models and resource versions and
says whether a step failed. A backup or restore whose call ended before its outcome is recovered like
any command, by executing the same execution again. See [Backup And Restore](backup-and-restore.md)
for the statements.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_backup.py:restore}}
```

## Errors

`AuthenticationRevokedError` means the credential that opened the session was superseded or the account was disabled. Open a fresh session with the current password once the account is enabled before using it again. If a command or upload outcome was uncertain, retain its original execution reference or upload identity and recover it from the same account after signing in. The command dispositions `USER_NOT_FOUND`, `PASSWORD_TOO_SHORT`, `PASSWORD_TOO_LONG`, `USER_ACCESS_SELF_TARGET`, and `LAST_ENABLED_USER` describe definitive user-management refusals, while `UNCHANGED` reports a permitted access-status request that already matched the account's current status. `UserAccessStatus` reports `ENABLED` or `DISABLED`.

Every failure raises one subclass of `ClientError`, named after its `kind`, a `FailureKind`. Branch on
the class or the kind, never on the message, which is the whole chain of the failure's report (N-3).

```python
{{#include ../../tests/client_conformance/python/suite/boundary/test_enumerations.py:enumerations}}
```

| Class | Kind | What it means, and what to do |
| --- | --- | --- |
| `InvalidArgumentError` | `INVALID_ARGUMENT` | An argument cannot be used and nothing was sent. Fix the call. |
| `ConnectError` | `CONNECT` | The session could not be opened, or reached no server. Check the address, TLS and certificate authority; try again later. |
| `TransportError` | `TRANSPORT` | The session failed while the call used it. Execute the same execution again. |
| `UncertainOutcomeError` | `UNCERTAIN` | The outcome is not known. Execute the same execution again to learn it. |
| `RejectedError` | `REJECTED` | The server refused the call. An open's refusal is in `open_refusal`. |
| `DeadlineError` | `DEADLINE` | The call's deadline passed; admitted work is not rolled back. Execute the same execution again to learn the outcome. |
| `CancelledError` | `CANCELLED` | The call's token was triggered; admitted work is not rolled back. Execute the same execution again to learn the outcome. |
| `EventOverflowError` | `OVERFLOW` | The session's events overflowed what it buffers. Read events promptly. |
| `ProtocolError` | `PROTOCOL` | The server answered outside the session protocol. |
| `TypeMismatchError` | `TYPE` | A value was read as a type it does not have, or a field its object's kind does not carry. Check the kind first. |
| `ClosedError` | `CLOSED` | The session or the endpoint ended, or its `with` block released it. Open a new one. |
| `ConsumerInterruptedError` | `INTERRUPTED` | The consumer's session was lost: output may have been missed, and the consumer is restored. Keep reading. |
| `ReopenRequiredError` | `REOPEN_REQUIRED` | The endpoint changed and has to be opened again; `reopen` says why. |
| `FatalError` | `FATAL` | A defect in the Nervix client, never an outcome of the call. The session is poisoned: every call on it, and on what was opened on it, raises `FatalError`. Release what you hold, and stop the program (N-6). |

A `DELETE ... STATE` and an `UPDATE ... STATE` are the exceptions to executing again: they [keep no
outcome](#read-what-a-state-change-did) to learn.

`execution_reference` names the command an uncertain, cancelled or timed-out call concerns, and is
`None` otherwise; `open_refusal` is the `OpenRefusal` of a refused open, and `None` otherwise.

A fatal error is never expected. The package never ends the interpreter for one: another session
keeps working, and the program can clean up before it stops ([Fatal Client
Errors](./client-host-bindings.md#fatal-client-errors)).

## Threads, Cancellation And Deadlines

Call the package from any thread, and use one session from several threads at once (N-2). Every call
that waits releases the GIL until it returns, so other Python threads keep running, and the package
never calls Python from a thread of its own; its session runs on two threads of its own runtime.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_execute.py:threads}}
```

A `Cancel` token bounds the calls it is passed to. Trigger it from any thread to end every call
waiting on it with `CancelledError`, or create it with a `deadline` in seconds, after which it ends
them with `DeadlineError`. A deadline is at least one millisecond and at most one day, the
deadlines the Rust client accepts; any other raises `InvalidArgumentError`. Cancelling a wait never
rolls back admitted work.

```python
{{#include ../../tests/client_conformance/python/suite/boundary/test_cancellation.py:cancel_from_another_thread}}
```

```python
{{#include ../../tests/client_conformance/python/suite/boundary/test_cancellation.py:connect_deadline}}
```

A `Fields` list and a `BatchBuilder` are built by one thread at a time; every other object may be
used from several threads at once.

## Lifetimes And Memory

Python owns every object the package returns (N-1). An object releases its share of the session when
Python collects it, or when its `with` block ends: a session, a producer, a consumer and a delivery
are context managers, and every call on one after its block ends raises `ClosedError`. Leaving a
producer's or a consumer's block closes it without waiting for the server; call `close` to wait. An
exception raised inside a block is never suppressed.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_lifetimes.py:with_blocks}}
```

A producer, a consumer and a delivery keep their session running until they are released too, so a
session object can be collected while they work.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_lifetimes.py:outlives_session}}
```

A `memoryview` of an event's frame, a batch's stream or a delivery's stream borrows the bytes without
a copy and keeps the object alive, and its bytes valid, for as long as the view exists, a released
delivery's included.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_subscriptions.py:view_keeps_event}}
```

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_lifetimes.py:delivery_view}}
```

Releasing or collecting a delivery settles nothing: settle it before you let it go, and before you
release its consumer, whose attachment it settles on.

## Arrow Interop

A `Batch` exports itself through the Arrow PyCapsule interface, so pyarrow and polars read it without
a copy.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_arrow.py:to_arrow}}
```

`Producer.submit` also takes Arrow data that exports itself through the interface, such as a pyarrow
record batch or table, and `Batch.from_arrow` imports it for a schema. Arrow data must
have the producer's field names in order, exactly its types, `timestamp[ns, tz=+00:00]` for a
`DATETIME`, `duration[ns]` for a `DURATION`, `decimal128(p, s)` up to 38 digits and
`decimal256(p, s)` above for a `DECIMAL<p, s>`, holding no value with more digits than `p`, and no
null in a required field or a list element; anything else raises `InvalidArgumentError` before a
batch is sent (N-5).

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_arrow.py:from_arrow}}
```

polars holds strings, bytes and lists in Arrow types of its own, such as `string_view` and
`large_list`, and the producer takes no type but its own. Read a polars data frame with pyarrow
and cast it to the endpoint's schema before you submit it.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_arrow.py:from_polars}}
```

An event's `rows` returns its rows as one batch. Its export marks every sensitive field nullable and
reads a withheld value as a null, so read `states` to tell a withheld value from a null.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_arrow.py:event_rows}}
```

## What The Library Does Not Expose

The package exposes sessions, Plexus execution with resource uploads, completion, subscriptions,
domain clocks, server notices, client endpoints, typed state inspection, backup and restore. It
does not expose these parts of the Rust client:

- the typed transaction status, transaction attach and transaction inspection; `BEGIN`, `COMMIT` and
  `REVERT` still run through `execute`, and the session keeps its transaction across a reconnect;
- the typed domain list, structured choice lookups and the leadership view;
- uploads that report their progress or run under an upload identity you choose; `UPLOAD RESOURCE`
  runs through `execute` under the identity its `Execution` fixed;
- `DESCRIBE BACKUP`, which reads an archive without a server.

There is no asyncio interface: every call blocks its thread with the GIL released, so run a call on
another thread, for example with `asyncio.to_thread`, to wait for it from a coroutine.

## A Complete Application

A complete program opens one session, a consumer and a producer, publishes a batch, handles its
output, and takes the batch's outcome, closing each object when its block ends.

```python
{{#include ../../tests/client_conformance/python/suite/cluster/test_application.py:application}}
```

The [paced simulation driver](paced-simulation-drivers.md),
`examples/paced-simulation/python/paced_simulation.py`, is a longer application on the same package:
it follows a paced domain clock, paces its producer by the clock's projections, runs its consumers
beside the producer on one session, and reopens its endpoints when their contracts change.
