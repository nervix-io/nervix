# Ruby Client Library

*Plexus, the Nervix graph definition language.*

The `nervix-client` gem runs the [Rust Client Library](client-library.md) inside your CRuby
process. A Ruby program connects to Nervix, executes Plexus, reads subscriptions, domain clocks
and server notices, publishes through client ingestors, and consumes client emitters with the
Rust client's recovery. The
[Client Implementation Manual](client-implementation-manual.md#using-the-ruby-gem) states the host
rules R-1 to R-6.

Every example is included from `tests/client_conformance/ruby/suite`, a minitest suite over the
gem. Cluster examples use the real graph in `tests/features/runtime/client_suites.feature`.
`NX` is `Nervix::Client`; `cluster` supplies the listener URI, credentials, domain and fixture
certificate authority. Helpers such as `completed`, `producer`, `consumer` and `build` are defined
in the suite's `support.rb`; assertions show the values the example checks.

## Install

The gem is built from the Nervix repository today and is not published to a gem registry.
`just build-client-ruby` builds the native extension, packages it into
`target/client-conformance/nervix-client-*.gem`, and extracts it under
`target/client-conformance/ruby`. Install that archive with `gem install` in your application's
gem environment, then `require 'nervix_client'`.

CRuby **3.3 or newer** is required, with its matching development headers when building. The
native gem targets the building interpreter's ABI; use the same ABI when loading it. It has no
runtime gem dependencies. The suite loads the archive installed into a fresh `GEM_HOME` before
opening its first cluster session:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/support.rb:packaging}}
```

## Connect

`Session.connect` opens and maintains a session, following leader redirects and restoring its
subscriptions and endpoints after a lost connection. Credentials are optional only when the
listener permits anonymous access. For a TLS listener use `https://`, and pass its certificate
authority as PEM bytes. The client loads no system roots, so every TLS connection needs that
explicit authority.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:connect}}
```

`tls: NX::Tls::REQUIRED` refuses plaintext addresses, including seeds; `PREFERRED` follows the
address's scheme. A session initially opened over TLS never falls back to plaintext. `seeds`
supplies alternate server URIs. Timeouts are seconds: `connect_timeout` bounds one connection,
`request_timeout` one request, `retry_timeout` the call's retries and redirects, and
`backup_wait_timeout` the wait for an archive. The request and call timeouts count only time without
the answer or a server progress report, which restarts them, so a long-running statement such as a
waiting `STOP` is still answered. `keepalive_interval` and `keepalive_timeout`, also seconds (30 and
20 by default), make the session ping its node after that long without hearing from it while a call
is open, and treat the connection as lost when the ping goes unanswered within the timeout; the
session then reconnects and restores its subscriptions as after any other dropped connection.
`stream_window_bytes` and `connection_window_bytes` are integers: how many bytes of one call, and of
all calls on a connection together, the node may send before the session reads them (2 MiB and 5 MiB
by default). The other connection limits are integers too: `call_queue_capacity`, the calls that
queue while a connection is opened (1,024); `header_list_bytes`, the largest header list the session
accepts from the node on one call (16 KiB); `send_buffer_bytes`, the request bytes one call queues
before it waits for the node to read (1 MiB); `max_error_reset_streams`, the calls reset for the
node's protocol errors before the session ends the connection (1,024);
`remembered_reset_streams`, the cancelled calls remembered at once so that frames the node had
already sent for them are ignored (50); `data_frame_budget_permille`, the framing overhead of small
unread DATA frames a connection may hold, in thousandths of its connection window (500); and
`max_empty_data_frames`, the empty DATA frames beyond each call's allowance the node may send over a
connection's life (100). `reset_stream_duration` is how long each is remembered and
`connection_attempt_delay` how long an attempt to one address family of a node's host name runs
before the other family is tried too, in seconds (1 and 0.3 by default; the delay takes 0.01 through
2, as RFC 8305 bounds it). Optional connection keywords accept `nil`.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:seeds}}
```

Use the block form to release the session reference when the block returns or raises:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:session_block}}
```

## Execute Plexus

`prepare` fixes an execution identity before sending a statement. `execute` returns its `Outcome`,
including the disposition, message, diagnostics and execution reference. A server refusal is a
`FAILED` outcome; an interrupted host call raises a typed exception (R-4).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:execute}}
```

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:diagnostics}}
```

An exception does not roll back an admitted command. Keep its `Execution` and execute that same
object again to recover the outcome under the same identity. Preparing again would create another
command. A `DELETE ... STATE` or `UPDATE ... STATE` keeps no outcome, and executing it again changes
rows again: see [Read What A State Change Did](#read-what-a-state-change-did).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:recover}}
```

An outcome also carries the subscription and schema a command opened, its backup or restore
report, and a typed `upload_failure` for a refused `UPLOAD RESOURCE`. Attributes absent from that
outcome are `nil`.

`UPLOAD RESOURCE <name> VERSION '<directory>';` streams a local directory as a new version of a
resource the domain declares. The session serves it itself, under the upload identity its
`Execution` fixed, so executing the same execution again sends the same archive under the same
identity and completes without installing a second version. An upload the cluster refused is a
`FAILED` outcome whose `upload_failure` says why; it is `nil` for a completed upload and for every
other command. `NX::UploadFailure::IDENTITY_CONFLICT` means the identity already names another
archive: keep the original bytes to recover that upload, and prepare the statement again for a
different one.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:upload}}
```

### Inspect Entity Labels

`outcome.entity_labels` retains a typed, bounded metadata snapshot independently of the outcome.
The exact string map is available for either presentation format. `EntityLabelViewKind` separates
a committed revision from a staged transaction preview; the captured policy revision and limits
describe the acceptance policy used by the read. `domain` is `nil` for a cluster user.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/entity_labels_test.rb:entity_labels}}
```

### Inspect Cluster Nodes

`outcome.node_inspection` holds a `NodeInspection` for either presentation of `SHOW NODES`.
It returns `nil` when the outcome has no node inspection. The report outlives the outcome
and gives the ordered `names` and full `json` projection of membership, the verdict about a lost node,
committed records with the memories of each server, and how much memory each live node's graphs hold
and how much room is left, as the node read it when it was asked. [Node
Inspection](client-session-protocol.md#node-inspection) describes the projection.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/inspection_test.rb:node_inspection}}
```

### Inspect Cluster Users

`outcome.user_inspection` holds a `UserInspection` for `SHOW USERS`, `SHOW CURRENT USER`,
`DESCRIBE USER`, `SHOW CREATE USER`, and their typed refusals (`UserInspectionRefusal`). It returns
`nil` for unrelated commands. The object outlives the outcome and exposes `kind`, lossless `json`,
ordered directory `users` and `next_after`, distinct `current_user` vs inspected `name`, `status`,
exact `labels` with captured policy limits, password-redacted `declaration`, and refusal details.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/inspection_test.rb:user_inspection}}
```

### Read The Cluster Status

`outcome.cluster_status` holds a `ClusterStatus` after `SHOW CLUSTER STATUS`, and is `nil`
otherwise. It describes the `node` that answered and any scheduled stateful units that currently
have fewer assigned replicas than the cluster asks for. `loaded_revision` is `nil` while that node
has loaded no committed graph since it started and runs none. `refused` holds a `RefusedGraphs`
while a newer revision does not build on the node, with its `revision`, the `domain` and the
`reason`. `under_replicated_units` lists each `UnderReplicatedUnit` in domain, entity and unit
order, with its `domain`, `entity_kind`, `entity`, `unit_kind`, `unit_index`, `replicas` and
`requested_replicas`. `json` is one lossless document of the same facts. The status outlives the
outcome.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/inspection_test.rb:cluster_status}}
```

### Read Drop And Stop Reports

`outcome.drop_report` holds a `DropReport` after a `DROP`, or the `COMMIT` of a transaction, that
dropped entities that run on nodes, and is `nil` otherwise. Each `DroppedEntity` has its kind as
Plexus names it, its name and a `discarded` hash from a `DiscardedWorkKind` constant to the count the
nodes discarded, which is empty when nothing was. `unreported` names the nodes whose discards are not
known. The report outlives the outcome.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:drop_report}}
```

`outcome.stop_report` holds a `StopReport` after a `STOP` whose stop ended, and is `nil` otherwise.
`ending` is a `StopEnding` constant, and `enforcing_request` is the execution reference of the
operator's request that enforced the stop. Each `StopNode` has its `cuts`, or `nil` when the node did
not report; each `StopCut` names the entity, a `StopCutKind`, a `StopCutReason` and a count. A node
has at most one cut of an entity for each kind, and the counts of the kinds that name a state of motion
overlap, so they do not add up to a number of records ([Drop And Stop
Reports](client-session-protocol.md#drop-and-stop-reports)).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:stop_report}}
```

### Read What A State Change Did

`outcome.state_change` holds a `StateChangeReport` after a `DELETE ... STATE <table>` or `UPDATE ...
STATE <table>` that began, also when it was cancelled or failed on part of the table, and is `nil`
otherwise. The disposition is `COMPLETED` only when every partition was changed as asked; otherwise it
is `FAILED`, and what the report counts as changed stays changed. Its `operation` says which of the two
statements it was. Each `PartitionStateChange` has its `partition`, or `nil` for
a graph node that runs as one unit, how many branches the statement examined and changed, how many
rows it changed, how many it left alone because a message that brought them is still in flight, and
its `outcome` with the `cancellation` or the `failure` behind it. `failed_branches` names at most a
hundred branches by fingerprint, each with a `StateChangeFailure` constant, and
`failed_branches_not_shown` counts the others ([Changing State](state-inspection.md#changing-state)).
The report outlives the outcome.

A token, a deadline or a Ruby interrupt ends only your wait. The statement goes on, and the session's
next command waits behind it, until it is done, its `CANCEL AFTER` passes or the session is closed. A
statement that meets a stopped domain or a partition whose node is gone waits for it, so write a
`CANCEL AFTER <duration>` where that must end.

The cluster keeps no outcome of it, so executing the same `Execution` again runs the statement again
on the rows that match then. After a `DELETE`, a `SHOW` with the same condition lists what is left.
After an `UPDATE`, a `SHOW` of the table lists the values its rows have. Look there before you execute
an `UPDATE` again: a second `SET quota = state.quota + 1` raises a quota twice. For the same reason the
gem never sends one again by itself, and an `UPDATE` whose session was lost raises
`UncertainOutcomeError`.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:state_change}}
```

### Read Sync Reports

`outcome.sync_report` holds a `SyncReport` after a `SYNC` that began, whether its outcome completed
or failed, and is `nil` otherwise. `level` is a `SyncLevel` constant, and `level_replicas` the
number of replicas of a level that names one. Each `PartitionSync` in `partitions` has its entity's
kind as Plexus names it, its name, its unit as an `InspectionUnitKind` constant with an index, the
`owner` that ran it, or `nil` while no server did, how many replicas `confirmed` it and how many the
level `asked` for, and its `outcome`. An ingestor that runs on every server has one partition for
each of them. `unsaved` lists, as `UnsavedStates`, the graph nodes that keep a state with no saved
form, which no `SYNC` covers. The report outlives the outcome.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:sync_report}}
```

A `SYNC` that was called off, or that a partition can no longer fulfil, is a `FAILED` outcome whose
report says how far each partition came. `ending` is a `SyncEnding` constant that says what ended
it, and `cancel_after_nanos` is its own `CANCEL AFTER` when that did. A `CANCELLED` partition has a
`SyncWait` in `waiting_for`: its `kind` says what the partition still waited for, with the `states`
its server had yet to save, the number of servers `assigned` to keep a copy, or the `nodes` that had
not confirmed theirs. The ones its kind does not name are `nil`. A `FAILED` partition has a
`SyncFailure` constant in `failure`. [Sync Reports](client-session-protocol.md#sync-reports)
describes every ending and every wait.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:sync_report_cancelled}}
```

### Read Memory Warnings

`outcome.memory_warnings` holds a `MemoryWarnings` after a change that Nervix made although the memory
it is planned to need does not fit, or cannot be told yet, and is `nil` otherwise. The disposition is
`COMPLETED` in both cases, so a program that ignores the warnings loses nothing but the advice
([When Nervix Warns](memory-planning.md#when-nervix-warns)).

Each `ServerShortfall` names a `server`, its `room`, what the change is `planned` to add to it and what
it is `short_by`. Its `nodes` are the graph nodes the change adds there: each `NodeShortfall` has the
`entity_kind` as Plexus names it, the `entity`, the `units` the server gets, what they are `planned` to
hold together, a `PlanBasis` constant as the `basis` of that figure, and `elsewhere`, another server
that has the room, or `nil`. A `PlannedMemory` counts `bytes`; with `at_least` true, something it counts
has no size limit and the figure is a lower bound. A `MemoryRoom` says what `bound` the room, a
`MemoryRoomBound` constant, with the `control_group` when it was one, and is not `complete` when the
server could not read a figure its room depends on.

`awaiting` lists the graph nodes whose input has not reported how many partitions it has, with what is
planned for all of them together. `crowded` lists each `CrowdedParametrizer` whose input has more
`partitions` than its `max_branches`. The object outlives the outcome.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:memory_warnings}}
```

### Read A Domain's Memory

`outcome.domain_memory` holds a `DomainMemory` after `DESCRIBE DOMAIN`: what the domain's graph asks for,
what limits it and what it holds now, on every server at once ([Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds)). It is `nil` for every other statement, and when the
plan could not be calculated, which the message then says.

A measured figure is a `MeasuredMemory`: its `bytes`, and `at_least` when something it stands for was not
measured. `nil` and `0` are different answers. A buffer whose `held_bytes` is `nil` was not measured,
and one with `0` was measured and is empty.

`graph_nodes` lists every graph node that has a plan or holds something. Each `GraphNodeMemory` has its
`entity_kind` as Plexus names it, its `entity`, its `plan` and its `totals`, one `MemoryTotal` for each
`PhysicalMemoryClass`. A `GraphNodePlan` has the `request_bytes` of one running copy, or `nil` where the
statement writes no `MEMORY REQUEST`, what is `planned` for all copies with the `basis` of that figure,
and the `maximum` they can hold. `servers` shows the same graph node on each server: what is `planned`
there, or `nil` where nothing is, as on a server that keeps a replica, and its `holdings`, which are
`nil` when the server gave no answer.

One `GraphNodeHoldings` is what the graph node holds in one memory of the server. `own_bytes` are its
alone. `shared_bytes` are data it keeps by reference, which other graph nodes can keep too. Each
`LimitedUse` in `limits` has the `limit_bytes` of one running copy beside the `copies` that run, the
`used_bytes` of all of them and the `fullest_bytes` of the fullest one. Each `ConnectorBuffer` in
`buffers` has its `held_bytes`, or says in `bounded_by` what bounds it where nobody measures it.
Read `accounting` for the measurement state and `declared_bound` for the bound in words. `owner`
names the physical owner and `owner_count` is `nil` when the count is unavailable. `shared_client`
identifies a common database pool. Each entry in `limits` has an `amount`, `unit` and `scope`.

`servers` lists each server with a `reading`, or with the reason it is `unavailable`. A `ServerReading`
has the `held_bytes` of all domains, the `data_limit_bytes`, the `room` that is left and, in `memories`,
what this domain holds in each memory of the server. Data that several graph nodes keep counts for each
of them and once for the server, so a server can hold less than its graph nodes add up to. `totals` adds
the servers up. `branches` has the live branches of each parametrizer beside its `max_branches`, and the
partitions nobody `counted`, and `crowded` is the list the memory warnings have. The object outlives the
outcome.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/command_reports_test.rb:domain_memory}}
```

### Inspect Materialized State

`outcome.state_inspection` returns an independently retained `Inspection`, or `nil` when the
command returned no inspection. Check `rejection` against `InspectionRejection` (and optional
`rejection_detail`, which lists offered tables on `UNKNOWN_TABLE` or columns on `UNKNOWN_COLUMN`)
before reading result fields. A refusal has `table == nil`, `counts == nil`, and no units. `json`
preserves the complete typed envelope.

`SHOW ... STATE <table> [WHERE <condition>]` for materialized relays, deduplicators, reorderers,
correlators, window processors and inferencers returns an `InspectionTable` in `inspection.table`
(`name`, `rows`, `columns` with `InspectionColumnScope` / `name` / `display_name`, flat `schema`,
`frames`, and optional `continuation`). Unfiltered totals and resident memory stay in `DESCRIBE`.

`DESCRIBE LICENSE;` and `SHOW OPERATIONS;` use the unit/section page view (`counts`, `units`,
`sections`) on the same envelope. For `DESCRIBE LICENSE;`, `entity_kind` is `'LICENSE'`, while
`domain` and `entity_name` are `nil`. Its unit's `summary`, `capabilities` and `transitions`
sections describe the answering node's committed policy; `SHOW OPERATIONS;` uses `entity_kind`
`'OPERATIONS'` with `operations` and `waits` sections.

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
for WASM), and go on until it is `nil`: a reply can hold few rows, or none, and still carry one. A
change of the state does not end a read; `STALE_CONTINUATION` requires a new one.

Each `InspectionFrame` retains one verified Row frame and schema. Its `frame` is a read-only `IO::Buffer`. It and its derived slices keep the native frame alive after parent objects are closed or collected.
These are exact session Row/Cell bytes, including types, nulls and redaction; they are not Arrow IPC.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/inspection_test.rb:inspection}}
```

A reorderer's `pending` table ends with the key each held row is ordered by, in columns of scope
`InspectionColumnScope::ORDERING_KEY`. Their `display_name` is `ordering_key.<field>`, and each
keeps its key schema's field name even when the held row has a field of the same name, which stays
`state.<field>`. A `WHERE` condition reads them the same way. See
[Inspect Held Rows](processors.md#inspect-held-rows).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/inspection_test.rb:ordering_key}}
```

A correlator's `left` and `right` tables end with the key each waiting record waits under, in
columns of scope `InspectionColumnScope::CORRELATION_KEY`. Their `display_name` is `correlation_key.<field>`, kept apart
from the record's own `state.<field>` columns in the same way, and a `WHERE` condition reads them
the same way. See [Inspect Pending Records](processors.md#inspect-pending-records).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/inspection_test.rb:correlation_key}}
```


## Complete A Statement

`suggest` takes statement text, a cursor measured in **UTF-8 bytes**, a page size and an optional
continuation. Check the page's status, then replace the suggestion's byte span with its replacement.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:completion}}
```

Follow `continuation` until it is `nil`:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:completion_pages}}
```

## Subscribe And Read Rows

Execute `CREATE SUBSCRIPTION` to open a relay subscription. Its outcome holds a `Subscription`
and a schema describing the rows and branch key.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:subscribe}}
```

`next_event` reads the next event of any subscription the session holds. Branch on its `kind`. For
`ROWS`, columns contain Ruby integers, floats, booleans, strings and binary strings. A `DATETIME` is
an integer of nanoseconds since the Unix epoch, and a `DURATION` an integer of signed nanoseconds. A
`DECIMAL` is a `BigDecimal` holding exactly its number; its field's `Level` names its `precision`
and `scale`, and `fixed` copies its unscaled integers, 16 bytes each up to 38 digits and 32 above.
Null is `nil`; a withheld sensitive value is `NX::REDACTED`. `states` distinguishes them. The branch
key has its own `Part`.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:rows}}
```

Bulk reads return native-order fixed bytes, or offsets and variable data. `frame` borrows the
verified frame as a read-only `IO::Buffer`; `get_string` makes a binary copy (R-3).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:row_buffers}}
```

`INTERRUPTED` reports a lost session. Restoration opens a new generation without your resubmitting
the statement. `RESTORATION_FAILED` reports a temporary refusal with its typed cause, message and
`RestorationWait`: `ANNOUNCEMENT`, `TRANSACTION_END`, `REQUEST_ANSWERED` or a declared `RETRY`, the
only wait whose `retry_after_nanos` is not `nil`. Keep the subscription while the client retries.
This example's transport relay and scenario action inject a refusal nothing announces before the
included recovery checks:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:subscription_restoration}}
```

`ENDED` is permanent for that generation, for example after the relay is removed. Read attributes
only for the variant that carries them; inappropriate reads raise `TypeMismatchError`.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:subscription_ended}}
```

`DELIVERY_LOST`, `ROWS_SKIPPED` and `CONSUMER_OVERFLOW` report gaps with their row counts.
Execute `DELETE SUBSCRIPTION` to release its name:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:delete_subscription}}
```

## Follow A Domain Clock

Execute `ATTACH DOMAIN CLOCK` in the domain to follow it. `domain_clock(domain)` immediately reads
its current snapshot, including the paced mapping before its first tick.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/clocks_test.rb:clock_attach}}
```

Use the snapshot's projections instead of reconstructing logical time from wall time:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/clocks_test.rb:clock_project}}
```

`next_clock_event` waits for a state, tick, interruption, end or restoration failure. A tick belongs
to the generation and paced mapping it names:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/clocks_test.rb:clock_tick}}
```

A session gap reports `INTERRUPTED`. If the next session temporarily refuses the attachment,
`RESTORATION_FAILED` carries a `RestorationFailure` with its typed cause, message and wait; a
transaction's refusal waits for `TRANSACTION_END` and has no retry length; a session that holds no
transaction sends it again at once. The library keeps the attachment desired and attaches it again
once the wait ends, until a `STATE` reports its restoration. The suite provokes an `IN_TRANSACTION`
refusal of a session that holds no transaction before these checks:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/clocks_test.rb:clock_restoration_failed}}
```

`STOP` and `START` establish a new mapping. `DETACH DOMAIN CLOCK` ends the attachment. Snapshots
already returned remain usable after the session closes.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/clocks_test.rb:clock_generations}}
```

## Read Server Notices

A server notice tells you about something in the cluster that belongs to no request of yours: a
node joining or leaving, a leadership change, a new cluster-parameter revision, a failure the
runtime or the control plane recovered from, or a licensing observation. `next_notice` blocks until
the session's next notice arrives, with the GVL released, and takes the `cancel:` keyword and its
token's deadline like every other wait.

Each `Notice` has a `level` (`NoticeLevel::INFO`, `WARNING` or `ERROR`), a `kind` and its display
text in `message`. The kind says what the notice reports: `NoticeKind::MEMBERSHIP`, `LEADERSHIP`,
`CLUSTER_PARAMETERS`, `RUNTIME`, `CONTROL_PLANE` or `LICENSING`. Route a notice by its `kind`,
never by its text, which is written for people and can change.

A `RUNTIME` notice that reports an error of a graph node, which a `LOG` of a route's or a node's
own error arms, a row none of them handled or a node's batch failure reported on any node, names
that error in typed fields: `error_class` is the lower-case name of
one of the eleven [error classes](errors-and-diagnostics.md#the-message-error-record), such as
`'evaluation'` or `'refused'`, `error_node_kind` the kind of the node that produced it, such as
`'junction'` or `'emitter'`, and `error_node` that node's name. They are the values an error route
reads as `error.class`, `error.node_kind` and `error.node`. All three are `nil` on every other
notice, including a runtime notice about a connector failure. Here a junction's route divides by
zero and writes no error arm. The submission's result records that row as `REJECTED`. Every session
on every node also receives the error as a notice.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/notices_test.rb:runtime_notice}}
```

Notices belong to the session that delivered them. A notice reaches the sessions open when it is
published, and a session's unread notices are dropped when it ends; the stream continues with the
notices of the next session the gem opens. Reading notices never opens a session itself, so after
a lost session `next_notice` waits for the next session the gem opens, for example for your next
command. Each notice is returned to one call, so let one thread read them. Read them promptly: the
gem holds at most 128 unread notices and 1 MiB of them. A notice that does not fit
drops the ones held, the next `next_notice` raises `EventOverflowError`, and the call after it
returns the notices that arrived after that gap. `ClosedError` means the session ended and the gem
knows no server to open another on. A notice acknowledges no command: what became of a command is
the `Outcome` that `execute` returns.

A reader thread ends when its token is triggered:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/notices_test.rb:notice_thread}}
```

## Publish Through A Client Ingestor

Build a `Fields` draft with complete types, list levels, fixed lengths, nullability and sensitivity.
An endpoint open takes an immutable snapshot before waiting, so later edits cannot change that open
(R-2).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/boundary/columns_test.rb:fields}}
```

A `DECIMAL` field names its digits: `add_decimal` adds one, and `element_decimal` adds one as the
element of a list. Digits no decimal declares, more than 76 or a scale above the precision, raise
`InvalidArgumentError`, and so does a bare `NX::FieldType::DECIMAL` level, which names none.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/boundary/columns_test.rb:decimal_fields}}
```

`open_ingestor` validates those fields against the endpoint and requests bounded batch and byte
credit. A producer exposes its schema, generation, contract, grant, policy, state and reopen reason.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:open_producer}}
```

An open refusal is a `RejectedError` with a typed `open_refusal` (R-4).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:open_refusal}}
```

`BatchBuilder` copies every input and validates the complete batch at `finish`. Supply presence
states, offsets and fixed or variable data for each type level; integer widths and floating-point
bits are preserved. A `DURATION` field is `NX::FieldType::DURATION`, and `fixed` takes its signed
nanoseconds packed with `q*`. A `DECIMAL` column takes each value's unscaled integer, the number
times ten to its scale, as 16 bytes up to 38 digits and 32 above in native byte order, and `finish`
refuses a value with more digits than its field holds before anything is sent.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/boundary/columns_test.rb:build_batch}}
```

`submit` returns a submission identity. `pending` reports retained submissions, and `rejoin` waits
for and takes their outcome. A batch beyond the grant waits for credit, so supply a deadline.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:submit}}
```

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:rejoin}}
```

An outcome with result `ROW_OUTCOMES` gives the submitted `row_count` and the `incomplete` rows.
Each entry carries a zero-based row index, a typed result (`ACK_TIMED_OUT`, `REJECTED`,
`INTERRUPTED`, `THROTTLED`, or `NOT_TAKEN`), a message, and `retry_after_nanos` (an integer for
`THROTTLED`, `nil` otherwise). Under `RATE LIMIT … PAUSE`, the producer keeps `NOT_TAKEN` rows and
resends them ahead of later batches once admission opens, exposing `NOT_TAKEN` if the producer ends
first. Rows absent from the list completed. An interrupted row may have effects, so use the row
results when deciding what to submit again.

`release` gives up interest in a submission, returning an outcome only if it is already known.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:release}}
```

After session loss an admitted submission may be `OUTCOME_UNKNOWN`. The client restores the
producer but never resends that batch; decide your recovery using its typed uncertainty. A batch the
client had not sent when the session ended stays with its producer. The client reopens the session
for it without another call and sends it there.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:outcome_unknown}}
```

Changing an endpoint's contract requires a new open. Inspect `reopen` before replacing the handle:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:reopen}}
```

## Consume A Client Emitter

`subscribe_emitter` opens a consumer with expected output fields and bounded credit. Its `next`
waits for a delivery, which carries the stable output identity, the current settlement reference,
relay, branch fingerprint, row count, execution time, decoded batch and Arrow IPC.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:consume}}
```

Settle every delivery. `ack` confirms it, `retry` requests another attempt after the emitter's
backoff, and `reject` offers its rows to the emitter's error arms. A retry preserves identity but
changes reference; make application effects idempotent by identity.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:retry}}
```

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:reject}}
```

Session loss interrupts a consumer once, invalidates earlier delivery references and restores the
open consumer. Continue reading; settle the new attempt, not a reference from the lost session.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:consumer_interrupted}}
```

## Back Up And Restore

Execute `BACKUP DOMAIN` to download an archive to a local file. A completed outcome carries its
exact byte count and 32-byte BLAKE3 digest, checked while the client received it.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:backup}}
```

`RESTORE` uploads the local archive. `DRY RUN` verifies and plans without changing the cluster.
Its report counts domains, models and resource versions and identifies failed steps. Recover a
cancelled backup or restore with the same `Execution`; see [Backup And Restore](backup-and-restore.md).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:restore}}
```

## Errors

`AuthenticationRevokedError` means the credential that opened the session was superseded or the account was disabled. Open a fresh session with the current password once the account is enabled before using it again. If a command or upload outcome was uncertain, retain its original execution reference or upload identity and recover it from the same account after signing in. The command dispositions `USER_NOT_FOUND`, `PASSWORD_TOO_SHORT`, `PASSWORD_TOO_LONG`, `USER_ACCESS_SELF_TARGET`, and `LAST_ENABLED_USER` describe definitive user-management refusals, while `UNCHANGED` reports a permitted access-status request that already matched the account's current status. `UserAccessStatus` reports `ENABLED` or `DISABLED`.

All host failures inherit `ClientError`. Branch on their subclass or `kind`, never the display
message. `execution_reference` identifies a command interrupted before its outcome was learned;
`open_refusal` identifies an endpoint refusal. Other calls leave these attributes `nil` (R-4).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/boundary/connection_test.rb:typed_error}}
```

| Class | Meaning and response |
| --- | --- |
| `InvalidArgumentError` | Fix the argument; the invalid call sent nothing. |
| `ConnectError` | Check the listener, credentials, TLS, CA and seeds. |
| `TransportError`, `UncertainOutcomeError` | Recover an admitted command with its original execution. |
| `RejectedError` | Inspect the typed refusal when opening an endpoint. |
| `CancelledError`, `DeadlineError` | The host wait ended; admitted work may still complete. |
| `EventOverflowError` | Read events and notices promptly; the session's buffer for them overflowed. |
| `ProtocolError` | The server answered outside the session protocol. |
| `TypeMismatchError` | Check the object's variant or column type before reading. |
| `ClosedError` | Open a new session or endpoint. |
| `ConsumerInterruptedError` | Continue reading the restored consumer; earlier references expired. |
| `ReopenRequiredError` | Inspect `reopen` and open the endpoint under its current contract. |
| `FatalError` | A defect in the Nervix client poisoned the session: every call on it, and on what was opened on it, raises `FatalError`. Release what you hold, and stop the process. |

A fatal error is never expected. The gem never ends the interpreter for one: another session keeps
working, and the program can clean up before it stops ([Fatal Client
Errors](./client-host-bindings.md#fatal-client-errors)).

Enum constants are ordinary integer values. Immutable grants and policies compare and hash by
value and have an `inspect` that names their fields:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:value_objects}}
```

## Threads, Cancellation And Deadlines

Calls that wait release the GVL. Several Ruby threads can use one session, and another thread can
trigger a `Cancel`; library workers never call Ruby (R-2, R-5).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/commands_test.rb:threads}}
```

`Cancel.new(deadline: seconds)` bounds a call, with a deadline of at least one millisecond and at
most one day, the deadlines the Rust client accepts; any other raises `InvalidArgumentError`.
`trigger` cancels calls sharing the token. A Ruby
thread interrupt ends only that call, without triggering its sibling calls' token. Cancellation
ends a wait and never rolls back admitted work.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/boundary/connection_test.rb:cancel_thread}}
```

## Lifetimes And Memory

The collector releases native ownership once, without waiting. Keep normal Ruby references to
objects in use (R-1). `Session#close` releases its reference; admitted calls, endpoints and
deliveries retain the runtime they need even after that Ruby session object is collected.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/lifetimes_test.rb:session_lifetime}}
```

The session and endpoint block forms return the block's value and close on normal return or
exception. Endpoint closure waits for the server under the open's token and deadline (R-5).
Explicit `ensure` with fresh close tokens is useful when the body has its own shorter deadline.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:endpoint_block}}
```

Frame and IPC buffers, including derived slices, keep their native owner alive through collection.
They are read-only. Use `get_string` when an independent binary copy is preferable (R-3).

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/subscriptions_test.rb:event_lifetime}}
```

Collection of a delivery acknowledges nothing. Settle it before releasing it; retain its consumer
while you are processing its output.

## Arrow Interop

The gem exchanges canonical Arrow IPC streams as binary strings or `IO::Buffer`. Decode one with
`Batch.decode(schema, ipc, rows)`; read typed arrays with `column` or bulk levels with `states`,
`offsets`, `fixed` and `varlen`. It has no Ruby Arrow gem dependency or Arrow C Data adapter.

```ruby
{{#include ../../tests/client_conformance/ruby/suite/boundary/columns_test.rb:ipc}}
```

`submit_ipc` sends a stream for the server to validate against the producer schema:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/endpoints_test.rb:submit_ipc}}
```

## What The Library Does Not Expose

The gem exposes sessions, Plexus execution and resource uploads, completion, subscriptions, clocks,
server notices, client endpoints, typed state inspection, backup and restore. It does not expose
typed transaction inspection, the typed domain list, structured choice lookups, the leadership
view, custom upload identities or upload progress, or offline `DESCRIBE BACKUP`. Transaction
statements still run through `execute`.

There is no asynchronous Ruby API: a waiting call blocks its calling thread with the GVL released.
Use Ruby threads to run calls concurrently. The gem targets CRuby's native extension ABI.

## A Complete Application

Open one session and both endpoints, publish a batch, settle its output, and take the submission
outcome. `ensure` releases each handle even when processing raises:

```ruby
{{#include ../../tests/client_conformance/ruby/suite/cluster/lifetimes_test.rb:application}}
```
