# C And C++ Client Library

*Plexus, the Nervix graph definition language.*

The Nervix C ABI runs the [Rust Client Library](client-library.md) in your process. C and C++
programs use the same session, execution recovery, subscriptions, clocks, server notices and client
endpoints as other Nervix clients. Include `nervix_client.h` and link the shared binding. The
[Client Implementation Manual](client-implementation-manual.md#using-the-c-abi) gives
the normative B-1 to B-18 host rules.

Every example below comes from the C11 or C++17 application suite under
`tests/client_conformance/{c,cpp}/suite`. The common cases compile and execute in both languages;
C++ also tests typed `std::unique_ptr` owners. `suite_check` checks and releases a returned error,
`HOLD` registers an owned reference, and `suite_drop` releases it. Their implementations and setup
are part of the executable suite. Replace these helpers with your application's error and ownership
handling when using an excerpt.

## Install

Build from the Nervix repository today. `just build-client-c-suites` runs
`cargo build --package nervix-client-ffi` through the repository's build configuration and compiles
the example programs. The public header is `crates/client-ffi/include/nervix_client.h`; the native
library is `target/debug/libnervix_client_ffi.so` on Linux, or the platform's shared-library form.
Your compiler needs the header's directory on its include path and the library's directory on its
link and runtime loader paths, with `nervix_client_ffi` as the library name.

The supported example floors are C11 and C++17. The host programs use POSIX threads for their
threaded examples. The recipe builds ordinary programs and programs with AddressSanitizer and
UndefinedBehaviorSanitizer; `just test-client-c-api` and `just test-client-cpp-api` run both boundary
tiers. These development checks require a compiler with both sanitizers. The header itself has no
Arrow, Tokio or C++ dependency.

## Connect

Create options, copy in credentials and a PEM certificate authority, then connect to a session URI
and domain. HTTPS uses TLS; `NX_TLS_REQUIRED` rejects a plaintext address, while
`NX_TLS_PREFERRED` follows the address's scheme. A session first opened over HTTPS keeps that
requirement for every seed and redirect. Credentials and certificate bytes are copied; keep the
options unmodified during the connect call and release them once it returns (B-4).

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:connect_options}}
```

The first four timeout selectors bound one connection, one request, the whole retrying call, and
waiting for a backup archive. The request and call timeouts count only time without the answer or a
server progress report, which restarts them, so a long-running statement such as a waiting `STOP` is
still answered. `NX_TIMEOUT_KEEPALIVE_INTERVAL` and `NX_TIMEOUT_KEEPALIVE_TIMEOUT` (30 and 20
seconds by default) make the session ping its node after that long without hearing from it while a
call is open, and treat the connection as lost when the ping goes unanswered within the timeout; the
session then reconnects and restores its subscriptions as after any other dropped connection.
`NX_TIMEOUT_RESET_STREAM_DURATION` (1 second by default) is how long the session remembers a call it
cancelled, so that frames the node had already sent for it are ignored, and
`NX_TIMEOUT_CONNECTION_ATTEMPT_DELAY` (300 milliseconds) how long an attempt to one address family of
a node's host name runs before the other family is tried too. Every timeout value is milliseconds,
validated from 1 ms through 24 hours, except the connection attempt delay, which RFC 8305 bounds to
10 ms through 2 seconds. `nx_connect_options_window` sets how many bytes of one call
(`NX_WINDOW_STREAM`, 2 MiB by default, 1 byte through 2,147,483,647) and of all calls on a
connection together (`NX_WINDOW_CONNECTION`, 5 MiB by default, 65,535 through 2,147,483,647) the
node may send before the session reads them. `nx_connect_options_limit` sets the connection's other
limits: the calls that queue while a connection is opened (`NX_LIMIT_CALL_QUEUE_CAPACITY`, 1,024),
the largest header list the session accepts from the node on one call
(`NX_LIMIT_HEADER_LIST_BYTES`, 16 KiB), the request bytes one call queues before it waits for the
node to read (`NX_LIMIT_SEND_BUFFER_BYTES`, 1 MiB), the calls reset for the node's protocol errors
before the session ends the connection (`NX_LIMIT_MAX_ERROR_RESET_STREAMS`, 1,024), the
cancelled calls remembered at once (`NX_LIMIT_REMEMBERED_RESET_STREAMS`, 50), the framing overhead
of small unread DATA frames a connection may hold, in thousandths of its connection window
(`NX_LIMIT_DATA_FRAME_BUDGET_PERMILLE`, 500), and the empty DATA frames beyond each call's
allowance the node may send over a connection's life (`NX_LIMIT_MAX_EMPTY_DATA_FRAMES`, 100). Zero,
and a byte bound, count or share above `UINT32_MAX`, are refused at once. Add further session URLs
with `nx_connect_options_add_seed`. The suite supplies its fixture credentials, certificate path and
server URLs through environment variables.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:connect}}
```

C++ transfers the returned handle into its typed owner; the aliases are shown in
[Lifetimes And Memory](#lifetimes-and-memory).

```cpp
{{#include ../../tests/client_conformance/cpp/suite/main.cpp:cpp_connect}}
```

## Execute Plexus

Prepare a durable logical command once. If a wait ends as cancelled, expired or uncertain, retain
that `nx_execution` and execute it again to learn the command's outcome (B-1). A new execution is a
new logical command. A `DELETE ... STATE` or `UPDATE ... STATE` keeps no outcome, and executing it
again changes rows again: see [Read What A State Change Did](#read-what-a-state-change-did). Inspect
`nx_outcome_disposition` as well as the call's error: a successful call can return a failed command
with diagnostics.
Execution references are borrowed UTF-8 bytes.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:execute}}
```

Cancellation ends a wait; it does not roll back a transaction the server already admitted. The
suite holds an admitted commit behind an unsettled delivery, cancels its wait, then recovers it
through the same execution and checks the resulting configuration.

`UPLOAD RESOURCE <name> VERSION '<directory>';` streams a local directory as a new version of a
resource the domain declares. The session serves it itself, under the upload identity its
`nx_execution` fixed, so executing the same execution again sends the same archive under the same
identity and completes without installing a second version. For an upload the cluster refused,
whose disposition is failed, `nx_outcome_upload_failure` returns true and writes the typed
`nx_upload_failure`; it returns false for a completed upload and for every other command.
`NX_UPLOAD_IDENTITY_CONFLICT` means the identity already names another archive: keep the original
bytes to recover that upload, and prepare the statement again for a different one.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:upload}}
```

### Inspect Entity Labels

`nx_outcome_entity_labels` returns an independently owned `nx_entity_labels` after `SHOW LABELS`.
Release it with `nx_entity_labels_free`. `nx_entity_labels_domain` returns false for a cluster user. The map's indexed key/value accessors borrow exact UTF-8
bytes with explicit lengths, including empty values and embedded NUL bytes. The view discriminant
separates committed revision from staged transaction preview. Policy revision and limits are
captured with the same read. C++ uses the same handle with its usual RAII owner.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:entity_labels}}
```

### Inspect Cluster Nodes

`nx_outcome_node_inspection` retains the typed result of `SHOW NODES` for either presentation
format. The count and indexed name accessors read the ordered matches. The JSON accessor exposes
the membership flags, the verdict about a lost node, the committed records with the memories of each
server, and how much memory each live node's graphs hold and how much room is left, as the node read
it when it was asked. [Node Inspection](client-session-protocol.md#node-inspection) describes the
projection. The accessors borrow UTF-8 bytes for the lifetime of the node inspection handle. Release
it with `nx_node_inspection_free`. C++ can own the same handle with a typed deleter.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:node_inspection}}
```

### Inspect Cluster Users

`nx_outcome_user_inspection` retains an `nx_user_inspection` for `SHOW USERS`, `SHOW CURRENT USER`,
`DESCRIBE USER`, `SHOW CREATE USER`, and their typed refusals (`InvalidLimit`, `UserNotFound`,
`ReplyTooLarge`). Release it with `nx_user_inspection_free`. Every text and JSON accessor borrows
UTF-8 bytes from the handle, keeping `nx_user_inspection_current_user` distinct from an inspected
target's `nx_user_inspection_name` and exposing exact labels and the redacted creation declaration.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:user_inspection}}
```

### Read The Cluster Status

`nx_outcome_cluster_status` retains an `nx_cluster_status` after `SHOW CLUSTER STATUS`; every other
outcome fails with `NX_ERROR_INVALID_ARGUMENT`. It describes the node that answered and any
scheduled stateful units that currently have fewer assigned replicas than the cluster asks for.
`nx_cluster_status_loaded_revision` returns false while that node has loaded no committed graph
since it started and runs none. `nx_cluster_status_refused_graphs` returns true while a newer
revision does not build on it, and gives that revision, the domain and the reason.
`nx_cluster_status_under_replicated_unit_count` and `nx_cluster_status_under_replicated_unit` read
each under-replicated unit's domain, entity kind as Plexus names it, entity name, `nx_unit_kind`,
optional unit index, assigned replica count and requested replica count in canonical order. Names
and JSON borrow the status, which outlives the outcome and is released with
`nx_cluster_status_free`.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:cluster_status}}
```

### Read Drop And Stop Reports

`nx_outcome_drop_report` retains an `nx_drop_report` after a `DROP`, or the `COMMIT` of a transaction,
that dropped entities that run on nodes; every other outcome fails with
`NX_ERROR_INVALID_ARGUMENT`. The indexed accessors read each dropped entity's kind as Plexus names it,
its name and each `nx_discarded_work_kind` it discarded with a count, none when nothing was
discarded, and the nodes whose discards are not known. An index outside its list returns false. The
names borrow the report, which outlives the outcome and is released with `nx_drop_report_free`.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:drop_report}}
```

`nx_outcome_stop_report` retains an `nx_stop_report` after a `STOP` whose stop ended.
`nx_stop_report_ending` says how it ended, and `nx_stop_report_enforcing_request` returns true with
the execution reference of the operator's request that enforced it. `nx_stop_report_node` says
whether a node reported and how many cuts it has; `nx_stop_report_cut` reads the entity, an
`nx_stop_cut_kind`, an `nx_stop_cut_reason` and a count. A node has at most one cut of an entity for
each kind. The kinds that name a state of motion, such as a publish on the wire, count their own
state and overlap, so their counts do not add up to a number of records ([Drop And Stop
Reports](client-session-protocol.md#drop-and-stop-reports)). Release it with `nx_stop_report_free`.
C++ can own both handles with a typed deleter.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:stop_report}}
```

### Read What A State Change Did

`nx_outcome_state_change` retains an `nx_state_change_report` after a `DELETE ... STATE <table>` or
`UPDATE ... STATE <table>` that began, also when it was cancelled or failed on part of the table; every
other outcome fails with `NX_ERROR_INVALID_ARGUMENT`. The disposition is `NX_DISPOSITION_COMPLETED`
only when every partition was changed as asked; otherwise it is `NX_DISPOSITION_FAILED`, and what the
report counts as changed stays changed. `nx_state_change_report_operation` says which of the two
statements it was. `nx_state_change_report_partition` reads one partition's number, which is absent for a
graph node that runs as one unit, how many branches the statement examined and changed, how many rows
it changed, and how many it left alone because a message that brought them is still in flight.
`nx_state_change_report_partition_outcome` reads how that partition ended, with the
`nx_state_change_cancellation` or the `nx_state_change_failure` behind it. The failed branch accessors
name at most a hundred branches by fingerprint, each with its failure, and
`nx_state_change_report_failed_branches_not_shown` counts the others ([Changing
State](state-inspection.md#changing-state)). Every out-parameter of the indexed accessors may be null,
and an index outside its list returns false. Texts and fingerprints borrow the report, which outlives
the outcome and is released with `nx_state_change_report_free`. C++ can own it with a typed deleter.

An `nx_cancel` ends only your wait. The statement goes on, and the session's next command waits
behind it, until it is done, its `CANCEL AFTER` passes or the session is released. A statement that
meets a stopped domain or a partition whose node is gone waits for it, so write a `CANCEL AFTER
<duration>` where that must end.

The cluster keeps no outcome of it, so executing the same `nx_execution` again runs the statement
again on the rows that match then. After a `DELETE`, a `SHOW` with the same condition lists what is
left. After an `UPDATE`, a `SHOW` of the table lists the values its rows have. Look there before you
execute an `UPDATE` again: a second `SET quota = state.quota + 1` raises a quota twice. For the same
reason the library never sends one again by itself, and an `UPDATE` whose session was lost fails with
`NX_ERROR_UNCERTAIN`.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:state_change}}
```

### Read Sync Reports

`nx_outcome_sync_report` retains an `nx_sync_report` after a `SYNC` that began, whether its outcome
completed or failed; every other outcome fails with `NX_ERROR_INVALID_ARGUMENT`.
`nx_sync_report_level` is an `nx_sync_level`, and `nx_sync_report_level_replicas` returns true with
the number of replicas of a level that names one. `nx_sync_report_partition` reads a partition's
entity, its kind as Plexus names it and its name, an `nx_partition_sync_outcome`, how many replicas
confirmed it and how many the level asks for. `nx_sync_report_partition_unit` reads which
`nx_unit_kind` of its entity it is, and `nx_sync_report_partition_owner` returns true with the
server that ran it, unless none did. An ingestor that runs on every server has one partition for
each of them. `nx_sync_report_unsaved` and `nx_sync_report_unsaved_state` read the graph nodes that
keep a state with no saved form, which no `SYNC` covers. An index outside its list returns false.
The names borrow the report, which outlives the outcome and is released with `nx_sync_report_free`.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:sync_report}}
```

A `SYNC` that was called off, or that a partition can no longer fulfil, is an
`NX_DISPOSITION_FAILED` outcome whose report says how far each partition came.
`nx_sync_report_ending` says what ended it, and `nx_sync_report_cancel_after` returns true with its
own `CANCEL AFTER` in nanoseconds when that did. For a cancelled partition
`nx_sync_report_partition_wait` reads the `nx_sync_wait_kind` it still waited for, with the number
of states its server had yet to save and of servers that had not confirmed their
copies, which `nx_sync_report_partition_wait_state` and `nx_sync_report_partition_wait_node` read.
When it waited for more servers, `nx_sync_report_partition_wait_assigned` returns true with how many
keep a copy. `nx_sync_report_partition_failure` returns true with the `nx_sync_failure` of a failed
partition. [Sync Reports](client-session-protocol.md#sync-reports) describes every ending and every
wait. C++ can own the handle with a typed deleter.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:sync_report_cancelled}}
```

### Read Memory Warnings

`nx_outcome_memory_warnings` retains an `nx_memory_warnings` after a change that Nervix made although
the memory it is planned to need does not fit, or cannot be told yet; every other outcome fails with
`NX_ERROR_INVALID_ARGUMENT`. The disposition is `NX_DISPOSITION_COMPLETED` in both cases, so a program
that ignores the warnings loses nothing but the advice ([When Nervix
Warns](memory-planning.md#when-nervix-warns)).

`nx_memory_warnings_shortfall` reads one server that lacks the room: its name, what the change is
planned to add to it, how much more that is than it has room for, and how many graph nodes the change
adds there. Every planned figure is a number of bytes with an `at_least`, which is true when something
the figure counts has no size limit. `nx_memory_warnings_shortfall_room` reads the room itself, its
`nx_memory_room_bound`, and whether the server read every figure its room depends on;
`nx_memory_warnings_shortfall_control_group` gives the path when a control group bounds it.
`nx_memory_warnings_shortfall_node` reads one of those graph nodes: its kind as Plexus names it, its
name, the units the server gets, what they are planned to hold together and the `nx_plan_basis` of that
figure. `nx_memory_warnings_shortfall_node_elsewhere` names another server that has the room, and
returns false when there is none.

`nx_memory_warnings_awaiting` reads the graph nodes whose input has not reported how many partitions it
has, with what is planned for all of them together, and `nx_memory_warnings_crowded` each parametrizer
whose input has more partitions than its `MAX BRANCHES`. Every out-parameter of the indexed accessors
may be null, and an index outside its list returns false. Names borrow the warnings, which outlive the
outcome and are released with `nx_memory_warnings_free`. C++ can own them with a typed deleter.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:memory_warnings}}
```

### Read A Domain's Memory

`nx_outcome_domain_memory` retains an `nx_domain_memory` after `DESCRIBE DOMAIN`: what the domain's graph
asks for, what limits it and what it holds now, on every server at once ([Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds)). Every other outcome fails with
`NX_ERROR_INVALID_ARGUMENT`, and so does one whose plan could not be calculated, which its message says.

A measured figure is a number of bytes with an `at_least`, which is true when something the figure stands
for was not measured. What has no figure at all is told by a function that returns false, never by a zero.
`nx_domain_memory_holdings_buffer_held` writes 0 and returns true for a buffer that was measured and is
empty. It returns false for one that nobody measures, and `nx_domain_memory_holdings_buffer_bounded_by`
then says what bounds the buffer.
`nx_domain_memory_holdings_buffer_details` reads the accounting state, declared bound, physical owner,
optional owner count and any shared client name. Use its returned limit count with
`nx_domain_memory_holdings_buffer_limit` to read each configured amount, unit and scope.

`nx_domain_memory_graph_node` reads a graph node that has a plan or holds something: its kind as Plexus
names it, its name, and how many memory classes and servers it has figures for.
`nx_domain_memory_graph_node_plan` reads what is planned for all its copies, the `nx_plan_basis` of that
figure and the most they can hold, and `nx_domain_memory_graph_node_request` the `MEMORY REQUEST` of one
running copy where the statement writes one. `nx_domain_memory_graph_node_total` reads what it holds in
one `nx_physical_memory_class` on all servers together. `nx_domain_memory_graph_node_server` names one of
its servers and says whether that server answered. `nx_domain_memory_graph_node_server_planned` reads what
is planned for it there, and returns false where nothing is, as on a server that keeps a replica.

`nx_domain_memory_holdings` reads what the graph node holds in one memory of that server. `own_bytes` are
its alone. `shared_bytes` are data it keeps by reference, which other graph nodes can keep too.
`nx_domain_memory_holdings_limit` reads an `nx_limited_resource` with the limit of one running copy beside
the copies that run, what all of them use and what the fullest one uses. `nx_domain_memory_holdings_buffer`
names a buffer of its connector.

`nx_domain_memory_server` names a server of the report. `nx_domain_memory_server_unavailable` gives the
reason when it did not answer, and `nx_domain_memory_server_reading` otherwise what all domains hold there,
the server's limit and the room that is left. `nx_domain_memory_server_memory` reads what this domain holds
in one memory of the server. Data that several graph nodes keep counts for each of them and once for the
server, so a server can hold less than its graph nodes add up to. `nx_domain_memory_total` reads the sum
over the servers. The `_gpu` functions name the GPU a memory belongs to, and return false for a server's
RAM.

`nx_domain_memory_branches` reads the live branches of a parametrizer beside its `MAX BRANCHES`,
`nx_domain_memory_uncounted` the partitions nobody counted with their `nx_uncounted_reason`, and
`nx_domain_memory_crowded` the parametrizers the memory warnings name. Every out-parameter may be null, and
an index outside its list returns false. The bytes of every text borrow the report, which outlives the
outcome and is released with `nx_domain_memory_free`. C++ can own it with a typed deleter.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:domain_memory}}
```

### Read Materialized State

`SHOW RELAY <relay> MATERIALIZED STATE record [WHERE <condition>]` and the five stateful processor
`SHOW ... STATE <table> [WHERE <condition>]` statements return a flat `StateTablePage` inside the
command outcome's `nx_inspection` handle. `nx_inspection_table` reports the table name, returned
row count, column count, frame count, and optional continuation; `nx_inspection_table_column`
reports each column's scope (`NX_INSPECTION_COLUMN_PARTITION`, `BRANCH`, `STATE`, `ORDERING_KEY`
or `CORRELATION_KEY`), field name, and display name (`partition`, `branch.<field>`,
`state.<column>`, `ordering_key.<field>`, the fields of the key a reorderer's held row is ordered
by, or `correlation_key.<field>`, the fields of the key a correlator's waiting record waits under);
`nx_inspection_table_schema` returns an owned flat schema; and `nx_inspection_table_row_frame`
borrows each verified `NXRB` Row batch frame. `nx_inspection_rejection_detail` reads any refusal
detail string (such as offered table names for `UNKNOWN_TABLE` or column names for
`UNKNOWN_COLUMN`). Go on with `AFTER` until a reply has no continuation: one can hold few rows, or
none, and still carry it.

`DESCRIBE LICENSE;`, `SHOW OPERATIONS;` and `SHOW WASM PROCESSOR <processor> STATE` continue to use
the unit/section `StateInspectionPage` form on the same `nx_inspection` handle. `DESCRIBE LICENSE;`
has `"scope": "cluster_license"` and `summary`, `capabilities` and `transitions` sections;
`SHOW OPERATIONS;` has `"scope": "cluster_operations"` and `operations` and `waits` sections.
`nx_outcome_inspection` retains that result as an `nx_inspection` you own: it outlives the outcome
and is released with `nx_inspection_free`. `nx_inspection_counts` reads the branches, rows and bytes
of a page result, and returns false for a table or refused read. `nx_inspection_json` borrows one
lossless JSON document of the whole result, `nx_inspection_schema` returns an owned schema for one
section of a unit, and `nx_inspection_row_frame` borrows one verified `NXRB` Row batch frame of that
section. Borrowed bytes stay valid until the inspection is released, and an index outside the result
fails with `NX_ERROR_INVALID_ARGUMENT`. [Reading Typed Materialized
State](client-implementation-manual.md#reading-typed-materialized-state) states what a client must
preserve.

`SHOW INFERENCER <name> STATE <table>` reads `header` (branch publication and persistence/replica
progress) or `state` (one row per branch with one column per field of the inferencer's state
schema, typed as the schema declares it, with bit-exact `F32` values) as flat tables through the
same `nx_inspection_table*` accessors. A field declared sensitive is a redacted cell, and every
field's cell is redacted when any input or branch-key field is sensitive. See
[Inspect Carried Inference State](processors.md#inspect-carried-inference-state).

`SHOW WASM PROCESSOR <processor> STATE <table>` returns the same flat `StateTablePage` through the
same `nx_inspection_table*` accessors (for `header` and every guest-declared table), plus
`nx_inspection_table_branch_failure_count` and `nx_inspection_table_branch_failure` to read any
per-branch guest scan failures reported alongside healthy rows.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:inspection}}
```

## Complete A Statement

`nx_session_suggest` takes the input and cursor, then returns replacement ranges and candidates.
Follow its continuation until the page is complete, preserving the requested input and cursor.
Use pointer and length accessors for the candidate text and release each `nx_suggestions` object.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:completion}}
```

The continuation borrows its page. Keep that page until the next request returns; the binding
copies the token during the call. This test reads every two-candidate page with a 64-page guard.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:completion_pages}}
```

## Subscribe And Read Rows

Create a subscription with a session-local statement. Its outcome carries the subscription's name,
generation and schema. Read `nx_event` objects until a rows event for the subscription arrives.
Each event is owned; any borrowed frame, string or value requires a live event reference (B-2,
B-3). Read strings as byte spans, including embedded NULs, and prefer whole-column accessors (B-4,
B-6). A null data buffer asks the variable-length accessor for its required size.
`nx_event_column_fixed` copies a `DATETIME` (`NX_TYPE_DATETIME`) and a `DURATION`
(`NX_TYPE_DURATION`) as one `int64_t` of nanoseconds per cell, since the Unix epoch in UTC and as a
signed length of time, over their whole ranges.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:columns}}
```

A `DECIMAL` (`NX_TYPE_DECIMAL`) is copied as its unscaled integer, the number times ten to its
scale, in native byte order: 16 bytes per cell for a precision up to 38 and 32 above it.
`nx_schema_field_level_decimal` reads the precision and scale of a decimal level, and fails with
`NX_ERROR_TYPE` for a level that holds none.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:decimal_digits}}
```

C has no exact decimal type, so the binding writes a decimal's canonical text with
`nx_decimal_text`, every digit of its scale written and no exponent, and reads text back into
unscaled words with `nx_decimal_words`, exactly: text with a digit the scale would lose, or more
digits than the precision holds, is refused rather than rounded. A null text buffer asks
`nx_decimal_text` for the text's length.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:decimal_text_and_words}}
```

An interrupted event names a subscription gap: rows between sessions are unavailable. A restoration
failure carries a typed cause, message and wait; an ended event is the end of that generation.
A consumer overflow also ends delivery of that subscription on the session. Handle every kind under
[B-7](client-implementation-manual.md#using-the-c-abi); accessor calls for another event
kind fail with `NX_ERROR_TYPE`.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:subscription_gap}}
```

Read the cause, borrowed UTF-8 message and wait from a temporary restoration refusal. The wait is
an `nx_restoration_wait`: the server's announcement, the end of the session's transaction, an
answer to another of the session's requests, or a declared retry, the only one with a length, read
in nanoseconds with `nx_event_restoration_retry_after`. Keep reading: the same subscription can
deliver rows after a later opening succeeds. This case observes that recovery through the live
cluster, after a refusal nothing announces.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:restoration_failed}}
```

## Follow A Domain Clock

The shared C binding reads the same events and attached clocks for C and C++ hosts; its
header is `crates/client-ffi/include/nervix_client.h`. `ATTACH DOMAIN CLOCK;` and
`DETACH DOMAIN CLOCK;` run through `nx_session_prepare` and `nx_session_execute` like any statement,
for the session's selected domain, and fail with `NX_ERROR_INVALID_ARGUMENT` when none is selected.
`nx_session_next_clock_event` waits for the next event, bounded by the same `nx_cancel` tokens and
deadlines as every blocking call, and hands out an `nx_clock_event` reference. While a followed
clock waits to be restored it opens a session; when none can open, it fails with `NX_ERROR_CLOSED`
if no server is known and otherwise with the connection, transport or deadline failure of that
attempt, and the next call tries again. The events are the Rust client's, coalesced the same way:

- `nx_clock_event_kind_of` tells an `NX_CLOCK_EVENT_STATE`, `NX_CLOCK_EVENT_TICK`,
  `NX_CLOCK_EVENT_ENDED`, `NX_CLOCK_EVENT_INTERRUPTED` or `NX_CLOCK_EVENT_RESTORATION_FAILED` event
  apart, and `nx_clock_event_domain` borrows the name of the domain it concerns. A restoration
  failure reports that the session refused to attach an interrupted clock again, which it tries
  again once the wait the Rust client reports ends. `nx_clock_event_restoration_cause` reads its
  cause, `NX_RESTORATION_IN_TRANSACTION`, `NX_RESTORATION_REJECTED` or `NX_RESTORATION_FAILED`, and
  `nx_clock_event_restoration_wait` its wait: `NX_RESTORATION_WAIT_TRANSACTION_END`,
  `NX_RESTORATION_WAIT_REQUEST_ANSWERED` or `NX_RESTORATION_WAIT_RETRY`, never an announcement. The
  event also carries the refusal message as borrowed UTF-8 bytes, read with
  `nx_clock_event_restoration_message`, and only a declared retry its length in nanoseconds, read
  with `nx_clock_event_restoration_retry_after`.
- `nx_clock_event_generation` reads the `START` generation of a state or tick event,
  `nx_clock_event_state` the installation state of a state event, `nx_clock_event_paced` the period,
  skew, logical origin, UTC anchor and time rate of a paced one, `nx_clock_event_tick` the id,
  logical boundary, authority UTC observation and serving node's logical reading of a tick, and
  `nx_clock_event_end_reason` why the server ended an attachment. Each fails with `NX_ERROR_TYPE`
  for an event whose kind does not carry what it reads.
- Instants are signed nanoseconds since the Unix epoch, the period and skew unsigned nanoseconds,
  and the time rate a `double`. Every field is written to an out-parameter the host provides, so
  reading an event allocates nothing on the host's side.
- `nx_clock_event_retain` and `nx_clock_event_release` count references the way `nx_event_retain`
  and `nx_event_release` do, and a reference may be released on any thread.

For C and C++ hosts, `nx_connect_options_new` starts with the Rust client's defaults. The host
may set basic credentials, a TLS requirement, a copied CA certificate, seed URLs and the four
deadlines before it calls `nx_session_connect`. The session copies the options, so the host may
release them after the call. The Rust client validates endpoint origins and the 1 ms to 24 hour
deadline bounds when connecting, and an HTTPS initial endpoint requires HTTPS for every later
server. A subscription's `NX_EVENT_RESTORATION_FAILED` carries its refusal message and wait
through `nx_event_restoration_message`, `nx_event_restoration_wait` and, for a declared retry,
`nx_event_restoration_retry_after`, with the same borrowed-byte and nanosecond rules as the clock
event. A wrong event kind, or reading a retry length of a wait for an event, returns
`NX_ERROR_TYPE`.

`nx_session_domain_clock` reads `domain_clock` for a domain the session follows as an
`nx_domain_clock` reference, and writes NULL for a domain whose clock the session does not follow.
It never blocks. Right after `ATTACH DOMAIN CLOCK;` completes it is the clock the attach reply
carried, so a host that attaches to a running paced clock reads its `START` generation and
committed mapping before it uses the first tick. Every later observation and accepted tick replaces
it in the order the session received them, so a read is never older than an event the host has
already taken, including after a redirect moves the attachment to another session without an
interruption. Once the session holding the attachment ends, which `NX_CLOCK_EVENT_INTERRUPTED`
reports, it keeps the clock that session reported last, without a tick, until the restored
attachment reports the clock again. A read never
changes once taken, stays valid after the session is freed, and is counted with
`nx_domain_clock_retain` and `nx_domain_clock_release` like an event:

- `nx_domain_clock_domain`, `nx_domain_clock_generation` and `nx_domain_clock_state` read the
  domain, the generation and the installation state. `nx_domain_clock_paced` reads the period,
  skew, logical origin, UTC anchor and time rate of a paced clock and fails with `NX_ERROR_TYPE` for
  any other state, and `nx_domain_clock_tick` says whether the session holds an accepted tick of the
  clock's generation and reads it when it does.
- `nx_domain_clock_logical_time_at`, `nx_domain_clock_wall_duration_until`,
  `nx_domain_clock_admission_window` and `nx_domain_clock_admits` answer with the arithmetic of
  `AttachedDomainClock`: the logical time at a UTC instant, rounded down; the physical wait until a
  logical target, rounded up; the oldest and newest tick centers a `TIMESTAMP AT` ingestor admits
  events around; and whether it admits a given event time. An unpaced clock reads UTC and admits
  every timestamp. A stopped or uninstalled clock fails with `NX_ERROR_TYPE`, and a result outside
  the timestamp range with `NX_ERROR_INVALID_ARGUMENT`.

An attach the server refuses completes as failed with the server's reason, and
`nx_session_domain_clock` still reads the earlier attachment's clock when the refusal is that the
session already follows it. An attach whose session was lost is sent again on the next session the
client opens. An attach cancelled or expired after its request was sent can still attach the
session: executing the same prepared execution again sends another session-local request, which
may be refused as already attached even when the first succeeded. `nx_session_domain_clock` tells
whether the session follows the clock.

Read the attached clock immediately after attach and before using a tick (B-11). A retained clock
is an immutable snapshot, so acquire another after a state event or session restoration.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:clock_read}}
```

Use the snapshot's projection methods for their exact rounding and admission bounds instead of
copying the mapping arithmetic.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:clock_project}}
```

After `NX_CLOCK_EVENT_INTERRUPTED`, a temporarily refused attachment reports
`NX_CLOCK_EVENT_RESTORATION_FAILED` with its typed cause, borrowed message and typed wait. A
transaction's refusal waits for the session's transaction to end, which has no length to read; when
the session holds no transaction, the wait is over at once. The library keeps the attachment desired
and attaches it again once the wait ends; a later `STATE` restores the clock without another
application attach. This example runs independently in both C and C++ and follows a scenario's
injected `IN_TRANSACTION` refusal of a session that holds no transaction:

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:clock_restoration_failed}}
```

## Read Server Notices

A server notice tells your application about something that belongs to no request and deserves an
operator's attention: a node joined or left the cluster, leadership changed, a cluster parameter
revision was installed, a licensing event happened, or the runtime or control plane recovered from a
failure, such as a row that no error arm of a graph node's route handled.
`nx_session_next_notice` blocks until the next notice arrives, bounded by the same `nx_cancel`
tokens and deadlines as every blocking call, so an application usually reads notices on a thread of
its own. It hands out an `nx_notice` reference. A notice never changes and stays valid after the
session is freed. Count further references with `nx_notice_retain`, and release each one once with
`nx_notice_release`, on any thread.

- `nx_notice_kind_of` reads what the notice reports: `NX_NOTICE_KIND_MEMBERSHIP`,
  `NX_NOTICE_KIND_LEADERSHIP`, `NX_NOTICE_KIND_CLUSTER_PARAMETERS`, `NX_NOTICE_KIND_RUNTIME`,
  `NX_NOTICE_KIND_CONTROL_PLANE` or `NX_NOTICE_KIND_LICENSING`. Route every notice by its kind.
  `nx_notice_level_of` reads how urgent it is: `NX_NOTICE_LEVEL_INFO`, `NX_NOTICE_LEVEL_WARNING`
  or `NX_NOTICE_LEVEL_ERROR`.
- `nx_notice_message` borrows the notice's display text as UTF-8 bytes. Show it to people, but never
  branch on it or parse it: its wording is not part of the contract.
- `nx_notice_error` returns true for a runtime notice that reports a classified error of a graph
  node, and writes that error's class as its lower-case name (`evaluation`, `refused`, `limit` and
  the other [error classes](errors-and-diagnostics.md#the-message-error-record)), the kind of the
  node that produced it as its snake_case name (`junction`, `emitter`, `window_processor` and so
  on), and the node's name. Select runtime errors by these fields. The names are borrowed until the
  notice is released, and you may pass NULL for those you do not read. It returns false and writes
  nothing for every other notice, including a runtime notice about a failure that is no classified
  error, such as a connector failure an emitter recovered from.

A session receives the notices published while it is open: those of its own node and, for runtime
errors, those of every other node of the cluster. Open it before the work whose errors you want to
see. A notice is never the outcome of a command; read that from the command's own outcome. The
library holds at most 128 notices you have not read, and at most 1 MiB of them. When more arrive, it
drops the ones it holds, and the next call fails once with `NX_ERROR_OVERFLOW`; the call after it
returns the notices that arrived after the gap. Notices also end with the session that delivered
them, including those you have not read: after a lost session, the wait continues with the notices
of the next session the library opens, and reading notices never opens a session itself.
`NX_ERROR_CLOSED` means the session ended and no server is known to open another on.

This example reads notices under one deadline until it finds the runtime error of the junction it
created, releasing every other notice. It keeps a reference of its own to that notice, which any
thread may release later, and reads the error's fields and its text:

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:notices}}
```

In C++, each notice's owner releases it when the loop iteration that read it ends, unless the loop
keeps it. The kept notice's retained reference moves into a reader thread, which releases it when it
ends:

```cpp
{{#include ../../tests/client_conformance/cpp/suite/main.cpp:cpp_notices}}
```

## Publish Through A Client Ingestor

The shared C binding exposes the same producers and consumers to C and C++ hosts,
through `crates/client-ffi/include/nervix_client.h`. Every call forwards to the Rust handles
above, so credit, retries of temporary refusals, restoration, outcomes and settlements behave
exactly as described; the binding keeps no acknowledgement or reconnect state of its own.

- **Opening.** A host describes the fields it expects with `nx_fields`: `nx_fields_add` starts a
  field with its name, outermost type, nullability and sensitivity, and `nx_fields_element` adds
  the element of each list around it, so `ARRAY<I16, 2, 2>` is a `FIXED_LIST` of 2, a `FIXED_LIST`
  of 2, then `I16`. `nx_session_open_ingestor` and `nx_session_subscribe_emitter` open a producer
  or a consumer on a domain named explicitly, with the credit the host asks for, and copy the
  fields. A refusal is `NX_ERROR_REJECTED`, and `nx_error_open_refusal` reads its
  `nx_open_refusal`, such as `NX_OPEN_SCHEMA_MISMATCH`.
- **Description.** `nx_producer_schema`, `nx_consumer_schema`, `*_generation`, `*_contract`,
  `*_grant` and `*_policy` read what the open established: the schema with every field's
  nullability, sensitivity and type levels, the `START` generation, the contract digest, the
  granted credit and batch limits, and the acknowledgement window, ACK timeout and backoff.
  `nx_producer_state` and `nx_consumer_state` read the connection, `nx_producer_admission` the
  admission, and `*_reopen_reason` why a handle needs a new open.
- **Submitting.** A host builds a batch from its own buffers with `nx_batch_builder_new` for the
  producer's schema: one `nx_batch_builder_states` call per nullable column, one
  `nx_batch_builder_offsets` call per variable-length list level, and one `nx_batch_builder_fixed`
  or `nx_batch_builder_varlen` call for the innermost values. Every call copies its buffers before
  it returns, and nothing is converted. `nx_producer_submit` waits for credit, checks the batch
  against the producer's schema and row limit, and returns the submission's identity;
  `nx_producer_rejoin` waits for its outcome and takes it, and `nx_submission_outcome_*` read its
  class, typed row results, and any batch-wide cause and message. `nx_producer_pending` lists what the producer holds and
  `nx_producer_release` lets a submission go. A host that writes canonical Arrow IPC itself submits
  it with `nx_producer_submit_ipc`, which copies it and leaves its checking to the server.
- **Consuming.** `nx_consumer_next` returns a reference-counted `nx_delivery`: its identity,
  reference, source relay, branch fingerprint, member count and execution time, its stream,
  borrowed with `nx_delivery_ipc`, and its batch, which `nx_delivery_batch` decodes the first time
  it is asked for and then shares. A batch is read one level of a column at a time:
  `nx_batch_states` for the rows, `nx_batch_offsets` for each variable-length list level, and
  `nx_batch_fixed` or `nx_batch_varlen` for the values, each in one call. `nx_delivery_ack`,
  `nx_delivery_retry` and `nx_delivery_reject` settle the attempt and return the server's
  `nx_settlement`. Releasing a delivery settles nothing.
- **Interruption.** After a session ends, the next `nx_consumer_next` returns
  `NX_ERROR_INTERRUPTED` once, a delivery read before the gap fails to settle with
  `NX_ERROR_REJECTED`, a submission sent before it is `NX_UNCERTAINTY_SESSION_LOST`, and a
  settlement whose answer the session lost is `NX_ERROR_UNCERTAIN`. The next calls restore the
  handles on a new session while their contract holds. A handle closed while it waits to be
  restored returns at once and is never restored.
- **Ownership.** Producers, consumers, deliveries and batches may be used from several threads at
  once, and deliveries and batches are released on any thread; a field list and a builder are used
  from one thread at a time. A producer, a consumer and a delivery keep their session running until
  they are released, and a borrowed stream or value stays valid until the reference it was read from
  is released.

Describe every field and list level exactly, including sensitivity and nullability. An open in a
transaction is refused. Read `nx_error_open_refusal` for its typed reason (B-12). Builders copy
each column buffer before returning, so the application can reuse it immediately (B-13). A
`DURATION` field is `NX_TYPE_DURATION`, and `nx_batch_builder_fixed` takes its values as `int64_t`
nanoseconds, negative lengths included; in an IPC stream it is an Arrow `Duration(Nanosecond)`
column.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:build_submit}}
```

A `DECIMAL` field names its digits, so it is described with `nx_fields_add_decimal`, or
`nx_fields_element_decimal` inside a list, and never as a bare `NX_TYPE_DECIMAL` level. Its column
takes unscaled words in native byte order, which `nx_decimal_words` writes from text, and
`nx_batch_builder_finish` refuses a value with more digits than its field holds with
`NX_ERROR_INVALID_ARGUMENT`, before anything is sent. In an IPC stream a decimal is an Arrow
`Decimal128` column up to 38 digits and a `Decimal256` column above.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:decimal_fields}}
```

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:decimal_column}}
```

A submission owns credit until its outcome is taken with `nx_producer_rejoin` or released with
`nx_producer_release`. Cancelling a rejoin leaves that submission pending; use its original
identity to wait again. Read the class with `nx_submission_outcome_result`. For
`NX_SUBMISSION_ROW_OUTCOMES`, `nx_submission_outcome_row_count` gives the submitted count and
`nx_submission_outcome_incomplete_count` gives the number of recorded entries. Read each entry with
`nx_submission_outcome_row` to get its original zero-based index, cause (`NX_SUBMISSION_ROW_ACK_TIMED_OUT`,
`NX_SUBMISSION_ROW_REJECTED`, `NX_SUBMISSION_ROW_INTERRUPTED`, `NX_SUBMISSION_ROW_THROTTLED`, or
`NX_SUBMISSION_ROW_NOT_TAKEN`) and borrowed message, and call `nx_submission_outcome_row_retry_after`
for the non-negative nanosecond wait carried by `NX_SUBMISSION_ROW_THROTTLED`. Under `RATE LIMIT … PAUSE`,
the shared client keeps `NX_SUBMISSION_ROW_NOT_TAKEN` rows and resends them ahead of later batches once
admission reopens, returning them as `NX_SUBMISSION_ROW_NOT_TAKEN` only if the producer ends first. An
index absent from the entries completed. The same functions and ownership rules apply in C++.
See B-14 for the typed batch-wide refusal and uncertainty. A submission that was not sent when its session
ended stays with its producer, which reopens the session for it without another call and sends it
there.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:pending_rejoin}}
```

## Consume A Client Emitter

Read a delivery from an open consumer, inspect its identity and metadata, and obtain a retained
`nx_batch` to read its columns. Keep the delivery reference while borrowing its IPC stream.
Acknowledge, retry or reject each attempt explicitly; releasing an object settles nothing (B-15).
The returned `nx_settlement` says whether the server accepted that settlement.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:retry_delivery}}
```

A lost session interrupts a consumer once. A delivery from before that gap cannot be settled on
the replacement session. A producer can restore while its contract holds; a changed contract needs
a new explicit open with fields and credit checked again (B-16).

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:reopen}}
```

## Back Up And Restore

A backup statement names the local archive file. Keep its prepared execution if the call is
cancelled or uncertain; running that execution again recovers the outcome and downloads the archive
while the server retains it. `nx_outcome_backup` reports the byte length and BLAKE3 digest (B-8).

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:backup}}
```

Restore streams the file the statement names. The outcome reports dry-run status, restored domains,
resources, models and whether a step failed. Keep both the archive and the original execution until
its outcome is known; recovery streams the same archive again (B-10).

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:restore}}
```

## Errors

`NX_ERROR_AUTHENTICATION_REVOKED` means the credential that opened the session was superseded or the account was disabled. Open a fresh session with the current password once the account is enabled before using it again. If a command or upload outcome was uncertain, retain its original execution reference or upload identity and recover it from the same account after signing in. The command dispositions `NX_DISPOSITION_USER_NOT_FOUND`, `NX_DISPOSITION_PASSWORD_TOO_SHORT`, `NX_DISPOSITION_PASSWORD_TOO_LONG`, `NX_DISPOSITION_USER_ACCESS_SELF_TARGET`, and `NX_DISPOSITION_LAST_ENABLED_USER` describe definitive user-management refusals, while `NX_DISPOSITION_UNCHANGED` reports a permitted access-status request that already matched the account's current status. `nx_user_access_status` reports `NX_USER_ACCESS_ENABLED` or `NX_USER_ACCESS_DISABLED`.

A fallible call returns NULL on success or an owned `nx_error *`. Read `nx_error_kind_of` and
`nx_error_message`, then release it with `nx_error_free`. Out-parameters are written only on
success. Branch on the typed kind and typed refusal or uncertainty accessors; message text is for
people. `nx_error_execution_reference` identifies the execution to retain after an uncertain,
cancelled or expired command. A server command failure is an outcome disposition with diagnostics,
which includes byte spans when parsing or validation failed.

The [Execute Plexus](#execute-plexus) example checks cancellation and the execution reference; the
[Publish](#publish-through-a-client-ingestor) and [Consume](#consume-a-client-emitter) examples
check endpoint and settlement results. No exception crosses the C ABI. C++ callers can turn an
error into an application exception after copying its message and releasing its owner.

`NX_ERROR_FATAL` reports a defect in the Nervix client, never an outcome of the call: it poisoned
the session the call was made on, so every later call on that session, and on what was opened on
it, that can fail returns it too. A function that returns a plain value, such as a count, a flag, a
kind or a handle, has no failure to return: after such a defect it returns 0, false, NULL or a
fixed kind, and the next call on the session that can fail returns `NX_ERROR_FATAL`. The library
never ends the process and never unwinds into it; release what you hold, and stop the process
([Fatal Client Errors](./client-host-bindings.md#fatal-client-errors)).

## Threads, Cancellation And Deadlines

Calls that wait block the calling thread and take an optional `nx_cancel`. Trigger it from another
host thread, or create it with a deadline in milliseconds, from 1 through 86,400,000 (one day), the
deadlines the Rust client accepts; any other is `NX_ERROR_INVALID_ARGUMENT`. Keep the token alive
until every call using it has returned. Cancellation does not consume a pending producer outcome or an unread delivery.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:cancel_connect}}
```

B-5 forbids calling the binding from a thread driving a Tokio runtime. Use ordinary application
threads for blocking calls. The binding never raises SIGPIPE, so your program may keep its default
action, which would end the process: a connection that breaks while the client writes fails with a
transport error, which the waiting call reports or the client recovers from by reconnecting. Both
suite programs restore the default action before their first test to hold the binding to this. Sessions, producers, consumers, deliveries and batches may be shared;
field lists and builders are used from one thread at a time. Never release a handle while another
thread still uses that same owned reference. An independently retained event, clock, notice,
delivery or batch reference may be released on any host thread.

## Lifetimes And Memory

Own every returned object and release each reference once with its matching function (B-2). A
borrowed byte span ends when its owner is released. Retain an event before letting another owner go
if its frame or values must remain live (B-3).

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:retain_event}}
```

An outcome and a copied schema can outlive the host's session reference. Producers, consumers and
deliveries keep the underlying session running until they too are released.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:lifetimes}}
```

In C++, use a distinct `std::unique_ptr` owner with the matching custom deleter. `free` functions
and reference-counted `release` functions remain different APIs; the deleter must match the type.

```cpp
{{#include ../../tests/client_conformance/cpp/suite/main.cpp:cpp_owners}}
```

The owner releases its handle when a scope exits, including during exception unwinding.

```cpp
{{#include ../../tests/client_conformance/cpp/suite/main.cpp:cpp_exception}}
```

## Arrow Interop

A client endpoint exchanges one canonical Arrow IPC stream per batch: schema, one record batch,
and an end marker, uncompressed, without dictionaries or schema metadata. Its fields must match the
endpoint exactly. Build it with `nx_batch_builder`, or submit your own stream with
`nx_producer_submit_ipc`, which copies it. `nx_delivery_ipc` and `nx_batch_ipc` borrow the received
stream; `nx_delivery_batch` decodes it once and returns an independently retained batch. Use bulk
states, offsets, fixed-width and variable-length column reads. Width, signedness, nested list levels,
nullability and sensitivity remain part of the schema.

The C++ form moves a retained batch owner into a host thread and reads it after releasing the
original owner. The move transfers one reference; it does not copy the payload.

```cpp
{{#include ../../tests/client_conformance/cpp/suite/main.cpp:cpp_batch}}
```

## What The Library Does Not Expose

The C ABI has no callbacks, host event loop, Arrow C Data interface or C++ class library. It exposes
typed column copies and canonical IPC streams. It does not expose the cluster's internal transport,
Raft operations, host retry policy or graph execution state. The shared Rust client owns redirects,
reconnection and restoration. The host owns its handles, threads and the decision to act on an
uncertain application effect.

It does not expose these parts of the [Rust client](client-library.md): the typed transaction
status, transaction attach and transaction inspection; the typed domain list, structured choice
lookups and the leadership view; upload progress and upload identities of your choosing; and
`DESCRIBE BACKUP`, which reads an archive without a server.

## A Complete Application

The full suite files are runnable programs with setup, bounded waits, teardown and named test
tables. This example opens a producer and consumer before publishing, drops the host's session
reference, reads and acknowledges a batch, then takes the producer's outcome and closes both
endpoints. Reading before waiting for the producer prevents its acknowledged path from waiting on
a consumer the application has not yet run.

```c
{{#include ../../tests/client_conformance/c/suite/contract.h:application}}
```

The C++ application uses a typed custom deleter for each endpoint, delivery, batch and outcome.
`suite_take` transfers an already owned fixture handle into its `std::unique_ptr`; each `.get()`
borrows that handle for a call, and `.reset()` releases its one reference.

```cpp
{{#include ../../tests/client_conformance/cpp/suite/main.cpp:cpp_application}}
```

C explicitly registers and drops each owned handle. The C++ program compiles the same cases with
its `std::unique_ptr` cleanup owner and tests typed owners and cross-thread transfers separately.
`just test-client-c-cluster` runs both programs against one- and three-node Nervix clusters over
HTTP and HTTPS; `just validate-client-suites` checks the inventory, every public header member and
all guide includes.
