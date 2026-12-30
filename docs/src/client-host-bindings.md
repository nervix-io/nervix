# Client Host Bindings

*Plexus, the Nervix graph definition language.*

The Python, Ruby and JVM libraries and the C ABI share the Rust client's session through
`nervix-client-host`. This chapter owns their architecture: runtime and thread ownership, call
cancellation, host lifetimes, failure projection, data exchange, packaging and qualification, and
the language-level suites and guides that hold each library to its documented behaviour. Changes
to a binding crate, the host runtime, a conformance probe or its ledger, a host suite or its
inventory, `validate-client-suites` or the shape of a host guide keep this chapter current. The
[Client Session Protocol](client-session-protocol.md) owns the exchange with a node; the
[Client Implementation Manual](client-implementation-manual.md#using-the-c-abi) owns normative host
requirements.

Application APIs and executed examples belong in the [Python](client-library-python.md),
[Ruby](client-library-ruby.md), [JVM](client-library-jvm.md) and
[C and C++](client-library-c.md) guides, which the [Client Libraries](client-libraries.md) index
introduces. The [conformance ledger](https://github.com/nervix-io/nervix/blob/main/tests/client-conformance-ledger.md)
records exactly what each probe and host suite proves.

## Ownership By Layer

Bindings and their shared host runtime are edges. They depend inward on the Rust client,
vocabulary and verified wire views, and carry no server implementation.

| Owner | Responsibility |
| --- | --- |
| `nervix-client-core` | Session state machine, correlation, redirects, retries, execution identity, subscription and clock restoration, endpoint windows and producer credit, outcomes and settlements, Arrow IPC encoding and decoding |
| `crates/client-host` | A session's runtime; blocking entry with cancellation; prepared executions; host-neutral events, clocks, fields, batches and endpoint handles; failure classification and whole-report rendering |
| `crates/client-ffi` | The C header and exports, opaque C handles, pointer/length checks and explicit retain/release ownership |
| `crates/client-python` | pyo3 classes, exceptions and enums, GIL release, Python-owned views and Arrow PyCapsule exchange |
| `crates/client-ruby` | magnus classes over rb-sys, GVL release and interrupt handling, collector-visible ownership and immutable buffer views |
| `crates/client-jvm` | JNI exports, Java classes and exceptions, Cleaner-owned handles, native leases and direct buffers |
| `tests/client_conformance` and the conformance ledger | External host probes, language-level suites, exact test inventories and evidence boundaries, as [Host Suites And Guides](#host-suites-and-guides) describes |

A binding maps host values into the shared types and projects the result back. It never retries a
request, chooses a server, restores a subscription or implements acknowledgement state itself.
Python, Ruby and Java call the shared Rust owner directly through their host's Rust binding
library. The C ABI serves C and C++ only. An independent protocol implementation, such as the
Go or TypeScript qualification client, is a separate client and owns its own conformance claims.

## Threads, Calls And Cancellation

Each connected session owns a native runtime with two worker threads. The runtime is obtained
through `nervix_primitives::unmodeled::runtime` under the permission for
`crates/client-host/src/session.rs`; host entry and background shutdown are outside model
executions. The Rust client's production-owner checks qualify its protocol separately.

A blocking operation runs its future on the calling host thread while the runtime drives the
exchange. The library never invokes application code on its workers. Python releases the GIL and
Ruby releases the GVL while waiting. Java takes native leases on every input before releasing its
handle monitor; no Java monitor spans the wait. Calls from several application threads may share
a session; the Rust client still serializes its commands. Mutable field drafts and builders use
their host's exclusive-access rules, and an endpoint open captures a complete field snapshot.

A thread already driving a Tokio runtime cannot enter this blocking API; C ABI entry from that
context aborts the process. A Rust application uses the async Rust client or a separate blocking
thread. A prepared command also runs on a 512 KiB host stack in the unoptimized build, covered by
the Rust client's `a_prepared_command_completes_on_a_host_thread_with_half_a_java_stack` test.

Every wait accepts an optional cancellation token. Another host thread can trigger it. Its
optional physical deadline bounds that call independently of connection, request and retry
deadlines in `ConnectOptions`. The host token accepts the deadlines the Rust client accepts, from
its shortest deadline, one millisecond, through the longest wait a client takes, one day, and
refuses any other as an invalid argument; it also checks monotonic-clock overflow. A triggered token wins over a simultaneously ready result; cancellation and deadline
expiry have distinct failure kinds. A Ruby interrupt cancels the current call's child token,
leaving sibling calls and their shared parent token intact.

Cancelling a waiter never rolls back admitted work. Prepare a durable command once and execute
the same handle again to recover an uncertain, cancelled or expired attempt. Session-local
subscription and clock commands have no durable outcome identity: a repeat can be refused after
the first took effect, so the application inspects its state or events. A `DELETE ... STATE` and an
`UPDATE ... STATE` have none either. After its wait was cancelled such a statement goes on until it is
done, its `CANCEL AFTER` passes or its session closes, the session's next command waits behind it, and
executing it again changes the rows that match then. When the session is lost, the shared runtime
sends a `DELETE` again and reports an `UPDATE` as uncertain, because running one twice could change a
row twice. Cancelling a producer
outcome wait leaves its submission with the producer; releasing a delivery never settles it.
Cancelling a call that has just reopened the session leaves the session's restoration running, so
every subscription, clock, producer and consumer the session held is opened there again.
The endpoint distinctions are specified in
[Client Ingestors And Emitters](client-io-architecture.md#completion-attempts-and-replay).

## Host Lifetimes And Views

Session, producer, consumer and delivery handles share the runtime they need. Releasing the
session object does not invalidate an admitted call or a surviving endpoint. The final shared
owner releases the client inside its runtime and uses background runtime shutdown, so collection
does not block. Immutable outcomes, events, clocks and batches keep their own data alive.
Explicit endpoint close/end waits for the server-side operation; releasing local storage is a
separate ownership action.

| Host | Ownership and borrowed data |
| --- | --- |
| Python | Python objects own Rust handles. Session, producer, consumer and delivery context managers release their share at block exit; admitted calls retain theirs. A frame or IPC `memoryview` keeps its exporting object alive, including after other references are collected. |
| Ruby | magnus objects mark every Ruby owner they retain. Collection releases native ownership without waiting. Frame and IPC `IO::Buffer` roots are read-only, frozen and locked; derived slices retain the root and its native owner. `get_string` creates a binary copy. |
| JVM | Each `AutoCloseable` object has Cleaner fallback. Closing it ends new access through all Java references to that object. Independent leases keep admitted blocking calls alive. Short calls defer native release through reentrant close and refuse nested access. A read-only direct `ByteBuffer` retains its native owner through the root, slices and duplicates, even after explicit handle close. |
| C and C++ | The caller releases each owned handle exactly once with its header-declared function. Borrowed pointers require a live owning reference. C++ uses an owner such as `std::unique_ptr` with the matching deleter. |

Python, Ruby and Java applications retain ordinary language objects and views, without exposing
the C ABI's retain/release operations. They still decide when to settle deliveries, release
submission interest and close endpoints. Collection supplies memory safety, not a delivery
decision or a prompt server-side close.

### The C ABI's Explicit Ownership

`crates/client-ffi/include/nervix_client.h` is the complete C contract. An object returned to the
caller is owned; an accessor's pointer/length pair is borrowed. Strings are byte sequences with
lengths, can contain NUL and are not terminated. A draft `nx_fields` or `nx_batch_builder` is used
from one thread at a time; other concurrent-use permissions come from the header.

Events, clock events, notices, domain clocks, deliveries and batches expose matching
`retain`/`release` pairs. Each retained reference has one release, on any thread the header permits. Other owned
handles use their matching `free`, including sessions, executions, errors, options, outcomes,
inspections and drafts. An independently obtained schema or inspection outlives the outcome it
was read from. A borrowed error message ends with its error; a borrowed frame, IPC stream or
value ends with its owning reference. Freeing a session leaves its endpoint-held runtime alive.

An `nx_connect_options` draft carries copied credentials, TLS requirement, CA PEM, seeds,
connection/request/retry/backup waits, the HTTP/2 keepalive interval and timeout, the stream and
connection receive windows, the call queue, header list, send buffer, reset-stream, data frame
budget and empty DATA frame limits, and the connection attempt delay. Connect reads its snapshot;
keep the draft unmodified during that call and free it afterwards. An HTTPS start requires HTTPS on
every seed and redirect. [Manual B-1 through B-18](client-implementation-manual.md#using-the-c-abi)
specify the application's recovery, cancellation, ownership and settlement duties.

## Failure Projection

`nervix_client_host::Failure` is the reporting boundary. It classifies typed report contexts and retains
the full cause chain as the display message. Backup failures inspect the typed download cause;
received malformed batches become protocol failures, while malformed application batches are
invalid arguments. A host branches on the kind, typed open refusal, event cause or disposition,
never on rendered text. An uncertain command failure retains its execution reference.

| Shared kind | C `nx_error_kind` | Python and Ruby subclass | JVM subclass |
| --- | --- | --- | --- |
| `InvalidArgument` | `NX_ERROR_INVALID_ARGUMENT` | `InvalidArgumentError` | `InvalidArgumentException` |
| `Connect` | `NX_ERROR_CONNECT` | `ConnectError` | `ConnectException` |
| `Transport` | `NX_ERROR_TRANSPORT` | `TransportError` | `TransportException` |
| `Uncertain` | `NX_ERROR_UNCERTAIN` | `UncertainOutcomeError` | `UncertainOutcomeException` |
| `Rejected` | `NX_ERROR_REJECTED` | `RejectedError` | `RejectedException` |
| `Deadline` | `NX_ERROR_DEADLINE` | `DeadlineError` | `DeadlineException` |
| `Cancelled` | `NX_ERROR_CANCELLED` | `CancelledError` | `CancelledException` |
| `Overflow` | `NX_ERROR_OVERFLOW` | `EventOverflowError` | `EventOverflowException` |
| `Protocol` | `NX_ERROR_PROTOCOL` | `ProtocolError` | `ProtocolException` |
| `Type` | `NX_ERROR_TYPE` | `TypeMismatchError` | `TypeMismatchException` |
| `Closed` | `NX_ERROR_CLOSED` | `ClosedError` | `ClosedException` |
| `Interrupted` | `NX_ERROR_INTERRUPTED` | `ConsumerInterruptedError` | `ConsumerInterruptedException` |
| `ReopenRequired` | `NX_ERROR_REOPEN_REQUIRED` | `ReopenRequiredError` | `ReopenRequiredException` |
| `Fatal` | `NX_ERROR_FATAL` | `FatalError` | `FatalException` |

Python and Ruby subclasses inherit `ClientError`; Java subclasses inherit `ClientException`.
They expose the classified kind, complete message, optional execution reference and optional
endpoint-open refusal. C calls that return `nx_error *` return NULL on success; a failure object
is read and freed by the caller. A successfully received command can still have a failed
`Outcome` disposition, which remains distinct from a failed host operation.

Subscription and clock events keep their semantic kinds, and so do server notices: the shared
host runtime's `Notice` keeps the notice's level and kind, and a runtime notice about a classified
error carries the error's class and the producing node's kind and name, all three present or all
absent, which every binding projects without re-deriving them from the text. A restoration failure
carries a typed cause, message and wait, the shared runtime's `RestorationWaitKind` (announcement,
transaction end, request answered or declared retry), with the retry's length only for a declared
retry: the C ABI's `nx_restoration_wait` and `*_restoration_retry_after`, Python's and Ruby's
`RestorationWait` with a `retry_after_nanos` that is `None` or `nil` otherwise, and the JVM's
`RestorationWait` with a null `retryAfterNanos()`. A removed or redefined subscription generation ends; a retryable
refusal remains interrupted until restoration succeeds or the application deletes it. The
bounded session event queue's overflow is a failure of the wait, distinct from a subscription's
consumer-overflow event. Endpoint interruption, reopening and uncertain settlement retain the
Rust client's own meanings.

### Fatal Client Errors

A panic in the client is a defect in the Nervix client, never an outcome of a call, and the client
never ends the application's process for it: the application may want to clean up before it
stops. The session the panic happened in is poisoned instead. That session is the one a host
connected together with everything opened on it: its producers, consumers and deliveries, and
its commands and events. The call that was running, every call waiting on the session and every
later call on it fail with the fatal kind, `Fatal`, and another session in the same process keeps
working. A fatal client error is never expected. Once one is raised, the process should stop.

Each binding catches a panic at its own entry and nowhere else. Every exported function and
method runs under `nervix_client_host::enter`, or `enter_infallible` for a C function with no
failure to report, and the session's blocking call runs under the same boundary. Each of them
declares `nervix::panic_boundary(client, ...)` to the [enforced
check](./errors-and-diagnostics.md#panics-end-the-process). The boundary covers a panic in the
client's own work and one in the binding's code that converts the application's values, such as
Ruby turning an array into a batch. A panic in a task the session runs in the background, such as
its exchange reader, a feeder or a follower, poisons the session as it unwinds through the task,
and the exchange then ends every request waiting on it with the fatal failure.

| Host | A panic, or a call on a poisoned session |
| --- | --- |
| C and C++ | A function that returns `nx_error *` returns `NX_ERROR_FATAL`. A function that returns a plain value, such as a count, a flag, a kind or a handle, returns a neutral value instead (0, false, NULL or a fixed kind) and poisons the session, so the next call on that session that can fail returns `NX_ERROR_FATAL`. |
| Python | `FatalError`, from any method or getter. |
| Ruby | `FatalError`, from any method; a panic in work run without the GVL never crosses Ruby's C frames. |
| JVM | `FatalException`, from any native call; a panic in JNI's own part of a call throws it too. |
| Rust | `ClientError::Fatal` for every waiting and later call, beneath `ProducerError::Fatal` where a producer is handed a batch. A batch the producer already held gets its outcome: not admitted when it was never sent, unknown when it was sent. A panic in a call the application itself awaits keeps unwinding into the application, as Rust panics do. |

A call on a value that belongs to no session, such as a batch the application built, fails with
the fatal kind and poisons nothing. Nothing is installed process-wide: no binding sets a panic hook
or changes how the host reports an uncaught error.

A followed domain clock is an immutable snapshot of the latest state the session received.
After an attach, the host can read the generation and mapping from its reply before any tick;
subsequent observations replace that snapshot in receive order, so a read is never behind an
event already taken. A domain not followed has no clock. The shared owner projects logical time,
physical waits and admission with the Rust client's arithmetic. A refused attach is a failed
command disposition with the server's message; endpoint `OpenRefusal` describes producer and
consumer opens instead.

## Columnar Data And Arrow Exchange

Row events retain the verified FlatBuffers frame, already checked against their subscription's
schema. Bulk access copies a column level at a time; string and bytes accessors can borrow a
single value. Constructing an Arrow batch from a Row event happens only when requested and
preserves nulls and redaction, with sensitive fields nullable. Subscription list values remain
available in the verified frame; the C Row scalar accessors do not flatten lists.

Endpoint fields preserve written order, exact scalar widths, every list level, nullability and
sensitivity. A host names a field's type one level at a time, each list before its element, and a
field nests at most 32 list levels before its scalar: a deeper one is an `InvalidArgument` failure
naming the field. Builders copy each supplied buffer before returning, so callers can immediately
reuse it. Consumers decode and cache a delivered batch on first batch access, validating schema
and row count. The one batch encoding is canonical Arrow IPC; an imported stream must match that
contract. [Client Ingestors And Emitters](client-io-architecture.md) owns its transport, credit
and acknowledgement boundaries.

| Host boundary | Exchange |
| --- | --- |
| C and C++ | Bulk typed buffers and pointer/length views; `nx_producer_submit_ipc` copies input bytes, and batch/delivery IPC accessors borrow retained bytes |
| Python | Typed values and buffer views, plus Arrow PyCapsules for batches and Row events; producer submission imports compatible Arrow data from pyarrow or polars under the exact declared schema |
| Ruby | Typed column arrays and immutable IPC buffers; an Arrow-capable library can exchange canonical IPC bytes |
| JVM | Bulk Java arrays and read-only direct IPC/frame buffers; Arrow Java exchanges canonical IPC |

PyCapsules share Arrow array buffers across the language boundary; this does not remove IPC encoding
or transport copies. Ruby and Java bulk arrays copy, while their retained native buffer views
borrow. Widths, float bits, signed DATETIME and DURATION nanoseconds, every digit of a DECIMAL,
embedded NULs and non-UTF-8 bytes survive their declared mappings; Java uses a `long`'s bits for
unsigned 64-bit values. No binding introduces row-map payloads, implicit numeric conversions or
per-cell callbacks from Rust.

## Typed Inspection

`Outcome::entity_labels()` supplies an independently retained `EntityLabelsInspection` for a
metadata read. Every native binding preserves the exact map, owner kind and name, captured
policy revision and limits, and explicit committed or staged view. The domain accessor returns
the domain for Models, domains and logical resources. It is absent for cluster users. A committed view has its
applied revision; a staged view has transaction id, accepted position and planning-basis bytes.
Absent variant fields remain absent, and zero-valued revisions or positions remain present.
Pointer/length accessors preserve empty values and embedded NUL bytes. No binding derives this
typed result from the display message. The registered host suites exercise exact values, staged
inspection and revert, and views retained after their outcome is released.

`Outcome::node_inspection()` supplies an independently retained `NodeInspection` for `SHOW NODES`:
the node names in order and the lossless JSON of the verified envelope, the one projection of a
node's memory reading and of its server's memories. Each held-memory line names its holder there by
its schema name, such as `"State"`. A figure that could not be read keeps its reason there, and the
room beside the figures names the bound that leaves the least. No binding derives a figure from the
display message. The registered host suites hold every node's `State` line to the figure the text of
the same reply shows, after a materialized relay keeps a row, and find a node's reading with its run
and room beside the memories of its server. The Python and Ruby suites also hold that run to the
one of the node's record and the room to what Data leaves.

`Outcome::user_inspection()` supplies an independently retained `UserInspection` for `SHOW USERS`,
`SHOW CURRENT USER`, `DESCRIBE USER`, `SHOW CREATE USER`, and their typed refusals (`InvalidLimit`,
`UserNotFound`, `ReplyTooLarge`). Every native binding exposes `kind`, lossless `json`, directory
`users` and `next_after`, distinct `current_user` versus inspected `name`, `status`, exact `labels`
and captured policy, redacted `declaration`, and refusal accessors without parsing display text.

`Outcome::cluster_status()` supplies an independently retained `ClusterStatus` for
`SHOW CLUSTER STATUS`: the node that answered, the revision whose graphs it loaded, the refused
revision with its domain and reason, the scheduled stateful units that currently have fewer
assigned replicas than the cluster asks for, and the lossless JSON of the same envelope. An absent
loaded revision stays absent in every host, never zero, because it says the node runs no graph.
Python and Ruby objects share the retained view, Java reads a copied record whose revisions keep
unsigned bits, and C borrows names from a handle it frees. No binding derives the status from the
display message. Each binding's owner test reads a node that refused its graphs with
under-replicated units and one that loaded them with none, and the registered host suites hold the
typed node, revision and under-replicated list to the text of the same reply.

`Outcome::drop_report()` and `Outcome::stop_report()` supply independently retained views of the
typed reports a `DROP` and a `STOP` return beside their text. Every native binding exposes the same
facts: each dropped entity with its kind, its name and a full-width count per discarded kind, and the
nodes that did not report; a stop's domain, ending and enforcing request, and each node's cuts per
entity with their kind, reason and count. An outcome without a report has an absent one, never an
empty one, and a node that did not report has absent cuts, never none. The enumerations keep one
stable value per variant in every host. Python and Ruby objects share the retained view, Java reads
copied records whose counts keep unsigned bits, and C borrows names from a handle it frees. No binding
derives either report from the display message. The registered host property rebuilds both complete
reports from the views, the JVM and Python properties read them back through JNI and pyo3, and the
Ruby and C owner tests read every variant.

`Outcome::state_change()` supplies the retained report of a statement that changed state rows, which
an outcome carries whether or not the statement finished. Every native binding exposes the same
facts: the graph node's kind and name, the table, the operation, each partition with its four
full-width counts and its outcome, cancellation and failure, the named failed branches with their
32-byte fingerprints, and the count of those not shown. A partition of a graph node that runs as one
unit, and the branch of one without branches, are absent in the host's own way, never zero. The
registered host property rebuilds the complete report from the views, the JVM and Python properties
read it back through JNI and pyo3, and the Ruby and C owner tests read every variant.

`Outcome::sync_report()` supplies the same kind of view of the typed report a `SYNC` returns,
whether its outcome completed or failed. Every native binding exposes the same facts: the domain,
the level with its number of replicas, the ending with the statement's own limit when that ended it,
each partition with its entity, unit, owner, both counts and outcome, what a cancelled partition
waited for with the states, servers or nodes its kind names, the reason of a failed one, and the
states without a saved form of each graph node. The shared view flattens the level and what called
the statement off into one enumeration value each, with the number of replicas and the limit beside
it, absent where the value has none. A partition's unit is spelled as a unit of an inspection is. A
partition no server ran has an absent owner, never an empty name. The same properties and owner
tests that cover the drop and stop reports cover it.

`Outcome::memory_warnings()` supplies the retained warnings of a change that was made although its
planned memory does not fit, or cannot be told to fit yet. Every native binding exposes the same facts:
each server that lacks the room with that room, its bound and whether it is complete, what is planned
there and the shortfall; each graph node behind it with its kind and name, its units, its figure, what the
figure stands on and another server with the room; each graph node whose partitions are not known; and
each parametrizer with more partitions than its limit. A figure is a full-width number of bytes beside
whether it is only a lower bound, never one without the other. The sums a server's entry shows are
derived in the shared host runtime from the vocabulary's own arithmetic, so no binding adds bytes up. A
command without a warning has absent warnings, never empty ones, and an absent control group or other
server is absent in the host's own way. The registered host property rebuilds the complete warnings from
the views, the JVM and Python properties read them back through JNI and pyo3, and the Ruby and C owner
tests read every bound and basis. The bindings expose no transaction inspection, so the plan behind a
warning is in the text of `DESCRIBE TRANSACTION` there.

`Outcome::domain_memory()` supplies the retained memory report of a described domain. Every native binding
exposes the same facts: what the domain holds in each class of memory; each server with its reading, its room
and each physical memory, or with the reason it gave no answer; each graph node with its request, its plan,
what it holds in all and what it holds on each server, with its own and shared bytes, its limits beside their
use and its connector's buffers; the live branches of each parametrizer with the partitions nobody counted;
and the crowded parametrizers. The shared view joins plans and measurements and derives every sum from the
vocabulary's own arithmetic, so no binding adds bytes up. It keeps three absences apart: a graph node without
a request, a server without an answer and a buffer without a measurement are absent in the host's own way,
never zero and never empty. It leaves out what only the plan of a transaction needs, the runs of equal units
and every single holding, which the text of the command shows. The registered host property rebuilds what
every server holds from the views and compares every other figure with the report. The C, Python and JVM
properties and the Ruby owner test read each fact that `nervix_arbitrary::domain_memory_facts` spells out back
through their own boundary.

`Outcome::state_inspection()` supplies the existing owned `Inspection`. Its state is the
verified `StateInspection`, and its cached JSON is that envelope's lossless serialization.
Bindings retain this owner for flat `Table` (`StateTablePage`: table name, returned row count,
scoped `InspectionColumn` entries with `InspectionColumnScope`, flat schema, verified unparametrized
`InspectionFrame` handles, and opaque continuation), unit/section `Page` (`StateInspectionPage`:
complete counts, unit identity, ordered replicas, captured origin, section and opaque continuation),
and typed `Rejected` (`reason` plus optional `rejection_detail`). They add no second inspection
representation and derive no typed value from display text. A `SHOW WASM PROCESSOR ... STATE` page
uses the unit/section page views, and its units have no sections; the bindings have no typed WASM
views, so its pinned module and each unit's guest-state facts are read from the lossless JSON.

`SHOW INFERENCER ... STATE <table>` returns `header` or `state` through the same flat table views
(`inspection.table()`). Each state field keeps its declared `F32` or fixed-size `ARRAY` type; a
redacted field cell remains redacted. No host adds an inferencer-specific inspection object or
parses a value from display text.

An inspection entity is a domain node, the cluster license or the cluster's waiting operations.
Domain and entity-name accessors are optional: they retain their values for a domain node and are
absent for the other two. The waiting operations' entity kind is `OPERATIONS`, with the typed
`operations` and `waits` sections of `SHOW OPERATIONS`. The cluster license's entity kind is
`LICENSE`. Its summary, quota, capability and transition
sections use the same retained schemas and Row frames, and its JSON preserves that typed entity
scope.

Python and Ruby metadata objects share one inspection owner. JVM unit and section handles lease
the same inspection with immutable checked indices, so closing a parent does not invalidate a
child. `InspectionFrame` retains exactly one verified Row frame and its schema. Its construction
checks schema conformance, clones the shared backing bytes and does not retain the whole page.
Schema handles returned by a frame may outlive that frame.

The Python buffer exporter, Ruby read-only `IO::Buffer` exporter and JVM direct-buffer lease
already used for event bytes also retain inspection frames. Derived slices preserve that owner
after all parent objects close or are collected. These are the session's exact Row/Cell bytes,
with integer widths, float bits, timestamps, nested values, branch identity, null and redaction
preserved. They are distinct from the Arrow IPC exposed by batches.

Refusals retain their typed reason and have no page counts, units or continuation. Empty pages
remain successful pages. Unit classification is `Single`, `Partition` or `Instance`; its optional
index preserves the current unit identity. JVM unsigned 64-bit metadata stays in Java `long`
bits. A continuation remains opaque to every binding;
[State Inspection](state-inspection.md#continuations) owns what it means and when it is refused.

The native owner tests compare complete JSON, exact frame bytes and schema metadata while testing
independent close/GC lifetimes. The host's registered bounded inspection property checks the
complete envelope and shared-frame projection. The one-/three-node public scenarios in
`native_binding_inspection.feature` cover empty pages, refusal, sensitive parametrized pages,
continuation and views retained after session close. Normal pytest, minitest and JUnit suites
also exercise the public classes; their exact member and test inventory is checked by
`just validate-client-suites`.

## Packaging And Build

Artifacts are native to the target that loads them. Canonical recipes build them through the
configured Rust compiler wrapper and place generated files under the configured build root;
`target/client-conformance` is the default. They do not publish to package registries.

| Artifact | Toolchain and preparation |
| --- | --- |
| C ABI | Rust `cdylib`, its checked-in header, and C11/C++17 compilers for the external probes and application suites |
| Python wheel | `just build-client-python`, maturin and pyo3's abi3 for CPython 3.12+; ships typed stubs and `py.typed`, with conformance environments for Arrow integration and bare-wheel loading |
| Ruby gem | `just build-client-ruby`, CRuby 3.3+, headers/shared library and libclang for rb-sys; builds against the loading interpreter's minor ABI, which the loader checks |
| JVM jar | `just build-client-jvm`, JDK 21+ and `javac --release 21`; bundles the target JNI library and Java API, with no preview feature required |

The JVM loader extracts its bundled native library into a private temporary directory.
`-Dio.nervix.client.library=/absolute/path/to/library` selects an explicit file; a jar with no
bundled library uses `System.loadLibrary`. Ruby packaging checks both the extracted archive and a
fresh installed gem. The Python paced driver uses the same package through a release wheel under
`target/paced-simulation/python`; it defines no separate ABI.
[Developing Nervix](developing-nervix.md#prerequisites) owns tool versions and preparation commands.

## Qualification And Observability

The ledger inventories every probe, including the independent Go and TypeScript clients. Every
new binding or probe supplies one-/three-node examples for the three core outlines: typed rows
and operation outcomes; attached clocks and generations; and producer/consumer batch exchange.
The remaining conformance outlines qualify additional surfaces such as upload identity,
restoration causes and C connection policy; their actual runtime rows define their scope.
The `client-conformance` PR label selects the cross-language lane.

Host suites separately exercise each published API in its own framework: pytest, JUnit 5,
minitest, and the C/C++ registered native tests. [Host Suites And Guides](#host-suites-and-guides)
owns their tiers, results, completeness check, guides and placement in CI. A probe's report is not
coverage of every host API, and a public-member reference is not a behavioral assertion.

Registered Bolero batch and field-description properties live with the actual conversion owner:
the shared host's Arrow interface and the C, Ruby and JNI boundaries. A new binding adds its
batch property with matching register, corpus and domain bounds. Runtime protocol models stay
with the Rust client's production owners. Deloxide does not observe the separate host processes;
server diagnostic-image evidence concerns the server processes, not host memory ownership.

Applications observe dispositions, execution references, typed failures, interruption/restoration
events, overflow, endpoint state, credit and submission outcomes. The SDKs carry the row count and
each typed noncompleted row from the same assembled Rust outcome. The endpoint conformance probe
submits two rows to different branches, acknowledges one delivery, rejects the other, and checks
that the reported row index identifies only the rejection on one and three nodes. Conformance
probes print the common report and finish with `PASS` after their required cleanup. Host suite results are
emitted after teardown and checked against exact inventory identities. Server metrics and logs
remain server observations; the bindings add no independent
retry counters or outcome inference. Logs, measurements and qualification reports are recorded
on the owning ClickUp task rather than committed as architecture text.

## Host Suites And Guides

A probe holds every runtime to one report. A host suite holds one library to the behaviour its
guide documents, in its host's own idiom and test framework, and asserts values and failures
rather than report lines. The guide teaches that behaviour to an application developer, and every
example it shows is a test of the suite. Every binding host has both: the Python package, the JVM
library, the Ruby gem, and the C ABI from C11 and from C++17.

| Owner | Responsibility |
| --- | --- |
| `tests/client_conformance/<host>/suite` | One suite per host beside its probe: pytest for `python`, JUnit 5 for `java`, minitest for `ruby`, and the registered test tables of checked C11 and C++17 programs for `c` and `cpp`, each split into a `boundary` and a `cluster` tier |
| `docs/src/client-library-{python,jvm,ruby,c}.md` | One guide per host language under the [Client Libraries](client-libraries.md) index; C and C++ share one |
| `tests/client-suites-inventory.toml` | Every suite test by host, tier and stable identity |
| `scripts/client_suites.py` and its host readers | `just validate-client-suites`, which holds each suite to its binding's public surface, the inventory to the suite sources, the Python stub to the package and every guide to the shared shape; and `check-run`, which judges one tier's results against the inventory |
| `tests/features/runtime/client_suites.feature` and `tests/common/client_suites.rs` | The cluster tier: one outline per host on one and three nodes, the runner's environment, declared scenario actions and the run's verdict against the inventory |

### Two Tiers

The boundary tier needs no cluster. It covers construction, enumerations, builders and readers at
their bounds, Arrow exchange, typed failures from invalid arguments, a connect cancelled from
another thread or ended by its deadline against a listener that never answers, and lifetimes under
explicit collection. `just test-client-<host>-api` runs one host's boundary tier, for `python`,
`jvm`, `ruby`, `c` and `cpp`, and `just test` runs all of them: Python's and the JVM's through
their prepared-run recipes, Ruby's through the `host_suite` test of `nervix-client-ruby`, and C's
and C++'s through the `native_suites` test of `nervix-client-ffi`, which runs each native program
both ordinarily and under AddressSanitizer and UndefinedBehaviorSanitizer.

The cluster tier runs as one outline per host in `client_suites.feature`, on one- and three-node
clusters whose session listener serves HTTPS or HTTP. Its
graph is the conformance graph's shape, and a suite creates what a test changes itself. The
scenario starts the host's runner on a follower when the cluster has one, with the probe's
environment and what a suite needs beside it: the leader's listener to relay a session through,
every node as a seed, the fixture certificate authority and a backup directory. C and C++ run
their sanitized programs. A running suite can ask its scenario for a declared testing-build
action and wait for its numbered confirmation; [Client
Suites](integration-test-lifecycle.md#client-suites) owns that exchange and the run's bounds.
`just test-client-<host>-cluster` runs one host's rows, for `python`, `jvm`, `ruby`, and `c`
for both native hosts, and `just test-client-conformance` runs them beside the probes.

In CI, the ordinary `tests` job runs every boundary tier from prepared artifacts, and the ordinary
scenario shards also run Python's cluster rows from the wheel their archive carries. The JVM,
Ruby, C and C++ rows need toolchains and artifacts that only the `client-conformance` job
prepares, so they run under that label beside the probes. Every runner that starts host
clusters first runs the prepared boundary tiers, so an artifact that fails its boundary tier stops
the run before a cluster starts.

### Results And The Inventory

A runner prints `NERVIX-SUITE <outcome> <identity>` once a test's teardown ends, where the outcome
is `passed`, `failed` or `skipped` and the identity is the test's stable name: a pytest node id
relative to the suite, such as `boundary/test_packaging.py::test_the_package_loads_without_pyarrow_or_polars`,
a JUnit `class#method`, a minitest `Class#method`, or a C or C++ test function. The suite owns the
adapter that prints it: the `Results` plugin of the pytest `conftest.py`, a registered JUnit
`TestExecutionListener`, a minitest reporter, and the native programs' test tables. A line on
standard output serves every framework without another dependency: minitest writes no
machine-readable report without an extra gem, and a C program has no reporter.

`scripts/client_suites.py check-run` judges a boundary run and the scenario step judges a cluster
run by the same rule. Every test the inventory registers for that host's tier ran once and passed,
nothing was skipped, nothing ran that the inventory does not register, and the runner exited
successfully. A test cannot disappear silently, pass by being skipped or run unregistered. Every
identity names one test, so parametrized pytest tests are refused.

### Completeness

`just validate-client-suites`, part of `just validate` and `just validate-ci`, reads each binding's
public surface from its source and names every member that no test of that host references:

- Python: pyo3 classes, methods, getters, renames, enumeration members and registered exceptions,
  with references resolved by a mypy plugin over the typed suite.
- JVM: every public type, constructor, method, record component and enumeration constant of
  `io.nervix.client`, with references resolved from the Java compiler's trees.
- Ruby: every class and method the magnus extension registers, against Prism-parsed constant and
  typed-receiver references.
- C and C++: every function, typedef and enumerator of `nervix_client.h`, against Clang-resolved
  references from both programs.

There is no allowance list: a member a suite cannot reach is a defect in the member or in the
suite. The same check holds the inventory to the suite sources, so every registered identity
exists and every test is registered; holds the Python stub to the package; and holds every guide
to its shape. A reference shows that a test uses a member, not that it asserts all of its
behaviour.

### The Guides

A guide is written for an application developer who has not read the protocol chapter: it
explains how to write the code, not how the binding is built. Every guide has the same sections in
the same order, which `validate-client-suites` checks: Install, Connect, Execute Plexus, Complete A
Statement, Subscribe And Read Rows, Follow A Domain Clock, Read Server Notices, Publish Through A
Client Ingestor, Consume A Client Emitter, Back Up And Restore, Errors, Threads, Cancellation And Deadlines,
Lifetimes And Memory, Arrow Interop, What The Library Does Not Expose, and A Complete Application.
A developer who knows one guide finds the same answer at the same place in the next. The C and
C++ guide shows a C++ example beside the C one wherever ownership differs.

Every code block of a guide is one mdBook include of an anchored test of that host's suite, and
the check verifies that the file is a source of that suite and that it holds the anchor. A
documented call that stops working therefore fails a test, and a guide never shows code its suite
does not run. A behaviour a suite cannot demonstrate is a documentation defect, fixed in the
change that finds it. The guides own host how-to. The manual keeps each host's normative rules and
links its guide, this chapter keeps the internals, and the [Rust Client Library](client-library.md)
keeps the Rust API, with no host section.

### Typing And Packaging

The wheel ships the hand-written stub `crates/client-python/nervix_client.pyi` as
`nervix_client/__init__.pyi` beside a `py.typed` marker, so mypy and pyright check an application
against the package's real surface instead of `Any`. `validate-client-suites` holds every class,
member, parameter name, keyword-only marker and default of the stub to the pyo3 source, and type
checks the suite and the paced simulation driver against it with `mypy --strict`. The JVM's types
are the jar's own Java types, C and C++ read the declarations of `nervix_client.h`, and the Ruby
gem ships no type signatures.

Each host checks its artifact as an application loads it, before its other tests rely on it:

| Host | Packaging check |
| --- | --- |
| Python | Boundary tests load the wheel from `python-bare`, an environment holding the package and nothing else, so it imports without pyarrow or polars, and find its stub and typed marker |
| JVM | The cluster tier's first test starts a fresh JVM under `-Xcheck:jni` that loads the jar without JUnit, an explicit native-library path or a second application library |
| Ruby | Each tier's runner first loads the gem from the fresh `GEM_HOME` its build installed it into, checking its ABI and version, and runs no other test when that fails |
| C and C++ | `just build-client-c-suites` compiles and links the header from C11 and from C++17 with `-Wall -Wextra -Werror -pthread`, ordinary and sanitized, before any test runs |

Installation stays in the recipes: no test runs Cargo, a compiler or a package manager, and
`scripts/scenario_shards.py` packs the wheel the ordinary shards install for Python's rows.

### What Each Instrument Proves

| Instrument | Proves | Leaves to the others |
| --- | --- | --- |
| Host suite | One library behaves as its guide documents, in its host's idiom: values and typed failures, refused subscription and clock restorations with cause/message/wait and subsequent recovery, context managers, try-with-resources and blocks, `__repr__`, `toString` and `inspect`, equality and hashing, optional values, threads and cancellation from another thread, lifetimes under collection, packaging, and a reference to every public member | How another runtime reads the protocol, conversions of generated values, and whether a referenced member's whole behaviour is asserted |
| Conformance probe | Every runtime prints one expected report on one and three nodes: typed rows and operation outcomes for every runtime, the independent Go and TypeScript clients included, and attached clocks, generations and producer and consumer exchange for every binding host | The library surface and host idioms beyond that report |
| Bolero property | A conversion its owner performs keeps every bounded generated value: the shared host's Arrow interface, the C, JNI and Ruby column and field boundaries, the typed inspection views, and the drop, stop, state change and sync report and memory warning views with their Python and Java projections | Behaviour against a cluster |
| Binding owner test | What a live cluster cannot provoke on demand, such as a domain-removed clock end or a settlement whose answer was lost | That an application reaches it through the published API in a separate process |

### Limits Of The Suites

A suite observes only what its graph, its own statements and the declared testing-build actions
provoke. The declared faults refuse the next subscription opening as unavailable or the next clock
attachment as in-transaction on every node, so every host suite reads both refused restorations
live, checks their typed cause, message and wait, a declared retry with its positive length for the
subscription and the end of the session's transaction for the clock, which a session that holds
none sends again at once, and observes recovery. Unused
refusals are cleared in teardown. A domain-removed clock end stays binding owner-test evidence:
there is no public domain-removal statement to provoke it. A passing suite qualifies its host on
the revision it ran; C and C++
sanitizers judge the host programs' use of the ABI while the Rust library stays uninstrumented,
and Deloxide does not observe the host processes. The suites run the libraries the repository
builds; no package registry or asynchronous adapter is involved.

## Guarantees And Limits

All four binding crates reuse one Rust session state machine and one host failure classifier.
Native host objects and borrowed views keep their storage alive under the ownership rules above.
They preserve the Rust client's correlation, recovery, per-row `RATE LIMIT … PAUSE` continuation
and `Throttled`/`NotTaken` row results (with `retry_after_nanos` for `Throttled`), typed values,
and explicit uncertainty.

The surface is blocking. Asyncio, Ruby fiber-scheduler and Java virtual-thread adapters are not
provided. GC timing is not a close deadline. Cancellation is not rollback, restoration is not
durable replay, and retaining delivery bytes does not preserve settlement rights across a gap.
Session limits and exact endpoint grants still bound frames, queued events, rows and credit;
the host adds no alternate admission or recovery policy.

Transaction status/inspection, structured choice lookup and leadership observation are outside
their shared host surface. Read the
Rust library and ledger for the exact supported operations rather than assuming binding parity
with every Rust method. The independent Go and TypeScript probes qualify their recorded subset;
they are not separately maintained application SDKs.
