# Errors And Diagnostics

*Plexus, the Nervix graph definition language.*

Secure random values come from `nervix-crypto`. Its pinned AWS-LC generator returns complete
random bytes or aborts if sufficient entropy cannot be obtained; it has no recoverable entropy
failure to classify as a record, authentication or transport rejection. No default value replaces
an unavailable random draw. Digest computation and the deterministic transport-entropy callback
retain their infallible contracts.

The allowance engine returns `Admission` decisions separately from input and conversion errors.
`WaitUntil`, `NeverAdmissible` and `KeyBudgetExhausted` are ordinary outcomes, not decode failures
or dropped payloads. `QuotaError` identifies invalid rates, bursts, costs, TTLs and horizon ranges;
`AdmissionError` identifies charge shape, monotonic regression, clock range, exhausted visit
sequences and malformed generations. Both retain typed `error_stack::Report` contexts. Key
fingerprints have a value-free `Debug` implementation, and the engine never receives original
key values. Host policy and public message-error mapping belong to the caller.

A typed interconnect request bound to a peer process returns `RequestError::PeerProcessChanged`
when its selected connection lease belongs to another authenticated process epoch. The node,
request, expected epoch and observed epoch remain typed, with the original
`TransportError::PeerProcessChanged` underneath. The refusal sends no request and does not claim
a remote handler rejection; the owner follows a replacement attachment instead.

Native session TLS provisioning fails before a node opens its stores or listeners. Missing
certificate/key paths and TLS files supplied in HTTP mode are distinct application errors. File
reads retain their `io::Error` beneath `TlsMaterialError::ReadFile`, including the certificate or
private-key role; malformed PEM and key mismatch retain the material owner's typed cause beneath
`AppError::LoadGrpcTls`. Reporting renders the full chain without including certificate or key
contents. The [Client Session Protocol](client-session-protocol.md#native-grpc) owns the TLS
listener's startup and rotation contract.

Interconnect TLS construction retains `nervix-crypto`'s `InterconnectAlgorithmError`, including the
exact cipher suite or key exchange group, beneath `TlsConfigError::AlgorithmPolicy`. This checks
the fixed algorithm set without claiming FIPS module validation. Handshake refusals remain typed
rustls failures. Ed25519 key preparation and signing retain AWS-LC's typed cause beneath the
cryptography context; the NATS owner adds its configuration context or hands the complete report
to the driver's authentication callback error, without rendering credentials.

P-256 key generation, PKCS#8 import/export, signing and verification retain AWS-LC's typed
`KeyRejected` or `Unspecified` cause beneath the corresponding `EcdsaP256Error` operation.
Neither these contexts nor the private-key owners' `Debug` output contain key bytes. Digest
inequality is a boolean outcome, and backend FIPS status is a typed observation rather than a
key, signature or authentication refusal.

Client CONFIG validation keeps vocabulary `ClientConfigSchemaError` beneath the registry's
client/domain context. The server's changed-model binding validation runs connector-owned offline
checks before standalone mutation or transaction commit. `OfflineClientConfigError` retains typed
native causes; the AMQP URI parser's string-only refusal is retained as a diagnostic attachment.
Public command projections render the invalid key and client identity without driver values,
including through transaction planning and commit wrappers. Resource resolution, file inspection,
execution admission and cancellation have distinct contexts. Admission failure never claims that a
key failed validation. Rendered WebSockets and Prometheus values retain their owning configuration
errors; the public projection uses their value-free key contexts. Redis's message size refusal
keeps the ingestor's typed range error beneath `OfflineClientConfigError` for `max_message_size`.
See [Connector Contract](connector-contract.md) for the offline boundary.

Kafka's offline check retains `rdkafka::error::KafkaError` beneath `OfflineClientConfigError`.
A native property with an invalid value and an unknown native property both project as
`invalid client config key '<key>'`, beneath the client/domain context. The raw driver description
stays internal because it can quote the configured value. An accepted delegated property without
an explicit public declaration is also confidential in client inspection, which prints `********`.

RabbitMQ's TLS file keys declare `amqps` as their permitted address scheme. The shared schema's
`ClientConfigSchemaError::RequiresScheme` refuses TLS files with `amqp` before file inspection
and commit, naming the key, `addr` and `amqps` without the configured values. The existing
certificate/key pairing refusal remains independent of the scheme check.

NATS authentication retains the maintained NKey codec's typed refusal beneath the existing
length, encoding, user-kind or checksum context, including the original base32 decoding source.
User-kind validation precedes the checksum, preserving the refusal when both are invalid.
Credentials parsing retains the driver's typed missing/incomplete-section cause. Neither chain
renders the JWT or seed. Signing, the credentials file's memory admission and blocking read, and
retryable no-work refusals keep their
existing owners and outcomes; the [Connector Contract](connector-contract.md) owns preparation.

NATS stream metadata is decoded where a program requests it. A malformed acknowledgement
subject retains the driver's parsing cause; a nonpositive sequence or delivery count and an
out-of-range publication timestamp have distinct typed field causes. `IngestMetadataFailure`
shares the immutable typed cause through capture and replay. The host projects it into a validation
row outcome only for a read field, after `FILTER WHERE` and before event-time selection. A delivery
retains its opaque transport acknowledgement independently; a missing acknowledgement remains a
ingestor-attempt failure. A computed Core reply subject
that violates the publication-subject rule instead becomes a per-record rejection before hand-over.
An invalid literal reply subject is refused by registry preflight with `NatsReplySubject` and the
external-name validation cause, before the emitter starts.

An OTEL literal outside its declared field domain is a typed registry mapping issue that names
the signal, key and required constraint. It carries no literal value. A TLS file key with a
plaintext endpoint is a typed client-schema scheme refusal before file inspection, for either
OTLP protocol. Header-pair parsing retains its typed cause beneath the value-free client key
context. Neither path includes configured header values, file paths or endpoint credentials.
The encoder verifies mapped types as a plan invariant; a violated invariant does not become a
repeated connector initialization attempt.

Sentry's offline DSN check retains `sentry_types::ParseDsnError` beneath
`OfflineClientConfigError` for `dsn`, and connector initialization retains that same report
beneath its open context. Public command refusals render the reviewed key context, never the
secret DSN. Its required request deadline uses the shared schema's `MissingRequired` or
`InvalidValue` refusal for `timeout_ms` before initialization.

MongoDB's explicit-seed URL and delegated options are checked by its native parser without
network I/O. Pool query options produce the typed `PoolSizing` outcome naming `POOL SIZE`;
other native refusals retain the driver's error beneath the value-free key context. Its resolved
database is required, and the collection checks the complete namespace budget before opening.
Client initialization also preserves the driver cause of option installation and the validation
ping. Public command refusal projection renders the reviewed key/pool context rather than driver
input.

MongoDB TLS preparation retains `MongoDbTlsError` beneath the client-initialization context
and preserves filesystem, executor and native driver causes. Its contexts name the operation and
certificate/key role without copying PEM contents or configured paths into diagnostic text.
Native client construction is an ordinary blocking call through the node's executor, charged
before the driver reads or parses TLS files. A refused charge, a failed dispatch or a cancellation
stays an initialization failure; a native TLS refusal retains the driver's typed cause beneath its
configuration context, unless it is about what an identity file holds. The driver's error can then
repeat the file, so the [failure of that file](#tls-files) stands in its place.
Explicit files combined with `tls=false` fail offline under the value-free `addr` key context.

The registry's `ConnectorDeclarationIssue::ValueKey` refuses a `VALUES` key its entity cannot write a
value to, at CREATE and ALTER: a MongoDB field name holding a NUL byte, or a Snowflake column name
outside the rule the vocabulary declares for Snowflake names. It names the entity, the key and the
`ExternalNameError` that says what the entity's own rule refuses. Both the key and a refused character
are shown escaped, so a control character is legible in the diagnostic.

The ClickHouse declaration checks a required positive `timeout_ms` and the address/TLS pairing
before inspecting mounted files or opening a client. Missing timeout or HTTPS trust is a
`ClientConfigSchemaError::MissingRequired` or `RequiresKey`; a TLS key with an HTTP address is
`InvalidValue` for that key. These reports name only the key, never its path or URL. A ClickHouse
table locator with an empty or third dot-separated part is an `ExternalNameError` at Plexus Model
construction; no malformed target reaches the insert SQL.

The declared ClickHouse connection keys reject unusable intervals with `InvalidValue` for the
offending key: the HTTP pool idle limit takes positive schedulable milliseconds, and TCP keep-alive
takes representable whole-second intervals expressed in milliseconds. Default values apply only
to omitted keys. `DESCRIBE CLIENT` projects effective configuration through the existing
confidential key policy; a missing client and a failed registry read use ordinary failed-command
outcomes without exposing configuration values.

ZeroMQ endpoint validation keeps the socket driver's endpoint error beneath
`OfflineClientConfigError` for `addr`. Its socket owners keep the shared Boolean parser's
`ClientConfigError` beneath their configuration context for `bind`; a malformed value does not
select a socket operation. Public CREATE refusals retain the key and client identity while the
driver's diagnostic remains internal.

Transaction model preflight adds its operation identity with `change_context` above the registry
report. It does not nest that report in a context field: the ordinary typed report chain remains
inspectable, so command projection can retain the schema's invalid-key diagnosis.

A model run that drops an entity its result still uses is refused with `RegistryError::DeleteInUse`,
which names every remaining user. The decision reads the Models the complete run leaves, before
their graph is built, because the build would stop at the first reference it cannot resolve.

Reingestor preflight reports `RegistryError::ReingestorParametrizationConflict` when a named
output matches an input relay's parametrization. The command error identifies the reingestor,
the parametrization, and both relay names.

The connector blocking limit crosses the typed node-capability setting boundary before executor
construction. A value exceeding the primitive's permit representation returns
`ExecutionConfigError::ConnectorPermitsTooLarge` with the requested count and maximum. The
nonzero value excludes an empty semaphore. The derived thread count and its stack claim also pass
addressability checks before either native pool starts.

Setting construction preserves the definition owner's typed report. `Setting<D>::new` and
`resolve` run the same validation for explicit and default values against typed context; an
invalid default is a failure, and never a replacement value. The vocabulary formats no cause
into a string. [Node Settings](node-settings.md) owns classes, derivations and relationship
checks; [Typed States](typed-states.md) owns the construction boundary.

The [architecture rule matrix](architecture-enforcement.md) records the compiler contracts for
failure signatures, discarded outcomes, canonical panic operations and Option/Result control
flow. Expanding an error projection into an explicit Result branch preserves its complete report,
context and recovery disposition. The source parser reports malformed authored Rust through a
typed path/location context over the original parse cause; rendering includes that cause once.

An emitter has no branch retirement: it is not a part of any branch, so a branch's removal by TTL
or by the limit is no outcome of the emitter's and never NoACKs a row it holds.

Nervix gives a failure its meaning at the boundary that can decide what went wrong. That meaning
travels through the graph as a semantic error and an `error-stack` report. A public edge renders a
diagnostic only after it has made the decision the error permits. Ordinary control outcomes, such
as waiting for materialized state or following a new leader, remain distinct from failures.
The web console applies the same distinction to structured choice lookups: an absent form
prerequisite shows a neutral hint, and stale context offers a fresh request. A failed lookup,
closed session channel, or unreadable reply appears as an alert.
For relay-tab restoration, the console decides from the typed `SubscriptionRefusal`: a missing
domain or relay, or a changed relay schema, ends the tab; other failures retain it for a bounded
backoff. Restoration causes, server diagnostics and retry waits appear only in that tab, preserving
the operator's REPL history. The [Web Console](client-tools-web-console.md) owns the presentation.
Client creation names its choice as a connector and presents the composed Plexus
`<CONNECTOR> CLIENT` head; a missing choice asks the operator to choose a client connector.

This chapter owns the error and diagnostic model across layers: who gives a failure its meaning,
how a report is created, enriched, inspected and rendered, which outcomes are not failures, where a
report ends at a fixed wire, ABI or stored shape, what a diagnostic may say, and how the rules are
enforced. It names the error types of every layer. The contract a failure belongs to stays with the
chapter that owns its subsystem:

| Subject | Owning chapter |
| --- | --- |
| Missing values, distinct semantic states and the boundary that validates them | [Typed States And Validation Boundaries](./typed-states.md#validation-and-failure-boundaries) |
| Row and batch errors of the expression VM, and each function's error contract | [VM Functions](./vm-functions.md#row-errors-and-batch-errors) and [Expression Functions](./filter-map-functions.md#errors) |
| Guest result codes, rejected saved state and failed checkpoints | [WASM State And Recovery](./wasm-state.md#rejected-state-recovery) and [Rust WASM Guest SDK](./wasm-guest-sdk.md#error-handling) |
| Ingestor and emitter failures, per-record outcomes, retry and acknowledgement | [Connector Crates And The Connector Contract](./connector-contract.md#failure-and-observation) |
| Lookup outcomes and which caller owns a failed lookup | [Name Resolution](./name-resolution.md#failure-ownership) |
| Exchange forms, remote failure classes on the wire and relay acknowledgements | [Cluster Interconnect](./interconnect.md#failure-ownership-and-persistence) |
| Durable appends, uncertain writes and a failed consensus store | [Consensus Storage And Replication](./consensus-storage-and-replication.md#appended-batches) |
| Planning, binding and message-error delivery while a schedule is applied | [Execution Plans](./execution-plans.md#failures-guarantees-and-limits) |
| Primitive mode, target and permission rejection; distinctions between verification outcomes | [Execution Primitives](./execution-primitives.md#verification-contracts) |
| Branch-local execution and acknowledgement tracking | [Data Plane](./data-plane.md) and [Data-Plane Concurrency](./data-plane-concurrency.md) |
| Command dispositions, typed rejections and exact recovery | [Client Session Protocol](./client-session-protocol.md#command-dispositions) |
| Planned and actual transaction impact diagnostics | [Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) |
| Stop and drain phases, and the outcomes a stopping node drops | [Shutdown And Recovery](./shutdown.md) |

The Plexus forms for error routes are in [Message Errors](./processors.md#message-errors) and
[Error Routes](./quickstart-error-routes.md).

Emitter ALTER validation belongs to the vocabulary: its typed declared-kind and replacement-kind
failures retain both connector/entity kinds and render their Plexus phrases. The parser constructs
only each destination's own change enum, whose mode change holds that destination's own
publishing-policy enum, so no registry or planner failure represents an impossible entity/policy
pair. Reference validation still rejects a configured client of the wrong
kind; Iceberg reports its declared object-store alternatives and the actual resolved client kind.

## The Report Model

### A Failure Has One Owner

A fallible operation returns `error_stack::Result<T, E>`: a semantic `thiserror` context inside an
`error-stack` report. `E` belongs to the module that decides what the failure means, and the
report around it carries every cause and context the failure gathered on its way to the caller.
The owner extends its existing error type when an operation gains another failure case. A second
type for the same failure would force callers to reconcile two meanings. Values a caller acts on
belong in typed fields, such as a domain, a node, a relay, a revision, or a limit and the size
measured against it; display formatting happens when the result is reported.

### Creating A Report And Adding Context

The owner creates the report where it detects the failure, with `Report::new` over its own
context. An error a library returned enters the same way: `change_context` on the library's result
makes that error the first context of a new report and puts the owner's context above it. Each
outer layer that changes what the failure means then adds its own context with `change_context`,
naming its operation, node, route, branch, placement, or target, and keeps the report it received.
It does not format a cause into a string and then classify that text as a new failure, and it does
not replace the report by a clone of its current context.

A replacement keeps an informative failure beneath its context. For a foreign error this is
`Report::new(cause).change_context(context)`; for an existing report it is
`cause.change_context(context)`. A new outer report and a printable copy of the cause's text
do not preserve that failure. Storage, I/O, decoding and nested reports retain their typed
frames even when the caller needs only the outer context today.

A foreign failure without a standard error implementation still stays typed: the Wasmtime and
byte-quantity adapters own the original library value as a report frame. MongoDB's frame owns the
driver error while rendering only safe operation, I/O-class and numeric-code details. A scoped
benchmark worker's panic retains its original payload behind an ownership wrapper that requires
exclusive access; rendering reads its captured text without acquiring a lock.

A context describes its own failure once:

- It names its own operation and identity and leaves its cause to the frame beneath. `error-stack`
  records the `#[source]` chain of the error a report is created from as frames of their own, so a
  context that also printed its source would name the cause twice in the rendered chain. A context
  with a `#[source]` therefore leaves the source's wording to the next frame.
- It does not repeat an identity a context above it states. The node's report names the node,
  so the contexts beneath it do not, and a node that declares a setting names itself above the
  setting's error.
- It carries no payload value. [Sensitive Data And Observability](#sensitive-data-and-observability)
  states what a context may name.

A source recorded that way is a frame of text: the rendered chain shows it, and a caller cannot
find it by type. A cause a caller must classify therefore stays a typed context of the report, or a
typed field of the context above it, as the resolver's `DnsLookupFailure` is of a RabbitMQ or MQTT
connection error.

Attachments are not contexts, and the rendered chain does not show them. A printable attachment
carries the description a connector or a task gives its own failure, and one reader uses it: an
emitter shows the first printable attachment of a failure as its transient error. Without one it
shows a cause its host names itself, such as a TLS file the node cannot use, and otherwise the
outermost context. A typed attachment carries a value for one consumer, as an emitter attaches
the retry delay its receiver stated for the emitter host to read. Neither replaces a context: a
caller decides from contexts and typed fields.

A Core NATS flush keeps its driver's typed failure beneath `CoreFlushError::ClientFlush`.
A connection change is the separate `CoreFlushError::ConnectionChanged` failure, carrying the
nonzero count whose delivery can no longer be certified. Publication and finish add their own
`EmitterWriteError` or `EmitterFinishError::Flush` context and render the complete report for the
emitter's transient description. An elapsed write still names its configured `timeout_ms`; an
elapsed finish reports the pending count through `EmitterFinishError::Unsent`.

Two failures of one operation stay one report. When a model alteration fails after its domain
paused and resuming the domain fails too, the resume's report is added beside the alteration's and
one context is placed above both, so a caller still finds a leadership loss in either branch. A
report cannot be copied. A failure that reaches several routes or input batches is therefore
reported once, with the union of their acknowledgements, as one runtime event.

### Deciding From A Report

A caller decides from typed data and never from rendered text. Most decisions read the report's
current context. A few look for a typed context beneath it, or call the lookup the cause's owner
provides.

| Caller | Typed data it reads | Decision |
| --- | --- | --- |
| Rust client | `ClientError` as the current context | Recover the session and send the request again, report an uncertain command or upload, or return the failure |
| Shared C binding | `ClientError` as the current context, and the `BackupDownloadError` beneath a failed download | The `NX_ERROR_*` kind of the failure |
| Session edge | `ConsensusError::LeadershipLost` as the current context of a proposal report | A leader redirect in place of a failed command |
| Transaction application | `RuntimeError`'s revision preparation and readiness timeouts as the current context | Apply the cluster state again and retry, in place of failing the transaction |
| Quiesced backup cut | `RuntimeError::ApplicationDeadline` as the current context of its pause's application, then `DomainAlterError`'s pause application and drain timeouts as the current context | The cut's timeout with its active phase, in place of a failure to stop ingestion or a capture failure |
| Live backup cut | The `DomainReadConflict` its comparison of the domain's committed records returns, not the failure of an owner | Capture the domain again; at the end of the budget, the cut's timeout above that conflict |
| Session transaction binding | `SessionTransactionBindingError` as the current context | The `TransactionTakenOver` or `TransactionDetached` disposition |
| Postgres, MySQL and ClickHouse emitters | The driver's SQLSTATE, code or named rejection in the current context | Classify the answer as a record rejection, a transient failure or a misconfiguration |
| Snowflake emitter | The code and SQLSTATE of a failed statement, or those of a refused request with its HTTP status, in a typed context beneath the failure | Classify the answer as a record rejection, a transient failure or a misconfiguration |
| Snowflake emitter | The statement's handle attached to the report of an answer that does not say how the statement ended | Ask for that statement's status next, in place of sending the insert again |
| Connectors that resolve through a driver's DNS hook | `DnsLookupError::find_in` over the causes the driver wraps around the lookup | Keep the typed lookup failure beneath the connection failure |
| Emitter host | The back-off hint an emitter attached to a transient publish failure | Extend the retry delay up to the configured `MAX` |
| WASM runtime | The saved-state verdict of the guest-call failure, an invalid emission, or an exhausted execution limit | The stage the failure is reported under, whether rejected-state recovery starts, and whether the instance is discarded |
| Backup | `SnapshotStagingError::NoRoomNow` among the report's contexts | Give back what the backup staged on every node, ask for the room it needs and start over, in place of failing the backup |

Emitter opening performs only local configuration and TLS preparation. `EmitterLifecycleError`
names suspend, resume and close separately and retains the underlying typed report. A failed resume
is transient and keeps the emitter instance for its next policy attempt. Readiness changes do not
clear pending-work failures; only a successful publish or commit clears the host's task failure.

A materialized snapshot's open takes each section's bytes and its decoder's scratch together
against the node's total. The decoded columns and row
metadata the snapshot keeps are drawn from one state-read share, which the open waits for while it
holds nothing of that class; an open that outgrows its share gives everything back and opens the
container again within the share it needed. A container another node transferred is written to disk
as it arrives and opened from there in the same way. An open holds no section working memory while it waits
for state-read memory. A stored window's input and argument sections declare their shares, and the
window takes both as one charge before it opens either section. Memory pressure therefore delays a
snapshot's read and never fails it or becomes absent or corrupt state. The admission failure left is
a share larger than its whole class, `AdmissionError::ExceedsBudget` beneath
`MaterializedSnapshotError::Admission`, or beneath `WindowSnapshotError::Admission` for a window's
whole share. A processor whose window the node's state-read memory could never hold logs that
refusal beneath `WindowProcessorError::RestoreSnapshotEntry` at every restore attempt, and takes no
input until the pool is large enough; a state inspection of the window answers `reply_too_large`. A
decoder that draws from the share of an operation such as a backup's capture or a restore's
conversion reports a shortfall, which that operation gives everything back for and waits on.

Interconnect rkyv decoders take the room their decoding needs together with the encoded input,
as one charge waited for while the decoder holds nothing else of the class. Their local reports
preserve `AdmissionError` beneath `TransportError`; a nested decoder owns its input charge through
CPU completion even if the enclosing request is cancelled. At request dispatch, a full request
subquota, a request above the whole memory budget, a closed memory budget and a closed execution
pool are distinct `RemoteRequestFailure` variants, which preserve the traffic class and applicable
byte bounds. A full subquota is recognized by `RequestError::is_capacity_exhaustion`. A stream
opening answers 503 for it and for a budget or pool closed because the node stops, and 413 for a
request above its budget; a full memory class answers nothing, because every opening waits for its
room. Malformed archive validation
retains `InvalidPayload` with its complete rendered cause chain.

### Outcomes That Are Not Reports

An ordinary outcome is a typed value, never an error report. Waiting for or skipping a message
whose materialized state is unavailable, following a new leader, a temporary `Busy` or `Suspended`
refusal a producer resends, a settlement's `StaleReference`, a domain clock attachment's
`AlreadyAttached` and every command disposition are results their caller branches on. Each section
below says which outcomes of its boundary are ordinary.

Waiting for a CPU permit or for memory on already accepted data is backpressure. It creates no
runtime error event, reaches no error arm, builds no error record, and sends no negative or
successful acknowledgement. In particular, no error arm can discard data merely because every
permit of a CPU semaphore is held. The owner keeps the data until room frees or its lifecycle ends.
Request admission can still answer with a typed refusal for the caller to present again. An
evaluation failure or a cancelled admitted run retains its existing error handling, and a panic ends
the process ([Panics End The Process](#panics-end-the-process)).

A failure of one row or one record is a typed value in its batch's outcome too. The expression VM
returns the row errors of a batch beside its result, each a `SideError` with its reason and
expression span. An emitter answers a write with the records it delivered, the records it rejected,
each with a structured message error, and at most one infrastructure failure of the attempt, which
is a report; a record in neither list stays unresolved. Parametrization keeps the outcome of
each row. None of these builds a report or formats a message per row: the typed value becomes a
structured message error only where a route's policy reports it, and hot paths do not allocate a
formatted diagnostic when the variant already names the failure. An ingestor poll and a decode are
the exceptions that carry reports. A poll returns the report of each record it could not read
beside the messages it could, so the rest of one external response continues through intake. An
ingest group returns the codec's report for each payload it refuses, with that payload's place in
its batch, beside the payloads it decoded, so the host consumes each refusal as a
[decode rejection](#decode-rejections) while the rest of the batch continues. A refusal for room
judged no payload and is not one of these outcomes. Source-boundary admission follows the source's
hold/refuse contract; after acceptance, CPU and memory pressure waits instead of failing the dispatch.

### Fixed Outcome Boundaries

A report is local to the process that created it. Where a failure crosses a wire, an ABI, a stored
record or a public protocol, the shape on the other side is fixed, and the report is projected
into it exactly where that shape is constructed. That construction is the one place a report's
current context is cloned or its chain rendered into a field;
[Guarantees And Limits](#guarantees-and-limits) lists the contexts that still copy a cause as text.

A byte-stream opening projects an operation refusal into its typed failure class and a rendered
diagnostic at the HTTP response boundary. The requester retains that class beside its own target
and placement context. A materialized snapshot generation replaced between description and fetch
is `NotReady`; a withdrawn assignment is `Unavailable`. The dependency owner applies its declared
WAIT, SKIP or default policy. I/O, malformed framing, length and digest failures remain failed
transfers. The error body keeps its complete cause chain under the response's existing byte and
progress bounds, including when the handler reports no operation class.

Leading empty consensus probes return their matching boundary, conflict or higher vote through
the existing management response. A conflict, higher vote or incomplete acceptance ends that input
before data-stream admission. A management request failure uses the same unreachable-peer error
as a heartbeat; subsequent data-stream setup failures remain transport failures. Neither path
retries inside the adapter or changes the caller's retry gate.

A heartbeat worker accepts a follower answer arriving inside the leader lease, even after one
heartbeat interval, and credits its original sending time. Its management request and worker share
that lease deadline. A timeout or transport failure still becomes an unreachable-peer outcome;
the lease check uses the acknowledged request's sending time. Empty replication
probes retain their shorter soft deadline and existing failure projection.

An ended consensus append input completes normally without a peer operation or a peer error. With
a first request available, stream setup may return the existing typed admission, membership or
transport failure as an unreachable-peer result. The caller's retry gate runs before that setup
attempt, so reporting an immediate local refusal does not create an unpaced retry loop.

| Boundary | Fixed shape | What crosses | Where a report resumes |
| --- | --- | --- | --- |
| Replicated transaction mutation | The Raft response's `TransactionMutationError` | The state machine's typed refusal, cloned from the report's current context when the response is built | The proposer creates a new report from the typed refusal |
| Consensus append stream and its initial prefix check | The stream's wire records and the management append answer | A matching, conflicting or higher-vote answer, or the request error | A rejected or incomplete prefix is returned as the typed Raft outcome before data admission; a failed management request crosses the foreign-error hook with its complete report before becoming an unreachable-peer error |
| Interconnect remote operation | The failure's class and subject, with the answering node's description for an executed failure only | The classified result; the local chain is not serialized | The requester keeps the class beside its own target and placement context |
| Interconnect byte-stream opening | The operation class in the response header and its rendered diagnostic body | A classified operation refusal, or the request failure's complete diagnostic | The requester retains the class with its target context; materialized-state readers reconstruct absence outcomes for the requested placement, while transport failures remain failed transfers |
| Interconnect connection handshake | The answer's refusal | The `PrerequisiteMismatch` the accepting node judged, seen from that node | The dialing node creates `TransportError::RefusedByPeer` from the mismatch, reversed to its own side |
| Remote relay payload refused before admission | The refusal's reason text | The rendered chain | The forwarding node resumes it as `TransportError::RelayRejected` beneath its target context; reconciliation also retains the original send report |
| WASM guest ABI | An integer result code, and the reason on the global-error channel | The code of the guest error's current context, or the rendered chain as the reason of a guest failure | The host creates a guest-call report that holds the code or the reason |
| Structured message error | The record's reference, code, operation, affected fields, time and message | The typed reason that selects the code and a non-sensitive message | The error route receives the record, never the report |
| Session command | The command's disposition, message and diagnostics | The disposition from typed data, and the rendered chain as the message | The client receives a value; the Rust client reports its own failures |
| gRPC and HTTP edges | A status | The status the failure's class selects; a refused credential check names only the refusal | A client classifies the status |
| Shared C binding | The `NX_ERROR_*` kind and a message | The kind from the current context and the rendered chain as the message | The host language raises its own error |

### Foreign Interfaces

A foreign trait that accepts only a standard error receives one that holds the whole report, never
a clone of the report's current context. The DNS hooks hand Hyper, Reqwest, Smithy and MQTT
a `DnsLookupReport`, and the owner's own lookup, `DnsLookupError::find_in`, recovers the typed
failure from the causes the library wraps around it. The node's command-line value parsers return a
refusal that displays the whole chain, because clap prints only the plain `Display` of the error a
parser returns. The consensus store hands OpenRaft's storage traits an I/O error that holds its
`StorageFailure`. `anyhow` remains at integration and tooling boundaries whose caller has no domain
choice to make: the gossip library's transport traits, whose methods return its result type, and
the benchmark load generator.

### Rendering

A report's plain `Display` is its current context alone. Its alternate form, `{error:#}`, is every
context from the outermost to the cause, joined by `: `, as in `failed to start domain 'edge':
node 'node-1' failed to apply runtime revision 7: failed to build domain execution for 'edge':
failed to load lookup 'zips': ...`. Runtime reporting renders every context in the report it receives, using
alternate `Display` (`{error:#}`), including report-bearing tracing fields. A failed command's
message, a runtime event, a negative acknowledgement's reason, a domain's instantiation error, the
CLI's text and JSON reports and the C binding's error message are that chain.

A tracing field records a report as `error = %format_args!("{error:#}")`. The `%error` sigil, and a
`display` field written out, record the report's plain `Display`, which is its outermost context
alone: a warning that a maintenance proposal failed would then say only that a consensus proposal
failed, and not whether the leader could not confirm its lease, lost its leadership, found its log
saturated or could not store the entry. The compiler architecture gate refuses such a field, as
[The Reported-Error Guard](#the-reported-error-guard) describes. The transaction maintenance pass
and the command-history reclamation report a failed commit resume, inactive-transaction expiry,
tombstone removal or history reclamation with that whole chain: at `warn`, or at `error`, once, for
a failure that no retry by the same leader tenure can clear, as [The Leader's
Maintenance](./control-plane.md#the-leaders-maintenance) describes.

Reports remain typed until these reporting decisions; sensitivity rules continue to apply to every
context. A boundary renders a failure once and reuses the text: an error arm that fails
renders its report once and uses that chain in both its runtime event and its negative
acknowledgement. Clock arithmetic and attachment, ingestor cadence and lifecycle, Kafka partition
inspection, relay dispatch and acknowledgement delivery, and state checkpoint publication and
replica catch-up preserve their causes at those boundaries. Nested message-error construction
reports retain the VM or Arrow cause.

Three renderings are not the whole chain, each by its owner's decision. An ingestor's transient
status shows the most specific cause of an ingestor failure, because the connector contract's own
context names only the operation that failed. An emitter's transient status shows the description
its emitter attached, which for the HTTP emitter is the description of the whole chain. A failed
consensus proposal's message is its context followed by the storage or Raft error beneath it. A
node and the benchmark command return their report from `main`, so the process that exits with it
prints the report's debug form: every context, with its attachments.

The most specific cause of a TLS file the node cannot read is the operating system's reason, which
names no file. An ingestor's status therefore shows the file and then that reason, such as
`failed to read TLS CA certificate '/etc/nervix/ca.pem': No such file or directory (os error 2)`.
So does the status of an emitter that attached no description of its own. A file the node read and
found damaged has no cause beneath it, and both statuses show the file with the kind of its damage,
as [TLS Files](#tls-files) describes.

```mermaid
sequenceDiagram
    participant Client
    participant Session as Session edge
    participant Registry as Registry decision
    participant VM as VM frontend
    Client->>Session: Submit statement
    Session->>Registry: Validate semantic Model
    Registry->>VM: Compile expression against schema
    VM-->>Registry: Typed failure with expression span and kind
    Registry-->>Session: Report with owning node and route context
    Session-->>Client: Failed command with diagnostic and source span
```

Connector inspection renders configured error-policy expressions through the same canonical owner
as Plexus output. A canonical-rendering failure remains `CanonicalPlexusError` until the command
response boundary; `DESCRIBE INGESTOR` and `DESCRIBE EMITTER` return that failure instead of a
partially rendered description.

## Ownership And Propagation

### Layers

Dependencies point inward, and so does error ownership: a layer names the errors of the layers
inside it and adds context above them, and no inner layer knows how an outer one reports. The
subsections after the boundary table follow this order.

| Layer | Error owners | What their callers receive |
| --- | --- | --- |
| Primitives | Modeled adapters keep the error types of the library they stand in for, such as the watch channel's `RecvError` and `SendError` | The library's own error shape, never a report |
| Vocabulary | Model alteration errors, `CanonicalPlexusError`, `ArchivedCountError`, `DurationTextError` and the name and value errors of the shared types | A report that names the Model, field or value refused, with nothing above it yet |
| Language | `ParseFromSourceError` for the lexer and parser, `FormatError` for the formatter | A report whose context holds the stage, the rejected text and every diagnostic's byte span |
| Engines and infrastructure | The VM's `CompileError`, `RuntimeError` and row errors; `UdfError`; `JaqProgramError` and `JaqFormatError`; `CodecError`; the WASM `ProtocolError`, `GuestError` and `WasmGuestError`; the connector contract's `IngestorError`, `EmitterOpenError`, `EmitterWriteError` and `EmitterFinishError` above each connector's own errors; `ConsensusError` and `StorageFailure`; the interconnect's `TransportError`, `RequestError` and `RemoteOperationFailure`; `DnsConfigurationError` and `DnsLookupError`; `AdmissionError`, `BufferGrowthError` and `ExecutionError`; `ArchiveWriteError` and `ArchiveReadError` | A report, a typed per-row or per-record outcome, or a typed class of a remote result. An engine decides nothing about the graph, so its errors name no node policy |
| Decisions | `RegistryError`, `RelocationPlanError`, `RestorePlanError` and `TransactionPlanningError` | A report that names the node, route, operation and fields of the refused model or plan |
| Data plane | `RuntimeError` above `ExecutionBuildError`; `IngestorStartError`, `EmitterStartError` and `GeneratorError`; `PlannedGeneralError`, `RouteOutputError`, `RelayProcessorError` and the other node contexts; `RelayRefusal` beneath a forward a relay refused; `RuntimePersistenceError`; the domain clock's `DomainClockAccessError` and `DomainClockWaitError` | A report for the node's policy, with the acknowledgements of the work that failed, or a structured message error for a route |
| Control plane | `AppError`, `DomainAlterError`, `BackupError`, `RestoreRefusal` and the transaction and lifecycle errors | A report the session edge turns into a command result |
| Edges | The session service's `GrpcAuthenticationError`, `SessionTransactionBindingError` and `SnapshotEncodingError`; `ClientError` and the Rust client's `DomainClockReadError`; the CLI's and the benchmark command's own contexts | A command disposition, a status, an `NX_ERROR_*` kind, or the rendered chain |

A window route compilation failure retains its compiler report beneath
`RegistryError::WindowRouteCompile`, which names the domain, processor and output relay.
`WindowRouteCompileError::CollectionArgumentNullable` names the collection function and directs an optional
argument to `coalesce`. `RegistryError::WindowCollectionMissingBound` names the same route and
function when neither a message width nor a state limit bounds retained collection.
The fixed form's bound refusal names its authored `WIDTH` and directs duration or combined
windows to `COLLECT_VEC`; an intrinsically unrepresentable fixed dimension keeps its typed
compiler cause. A retained-count disagreement fails before gathering through the window's
existing emission-failure owner.

State inspection and WASM reset resolve `BRANCH KEY { field = literal, ... }` through the shared
`StateBranchSelection` vocabulary before reading or resetting state. Its typed
`StateBranchSelectionError` names the branch key when its fields do not match the declaration.
A literal-type refusal also names the affected field and its exact required type. Neither
diagnostic includes a key's value.

The WASM reset coordinator keeps a remote owner's `RemoteOperationFailure` as a report cause
beneath its action context. An unpublished preparation failure has `Prepare` context, an abort
failure has `Abort`, and a preparation or activation after publication has `CommittedNotUsable`.
This preserves the owner's refusal in the rendered chain without reporting an unpublished
generation as committed. Successful replies build no failure context.

### Boundaries

| Boundary | Failure meaning it owns | What its caller can decide |
| --- | --- | --- |
| Vocabulary Models and the execution-graph description | Alterations the stored Model refuses; invalid placement members, inferencer tensor schemas, and upload identities; values canonical Plexus cannot spell; and execution-graph encoding or decoding | Refuse the command and keep the stored Model unchanged, or report which statement or graph could not be rendered or decoded. |
| Plexus language and formatter | Source text the lexer or parser rejects, with the stage that rejected it, the rejected text, and every diagnostic's message and byte span; statements the formatter cannot render, and formatted output that does not reparse to the statements it came from | Report the stage and underline each diagnostic in the text that was submitted, or leave a file unchanged and report the formatter defect. |
| Arrow record and batch layer | Schema, field, column, row, and batch construction or decoding failures | Reject a malformed batch or a field operation without inventing a replacement value. |
| Bounded execution | A memory charge larger than its whole class, or taken from a class that closed because the node stops (`AdmissionError`), a budgeted buffer that would pass its operation's limit (`BufferGrowthError::LimitExceeded`), a closed pool (`ExecutionError`), and a job that stopped at a `Cancelled` check because its caller stopped waiting | The job's owner maps each to its own typed outcome. A full memory class or held permits are never a failure: the executor's budgets and semaphores are backpressure, so every charge waits for room and every job waits for a permit in FIFO order, requests included, with nothing bounding how many wait, and whatever feeds the waiting work is held back meanwhile. A caller bounds the wait by its own limit (a statement's deadline, an HTTP body's deadline, an interconnect request's deadline) or by dropping it, which gives up its turn. Work that already holds part of a class never waits for more of it: it takes its whole working set as one share up front (`Executor::reserve_allowance`, `Executor::within_allowance`), and a charge its share has no room for fails at once with the share it needs (`Shortfall`), so its owner gives everything back and runs it again within that share, waited for while it holds nothing. An optional extra the work goes without when its share has no room for it now, such as a row after an inspection page's first, takes `Executor::try_reserve` or `Reservation::try_grow_to`, which never record a shortfall, so the work's own answer without the extra stands and it does not run again. A synchronous job whose buffer finds its class full does the same (`BufferGrowthError::NotCharged` with the `Shortfall` beneath it, `Executor::run_growing`). None of these reaches a caller as a refusal: an endpoint body, a client batch, an inspection, a request one node sends another and its answer, an ack resolution, a checkpoint, a state transfer, a backup cut, a restore conversion and an Iceberg commit all wait, and an answer whose caller ends its exchange or passes its deadline gives back its place and its charge. A processor task's restore of its branches waits for its permit and room too: its executor handle tells the task while the restore waits. The task can answer a checkpoint or inspection during the wait. A handover with queued input waits for the restore and processes that input before handing over ([Restoring Processor Branches](./shutdown.md#restoring-processor-branches)). A claimed key's branch build and a new key's branch build wait the same way beside the task's commands, and neither is refused and tried again later ([Control Commands Beside Data Work](./data-plane-concurrency.md#control-commands-beside-data-work)). A materialized snapshot's open waits for room for each section and for the state-read share it keeps, rather than answering an inspection as not ready or failing an installation. An Iceberg commit that waits for room shows the wait as its emitter's transient status until the charge is granted. A job's panic is not one of these outcomes: it ends the process before its caller hears of it ([Panics End The Process](#panics-end-the-process)). |
| Expression VM frontend and runtime bridge | Invalid expression scopes, types, sensitivity, compiled program inputs, and evaluation failures | Refuse a model during validation, or classify an affected row or batch during execution. [VM Functions](./vm-functions.md) owns execution detail. |
| Stateful processors | Branch-local deduplication, ordering, window, correlation, inference, and WASM execution or state failures, and a processor task's restore of the branches its lifecycle checkpoint names (`ProcessorBranchTaskError`) | Apply the processor's message or node policy, or fail a checkpoint and its held acknowledgements. A restore that fails installs no branch and stays pending: it waits for what can end its failure, the node's next published state assignment or installed lifecycle, or the word of its partition's owner on a key that a change of the partition count moves to the unit, and a failure that nothing on the node announces the end of is reported once and not tried again on this node. Meanwhile the task holds its input and refuses a lifecycle checkpoint or guest-state reset with `BranchesUnrestored` until an attempt succeeds. [Shutdown And Recovery](./shutdown.md#restoring-processor-branches) owns that sequence. |
| Connector crates and host | Integration-specific configuration, decoding, external ingestor and emitter outcomes; host-owned routing, retry, flush, and acknowledgement failures | Separate a record rejection from an ingestor or emitter failure and follow the configured retry or acknowledgement contract. [Connector Crates And The Connector Contract](./connector-contract.md) owns those contracts. |
| Materialized state and lookups | Dependency resolution, field and schema checks, defaults, lookup evaluation, snapshot opening, and state exchange | Use a declared absence policy only for unavailable state; report a genuine failed read or invalid state. |
| Ingest grouping and relay batching | Route grouping, branch-key construction, Arrow batch assembly, relay admission, and delivery failures | Keep the affected branch and fail or retry the correct in-memory attempt. |
| Client ingestor endpoint | Whether a submitted batch is a canonical Arrow IPC stream of the input schema (`ClientBatchError`), whether the node had capacity to validate it, and how its acknowledgement root resolved | Answer the batch as not admitted with its defect or a temporary refusal, or with its terminal outcome, and end a producer with the reason its attachment ended. |
| Registry, placement, and planning | Invalid domain models, references, capabilities, branch relationships, flush contracts, schedules, and placements | Reject the command before activating an invalid graph or refuse a relocation plan. |
| Runtime installation | A committed revision this node cannot plan or apply, a domain execution it cannot build or change (`RuntimeError::BuildDomainExecution` above the `ExecutionBuildError` step that failed), and ingestors that do not start once their revision is prepared | Plan the retry of each domain from the schedule its execution runs, and report the whole chain with the failed command, the domain's instantiation error and the runtime event. |
| Backup archive format | Records that do not encode or exceed their size limit, and archives whose structure, record headers, record values, section lengths or digests do not match what the manifest declares | Refuse to write an archive, or refuse a whole archive naming the section and the check that failed. |
| Restore planning | Archives a restore cannot apply to the cluster: the wrong scope, a domain the archive lacks or the cluster has, an archived user the cluster has under `ON EXISTING USER FAIL`, resource versions the archive does not hold consistently, models that bind no restored version, and archived branch keys that are not keys of the parametrization their restored entity declares | Refuse the restore before it changes anything, naming the domain, user, resource, version, or model, or the archive section, entry, entity, parametrizer and field of the key. |
| Interconnect | Authentication, framing, limits, transport, and the class and subject of a remote operation failure | Distinguish a transport failure from a peer's rejection, absence, unreadiness, or executed failure. |
| Deadlock detector and diagnostic run | A detector that cannot be installed or is installed twice (`InstallError`), a diagnostic run that cannot install it or record its starting evidence (`DiagnosticError`), and evidence that does not encode, decode, fit its bounds, write or read (`EvidenceError`) | Refuse to start a diagnostic process, or refuse a whole evidence file naming the check that failed. A deadlock finding is not one of these errors: it is a diagnostic result that ends the process with its own status. |
| Native client and its edges | A call that could not connect, was refused or cancelled, was answered outside the protocol, or lost its session (`ClientError`), above the transport status, the codec's report, a local archive's I/O error, or the failure that left a command or upload uncertain | Retry, recover the session, recover an uncertain command or upload by its reference or identity, or display the whole chain; the CLI and the C binding classify from the current context. |
| Control plane and public edges | Transaction and lifecycle results, command dispositions, session diagnostics, and HTTP response selection | Return a recoverable command outcome or an appropriate response to a client or operator. |
| Architecture audit tooling | An incomplete matrix, failed Git operation with its arguments and exit status, malformed UTF-8 text, provenance or candidate projection, unsupported GitHub origin, exhausted GitHub read attempts, or report I/O/JSON failure (`nervix_ratchet::error::Error`) | End the command with a nonzero status. UTF-8, I/O and JSON causes remain beneath typed contexts. Captured Git/GitHub stderr is a typed external diagnostic cause beneath the audit operation, so the CLI's full-chain rendering retains every failed-read diagnostic at the `lint audit` boundary. Suggestions in a completed report are review evidence, not errors or enforcement decisions. |

CLI stream readers classify their typed outcomes before choosing an exit status. A dedicated
subscription observer completes when its subscription ends; a terminal `SessionClosed` fails it.
A subscription-reader task failure keeps its `JoinError` beneath the CLI's
`SubscriptionEventReader` context. A clock read that fails while restoration remains possible
prints the complete report in its continuation notice and reads again. A terminal clock failure
keeps the client's report beneath `ClockEventRead`.

Forced ownership installation retires changing relay channels before its dispatch fence waits.
The remote delivery owner maps an unconfirmed admission through its existing typed delivery failure
and fails the record ACKs it retained, rather than reporting successful processing or a
codec/message error. The acknowledged ingestor can then retry through the newly published route. An
admission the former owner confirms as cancelled is the typed outcome that no owner admitted the
rows and none can any more: it fails nothing, and the producer delivers the rows through the newly
published route itself. An already admitted result keeps its record-ACK obligations; uncertainty can
produce replay duplicates. Cancellation reconciliation asks the former owner again until it answers,
membership removes it, or the delivery's admission bound passes, independently of the entity gate
deadline. [Cluster Interconnect](./interconnect.md#cancellation-and-branch-changes) owns the
admission verdict and [Execution Plans](./execution-plans.md#incremental-changes-and-rebuilds) owns
installation and publication.

### Cluster Availability Reports

`SHOW CLUSTER STATUS` keeps gossip visibility and effective member unavailability separate. A Raft
member missing from the raw live gossip set gets a visibility warning. Its unavailable-member
warning comes from the cluster's effective availability snapshot, which retains an established
peer while its health observation still bridges a gossip lapse. The reason names application
health when that owner excludes the peer, or Chitchat when gossip excludes it after the retained
observation ages out. A client observing the warning therefore sees the same availability owner
that controls member removal. The report is an observation; the mutation checks availability again.

### Vocabulary Models

The vocabulary is the innermost owner, and its Model operations report the same way. An alteration
is applied to a copy of the stored Model, which replaces the original only when every operation
succeeds, so a refusal leaves the stored Model unchanged. Each refusal names what it refused in
typed fields: the field, input relay, route target, or materialized dependency, or the stored and
requested names when an alteration targets another Model. An ingestor alteration whose head names
another connector and entity than the stored ingestor reads is refused with both typed kinds, which
its message renders as their phrases, such as `the stored ingestor reads HTTP ENDPOINT, so ALTER
KAFKA TOPIC INGESTOR cannot alter it`. A Pulsar `SET START AT` on a provisioned subscription is a
typed vocabulary alteration refusal; the existing definition and broker cursor are unchanged. A
`DROP` of an option the stored Model does not write is refused with the entity's kind and the
option's keywords in typed fields, and `SET CLIENT` on an entity that names no client with its
kind. An envelope change is checked by the envelope itself and reported as a typed
`EnvelopeDeclarationError` beneath the alteration's envelope context: a clause or properties the
entity does not declare, a `DROP` of a clause or of properties the envelope does not write, an empty
`SET PROPERTIES`, or a result whose keys the declaration does not admit, the envelope left as it
was. A construction change that does not apply, such as a
`DROP SET` of a field the construction writes twice or a `DROP INVOKE` past its last call, is
reported as a typed `ConstructionAlterationError` beneath the alteration's own context, which names
the route's relay for an ingestor. An emitter's `SET ON CONFLICT` keeps the destination's typed
conflict-clause error beneath a context naming its entity, since the clause is checked against the
stored `VALUES` mapping where the alteration applies.
A fixed count above one beside a Pulsar subscription `TYPE` that reads through one consumer is the
vocabulary's typed `UnmetInstancingRequirement`, which names the entity, the count, the types the
`PULSAR TOPIC` declaration requires for it and the type the statement writes. The grammar raises it
on a statement it reads whole, a `CREATE` or a `SET FROM`, and the registry raises it beneath
`IngestorInstancingError::Requirement` for an alteration of one part, such as `SET TYPE`, so every
alteration leaves the stored definition unchanged.
An input, route, or dependency operation
that junctions, deduplicators, reorderers, and reingestors share is reported in the altered
processor's own error where it is detected, so the report begins at the failure rather than at a
conversion. Canonical Plexus rendering refuses only a value the language has no spelling for: a NaN or
infinite `F64` literal, which the error carries, or a codec declaration its wire format cannot
express, such as encoding rules on `SYSLOG` or a JAQ-transformed format without a program, which the
error names by codec. The execution-graph description keeps the JSON encoder's or decoder's error
beneath its own when the public wire form cannot be written or read. It keeps a typed columnar
JSON writer error beneath a named codec encode failure. Unsupported columns and invalid string
offsets fail batch preparation with the codec name. A required null, and a duration its field's form
cannot write, identify their field and the row being written, inside a list too; write failures
retain their source without quoting a payload value. Registry planning keeps an
alteration's report beneath its invalid-model refusal of the named Model, and the refusal quotes the
rejection's message, so a failed `ALTER` shows the same reason the vocabulary gave. `SHOW CREATE`
answers a Model canonical Plexus cannot spell with a fixed diagnostic.

### Plexus Language And Formatter

Plexus reports an invalid [option name](architecture.md#names-inside-option-blocks) at the key.
For example, `TIMEOUT_MS = 5000` in an HTTP client's `CONFIG` points at `TIMEOUT_MS` and shows
`timeout_ms` as the accepted spelling. The grammar refuses unknown names, wrong case, misplaced
client keys, and quoted forms the block does not allow. Where a name may appear only once, the
grammar reports a repeated unquoted name at the second occurrence. The registry still validates
the complete Model, including required settings, value types, compatible combinations and
whether a client supplies what the graph node needs. Driver and resource checks retain their own
value and binding diagnostics.

MQTT QoS refusals identify the supplied number, its source span, and the levels both sides accept,
through the one `QOS` clause the two statement families share. An MQTT ingestor `ACK` mode outside a
persistent session at QoS 1 or 2 is refused with the mode underlined and the session and QoS the
statement writes named beside the required pairing. An MQTT emitter's mode beside a quality of
service it does not pair with is refused the same way. A refused `ON QUIESCE SUSPEND` identifies
`SUSPEND` and its required `SESSION PERSISTENT` pairing at `QOS 1` or `QOS 2`. Completion offers the
delivery and quiesce modes the written session and QoS keep, so a statement that follows completion
reaches none of these refusals: a clean session or QoS 0 offers `NO ACK` after an ingestor's `MODE`,
and `BUFFER` and `DROP` after `ON QUIESCE`, and an emitter's `MODE` offers only the modes its written
quality of service pairs with. A grammar branch those choices close names nothing a statement could
write, so a diagnostic lists only what the open branches expect, and says `something else` only where
none names an item.

The language layer reports rejected source the same way. Lexing and parsing each create the report
at the stage that failed, and its context names that stage and holds the rejected text with every
diagnostic's message and byte span into it. A batch of statements is lexed once and each statement
is parsed from its own run of those tokens, so a diagnostic indexes the whole submitted text
wherever in the batch the rejected statement starts. The session edge turns the stage into the
failed command's `lex error` or `parse error` message and passes every span through unchanged, so a
client underlines it in the text it sent. A statement grammar reads an expression it embeds from
the statement's own tokens, with the grammar a standalone expression uses, for as long as that
grammar can go on, and its next clause begins where the expression ends. Where the expression
cannot begin at all, the diagnostic expects the placeholder the clause names, such as
`where_expression`. Where the expression goes on with a token and then fails, the statement reports
the expression grammar's first diagnostic at the tokens of the statement where it failed, with the
message the standalone reader gives the same text. Where a complete expression is followed by a token
no clause of the statement expects, the statement reports that token with its own expectations. An
unfinished expression retains the expression grammar's semantic expectations for function names,
invocations, qualified fields and assignment targets. These expectations keep the statement's
token positions and participate in its composed grammar. Completion resolves functions in the
selected connector scope and metadata fields from that entity's declaration; the diagnostic keeps
the expression reader's expected tokens and found token. Ordinary clause continuations still
belong to the surrounding statement grammar. A caller that owns a larger operation adds its own
context above the language's report instead of copying the diagnostics into its error: splitting a client batch reports
that the batch could not be split, and the formatter reports a source that did not parse, the line
of a statement the vocabulary could not render, or a rendering defect whose output changed meaning
or no longer parses. The formatter's command line reads the language's report beneath its context
to draw each diagnostic over the whole file at its line, and writes a defect as the report's whole
chain, ending with the cause the vocabulary or the reparse gave.

### Expression VM, UDFs And Jaq

The expression VM returns reports for compile, batch, and runtime failures. `CompileError` keeps
its typed diagnostic code, stable code spelling, operation span, and safe message; validation adds
the model and route context without losing that cause. Roto setup returns `UdfError` reports and
Roto's VM injector returns runtime reports, so a failing Arrow operation can remain in the chain.
Jaq returns `JaqProgramError` or `JaqFormatError` reports for compilation, evaluation, and format
conversion, and each names its failure once. `JaqFormatError` names the format and whether a payload
was decoded (`Decode`) or encoded (`Encode`); the reader's, the writer's or the value conversion's
own error is the frame beneath it, never a copy of its text in a field. A CBOR byte string, which
JSON cannot hold, renders as `failed to decode CBOR payload: jaq output contains a binary string,
which is not valid JSON`. A failure with nothing beneath it is a variant of its own: a payload that
holds no value (`NoValue`) or more than one (`MultipleValues`) where one is read, and a `RAW` value
that is not a string (`RawRequiresString`). No context quotes the payload: the YAML reader's error
quotes a scalar its tag cannot type, so `YamlScalarTagConflict` stands beneath `Decode` in its place
with the scalar's position and tag. `JaqProgramError` keeps the error of a JSON value that cannot
become a program's input or state beneath `InputConversion` or `StateConversion`, and a jaq value
with no JSON form keeps the UTF-8 or number-parse error beneath `InvalidJsonText` or
`InvalidJsonNumber`: their typed fields carry the position for a caller, and only the error beneath
states it in the rendered chain. Its `Compile` and
`Eval` variants carry jaq's own description as their reason, with nothing beneath them, because
jaq's compiler and evaluation errors borrow the program text or hold jaq values and implement no
error trait; an evaluation's description can quote the values the program failed on. A codec or
runtime caller retains that report under its operation context. VM row
errors remain typed values in the batch outcome and are formatted only when a message error is
reported; this conversion does not turn them into report allocations per row.

A compile failure fails validation or binding as a report. An evaluation failure of one row is a
row error in the batch's outcome, which the route's error arms receive as a message
error with the `evaluation` class, and only a failure of the batch as a whole is a runtime report.
[Row Errors And Batch Errors](./vm-functions.md#row-errors-and-batch-errors) owns which failure is
which.

Binding a lowered program on a node returns a `RuntimeVmCompileError` report that names the
program and its node: a filter, a FILTER-MAP route, route parametrization, a WASM output
construction or its refused `INVOKE`, and a generator output. The lowering, `LOOKUP_HASH_MAP`,
materialized-state binding or VM compile failure stays beneath it. The binding names no domain;
its caller adds that context above it, as the processor plan, the entrypoint binding, and an
emitter's or generator's start do.

### WASM Guests

The WASM FlatBuffers decoder reports protocol failures with their verified payload cause. It checks
the complete header length before reading the identifier; a truncated header returns the typed
length or identifier error even when its size prefix matches the received bytes. The Rust
guest SDK retains that report beneath its envelope or snapshot meaning, and its `Processor`
callbacks return guest-error reports. It renders a failure only when returning an ABI code or
global-error reason; rejected snapshot bytes and rejected application state keep their distinct
codes and text. The host retains a typed guest-call cause beneath the failed operation, so its
runtime caller can still distinguish a resource limit, invalid emission, and a saved-state verdict
without classifying a rendered string. [WASM State And Recovery](./wasm-state.md#the-save) owns what
a failed callback or save does to the inputs it held and to the branch's state.

The reset coordinator preserves the typed `ConsensusError::LeadershipLost` beneath its publication
error. Transaction application inspects that cause before rendering a diagnostic: authority loss
leaves the durable reset step applying in both its first attempt and recovery. Other preparation,
storage and publication failures keep their terminal failure behavior. A rendered message is not
used to decide whether a reset can resume.

A guest export answers the host with an integer, and the SDK renders a guest report only there. A
guest's own failure puts the rendered chain on the global-error channel, latches the instance's
error state and returns the error-state code; a panic latches the same state with the panic's
reason. Any other guest error returns the code of its current context: an invalid size, an access
out of bounds, an uninitialized guest, an Arrow IPC failure or an envelope protocol violation. A
saved state the guest refuses returns one of two codes of its own, for snapshot bytes it cannot
decode and for application state it rejects, and reports its reason on the same channel without
latching, because the host discards an instance whose restore failed. The host turns each answer
into a typed guest-call cause: the code of an export, a global-error reason, a trap, exhausted fuel,
an exceeded memory limit or an invalid emission. [Rejected-State
Recovery](./wasm-state.md#rejected-state-recovery) owns what the host does with each verdict, and
[Error Handling](./wasm-guest-sdk.md#error-handling) what a guest author returns.

Ownership preparation of a stopped WASM domain carries its validated durable checkpoint inventory
without guest execution. A stopped clock is ordinary passive state, not a missing-checkpoint
failure or a reason to reset guest state. Guest restore failures are classified when the running
revision restores the save under the active clock at `START`.

### Codecs And Ingress

Before a schemaful codec is accepted, the registry refuses a wire field that cannot carry its
internal field with `RegistryError::IncompatibleSchema`, naming the codec and the field: a type
mismatch, an AVRO array nested to another depth than the internal `ARRAY` and `VEC` levels, a
`DATETIME` or `BYTES` value or list element that travels as text without its `ENCODE` rule, a
`DURATION` value or list element without a duration rule its wire type carries, or a `BASE64` rule
on bytes the format carries natively. A rule whose field's innermost elements are not
of the rule's type is the registry's `InvalidModel` refusal of the codec.

A codec unable to carry a `DECIMAL` reports `RegistryError::CodecDecimalField` with the field's
name. A store's refusal is its declared `RejectedType`, and an expression's is the VM's compile
error. When a WASM guest generates an oversized decimal value, the output route's
`ON VALIDATION ERROR` arms receive the row and the name of the field. A Roto decimal operation
that overflows reports a row error with code `overflow`.

Codec compilation, decoding and encoding return `CodecError` reports. The codec context names the
codec, and the field when one is at fault, and the typed reason stays beneath it: a
`CodecContractError` for a declaration or use the wire format does not support, such as a missing
wire field or `ON INGESTION` program; a `FieldDecodeError` or `FieldEncodeError` for a value that
does not fit its field; a `SyslogDecodeError` or `SyslogEncodeError` for a syslog frame; the Arrow
builder's `RuntimeSchemaError`; or the CBOR, Avro, simd-json, protobuf or UTF-8 error that failed.
Schemaful CBOR rejects a tagged item, a non-text map key, and a duplicate map key with a typed
`FieldDecodeError` beneath the codec and field context. A `DURATION` its rule cannot read carries
`RuntimeSchemaError::DurationValue` with the conversion's `Iso8601Refusal` or `ReadRefusal`
beneath, and one its rule cannot write fails its own row with `FieldEncodeError::DurationWrite`, or
the JSON writer's `JsonWriteError::Duration`, above the `WriteRefusal` that names the unit; neither
report holds the value. A CBOR value that cannot fit an internal
Arrow field carries `RuntimeSchemaError::CborValueTypeMismatch` with its CBOR kind and expected
internal type. CBOR header inspection retains a typed read, syntax or depth cause if it cannot
finish on a payload the value decoder otherwise accepts.
An unfolding payload keeps the report of the message that failed and names its zero-based input and
output position after it. The ingest group returns that report unchanged. An ingestor host and an HTTP
or WebSocket endpoint render the whole chain once as the message of the decode rejection that
replaces the refused payload, described in [Decode Rejections](#decode-rejections). A lookup line
keeps it beneath the line it failed on, and an emitter keeps it beneath the record it rejects or the
encoding it could not start. The rendered chain reads as the codec
diagnostic did before: `codec 'events_codec' failed to parse field 'user_id': ...` followed by the
Arrow builder's own reason. A codec that fails to compile while a domain execution is built keeps its
report beneath `RuntimeError::BuildDomainExecution`, which names the domain. A codec failure whose
parser or writer error is its `#[source]`,
such as a simd-json, CBOR, Avro, protobuf, I/O, UTF-8 or timestamp error, leaves that error out of
its own message: `error-stack` records a context's source as the frame beneath it, so the rendered
chain names each cause once.

A JAQ-native codec names only itself and keeps the jaq report beneath, which names the format and
the reader's or writer's failure: `failed to parse payload for codec 'events_codec': failed to
decode JSON payload: byte offset 12: value expected (input value 0)`, or `failed to encode payload
for codec 'events_codec': failed to encode TOML payload: ...` beneath the emitter's record. A
program that does not compile, fails or yields a value with no JSON form keeps its
`JaqProgramError` beneath `InvalidJaqTransformation` or `JaqTransform`, and a decoded protobuf
message that cannot become the program's input keeps it beneath `ProtobufJaqInput`. An `ON
INGESTION` evaluation failure is the exception: `JaqIngestionEvaluation` keeps the report out of the
rendered chain and records it at trace level, because the evaluator's description can quote the
values it failed on.

Schemaful JSON parsing has one codec decode failure carrying the simd-json source. Malformed
syntax, invalid UTF-8, and invalid escapes enter through that failure; object shape, missing or
unexpected fields, nullability, declared wire representations, integer ranges, datetime parsing, base64, and
nested sequence shapes keep their existing typed codec or runtime-schema failures. Diagnostics name
the codec and field when one is known and never attach the rejected payload value.

Registry validation checks each `ENCODE` rule against its internal field and declared wire
representation. `RFC3339` applies to datetime text, and `BASE64` to byte text in JSON or AVRO
strings; a CBOR or AVRO native `bytes` field accepts no rule. `ISO8601` applies to duration text,
and `NANOS`, `MICROS`, `MILLIS` and `SECONDS` to a duration in each format's integer or float
type or in a JSON or CBOR array; the grammar takes a rounding word only after a coarse unit. A refusal names the codec and field,
including unknown fields, duplicate rules and incompatible types. Canonical base64 decoding retains
the typed binary-builder failure beneath the codec's field context without including the encoded
input.

Codec jaq transformations are compiled during registry validation for every declared direction.
A syntax error names the codec, domain, and direction and rejects the transaction before the model
is committed. The browser keeps the draft editable so the program can be corrected and submitted
under the same name.

An endpoint that decodes a payload but cannot dispatch or flush its ingest group uses the same
rendered report chain in its runtime event and log. An unfolding admission refusal, which only a
stopping node leaves, logs its report chain while preserving the endpoint's refusal outcome. A value
larger than its whole memory class is the codec's refusal of the payload at that value,
`CodecError::ValueExceedsMemory` above the `AdmissionError::ExceedsBudget` that names the class and
both sizes.

In endpoint `MODE ACK`, the public HTTP or WebSocket reply exposes exactly the shared client
submission outcome's class and cause labels. A codec or local route refusal is HTTP 400 with
`processing_failed` / `rejected`; downstream NACK has the same cause with HTTP 503. Capacity,
timeout and interruption retain their existing typed client causes. No rendered report, payload,
or error detail enters that object. Decode rejection and error arms still consume the
full typed report through their normal owner. Invalid request durations and ACK quiesce contracts
are entrypoint-planning errors naming the ingestor and clause. A WebSocket ACK without a declared
signaling protocol fails planning; an outbound format that cannot encode every outcome fails
ingestor composition with the protocol encoder's typed cause retained beneath the ingestor context.

### Stored Shapes And Archives

The resource store treats a missing installed manifest as ordinary absence. Other filesystem and
manifest decoding failures retain their typed causes. Resource reconciliation renders the complete
report only when it records a failed replica, so an upload refusal and `DESCRIBE RESOURCE` can
distinguish a filesystem failure from malformed JSON. An absent local copy of a published version
is pending while it awaits a live source and supplies no failure reason. Recovery of an unpublished
upload instead reports the admitted archive unavailable when that local copy is absent; a genuine
read failure keeps its cause. [Resource Versions And Bindings](./resource-versions.md#publication-and-transfer)
owns those installation states and their retry behavior.

The native Kafka checkpoint decoder checks its required format signature before exposing offsets
or the optional applied-start generation. A mismatched signature retains the typed
`KafkaOffsetCheckpointError::FormatSignature` cause beneath `RuntimePersistenceError::DecodeState`.
Loading, replica conversion and backup capture all use that owning decoder; no missing marker is
filled from domain metadata.

Kafka's canonical-start coordination retains its typed offer, encoding, allocation and transfer
causes beneath `StateReplicationError::KafkaStart`. A capture freeze reports `KafkaStartFrozen`.
A start request carries no deadline of its own: the requesting unit waits for the coordinator's
answer for as long as the coordinator lives, and one that liveness ends fails the request as a
transport request failure beneath `Request`. Changed lifecycle or assignment authority reports
`Superseded`. The interconnect handler rejects a source node that
does not match its authenticated peer before reading or changing state. Runtime admission also
checks the current membership incarnation. These failures end that initialization attempt; the
host retries through its existing ingestor lifecycle without polling from substitute positions.

An ingestor layout preparation retains invalid selections, source or checkpoint inventories,
component kinds and allocation bounds beneath `OwnershipHandoffError::IngestorUnitLayout`.
Offset and metric decoding keep their owning typed causes. Preparation fails before publishing
the replacement layout; it never installs only the source cuts that happened to succeed.
Membership-incarnation refusals name the affected node and its source or destination role.
Replicas receiving prepared state are destinations of that transfer, so a layout's additional
participants retain the same diagnostic precision as a single-unit handoff.

Fixed ingestor counts are checked for native conversion and execution-unit layout before
placement allocates their units. A conversion or layout failure remains beneath
`IngestorInstancingError::UnaddressableCount` and `RegistryError::IngestorInstancing`; the report
names the complete declared count, ingestor and domain. It is refused at model admission rather
than ending the session's ordered task while materializing an impossible unit map.

The vocabulary's `ArchivedCountError` reports a fixed-width archived count that the receiving
target's `usize` cannot represent. Archive decoding retains it beneath the owning storage or
transport failure. The registry stores no Model record of its own. Consensus validates its
complete current keyspace namespace and state encoding before decoding Model-bearing records, and
reports `StorageFailure::InvalidState` with a recreation instruction. A node whose admitted revision
holds Models that do not build into a graph reports `RegistryError::CommittedDomain`, naming the
domain and the runtime revision beneath the failed installation, which is a revision the node
cannot use rather than a local copy that is merely incomplete. Window snapshot decoding reports
`WindowSnapshotIssue::Header` with a recreation instruction for an invalid current frame signature.
These boundaries reject unrecognized data before its counts can be reinterpreted; none clamps,
truncates, or supplies a replacement value. See [Archived Counts](./typed-states.md#archived-counts).

An rkyv archive can pass shape validation and still contain a value that its vocabulary decoder
refuses, including a typed name, size limit, reference, or range inside a list. The owning boundary
reports its existing decode failure with the value's cause. The decoder drops values it has already
read and releases any partially read list or fixed array, boxed value, or shared pointer allocation
before returning that failure; it neither publishes a partial value nor retains memory for a
refused archive.

### Runtime State Storage

Runtime state storage keeps the cause of each failure beneath its `RuntimePersistenceError`. Opening
the store keeps the storage engine's error beneath its keyspace, read, write or synchronization
failure. An encoding or decoding failure keeps the serializer's error, or the `StoredStateIssue` the
stored bytes have, such as a key without its domain separator or a restore whose staged inventory
differs, beneath `EncodeState` or `DecodeState`, so the rendered chain still reads `failed to decode
runtime state: runtime state key has no domain separator`. A memory or storage refusal while a
materialized relay's restored snapshot is opened is a storage admission or execution failure, never
a decoding failure. The required execution-unit marker, tag and ordinal in a state key report a
missing marker, truncation, invalid unit or missing separator as distinct `StoredStateIssue` causes under
`DecodeState`; no unit is inferred from an incomplete key.

A caller keeps the storage report beneath its own context:
`RuntimeStateOperationError::Persistence` for a replica's installation or a snapshot task,
`OwnershipHandoffError::Persistence` for a handoff, and the domain build's `ExecutionBuildError`
step, which names the node and the state kind, for a state assignment.

### Local Database Failures

Every storage call of the node and consensus databases' owners classifies the storage engine's
error where the engine returns it. A genuine failure, which is every engine error except a
keyspace another owner of the same database deleted meanwhile and a database another process holds
open, is a `LocalDatabaseFailure` the owner reports to the node before it returns the error: the
database (`node` or `consensus`), the store (`LocalDatabaseStore`: runtime state, the
consensus log, the consensus state machine, consensus snapshots, or the engine for an open, a close
and background work), the operation (`LocalDatabaseOperation`: open, read, iterate, write, sync,
close or background) and a `LocalDatabaseFault` that keeps only the innermost operating-system
error kind and number, or names the engine's own failure. The node makes it its immediate
`FatalCause::LocalDatabase`, so the process exits with status `1` at once, and the reporting thread
waits for the exit; see [Local Database Failures](./shutdown.md#local-database-failures). The
storage engine's background failures reach the node through its poison listener with the engine as
the store and `background` as the operation. A node without a process watchdog, such as one a test
runs in its own process, records the cause and returns the typed storage error beneath its usual
context, so its tests observe both. An absent value, a decoding issue, an admission or staging
refusal and a cancellation are not storage engine errors and are never reported.

A shortfall of the share a materialized backup's capture draws its checkpoint reads and group
metadata from retains `AdmissionError` beneath `MaterializedSnapshotError::Admission`, and a staged
file operation's charge larger than its class retains it beneath `SnapshotStagingError::Admission`.
These are capacity outcomes, not malformed snapshots: a shortfall makes the capture give everything
back and run again within the share it needed. A stopped
materialized backup keeps the report beneath its capture context and refuses the backup without
publishing an inventory. Its incomplete staged sections are released; a new backup after capacity
returns reads the complete checkpoint afresh.

Native Kafka stream conversion retains the rkyv validation failure beneath `DecodeState` and the
placement-qualified `StateReplicationError::Capture`. A cancelled conversion keeps `Cancelled` at
that same boundary without publishing the candidate table. Installation refused after an assignment
changes retains `StateAuthorityError` beneath `RuntimeStateOperationError::Authority` and that
placement-qualified capture context, so a caller can distinguish malformed bytes from lost
authority.

### Node-Owned Files

The resource store, snapshot staging, and consumers that read installed resource content (lookup
files, WASM modules, protobuf sources and imports, and VHOST TLS material, plus the leader's
lookup path check) run every storage operation on their files through the node's file boundary,
`NodeFiles`, which belongs to the engines layer. The operation keeps its ordinary typed report: a
failed manifest read still returns `ResourceStoreError::ReadFile` with the operating system's error
beneath it, and a failed staged write `SnapshotStagingError::Write`. When that operating-system
error, found directly or beneath an error that wraps it with a path, is a fault of the storage
itself, the boundary also hands a `NodeFileFault` to the node's owner before the report returns.
The fault is a typed value: the file family, the operation and the operating system's error code,
with no path or name. The control plane converts it once, into the fatal cause
`node-owned file failed: <operation> of <file>: <error>`, and the process ends at once, as
[Storage Faults In Node-Owned Files](./shutdown.md#storage-faults-in-node-owned-files) describes.
Errors that Nervix raises itself, such as a quota, a cancellation, a missing lookup file or an
invalid archive, schema, WASM module or certificate, carry no storage-fault operating-system code
and never reach the owner; a decision about them still reads the typed context. ONNX model and
weights loads keep their ordinary inferencer error because ONNX Runtime can report a disk read
failure with the same parse error it uses for a damaged model.

### Name Resolution

The node resolver's own errors belong to `nervix-dns`. A resolver configuration that cannot be
loaded is a `DnsConfigurationError`, which fails node startup beneath the startup preflight's
`PreflightError::Resolver`, `failed to load the name resolver configuration`, and a native client's
connection as `ClientError::LoadDnsConfiguration`. A lookup that fails is a `DnsLookupError`: the
host as the caller wrote it and one `DnsLookupFailure`, the closed set that
[Lookup Outcomes](./name-resolution.md#lookup-outcomes) lists. A client library that resolves
through one of the resolver's hooks receives the `DnsLookupError` itself and keeps it among the
causes of its own connection error, where `DnsLookupError::find_in` recovers it. The HTTP request
emitter, RabbitMQ, Syslog, WebSocket, Redis, MQTT, ClickHouse, SQS and the native session client keep
it beneath their own failure, as the paragraphs below describe. HTTP polling and Prometheus keep the
Reqwest error and its causes beneath their own failure, so their diagnostics name the lookup failure
as well, though no scenario asserts it. Iceberg keeps the failed lookup beneath its catalog or
object-store error and shows the host and reason in `DESCRIBE EMITTER`.

During cluster startup, a node that has recovered Raft peer endpoints logs a failed lookup of its
configured bootstrap host at `warn` and continues with the recovered seeds. A node without recovered
peer endpoints keeps the lookup error beneath `AppError::StartCluster`, because it needs the
configured bootstrap host for first contact. A failed lookup of the node's own advertised endpoint
also fails startup.

The node's own trace export waits for the resolver installed by startup. Its connector's
`TraceConnectError` distinguishes a closed installation, a connection timeout, and a Hyper
connection failure retaining its `DnsLookupError` cause. Tonic and the OTLP SDK report the failed
export. The export timeout encloses DNS and TCP after resolver installation; a missing DNS
configuration still fails startup, in the startup preflight, as `PreflightError::Resolver` beneath
`AppError::Preflight`. Telemetry failures have no connector retry or ACK disposition.

### Node File Reloads

A [node file reload](./node-file-reload.md) decides nothing about a file: each input's owner reports
its own failure. The interconnect credentials report an `InterconnectCredentialsError` that names a
file they could not read by its kind, credentials that do not form the node's, or a refusal as the
transport published them, above the transport's own error. A listener certificate reports a
`TlsMaterialError`, the resolver files a `DnsConfigurationError`, and the storage keys a
`StorageKeyReloadError` above their source's `ReloadRefusal`. The reload keeps every report whole and
renders them once, at its reporting boundary, the attempt's outcome line, as the input's name and
`{report:#}`, so one line names every failed input with its typed causes. A refusal is not retried
and changes nothing a node uses; only the storage keys record their own refusal in their
observations.

### Connectors

A connector reports through the contract's own contexts and keeps its integration's error beneath
them. The entity's declared table maps the server's answer to a
[connector outcome](./connector-contract.md#failure-and-observation). That outcome tells the host
whether to resolve a row or retain work for another attempt. The public
[message error class](#the-message-error-record) describes the reason once the host has an error
to report for a record.

A definitive refusal goes in the write's per-record outcome. It carries the structured error
that the emitter's error arms receive. A connector that finds the refusal before sending uses the
[typed local rejection helpers](./connector-contract.md#typed-local-rejections). For an attempt
failure, `IngestorError` names the connector and operation. Setup failures use typed contexts
`IngestorError::Misconfigured`, `EmitterOpenError::DestinationMisconfigured`,
`EmitterLifecycleError::ResumeMisconfigured` and `EmitterWriteError::Misconfigured`. The host keeps
unresolved work and reports those causes under `misconfigured:` in `DESCRIBE`. It reports a
transient attempt failure separately and uses any applicable
[back-off hint](./connector-contract.md#back-off-hints).

`EmitterFinishError` reports a finish that left client-held records when the emitter stopped.
`Unsent` names the count still held at the deadline and `Flush` keeps the failure that prevented
the client from sending them. A stop that requested the finish fails and teardown records the
transient error. The host makes one finish attempt.

Resolving an event counter during connector construction returns `UndeclaredConnectorEvent` if
the entity declares no such event. The typed event identity stays beneath the connector's open
context; this refuses construction and answers for no record. Successfully recording a declared
event changes no publish, intake or acknowledgement outcome.

An Iceberg object-store failure names the operation, such as opening a writer or finishing a
write. The typed `IcebergEmitterError::ObjectStore` stays in the Iceberg driver's source chain
with the original OpenDAL error beneath it. When the storage client sets `timeout_ms`, the error
also names the configured millisecond bound. A data-file write failure names the step beneath the
failed commit and keeps the storage detail, such as the service's HTTP status. The host uses the
declared backoff. One storage failure consumes one host attempt.

The connector helper errors for OTEL, Syslog, WebSocket signaling, Postgres, MySQL and ClickHouse
carry `error_stack::Report` from the failing operation. A caller adds context at a connector or
host ownership transition; it does not recreate the top-level error from its formatted text.
Postgres uses one options builder for offline validation and pool setup. A failed URL or driver
option parse retains its typed cause beneath `EmitterOpenError::InvalidConfiguration`. The offline
command displays the refused key, and the runtime displays a safe summary of the setup failure.
A ClickHouse client entry the emitter cannot use, a missing required key, a refused value or a TLS
file it cannot read or parse, keeps its typed `ClientConfigError`, `ClientConfigSchemaError` or
`TlsClientConfigError` beneath `EmitterOpenError::InvalidConfiguration`, and the start is described
by that refusal, or for a TLS file by the contract's [description of it](#tls-files). Either names
the key or the file and never what the file holds.
A TLS file a Syslog listener cannot use keeps the contract's `ClientConfigError`, which names the
file, beneath `SyslogConfigError::TlsFile`, which names the client's key. What rustls refuses of
files that parsed keeps the `rustls::Error` beneath the context that says what was refused:
`ClientAuthority` with the key and the file of the client authority, because that error names no
file, and `ServerIdentity` for a certificate beside the private key of another one. A collector
whose client names a TLS file it cannot use keeps the shared provider's `TlsClientConfigError`
beneath `SyslogConfigError::TlsMaterial`, and a host no certificate can name is `ServerName` above
the name parser's error. None of these contexts repeats what the causes beneath it say. Stream frame
reports remain beneath the connection failure. The listener's configured accept capability maps
socket failures into
`SyslogListenerError::StreamAccept` before the listener returns them to the ingestor owner; the test
injector follows the same typed path. WebSocket signaling compilation and execution retain jaq,
frame encoding and transport causes beneath a context that names only which program failed, by
its clause and number or by the text the protocol declares it with, and the format, so a rendered
chain names each cause once. A `FAIL JAQ` rejection carries what the matcher produced from the
peer's message as a typed `SignalingRejectionReason`: external data, kept to its first 512 bytes. A
`CAPTURE` program that produces no object has a failure of its own. A handshake that outlasts its
`TIMEOUT` names the matchers it still waited for and keeps the timer's expiry attached, so the
timeout remains the innermost context `DESCRIBE INGESTOR` shows. The runtime's Syslog ingestor-plan
and signaling compilation errors keep those reports as typed fields while preserving their startup
messages.

A Syslog listener that cannot decode the subject of a verified TLS client certificate keeps the
X.509 parser's typed cause beneath `SyslogConnectionError::TlsPeerCertificate`. It ends that
connection before handing over frames. A connection without client authentication is an ordinary
absent TLS peer and produces no failure.

A MySQL pool is kept at its `POOL SIZE MIN` by a task no caller waits on, so that task is the only
witness of a pass that ends below the minimum. It reports `PoolMinimumError::NotRestored`, naming
the minimum, above the failed checkout's `PoolMinimumError::CheckOut` and the driver's error, at
`debug`, returns the connections the pass held, and passes again after the declared maintenance interval. An emitter that
needs a connection meanwhile reports its own failed checkout. The shared MySQL pool retains
the effective `ConfiguredDeadline` for `pool_acquire_timeout_ms` and optional `timeout_ms`.
Checkout uses the shorter applicable bound, and every expired checkout, validation or insert
keeps a typed `DeadlineElapsed` naming the key that ended it. An unusable lifetime or maintenance
value keeps its vocabulary `ClientConfigSchemaError` beneath the connector's
`MySqlPoolPolicyError::InvalidKey` and the initialization context; public CREATE validation uses
that same declared value rule. Driver checkout and validation errors retain their
typed causes through the open/write contexts. The emitter's pool-borrow context adds no rendered
copy of the report. Its deadline report also attaches the safe operation, key and duration for
the host's public emitter diagnostic. MySQL initialization changes context on the shared-client
report rather than reducing it to Display text, so that projection and the typed cause survive.
A driver error that repeats what a TLS file holds is the one cause that does not: a checkout keeps
the [failure of that file](#tls-files) beneath `MySqlWriteError::CheckOut` in its place, and the
maintenance task reports the same.
Deadline failures are infrastructure outcomes and leave pending rows on the host's retry policy;
they do not become definite record rejections.

An HTTP request attempt that fails is an `HttpAttemptError`, owned by the HTTP emitter: a timeout, a
DNS, connection, TLS, send or response-header failure, a response body the statement's arms test that
broke off or stayed silent for `idle_timeout_ms`, an invalid destination, a declared proxy that
could not be reached, a tunnel request the proxy did not answer or refused with its status, an answer
whose arms' programs the node could not run as it stops, or an answer the arms call `RETRY` or
`MISCONFIGURED`, with its status and the service's own code where an arm takes one from the body. A failure to reach the proxy keeps its own DNS,
connection or TLS failure beneath `HttpAttemptError::Proxy`. The emitter keeps the resolver's
`DnsLookupError`, hyper's error for an exchange or a response head hyper could not complete, the
socket or TLS error, rustls's refusal of a host no certificate can name, or the
`AddressShareElapsed` of an address that accepted no connection within its share of `timeout_ms` as
the context beneath it, and attaches the description of the whole chain, such as
`HTTP TLS handshake failed: invalid peer certificate: UnknownIssuer`, to its publish failure. The
emitter reports that description as its transient error and runtime event for as long as the
request stays pending, which `DESCRIBE EMITTER` shows. It names the status or the cause of the
connection, with the code an arm takes from the body, and never the target, a redirect's `Location`,
a header value, a credential, the proxy's credentials or any other part of a body. An answer its
statement's `ON RESPONSE` arms call `MISCONFIGURED` is an attempt failure too, `HTTP endpoint answered
with misconfigured status <status>`, followed by `and code '<code>'` where the arm has one, reported
as the emitter's misconfiguration. An answer the arms refuse is not an attempt failure: it is a
record rejection with class `refused`, or `destination_limit` for `REFUSED AS DESTINATION LIMIT`,
operation `publish`, and the service's own code from the body, or else the numeric status, as
`error.external_code`, whatever the status is, a `2xx` or a redirect its client does not follow
included. A connection or TLS failure never reaches the arms.

An answer whose body the arms test but cannot read is a record rejection too, of the operation
`publish` with the status as `error.external_code`: class `limit` for a body above the statement's
`MAX RESPONSE SIZE`, as in `HTTP endpoint answered with status 200 and a body above MAX RESPONSE SIZE
64KiB`, and class `codec` for one that is not one value of its `RESPONSE FORMAT`, whose message ends
with the `JaqFormatError` that says why, as in `HTTP endpoint answered with status 200 and a body
RESPONSE FORMAT JSON cannot read: failed to decode JSON payload`. A `WHERE JAQ` matcher or `CODE JAQ`
program that fails on a body is no error: the matcher does not match, and the answer keeps its status
as its code. A program that does not compile is refused at `CREATE` and `ALTER` as
`InvalidHttpEmitterResponseProgram` or `InvalidHttpIngestorResponseProgram`, naming the clause and the
arm above the program's own `JaqProgramError`.

A declared header the HTTP emitter cannot carry once its client secrets are rendered, or one beyond
the cluster's header limits when it opens, is an `InvalidDeclaredHeader` beneath
`EmitterOpenError::InvalidConfiguration`, which never quotes the value; the host does not open the
emitter again.

A Prometheus query that fails is a `PrometheusQueryIngestorError` beneath `IngestorError::Read`, or
beneath `IngestorError::Misconfigured` where only an operator repairs it: a request that could not be
sent, a response whose announced length or body exceeds the ingestor's `MAX BODY SIZE`, a body that
could not be read, a payload that does not decode, a query the API refuses, a status with nothing of
the API's in its body, or a result a query ingestor does not read.
The oversized response is `ResponseTooLarge`, which names the bound and never the body, such as
`Prometheus query response exceeds MAX BODY SIZE 16MiB`. A payload that does not decode is
`DecodeResponse`. The decoder's `serde_json::Error` can quote the payload, so it is an opaque typed
attachment of that failure, which no rendering shows. A refused query is a `PrometheusRejection`,
whose HTTP status, `errorType` and `error` are typed fields read from the answer: the `errorType` is
the vocabulary's `PrometheusErrorType` or another word as the server wrote it, and the `error` is as
long as the API wrote it within that bound. A status whose body holds neither, such as a proxy's page
in front of the API, is `QueryStatus`, and a body that could not be read stays beneath it. A
result that is not a vector of float samples is `UnsupportedResultType`, which carries the
vocabulary's `PrometheusUnsupportedResult`: a `matrix`, `scalar` or `string` result, or a native
histogram among the samples, which fails the whole poll.

The crate classifies a refusal once, where its status and its `errorType` still have their types,
against the [outcomes](connector-contract.md#failure-and-observation) the query entity declares: by
the status, or else by the `errorType`. A `401` or `403` and a `bad_data` are misconfigurations, and
everything else is transient, an answer the entity declares neither way included. A rejection that is
transient is `QueryRejected`, and one that is a misconfiguration `QueryMisconfigured`, which names the
query as the statement writes it. A status that is a misconfiguration is the whole failure: a body
that could not be read is no cause of it, so `DESCRIBE INGESTOR` shows the status. Only a transient
failure keeps the back-off hint its answer stated.

The request URL carries the PromQL and the evaluation instant, and an API root can carry
credentials, so a request that could not be sent keeps Reqwest's error stripped of its URL beneath
`QueryRequest`, and no report holds that URL in any rendering. The host shows the chain of a
transient failure as the ingestor's transient error, which `DESCRIBE INGESTOR` prints. The next
poll follows its scheduled beat and any applicable back-off hint. A misconfiguration shows its
cause on the `misconfigured:` line and follows the
[node's reconnect cadence](./ingestors.md#retry-cadence), beginning at its initial backoff and
growing to its maximum. A sample whose value or instant cannot be read ends no poll. The connector
hands its `InvalidSampleValue` or `InvalidTimestamp` over beneath `IngestorError::Decode`,
and the host consumes it as a
[decode rejection](#decode-rejections) whose refuser is the connector, while the samples beside it
go on. A value of `NaN`, `+Inf` or `-Inf` is no such sample: it reaches the codec as the API's
string, and a codec that refuses it is the refuser of its decode rejection.

Iceberg object storage retains the Iceberg storage error contract when it installs the node's
HTTP resolver. Invalid object URLs are `DataInvalid`, and an unsupported Azure connection string
is `FeatureUnsupported`. Building the storage HTTP client or an OpenDAL operation can fail as
`Unexpected`, with the underlying error retained as its source. Those failures enter the existing
emitter failure and retry path; they do not release a staged record's acknowledgement before commit.

The RabbitMQ connector names itself in every failure by the keyword `ConnectorKind` declares for it,
`RABBITMQ`, and a queue or an exchange by its entity's phrase, as in `RABBITMQ QUEUE 'orders' does
not exist`. The text of an elapsed deadline names its step without the connector, which the context
above it names, as in `the AMQP handshake with the broker did not finish within connect_timeout_ms
1s`.

A RabbitMQ connection that fails is a `RabbitMqConnectError`, owned by the connector's connection
module: an invalid address, with the address owner's typed reason beneath it, such as an address
that names no host or port 0; an incomplete client identity; a CA file, client certificate file or
private key file it cannot use, keeping the connector contract's [failure of that
file](#tls-files) beneath it; a lookup failure that keeps the
resolver's `DnsLookupFailure` as a typed field; no address that accepted a connection, keeping why each
address it tried took none as a typed attachment, the error the system returned or the share of the
budget it did not answer within; a socket the
node could not hold the second handle on that ends an unopened connection; a failed or overdue TLS
handshake; a broker that refused the TLS session, carrying the TLS alert it sent as a typed field
whether that alert ended the handshake or, under TLS 1.3, the first read of the AMQP handshake; a
Lapin runtime that could not be created; or a failed or overdue AMQP handshake, each naming the
broker host where one is involved. An overdue step keeps the elapsed `connect_timeout_ms` as its
typed cause. The address refusal never repeats the address, which can carry credentials, and the
CREATE-time check of the same address keeps the same typed reason beneath the client's key error. A step of opening the entity's channel that fails or runs out of the same deadline is
reported beneath the ingestor's or emitter's own context for that step, with the elapsed deadline as its
typed cause and its text leading the report. A handshake or a channel step the broker ended with an
answer, by closing the connection or the channel, keeps that answer, a `BrokerAnswer` with its reply
code and text, as the typed cause beneath the step. A step no broker answered, such as one its
connection was lost under, keeps Lapin's error, typed, as the attachment that leads its report, so
the step's own context stays the deepest cause. The ingestor keeps these beneath its connect and
resume contexts, so `DESCRIBE INGESTOR` shows the deepest cause, such as the resolver's own lookup
error, the deadline that ran out or the broker's answer. The emitter changes them into a
configuration failure for an invalid address, CA file, client identity or deadline key and an
initialization failure otherwise, leading with the failure's chain, down to the broker's answer or a
`connect_timeout_ms` it ran out of, which `DESCRIBE EMITTER` shows. Neither
attaches credentials from the address. A `NO ACK` round trip that runs out of the client's
`timeout_ms` fails the write as a publish failure with the elapsed deadline as its typed cause and
its text leading the report.

The crate reads every answer of the broker once, against the outcomes RabbitMQ's vocabulary
declares, and changes it into the contract's own classification where the answer still has its type.
A 403 or 404 close is `IngestorError::Misconfigured`, `EmitterLifecycleError::ResumeMisconfigured`
or `EmitterWriteError::Misconfigured`, and any other close keeps the operation's own failure, so a
virtual host the broker does not have or does not let the user into, 530 `NOT_ALLOWED`, is a resume
failure. A queue or an exchange the broker answers a lookup for is `EntityVerificationError`:
`Missing` for 404, `Refused` for 403 and `Unavailable` for anything else, an elapsed deadline
included, each naming the entity and keeping its cause. A queue ingestor's consumer is that lookup,
and an answer that decides nothing stays its `RabbitMqQueueIngestorError::Consume`. A publish
answered with 404 keeps `MissingExternalEntity` beneath its misconfigured write, naming the exchange.
A resume or a write the broker answered carries the reply code as its external code.

RabbitMQ consumption keeps the typed cause of a failed receive, ACK or NACK beneath
`RabbitMqQueueIngestorError`: the broker's answer, a `BrokerAnswer`, where the broker closed the
channel or the connection, as every other step of the crate keeps it, and Lapin's error where no
broker answered. The host reports that chain through its ordinary ingestor-failure boundary.
A requested batch deadline that cannot be represented is `RabbitMqQueueIngestorError::BatchDeadline`.
If a stream failure or invalid deadline follows gathered deliveries, the reader hands those
deliveries to the host before reporting the deferred failure on its next read. A parallel
delivery's graph refusal rejects only its own position. A failed transport settlement retains
the unresolved positions for the broker-redelivery recovery path, without counting positions
already confirmed or requeued on that connection.

A RabbitMQ publish that ends with the broker closing the emitter's channel is classified by the
broker's own reason, which the emitter reads from its connection. A refusal of a message body larger
than `max_message_size` is a `RabbitMqRecordError`, owned by the RabbitMQ emitter, which carries the
body size and the limit as typed fields and becomes a record rejection of that message with class
`destination_limit` and operation `publish`, reaching every member of a batch message. Its close
carries the 406 of every failed precondition, so the declared reply text is what identifies it. A
close with 403 or 404 fails the attempt as a misconfiguration, which the emitter retries on its
growing retry cadence. Any other close, a lost connection, and a close whose reason never arrives
fail the attempt as an infrastructure failure, which the emitter retries on its backoff. A write the
broker answered keeps that `BrokerAnswer` as its typed cause, and `DESCRIBE EMITTER` shows it, such
as `RABBITMQ answered 403: ACCESS_REFUSED - write access to exchange 'events' in vhost '/' refused
for user 'orders'`. A write no broker answered, such as one whose connection was lost, keeps Lapin's
error, typed, as the attachment `DESCRIBE EMITTER` shows.

A message the broker returns unrouted under `MANDATORY`, carried by a publisher confirm under `ACK` or
before the round trip that ends a `NO ACK` write, is a record rejection with class `refused` and
operation `publish` whose message is a `RabbitMqRecordError` naming the broker's reply code and text,
such as `RABBITMQ returned the message unrouted with reply code 312: NO_ROUTE`. A routing key longer
than an AMQP
short string carries is a `RabbitMqRecordError` keeping the driver's `ShortStringError` as its
source and the key's length as a typed field, and becomes the same kind of rejection before the
message is written. A return the emitter cannot attribute to a message of its write fails the
attempt instead, because no record can be named as unrouted. Under `ACK`, returns are attributed
across the bounded confirmation window rather than to the confirm carrying them. The RabbitMQ
emitter's own write failures are `RabbitMqWriteError`: an unmatched return in either mode, keeping
its reply code and text and attaching the code as the write's external code; a nack; disabled
confirms; an incomplete mandatory attribution; a channel the broker closed for a size refusal before
it confirmed a message written ahead of the refused one; and an exchange record without the routing
key its `ROUTING KEY` computes, which is a misconfigured write. Each leads its report with its own text, and none includes a payload. An
incomplete mandatory attribution is an infrastructure failure, including during size-refusal
recovery, so an unresolved positive answer cannot disappear when the publisher replaces its channel.
A confirmation window that stopped waiting keeps the window's `ConfirmationWindowError` as its typed
cause and leads with the window's own text, such as `the broker did not answer within ACK TIMEOUT
30s`, as every brokered emitter does. An emitter whose passive check
finds no queue or exchange fails its verification with `EntityVerificationError::Missing`, naming it
and keeping the broker's `NOT_FOUND` answer, a `BrokerAnswer`, as its typed cause; `DESCRIBE EMITTER`
shows it as `RABBITMQ QUEUE '<name>' does not exist` or `RABBITMQ EXCHANGE '<name>' does not exist`
on its `misconfigured:` line. A check that runs out of `connect_timeout_ms`, or that the connection
fails, decides nothing and is retried on the emitter's backoff, and `DESCRIBE EMITTER` shows it with
its cause.

The registry refuses a `ROUTING KEY` that does not compute an exact, non-null, non-sensitive
`STRING` as `ConnectorDeclarationIssue::EnvelopeValue`, the issue envelope values share, with the
site written as the statement writes it: `ROUTING KEY requires an exact, non-null, non-sensitive
STRING value`. The host reports a routing key that fails or produces no value for a record as an
`evaluation` error of the `publish` operation whose message begins `ROUTING KEY`.

Syslog emission and WebSocket-client ingestion retain DNS failures from the node resolver beneath
their existing infrastructure contexts: `EmitterOpenError::Initialize` while a Syslog sender opens
and `IngestorError::Resume` while a WebSocket ingestor connects or reconnects. The resolver's typed
missing-name, no-address, timeout, invalid-name or transport cause stays in the error report.
Address and TLS failures of a Syslog sender remain connection outcomes. A WebSocket peer whose
upgrade answer contradicts the request's subprotocol offer fails resume with the connector's typed
refusal, which keeps the transport's refusal attached for typed inspection and prints no
subprotocol, since an offer can carry a credential. None is a record rejection, and a DNS result
by itself never marks a Syslog record delivered.

A Syslog sender tries each address its server resolves to, and the collector keeps why each attempt
failed as a typed `AddressAttemptFailure` that names its address: the socket's `io::Error`, which
holds the error of rustls when the TLS handshake failed, or the share of `connect_timeout_ms` the
address spent without a connection. The last attempt is the cause beneath
`EmitterOpenError::Initialize`, or the elapsed deadline once the attempts ran out of it, and the
other attempts stay attached to that cause. `DESCRIBE EMITTER` shows the cause, such as
`203.0.113.7:6514: Connection refused (os error 111)`.

Opening a WebSocket connection tries each address the endpoint resolves to, and the connector keeps
why each attempt failed as a typed `AttemptFailure` that names its address: an upgrade the server
answered with a status other than `101 Switching Protocols`, which carries that status; a failure of
TLS, which keeps the rustls error; a connection that could not be made or broke, which keeps the
driver's error; or an attempt that ran out of its share of `connect_timeout_ms`. Every failure the
server answered is classified by the [outcomes](connector-contract.md#failure-and-observation) the
entity declares: a `401`, a `403` and a failure of TLS end the resume beneath
`IngestorError::Misconfigured`, and everything else ends it beneath `IngestorError::Resume`. A
misconfiguration decides the opening even where another address failed for another reason.
Otherwise, an opening that ran out of its deadline keeps `DeadlineElapsed`, and any other keeps its
last attempt. The other attempts stay attached, and the deciding failure is the innermost cause,
which `DESCRIBE INGESTOR` shows, such as `the WebSocket endpoint at 203.0.113.7:443 refused the
upgrade with HTTP status 403 Forbidden`. A failure prints the address of the attempt, and neither the
endpoint's path nor its query.

A Close from the peer keeps its status code and reason as the typed cause, and the declared outcome
of the code decides what it is beneath: `IngestorError::Misconfigured` for `1008`, and otherwise the
failure of the operation, which is `Read` after readiness and `Resume` while the peer's signaling
handshake runs. A frame the protocol's `FAIL JAQ` guard rejects is no answer of the transport and
stays a `Resume` failure.

A Redis subscription and a command connection of one client open through one owner, so each failure
has one typed form in both directions. `RedisClientError` says why the client or the connection could
not be opened, above the cause that names it: `Resolve` above the resolver's `DnsLookupError`,
`Connect` above the `RedisAttemptError` of the last address tried, which carries the address and the
I/O or handshake failure, `NotEstablished` above the `DeadlineElapsed` of the step that ran out of
`connect_timeout_ms`, and `Tls` above the `TlsClientConfigError` that says what the client's TLS files
or the host's trust store lack. `InvalidAddress` keeps the driver's own cause, and `UnverifiedTls`
refuses an address that asks for TLS without verification when a connection is opened. A Pub/Sub
ingestor keeps these beneath `RedisPubSubIngestorError::Client` and `IngestorError::Open` while it
opens, and beneath `RedisPubSubIngestorError::Connect` and `IngestorError::Resume` while it connects.
The command pool takes its resolver from the node when its host opens it, and a node that runs without
one fails the open with `RedisCommandPoolError::MissingNodeResolver` above the host handle's
`HostServiceError::DnsNotInstalled`. The same pool error type owns `CommandSetup` and `CommandCheck`,
which retain Redis's typed reply when it refuses the login or the database selection, or does not
answer a `PING` with `PONG`, while the connection opens or when a checkout tests it.
The pool puts failures shared with the ingestor beneath `RedisCommandPoolError::Client` when it
opens the client and `RedisCommandPoolError::Connection` when it dials. Both entities keep
`RedisClientError::MissingConfig { key: "addr" }` for a missing address. The node wraps a pool open
failure with the client it could not open (`SharedClientError::Open`) and attaches its deepest cause,
or, for a TLS file it cannot use, the contract's [description of it](#tls-files).
`DESCRIBE EMITTER` therefore shows
the reason `DESCRIBE INGESTOR` shows for the same client. A checkout waits
within its own deadline while `bb8` opens connections in the background. A timeout reports the
authentication or permission refusal Redis last gave if the pool has no established connection. Other
timeouts keep
the checkout's `DeadlineElapsed` beneath `EmitterWriteError::Publish` for the emitter host to retry.
The pool replenishes `POOL SIZE MIN` in the background. When restoration fails, the pool
reports `PoolMinimumError::NotRestored`, naming the minimum, above the checkout's
`DeadlineElapsed` for `connect_timeout_ms`, at `debug`, and tries again. A refused address, failed TLS
name check or failed Redis protocol setup is a connection failure, or a misconfiguration where Redis
refused the login, the database selection or the `PING`: none rejects an input message or changes Redis Pub/Sub's server-acceptance
boundary for `PUBLISH`.

A Redis ingestor client must declare `max_message_size` and `idle_timeout_ms`.
A missing key is `RedisPubSubIngestorError::MissingConfiguration`, naming only that key; a message
size that is not a positive whole number one allocation can hold is `InvalidMaxMessageSize`, and an
invalid idle deadline keeps `ClientConfigError::InvalidDeadline` beneath `InvalidIdleTimeout`. These
are ingestor configuration failures beneath `IngestorError::Open`, before a subscription is
established, not record rejections. A message above `max_message_size` is no error: the ingestor
counts it in `nervix_ingestor_oversized_payloads_total` and reads on. A reply above it while the
subscription is being set up, such as a `HELLO` answer, is `OversizedReply`, naming the command and
the size, a transient failure of that connection.

A Redis client's command-pool lifetimes, `pool_idle_timeout_ms` and `pool_max_lifetime_ms`, are
refused at `CREATE CLIENT` unless they are positive, schedulable whole milliseconds. The pool reads
them from the client's effective entries and checks them again: an invalid value fails opening the
pool with `RedisCommandPoolError::InvalidPoolLifetime`, naming the key above the schema's
`ClientConfigSchemaError::InvalidValue`, which the node keeps, typed, beneath the client it could
not open (`SharedClientError::Open`). It is a configuration failure, not a record rejection. The
client's `EMITTER` block takes `timeout_ms` under the same validation rule at `CREATE CLIENT`.
The pool reads it through `ConfiguredDeadline`, and an invalid value fails opening the pool
with `RedisCommandPoolError::InvalidTimeout` above the `ClientConfigError::InvalidDeadline` that
names the key.

When a `PUBLISH` reply leaves a record unresolved, the emitter keeps the typed `RedisError` beneath
`EmitterWriteError::Publish` or `Misconfigured`. The report carries any code Redis gave the reply,
such as `NOPERM`, and the message that `DESCRIBE EMITTER` displays. A `PUBLISH` that Redis did not
answer within the client's `timeout_ms` keeps the driver's timeout beneath the shared
`DeadlineElapsed`, which names `timeout_ms` and its bound, beneath `EmitterWriteError::Publish`, and
`DESCRIBE EMITTER` displays `Redis's answer to the PUBLISH did not finish within timeout_ms` with
the bound. Ingestor and emitter diagnostic labels use the declared connector name `REDIS`.

A Postgres client's pool keys are refused at `CREATE CLIENT` unless `pool_acquire_timeout_ms`,
`pool_idle_timeout_ms` and `pool_max_lifetime_ms` are positive, schedulable whole milliseconds and
`pool_test_before_acquire` is a boolean. The pool reads them from the client's effective entries and
checks them again: an invalid value fails opening the pool with
`EmitterOpenError::InvalidConfiguration` above the `ClientConfigError` that names the key, and it is a
configuration failure, not a record rejection. A checkout that runs out of
`pool_acquire_timeout_ms` keeps the shared `DeadlineElapsed` with the key and its bound, beneath
`EmitterOpenError::Initialize` while the pool opens and beneath `EmitterWriteError::NotInitialized`
on a write, which the host retries on its policy. A checkout whose driver error can repeat what a
TLS file holds keeps the [failure of that file](#tls-files) beneath the same contexts, and nothing
of the driver's error.

The Postgres statement key `timeout_ms` is optional and held to PostgreSQL's signed integer
millisecond range at the offline configuration boundary. A range refusal keeps its typed integer
conversion cause beneath `ClientConfigError::InvalidDeadline` and projects the `timeout_ms` key,
rather than the address, into `OfflineClientConfigError`. The connection's private
`PostgresStatementDeadline` applies both the server option and each catalog-query or INSERT response
budget. A local timeout keeps `DeadlineElapsed`, its operation, key and bound beneath
`PostgresWriteError::Deadline` and the host publish context; its printable description survives that
projection. The interrupted connection closes instead of returning its pending response to the
idle pool. A server `57014` becomes `PostgresWriteError::StatementCanceled` when the client has a
configured deadline: it reports that safe SQLSTATE and configured bound without treating every
operator cancellation as a proven timeout. Both remain transient publish failures, with no record
rejection or exposed server response text.

Redis refuses a command with an error reply, which stays the driver's typed `RedisError` beneath the
crate's own context. The crate classifies it by its prefix or by a declared text of a reply whose
prefix is `ERR`. The ingestor and emitter each use their own
[outcome declaration](connector-contract.md#failure-and-observation). The command pool uses the
emitter's declaration. A misconfiguration is `IngestorError::Misconfigured` while an ingestor
resumes or reads, `EmitterWriteError::Misconfigured` for a publish or the checkout before it, and
`EmitterOpenError::DestinationMisconfigured` on the pool's failure if Redis refuses the open.
Emitter failures carry Redis's prefix as their `ExternalErrorCode`, which the host keeps while the
emitter is unavailable. A size refusal is a record rejection of the `publish` operation with the
class `destination_limit`. Other replies keep the failed operation's own context and are transient.
`DESCRIBE` shows the reply as the driver prints it, such as `NoPerm: No permissions to access a
channel`.

Redis subscription protocol and read failures retain their driver causes beneath
`RedisPubSubIngestorError::SubscriptionSetup` or `SubscriptionRead`. An unanswered idle probe keeps
the shared `DeadlineElapsed` with `idle_timeout_ms` and its configured bound beneath `IdleProbe`
and `IngestorError::Read`. The host displays that transient failure and reconnects on its existing
policy. Reader task failures retain the typed join cause. An ingestor explicitly ending its lifetime
joins its reader; it owes no further read outcome after intake ends.

A connection that runs out of the client's `connect_timeout_ms` keeps the connector contract's
`DeadlineElapsed` as its innermost cause, naming the step that did not finish, the key and its
bound, beneath the connector's own context: `RabbitMqConnectError::Unreachable` or `TlsHandshake`
for a broker connection, `RedisClientError::NotEstablished` for a Redis subscription and for a new
pool connection, `EmitterWriteError::Publish` for a pool checkout, `EmitterOpenError::Initialize` for
a Syslog sender and `IngestorError::Resume` for a WebSocket connection. `DESCRIBE INGESTOR` shows it
as the deepest cause.
An emitter shows the message its emitter attached last, so a Redis emitter attaches the
deadline's message after its other attachments, and a RabbitMQ or Syslog emitter attaches its
connection failure's whole chain. A deadline key whose value breaks the vocabulary's rule is
`ClientConfigError::InvalidDeadline`, naming the key above the `ClientDeadlineError` that says why,
and each connector reports it as a configuration failure.

A Core NATS write that runs out of the client's `timeout_ms` keeps `DeadlineElapsed` beneath
`EmitterWriteError::Publish` and attaches its message, which `DESCRIBE EMITTER` shows; the write's
records stay unresolved for the emitter's retry. A NATS emitter whose client still holds records when
its finish deadline passes fails its finish with `EmitterFinishError::Unsent` and their count, and one
whose client fails while it flushes them with `EmitterFinishError::Flush`, the driver's flush error
beneath.

A Syslog frame write that runs out of the client's `timeout_ms` keeps `DeadlineElapsed` beneath
`EmitterWriteError::Publish`, and the emitter attaches the deadline's message last, so
`DESCRIBE EMITTER` leads with it; the emitter rebuilds its connection and retries on its policy. A
write that fails on the socket keeps the socket's `io::Error` beneath a `SyslogWriteError` that names
the step: sending a datagram, writing a frame or flushing it. `DESCRIBE EMITTER` shows both, such as
`failed to write the frame: Connection reset by peer (os error 104)`. A datagram the socket took in
part has no such error, so its step names both sizes. A Syslog
listener's connection whose TLS handshake runs out of `connect_timeout_ms`, or which sends nothing
for its `idle_timeout_ms`, ends with `DeadlineElapsed` beneath the listener's connection failure.
That failure closes only the connection and is logged at debug level; it is never the ingestor's
transient error. A deadline key a Syslog client's side or protocol never waits on refuses the
statement that binds the client: `timeout_ms` on a listener's client and `idle_timeout_ms` on a
collector's are `ClientConfigSchemaError::ReadByOtherSide`, naming the key and the side that reads
it, and `connect_timeout_ms` on a UDP or TCP listener's client, like `idle_timeout_ms` over UDP, is
`ClientConfigSchemaError::RequiresChoice`, naming the key and the protocols it applies to. The
refusal is beneath the binding's `RegistryError::IngestorClientConfig` or
`RegistryError::EmitterClientConfig`, which names the entity and the client.

An MQTT client configuration the vocabulary cannot carry is refused as an
`MqttClientConfigError`, which names the key without its value: an empty or NUL-bearing identity, a
string longer than MQTT's 65,535 bytes, a keep-alive that is not whole seconds within MQTT's range,
or a `max_packet_size` above MQTT's largest packet; a schema refusal stays beneath its `Schema`
variant. `CREATE MQTT CLIENT` reports it after rendering the configuration for instance 0. An ingestor
or emitter whose rendered configuration the vocabulary refuses at connection keeps it beneath the
connector's `MqttClientOptionsError::Configuration`, and a [TLS file it cannot use](#tls-files),
which it finds before the driver has it, keeps the
connector contract's `ClientConfigError` beneath `MqttClientOptionsError::TlsFile`, naming the
file. An ingestor keeps either beneath `MqttTopicIngestorError::ClientConfig`, and an emitter beneath
`EmitterOpenError::InvalidConfiguration`. If the driver refuses the publication topic during emitter
setup, the same open context keeps the driver's `InvalidTopic` cause. The emitter gives the host
that refusal as its printable description for `DESCRIBE EMITTER`.

An MQTT client's event loop reports a failed or lost broker connection as an
`MqttConnectionError`, owned by the connector's connection module. The socket connector hands the
driver the resolver's `DnsLookupError` as the failure of a lookup, and the driver keeps it as the
cause of its connection error. The connector finds it there and reports
`MqttConnectionError::Resolve`, with the host and the resolver's `DnsLookupFailure` as typed fields
and the `DnsLookupError` beneath it. Any other failure keeps the driver's own description, such as
an address that refused the connection, a failed TLS handshake, including a certificate that does
not name the configured host, or a refused MQTT handshake. An ingestor keeps the error beneath
`MqttTopicIngestorError::Connect` while it connects and `MqttTopicIngestorError::Receive` while it reads, and
those beneath `IngestorError`, so `DESCRIBE INGESTOR` shows the deepest cause: the resolver's lookup
error or the driver's description. The task that drives an ingestor's connection hands the lost
connection to the ingestor's next read, or to an acknowledgement that finds the connection ended,
which keeps it beneath `MqttTopicIngestorError::Acknowledge`; a task that fails without a report keeps its
`JoinError` beneath `MqttTopicIngestorError::Driver`. An acknowledgement whose connection wrote
nothing for one keep-alive interval fails as
`MqttTopicIngestorError::AcknowledgementDeadline`, naming the keep-alive. The same causes apply when an
ingestor read acknowledges an oversized publish: they remain beneath `IngestorError::Read`, and the
ingestor drops the connection. A successfully acknowledged oversized publish is an ordinary
`IngestorBatch::Oversized` outcome, counted by the host without a diagnostic or codec rejection.
An emitter's event loop records the connection error as transient or misconfigured according to the
broker's typed answer. `DESCRIBE EMITTER`, the error event and the reconnect log show the full
report chain. For a failed name lookup, that chain includes the resolver's own reason and the host
it looked up. The ingestor reports a setup refusal beneath `IngestorError::Misconfigured`, including
an explicit advertisement that the broker lacks shared subscriptions.

A QoS 1 or 2 publish keeps the driver's `ClientError` when the client refuses to take a record and
its `PublishNoticeError` when a broker answer leaves the record unresolved. A permission refusal
uses `EmitterWriteError::Misconfigured` and retains its decimal reason code. Other unresolved
publish failures use `EmitterWriteError::Publish`. A missed `ACK TIMEOUT` is the confirmation
window's `ConfirmationWindowError`.

An MQTT broker's successful `SUBACK` with a grant below the requested QoS fails readiness with
`MqttTopicIngestorError::SubscriptionDowngraded { requested, granted }` beneath
`IngestorError::Resume`. Both fields are typed quality-of-service levels. The ingestor's error
event and `DESCRIBE INGESTOR` report those levels without payload or client credentials, in
acknowledged and `NO ACK` modes alike.

When the driver rejects the request to send `SUBSCRIBE`, `MqttTopicIngestorError::Subscribe` keeps
the driver's `ClientError` beneath it. The driver's message gives the kind of request failure.

An explicitly refused `SUBACK` keeps `MqttTopicIngestorError::SubscriptionRefused` beneath the
same resume context. Both subscription refusals require session retirement before another
attempt: an empty retained session cannot clear the failure or report readiness. Cleanup failures
keep their typed retirement report and the pending phase, including across suspension. Once
cleanup succeeds, the next attempt must obtain an accepted subscription grant.

MQTT input retirement reports `RuntimeError::RetireIngestorEntity`, naming its domain and
ingestor, above the connector's `MqttTopicIngestorError::RetireInstance` and instance index. The report
keeps typed client and connection causes, an unsubscribe refusal's reason codes, or the cleanup
deadline's budget. An invalid client configuration keeps the vocabulary's refusal, and client
construction keeps its driver cause. Cleanup failures at the preceding endpoint are rendered once
into runtime error events and do not fail a drop or a domain rebuild, or prevent moving to another
reachable endpoint. In an entity swap, failure to prepare the replacement's sessions the preceding
input never connects remains an installation failure. A domain rebuild prepares none: an instance
that owes its session a retirement reports a failed one as its transient error until a retry
succeeds, and so a payment the cluster did not record, as `MqttTopicIngestorError::RecordRetirement`
naming the instance above the cause beneath. Neither path rejects a record or confirms payload delivery.

Pulsar input retirement reports `RuntimeError::RetireIngestorEntity` above the connector's
`PulsarTopicIngestorError::RemoveSubscription`, which names the subscription and its qualified topic.
Beneath it is the step that failed: the client's connection failure, `JoinSubscription` or
`Unsubscribe` above the driver's `pulsar::Error`, which keeps a refusal's server error and reason,
or `RemovalDeadline` with the connection budget it exceeded, also when a removal the broker refused
has no time left to try again. A client whose configuration does not
resolve keeps `IngestorConnectorStartError::ClientConfiguration` beneath the retirement context instead. Each
report is rendered once into runtime error events and never fails the drop or replacement.
Comparing a replacement's subscription retains URL parse causes beneath `PulsarTopicIngestorError::ClientConfig`,
or uses `InvalidServiceAddress` for an unsupported service scheme or missing host, beneath the
retirement context. A comparison failure preserves the subscription and is reported separately
from any failure to start the replacement. A provisioned
subscription that does not exist is `PulsarTopicIngestorError::MissingSubscription` beneath
`IngestorError::Misconfigured`, which the ingestor's misconfigured status shows by its subscription
and topic; a check that could not learn whether the subscription exists is `VerifySubscription`
above the driver's error. A join or lookup the broker answers with `TopicNotFound` or
`SubscriptionNotFound` is `MissingTopic` or `MissingSubscription` the same way, with the broker's
typed `PulsarRefusal` attached. A join the broker refuses otherwise is `SubscriptionRefused`, and a
refused lookup of the topic's partitions is `LookupRefused`; each holds the topic and the typed
`PulsarRefusal` with no driver error beneath it, so the ingestor's status shows the broker's server
error and reason. The ingestor's declared outcomes decide the context above them:
`AuthenticationError` and `AuthorizationError` are `IngestorError::Misconfigured`, and any other
refusal stays the transient `IngestorError::Resume`. `ConsumerBusy` and `ServiceNotReady` hold only
for now, so at open they leave the instance to its first resume, which reports them; any other
refusal fails the open. A join that fails without a refusal is `Subscribe` above the driver's error.

A Kafka emitter keeps librdkafka's `KafkaError` when a producer failure ends admission or a
delivery report leaves a confirmed publish's record unresolved. A setup refusal is
`EmitterWriteError::Misconfigured` and other unresolved writes are `EmitterWriteError::Publish`.
A write whose delivery report or refused record says its topic does not exist keeps
`MissingExternalEntity` naming the topic between the misconfigured write and the driver's error.
Any other answer stays as librdkafka gave it, even for a topic deleted under the write, which
librdkafka can report as an unknown partition (`_UNKNOWN_PARTITION`); the topic check before the
next attempt then names the missing topic.
The Kafka declaration maps typed driver codes to their outcomes. Where a broker answered the
record, `error.external_code` keeps librdkafka's name for the answer.
The emitter uses a metadata request to check the topic before it publishes. A confirmed absence
names the topic through `EntityVerificationError::Missing`. A refused login or topic access is
`Refused`. librdkafka reports a refused login on the client's event queue rather than as the
lookup's answer, so a refusal whose code the authentication section of the Kafka outcome table
declares explains a lookup it interrupted, above that lookup's own failure. Any other interrupted
lookup is `Unavailable`. The report retains the driver's typed cause where available. These
outcomes keep staged records available to the host's recovery policy.
Temporary `QueueFull` applies confirmation-window backpressure in `ACK`; in `NO ACK` it is the
producer failure that ends the attempt. A payload exceeding the entire native queue byte capacity
is a record rejection naming the payload bytes and the capacity in either mode. An empty-window
queue wait that expires reports `KafkaQueueWaitError::TimedOut`, retaining the producer's
`QueueFull` beneath it; a wait whose deadline cannot be represented uses `DeadlineOutOfRange`.
A record the producer
drops without a delivery report keeps the report channel's cancellation the same way. Each carries
the connector's description of the failure for the emitter's transient error, and a missed `ACK
TIMEOUT` is again the confirmation window's `ConfirmationWindowError`. A delivery error about the
record itself, an invalid or oversized message, timestamp or record, rejects that record through
the emitter's error arms instead. A record whose `TIMESTAMP` falls before the Unix epoch's first
millisecond, which a Kafka record cannot carry, is a record rejection in either mode before the
producer takes it, rendered from `KafkaCreateTimeError::BeforeFirstMillisecond` with the timestamp.
A producer that librdkafka cannot create keeps its `KafkaError` beneath
`EmitterOpenError::Initialize`, and an `ACK TIMEOUT` longer than librdkafka's `delivery.timeout.ms` can
hold is `KafkaMessageTimeoutError::TooLong` beneath `EmitterOpenError::InvalidConfiguration`. A
finish whose deadline passes is `EmitterFinishError::Unsent`, which counts the records whose
delivery report has not been served and never the errors, statistics or other events waiting in the
producer's queue. The deadline is its whole cause: librdkafka keeps trying until then and reports no
failure of its own, so a Kafka finish has no `EmitterFinishError::Flush`.

A Kafka ingestor classifies an unknown topic from a subscription or topic metadata as
`KafkaTopicIngestorError::MissingTopic`, retaining the driver's typed `KafkaError` as an attachment.
`DESCRIBE INGESTOR` shows the named topic as `misconfigured` until it becomes available.
Authentication and authorization refusals from the driver also show as `misconfigured`.
Partition watches recognize `MissingTopic` as an empty topology. A Kafka client's attempt to set
a host-owned key, such as `delivery.report.only.error`, is
`ClientConfigSchemaError::Reserved` beneath the registry's client context, naming the domain,
client and owned key without its configured value. The emitter, ingestor and both inspectors
pass the client's `allow.auto.create.topics` setting to librdkafka, or leave its producer or
consumer default in place when the client omits it. A key librdkafka reads as another name for a
property the client accepts under one name, such as `metadata.broker.list` for `bootstrap.servers`, is
`ClientConfigSchemaError::DriverAlias`, naming the key and the accepted name. A key written under
librdkafka's `topic.` prefix is `ClientConfigSchemaError::DriverPrefix`, naming the key and the
prefix. Both refusals sit beneath the same client context and carry no configured value.

A Kafka record timestamp outside the instants a `DATETIME` holds is not an ingestor failure. The
message hands it over as an unrepresentable `metadata.timestamp` value described by its
milliseconds, never as a wrapped or absent instant, and the host refuses the record as a message
error with class `validation` and operation `admit` only where a route or `TIMESTAMP AT` reads that
field. A record at the last offset Kafka's signed offsets reach has no next position, which is
`KafkaTopicIngestorError::OffsetOverflow`, naming the topic and partition, beneath
`IngestorError::Read`: an ingestor read failure, not a codec rejection. When a later record in a
collected read fails that way, the ingestor returns the valid gathered prefix first and keeps
exactly one report for its next admitted read. A cancelled read leaves that report pending.

A Kafka ingestor keeps librdkafka's `KafkaError` beneath `KafkaTopicIngestorError::CommitOffset`, which names
the consumer group, when the group's coordinator refuses an offset commit. A commit the coordinator
does not answer within thirty seconds is `KafkaTopicIngestorError::CommitUnanswered`, and a blocking-pool
job that ends without the answer keeps its `JoinError` beneath `KafkaTopicIngestorError::CommitTask`. The
commit of an acknowledged batch fails beneath `IngestorError::Acknowledge`, so the ingestor's
transient status in `DESCRIBE INGESTOR` shows the deepest cause, such as the driver's description of
the refusal, and the host rejects the batch's positions, which the ingestor reads again. The commit a
`MODE NO ACK` consumer makes as it leaves its group fails beneath `IngestorError::Suspend` or
`IngestorError::Close`, which the ingestor loop reports as a runtime event. None rejects a record.

Kafka control-call admission keeps `AdmissionError` beneath `KafkaTopicIngestorError::ControlAdmission`,
and a refused queue or failed admitted worker keeps `ExecutionError` beneath
`KafkaTopicIngestorError::ControlExecution`. These are transient failures of resume, rejection or
acknowledgement, rather than failures to decode a record. A control call that exhausts its native
`socket.timeout.ms` budget reports `KafkaTopicIngestorError::ControlTimeout` with that bound. Metadata,
watermark, timestamp and seek failures preserve the driver's typed cause beneath the operation
that failed.

After an explicit domain start is accepted, another explicit start in the canonical-position read
ends that resume attempt with `KafkaTopicIngestorError::UnresolvedDomainStart` beneath
`IngestorError::Resume`. Its typed fields retain the accepted and observed generations. The host
retries on its existing cadence; the connector polls only after it has canonical resume positions.

A timestamp lookup whose answer carries a partition error keeps that `KafkaError`
beneath `KafkaTopicIngestorError::ResolveTimestampOffsets`. A consumer-group rebalance runs in the consumer's context, which has no caller to return a failure
to: a rejected partition's floor that cannot be set on the assignment, and an assignment or
revocation librdkafka refuses, are logged at `warn` with the driver's error, and the partition then
starts where the group's committed offset or the ingestor's `START AT` places it.

A Kafka consumer takes the commands charge of the job that will destroy it before it is created,
and a refused charge keeps `AdmissionError` beneath `KafkaTopicIngestorError::RetirementAdmission`. It
fails the ingestor's open or the partition inspector's start, as transiently as a refused control
call. A Kafka producer takes the same charge, and a refused one keeps `AdmissionError` beneath
`KafkaProducerStartError::RetirementAdmission` beneath `EmitterOpenError::Initialize`, whose
description names the refused charge; the emitter starts again after its retry delay. See
[Kafka client retirement](./connector-contract.md#kafka-client-retirement). A retirement has no
caller to fail, so its supervisor reports a destruction job that panicked at `debug`.

A publish whose idempotent producer librdkafka ended for good keeps the driver's failure of the record
beneath `KafkaProducerEnded`, which names the code librdkafka ended it with, beneath
`EmitterWriteError::Misconfigured` for `CLUSTER_AUTHORIZATION_FAILED` and `EmitterWriteError::Publish`
for every other code. Its description is librdkafka's reason, and a code a broker answered with is the
failure's `ExternalErrorCode`. The emitter's next resume opens another producer and logs the end it
replaces at `warn`, also where no publish met it. A resume whose ended producer still awaits answers
keeps `KafkaProducerEnded` beneath `KafkaProducerUnanswered`, which counts them, beneath
`EmitterLifecycleError::Resume`, or `ResumeMisconfigured` for the same code.

ClickHouse and SQS reach the node resolver through their drivers' own DNS hooks, which hand the
driver the resolver's `DnsLookupError` as the failure of the lookup. The driver carries it as a
cause of its connection error, and the connector finds it there by type and keeps it as the context
beneath its existing infrastructure failure: `EmitterWriteError::Publish` for a ClickHouse insert or
an SQS send, the contract's `EntityVerificationError::Unavailable` while an SQS ingestor or emitter
looks up its queue, and the `SqsQueueIngestorError` of receiving or deleting beneath the ingestor's
`IngestorError`. An SQS instance looks its queue up as the verification its host runs after a
resume, so a failed lookup is an `EntityVerificationError`: `Missing`, which names the queue the
service does not have, and `Refused`, for a lookup the service denies, beneath
`IngestorError::Misconfigured` or `EmitterLifecycleError::ResumeMisconfigured`, and `Unavailable`
beneath `IngestorError::Resume` or `EmitterLifecycleError::Resume`. The host shows a missing or
refused queue as the instance's misconfiguration and an undecided lookup as its transient error,
and retries both. The failure's message names the host and the lookup failure, which
`DESCRIBE EMITTER` and `DESCRIBE INGESTOR` show. Any other failure to reach the service, such as a
refused connection or a certificate that does not name the configured host, is described by every
cause of the driver's connection error, which describes the connection and carries neither
credentials nor a record. An answer from the service itself is the typed `SqsAnswer` beneath the
step it ended, which names the request and the service's code, such as `SQS SendMessage failed: the
queue service answered AccessDenied`, and never the service's message, which can repeat what the
request carried. The report keeps the original SDK error as an opaque attachment, so code can
inspect it by type while neither normal display nor debug output exposes the raw service response.
The outcomes the SQS entities declare decide what it means: a record rejection
fails that record alone, through `RejectedEmitterMember::external` or, for `MessageTooLong`,
`over_destination_limit`; a misconfiguration ends the step beneath `EmitterWriteError::Misconfigured`
or `IngestorError::Misconfigured`, and an answer naming a queue the service does not have makes the
instance look its queue up again before its next request, a lookup that names the queue. The SQS
outcome declarations recognize both the query-compatible KMS code, such as
`KMS.AccessDeniedException`, and the JSON error type, such as `KmsAccessDenied`. The diagnostic uses
the code the SDK read from that response. A refused encryption policy, disabled or missing key, or
invalid configured credential makes the host retry from `BACKOFF`, growing the delay to `MAX`.
The host uses the ordinary retry schedule for throttling, unlisted answers, service-side faults,
and `KMS.InvalidStateException` (JSON `KmsInvalidState`), which can describe a temporary key state.
None of the failures to reach the service is a record rejection, and none acknowledges input. An
ingestor read the host cancelled still waits for its receive in flight. A service that has not
answered it within 10 seconds of the cancellation ends the read with
`SqsQueueIngestorError::CancelledReceiveUnanswered`, which names that budget, beneath `IngestorError::Read`.

An SQS batch send keeps typed reasons for entries that failed, results that were duplicated or named
an unknown entry, and entries with no result. A failed entry with a code is shown with its request
identifier, as in `SQS batch entry m2 failed with ServiceUnavailable`. An unknown identifier that
cannot be read as an entry number is described without printing the service's raw text. The
first coded unresolved entry supplies `error.external_code` unless a later entry reports a
misconfiguration, which takes precedence. Confirmed records and definite refusals settle once.
If a publish has no resolved queue URL, or the SDK refuses to build an entry, the connector returns
a typed publish failure and leaves the unsent records for the host.

An SQS receive whose system attribute cannot be represented in its declared metadata type reports
`SqsQueueIngestorError::SystemAttribute` with the typed attribute name beneath `IngestorError::Read`.
The original integer-parse or timestamp-range cause remains inspectable in the report. The
diagnostic prints no attribute value. An omitted attribute remains an optional metadata value;
an invalid receive count or timestamp never becomes zero or null.
The host shows it as the ingestor's transient error; nothing is rejected or acknowledged, and a message
the receive was returning stays invisible until its visibility timeout.

An SQS request that runs out of its client's `timeout_ms` keeps the connector contract's
`DeadlineElapsed` as its innermost cause, naming the request, the key and its bound: the queue
lookup, a receive after its long poll, a delete, a send or a batch send. It sits beneath the same
context as any other failure of that request, so the ingestor host shows it as the deepest cause, such
as `the SQS queue lookup did not finish within timeout_ms 5s`, and an emitter attaches its message
last, which `DESCRIBE EMITTER` shows. An SQS client whose keys its connections cannot use is
`InvalidSqsClientKey`, which names the key, above its cause: the contract's `ClientConfigError` for
a missing key, an invalid deadline or a `tls_ca_file` it [cannot use](#tls-files), which stands
beneath `TlsClientConfigError::ParseCaCertificate` when the file is damaged or holds no certificate,
and `TlsClientConfigError::AddCaCertificate`, above rustls's error, for a certificate that is no
trust anchor. The ingestor reports it as
`SqsQueueIngestorError::ClientConfig`, the emitter as `EmitterOpenError::InvalidConfiguration`, and
`CREATE SQS CLIENT`, which reads the client
the same way before it commits it, as `OfflineClientConfigError::InvalidKey`, whose public message
names only the key.

OTEL refuses a row it cannot convert with an `OtelRecordError`: the rule the row broke, typed with
the key it was mapped to and what the rule requires, such as the type or the number of hexadecimal
digits. When OTLP cannot carry the value itself, the value's own type or range error stays beneath.
No sentence is built while the row is converted. It is rendered once, when the invalid-record
rejection is constructed, and the mapped key is the affected field.

Database emitter insert reports keep transport driver or pool causes while the connector inspects
the current typed error for definite row rejection. Postgres SQLSTATE, MySQL
SQLSTATE and code, and ClickHouse named rejection remain the same external classifications.
Database response text that could quote a bound value is discarded after extracting that safe
classification; diagnostics do not quote the row payload.

The Snowflake connector keeps the reasons of a failure apart. `RequestError` is an exchange that
brought no usable answer, such as a broken connection or an elapsed deadline. `AnswerError` is an
answer that refuses the request, contradicts itself or has a form the SQL API does not document. A
reported failure that names no statement is a refusal of its request. `StatementFailure` says why an
insert does not count as done: it failed, was cancelled, is no longer known, states another number
of rows than were sent, or found the table changed. `TargetError` names the first thing that is
wrong with the table or with its user's `AUTOCOMMIT`. Each keeps its own cause beneath it, so
`DESCRIBE EMITTER` can show `SNOWFLAKE insert failed: the statement failed: 000904 (42000)`. The
`message` of an answer can quote a bound value, so it is never read. Every transport error loses
its address before it is reported.

A Pulsar message refused for good is a `PulsarRecordError`, owned by the Pulsar emitter: a message
larger than the maximum message size the broker announced, which carries the measured size of its
metadata and payload and the limit as typed fields, a message the broker answered with a
`NotAllowedError` whose reason the emitter's outcomes declare, larger than the topic's
`maxMessageSize` or due beyond its maximum delivery delay, which carries the broker's reason, or a
record whose envelope sets a time its
message cannot carry, which carries the `PulsarMessageTimeError` naming that time: a `TIMESTAMP`
before the Unix epoch's first millisecond, or a `DELIVER AFTER` past the last timestamp, with the
batch's execution time and the delay. Each becomes a record rejection with class `refused` and
operation `publish`. Every other failure of the client, its connection or the broker stays an
infrastructure failure of the attempt, which the emitter retries, unless the emitter's declared
outcomes make the broker's answer its setup's. A refused credential is
`EmitterOpenError::DestinationMisconfigured` above the client's `PulsarClientError::Refused`. A
topic the broker does not have and creates none of, or a role it does not authorize for the topic,
is `EntityVerificationError::Missing` or `Refused` naming the topic, above the broker's
`PulsarRefusal`; a resume reports it beneath `EmitterLifecycleError::ResumeMisconfigured`, and a
write that registered its producer again beneath `EmitterWriteError::Misconfigured`.

The Pulsar emitter preserves the driver's `pulsar::Error` beneath `EmitterWriteError::Publish` for
enqueue failures and failed receipts, with its description in a printable attachment. Its shared
confirmation window owns a missed `ACK TIMEOUT` as `ConfirmationWindowError`. A `NO ACK` finish
keeps the first failed receipt beneath `EmitterFinishError::Flush`; if its deadline expires with
receipts still unanswered, `EmitterFinishError::Unsent` counts those receipts, retaining an earlier
driver failure beneath it when present. An unanswered receipt leaves delivery unknown rather
than proving that the broker did not store the message.

Pulsar receive conversion uses `PulsarTopicIngestorError::PublishTime`, `EventTime` or `SequenceId`
under `IngestorError::Read`, retaining `TimestampError` or `TryFromIntError` as the typed cause.
Each field error carries the received topic and full message position. A valid batch prefix reaches
the host before a later conversion or driver receive failure is reported on the next active read;
cancellation leaves that pending failure available. An unsupported present value never becomes a
missing metadata field.

A Pulsar ingestor classifies an acknowledgement or a redelivery request that did not take effect in
`PulsarTopicIngestorError`, beneath `IngestorError::Acknowledge` or `IngestorError::Reject`. An
acknowledgement the broker answered with a server error is `AcknowledgementRefused`, whose typed
`PulsarRefusal` keeps the server error, absent for a code the client does not know, and the reason
the broker gave. An acknowledgement nothing answered is `AcknowledgementUnconfirmed`, and a
redelivery request the consumer could not send is `RedeliveryRequestUnsent`; both carry a typed
`PulsarUnresolvedRequest` naming whether the client's operation timeout passed, the connection
closed or the consumer stopped first, because the broker may or may not have applied the request. A
client failure the ingestor does not classify keeps the driver's error as the typed cause beneath
`Acknowledge` or `NegativelyAcknowledge`, and an ingestor that holds no consumer, as between a
suspension and the next resume, reports `ConsumerClosed`. The innermost context is the reason
`DESCRIBE INGESTOR` shows. Suspending or closing the ingestor closes its consumer: a close the client
could not complete is `Close` above the driver's `pulsar::Error`, which keeps a refused close's
server error and reason, beneath `IngestorError::Suspend` or `IngestorError::Close`, and the host
reports that whole chain in a runtime error event.

Both Pulsar directions connect through one builder, whose `PulsarClientError` says why a client did
not connect. `Configuration` keeps the client configuration or TLS cause beneath it. `Refused`
carries the `PulsarRefusal` a broker answered the connection with, such as an `AuthenticationError`
for a missing or rejected credential. `NotOpened` keeps the driver's `pulsar::Error` beneath it for
a connection that never opened, including a TLS handshake that failed. An ingestor reports it beneath
`PulsarTopicIngestorError::Connect`. An emitter reports `Configuration` beneath
`EmitterOpenError::InvalidConfiguration` and the others beneath `EmitterOpenError::Initialize`, and
attaches the failure's whole chain, so its transient status reads
`the PULSAR broker refused the connection with AuthenticationError: ...` or
`no connection to the PULSAR broker opened: Connection error: ...`.

NATS client option preparation keeps schema, address and user-seed refusals and credentials-file
I/O or parsing failures beneath their owning typed contexts. Base32 and AWS-LC key preparation
retain their typed causes; seed length, kind, checksum and incomplete credential sections have
value-free typed failures. A credentials-file I/O failure is an opaque typed attachment so no
confidential path is rendered. Executor admission, execution or cancellation failures retain their
typed causes under `NatsClientOptionsError::CredentialsPreparation`; they judge no credential and
map to `NatsSubjectIngestorError::ClientPreparation` or emitter `Initialize`, rather than invalid
configuration. The async-nats callback requires its `AuthError`
and is the library projection boundary for an AWS-LC nonce-signing failure. Schema
exclusion errors name the two authentication keys without their values. Ingestor and emitter
configuration failures preserve those reports, and a broker authentication refusal retains the
driver's typed connection failure. Emitter status preserves the driver's connection description,
including its cause, while the report retains the typed driver error for inspection. Authentication
preparation already projects credentials-file and seed failures through value-free contexts before
the driver connects. The driver's refusal of a client's TLS files is the exception to its
description: it can repeat what a file holds, so the [failure of that file](#tls-files) is reported
in its place, beneath the ingestor's connection context or emitter `Initialize`. Public
client-validation outcomes continue to expose only reviewed, value-free contexts.

A NATS ingestor whose client loses its connection to the server reports
`NatsSubjectIngestorError::ConnectionLost` beneath `IngestorError::Read` once it has handed over what the client
received, and each reconnect that fails reports `NatsSubjectIngestorError::Connect` beneath
`IngestorError::Resume`; the ingestor host shows the deepest cause as the ingestor's transient error.
The driver's `ConnectError` remains beneath `Connect`, so a peer that closes before its initial
INFO message is reported as `expected INFO, got nothing`. A login the server refuses is
`NatsAnswer::LoginRefused` beneath `Connect` in place of the driver's error, and a subscription it
refuses ends the read with the server's notice as `NatsAnswer::Refused` beneath
`NatsSubjectIngestorError::Subscribe`; both are beneath `IngestorError::Misconfigured`. The driver's ordered header decoder
keeps invalid UTF-8, header-name, header-value and checked-offset conversion failures as typed
causes under `io::Error`; these remain transport failures, separate from projected delivery-field
failures. A NATS STREAM ingestor's consumer lookup is its verification: the server's answer that its stream
or consumer does not exist is `EntityVerificationError::Missing` naming it, a lookup the server
refuses is `Refused` with the server's `NatsAnswer` notice beneath it, and one that learned nothing
keeps the driver's `ConsumerInfoError` beneath `Unavailable`, each beneath
`NatsStreamIngestorError::VerifyConsumer`; a consumer it cannot read as declared is `PushConsumer` or
`AcknowledgementPolicy`. All but `Unavailable` are beneath `IngestorError::Misconfigured`, the rest
beneath `IngestorError::Resume`. A pull request, an acknowledgement or an inbox subscription the
server refuses with a notice ends the step with the `NatsAnswer` beneath
`NatsStreamIngestorError::Refused`, beneath `IngestorError::Misconfigured`. A pull request the server refuses is `PullRefused` with a `NatsPullRefusal`
holding the server's status and the description it gave, if any, beneath `IngestorError::Read`, and a lost connection is `ConnectionLost`.
An acknowledgement or a negative acknowledgement the server does not answer keeps the client's
`RequestError` beneath `Acknowledge` or `NegativelyAcknowledge`, and one without a connection to
send it on is `Disconnected`. A pull release that reaches the client's `timeout_ms` keeps
`DeadlineElapsed` beneath `NatsStreamIngestorError::Release`, reported through
`IngestorError::Suspend` or `IngestorError::Close`. Those lifecycle reports also preserve a lost
connection or the driver's typed inbox-drain or flush failure. A
NATS STREAM emitter's `verify_entity` reports `EntityVerificationError::Missing` with the stream
name if its lookup finds no stream, `Refused` with the server's `NatsAnswer` notice beneath it if the
server refuses the lookup, and `Unavailable` with the driver's typed cause beneath it otherwise; its
public emitter status uses the verification's value-free display text. A publish no stream answers,
and a `PubAck` with JetStream error code 10060, keep the driver's `PublishError` beneath
`NatsStreamPublishError::NotTaken`, which names the stream and the subject, beneath
`EmitterWriteError::Misconfigured`, with the code attached where the answer carried one; a publish
the server refuses keeps its `NatsAnswer` beneath `NatsStreamPublishError::Refused`. Either makes the
emitter look its stream up again before it publishes more. Other NATS JetStream publish failures keep
the driver's `PublishError` beneath `EmitterWriteError::Publish` when the client does not take a
record within `ACK TIMEOUT` and when a record's `PubAck` fails, each with the connector's
description of the failure for the emitter's transient error. A message above the server's
`max_payload`, or a `PubAck` with JetStream error code 10054, becomes a record rejection with class
`destination_limit` and operation `publish`, the latter carrying its code, and a missed
`ACK TIMEOUT` is the confirmation window's `ConfirmationWindowError`.

A NATS server's refusal is the typed `NatsAnswer`: `LoginRefused` for a refused login, which every
NATS entity's resume keeps beneath its connection failure as a misconfiguration, and `Refused` with
the server's notice for a refused publish or subscription, which the declared outcomes match by its
text because the driver gives it no code. A Core NATS write the server refused fails as
`EmitterWriteError::Misconfigured` with the notice beneath it.

A ZeroMQ ingestor keeps the driver's `ZmqError` as the typed cause of its `ZeroMqPullIngestorError`. `Bind`
and `Connect` name the configured address and sit beneath `IngestorError::Resume`, and `Receive` sits
beneath `IngestorError::Read`. The rendered chain therefore names both the address and the driver's
cause, and the ingestor host shows the deepest cause as the ingestor's transient error, such as the
operating system refusing a bind because another socket holds the address.

A ZeroMQ emitter keeps the driver's `ZmqError` as a typed frame beneath its
`ZeroMqPushEmitterError`, so a caller finds both by type. `Bind` and `Connect` name the configured
address and sit beneath `EmitterOpenError::Initialize`, which a resume places beneath
`EmitterLifecycleError::Resume`, and a send the driver refuses is `Send` beneath
`EmitterWriteError::Publish`. A PUSH socket without a peer hands the message back inside the
driver's error, which then holds the record's payload, so that failure is `NoPeer` with no driver
error beneath it and the report holds no payload. Each of these failures attaches the rendered
chain of its `ZeroMqPushEmitterError` as the emitter's transient error: the step, the address and
then the driver's cause, such as the operating system refusing a bind because another socket holds
the address. A connect or a send that runs out of `connect_timeout_ms` or `timeout_ms` keeps its
`DeadlineElapsed` beneath the same contract contexts and shows the elapsed deadline.

### Connector Status Observation

An outbound WebSocket peer's Close preserves its status code and reason as the typed cause of a
resume failure during signaling or a read failure after readiness, and of a misconfiguration where
the entity declares its code one. A Close without a status has its own typed
state, distinct from an ended stream. The signaling engine reports that distinction to its caller;
the outbound connection flushes the queued reply within the one-second control-frame budget before
returning the resume failure. Transport failures keep the WebSocket driver's
error beneath `IngestorError::Read`. A locally initiated close whose handshake exceeds its one-second
budget keeps a typed timeout beneath the suspend or close context, and one whose transport fails
keeps the driver's error beneath `WebsocketsConnectionIngestorFailure::CloseTransport`. The broker
host retains a read failure and its growing retry delay across successful reconnects until a batch
is accepted. A
broker ingestor's acknowledgement that its transport fails to confirm, and a rejection it fails to
take back, become the ingestor's transient status with the innermost context of the ingestor's
report as the reason, and only a later confirmed acknowledgement clears it.

An ingestor's acknowledgement wait ends with a typed `IngestorAcknowledgementOutcome`:
`Acknowledged`, `Failed` with the reason the failing share of its tree gave, `TimedOut` with the
`ACK TIMEOUT` the tree stayed silent for, or `Shutdown`. The timeout is a property of the bounded
wait, which `AckWaitOutcome::TimedOut` carries as a `Duration`; a root itself resolves only as
acknowledged or failed, and no text encodes a timeout. The host reports a failed tree as `ingestor
ACK chain failed for ingestor '<name>' in domain '<domain>': <reason>`, and an expired wait as a
timeout naming its bound, `ingestor ACK chain for ingestor '<name>' in domain '<domain>' timed out:
no acknowledgement progress within ACK TIMEOUT <duration>`. Both reject the batch, and both are
counted by outcome; see [Ingestor Acknowledgement And
Lifecycle](metrics-and-observability.md#ingestor-acknowledgement-and-lifecycle). The
`nervix_ingestor_transient_failure` gauge projects the same transient status `DESCRIBE INGESTOR`
shows, for the task that currently runs the unit.

A WebSockets connection's idle expiry keeps `DeadlineElapsed` with the explicit
`idle_timeout_ms` key, or `WebsocketsConnectionIngestorFailure::IdleTimeout` with its derived effective budget,
beneath `IngestorError::Read`. The fieldless timer expiry is retained as a typed attachment, so the
innermost context projected into `DESCRIBE` still names the actionable key or bound. A ping the
transport does not take within the one-second control-frame budget, and a close handshake that does
not finish within it, keep their expiry the same way beneath
`WebsocketsConnectionIngestorFailure::PingTimeout` or `CloseTimeout`, which name that budget.
Oversized frames or messages retain the driver's typed capacity failure and end that connection's
read.

Each ingestor or emitter publishes its safe transient error and optional retry together. An emitter
retains task-owned and connector-owned failures independently in one atomic publication. A publish
or commit outcome clears the task failure; a retained connector's progress clears the connector
failure. MQTT packet progress therefore preserves the host's unanswered-publish diagnostic until
the task succeeds. Repeated healthy operations only read, and reporting a task error without
selecting a new retry preserves that task's active retry. DESCRIBE renders both retained errors
with their `task` and `connector` owners when both fail. It selects an active task retry, then an
active connector retry, then a task error without a retry, rendering that retry's backoff and
remaining wait from the same immutable publication as the errors. A failed record obtains
its prepared message-error route from its task's retained routing publication and preserves that
plan while its VM program and delivery execute.

### Console Drafts

The visual hash-map and Roto UDF forms validate incomplete drafts before rendering canonical
Plexus. Missing resource versions, codec output fields, argument types, or source are shown as form
validation errors while the draft stays editable. After submission, lookup loading and Roto
compilation or test failures retain their server diagnostics; correcting the same draft starts a
new command without claiming the failed creation succeeded.

Junction and reingestor drafts report the input, materialized dependency, route, or assignment
whose required reference or expression is incomplete. A retained reference whose domain or
upstream choice changed is reported as a changed context and must be selected again. These are
local draft errors before canonical Plexus exists. A completed Model still passes through registry
validation, whose schema, branch, sensitivity, and graph diagnostics remain authoritative and
appear in the editable form after a rejected submission.

## Absence, Validation, And Planning

### Materialized Dependencies

Materialized dependencies run in declaration order against the current branch. An available
record binds at once. A declared default supplies typed constant fields, with omitted optional
fields becoming typed nulls. `REQUIRED SKIP` drops that message; `REQUIRED WAIT` retains its batch
in memory, applies backpressure, and restarts resolution from the first dependency after progress.
These are successful *resolution outcomes*, not error reports. A missing record during an ownership
handoff may take the same declared policy when a remote description says rejected, absent, or not
ready. A transport failure or an executed remote failure does not become absence. A remote read
has no deadline of its own: a busy owner delays the message rather than failing it. When a
connection to a live owner breaks while describing or transferring a snapshot, the read waits
for a replacement connection and asks again from the start; if an installed routing revision
moves the unit to another owner before the read completes, that handoff becomes absence so the
reader follows the new owner. When the owner leaves cluster membership, the domain stops, or an
executed remote read fails, the read ends as a failure.

Schema mismatch, a repeated dependency, an invalid default expression, a missing required default
field, and a snapshot that cannot be decoded are failures. The materialized read or snapshot owner
reports them with relay and placement context, and the branch-local processor that resolved the
dependency names its branch. Branch-local processor and relay failures name their branch
the same way, so another branch cannot be mistaken for the failed one. A failure names a branch
by the fingerprint of its key, as described under
[Sensitive Data And Observability](#sensitive-data-and-observability), and unparametrized work as
`unparametrized`. [Data Plane](./data-plane.md) owns branch execution and
[Cluster Interconnect](./interconnect.md) owns snapshot exchange.

The materialized installation owner refuses a snapshot of an earlier owner history or a lower
revision with `RuntimeStateOperationError::MaterializedSnapshotRevision { received, current }`, and
one from an earlier branch lifecycle with
`MaterializedSnapshotBranchGeneration { received, current }`, preserving both values in each
diagnostic. It checks these before publishing any restored row, alongside assignment validation. An
assignment that no longer grants the installation fails as `RuntimeStateOperationError::Authority`
with the assignment's `StateAuthorityError` beneath, and the snapshot exchange keeps the refusal
beneath its own install failure. A snapshot names no assignment, so a cached one still answers after
the node was assigned the relay again; an assignment that ends during encoding remains the snapshot
owner's typed `OwnershipChanged` failure.

```mermaid
sequenceDiagram
    participant Processor
    participant Resolver as Materialized resolver
    participant State as Relay state
    Processor->>Resolver: Resolve ordered dependencies in branch
    Resolver->>State: Read current branch record
    alt Record available
        State-->>Resolver: Typed fields
        Resolver-->>Processor: Ready
    else Record unavailable
        State-->>Resolver: No record
        Resolver-->>Processor: Skip, Wait, or declared default
    else Read or snapshot fails
        State-->>Resolver: Typed failure
        Resolver-->>Processor: Report with relay and branch context
    end
```

### Registry Validation And Planning

An ingestor reading an undeclared `payload` field is
`RegistryError::UndeclaredIngestorPayload`. It names the domain, ingestor, entity, field, the
`FILTER WHERE` or destination route that read it, and the payload fields that entity declares.
`payload.rows` is therefore refused for a transport entity with `payload.bytes` in its diagnostic.
The runtime keeps an Arrow column-construction failure beneath `IngestMetadataError` as a typed
cause for both metadata and payload projection.

Connector declaration failures carry `RegistryError::InvalidConnectorDeclaration` with the domain,
typed node identity, and a `ConnectorDeclarationIssue` naming the refused clause or mapping key.
Duration failures retain the duration reader's typed cause; an unschedulable duration and an
inverted retry range are distinct issues. A mapped-value type failure reports the declared type
and the expression's inferred Arrow type, such as `VALUES key 'severity_number' requires I32,
found Int64`. If expression inference fails before a type exists, `MappedExpressionInference`
names the declared section and destination key while retaining the VM's typed `CompileError`
beneath it. The registry associates the compile error's operation span with the lowered mapping;
it does not recover a key from diagnostic text or expose a generated assignment name. A null-only
mapping is refused at this boundary during both `CREATE` and `ALTER`.
An envelope clause or `PROPERTIES` key the entity does not declare is
`ConnectorDeclarationIssue::Envelope`, carrying the vocabulary's typed
`EnvelopeDeclarationError` that names the entity and the clause or key; an envelope duration
reuses the duration issues under `DELIVER AFTER` or `DELAY`, and an envelope expression that is
not an exact, non-null, non-sensitive value of its type is `EnvelopeValue`, naming the clause or
key and the expected type with its typed inference or admission failure beneath it. `KEY` admits
exactly `STRING` or `BYTES`; it neither casts another type nor turns a nullable expression into an
absent transport key. Its `branch` binding retains the branch schema's sensitivity, including
during `ALTER`. Omitting `KEY` carries no key. A per-record evaluation failure instead rejects
that record through the emitter's error arms, retaining the same outcome as other
computed envelope values. `PARTITION FROM BRANCH` requires a named source parametrizer before the
emitter can become active. An `SQS QUEUE` emitter that
writes `DELAY` for a FIFO queue, a `DELAY` other than whole seconds up to 900s, or a
`DEDUPLICATION ID` for a standard queue is refused with `SqsFifoQueueDelay`, `SqsDelay` or
`SqsStandardQueueDeduplication`, naming the queue or the duration as written. These are command
refusals before publication, including during `ALTER`, rather than retried ingestor or emitter
initialization failures. They never include a record's values. An ingestor whose delivery mode lacks
the option choices its entity declares for it, such as an MQTT `ACK` mode outside a persistent
session at QoS 1 or 2, is `ConnectorDeclarationIssue::Delivery`, carrying the vocabulary's typed
`UnmetDeliveryRequirement` that names the entity, the mode, every required choice and the choice the
statement writes for each option. An emitter whose publishing mode lacks the choices its entity
declares for it, such as an MQTT `NO ACK` beside `QOS 1`, is `ConnectorDeclarationIssue::Publishing`
with the vocabulary's `UnmetPublishingRequirement`, the same statement of the same facts. The grammar
refuses either statement with the same text, underlining the mode, and the registry's refusal covers
what the grammar cannot see, a `SET MODE` against the quality of service the stored emitter keeps.
The start plan reports the requirement as `EmitterStartPlanError::UnmetPublishing` for a Model that
reached it without the registry, and so has no plan to give it.

MySQL table-name construction refuses empty path parts and more than two parts with typed
`ExternalNameError` outcomes. Its offline client check refuses pool-sizing URL parameters through
`OfflineClientConfigError::PoolSizing`, whose public message names the setting key and `POOL SIZE`
without the address, credentials or parameter value. Driver URL syntax failures keep the driver
cause under the existing key-bearing offline context; public projection still renders only that
reviewed context.

Registry validation and planning refuse invalid models before graph activation. Validation names the
owning node, the route when the rule is route-local, the operation, and relevant fields or
references. A branch mismatch in an error route, for example, identifies the source route, error
relay, and both parametrizations. A flush-based route without `FLUSH EACH` or `FLUSH IMMEDIATE`
fails validation; the registry does not supply a cadence. The current registry reports this as an
invalid-model failure naming the node and output in its diagnostic. An ingestor whose body names a
client of another connector, or an endpoint of another kind, than its head's entity reads is
refused with a typed failure naming the domain, the ingestor, its connector and entity, the client
or endpoint, and both connectors or both endpoint kind phrases, such as `KAFKA TOPIC ingestor 'orders_in'
in domain 'shop' requires a KAFKA client, but client 'cache' is a REDIS client`. A `PROMETHEUS CLIENT`'s `CONFIG` is held to the keys the vocabulary declares for it when the client
is created, as every client's is. An `addr` that is a URL but not the root of an HTTP API is then
refused under a context that names the connector, the client and the domain, with the vocabulary's
`PrometheusClientConfigError` beneath it naming the key and the `PrometheusApiRootError` of the rule
it breaks beneath that, such as `PROMETHEUS client 'prom_main' in domain 'shop' cannot use its
CONFIG: invalid PROMETHEUS client config key 'addr': the URL has a query string`.
A `WEBSOCKETS CLIENT` uses the same validation boundary with
`WebsocketsClientConfigError`: unknown/repeated keys, invalid endpoint, an endpoint with a fragment
or user information, positive-duration or portable positive limit values, an unschedulable
ping-derived idle bound, TLS keys on `ws`, and unpaired identity files are typed refusals naming
their key, client and domain without printing a value. The connector's offline check reports a
`tls_ca_file` without a certificate as `OfflineClientConfigError::NoCertificate`, whose public
message names only the key, and a file it cannot read as `InvalidKey` above the contract's
`ClientConfigError`. A certificate section it cannot parse stays
`TlsClientConfigError::ParseCaCertificate` beneath `IngestorError::Open` when the ingestor opens.
`WebsocketsUpgradeHeadersError` names the connection ingestor and offending field without printing
its value; shared HTTP name, value and limit causes remain beneath it. Planning retains that typed
cause if an ingestor cannot produce its validated header collection. Rendered client values are
validated again by the connector before opening transport.
Canonical upgrade fields that exceed committed HTTP caps produce the registry's typed
`ClusterParameterLimit` at model admission or parameter transition, naming the parameter and
ingestor. The subprotocol offer contributes its canonical field bytes to that check.
`HttpRequestHeadersError` is the frame beneath the registry's `InvalidHttpRequestHeaders` context,
which names only the ingestor and its domain. It names the offending header of a polling
ingestor's `HEADERS`, and the client key of a `CLIENT SECRET` it cannot read, with the client where
the key is undeclared. It never quotes the key's value, and neither does the connector's
`InvalidDeclaredHeader`, beneath `IngestorError::Open`, when a rendered secret cannot be a header at
open.
A polling header whose known name and literal or resolved client-secret value exceed committed
policy produces `ClusterParameterLimit` at admission or parameter transition. Complete rendered
headers are checked against the host-captured caps at connector open; an over-limit value keeps
`InvalidHeader` and its typed HTTP limit cause without exposing the secret.
A polling ingestor's `METHOD` that HTTP cannot send is refused at `CREATE` and `ALTER` in the same
shape: `HttpRequestFieldError` is the frame beneath the registry's `InvalidHttpRequestMethod`
context, which names only the ingestor and its domain, as in `ingestor 'polled' in domain 'shop'
cannot use its METHOD: method is not a supported HTTP token`. A plan that names such a method all the
same fails the connector's open as `HttpRequestIngestorError::InvalidMethod`, which names the method
above the refusal of HTTP's own method type.
An Iceberg emitter's location refusal names its domain, emitter and `LOCATION`, with the
vocabulary's typed location failure beneath that context. A malformed URL retains its URL-parser
cause; a storage-scheme mismatch names the found scheme and the schemes its declared client
accepts. Namespace literals are validated external identities, and commit-size literals use the
same positive whole-byte refusal as batch-size literals before a plan is installed.
Its client schema names invalid Nervix-owned keys before commit. Offline storage inspection
projects the offending driver property key through `OfflineClientConfigError`, retaining the
Iceberg storage reader's typed error beneath it. The public refusal does not print the property's
value. Properties requiring a table or an initialized OpenDAL operator remain initialization
checks.
An Iceberg emitter whose catalog client sets a file I/O property that its storage client supplies
is refused with `RegistryError::EmitterClientPairing`. That context names the domain, the emitter,
its entity kind and both clients. Beneath it, the vocabulary's `IcebergPropertyCollision` names the
property and the storage key that supplies it, as in `ICEBERG TABLE emitter 'output' in domain
'shop' cannot pair storage client 'storage' with catalog client 'catalog': ICEBERG property
's3.endpoint' is set by the storage client as 'endpoint' and by the catalog client`. Neither
client's value is printed. A TLS file that either Iceberg client cannot use stops the emitter at
open with `EmitterOpenError::InvalidConfiguration`. Beneath it, `IcebergClientTlsError` names the
catalog or the object-store client, and the shared `TlsClientConfigError` beneath that names the
step that failed, above the contract's [failure of the file](#tls-files) when it could not be read
or is damaged.
An Iceberg emitter verifies its catalog table before it is ready. A missing namespace or table
uses `EntityVerificationError::Missing`, carrying `namespace` or `table` and the configured
name. For example, `DESCRIBE EMITTER` shows
`misconfigured: table 'Analytics.Events.orders' does not exist`. A table registered at another
location than `LOCATION`, or one the mapped columns cannot be written into, uses
`EntityVerificationError::Incompatible`, which `DESCRIBE EMITTER` shows as
`misconfigured: table 'Analytics.Events.orders' cannot be used as configured` followed by the
cause. Refused catalog access uses
`EntityVerificationError::Refused` and a lookup interrupted by an outage uses
`EntityVerificationError::Unavailable`. Both keep the catalog's typed error. The Nervix Iceberg
REST driver exposes HTTP status and OAuth error code through a typed `RestResponseError` source.
It lets the emitter distinguish credential failures from a temporary outage even when the
catalog uses the same error wording. A lookup the catalog answered carries that answer as its
external code where the emitter's declaration names it, such as `403` or `503`; a lookup no
catalog answered, such as one whose connection was refused, carries none. An `IcebergEmitterError` identifies the operation beneath
the host's open, lifecycle, verification or write error. A failure to create the staging
directory retains the filesystem error. A failure to read or append staged batches retains the
stage's own error report.

An emitter whose connector keeps one value per header name and whose `INVOKE` clause writes one literal
header name twice is refused with `RegistryError::ReplacedHeaderWrite`, which names the domain, the
emitter, the emitter's connector and entity, the header as the emitter's
[header model](./connector-contract.md#header-models) records it, and both `INVOKE` positions, such as
`emitter 'out' in domain 'shop' writes header 'route' at INVOKE #1 and again at #3, but PULSAR TOPIC
emitters keep one value per header name, so the later write would replace the earlier one on every
record`. The header is a name the statement writes, never a value a record carries.
An ingestor route that reads a `metadata.<field>` its entity does not declare is refused with
`RegistryError::UndeclaredIngestorMetadata`, which names the domain, the ingestor, the route's relay,
the field and the entity with the fields it declares, such as `ingestor 'orders' in domain 'shop'
reads metadata.key in its route to 'events', but KAFKA TOPIC ingestors declare only metadata.topic,
metadata.partition and metadata.offset`. A `TIMESTAMP AT metadata.<field>` that names an undeclared
field is refused with `RegistryError::UndeclaredIngestorTimestampMetadata`, and one that names a
field declared as another type than `DATETIME` with `RegistryError::IngestorTimestampMetadataType`,
which names the declared type.
Placement validation resolves ranked claims before checking the winner on each directed hop.
`RegistryError::PlacementHopPolicy` retains the domain, both typed node references, the hop's
class, the effective policy and the winning rule names. A model mutation that changes a unit
structure is refused against its candidate graph, leaving the stored graph and schedule unchanged.

A relocation the graph cannot plan is a `RelocationPlanError` report beneath
`RelocationError::Graph`. A missing member names its domain and kind; `UnknownUnit` also names the
requested partition or instance. Server listeners remain unrelocatable. Disconnected corridors,
conflicting overrides within an exact unit group and overrides outside the selected/captured unit
retain their typed causes. The reporting boundary renders that chain once. A qualified selector
moves its exact hard group; an unqualified member selects all its declared units. See
[Control Plane](./control-plane.md) for activation and [Typed States And Validation
Boundaries](./typed-states.md) for required state.

A parametrizer whose `MAX BRANCHES` is smaller than its declared partition count, direct or
grouped inherited, is refused before anything is committed with
`RegistryError::BranchMaximumBelowPartitions`, which names the domain, the parametrizer and both
numbers, such as `parametrizer 'by_tenant' in domain 'payments' declares MAX BRANCHES 3 for 4
partitions; every partition needs room for at least one branch`. `CREATE PARAMETRIZER`,
`ALTER PARAMETRIZER ... SET PARTITIONS` and `ALTER PARAMETRIZER ... SET MAX BRANCHES` meet it alike,
since registry validation reads the declaration they leave. An automatic inherited count is
observed after the commit and is never refused; see
[Inherited Partitions](./partitioned-branches.md#the-branch-maximum-of-an-observed-count).

`ALTER PARAMETRIZER <parametrizer> SET PARTITIONS <n>` to a count other than the current one, while the
parametrizer's previous partition count still has keys to move, is refused before anything is
committed with `TransactionPlanningError::ParametrizerPartitionsStillMoving`, which names the
operation, the domain, the parametrizer and both counts, such as `parametrizer 'by_tenant' in domain
'payments' is still moving keys placed under its previous partition count 4 to its current count 8; change its partition count again once
DESCRIBE PARAMETRIZER reports no previous partitions`. A claim that cannot move a key, because its holder's
owner does not answer or refuses, keeps the key's records parked and tries again; it reports a
`PartitionClaimError` naming the entity and unit at `warn`. `DESCRIBE PARAMETRIZER` reports `keys pending:
unavailable` with the `TransitionHoldingsError` that names the unit whose owner did not answer. A domain build whose committed schedule lacks a unit its relay
needs reports `ExecutionBuildError::RelayUnitNotScheduled`, naming the relay and the unit.

The domain-wide placement editor retains typed name and positive-integer rank parse failures
under `PlacementDraftError` and preserves the editable draft. The server decides hop applicability
against the graph and reports a refused rule inline.

Visual schema, branch, relay, and subscription editors report incomplete names, fields, types,
modes, references, parametrization, capacities, instance limits, filters and sample rates before
submitting, while retaining the editable draft. Once a completed branch command reaches the
registry, the registry remains the owner of branch key validation: a schema containing `BYTES`,
even under a collection type, returns the branch, domain and field in its diagnostic. The console
presents that command failure inline and does not replace it with a local guess or silently change
the selected schema. A subscription filter is parsed locally only to confirm that it is an
expression. The server compiles it against the relay's schema when it creates the subscription, and
its refusal of an unknown field or scope, a type mismatch, a relay that no longer exists, or an open
transaction is the subscription's failure, shown inline without opening a tab. A predicate that does
not lower or compile is a `SubscriptionPredicateCompileError` naming the subscription, with the VM's
failure beneath, and the failed command renders the whole chain.

Domain activation has typed failures for a relay or codec missing its schema, a codec missing its
wire definition, a relay missing its parametrizer or carrying an invalid branch TTL, an endpoint
missing its VHOST or signaling protocol, and a signaling protocol whose `TIMEOUT` is not a duration.
The report identifies the owning relay, codec, endpoint or protocol, and the missing reference or
the text it could not read with the reason. The control plane builds activation, resources,
entrypoints, emitters, processors, message-error routes, placement and the ownership fingerprint as
one typed revision before runtime installation. A planning failure installs nothing, so each domain
keeps the schedule its execution runs as the predecessor for a retry; runtime installation adds
domain context and never selects a fallback configuration.

The background runtime-installation supervisor logs a failed application's complete typed report and
retries on the admission loop's half-second cadence, or sooner when the committed schedule or domain
state changes. It reads current admitted state on each attempt and retains the last successful
schedule as its predecessor. A repeated failure is logged again only when its text changes; retry
does not turn it into a successful command outcome, change its classification, or require a new
configuration command. Successful installation ends the retry cadence, and shutdown ends a pending
retry wait. Two failures are not retried on this cadence. An application that failed because another
node did not do its part is logged once, and the supervisor
[waits for the other node's part](./command-completion.md#waiting-for-another-nodes-part). A
revision whose Models do not build into a graph
[waits for the next change](./control-plane.md#the-registry-view).

Resource planning checks the committed lookup key and codec, generator materialized source,
output parametrization and route construction, and WASM guest-state generation before runtime
binding. These failures name the owning node and relevant relay, codec, or field. A missing lookup
file is rejected during candidate binding validation; malformed records remain a loader failure when
the pinned file is decoded. A signaling protocol whose pinned version does not describe its protobuf
messages is rejected there too, as `invalid SIGNALING PROTOCOL` with its domain and the descriptor
failure beneath. None of these failures silently selects another resource version.

ONNX binding preflight preserves the distinction between invalid tensor bindings, an ONNX loading
failure, execution refusal and inspection timeout. Execution refusal
retains the bounded executor's report beneath the inferencer context; it does not classify an uninspected model as
malformed. The thirty-second inspection bound begins before the Commands reservation and ends
after release of the temporary session. A cancelled image read preserves the executor's ordinary
`Cancelled` outcome beneath its inspection context; the awaiting request still receives its timeout
or ends with its caller. Advisory image-read failures leave native image selection and load errors
to ONNX Runtime. Debug events record memory admission, submission, job entry, native-image
preparation, builder initialization, model loading and session release. A timeout also records
Commands capacity and reserved bytes beside the control semaphore's permits, running jobs and waiting
jobs, so an operator can distinguish memory waiting, permit waiting and dependency work. These are
observations of the run; a successful later inspection does not identify the cause of an earlier
timeout.

The shared ONNX environment reports native diagnostics with a static message, the native severity
and code site. It preserves the `ort::logging` tracing target and the `ort` span's identity and
location. Native diagnostic text may contain tensor values, so it never enters the log, including
under trace logging; this projection applies to model inspection and both execution modes.

Stateful inferencer validation names the inferencer and the offending field or port when the state
schema is missing or declares an `OPTIONAL` or non-`F32` field, when `INITIALIZE` or `SAVE` leaves
a field unset, sets one twice or names one the schema does not declare, when a field is read by no
model input or by several, when a declared port's tensor type differs from its field's, when a
declaration repeats a port or mixes `BATCH` with state, or when an `INITIALIZE` value reads fields,
is nondeterministic, or has the wrong type, shape or nullability. Model binding validation checks
every state port against the model and requires complete input and output coverage.
These are configuration refusals before activation.

Every inferencer runs its model at admission. It offers its own failures to its own error arms,
once per affected row with the original input and captured materialized-state snapshot. The
[inference execution contract](./processors.md#execution) lists the classes. A model refusal keeps
only ONNX Runtime's status. Native refusal text and tensor values are excluded from the error,
log, event and acknowledgement reason. A batched call the model refuses produces one `REFUSED`
error per row of that call, with `InferencerError::Refused { status }` beneath
`InferencerAdmissionError::Execute`. A load or execution failure before the first row produces
one `INTERNAL` error per row of the batch. The diagnostic keeps the typed operation and cause.
Rows the model refused do not advance the branch's tensors.

A route construction error occurs after a successful model invocation. The route's error arms
receive the admitted input message as `input`. A later flush dispatches its buffered outputs
without running the model again.

Inference inspection uses the shared typed state-inspection refusals. A stateless inferencer is
`NOT_MATERIALIZED`; missing installed state or an unavailable owner is refused rather than replaced
with zeros. Native tensor access retains `InferencerError::StateTensor { index }` beneath the page's
typed column error. A continuation whose position does not belong to the table is refused as stale,
and a later publication never refuses one. A page that uses up its rows, bytes, memory or time ends
with what it has.

### Client Inspection Admission

Client inspection during incoming preflight waits for command memory and a filesystem place when
the node has none free, as an accepted transaction or restore model step does: temporary pressure
is not an invalid configuration or a failed restore step. Oversized charges and closed executors
retain their typed admission causes beneath the inspection context. Existing service-task
cancellation ends a waiting inspection without converting it into an invalid-key diagnosis.

### Runtime Installation

Installing a domain on a node, whether it builds the domain's execution, applies a schedule delta,
swaps or reassigns nodes, or applies a dynamic update, returns a report whose top context is
`RuntimeError::BuildDomainExecution`, naming the domain. The step that failed stays beneath it as an
`ExecutionBuildError`, which names the node, relay, lookup, codec, signaling protocol or WASM
processor it concerns and keeps the step's own report beneath itself: a domain clock that does not
bind; UDFs, protobuf descriptors or a lookup that do not load; a WASM module that is not prepared;
forced recovery or prepared handoff state that does not activate; runtime state that cannot be
placed, assigned, restored, shared or purged; a relay, emitter or processor task that does not stop
or hand off its branches; processor plans, message-error routes or reingestors that do not bind or
start; an emitter flush change the running task does not apply; an execution revision without the
plan of a node it names; an installed execution that is gone; and a node whose state access its
assignment does not grant. A codec or signaling protocol that does not compile, an ingestor, emitter
or generator that does not start, and a WASM state reset the processor's task does not take,
answer or apply keep their own reports directly beneath the domain context, because those already
name what failed.

Each admitted runtime revision is applied by the session service. A committed revision that cannot
be planned against the schedule each domain runs is `RuntimeError::PlanScheduleRevision`, with the
decision layer's report beneath. A revision this node cannot apply fails as
`RuntimeError::ApplyRevision`, naming the revision, above the runtime's report, and an ingestor of a
running domain that does not start once the revision is prepared fails as
`RuntimeError::StartIngestors` above the ingestor's start report. A failed command and the event a
session receives render the whole chain, such as `failed to start domain 'edge': failed to apply
runtime revision 7: failed to build domain execution for 'edge': failed to load lookup 'zips': ...`,
and a domain whose build failed records the same chain as its instantiation error. Revision
preparation and readiness timeouts keep variants of their own, which a transaction recognizes in
the report's top context to retry its application rather than fail it. A caller that bounds the
application by a deadline of its own, as a quiesced backup cut applying its pause, receives
`RuntimeError::ApplicationDeadline` when that deadline ends one of the application's waits, naming
the wait: an installation slot, or every live node preparing or readying a revision. The pause path
reports it beneath `DomainAlterError::BackupPauseTimeout`, and the cut attributes that to its drain
phase as its timeout, such as `timed out waiting to capture domain 'edge': phase=drain, ...: timed
out applying the backup pause of domain 'edge': the caller's deadline ended the runtime application
while it waited for every live node to ready runtime revision 9`. An already elapsed deadline
refuses the first installation wait immediately, even when its slot is available; attribution
does not depend on whether the timer driver has processed that deadline yet. A pause committed
after its cut's deadline therefore retains the installation refusal beneath the pause timeout.

### Ingestors, Emitters And Generators

Ingestor and reingestor planning has typed failures for an ingestor whose connector is missing or
resolves to another kind or name, a missing codec, a signaling protocol its client names that the
domain does not hold, a route or input relay missing from the domain, a route whose parametrizer
is not the parametrizer of its relay, reingestor inputs whose schemas differ, a node without inputs
or routes, and a filter, route construction or parametrization that cannot be lowered. The report
names the ingestor or reingestor, the route or input relay where the contract is route-local, and
the operation. Binding the lowered programs on a node has its own typed failures: a relay or branch
schema the node has not instantiated, a program that does not compile against the node's schemas,
lookups, state and UDFs, and a route or input the node cannot prepare.
The last carries the runtime planning failure beneath it, such as a relay without its registry or
an unparseable flush or collection cadence, rather than restating it. Runtime installation adds
domain context to either report, and an ingestor that fails to start while its domain execution is
built records that report as its transient error. A program that does not compile keeps the
runtime binding's `RuntimeVmCompileError` beneath the binding context, and the domain's binding
failure renders the whole chain, ending with the VM's own `CompileError`.

Starting an ingestor on a node returns an `IngestorStartError` report. An ingestor already running,
a domain execution or codec the node has not instantiated, and a binding failure beneath the
binding context are start failures of their own. Every failure to compose or open the ingestor is
`IngestorStartError::Initialize`, naming the ingestor and its domain, with the cause beneath it: a
`IngestorConnectorStartError` for a missing node resolver or endpoint, Kafka `DOMAIN` offsets this
node does not own, or a delivery-mode duration that does not parse, or else the report of the client
configuration, signaling protocol, connector plan, ingestor instance or domain cadence that failed.
The runtime keeps the whole report beneath its own context: the domain build's
`RuntimeError::BuildDomainExecution`, or `RuntimeError::StartIngestors` when the session service
starts the ingestors of a prepared revision. The ingestor's transient status shows the start
report's chain, such as `failed to initialize ingestor 'syslog_source' in domain 'edge': failed to
open SYSLOG ingestor: invalid SYSLOG TLS server identity: keys may not be consistent: KeyMismatch`,
and the failed command shows the same chain beneath the contexts above it.
An ingestor that recorded no start failure of its own
is not running because its domain's execution failed to build, and its transient status shows the
domain's instantiation error instead. A build attempt clears the start failures its predecessor
recorded before it can fail, so an ingestor never shows a failure a later attempt did not record.

Emitter execution planning has typed failures for missing source relays or codecs, an unresolved
or mismatched client, unsupported publishing mode, an invalid source predicate or route, an HTTP
request head no request can carry, an invalid SQS ordering group or envelope, empty or invalid row
mappings, nonliteral OTEL
resource attributes, and invalid Iceberg commit settings. Each report names the emitter and, for a
source predicate, its relay. The decision fails before a new emitter plan or remote consumer edge is
published. Binding a valid plan against installed schemas and UDFs may still fail during startup;
opening an external emitter may fail independently and follows the emitter's retry policy.

OTEL's field declarations supply exact-type and missing-key diagnostics to the registry, including
the required start time of a DELTA metric. Histogram count and bucket-count mappings require U64;
sum, min and max require floating-point mappings. Every OTEL client requires its positive
`timeout_ms` before commit. The connector also validates the rendered client schema when opening
and keeps its `ClientConfigSchemaError` report beneath `EmitterOpenError::InvalidConfiguration`,
so an offline refusal retains the offending key and its declared constraint.

The Iceberg emitter plans how its commits write the mapped columns into the table, matching them to
the table's columns by name during verification and again against the table's current schema before
each commit writes data files. A plan the table cannot take is an `IcebergColumnError` naming the
column: a mapped column absent from the table (`Missing`) or of an incompatible Iceberg type
(`TypeMismatch`, which carries both types), a required table column `VALUES` leaves out
(`UnmappedRequired`), and a required column mapped from an expression that can produce a null
(`NullableIntoRequired`), or whose nested values the table requires and the expression can leave
null (`NullableNestedIntoRequired`). During verification the error stays beneath
`EntityVerificationError::Incompatible`. A mismatch between the registered location and
`LOCATION` uses the same context and names both locations. Before a commit an incompatible schema
stays beneath `EmitterWriteError::Misconfigured`, and the commit keeps its staged rows and their
acknowledgements. `DESCRIBE EMITTER` shows the cause as a misconfiguration. An Arrow schema
that Iceberg cannot represent keeps the typed Iceberg conversion error beneath
`IcebergColumnError::MappedSchema`. The plan compares names and nested types after
narrowing UTC datetimes to microseconds. A commit also refuses a table whose properties declare
`encryption.key-id` each time it reloads the table, before it writes a data file and again before it
appends: `IcebergEncryptedTable` stays beneath `EmitterWriteError::Commit`, its description is the
emitter's transient error, and the commit keeps its staged rows and their acknowledgements for its
retry.

An Iceberg emitter with `BATCH` also lays out the selected rows against the table schema before
staging. An incompatible projection retains its `IcebergColumnError` beneath
`EmitterWriteError::Misconfigured`. A failed Parquet size measurement retains its Parquet cause
beneath `EmitterWriteError::Publish`. A successfully measured row whose complete Parquet file exceeds
the declared `MAX SIZE` is instead a definitive per-row `limit` message error of the `encode`
operation; the emitter's error arms receive it before the other rows are staged. A data file whose
physical count or byte length violates a bound after a table schema change is a commit failure:
the emitter does not append it and keeps the staged rows and acknowledgements for retry.
A failed staging append keeps the typed `StagingError` of the staging file beneath
`EmitterWriteError::Publish`, and a failed read beneath `EmitterWriteError::Commit`, with the
filesystem's, Arrow's or the cancellation's failure beneath it; the description the emitter shows
names the staging file and that failure. Cleanup failures for a new staging file whose first append
failed, for an append that could not be cut back off, or for a rejected data file are logged with
their paths or noted on the report without replacing the original publish or commit failure.

An Iceberg commit admits the staged bytes it reads back against Data and the Emitting Extra. While
it waits, the emitter reports `Iceberg commit waits for emitting memory for <bytes> staged bytes`
and keeps its staged rows and acknowledgements. A single staged batch larger than the Emitting
ceiling reports its size and the available ceiling. A refusal retains its typed `AdmissionError`
beneath `EmitterWriteError::Commit`, and the emitter retries with its policy.

Starting an emitter on a node returns an `EmitterStartError` report. `EmitterStartError::Start`
names the emitter and its domain, and the step that failed stays beneath it: an input relay the
node has no schema or resolved parametrization for, a client whose configuration does not resolve, a
codec the node has not instantiated or that cannot hold a batch, a route, ordering group, envelope
or `FROM WHERE` that does not compile, with the compile failure beneath
it, and an invalid emitter client configuration or input collection policy. Starting a generator
returns a `GeneratorError` report the same way: `GeneratorError::Start` names the generator and its
domain above an output relay the node has not instantiated, an output program that does not compile,
a cadence the domain clock cannot bind, an invalid output flush policy, or a source relay without a
dispatch gate. The domain build keeps either report whole beneath
`RuntimeError::BuildDomainExecution`, so a failed command renders it after the domain, such as
`failed to build domain execution for 'edge': failed to start emitter 'audit' in domain 'edge': the
route program did not compile: FILTER-MAP compile failed for 'audit': ...`.

A relay, processor, generator or emitter setting whose value does not parse is a
`NodeSettingError` naming the setting and its value, with the duration parser's error beneath it or
the byte-size parser's reason in its message. The node that declares the setting adds its own
context above it, so the setting's error does not repeat the node: `GeneratorError::FlushPolicy`
names the output relay, `EmitterStartError::CollectPolicy` the emitter's input collection, and
`MessageErrorHandlingError::FlushPolicy` the message-error route and its relay. An emitter's
`VALUES` mapping that does not compile is a `MappedValuesError` naming the connector and the emitter, with
the VM's failure beneath, under the emitter's connector initialization failure.

Stopping an emitter's task to swap it fails as a `ScheduledEmitterStopFailure`, which keeps the
task running beside a `ScheduledEmitterStopError` report: the task was unavailable, did not accept
its stop command in time, dropped its answer, did not drain before its deadline, or answered that
its drain failed, with the task's own failure beneath. The swap installs the retained task again
and fails with `ExecutionBuildError::StopEmitter` above the stop report, beneath
`RuntimeError::BuildDomainExecution`. The emitter holds the task's own description of a failed
drain as a printable attachment, which a rendered chain does not show, so `StopEmitter` carries that
description and its message ends with it. A later stop can still end the retained task.

The task bounds buffer draining by its deadline, passes that deadline to the emitter's finish and
waits for the finish's answer with no limit of its own. A finish that reports unsent records
supplies its own count to the stop report, however late it answers. A buffer drain that misses the
deadline, or a finish that reports success only after it, reports the stop deadline instead.

### Node Startup

The integration harness keeps a readiness failure and the exact node task's cleanup outcome in
one attempt record. Retry classification happens after cleanup: a joined application error, panic
or cancellation supplies the task's cause even when the probe was still waiting for a session.
A joined listener bind failure selects its own listener family for a retry. A clean exit after the
harness requested stop leaves the readiness timeout as the retry cause. Cleanup receives the
remaining absolute startup budget; exhaustion with the task still running retains that task and
reports its pending cleanup. [Integration Test Lifecycle](./integration-test-lifecycle.md#node-startup)
owns these harness bounds and the distinction from product shutdown deadlines.

The WebSocket declaration fixture treats `Protocol(HandshakeIncomplete)` during an opening
upgrade as a cancelled attempt. It records that outcome and keeps its payload gate for the next
completed upgrade. A received Close frame supplies the graceful-close observation. When flushing
its reply, `ConnectionClosed`, a TCP reset or a broken pipe means the initiator already ended its
transport, so that observed close completes normally. Other handshake errors, established-stream
reads and unexpected reply failures preserve their typed tungstenite cause beneath the I/O error;
a fixture task ending with one still fails the scenario's After hook.
[Fixture cleanup](./integration-test-lifecycle.md#what-cleanup-releases) owns the listener's lifetime.

Node startup validates execution memory limits before admitting any work. A Commands budget must
hold both the bounded resident replication window and one bounded normalized command-state write;
the larger requirement controls admission. Arithmetic that cannot represent either requirement is
a typed execution-configuration failure. A budget below the selected requirement names the memory
class, operation, configured budget, and required bytes, so the node fails startup with an
actionable diagnostic instead of discovering insufficient storage capacity while applying a
transaction.

The node converts its settings once, where it reads its options, and before it opens a store. Each
owner's definition validates its own value and its relationships with the settings it depends on,
so defaults and an operator's values cross the same check, and each refusal names the settings by
their option names with their values. A Raft heartbeat below one millisecond, or one so long that
twelve of it do not fit the milliseconds consensus counts an election timeout in, is a
`RaftTimingError` beneath `AppError::InvalidRaftTimings`. A gossip interval or a clock-skew
tolerance below one millisecond, or a gossip interval twenty of which do not fit a duration, is a
`MembershipSettingsError` beneath `AppError::InvalidMembershipSettings`, and a memory limit of zero
a `CapacitySettingsError` beneath `AppError::InvalidCapacitySettings`. A
setting that a test names for a node but that the server's command line does not read keeps clap's
error beneath `AppError::ReadSettings`.

The unexpected end of a public listener or the gossip server is a `FatalCause` beneath
`AppError::FatalShutdown`, and so is a [local database failure](#local-database-failures), which
requires immediate exit. The record identifies the service and whether it returned or failed.
The node logs `fatal service failure; stopping this node` at `error` and exits with status `1`
when safe shutdown finishes or its [fatal deadline](./shutdown.md#fatal-shutdown) expires. A
cluster identifier that is empty or longer than 128 bytes is a `ClusterIdError` beneath
`AppError::InvalidClusterId`, and the node does not start.

The startup preflight runs once the settings have converted and before the node binds a listener
or opens a store. Each check that fails is a `PreflightError` beneath `AppError::Preflight`, and
each variant names what it judged with the values involved: `ExecutionLimits` for execution limits
the memory budgets cannot hold, `Execution` for preflight work the executor could not admit,
`UnaddressableBudgets` for budgets whose sum is no byte count, `MemoryBelowBudgets` and
`WatermarkAboveMemory` with the memory limit and where it came from, `DirectoryUnavailable` and
`DirectoryNotWritable` with the directory and its path, `VolumeUnreadable` for a volume whose size
cannot be read, `QuotaExceedsVolume` with the setting, the quota, the volume's capacity and the
directory, `Resolver` for a name resolver that does not load, and `OnnxRuntimeUnavailable` for
ONNX Runtime, which every node loads before it serves, that did not load, above the detection's
`OnnxRuntimeUnavailable` and the load's `OnnxEnvironmentError`: `UnqualifiedLibrary` for a path a
FIPS server refuses, `LoadLibrary` with the library, above the loader's own error,
`BuildEnvironment`, or `CreateSession` for a library that created no session in its environment. A check that failed on an operation keeps that operation's report beneath its
variant: the operating system's error for a directory or a volume, the executor's for its limits or
its admission, and the resolver loader's.
The node logs the whole chain at `error` as `the startup preflight refused this node` and exits
with it. [The Startup Preflight](./node-settings.md#the-startup-preflight) lists the checks.

A node that is refused as it joins stops with `AppError::JoinRefused` above a `JoinRefusedError`.
`Prerequisite` holds the `JoinRefusal` that names the peer and the `PrerequisiteMismatch` from this
node's side, `ClockSkew` names the peer whose clock was judged, the skew one probe proved and this
node's tolerance, and `MembershipFull` names the largest membership the cluster already has. The
refusal is logged at `error` as
`this node was refused at join and stops` when the node requests its own stop. Before live policy
discovery completes, startup cleans up the subsystems it started and returns that typed refusal.
After startup, it returns the refusal once the shutdown phases have run. The exit renders the
whole chain in either case.

Memory-pressure watermarks are validated the same way. A watermark set without its pair, a low
watermark that is not below the high one, or a zero check interval while the watermarks are set is
a `MemoryPressureConfigError` carrying the configured values beneath
`AppError::InvalidMemoryPressureConfig`, so the node does not start. The
supervisor's constructor validates the same configuration beneath
`MemoryPressureError::InvalidConfig`, and an allocator sample that jemalloc refuses is
`MemoryPressureError::ReadJemalloc`, naming the control it read, the epoch, `stats.allocated` or
`stats.resident`, with jemalloc's own error beneath. A refused sample at startup fails it beneath
`AppError::InitMemoryPressureMonitor`; a refused sample while the node runs is logged with its whole
chain and the supervisor keeps its current pause state until the next sample.

A starting node applies no domain's schedule until it has caught up with a majority. Its first
installation publishes the registry view of one admitted revision; a revision whose Models do not
build into a graph fails that installation as `RuntimeError::InstallRegistryView`, naming the
runtime revision, with `RegistryError::CommittedDomain`, naming the domain, and the validation
failure beneath it. The node keeps no view of a revision it could not build and tries again when
the next change commits, so the failure never leaves a partly built view behind. It logs the failure
when the domain or the reason changes, at `error` while it runs no graph and at `warn` while it
keeps an earlier view, and `SHOW CLUSTER STATUS` on that node shows both.

Emitter inspection reads its Model and referenced codec from one registry view, the view of one
admitted revision; a missing codec is `MissingReference`. Inspection never substitutes a default
format for unreadable configuration. A node whose view does not hold the emitter yet resolves both
Models from one validated schedule publication instead.

## Cluster Parameter Refusals

Parameter definitions own positive duration and numeric range errors, and structured assignments
own empty or duplicate-key refusals. The registry names the exact parameter, domain/model or
resource, actual requirement and candidate maximum when a lowered cap cannot hold committed
state. Application preflight reports `SchedulePlanningStale::Parameters` when the captured parameter
record differs, and consensus reports a typed parameter-input conflict before publication. Both
compare the complete record and revision, after the existing domain, resource, schedule and topology
checks. An identified transaction preview includes that record in its fingerprint; a parameter
publication therefore produces the ordinary `PreviewStale` refusal with the transaction still open
and no effects. Bootstrap seed refusal names the parameter and `ALTER CLUSTER SET`. A failed seed
append is logged with its complete consensus report, including the typed causes beneath it.
HTTP polling's literal header requirements use the same model-limit refusal as emitter headers;
the header-count definition also refuses values beyond the native request map's capacity.

A live publication that disagrees with an equal applied revision is a typed installation failure,
not a default or retry interpretation. Invalid current consensus metadata preserves its decoder
cause beneath a typed node-state recreation error.

`ClusterParameterAdmissionError` distinguishes awaiting a live publication, awaiting local catch-up,
and completing initialization. These are ordinary request refusals before policy-dependent work
begins. A durable command projects this temporary absence into
`OutcomeUnknown(NotYetAuthoritative)` because its reference may already name a committed execution;
a read-only request can be refused definitively. An inconsistent equal-revision publication
preserves its typed publication error. Public
cluster inspection remains available while these refusals apply; transfer boundaries project the
refusal into their existing installation, staging or read failure with its full message.

## Runtime Message Errors

### The Message Error Record

A record-specific failure can become a structured message error. It carries a stable reference,
its class, the node that produced it, the operation, affected field paths, an occurrence timestamp,
a non-sensitive message and, when an outside system refused the data with a code of its own, that
code. This record is the error-arm view of the failure, rather than a copy of the internal
report. A route's arms may inspect the eligible original input, its captured materialized-state
snapshot, and an all-optional `partial_output` of construction completed before failure; a node's
own arms, which receive the failures before any route, read no `partial_output`. The scope's
`error.payload`, an optional `SENSITIVE` `BYTES` value, holds the bytes a transport payload's codec
refused (the value that failed, for a payload read value by value), those of a payload its `RATE
LIMIT` refused, or the body of an HTTP poll's answer its `ON RESPONSE` arms refuse or cannot read,
and is null for every other error; only an ingestor's own arms
receive such a payload, and the ingestor copies the bytes only while one of them reads the field.
The optional `error.retry_after` is a `DURATION` when the failure says how long to wait before
trying again. A `THROTTLED` rate-limit error fills it from the allowance engine's next admission
time; other rate-limit errors leave it null. It is available in error-arm conditions and actions.
An error handler whose own construction fails does not recursively invoke itself.

A failed window result counts as one error with operation `window`. The output route's arms
receive it. They receive no original input row because the calculation used several readings.
A reading refused before it enters the window produces its own error, which the window processor's
own arms receive with the reading as `input`. An oversized reading is a `limit` error and a failed
aggregate argument is an `evaluation` error.

No failure after a reading enters the window empties it, because the window confirmed the reading
as it admitted it. A publication of the live window that fails keeps every reading, is reported as
an `internal` error that names no row, so no error rule handles it, and is tried again at the next
publication, and a window that cannot compute its results at all reports the failure the same way
and keeps its readings.

Every error has one of eleven classes, a fixed tree that users cannot extend. `MessageErrorClass`
in the vocabulary is that tree, `MessageErrorClass::group` names the half a class belongs to,
beneath the root `ANY`, and `MessageErrorClass::refines` names the class a class beneath another
one refines: `destination_limit` refines `limit`, so whatever selects `limit` covers it too, and
`MessageErrorClass::is_within` answers whether one class covers another:

| Group | Class | What went wrong |
| --- | --- | --- |
| `REJECTED`: the data itself is the problem; sending it again fails the same way | `codec` | A payload could not be decoded, or a row could not be encoded |
| | `validation` | A value did not fit |
| | `evaluation` | An expression could not be computed |
| | `limit` | The data is fine but larger than a declared limit |
| | `destination_limit`, beneath `limit` | The data is fine but larger than the outside system it is written to can take |
| | `refused` | An outside system, a model or a guest said no to this data, for good |
| `FAILED`: the data may be fine; sending it again may work | `unavailable` | An outside system kept failing and the node gave up retrying |
| | `throttled` | Over a rate limit |
| | `timeout` | No node reports the work alive any more |
| | `interrupted` | Nervix itself cut the work, such as an enforced operation or a shutdown |
| | `internal` | Nervix, a connector, a model or a guest broke its contract |

What each failure gets:

| Failure | Class |
| --- | --- |
| An expression of any clause (`SET`, `INHERIT`, route `WHERE`, `FILTER WHERE`, `FROM ... WHERE`, `INVOKE`, `VALUES`, a `DEDUPLICATE ON`, reorderer `BY` or correlator `CORRELATE BY` key part, an envelope or ordering-group expression, a window aggregate argument, a `RATE LIMIT` measure) | `evaluation` |
| A window result's calculation fails, for example by dividing by zero | `evaluation` |
| Nervix cannot build the output row or batch of a window result | `internal` |
| A payload its codec refuses (a [decode rejection](#decode-rejections)), a row its codec cannot encode, a batch container the codec cannot write, an HTTP answer whose body is not in the `RESPONSE FORMAT` its `ON RESPONSE` arms read | `codec` |
| A record over `MAX SIZE`, a payload over a `RATE LIMIT` clause's `BURST`, a window row its retention bound cannot admit, a WASM guest that exhausts `MAX FUEL`, `MAX MEMORY` or `MAX TABLE ELEMENTS`, an HTTP answer whose body is larger than its `ON RESPONSE` arms read | `limit` |
| A record larger than its destination can take, whether the destination answered so or the connector found it before sending: a broker's largest message or packet, a request body over what the server accepts (HTTP `413`), a document over the server's document limit, more message attributes than the destination carries | `destination_limit` |
| A required field left unset, a value a connector or an admission check refuses, a mapped value its row store does not hold | `validation` |
| A destination that refuses a record, a model that refuses a row, a guest's declared message error, an emitter publish that fails for good | `refused` |
| The rows an emitter still holds when its `GIVE UP AFTER` passes, the staged rows it drops then, and under `ON LOST IN FLIGHT FAIL` the rows a broken transfer had written | `unavailable` |
| Emitter work cut at a stop or shutdown deadline, and an ingested payload whose domain is not running or whose branch Nervix closed before it was routed | `interrupted` |
| A model output of the wrong shape, a guest trap or invalid output, and every failure of Nervix's own processing | `internal` |

`limit` is a limit Nervix holds itself, and `destination_limit` one the outside system holds. The
line between `destination_limit` and `validation` is what is too big. A record that as a whole is
larger than its destination takes (its message, packet, request or document, or its number of
attributes) is `destination_limit`. One value its destination cannot hold in the form or type the
destination gives it is `validation`, even when the value is too long: a routing key or AMQP
property longer than a short string, a timestamp before the earliest one a Kafka or Pulsar record
carries, an SQS attribute name or FIFO group out of form. A refusal a connector made before
sending names no `error.external_code`; the destination's own answer names the code it gave. Each
connector states its size refusals in the [Emitters](./emitters.md#batch-payloads) manual.

When a publish fails for a whole batch, every row of the batch takes the class of that failure: a
publish its destination or connector fails for good is `refused`, a batch its codec cannot encode
is `codec`, a source filter that cannot be evaluated is `evaluation`, work cut at a stop or
shutdown deadline is `interrupted`, the rows an emitter still holds when its `GIVE UP AFTER`
passes are `unavailable`, and a broken invariant of the emitter's own bookkeeping is `internal`. An
error that arrives with no row, at a node's own arms, carries a class the step that failed names: a
decode rejection is `codec`, a payload over a `RATE LIMIT` burst is `limit`, a failed `RATE LIMIT`
measure is `evaluation`, and an HTTP poll is `refused` or `destination_limit` where an `ON RESPONSE`
arm refuses its answer, and `limit` or `codec` where the arms cannot read the answer's body. A batch
failure, which names no row and reaches no arm, carries a class
too: a batch failure an emitter's connector reports itself carries the class the connector names.
When an error arm fails, the event that reports the failure carries the class and node of the error
the arm could not handle.

An emitter's retry policy produces `unavailable` once its [`GIVE UP AFTER`](./emitters.md#giving-up)
passes: every row the given-up unit still holds fails with operation `publish`, a message that
names the limit and the latest failure, and the outside system's code of that failure as
`error.external_code` when the connector reported one. The staged rows of an emitter that stages
writes for a commit fail without a record, as a batch failure with the same class. An
emitter whose statement writes [`ON LOST IN FLIGHT FAIL`](./emitters.md#lost-in-flight) produces
`unavailable` too, with operation `publish`, for each row a transfer that broke had at least partly
written: its message says the row's outcome is unknown and names no value of it, and it carries no
`error.external_code`, because the destination never answered for the row. A connector that reports
rows lost in flight where its emitter declares no `ON LOST IN FLIGHT` breaks the connector contract:
the host fails the attempt with `UndeclaredLostInFlight`, a violation it does not retry, as it does
for an answer about a record the write did not carry. At this
stage `throttled` and `timeout` are defined but never produced: the rate-limit rework and the
lost-work timeout of the [error handling](https://app.clickup.com/t/86bd54b3d) epic produce them.

The operation that failed raises the error without knowing which graph node it ran for, because
VM programs, codecs and connectors are engines shared by every node. The node that handles the
error names itself on it: `RaisedMessageError` is what the operation raised, and
`RaisedMessageError::attributed_to` gives the `StructuredMessageError` carrying the node's
`NodeRef`, which the route, the log, the counter and the notice read. Inside Nervix the node stays
one typed `NodeRef`; only the expression scope projects it into the two text fields `error.node`
(the name) and `error.node_kind` (the kind's canonical snake_case name, the one `DESCRIBE` and the
metrics use), because Plexus has no record values and node names are unique only per kind.
`error.external_code` is the code the outside system answered with, in that system's own spelling:
a SQLSTATE, an HTTP status, a broker's error name or reason code. Each emitter entity's vocabulary
declaration states which code space it fills and the form a code takes there, and the [capability
matrix](./connector-capabilities.md) renders it per entity. The connector takes the code from the
typed answer it classified, never from message text, so a row refused by its destination and a row
given up after a failed attempt carry the code of that answer. The one exception is written by the
user: an HTTP request's `CODE JAQ` program selects the service's own code, of at most 128 bytes, from
the answer's body. A refusal Nervix or the connector's
client made before the outside system answered, such as a record over a limit the client checks
itself, a failure that got no answer, and every entity whose destination answers with no code of
its own leave the field null. No code space quotes a row's values, so a `CODE JAQ` program must select
the service's code and never a value of the record that the service sends back.
`StructuredMessageError::scope_arrow_schema` is the one definition of the `error` scope that both
the registry's validation and the runtime's compiled error programs read.

`nervix_message_errors_total` counts every message error a node handles, whatever its arms do with
it: every record offered to a route's or a node's own error arms, and every payload an ingestor's
codec or `RATE LIMIT` rejects. A batch failure, which ends a node's work without a record, is not
counted. Its labels are `domain`, `node_kind`, `node`,
`class` and `operation`; no label carries a branch key or a payload value. The domain's routing snapshot resolves each node's counters when the revision is
installed, and a counter cell is registered the first time its class and operation occur, so a node
exposes only the series it produced; the series leave with the node.

A `LOG` action and an error no arm handles publish their error as a runtime event, `<kind> '<name>'
message error in domain '<domain>': <message>`, that carries the class and the producing node as
typed fields beside its text; a batch failure publishes `<kind> '<name>' batch failure in domain
'<domain>': <cause>` the same way. The
node fans the event out to every peer through the interconnect's `RuntimeErrorEvent`, and every
session receives it as a `Runtime` [server notice](./client-session-protocol.md) whose optional
error holds the class and the node's kind and name. A runtime event that reports no classified
error, such as a connector failure the emitter recovered from, carries none. The log line beside it
records `error_class`, `node_kind` and `node` as fields.

Paced ingest admission reports a rejected event timestamp as a message error with class
`validation` and operation `admit`. A null declared timestamp has the same classification and
names its field. So does a transport metadata value its connector hands over as unrepresentable,
with a description of it, such as an AMQP or Kafka timestamp after the last `DATETIME` instant,
wherever the ingestor's programs or its `TIMESTAMP AT` read that field: the host refuses the
message after `FILTER WHERE` and before event-time selection, and the message names
`metadata.<field>` and that description, never a payload value.
The host keeps the rejected row's source metadata and ACK attached while the ingestor's own arms
handle it, once. Accepted rows from the same decoded group continue through their normal
routes.

The registry validates every list of error arms before the commit of every change of its domain's
Models, so a change of the arms, of their node, or of a relay or schema they read or send to is
refused when it would leave an arm that cannot run. An arm no error reaches is
`RegistryError::UnreachableErrorArm`. A `WHERE` that is no condition over the scopes of its arm, and
a `SEND TO` whose `SET` constructs no record of its relay, are `RegistryError::InvalidErrorArm`,
which names the node, the route (for an emitter, the input relay whose rows the arm reads), the
arm's position, and the `WHERE` or the error relay, with the cause beneath it. A `SET` that leaves
required fields of the relay's schema unset is refused with `UnsetErrorRecordFields`, which names
the schema and every such field in the schema's order; the other causes are the VM's own refusals.
A record starts empty, so a field read before its assignment may be null, and a required field that
would take it is refused as any value that may be null is.

Before a domain execution or replacement becomes active, the registry plans every list of error
arms: it resolves the schemas each list's programs read, the destination, parametrization and flush
contract of every `SEND TO`, and lowers each `WHERE` and each ordered `SET`. The runtime binds those
programs, lookups, state and UDFs once for that installed revision, and finds a list by its node and
the place of its route there. Missing inputs, codecs or relays fail planning; missing runtime relay
services, invalid flush settings or a failed VM compilation fail binding with the owning node and
the arm or error relay. A failed record is offered to the installed arms and never reads the
scheduled Model or compiles a program. Binding a buffered route prepares its bounded queue;
successful running publication starts the worker once and the plan retains its exact delivery
handle. A failed record sends directly through that handle. Replacement cancels the preceding handle
before installing the new worker and drains the earlier task, preserving its pending
acknowledgements. Changing to immediate delivery or withdrawing the `SEND TO` also retires its
buffered worker. A row that failed under the preceding revision and finds its worker retired has its
record published at once, so a planned change neither refuses the row nor loses its record.

Error arms belong to a route, which handles the failures inside it, or to a node, which handles the
failures before any of its routes; an emitter, which has no routes, has only its own. Each handles
record-specific work, and the two lists of a node are independent: an error one list rethrows or
does not match is reported and refused, and never offered to the other. A handled error's row is
resolved by how its arm ends, as [Message Errors](./processors.md#message-errors) states: the arm's
records each hold a share of the row's acknowledgement, and an arm that rethrows or fails refuses a
share, which refuses the row. Reporting belongs to `LOG`, to an error no arm handles and to an arm
that fails; `RETHROW` reports nothing. Matching, rethrowing and dropping an error gather no scope
and build no program input, which happens once for an error when the first `WHERE` or `SEND TO`
reads it. Error handling never recurses: an arm that fails refuses its row, and no arm is offered
that failure. An ingestor's own arms receive the [decode rejections](#decode-rejections) and `RATE
LIMIT` rejections of payloads that never became rows, and a WASM processor's own arms its guest
failures. A failure that names no row is a batch failure, which no arm handles. Error delivery
preserves the branch in which the operation failed; ingestor errors are unparametrized. See [Runtime
Node Error Arms](./plexus-overview.md#runtime-node-error-arms), [Message
Errors](./processors.md#message-errors), and [Error Routes](./quickstart-error-routes.md) for the
public behavior and syntax.

Hot paths retain typed failure variants and row or batch error masks; they do not allocate a
formatted diagnostic for every row or batch when the variant already names the failure. Formatting
belongs at the policy or public reporting boundary. This keeps error construction from changing
the processing cadence and avoids putting source payloads in reports.

### Decode Rejections

An input payload its ingestor's codec refuses is the codec's own judgement of that payload, which
presenting the payload again would only repeat. A batch's decoding reports that refusal as a
`DecodeEvent::Failed` carrying the codec's report and the payload's place in its batch, after the
runs of messages the payload produced before the failure, and keeps decoding the payloads after it.
The executor's refusal to unfold a payload now, which judged nothing, is the batch's own failure,
`UnfoldingNotAdmitted`, which the ingestor host reports beneath its intake's failure; the messages
decoded and not yet accepted are dropped from the group. A lookup reads each line whole and tells the
two apart as `PayloadDecodeFailure::Codec` and `PayloadDecodeFailure::NotAdmitted`. They are told
apart by these typed variants, never by text.

The ingestor host, or the endpoint that received the payload, turns each codec refusal into a
`DecodeRejection`: a UUIDv7 reference, the class `codec`, the operation `decode`, what refused the
payload (its `DecodeRefuser`, here the codec), the fields its `MissingField`, `UnexpectedField` and
`ParseField` contexts name at fault, including those of a failed message an unfolding kept as a
report of its own, the instant the ingestor took the payload in, the transport position the
payload's ingest metadata row names, and the codec report's whole chain rendered once as its
message. The class and the operation are the same for every decode rejection, so the record does not
store them. The record never holds the payload, and the codec's contexts name the codec and the
field, never a value. The host offers the rejection, as a message error whose message is
`decode rejection <record>`, to the ingestor's own error arms, with the payload's ingest metadata
row as `metadata` and, only while an arm of the list reads `error.payload`, a copy of the bytes the
codec refused: the value that failed of a `JAQ JSON` or `JAQ CBOR` payload, and the whole payload of
any other codec. A `LOG` action, or an arm list that does not handle it, publishes `ingestor '<name>' message
error in domain '<domain>': decode rejection <record>` as a runtime event whose typed error names
the class `codec` and the ingestor, and logs the reference, class, operation and codec as fields;
an arm that rethrows reports nothing. Whatever the arms do, `nervix_message_errors_total` counts it
under the ingestor, and the payload is consumed, never negatively acknowledged, because an ingestor
that presented the payload again would only be refused again: the arms keep only what they send.
In an acknowledged mode the host resolves the payload's acknowledgement root once every record the
arms send is accepted by its relay. In every mode it counts the payload in
`nervix_ingestor_decode_rejections_total` and publishes the record as the ingestor's last decode
rejection, which `DESCRIBE INGESTOR` reads from the node that runs the ingestor through the typed
fields of its describe envelope.

A paced poll can read a message its connector cannot decode into a payload at all, before any
codec sees it, such as a Prometheus sample whose value is not a number. The connector hands it to
the host in `IngestorPoll::undecodable` as its typed cause under an `IngestorError::Decode`
context, and the rest of the poll's messages go on through intake. The source would answer the
same message the same way on the next poll, so the host consumes it as a decode rejection whose
refuser is the connector, with no transport position and no field, and the connector's whole chain
rendered once as its message, such as `connector PROMETHEUS refused the payload: PROMETHEUS
ingestor could not decode one message it read: invalid Prometheus sample value: …`. It follows the
same arms, the same counters and the same last decode rejection as a codec's refusal, with a null
`error.payload`. Such a message has no row, so no route's error arms can receive it.

A payload an ingestor's [`RATE LIMIT`](./ingestors.md#rate-limits) cannot admit is consumed as a
`RateLimitRejection`: a UUIDv7 reference, the class `limit` for a payload above the burst,
`evaluation` for a failed measure, or `throttled` when a source that cannot be held back has no
allowance at arrival, and the operation `rate_limit`. A throttle names its clause from 1 in
`error.operation_index`; other rate-limit rejections name it in their message. The rejection keeps
the instant the host rejected it and the transport position its ingest
metadata row names, and its cause, either the cost and the burst it exceeds or the measure's typed
failure rendered once, or the remaining duration for a throttle. The cause carries
`nervix::error_boundary(outcome, ...)`, since the
rejection is a record outcome the host performs. The host offers it to the ingestor's own error
arms as it offers a decode rejection, with the payload's bytes as `error.payload` only while an arm
reads that field. A `LOG` action, or an arm list that does not handle it, publishes `ingestor
'<name>' message error in domain '<domain>': rate limit rejection <record>`, such as `a payload
costing 40 exceeds the burst 16 of RATE LIMIT clause 1 from Kafka topic 'orders' partition 0 offset
1`, with its class and the ingestor as the event's typed error, and logs the reference, class and
operation as fields. The payload is never presented again, whatever the arms do: its
acknowledgement root resolves with the rest of its batch once what the arms send is accepted, and
`nervix_ingestor_rate_limit_rejected_total` or `nervix_ingestor_rate_limit_program_rejections_total`
counts a permanent rejection; `nervix_ingestor_rate_limit_throttled_total` counts a throttle.
A `CLIENT PRODUCER` batch rejected this way records each row as `Rejected` in its outcome. The
ingestor's own arms receive the rate limit error with a null `error.payload`. A measure that could not run at all, as opposed to failing for one
payload, ends the intake of its batch as `IngestorIntakeError::RateLimit`, which the host reports as
an ingestor error before the batch is presented again.

A poll whose answer an [`HTTP REQUEST`](./ingestors.md#http-poll-responses) ingestor's `ON
RESPONSE` arms refuse ends the poll as `IngestorPollAnswer::Refused`: the connector's typed cause,
the status, beneath `IngestorError::Refused`, the class the arm names (`refused`, or
`destination_limit` for `REFUSED AS DESTINATION LIMIT`), the status as `error.external_code`, and
the body it read whole within `MAX BODY SIZE`. The host offers it to the ingestor's own error arms
as a message error of operation `poll` whose message renders the whole chain once, such as
`refused poll: the source of the HTTP ingestor refused its poll: HTTP ingestor returned status 404
Not Found`, with the body as `error.payload` only while an arm reads that field and a null
`error.payload` where the body was larger than the bound or could not be read. Where the arm takes
the service's own code from the body, that is the `error.external_code` instead. Nothing of the
answer enters the graph, and the next poll runs on schedule.

An answer whose body the arms [test](./ingestors.md#http-poll-response-bodies) but cannot read ends the
poll the same way, beneath `IngestorError::Unjudged` and with the status as its code: class `limit`
above `HttpRequestIngestorError::ResponseTooLarge`, with a null `error.payload`, for a body larger than
`MAX BODY SIZE`, and class `codec` above the `JaqFormatError` that says why, with the body as
`error.payload`, for one that is not one value of the statement's `RESPONSE FORMAT`. Its message is
such as `refused poll: the HTTP ingestor cannot read the answer its arms judge: failed to decode JSON
payload`. A poll whose programs the node could not run as it stops fails as a transient read instead.

### Emitter And Emitter Rejections

Every row error an emitter raises, whether its route, its codec, its destination or application,
a publish that fails for good or its `GIVE UP AFTER` ended the row, hands the emitter's error route
the row's original source record as `input`, the record the emitter's route built, if it built
one, as the all-optional `partial_output`, and the materialized-state snapshot its batch was
admitted with, as [The Message Error Record](#the-message-error-record) promises. The error route
is checked against the emitter's input schema and, for `partial_output`, its codec's or client
consumer's `TO SCHEMA` schema, so it builds its record from what it was written against;
[Error arms](./emitters.md#error-arms) describes what an emitter keeps to answer a row that
fails after its route ran.

A batch payload's rejection becomes one message error per member, each a copy of the emitter's
structured error: the members share its reference, so an operator can see that they failed
together, while each keeps its own occurrence time and branch. A prepared row request's rejection,
such as an OTEL Export request the receiver refused, does the same for every row the request
carried. An emitter answer that breaks the write contract, by naming a record the write did not carry
or answering twice for one, is not a message error of any member. Neither is a row request emitter's
preparation that breaks its contract: one that answers for a row the write did not hand over,
answers twice for a row, prepares rows out of source order, prepares a request that carries no row,
or leaves a handed-over row unanswered. Either fails the attempt without a retry as the typed
emitter error that names the violation, the preparation keeps nothing, and the emitter's unresolved
rows are then offered to its error arms as a failed publish.

The Sentry emitter prepares its envelope before the host retains the payload. Invalid event JSON and
invalid event fields become definitive `validation` payload rejections at that boundary, and a final
serialized event above Sentry's decompressed limit a `destination_limit` one. The full typed
preparation report is projected into the external message error once; all source members share its
reference while keeping their own execution times. No refused envelope is sent or retained for a
transport retry. The Syslog emitter rejects a UDP datagram above its payload limit or a stream frame
whose octet count needs more than ten digits as `destination_limit`, and an LF-bearing
non-transparent TCP frame as `validation`, before writing. A row emitter — ClickHouse, Postgres,
MySQL, MongoDB, Elasticsearch or Snowflake — and a batching OTEL emitter, which prepares its
requests from mapped rows,
measure each request they would send. If halving still leaves one row whose own request exceeds `MAX
SIZE`, that row receives a `limit` message error of the `encode` operation naming the measured size
and the limit, such as `POSTGRES TABLE insert of one row measures 1219 bytes, above MAX SIZE 600B`.
The other rows are sent in bounded requests. A record within `MAX SIZE` that is larger than its
destination can take is a `destination_limit` rejection of the `publish` operation, named with the
destination's limit, whether the connector found the limit before sending it, as for a MongoDB
document above its 16 MiB document limit, or the destination answered so, with the code it gave, as
for a broker's `MSG_SIZE_TOO_LARGE` or an HTTP `413`. A connector's own refusal of a value its
destination cannot hold, such as a timestamp a Kafka record cannot carry, is a `validation`
rejection of the `publish` operation. The message a rejection carries is the connector's typed cause
rendered once, with no prefix naming the connector, since the error already names its emitter. A
Postgres emitter cannot declare a `MAX SIZE` above the largest protocol message the server reads,
which `CREATE` refuses, so its rows never reach that limit. A SQL write that fails for a reason
specific to its rows is written again one row at a time, or in halves by a Snowflake emitter, and
each row the destination still refuses
receives a `refused` `publish` error with the destination's reason. That includes a violated MySQL
`CHECK` constraint, which the server reports under the generic SQLSTATE `HY000`, and a Postgres
cardinality violation, which is how `ON CONFLICT DO UPDATE` refuses one insert that carries a key
twice. A MongoDB write answers for each document even when it fails: a document the server refused
for good receives a `refused` `publish` error with the server's code, a document it applied is
delivered, and every other document stays unresolved. A write concern the deployment could not
satisfy is an infrastructure failure the host retries, named with the server's code, such as
`MongoDB insert_many write concern failed with code 100 (UnsatisfiableWriteConcern)`, and it never
undoes the documents the server applied, so the retry carries only the rest. MongoDB command
codes 13, 18 and 26 report a misconfiguration. Code 26 names the missing collection, and the
writer retries unresolved records without checking the collection first. The typed driver cause
keeps the external code when MongoDB supplied one. Operator diagnostics omit the driver's
free-form response text.
An OTLP receiver's
`partial_success` has no member identities, so it acknowledges the entire request and emits a
warning instead of inventing per-record rejections. An OTLP/gRPC export the receiver never answered
because of a timeout or lost connection is an infrastructure failure the host retries. If a response
over either OTLP transport exceeds Nervix's declared 4 MiB receive limit, including after
decompression, the collector may already have accepted its records. Nervix reports each member as `unavailable` from
`publish`, sharing one error reference and carrying no `error.external_code`, and never resends that
request. It holds the members for error delivery across an interrupted drain. An answered status,
over either OTLP transport, takes
the outcome the OTEL emitters declare for it in `OTEL_EXPORT_STATUS_CODES`, and a status they name
nowhere is transient when it is an HTTP server error and otherwise a misconfiguration. Either keeps
the status as its code. A misconfiguration is retried on the emitter's growing retry cadence, and
`DESCRIBE EMITTER` shows it on its `misconfigured:` line. A refusal of a request of one record rejects that
record with the status as its code, a `destination_limit` one for `413`. A refusal of a request of
several records names none of them, so the emitter divides the request into one request for each
record, and only a record the receiver refuses alone is rejected; a `413` for several records is
instead a misconfiguration whose reason names the emitter's `BATCH MAX SIZE`.

Every OTEL failure keeps the typed cause it came from beneath the connector's context. A
configuration the emitter cannot open with keeps the contract's `ClientConfigError` or
`HttpClientConfigError` beneath `EmitterOpenError::InvalidConfiguration`, and the URL parser's or
Tonic's error, or the value error of a `RESOURCE` attribute, beneath an `OtelClientConfigError` that
names what it refuses. Tonic refuses a damaged TLS file without naming it, so the emitter checks the
client's files before it hands them over, and reports the [file](#tls-files) itself. An export that
ended without an answer keeps Reqwest's error without its
request URL, Tonic's status, Prost's decode error or the gzip I/O error beneath `OtelExportError`,
and an answered status that ends the write is an `OtlpAnswerError` holding that status. The emitter
describes each failure by its rendered report, which `DESCRIBE EMITTER` shows, such as
`OTEL HTTP export returned non-retryable status 401 Unauthorized`. A gRPC export without an answer
is described by its status's code and message instead, because Tonic renders a status's source in
its debug form.

The Sentry emitter classifies an answer that did not take its envelope once, where its status still
has its type, against the [outcomes](connector-contract.md#failure-and-observation) the event entity
declares. A `400`, `413` or `422` rejects its event with the status as its code, a
`destination_limit` one for `413` and a `refused` one for the others. A `401`, `403` or `404` ends
the write as a misconfiguration and every other status as a transient failure, a status the entity
does not name included. Both keep the status as their typed cause and as the code a given-up event
reports, such as `Sentry envelope request returned HTTP status 401 Unauthorized` with the code `401`,
which `DESCRIBE EMITTER` shows on its `misconfigured:` or `transient error:` line. Only a transient
failure keeps the back-off hint its answer stated. A request that got no answer is a transient
failure without a code. Nervix keeps the HTTP client's error for diagnosis. The displayed error
leaves out the request URL and authentication details.

The shared HTTP client builder adds `HttpClientConfigError::Tls` above the
`TlsClientConfigError` the common rustls configuration owner returns. HTTP polling, Prometheus,
Sentry and OTEL HTTP therefore retain that owner's CA-file or client-identity classification
instead of rebuilding the TLS failure from text. Native-root loading remains the TLS owner's
diagnostic; its bundled roots still permit client construction when the native store is empty.

That TLS owner and the connectors that build their TLS themselves read the files a client names
through the connector contract's `TlsFile`, and [TLS Files](#tls-files) states what a failure says
of one.

An HTTP polling request whose response exceeds `MAX BODY SIZE` fails that poll with a typed
`ResponseTooLarge` cause where no `ON RESPONSE` arm tests the body; where one does, the poll raises
a `limit` error on the ingestor's own error arms instead. DNS, connection, TLS, response-body and
timeout failures retain their typed transport causes with the request URL removed. An answer the
ingestor's arms call `RETRY` or `MISCONFIGURED`, a redirect the client does not follow included,
fails the poll and reports its numeric status, with any code an arm takes from the body, without
target, `Location` or header values. An answer they refuse raises a `refused` or
`destination_limit` error with the operation `poll` on the ingestor's own error arms, as
[HTTP Poll Responses](ingestors.md#http-poll-responses) describes. The ingestor host reports a
failed poll and may poll again on its next cadence.

An HTTP emitter's request head is checked when its statement is: `CREATE` and `ALTER` refuse a
method, a path or a declared header no request can carry, naming the emitter and never quoting a
header value, such as
`emitter 'deliver_event' in domain 'shop' cannot use its HEADERS: header 'X-Event' is set more than once`.
A client secret whose value keeps a template is checked where the emitter opens, and one that
cannot be a header refuses the emitter's configuration. A body the codec cannot encode rejects its
record with the `encode` operation when a flush releases it. An admitted request keeps its original
source record and the materialized state its batch was admitted with until it completes, so every
rejection of it gives the handler the same input, state and attempted codec record.

An HTTP emitter judges every complete final head by its statement's `ON RESPONSE` arms and holds no
status table of its own, as
[HTTP Emitter Architecture](http-emitter-architecture.md#outcomes-retry-and-acknowledgements)
describes. An answer the arms call `OK` delivers the record. One they call `REFUSED` or
`REFUSED AS DESTINATION LIMIT`, a redirect the client does not follow included, rejects only its
record with class `refused` or `destination_limit` and operation `publish`, and a body an arm tests
that is above `MAX RESPONSE SIZE` or not one value of `RESPONSE FORMAT` rejects it with class
`limit` or `codec`. The rejection message includes the numeric status but no destination, headers
or body, and `error.external_code` carries the code an arm took from the body, or else the status.
An answer the arms call `RETRY` or `MISCONFIGURED` keeps the request pending and reports its status
with any such code, as a transient failure or as a misconfiguration. DNS, connection, TLS, timeout,
malformed or oversized response headers, invalid final framing, loss before complete final headers,
a body an arm tests that breaks off or outlasts its deadlines, and a declared proxy that cannot be
reached or refuses its tunnel are infrastructure failures as well. The connector reports them
without a request URL or sensitive response value. The emitter host owns their retry schedule and
keeps the prepared request and ACK lease while they are pending. A valid `Retry-After` on an answer
the arms call `RETRY` can only lengthen that schedule, and only up to the retry policy's `MAX`: it
never turns a delivered or rejected record into a retry, an answer the arms call `MISCONFIGURED`
ignores it, and an invalid one is ignored rather than reported.

A batch container that cannot be produced keeps its `BatchContainerError` report in the packing
outcome until the emitter builds the message error of each member. That message error is a fixed
public outcome, so only the report's typed reason selects its code and message: the evaluation
failure beneath the reason can quote the payload it evaluated, and is not rendered.

### Whole-Batch And Node Failures

Emitter interaction metrics read the typed outcome at the host boundary. They count a completed
attempt as `succeeded` even when the destination definitively refused some rows. Each such row
has its own typed rejection code. Retryable failures and interrupted attempts count as
`transient`, a destination misconfiguration as `misconfigured`, and terminal preparation or
contract failures as `violation`. An unknown or repeated record answer belongs to `violation`.
The original cause remains in the diagnostic report. Only the bounded classes reach the metric
labels. [Connector Interaction Metrics](metrics-and-observability.md#connector-interaction-metrics)
owns the families and their exact counting points.

A planned batch that fails as a whole, rather than one message at a time, returns a
`PlannedGeneralError` report together with the acknowledgements of every message the batch held.
The error names the step that failed: preparing lookup inputs or the input batch, executing the
program, materializing an error input row or the successful rows, building the output batch, a row
sidecar whose count differs from the batch, a row selected outside the input, an output relay whose
schema was not prepared or does not match, an ordering group column that is missing or not
`STRING`, the HTTP requests of the batch, or the envelopes of the batch, whose
`EmitterEnvelopeError` names a value column that is not the clause's type or the source records
that could not be selected. A record whose own envelope fails keeps its `EnvelopeError` instead:
the host rejects only that record, as an `evaluation` error of the `publish` operation whose message
begins `envelope`. It names the program by its clause, such as
`FILTER WHERE`, `FILTER-MAP` or parametrization, and the failure the step returned, such as the
VM's `RuntimeError` or a `RuntimeSchemaError`, stays beneath it. The node's batch failure or
internal error renders the whole chain when it reports the failure and resolves the
acknowledgements. That report already names the node, so the planned failure does not repeat it.

Parametrization keeps each row's key or typed failure. A row whose assignment failed holds its
`SideError`, and a row the program did not select records that outcome. The runtime formats the
error when it builds the message error. Ingestor and reingestor routes offer these rows to their
error arms with class `evaluation` and operation `parametrization`. A reingestor supplies the
original input and branch, the finalized route output as `partial_output`, and the captured
materialized state. The compilation site supplies the assignment position and affected fields
when the VM names the assignment. Delivery and acknowledgements use the route's existing per-row
outcomes. A program that fails as a whole, or whose output cannot be read as a branch key,
reports a `PlannedGeneralError` through the batch-wide path.

A failure that ends a node's work as a whole, rather than one message of it, is reported as a typed
`error_stack::Report` and offered to no error arm. An ingestor's and an emitter's such failure, and
a WASM processor's input that cannot be encoded for its guest, is a batch failure, and every other
processor failure, every reingestor failure and a branch dispatch task that fails are internal
errors; both always fail the acknowledgements of the work. A WASM processor whose guest instance
cannot be created, or whose guest callback fails, offers that failure to its own error arms for
each input, as [Guest Failures](./wasm-processor-guests.md#guest-failures) states. An inferencer
offers an input preparation or model failure to its own arms once per affected row. The
[inferencer execution contract](./processors.md#execution) lists its error classes. For a failure
that ends a node's work as a whole, the report's whole chain is rendered once. The runtime event
and every negative acknowledgement carry that chain after the node's kind, its name, what failed
and its domain, such as
`junction 'enrich' internal error in domain 'orders': ...` or
`emitter 'lake' batch failure in domain 'orders': ...`, and the log entry records the chain beside
the node and domain fields. No owner formats a reason string for the report, and the context an
owner adds does not repeat the node's name. Two contexts keep naming their node because they are
also reported on their own: a WASM instance's lifecycle failure, which a coordinated or
guest-requested state reset reports on its own, and an ingest group's failure to hand a batch to a
branch entrypoint, which the group's flush also returns to its caller. A branch whose domain
routing can no longer be read fails the acknowledgements it was handed with that routing failure
directly, without a policy or a runtime event.
An ingest group's metadata builders refuse a message that hands over another number of metadata
values than its entity declares, or a value of another type than its field's, with
`IngestMetadataError::ExcessValues`, `MissingValues` or `ValueType`, which name the declared count
or the field with its declared and handed type. Such a message is a connector defect: the ingest
group retains the refusal below its `append ingest metadata` operation and the ingestor reports that
chain as a batch failure. An ingestor whose programs and the declaration they were
validated against disagree fails to bind with `EntrypointBindingError::ProjectMetadata` above
`IngestMetadataError::UndeclaredField`, which names the field.

Each failure reports its owner's typed context above the cause it kept:

- `RouteOutputError`, which every node that buffers route output shares, for holding a route's
  output under its flush policy and releasing it: a domain clock that cannot be read while output
  is buffered or released, a flush deadline that cannot be started, inspected or waited for, a
  route without a flush policy, buffered output that does not concatenate, a relay without a
  parametrized entrypoint on the node, and a relay that refused the forwarded output. A clock that
  cannot be read while output is released fails the output of every route the node holds, as one
  report.
- `RelayRefusal` beneath a refused forward, a correlator's included: a relay that does not take a
  batch hands back the rows it did not take with the reason, and the node keeps it beneath its own
  context; a generator whose flush a relay refused renders it after its reported flush failure. The reason is the relay's producer, channel or service lifetime that ended, its owner or
  owner buffer that is unavailable, a routing change before the owner's fan-out or a routed
  delivery, an attached delivery no consumer can take, a batch whose relay partition cannot be
  resolved, a domain time the relay cannot read, a branch that holds no part of the relay, or a
  delivery to another node whose acknowledgements could not be stored, whose body could not be
  encoded or that was not admitted, with that failure beneath. A refusal that answers the rows'
  acknowledgements answers them with the same reason. A forward handed to a branch task or branch
  sender that has already ended reaches no relay, so it keeps no reason beneath.
- `RelayProcessorError` for a relay processor's input and its own operation: collected input that
  cannot be inspected or concatenated, an unprepared `FROM WHERE` or `FILTER WHERE` program, an
  execution time that cannot be read, a `DEDUPLICATE ON` or reorderer `BY` key program whose input
  cannot be built or that fails for its whole batch, rows whose key failed that cannot be addressed,
  a deduplicated batch or a batch of the rows a reorderer holds that cannot be built, an input
  batch that does not decode into messages, and output buffers that do not match the routes. A key
  part that cannot be computed for one row is no such failure: it is that row's `evaluation` error,
  of operation `deduplicate` or `reorder`, as [Message Errors](./processors.md#message-errors)
  states.
- `CorrelatorError`, `WindowProcessorError` and `InferencerAdmissionError` for the steps of a
  correlator, a window processor and an inferencer, and `WasmInstanceError` and `WasmOutputError`
  for a WASM processor's instance and the output its guest emitted. The VM, Arrow, ONNX or relay
  batch failure stays beneath. A WASM output route's FILTER-MAP reports the `PlannedGeneralError`
  step a planned batch reports, and the callback whose output did not forward is named by its kind.
  Collection uses typed row-count, nested-offset, working-size, admission, execution, Arrow-build
  and output-carriage contexts in `WindowProcessorError`. Its final decoded and encoded limits
  are checked before publication; the original executor or Arrow body report stays beneath.
  Failure follows the window emission rule: the failed result is offered to its route's error
  arms, no input row's acknowledgement is affected, because the window confirmed each row as it
  admitted it, and the window keeps its rows, preserving output already emitted by earlier routes.
  Window statistics reject non-finite arguments or results at their respective boundaries.
  Overflow of a finite-input intermediate sum is handled by the moment kernel's normalized mean,
  so it does not itself classify the window as failed; constant overflow-scale runs keep zero
  centered moments. [SIMD Kernels](./simd-kernels.md) owns that numerical path and its reference bounds.
- `ProcessorBranchTaskError`, `BranchEntrypointError` and `ReingestorError` for the branch
  work of a processor, a parametrized entrypoint and a reingestor: the domain time of accepted input
  that cannot be read, a branch that cannot be instantiated, a branch task that is gone or whose
  dispatch task failed, and input a processor receives before it has restored its branches.
- `EmitterRuntimeError` for an emitter's own processing: a publish batch whose rows stopped
  agreeing, a source filter that failed for its named input relay, and a batch whose publish failed
  but which cannot be split into the messages its error arms decide, which keeps the
  emitter's description of the publish failure.

The relay interaction a node consumes its inputs through fails with a `RelayInteractionFailure`:
a `RelayInteractionError` report together with the acknowledgements of every batch the interaction
still held. A failure to collect names the relay, with the domain clock, deadline or concatenation
failure beneath it, and a deadline the interaction cannot resolve is its own variant. The consumer
reports the failure under its own policy. An emitter whose own wake deadline cannot be resolved
keeps its buffered work and records the failure as its transient error instead, because no
wall-clock fallback exists for a logical cadence.

A branch runtime, processor branch, generator, reingestor, emitter or relay task that stops because
it cannot bind or read its domain clock or routing snapshot, or cannot wait for one of its
deadlines, reports a runtime event that names the task and its domain and renders the whole chain
of the failure, so a stale clock generation or an unrepresentable deadline beneath the clock
failure stays visible.
The materialized relay reads that clock before rebuilding its branch activity registry. An
unreadable activation time ends the task with this event; record event watermarks cannot supply
the missing domain time.

An owner-delivery admission failure, and an owner delivery whose acknowledgement records could not
be stored, log the domain, relay, branch scope and target together with the report, including
retained cancellation, rejection and admission causes, before returning the undelivered batch.
This keeps admission and connection failures visible even when the batch carries no
acknowledgement, without logging branch field values.

## Cross-Node And Public Boundaries

### Interconnect

The duplex writer's typed `TransportError::ProgressTimeout` means that a frame awaiting send
capacity received no nonzero flow-control grant for its write progress bound. It does not bound
the total time to transfer a frame. Expiry resets the exact stream; steady byte progress preserves
the stream even when a large frame spans several progress intervals.

The interconnect owns three kinds of failure. `TransportError` is a connection, TLS, framing,
limit, deadline or relay delivery failure of the transport itself, or a prerequisite refusal:
`RefusedByPeer` when the dialed node refused this node and `IncompatiblePeer` when this node
refused a peer, each with the peer and the typed `PrerequisiteMismatch`. `StaleRoute` names an
endpoint the stored membership recorded for a member that now leads to another cluster, above the
cluster-identity mismatch it replaces; it refuses no one. A judged mismatch, and the
`JoinRefusal` the transport's join progress holds, are declared outcome boundaries: they are what a
join decided, not a failure of the node that judged it, and the server decides from their typed
values. `RequestError` is a typed request that could not be admitted, encoded, delivered or
answered, with the peer's own `RemoteRequestFailure` when the peer's transport refused it.
`RemoteOperationFailure` is the answering node's classified result of an operation it received,
`Rejected`, `Unavailable`, `NotReady` or `Failed`, with a subject that is a domain, an entity, a
state, a subscription interest or a unit that is moving away from the node that runs it.
[Failure Ownership And Persistence](./interconnect.md#failure-ownership-and-persistence) owns what
each means for a requester.

A bulk stream that cannot back its receive window sends nothing. Waiting for a window past the
request's deadline reports `RequestTimeout`, like waiting for a stream slot. A Transfer budget
that refuses the reservation reports `BulkReceiveWindowRefused` naming the peer, with the typed
`AdmissionError` beneath it. A transport whose budget cannot back even one window refuses to bind
with `BulkReceiveWindowUnbacked`, which carries the window and the budget as numbers.

The interconnect validates and bounds the wire request before its operation handler runs. A delivery
correlation that has no free position reports `CorrelationCapacity`; an exhausted generation reports
`CorrelationIdentityExhausted`. A delivery the sender's total has no room for waits for room, as
transfer work, before its body is encoded, or sends fewer of its rows first, because that lack of
room is temporary. It reports `AdmissionTotalTimeout`, with the typed `AdmissionError` beneath it,
once its five-minute bound has passed. A batch that takes more than transfer work may ever hold is
not refused either: it goes in parts that fit. When the parts that are out get no answer for as long
as that bound, the rows after them report `PartsUnanswered`, naming a node that owes answers and the
bound. `CorrelationMemory`, with the `AdmissionError` beneath it as well, is left for a total that
closed because the node stops. A receiver that cannot issue a relay grant answers with a typed
`RelayGrantRefusal`, never an HTTP status, and the sender decides from the refusal's class, a method
of the refusal, without reading any text. A grant request waits for the room in Data its reading,
decoding and operation need, as one charge taken while the grant holds nothing of the node's total,
for as long as its sender declared it may be held: half the delivery's dispatch timeout. A grant
still without room when that wait ends is answered with the memory refusal, a capacity refusal the
delivery is held back on, and so is a total closed because the node stops. A delivery with more rows
than the receiver's Data has room for is refused with `RowDescriptions` before it waits, and its
sender goes on with fewer rows at a time. The sender's transport reports the refusal as
`TransportError::RelayGrantRefused`. A capacity refusal is temporary: the delivery is held back, the
refusal counts as the receiver's progress, and the sender asks for the grant again. A permanent
refusal fails the delivery at once with `RemoteDispatchError::GrantRefused`, which names the target
and the refusal and keeps the transport report beneath it. A delivery still held when its bound
passes fails with `AdmissionTotalTimeout`, with the last capacity refusal beneath it. These refusals
judge no payload and preserve ingestor retry ownership. Ending a registered delivery before
admission or shutting its owner down resolves its held shares negatively once. Stale generations and
registrar runs are ordinary unmatched reports
logged at `debug`, and never resolve current work.

A transport error describes connection, admission, framing, deadline, or delivery failure. A remote
control response instead preserves a typed failure *subject* and one of four classes: rejected by
the answering node, unavailable there, temporarily not ready, or executed and failed. A requester
can use class and subject for routing, retry, and recovery without parsing text. Only an executed
failure carries the answering node's opaque operator description. That text is an explicit wire
boundary for an already classified failure; it is not used to recover a new class. Runtime-state
replication, a replica's branch checkpoint listing included, and materialized-snapshot description
use this envelope, and local errors retain the remote class alongside their target and placement.
Checkpoint and branch catalog request failures keep the typed interconnect request cause beneath
that target and placement context. Their replica diagnostics render the cause chain, distinguishing
deadline, admission, connection and framing failures without retaining checkpoint payloads.
The checkpoint description carries only revision, length and digest. Its subsequent bulk fetch
retains the target and placement context on a transport, memory admission, declared-length,
truncation or digest failure; none can publish or acknowledge a partial checkpoint. An ownership
handoff destination converts the same fetch failure to a checkpoint preparation failure before
persisting or activating the candidate state. Diagnostics include the revision and lengths when
useful, never guest bytes.
Forced-recovery preparation treats an absent destination execution during startup as an installation
wait within the recovery's budget. Its `ScheduleInstallationDeadline` context carries the typed
domain and node when that wait expires. A live source that has not answered with its checkpoint
when the budget passes fails the preparation with `BudgetPassed` instead of being skipped. Both
are budget expiries, which cross the interconnect as the typed `BudgetPassed` rejection rather than
as rendered text, so the leader fails the attempt without resetting what live replicas hold. It
logs `forced ownership recovery reached its budget before its destination prepared; the next
scheduling pass prepares it again` at `warn` with the move and the complete report, then
`discarded an automatic schedule before publication` at `info` with the reason `a forced recovery
reached its budget while the replicas it waited for lived`, and the next scheduling pass prepares
the recovery again. An installed fingerprint mismatch remains a schedule validation
failure. None of these diagnostics includes checkpoint contents.
Kafka offset replica catch-up uses the same typed envelope for its revision description. A
subsequent bulk stream failure remains a transport request failure, with the target, placement and
typed staging, admission, verification or native conversion cause retained beneath it. The
replica diagnostic prints that cause chain. Cancellation or failed conversion publishes no
partial table, and an assignment-token refusal keeps a delayed transfer from overwriting a
promoted owner. A commit completes only once enough assigned replicas report holding its revision:
it waits for them for as long as they live, a replica that leaves is replaced by one that catches up
and reports, and no catch-up retry completes a commit its quorum has not reached. Kafka start
coordination preserves typed admission, native conversion, memory and bulk-transfer causes through
its reporting boundary. A frozen unit reports its exact placement, and a failed coordination names
the domain, source and unit. The current node incarnation, ownership
fingerprint and originating assignment fence stale work. A count transition refuses incomplete
source inventories, foreign partition ownership and repeated metric identities before preparing
target state; a failed preparation cannot publish a partial layout.

A stopping node's `stopping_node_drain` request answers with outcomes of its own instead, because
its only subject is the authenticated sender: completed, unmoved with the typed reason the units it
left did not move, or failed, each with the leader's report for the sender's log, or not the leader,
which sends the sender to the leader it observes next. The unmoved reason is gathered from typed
contexts unit by unit; a destination's terminating refusal reaches the leader as the typed
`OwnershipHandoffFailure::DestinationTerminating` wire outcome, which the leader's preparation keeps
beneath its gate failure rather than formatting into its reason. A node
that receives the request without leading changes nothing. An unconfirmed leader lease also
answers not the leader, but its interrupted-drain log names the term and says the same leader may
still lead. The stopping node waits 25 ms and observes the leader again, so it can retry that same
leader. When leadership actually moves, the log names the observed replacement when known, and
the next leader continues from the committed schedule within the original remaining budget. The
interrupted event retains the stopping node's identity and the original drain report, and says
remaining work can be retried rather than promising a retry after the caller's deadline.
This classification uses the typed
command disposition and the retained consensus leadership observation; it never interprets report
text. A failed drain while the answering node still leads remains failed. When that request fails
in transport, the drain counts as requested but unanswered:
the sender reports its drain-support phase abandoned and still clears the cordon the request may
have set; see [Topology Cases](./shutdown.md#topology-cases). A unit whose ownership handoff
cannot prepare within its share of the stopping node's drain budget appears in the leader's failed
drain report with its kind, name, former owner and typed entity-gate cause, including pending node
and work counts when quiescence timed out. Exhausting the remaining unit budget is reported as a
failed drain instead of waiting for the sender's outer timeout.

Schedule eligibility compares the live voter identities of the nodes a change counts on, and, for
the nodes it places units on or moves them from, the placement candidates after the captured cordons
and terminating flags are applied. A cordoned former owner's later terminating advertisement is an
unchanged planning input. A changed live incarnation or eligible destination among those nodes still
reports `SchedulePlanningStale::Eligibility`. What changed in the committed inputs is a typed
`DomainReadConflict`, which names the domain's configuration, resources, Models or parameters, the
unit, the node the change uses, or the node whose run it counts on, and which the replicated apply
and `SchedulePlanningStale::Read` both carry.

Relocation validates membership and liveness, then reports a captured terminating incarnation as
`RelocationError::DestinationTerminating`, then a committed cordon as `DestinationCordoned`.
The planning snapshot captures termination independently from the composed placement destination
set, so a cordon cannot be interpreted as termination and a terminating cordoned voter retains its
termination reason. These diagnostic facts do not add a publication fence for an already excluded
former owner.

A handoff confirms closed admission while its local admitted work and flush can still be pending.
The coordinator's exact-operation drain query retains the pending node and counts; exhaustion
reports `DomainAlterError::EntityQuiesceTimeout` and releases the held scope. Independent schedule
units remain available to continue, and a subsequent attempt can retry the stalled unit. A gate
that expires during engagement reports `EntityGateOperationError::EngagementExpired` and releases
its partial intake and relay holds. The preparation deadline bounds engagement, drain and capture
independently of how long the hold lasts. A drain query that finds a drained hold ended, because its
deadline passed before the hold was taken up, reports `EntityGateOperationError::LeaseEnded`. A
participant that does not see the coordinator leading refuses both the engagement and the drain
query, naming the coordination identity. A typed reply timeout, or a transport failure that broke the
request's stream, can retry the same engagement identity and scope within that budget; rejection and
other request failures keep their classification.

A planned move's schedule write that applies under another leadership than the one that took the
move's hold is a typed conflict naming that leadership's term; for a transaction step it is
`TransactionMutationError::StepConflict`. What a coordinator does with the hold follows the write's
typed cause. A conflict, a refusal before the log held the write and a lapsed lease release it at
once. Every other failure leaves the outcome of the write unknown, and the hold stays until that is
settled.

A destination whose own process incarnation advertised that it is terminating refuses a
planned-handoff preparation with `OwnershipHandoffError::DestinationTerminating`, which names the
destination. The coordinator receives the destination's complete chain in its rejection and reports
the unit's preparation as failed, as it reports a destination's other refusals, before it releases
the gate. An engagement that reaches a node whose runtime stopped, or that was still waiting for
its relays when the runtime stopped, reports `EntityGateOperationError::RuntimeStopped` naming the
domain; a peer receives it as a failed operation, not as a rejection of its identity or scope.

A listing that arrives but names a
branch key that does not decode is a failure of its own, distinct
from a failed request. A relay payload that does not decode is `RuntimeError::DecodeRemoteRelay`,
naming the domain and relay, with the `RemoteRelayDecodeError` that says what the payload got wrong
beneath it: no admission registration, a body that is not one Arrow section of the relay's schema,
metadata or acknowledgement sidecars whose row count differs from the body's, acknowledgement
registrations on a subscription fan-out, a branch key that does not decode, a key that lands in
another partition than the one the payload names (`RemoteRelayDecodeError::Unit`, naming the
addressed unit), or rows that do not assemble into a relay batch. A batch of a partitioned relay that
names no concrete key has no partition: the producer refuses it with
`RelayPartitionError::UnparametrizedBatchOfPartitionedRelay` and fails its record acknowledgements. The Arrow body, `BranchKeyError` or relay batch failure stays beneath
that. An Arrow body that is not one canonical IPC stream framed within its own bytes is
`ArrowBodyError::Framing`, naming the `IpcFramingDefect`: a message without its continuation
marker, a stream cut inside a message, a negative length, metadata that is not an Arrow message, a
column buffer outside its message's body, or bytes behind the end-of-stream marker. The decoder
refuses it before it allocates or reads anything from a declared length, for a relay body and for
an Arrow section of a sealed snapshot or a backup archive alike. A client batch names the same
defects as the reason of its `Malformed` defect. A stream that is framed within its bytes and
declares what Arrow's reader would panic on, a field type Nervix does not carry or a record batch
at odds with its own schema, is refused by the same scan as `ArrowBodyError::Decode`, a defect of
the body, before the reader reads it. Should the reader still panic on a body the scan admitted,
that ends its decode job, and the decoder reports it as `ArrowBodyError::Decode` too rather than
as work the node could not execute: decoding the same body again would panic again. On the
encoding side, a writer whose output outgrows its carriage's limit before the body is complete is
`ArrowBodyError::EncodedPastLimit`, carrying the bytes it reached and the limit, with Arrow's
writer error beneath; any other writer failure stays `ArrowBodyError::Encode`. Two owners decide on
that variant alone to carry the rows in smaller bodies. A processor state page refuses a single row
past the limit as `reply_too_large`, and a relay delivery fails one with this error beneath
`RelayRefusal::RemoteEncoding`. A decoded
batch the local relay boundary refuses is the separate
`RuntimeError::DispatchRemoteRelay`. Remote payload handling returns these as `error-stack`
reports: the receiver logs the whole chain, and a payload it refused before admitting it is
answered with the chain rendered as the reason.
[Cluster Interconnect](./interconnect.md)
defines the exchange forms, limits, deadlines, and relay acknowledgement boundaries. A receiver
sends a record acknowledgement back until it is delivered, so none is lost between two live nodes.
A record acknowledgement whose receiver leaves the cluster, or whose admitting receiver run ends,
becomes an ordinary negative acknowledgement: the node that forwarded it fails it with a reason that
names the receiver and which of the two ended it, and the ingestor retries the record as it retries
any failed acknowledgement; see
[Record Acknowledgements Follow The Receiver Run](./interconnect.md#record-acknowledgements-follow-the-receiver-run).
Local interconnect transport, typed request, and streaming-handler failures carry reports through
their callers. A layer that changes the failure's meaning adds context to the existing report, so
the caller can still inspect the transport or producer cause. The HTTP/2 and rkyv boundary sends
the classified remote result or its rejection text, rather than serializing the local cause chain.

```mermaid
sequenceDiagram
    participant Requester
    participant Wire as Interconnect
    participant Owner as State owner
    Requester->>Wire: Request snapshot description for placement
    Wire->>Owner: Validated, bounded request
    alt Ownership moved or state not ready
        Owner-->>Wire: Rejected or NotReady with typed subject
        Wire-->>Requester: Classified remote result
        Requester->>Requester: Apply dependency absence policy if appropriate
    else State operation failed
        Owner-->>Wire: Failed with subject and opaque description
        Wire-->>Requester: Classified remote failure
        Requester->>Requester: Retain failure in local report
    else State available
        Owner-->>Wire: Description with size, digest, revision and fence
        Wire-->>Requester: Successful description before bulk transfer
    end
```

### Replication Routing

Replication frame routing treats an absent state, an ended route or a replaced assignment as an
ordinary non-admission: it creates no state and records no replica progress. Synchronization
request admission retains the existing rejected-assignment outcome. A WASM reset lifecycle wait
reports the existing typed superseded-state failure when its retained assignment loses identity
or primary ownership, the existing replica-plan-shrunk failure when its promised boundary loses
replicas, and the existing replica-confirmation failure when its deadline expires.

### Consensus

A proposal, a linearizable read or a membership change returns a `ConsensusError` report, and its
variants are the classes a caller routes on. `LeadershipLost` carries what this node observed
about leadership when it could not propose as the leader: another node that leads, no known leader,
or its own lease it could not confirm in its term. `RaftStorage` is a fatal storage error Raft
reported for a write, and
`Storage` a failure of the node's own consensus store. `RaftWrite` is any other failed write,
`Conflict` a change the replicated state machine refused, and startup, transport, linearizable-read
and membership failures have variants of their own. The class of a failed write is decided once,
from the type of the Raft error: an answer that forwards to a leader is `LeadershipLost`, a fatal
storage error is `RaftStorage`, and everything else is `RaftWrite`. An answer that names the
leader it forwards to observes that leader. A leader whose lease lapsed refuses a write before
appending it with an answer that forwards to no one, and so does a node that knows no leader, such
as during an election. The two are told apart by the leader and term the node observes when it
proposes the write and again after the refusal. When the node led the same term both times, the
refusal is an unconfirmed lease in that term, because a node that stops leading can lead again only
in a later term; otherwise no leader is known. An unconfirmed lease is never reported as a move,
and a move never as an unconfirmed lease: the context's text says which, so an operator reading a
rendered report or log line tells lease trouble from an election without a separate counter. The
Raft or I/O error stays beneath the context as the report's cause.

Membership timeout success is decided from both the effective configuration and its committed
publication. A matching voter union does not convert that timeout into success while the expected
uniform target remains joint or uncommitted. A refusal of a uniform continuation keeps the same
typed Raft write classification; it does not mean the preceding joint entry was rolled back.
A fatal failure reading Core or submitting its conditional completion passes through the same
Raft write classifier with its original cause. The completion responder retains the original
membership write error, including uncertainty, rather than interpreting it as a definite refusal.
Finding that Core is already uniform is an ordinary completion outcome carrying its separate
effective and committed records; it proposes no additional membership entry, even when a preceding
joint observation became stale before Core handled the request.

Debug-level vote and pre-vote transport completion events record the existing nested result before
its foreign-error conversion, beside the local listener, peer and elapsed time. A transport error
and a peer's typed refusal therefore remain distinguishable in the diagnostic. Cancellation by
OpenRaft can end the exchange before that event; its own timeout then records the outcome. These
events do not classify a late reply as leadership loss or change the error returned to OpenRaft.
The [consensus observability contract](consensus-storage-and-replication.md#observability) describes
the receive and core contexts used to locate a delay.

The session edge reads the current context of a proposal's report. `LeadershipLost` becomes a
`NotLeader` disposition with a redirect to the observed leader when nothing of the command was
admitted, and `OutcomeUnknown` with leadership loss as its cause when leadership moved, or the
leader could not confirm its lease, while the command's admission was being decided or after it.
The redirect names a leader only when another node is known to lead. The message and diagnostic say
which happened: a move names the leader when the node knows it, and an unconfirmed lease names its
term and says the node may still lead. Any other class fails the command with the
operation and the consensus owner's message: the context's text, followed by the storage or Raft
error beneath it for a storage or write failure.

A refusal of the replicated state machine is data every voter must agree on, so it is a typed value
in the Raft response and never a report. `ConsensusConflict` distinguishes an expired execution
reference and a conflicting one, with the kind of the conflict, and preserves future-time,
missing-timestamp and capacity admission refusals as `CommandExecutionAdmissionError` values.
Admission metrics classify those typed values; rendered messages never select their reason.
Other refusals retain their owning reason. `TransactionMutationError` is the refusal of a
transaction mutation, such as an unknown or
finished transaction, an owner or position that does not match, a stale preview, or a lost domain
mutation fence. The state machine evaluates a mutation with reports and clones the report's current
context into the response where the response is built; the report's frames stay on the node that
evaluated it. The proposer wraps the typed refusal in a new report as
`ConsensusTransactionError::Mutation`, beside `Consensus` for a proposal that failed and
`InvalidResponse` for a response of another kind.

A leader that refuses a run, or leaves a gossip-discovered node outside the membership, records why
as a typed admission refusal rather than a report: the node has published no prerequisite record the
leader can read, it cannot run beside a live voter whose run the leader accepted, which it names
with the mismatch, or the membership already has its largest size, which it names. The refusal is an
outcome of membership reconciliation, logged once while it holds, and never fails the
reconciliation. The leader publishes a refused run's `AdmissionVerdict` in gossip, and the joining
node turns its own into the `JoinRefusedError` it stops with, the mismatch reversed to read from its
side.

If a new cluster cannot prepare its first signing key, the node fails startup. The startup error
retains the key preparation failure so the operator can see which step failed.

The durable store's own failure is a `StorageFailure`: a write beyond its admitted byte budget, a
record that does not encode, a failed database write, stored state of an unrecognized shape, a
superseded snapshot generation, and `Stopped` for every operation after a failed write, whose
message tells the operator to restart the node. [Appended
Batches](./consensus-storage-and-replication.md#appended-batches) owns what a failed write means
for the requests that waited on it.

### Commands And Sessions

At the public edge, the session maps a typed validation or execution result to a command
disposition, message, and diagnostics; a transaction's admitted and retained outcomes stay
distinct from a new execution. Replicated admission preserves an expired execution reference and
the kind of a conflicting reference as typed consensus conflicts. The session returns
`ExecutionReferenceExpired` or `ExecutionReferenceConflict` from those variants, including when a
leader change lets the replicated check discover the conflict after the leader's local check. A
client never has to classify those refusals from message text. Consensus reports also keep Raft
leadership, fatal storage, and other write failures distinct through the control plane. A
command attempt that returns `OutcomeUnknown`, a leader redirect, or `TransactionDetached`
preserves that disposition at finalization and leaves its admitted execution applying. Recovery
determines its terminal outcome under the same reference, including during reconciliation. A
transaction mutation refusal crosses the Raft response as its exact typed outcome and becomes a
new report on the proposing node; the client still receives the same disposition and
acknowledgement semantics. [Command
Dispositions](./client-session-protocol.md#command-dispositions) defines each disposition, the phase
that produces it, and what a client may conclude from it, and typed request rejections are covered
in [Rejections](./client-session-protocol.md#rejections). `DESCRIBE TRANSACTION` and
`SHOW TRANSACTIONS` read beside an attached transaction only as separate requests; combining either read with another statement
returns a session planning diagnostic before anything enters the queue. An incomplete impact
report carries its planning diagnostics and cannot supply a commit preview. A stale preview is a
recoverable command disposition that applies no effects and tells the client to refresh its
inspection before retrying `COMMIT`. [Transaction Quiescence And Impact
Inspection](./transaction-quiescence.md) defines the planned and actual report outcomes these
diagnostics describe. A buffered ingestor's intake-only drain uses the same typed entity-quiesce
timeout, naming the domain, pending node, work counts, and outstanding ACK roots. Its failure
releases the attempted hold and retains the committed endpoint contract. A failure while
releasing that intake hold keeps the typed release cause beneath the model alteration's gate
error; it cannot publish the replacement. Parse diagnostics retain precise expected and found tokens and byte spans
into the submitted source for a client to underline, whichever statement of a batch was
rejected. Validation diagnostics attach a source span when the
relevant identifier is present in the submitted text; failures without a source location have an
unlocated diagnostic. HTTP endpoints choose their response status at the boundary according to
the request and failure category. For example, HTTP ingestion returns `202 Accepted` after
admission and `503 Service Unavailable`, with `Retry-After` when provided, when the runtime cannot
admit the payload; malformed requests and unknown paths are rejected separately. The resource
upload edge maps classified archive quota failures to `413`, invalid archives to `400`, and
unclassified store failures to `500`. [Sessions](./sessions.md) describes client command and delivery
behavior, while [Inspecting A Transaction](./control-plane.md#inspecting-a-transaction) describes
retained command outcomes and [ALTER Lock And Quiesce Classification](./control-plane.md#alter-lock-and-quiesce-classification)
describes impact inspection.

The session service's own edges report the same way. A gRPC call whose credentials do not
authenticate it fails as a `GrpcAuthenticationError` report, `Required`, `Failed` or `Busy`, and the
call ends with `UNAUTHENTICATED`, or with `UNAVAILABLE` when the node could not verify the
credentials now; the status names only the refusal. Known, unknown and invalid names use the same
per-name pacing and generic rejection; the delay never carries a separate user-existence outcome.
An unavailable verification establishes no failure bucket and preserves any existing pacing.
A command on a transaction its session is no
longer bound to fails as a `SessionTransactionBindingError` report, whose current context selects
the `TransactionTakenOver` or `TransactionDetached` disposition and whose chain is the command's
message. A domain snapshot that cannot be encoded for a session is `SnapshotEncodingError::Graph`
or `Frame` above the graph serializer's or the frame encoder's report, and the node logs that chain
instead of sending the snapshot.

A model alteration that pauses its domain reports each step of the pause and the resume above the
report of the owner that failed: `DomainAlterError::PauseDomain` and `ResumeDomain` above the
consensus report of the domain's lifecycle change, and `StopIngestion` and `RestoreIngestion` above
the runtime's report of the cluster state it could not apply. When the alteration fails after the
pause and resuming the domain fails too, `ResumeAfterAbandonedAlter` keeps both reports beneath it,
the alteration's failure first, so a consensus leadership loss in either still answers the command
with a leader redirect. The failed command, the session's error broadcast, a backup's capture
failure and the step's impact diagnostic render the whole chain.

Transaction application completion also recovers any engaged domain pause before proposing its
terminal result. A failure there remains a typed `TransactionCommitError::RecoverQuiescence`
report above the domain lifecycle and consensus or runtime cause, and leaves the step applying.
A refused resume updates the coordinator's current quiescence diagnostics; it does not become a
definitive application failure merely because the coordinator temporarily lost its authority. An existing
definitive effect failure is retained when cleanup succeeds in that same completion attempt.
An ordinary command whose internal transaction is still committing when its commit attempt ends on
any other report, such as `TransactionCommitError::RecoverQuiescence` above a drain timeout or a
consensus write refused by a saturated log, answers `OutcomeUnknown` with the `StillApplying` cause
rather than `Failed`. That report describes one attempt, and the committing transaction keeps the
command's domain mutation lease until recovery under the same reference records the outcome. If
another coordinator has already finished that transaction, the ordinary command recovers its
recorded outcome instead: an obsolete commit-attempt report cannot replace a committed success or
the transaction's recorded terminal failure. Typed leadership loss still selects the leader
response. A model step that adopts its transaction's own pause validates its frozen planning inputs
against the domain as that pause left it, so `PlanningInputsChanged` names only inputs that another
owner changed.

An explicit `COMMIT` applies the same distinction at its own result boundary. If an execution
attempt returns a report, the coordinator reads the authoritative transaction again before
answering from that report. A recorded terminal outcome supplies the reply, including its step
diagnostics and recorded failure; a still-committing transaction answers
`OutcomeUnknown(StillApplying)` and retains the command's execution reference for recovery. A
leadership-loss report follows the leader route while no terminal outcome is known. Neither an
attempt error nor the aggregate transaction status alone is a terminal result for the commit's
reference.

An ordinary command's preflight, queue, and commit-planning refusals are reports decided against
its coordinator's observation of the command's internal transaction. Before the session maps such a
report to the command's `Failed` disposition, the coordinator reads that transaction again. A
refusal reached against a transaction that another coordinator has since opened or advanced, such
as `TransactionPlanningError::DomainPaused` caused by the same command's own pause, is not that
command's failure:
the coordinator recovers the recorded progress under the same execution reference instead. A
refusal against an unchanged transaction keeps its report, message, and disposition, except for a
typed paused-domain refusal eligible for orphaned-pause recovery. That recovery presents the
command's current mutation lease to a conditional consensus operation; typed mutation-fence or
restore-installation causes survive to the reporting boundary. A refused restore gate preserves
the original refusal. An unconfirmed recovery, a lost fence or a transaction that now owns the
pause keeps the admitted command retryable under the same reference. A confirmed resume emits
the lifecycle log `resumed orphaned ALTER pause`; an unchanged status emits no such log. Neither
outcome adds a client notice or a second success result.

### State Inspection

A state read projects every failure to one of the fixed refusal reasons of
[State Inspection](./state-inspection.md#refusals) where the response is constructed: the
coordinator or owner logs the complete report at `debug` beside the reason it chose, and the
command fails with that reason in its typed envelope, rendered in the requested format. A refusal
names no branch field value. Materialized-state inspection refuses a missing scheduled payload
schema or resolved branch metadata as `not_ready`; it never substitutes an empty sensitivity set.
Local and remote report failures retain their complete cause chain in that `debug` record.

While a partition count changes, a table read reports `not_ready` when two copies of a branch count
the same, so it never lists a branch twice. The description of a relay reports it when installation
or forget changes a unit's keys between their census and their count, so it never prints inflated
counts. A census that exceeds the session byte budget is `reply_too_large`. A full memory class
holds an inspection back until it has room and is never a refusal: a table page that has looked at
nothing when its time is up says so, and its reply ends with a continuation. A count that runs short
of the share of a description that keeps a census is reported at `debug` as `not_ready` and never
reaches the reader, because the description asks again within a larger share.

An owner that refuses a page names the later committed state that explains it, when it has applied
one. The coordinator then plans the rest of its reply by that state, and only the refusal of an
unchanged schedule reaches the reader ([When the schedule changes during a
reply](./state-inspection.md#when-the-schedule-changes-during-a-reply)). A table read reports
`deadline` only when it could not even be planned in its time. Unavailable owners keep their typed
outcome. These refusals contain no branch field values.

### State Changes

A `DELETE ... STATE` or `UPDATE ... STATE` that cannot run is refused before it changes anything, for
example because its table does not accept the change, or because its condition or its `SET` list is
not valid. The refusal is a typed error of the statement's plan. The command fails with it as its
message and carries no report.

Once the statement runs, nothing that goes wrong in a partition becomes an error of the command.
Each partition's row of the [typed report](./client-session-protocol.md#state-change-report) says
whether the change was applied, was cancelled and why, or failed and why, and a second table names
the branches on which it failed. The command is `Failed` when any partition was not changed as the
statement asks, and its message is rendered from that report. A node that refuses a change logs the
complete error report at `warn`, and a node that could not evaluate the condition or the `SET` list
for a group of rows logs it at `debug`. The report and the message rendered from it name a branch by
its fingerprint alone, and carry no value of a row and no literal of the statement.

### Domain Clock Attachment

A domain clock attachment answers with its own typed disposition rather than a command disposition.
An attach is `Attached` with the observed clock, `AlreadyAttached` when the session already follows
that domain's clock, or `DomainNotFound` when the serving node's installed committed domains
lack it. An attach attempted inside a transaction answers `Refused(InTransaction)`. A detach
answers `Detached`, `NotAttached`, or `Failed` with the transaction diagnostic. A starting
node waits for committed domains before it answers an attach.

The server ends an attachment with the typed reason `DomainRemoved`. A reconnect that receives
`DomainNotFound` ends it the same way. A temporary refusal during restoration produces an event
with a typed cause, display message and the condition for the next attempt. An unanswered attach
that reaches the request timeout ends the exchange. A new session can then restore desired
attachments. See [Restoration And Bounded Consumers](./client-session-protocol.md#restoration-and-bounded-consumers).
The C and C++ binding exposes restoration causes and wait kinds for both clocks and subscriptions,
with the message as borrowed UTF-8 bytes. The retry duration is available as unsigned nanoseconds
for a timed wait. Reading a restoration field on a different event kind, or a duration on an
event-driven wait, returns `NX_ERROR_TYPE`.

The Rust client's `execute` turns any
disposition but `Attached` or `Detached` into a `Failed` command outcome carrying that message,
and its clock helper reports a stopped or uninstalled clock, or a projection outside the timestamp
range, as a typed
`DomainClockReadError`. When `execute` runs either statement, it fails with `NoActiveDomain` while
no domain is selected and refuses the statement as client-local while a transaction is active,
before it sends a request. Waiting for the next clock event returns a failure to reopen a session
while the followed clocks keep waiting to be restored. The same statements sent as command text are
refused as session-local commands that need their own request. See [Domain Clock
Attachment](./sessions.md#domain-clock-attachment).

On the serving node, a state, tick or end frame that does not fit the session's frame limit is not
sent and is logged as a warning: delivery waits for the next state or tick, and an end it could not
send still ends the attachment. Accepting clock progress fails only for a domain the node does not
hold, and a report that does not match the committed fence, or is not newer than the accepted tick,
is ignored without an error. That failure reaches the node's sessions as the `ControlPlane` error notice
`failed to apply domain clock progress for '<domain>'` with its whole chain, and its log as a
warning.

The CLI's `domain-clock` subcommand classifies attach refusals from those variants. A missing
domain and an already attached clock have distinct typed CLI errors. An attach or detach answered
`Failed` is `ClockAttachRefused` or `ClockDetachRefused` with the server's message attached to the
report, and exits nonzero; a detach answered `NotAttached` succeeds, because the clock is not
followed either way. Transport or session failures
while attaching, reading events, or detaching retain their underlying report beneath the CLI
operation that failed.

The web console shows an automatic attach refusal in the clock panel and event log without
retrying it. If its bounded request hand-off refuses a clock request before the session sends it,
the console reports that local refusal in the event log; an automatic attach also leaves the panel
in the refused state until the selected domain or connection changes.

If a paced clock cannot convert one period through its rate, the authority can still emit its
already-due first tick. Scheduling a later tick then reports a rate-conversion or cadence error and
stops production. A next-boundary overflow reports its own clock arithmetic error. None of these
cases emits an early tick or silently clamps the interval.

### Rust Client, CLI And C Binding

A native request deadline ends the exchange's request registry and wakes its frame reader. An
unanswered subscription reopening therefore ends that session, with its normal interruption and
recovery behavior; it does not report `RestorationFailed` on that ended session. A waiting event
reader that knows no server for recovery returns `ClientError::SessionClosed`. Clock readers follow
the same exchange ending even when another restoration's retry delay is still pending.

A graceful node stop ends a session with `SessionEnding(ServerShuttingDown)` before transport
close. A successful close confirms the end of the exchange. A client learns the outcome of an
unanswered command by recovering its original execution reference. Separately, a stopping node
whose drain is interrupted records the leader observation and its original report. An
unconfirmed lease means the same leader may still lead. See [Shutdown And
Recovery](./shutdown.md#observability) for the drain log and the conditions for retrying.

Every call of the Rust client returns an `error_stack::Report<ClientError>`. Its current context is
the failure a caller acts on, and the frames beneath keep the cause: a call's transport status, the
wire codec's report beneath `EncodeRequest`, `InvalidUploadReply` or `InvalidRestoreReply`, the
name's report beneath `InvalidResourceName`, a local archive's I/O error beneath
`BuildUploadArchive` or `ReadRestoreArchive`, a suggestion request's value report beneath
`InvalidCursor` or `InvalidCompletionPageSize`, the event queue's overflow beneath `EventOverflow`,
and the `BackupDownloadError` beneath `BackupDownload`. A failure that may hide an admitted command
or an installed upload is `UncertainCommand` or `UncertainUpload` above the failure that left the
outcome unknown. If the server answered a command with a disposition that required another attempt,
`LastUnresolvedAnswer` holds the last such typed disposition and its public message between
`UncertainCommand` and the retry deadline that ended retrying. It does not replace the outer
uncertainty or turn the intermediate answer into a terminal outcome. A call its caller cancels
through `execute_prepared_with_cancellation` ends with
the server's `RequestCancelled` at `BeforeAdmission` for a command that never ran,
`UncertainCommand` above `RequestCancelled` at `AfterAdmission` for one that keeps running, or
`CallCancelled` when no request of the call waited for a reply, beneath `UncertainCommand` or
`UncertainUpload` where the call may already have taken effect. A command reply whose execution reference differs from its request's is reported as a protocol
violation at the exchange reader, which ends that session before reading another frame. The call
recovers under its own reference through the ordinary session-loss path, or reports
`UncertainCommand` if recovery cannot finish. A restore's reference mismatch ends the session
used by its stream and returns `UncertainCommand` above `ExecutionReferenceMismatch`. A reply whose
kind cannot answer its request, such as a domain listing under a command's request identity, is
reported the same way at the exchange reader, as `ReplyKindMismatch` naming the request and the
reply's kind, before anything the reply carries is applied. Every request still waiting on that
session is interrupted. A call that cannot recover reports `RequestInterrupted` above that cause,
and a command `UncertainCommand` above both. Hosts read
`FailureKind::Uncertain` and the original execution reference from that outer context; the CLI
reports an unknown outcome with exit status `3` when recovery did not complete.
The client decides retries, session
recovery and uncertainty from those typed contexts and never from text, and a context names its own
operation without repeating its transport status, which the next frame shows. The CLI adds the
operation it ran above the client's report, `failed to connect to the server` or `the request to
the server failed`; its text and JSON failure reports, its JSON inspection errors and its
event-stream notices render the whole chain. It decides its exit status from the outcome's typed
disposition and the report's current context, never from text: a failure is `1`, an outcome that
did not arrive is `3` with the reference or identity that recovers it, and a command the server
cancelled before admitting it is `130`, as [Exit Status](./client-tools-cli.md#exit-status)
describes. At the prompt it prints a failed request's whole chain and keeps the REPL running. A
restoration failure the client reports as a subscription or domain clock event carries the whole
chain as its message, and a typed cause the client decides from: the server's typed refusal of the
subscribe or attach, the session's typed rejection of the request, or a failure of the attempt in
the client. A subscribe refusal that says the relay or its domain no longer exists, or that the
relay announces another schema than the restoration expected, is not reported as a failure at all:
the client ends the subscription with the end reason it establishes, read from the typed refusal and
never from the message. The shared C binding classifies a failure from the current context, a failed
backup download from the `BackupDownloadError` beneath it, and returns the whole chain as the
error's message.

The Java 21 JNI library consumes that same classified host failure. It throws one
`Nervix.ClientException` subclass per `FailureKind`, preserving the complete message, optional
execution reference and typed open refusal. It never reclassifies by message text or treats a
command disposition as a thrown operation error. A JNI library error stays at JNI's foreign
boundary; an already pending Java exception is preserved. Checked native exports contain Rust
unwinds at that boundary. Restoration events expose the shared client's message and retry wait.

The shared Arrow delivery decoder reports `EmitterBatchDecodeError`: an unreadable stream, a
schema mismatch, a missing or extra batch, an unreadable batch, or a row-count mismatch. An Arrow
library error stays typed beneath its decoder context. Both the delivery method and the
retained-bytes decoder return that report directly. The host failure owner projects a received
delivery's report into `Protocol`. A host's local
`Batch::decode` instead projects the same complete report into `InvalidArgument` at its reporting
boundary. Neither path changes the exact schema, single-batch or member-count checks.

Resource archive construction returns its first I/O failure beneath `BuildUploadArchive`.
Reusing an upload identity for another archive returns the typed `UploadFailure::IdentityConflict`
and the version already assigned to that identity. The diagnostic keeps the digest conflict's
context, while native clients and host bindings classify the refusal from its typed outcome.
The conflicting call changes neither the durable outcome nor the version sequence.
Failure and cancellation abandon the partial temporary archive; they perform no destructor
finalization that could replace the cause, panic, or start asynchronous cleanup. If the enclosing
command deadline cancels local construction, the caller receives its typed `RetryDeadline`.
The client opens no upload call until archive finalization and flush have both succeeded.

A Rust client subscribe or unsubscribe runs on a task of its own, so that an attempt its caller
stops waiting for still completes. Its caller classifies that task's report by its current
context, and recovers the session and sends the request again exactly as for any other call; a
failure a new session cannot remedy is returned as that report, with its own classification.

The native Rust session client loads its Hickory resolver before opening a server channel. An
unreadable or invalid resolver configuration is `ClientError::LoadDnsConfiguration` above the
resolver's configuration report; the shared binding classifies it as a connection failure. A
failed lookup within an initial, seed, redirect, or reconnect attempt is
`ClientError::ConnectServer`. Tonic retains `DnsLookupError` in that transport error's cause chain,
so callers can inspect its host and typed failure. The outer session retry deadline can instead
end the wait as `RetryDeadline`. Connection timeouts and TLS name failures remain connection
failures and do not become command dispositions. OTEL gRPC reports a failed lookup or
connection through its existing infrastructure export failure; the emitter host keeps the batch
and its acknowledgement under the declared retry policy. No record rejection is inferred from DNS.

Native endpoint recovery keeps failure states distinct. A lost producer submission resolves to
`ProducerOutcome::OutcomeUnknown(SessionLost)` when its frame was sent but no outcome arrived; the
client never calls that batch not admitted or replays it automatically. A batch that was never sent
waits for the producer's next attachment instead; it resolves to `NotAdmitted(ProducerEnded)`, with
the reason in its message, only when none can follow. After a [fatal client
error](./client-host-bindings.md#fatal-client-errors) none can, and a new batch is refused with
`ProducerError::Fatal`, whose `ClientError::Fatal` beneath it names the work that panicked. A
consumer read crossing a session gap returns `ClientError::ConsumerInterrupted` before any batch
from the replacement attachment. `ClientError::ConsumerReopenRequired` names a changed, stopped or
removed endpoint that needs a fresh application open; `ConsumerSessionUnavailable` means the bounded
reconnect attempt did not establish a session. A delivery from a revoked attachment returns
`DeliveryReferenceExpired` before settlement, while `SettlementUnknown` means a settlement request
may have reached the server but its answer was lost. The application must resolve such an ACK with
its own idempotency policy. None of these errors claims that a downstream effect did or did not
occur.

Before a restarted serving node has proved linearizable catch-up, both native endpoint opens use
the ordinary retryable `EndpointUnavailable` refusal. They do not report a missing or stopped
domain from that node's stale local snapshot as a terminal application error. The node executing
the endpoint follows the same rule after the serving node's checks passed: an endpoint it has not
installed is `EndpointUnavailable`, so a node that restarted after the serving node never turns a
restored producer's open into a terminal missing-domain or removed-endpoint refusal.
A subscribe follows the same rule. Such a node refuses one whose domain or relay it lacks, or whose
restoration expects another schema than the relay it holds announces, as `Unavailable` rather than
as `DomainNotFound`, `RelayNotFound` or `RelayChanged`, the refusals a client ends a restoration
on, so a stale local snapshot never ends a subscription the cluster still serves.

The shared C binding converts a clock-event wait's `error_stack::Report<ClientError>` at its
reporting boundary. It classifies the typed current context as an `NX_ERROR_*` kind and retains
the report's contextual message. A cancelled or expired wait returns `NX_ERROR_CANCELLED` or
`NX_ERROR_DEADLINE` without writing an event handle. Clock accessors return `NX_ERROR_TYPE` when
the event kind or installation state lacks a requested field and leave outputs untouched;
generation, state, and end-reason accessors require a non-null output pointer. The projections of
an `nx_domain_clock` convert the Rust client's `error_stack::Report<DomainClockReadError>` the same
way: a stopped or uninstalled clock is `NX_ERROR_TYPE`, because it holds no logical time to read,
and arithmetic outside the timestamp range is `NX_ERROR_INVALID_ARGUMENT`, because the instant the
host passed is out of range for that clock. An attach refusal is not an error of the call: it
completes with `NX_DISPOSITION_FAILED` and the server's message, and `nx_session_domain_clock`
reports whether the session follows the clock afterwards. The restoration-cause and end-reason
accessors of subscription and clock events follow the same rule: `NX_ERROR_TYPE` for an event of
another kind, with outputs left untouched, and a non-null output pointer required.

### Producers And Consumers

A producer answers with typed values rather than command dispositions. A refused open carries a
`ClientProducerRefusal`, every submitted batch one `ClientSubmissionOutcome`, and an ended producer
one `ClientProducerEndReason`; see [Producers](./client-session-protocol.md#producers). The outcome
classes tell the application which results it can use. `NotAdmitted` guarantees that no row
entered the graph. `Rows` names each admitted row that failed or was interrupted. A failed or
interrupted row can still have effects. `OutcomeUnknown` describes a whole batch whose results
could not be established. An invalid batch names one `ClientBatchDefect` and carries up to 1 KiB
of display text. A row failure carries up to 256 bytes of display text. Both forms omit payload
values. A temporary refusal, `Suspended` or `Busy`, is an ordinary outcome that a producer
resends on its declared backoff, not a failure. A node with no room or data-path permit free to
decode a batch holds the batch until they free; it answers `Busy` only while it stops and its executor
admits no more work. A negative acknowledgement after dispatch gives that row the `Rejected`
result. The notice stream carries the graph node's diagnostic when its error policy publishes one.

A consumer open is either `Opened` or a typed `EmitterOpenRefusal` for the domain, emitter kind,
schema, execution availability or capacity. A settlement is an ordinary typed outcome:
`Confirmed`, `StaleReference`, `WrongConsumer`, `InvalidReason`, or `ConsumerEnded`. It is never
inferred from a timeout or from reading a batch. A bounded application rejection reason is
treated as non-sensitive display text and is offered with each member to the emitter's error arms.
IPC encoding failures and an output row above the declared byte limit follow that
policy, without quoting the row. Owner or forwarder loss revokes the attempt; the delivery remains
volatile, and a client must not interpret a lost ACK reply as successful processing.

The shared C binding converts the producers' and consumers' reports at its reporting boundary as it
converts a clock-event wait's. A refused open is `NX_ERROR_REJECTED`, and `nx_error_open_refusal`
reads its typed refusal. A batch built for another schema, or with too many rows or bytes, a
builder input that does not fill its level or is not UTF-8, and an identity the producer does not
hold are `NX_ERROR_INVALID_ARGUMENT`, and nothing is sent. A stream a host submits is not checked
before it is sent: the producer answers it with its outcome, which a submission reports as a value
rather than a failure, `NX_SUBMISSION_NOT_ADMITTED` with its batch defect for a stream that is not
the canonical one. A closed or ended producer is `NX_ERROR_CLOSED`, and a consumer read past its
close is too. `ConsumerInterrupted` is `NX_ERROR_INTERRUPTED` and `ConsumerReopenRequired` or a
producer that must be opened again is `NX_ERROR_REOPEN_REQUIRED`, read with the handle's reopen
reason; a consumer whose bounded reconnect failed is `NX_ERROR_CONNECT`. A settlement of an
expired reference is `NX_ERROR_REJECTED`, and `SettlementUnknown` is `NX_ERROR_UNCERTAIN`. A
cancelled or expired wait returns `NX_ERROR_CANCELLED` or `NX_ERROR_DEADLINE` without writing its
output. A submission cancelled that way sent nothing, and an outcome wait leaves its submission
with the producer. A read stays with the consumer, which hands its reply to the next read, and a
settlement may still have reached the server.

The [paced simulation drivers](./paced-simulation-drivers.md) classify a refused replacement
producer or consumer as a configuration error and exit with status `2`, retaining the typed
refusal or schema diagnostic. A consumer's refusal ends input planning and interrupts outstanding
outcome, rejection-notice and producer-close waits, including after planning finished: batches
whose output contract cannot be consumed cannot finish that close.
The application retains their ledger entries for an explicit `--replay`; reopening never resends
an unknown submission automatically.

## Backup And Restore

### Backup

A backup's failures are owned where they are decided. The archive format reports an
`ArchiveWriteError` for a record that does not encode, a record above the 64 MiB record limit, a
streamed record whose caller stopped it or whose destination failed, a section path a tar header
cannot name, or bytes that differ from the manifest entry they were written for, and an
`ArchiveReadError` for an archive whose first entry is not the manifest, a
record with a foreign magic, kind, or format version, an invalid record value, a missing,
misplaced, unexpected, or out-of-order section, and a section whose length or digest differs from
the manifest. Each names the section path and the check as typed fields, and none carries section
bytes. The control plane's backup execution reports a `BackupError`: no configuration yet, no
selected or no existing domain, models that are not a valid graph or do not render or parse back to
themselves, a clock mapping that cannot be projected, a resource version that is missing on the
leader or differs from its catalog entry, a record that does not encode, and an archive that could
not be staged. A backup that waits for [staging
room](./backup-and-restore-architecture.md#how-a-backup-takes-room) is refused as
`LargerThanStagingArea`, with the node, the room it needs there and the size of the whole area, or
as `StagingRoomWaitExpired` once its retry validity ended; `StagingRoomRefused` names a node that
could not answer and keeps the request's cause beneath it. A quiesced capture also names its domain
when the mutation lease, pause,
drain, owner capture, or resume fails or times out, or when its coordinator loses the leader tenure
under which it acquired the cut. `CaptureTimeout` carries a typed active phase, its elapsed time,
the elapsed cut time and the ordered durations of completed phases. Lease admission and alteration
guard waits have their own phases; a capture held after the drain names `capture` and retains the
completed `drain` duration. These are measurements of the same cut budget, never fresh timeouts.
An owner request remains a terminal operation: a coordinator waiting for owners names that phase,
and owner-local administrative logs distinguish revision catch-up, cluster-state application,
lifecycle checkpoints, the wait for files that borrowed the capture's promised staging room, storage
capture and staging. No remote progress is inferred from elapsed
time. The command boundary reads a preserved `ConsensusError::LeadershipLost` beneath a capture or
lifecycle context, the cut's explicit `CoordinatorChanged`, or `TenureLostBeforeCapture` from a wait
for staging room, as `OutcomeUnknown(LeadershipLost)`. The execution stays applying under its
original reference,
including when the same leader could not confirm its lease during pause, resume or mutation lease
release. A `CaptureTimeout` remains a definitive refusal even when its last lease-admission cause
was leadership loss; storage failures likewise retain their definitive failure and full chain.
The cut's result is joined with its resume and mutation-lease-release results at their production
boundaries. When both operations fail, a definitive cut failure wins; an uncertain cut yields to
the cleanup failure, including a definitive storage failure. Both reports retain their typed
causes until they are logged together with the execution reference. A later authority-loss report
therefore cannot replace an expired cut's refusal with an unknown outcome.
`DomainAlterError::ResumeAfterAbandonedAlter` keeps the application or drain failure of an already
confirmed pause alongside its failed resume. The phase projection inspects the typed lifecycle
contexts beneath that compound report, so a pause-application or drain expiry keeps its
`CaptureTimeout` measurements. An abandoned cut remains definitive even when the resume's cause
is `ConsensusError::LeadershipLost`; both causes remain in the report.
Every failed attempt logs its execution reference and report before command finalization can hold
its result. A cut that cannot reach a node it needs is refused as
`StateOwnerUnreachable` when the cluster does not report a placement's scheduled primary live, and
as `ExecutorUnreachable` when, before a quiesced cut pauses, it does not report a node that runs the
domain's work live. Each carries the domain, the entity's kind and name and the node as typed
fields, and names no state. A cut whose schedule places an entity whose state it archives on no
node is refused as `StateUnplaced`, which carries the domain and the entity. Owner capture failures are classified at the
interconnect boundary without guest bytes in the failure. A branch lifecycle or Kafka offset
section names its entity when its checkpoint does not decode, its serializer scratch or conversion
cannot be admitted to Data, or its record cannot be written; the failure renders every
context of its report. A selected WASM guest section likewise names its processor when its
checkpoint read, Data admission, or staged write fails or is interrupted; no failure
includes guest bytes. Stored materialized capture refuses
malformed headers, inconsistent group or row counts, oversized identity or column frames,
truncated checkpoints and failed stored chunk digests. These
typed codec/storage failures follow the same domain capture failure path without column bytes.
An owner still applying the selected revision waits for it with no bound of its own, since the cut's
budget bounds the whole capture; a closed applied-state authority, reported as `capture revision
authority is unavailable`, is a domain capture failure. A leadership change during that wait refuses the capture before
state is read. The failed command's message is `backup failed:` followed by the complete
domain-capture context and cause chain, including an interrupted guest or native-metadata capture.
A download the server does not serve is answered with a typed refusal,
`InvalidRequest`, `NotRetained`, `Expired`, `NotOwner` or `ReadFailed`, with the endpoints of the
node that retains the archive, or with a redirect to the leader, and a call without valid
credentials ends with `UNAUTHENTICATED`. A `NotRetained` refusal names why no live node retains the
archive: the backup is still assembling it, assembled none, a download collected it, or the node
the recorded outcome names restarted or left the cluster. The client reports a
`BackupDownloadError` beneath `ClientError::BackupDownload`, which carries the backup's execution
reference: the server's refusal, a transport failure, a stalled or interrupted stream, a missing
leader or a redirect loop, a holder that could not be reached, frames out of order or undecodable,
an archive that differs from the backup's summary, or a local write failure. An undecodable frame,
a request that does not encode and a failed connection to the holder keep their report beneath
`InvalidFrame`, `EncodeRequest` and `HolderUnreachable`, rather than a copy of its error in the
context. Only a transport failure, a stall, an interrupted stream and an unreachable holder are
retried, from the archive's first byte. The C binding classifies a refusal as
`NX_ERROR_REJECTED`, a transport failure as `NX_ERROR_TRANSPORT`, a mismatched or malformed
archive as `NX_ERROR_PROTOCOL`, and a write failure as `NX_ERROR_INVALID_ARGUMENT`, and names the
execution reference so a host can run the backup again. No diagnostic of a backup includes archive
contents, password hashes, or resource bytes.

The native backup command wait is bounded independently of each domain's quiesce budget and the
archive's per-frame stall bound. An exhausted command wait reports `ClientError::UncertainCommand`
with the durable reference. The CLI's JSON `BACKUP_FAILED` report includes
`error.execution_reference` for that uncertainty and for `ClientError::BackupDownload`; its text
report names `--execution-reference` as the recovery option. Reusing that reference preserves the
server's conflict, expiry and retention authority.

The CLI's delivery of a downloaded archive to standard output has failures of its own, which
follow the complete download that released the server's copy. A staged archive that could not be
read, or a write to standard output that failed, is `WRITE_FAILED`: the report keeps the typed
error and its I/O cause, and names the durable reference with the verified archive the CLI kept,
`error.archive` in JSON, as the recovery, because running the backup again cannot download a
collected archive. A staging directory that could not be removed after every byte was delivered is
`CLEANUP_FAILED`, which names the reference and the directory, `error.staging` in JSON. A staging
directory that could not be created is `WRITE_FAILED` before admission, without a reference. So is
a standard output that would discard the archive, checked before anything is staged: the null
device, and a standard output that was closed when the CLI started, which the CLI finds holding the
null device and cannot tell apart from it. A standard output the CLI could not inspect is
`WRITE_FAILED` before admission as well, with its I/O cause.

The web console owns its own typed download and restore failures. A download failure names the
server's refusal, a transport failure, a stalled or interrupted stream, a missing leader or a
redirect loop, frames out of order or undecodable, an archive that differs from the backup's
summary, or an archive the browser could not save; it retries a transport failure, a stall, an
interrupted stream and `ReadFailed` from the first byte, and reports the rest as the reason the
completed backup's archive was not downloaded, never as a failure of the backup. A restore stream
failure names an archive file the browser could not read or that is empty, a transport failure, a
stall, a missing reply, a reply that does not decode or answers another request or reference, or a
restore whose outcome stayed unknown through its repetitions, which the dialog reports naming the
execution reference. A reply that cannot be read or answers another request or execution stops
the restore call with its typed failure and `the outcome of restore '<own>' is unknown`. It never
establishes a refusal or applies another execution's result. Once an attempt has sent the whole
archive without learning the outcome, or the leader has answered that the outcome is unknown, the
restore may have been admitted. If a later archive read, missing console address, stream refusal or
expired execution reference ends it, that failure sits beneath `the console stopped before learning
the outcome of a restore the leader may have admitted`; the dialog reports the outcome as unknown
naming the execution reference. An already uncertain reply failure keeps its own typed context.
For an unrecorded request failure, `RestoreEnd::Unresolved` retains the complete typed
`CommandOutcome` until presentation consumes it through the existing command renderer. It leaves
the earlier outcome unknown and appends `the outcome of restore '<reference>' is unknown` to the
later request's original message.
The terminal prints the original diagnostics, including statement diagnostics, with the same
request-relative source spans as a known failure. Its matching identities do not settle an earlier
possible admission. Initial refusals,
recovered failures and failures carrying a restore step report keep their definitive classification.
The dialog renders a restore stream failure's whole report. A refusal of the stream when no attempt
could have had the restore admitted is shown as `restore refused (<failure>): <message>`, and the
restore's own outcome as the dispatcher renders any command's. A session reply whose
command outcome names another execution reference than its command's is a protocol violation: the
dispatcher reports `protocol violation: the reply to command execution '<own>' names execution
'<other>'` in the terminal, shows nothing of that outcome as the command's, stops reading the
connection, and recovers the command under its own reference on the next one. The console WebSocket
session also stops on a reply that cannot be decoded or reassembled, and on a reply whose kind does
not answer its request, which it reports as `protocol violation: the server answered with a reply
of another kind`. It checks that kind before it applies anything the reply carries, so such a reply
is never shown as a command's failure. Each report gives `protocol violation:` with the cause and
says that pending command outcomes are unknown. The console recovers every waiting command whole,
under its original reference and issue order, after the new connection restores the session. The console WebSocket
transport closes a call whose client broke its framing with the codec's close code, a second
download request with `1008`, an answer that does not fit a frame with `1011`, and every call when
the node stops with `1001`.

The opening of a captured section waits for its stream for as long as the section's owner lives. A
failed transfer ends the backup and is never opened again: the failure names the domain and keeps
the request's cause beneath it. A section whose length or digest differs from its inventory ends the
backup the same way.

Stored branch capture keeps storage and admission failures beneath `BackupStateCaptureError`,
with `Keyspace` or `Window` naming the entity at native conversion. Mapping admission is decided
before a file is mapped and before a group allocates its owned values. Keyspace execution refusal
uses `DeduplicatorArchiveError::Admission` with the executor report beneath it; it does not
classify an unexamined checkpoint as undecodable. A cancelled or refused reader releases its view,
staged files and reservations, and the capture owner discards the incomplete section inventory.

### Restore

A restore's failures are owned where they are decided, in the order the restore meets them. The
restore stream refuses what its frames get wrong with a typed `RestoreUploadFailure`:
`InvalidStream`, `InvalidStatement`, `SizeMismatch`, `DigestMismatch`, `QuotaExceeded`, or
`StagingFailed`, and a call without valid credentials ends with `UNAUTHENTICATED`. `QuotaExceeded`
is decided before a chunk is read: the archive is larger than the leader's whole staging area, or
found no room there before the restore's retry validity ended. The control plane's `RestoreRefusal`
then names an archive the leader could not read, one that holds state to convert and leaves no
staging room beside it (`NoRoomBesideArchive`), an unavailable or
unaddressable retained preparation reservation (`MetadataAdmission`, with the executor's typed
admission failure beneath it), one that does not verify, with the archive format's
`ArchiveReadError` beneath it, a domain whose `models.plexus` does not parse, with the line and the
parser's diagnostic, a statement that creates no model, with its number and line, a restore that
cannot apply to this cluster, and a domain whose models do not form a valid configuration, with the
transaction planner's report beneath it.

`BranchKey` names the archive section, the lifecycle entry or descriptor, the entity and the domain
of an archived branch key that is not a key of the parametrization its restored entity declares, with
`ArchivedBranchKeyError` beneath it: a key that is no typed branch key, with the runtime's
`BranchKeyError` naming the field beneath that, a key that is unparametrized where the entity runs in a
branch or concrete where it runs unparametrized, a key of none of the branches an ingestor's or
reingestor's routes write, or a key that is not a key of the entity's one branch, with
`BranchKeyShapeError` naming the missing, undeclared or mistyped field and `RuntimeValueTypeError`
the declared and found types beneath it. `UndeclaredParametrization` names an entity for which the
restored schedule resolves no parametrization, with `RestoreParametrizationError` beneath it.
Installation repeats both checks before it stages any state and keeps the same chain beneath the
failed step.

Beneath a restore that cannot apply, the decision layer's `RestorePlanError` names the domain, user,
resource, version, or model: a domain archive given to `RESTORE CLUSTER`, a domain the archive does
not hold or the cluster already has, an archived user the cluster has under `ON EXISTING USER FAIL`,
a resource the domain does not declare, a version outside its declared sequence, completed without
checksums, or without its bytes, bytes that do not match the version's root checksum, and a model
that binds a version other than a restored one by number. Each of these is reported as `restore
refused:` and its reason, and changes nothing.

Materialized archive descriptors and identities reject invalid counts, names, typed branch fields,
watermark order and supported record headers before runtime installation. `RestorePlanError::MissingClock`
refuses a paced `RESUME` without its committed mapping. `RestoreRefusal::MaterializedState` names
the domain and relay when preflight conversion fails; `MaterializedRestoreError` distinguishes
invalid section lengths, identities, a record identity whose branch key is not a key of the
relay's parametrization (`BranchKey`, naming the section and the identity), Arrow schema or row counts,
metadata limits, admission, cancellation, framing and staging. A preflight admission refusal records no restore progress and
can be presented again; it is reported as preparation refusal without judging the archive invalid.
Native `MaterializedSnapshotError` checks framing, metadata bounds, unique keys,
counts, exact schemas and complete container consumption. Diagnostics carry typed causes and
entity identities, without payload columns or branch field values. Replica installation refuses
a revision older than its currently installed materialized revision.

Generator source-read failures retain `MaterializedReadError::RemoteSnapshot` above the typed
snapshot-exchange cause and the interconnect's `RequestError` when describing or opening the
transfer fails. Each layer changes the report's context without flattening the transport cause
into a printable attachment. The generator event renders the complete report chain with its domain,
generator and source relay, without logging row columns or branch values. A failed read discards
its retained remote generation and skips that occurrence; it cannot emit a cached success while
the selected owner's description or transfer failed.

Once admitted, a step that fails ends the restore as `restore failed at step '<step>':` and its
reason, with the restore's report: the consensus command that records a step refuses it with a
`RestoreStepConflict` naming the step and the domain, user, resource, or version, and a resource
import, domain model batch, or state installation renders its own failure's complete chain into
the step's reason. Both a checkpoint handled by the coordinator and one installed through an
interconnect request retain that chain, including runtime-state and staging-quota failures.
The steps before it stay applied, and the message says so. An admitted restore
that cannot reach its first step not recorded, because its leader no longer holds the archive or
the restore no longer plans against the cluster, ends as `restore failed:` and its reason, and the
steps it recorded stay applied. `RestoreStateInstallationError` distinguishes an
incomplete installation that blocks starting a domain from authority that no longer permits
mutation. The runtime store reports a stale or competing published generation as
`RuntimePersistenceError::RestoreGeneration`.

Native conversion keeps its codec failure beneath `SnapshotStagingError::Encode` and the restore
step. A cancelled conversion, and one that writes more than the room it took (`BeyondClaim`),
discard what they wrote, and keep their memory and their staging room until the job actually exits.
`Unrepeatable` refuses a checkpoint written [in
pieces](./backup-and-restore-architecture.md#checkpoints-in-pieces) whose later run wrote other
bytes than its first. `NativeEncoding` identifies the native
state kind and retains the serializer's typed cause. Staging `Create`, `Write` and `Read` also
retain the underlying I/O cause beneath a semantic context. `Window` reports the requested position
and length and the artifact's exact length without overflowing a diagnostic sum or exposing
checkpoint contents. `InvalidCheckpointChunks` covers a missing, misordered, truncated or
digest-mismatched current chunk set or a conflicting publication inventory. It also refuses an
uploaded chunk that does not continue its checkpoint and an upload that ends short of its declared
length or with another digest. `RestoredUploadNotInProgress` refuses a step of an upload that has
ended on the node. `RestoreRead`,
`Cancelled`, `Synchronize` and storage admission preserve their owning failure boundary.
`CheckpointPlacementTooLarge` rejects an encoding beyond the bounded storage key allowance.
`InvalidStorageFormat` requires recreation of the node state directory when the required current
format marker is missing or invalid. The unit-keyed checkpoint format uses a distinct marker, so
state written under an earlier key shape fails at open rather than disappearing from a read.

Inferencer checkpoint failures retain `SnapshotError` beneath
`RuntimePersistenceError::InferencerSnapshot`. An unrecognized signature, invalid tensor layout or
undecodable frame asks for the stored state to be recreated. Frame and declared-state bounds report
the required bytes and the configured snapshot section limit; `CREATE INFERENCER` names the refused
inferencer. Archive lengths are checked before owned tensor allocation. Executor admission and
cancellation remain their own typed storage outcomes rather than a judgment that tensor data is
invalid. Checkpoint diagnostics never include tensor values.

A failure to open the rows a reorderer branch saved retains `ReordererSnapshotError` beneath
`RuntimePersistenceError::ReordererSnapshot`. `Encode` and `Decode` name the section that failed:
the header, the route table, the held rows or their order. `Invalid` carries the
`ReordererSnapshotIssue` the copy has, such as containers of another branch lifetime, rows that are
not in the order they arrived, or routes that hold more rows than the branch. `Admission` and
`Execution` stay outcomes of the memory class and of the executor, never a judgment of the copy. The
branch's restore reports it beneath `ProcessorTemplateError::HeldRowsRestore`, which names the
processor and the branch's fingerprint, and the unit makes no further attempt on this node, as for
every restore failure that nothing on the node announces the end of ([Restoring Processor
Branches](shutdown.md#restoring-processor-branches)). No diagnostic includes a held value or an
order key.

`RestoreStagingQuota` carries the node's unpublished checkpoint limit, current usage and incoming
checkpoint footprint, and is decided before a chunk of the checkpoint is taken; `RestoreStagingSize`
rejects an unrepresentable accounting sum. A quota
failure remains a storage failure beneath the admitted restore step and leaves its activation gate
closed.

Node-local maintenance logs an admission or cancellation failure and retries on its next sweep
without changing the command outcome or gate; a read, write or sync its database fails is a
[local database failure](#local-database-failures) that stops the node. Metrics are updated only for a completed sweep, so a
partial cancelled deletion cannot claim a completed reclamation count. Maintenance treats an absent
or inline selected header, or another selected checkpoint revision, as ordinary chunk
unreachability. Malformed chunk coordinates or bounded checkpoint headers keep their typed storage
errors. Bounded deletion may already have committed earlier batches before cancellation or a later
error; restart or the next successful sweep resumes from remaining keys. Completed reclamation
counts include unreachable active chunks as well as unpublished staging.

Staging or publication failure leaves the durable start gate in place, including a failure after the
complete generation's pointer became durable but before runtime handles were cleared. Exact
publication retry completes durability and bounded cleanup under the same authority and inventory.
`START` reports a blocked start as `DomainStartError::RestoreInstallation`, naming the domain and
restore execution before it places the domain's units, and consensus refuses the start itself with
`ConsensusConflict::RestoreInstallation`. The client receives a definitive failure.

No restore diagnostic includes password hashes or resource bytes. When a state section's entity is
absent from the restored schedule or its schema fingerprint differs, installation skips that section
and the successful command carries an unlocated warning diagnostic. The same applies to a state
record whose header names another state kind than the manifest declares, or whose version is
unsupported; an unknown record kind in the manifest refuses the archive. The CLI includes those
warnings in text and JSON reports.

The client reports an archive it cannot read as `ClientError::ReadRestoreArchive` with the path and
the I/O error kind, above the I/O error when the client read the file itself, an empty file as
`ClientError::EmptyRestoreArchive`, and a failed call as `ClientError::Restore` with its status.
A verified restore reply that fails semantic decoding retains `ClientError::InvalidRestoreReply`
above the wire decoder's typed report; a reply naming another transport request retains
`ClientError::UnexpectedReply { request: Restore }`. Both are beneath
`ClientError::UncertainCommand` with the restore's own execution reference, because the invalid
reply cannot establish whether the node applied the restore. The client ends that attempt's exact
session and interrupts its pending requests; a replacement session remains usable. The shared host
reports `FailureKind::Uncertain`, the C binding reports `NX_ERROR_UNCERTAIN`, and the CLI exits with
status `3` and the original execution reference. Other errors that may hide an admitted restore
likewise retain their cause beneath `UncertainCommand`. A pre-admission unreadable or empty archive
is `NX_ERROR_INVALID_ARGUMENT`; a valid stream refusal is a definitive failed outcome if no earlier
attempt could have been admitted.

A structurally rejected native restore reply retains the complete frame-verification report
through tonic's standard-error source, where its typed rejection can be inspected. Tonic's own
receive-size failure happens before frame verification and retains its status instead. The
restore receive phase distinguishes either from a server refusal received before the response;
no classification reads a status message. After ending only the session selected for that stream,
the client reports `UncertainCommand` under the original execution reference above
`InvalidRestoreReply` and the receive failure. The shared binding exposes `NX_ERROR_UNCERTAIN`
with that reference, and the CLI reports status 3. A replacement session and definitive local,
authentication and declared stream refusals retain their meanings before an earlier attempt left
the execution uncertain.

The Rust client carries restore uncertainty across attempts. A later archive-open/read failure
retains `ReadRestoreArchive` beneath `UncertainCommand`, rather than reporting the restore as
refused locally. `RestoreStreamRefused` retains the later declared stream refusal, and
`LastUnresolvedAnswer` the typed expired reference or unrecorded refusal, beneath that uncertainty.
These outcomes preserve the original execution reference,
`NX_ERROR_UNCERTAIN`, and CLI status 3 after an earlier complete upload or `OutcomeUnknown`.

## Sensitive Data And Observability

Error variants and public diagnostics identify operation, field, entity, and placement rather than
carry sensitive payload values. Error-route metadata and hot-path logs must not reveal sensitive
input, credentials, key paths, or certificate contents. A route that deliberately copies an input
field into its ordinary output still obeys the normal explicit sensitivity rule. Operators can
correlate a stable error reference with a code and affected fields without seeing the secret.

### What A Diagnostic May Name

A report's contexts reach sessions as failed commands and server notices, logs as they are, and
other nodes as reasons, so every context is written as public text. Each owner applies the rule at
the point where a value could otherwise enter a diagnostic:

| Where a value could enter | What the diagnostic carries |
| --- | --- |
| A payload a codec rejects | The codec, the field when one is known, and the reason; never the rejected value |
| An expression that fails for a row | The typed row error with its code and expression span, and in a message error the affected field paths |
| A batch container that cannot be produced | The typed reason alone; the evaluation failure beneath it can quote the payload and is not rendered |
| A row a database refuses | The SQLSTATE, code or named rejection; response text that could quote a bound value is discarded |
| An HTTP request that fails or is refused | The status or the cause of the connection; never the target, a header value, a credential or a body |
| A broker address or a driver's connection error | The host and the cause of the connection failure; never the credentials of the address or a record |
| A TLS file | The file, what it is used for, and the filesystem's reason or the [kind of its damage](#tls-files); never what it holds, nor the PEM parser's error, which repeats it |
| A WASM guest's saved state and a checkpoint transfer | The revision, the lengths and the digest; never guest bytes |
| A backup or a restore | The section path, the entity and the check that failed; never archive contents, password hashes, resource bytes, payload columns or branch field values |
| Credentials that do not authenticate a call | The refusal alone, in the call's status |
| A client batch's defect or a row failure | Display text bounded to 1 KiB for a batch defect and 256 bytes for a row failure, without payload values |
| A failure another node executed | That node's operator description, as opaque text beside an already typed class and subject |
| A branch | The fingerprint of its key, as the next section describes |

A structured message error is the same rule for a route: its message is non-sensitive, and the
handler reads the failed input, its state snapshot and its partial output as typed fields under the
ordinary sensitivity rules, never as text in the error.

### Naming A Branch

A branch schema may declare key fields `SENSITIVE`, so nothing that names a branch in
text renders its key's field values. Errors, runtime events, negative acknowledgement reasons and
logs name the execution a failure belongs to as `branch <fingerprint>` or `unparametrized`; a log
record carries the same text in its `scope` field. One type renders that text, and a branch key has
no display form of its own, so a context that names a branch cannot print its key. The fingerprint
is the lowercase hexadecimal digest of the branch's canonical key text, the identity `DESCRIBE WASM
PROCESSOR` checkpoint lines and `DESCRIBE BACKUP` print and transaction-impact reports carry for
the same branch, so an operator matches a failure to those reports by that text. The per-branch
statistics the execution graph carries to sessions name each branch by the same fingerprint, and
per-branch metric series are keyed by it. Session subscriptions and materialized-state inspection
mask sensitive key fields while exposing the key's non-sensitive field values.

The fingerprint is a plain digest of the key text, computed without a secret. It hides a key only
as far as the key's values are hard to guess: someone who can guess a sensitive key value can
compute its fingerprint and confirm the guess against a diagnostic. The rule also governs only text
that names a branch in a failure, an event, a log or a statistic. A statement or an emitter that an
operator directs at branch data follows its own contract: `SHOW RELAY <relay> MATERIALIZED STATE`
prints each entry's key and payload with their declared sensitive fields masked on both local and
remote reads ([Relay](./relay.md)), and an SQS emitter's `FROM BRANCH` group
is the record's branch key ([Emitters](./emitters.md)).

### TLS Files

A private key in a damaged file is still a secret. A failure therefore names the file, what it is
used for and the kind of its damage, and says nothing the file holds. A client's private key that
lost its line breaks, so that the whole key stands on one line, is reported as

```text
TLS private key '/etc/nervix/client-key.pem' has a PEM section without an end
```

`nervix-tls` owns the kinds of damage, `PemDamage`. The connector contract and the storage keys'
Vault authority report them, and nothing beside them:

| `PemDamage` | What is wrong with the file |
| --- | --- |
| `SectionWithoutEnd` | A section starts and never ends, as when the line breaks are gone |
| `MalformedSectionStart` | A line that starts a section is no section start, such as one that lost its last dash |
| `InvalidBase64` | A section holds something that is not base64 |
| `SectionTooLarge` | A section is longer than the parser accepts |
| `NoCertificate`, `NoPrivateKey` | The file holds no certificate or no private key, and what reads it needs one |
| `Unclassified` | The parser refused the text for a reason this list does not name |

The PEM parser's own error ends where the damage is classified. It repeats what the parser read, the
label of a section without an end and the whole line of a malformed start, and a key on one line is
all of either. It never becomes a cause, an attachment, printable or not, or text of a report.

The contract reads the files a client names through `TlsFile`, which knows a file's path and use and
has no printable form:

- A file the node cannot read is `ClientConfigError::ReadTlsFile`, above the filesystem's
  `io::Error`. A caller tells a missing file from one the node may not read by that error's kind,
  and nothing copies the error into text beside it.
- A file the node read and cannot use is `ClientConfigError::DamagedTlsFile`, which carries the
  `PemDamage` and has no cause. A client's certificate and its key are parsed one after the other,
  so the failure names the one that is damaged.

`ClientConfigError::unusable_tls_file` is what an operator is shown for either: the file with the
filesystem's reason, or the file with its damage. The ingestor host and the emitter host read it for
the status they show, and a pooled Redis client and a ClickHouse emitter attach it.

A driver that parses the files itself puts the parser's error into its own, and may name no file.

- Where the driver takes the content of a file, as the MQTT driver, Tonic, Smithy and Lapin's client
  identity do, the connector parses it first, and a damaged file never reaches the driver. A CA file
  Lapin refuses is parsed after the refusal, because Lapin takes files the parser does not.
- Where the driver takes only the path, as the NATS, Postgres and MySQL drivers do and the MongoDB
  driver does for the client's identity, the connector recognizes the driver's failures that can
  repeat what a file holds, by their type and, where the driver has only text, by how that text
  starts. It drops such a failure with everything it carries and reports what the contract's
  `DriverTlsFiles` finds in the files on the node's bounded executor. Every other failure keeps the
  driver's error.

The files are looked at only once the driver refused them. A client whose files are usable pays
nothing for it, and no file its driver takes is refused. When nothing is wrong with them any more,
or only by the driver's own rules, the failure is `ClientConfigError::RefusedTlsFiles`: it says that
the driver refused the files and that its reason is withheld.

A NATS client without a CA file trusts its host's trust store, which its driver takes only when it
can read all of it. `ClientConfigError::ReadHostTrust` names each part that could not be read, and a
damaged file of the store by its damage alone, because the store's reader does not say which file it
was. The shared TLS owner logs the same description of a store it reads in part.

A driver can also log the parser's error. [The Node's Log](#the-nodes-log) withholds those events.

### Log Levels

Per-message and per-batch detail belongs at `debug` or `trace`; `info` is for lifecycle,
administration, topology, and unusual transitions. A failure the caller recovered from and is the
only witness of is recorded at `debug`. [Metrics And Observability](./metrics-and-observability.md)
defines the available metrics and their aggregation.

### The Node's Log

A node writes its log to standard output through one subscriber, which also receives what its
dependencies log through the `log` crate. Its trace filter is the operator's `RUST_LOG` when the
variable is set and parses, and otherwise the node's default: `info` for every target, with
OpenRaft's heartbeat worker and replication targets at `error`. Beneath whichever filter is in
force, the subscriber drops every dependency event that carries a record's payload at `info` or
above, and at any level the events in which a connector's driver repeats what a client's TLS file
holds. No directive brings such an event back, a span-scoped or field-qualified one included, and
every other event stays with the filter. The rule takes no decision away from the filter: the
subscriber's maximum level stays the filter's, and an event the filter refuses costs what it would
without the rule. The scenario run's subscriber, which writes
`tests/logs/scenarios.log`, applies the same rule to its own default.

The subscriber's maximum level is also the level up to which the `log` crate hands it every record a
dependency writes, to be judged one record at a time. Cranelift writes `trace` records throughout
every WASM module and every Roto UDF it compiles, so a filter that selects `trace` for any target
makes each such compile several times as long: about six times for the 1.77 MB guest of the scenario
suite. A node compiles the module of a WASM processor it installs before it reports the revision
prepared, so under such a filter a large module can outlast the budget a revision has to become
prepared and ready. The scenario run's default therefore selects nothing above `debug`, and the
consensus vote boundaries and receiver contexts it collects are recorded at `debug`.

The node drops Lapin's report of a message its broker returned. Lapin logs every
returned message at `warn` under the target `lapin::returned_messages`, with the whole message, its
body and properties included. The node drops that target's `info`, `warn` and `error` events; its
`debug` and `trace` events carry no message and stay with the filter. What the log carries about a
return is the RabbitMQ emitter's own report of it, which names the broker's reply code and text and
never the record.

The MQTT driver also logs its complete outbound request at `warn` when the broker does not support
retained publications. The node suppresses that specific warning under `rumqttc::eventloop` while
retaining the target's connection warnings. The filter recognizes the warning's fixed message
prefix without formatting the request that follows it; operator directives cannot re-enable it.
The emitter reports the typed refusal through its record outcome. MQTT field-length and NUL
refusals name the field and its bound without carrying the field's content; a response-topic
refusal retains the vocabulary's typed cause.

Two drivers log the PEM parser's error, which repeats what a damaged [TLS file](#tls-files) holds,
at `debug`. The NATS driver logs every failed attempt to connect under `async_nats::connector`, and
SQLx logs a failed attempt to keep a Postgres pool at its minimum under `sqlx_core::pool::inner`.
The node suppresses the events whose error starts as a refusal of a TLS file does and retains every
other event of both targets. As with the MQTT driver's warning, the comparison ends with that fixed
start, so what follows it is never formatted. The connector reports the file and its damage.

A change that makes another payload-bearing dependency event reachable, through a
dependency upgrade or a driver option a connector starts to use, adds it to the dropped events in
the same change, and so does one that makes a driver log what a TLS file holds at any level. Several
drivers log messages, requests or frames at `debug` and `trace`; an operator who selects those
levels for a driver's target chooses to see them.

## Recovery, Panics, And Enforcement

### Recovery Classes

Some outcomes are intentionally not propagated. `discarded` records why an already handled or
irrelevant result owes no further action. `reported` is used when the recovering call is the only
witness; it logs the failed operation at `debug`. A channel send with no receiver means shutdown
when the receiver stopped with its node, domain, or task (`means_shutdown`), or withdrawal when a
requester, session, or observer left (`means_peer_left`). If the receiver was guaranteed to remain,
its absence is a broken invariant. A watch value needed by later subscribers uses `send_replace`
so loss of current subscribers cannot leave stale state. [Shutdown And Recovery](./shutdown.md)
owns where these outcomes occur during stop and drain.

Closing the runtime's checkpoint announcement task owner after drain cancels pending dispatches
and retry waits, then joins them before withdrawing their routes. This cancellation is an ordinary
terminal task ending; replica synchronization supplies any missed checkpoint availability hint.

### Panic Classes And Guarded Dependencies

Application-revision probe batches run on tasks owned by their completion barriers. Transport
failures leave the affected incarnation pending. A probe task's panic ends the process like any other
([Panics End The Process](#panics-end-the-process)). The barrier owns the task's only abort handle,
and ending the barrier cancels that task without reporting intentional cancellation as a command
failure.

Broken internal guarantees take the explicit panic classes `assured` for a construction or platform
guarantee, `verified` for a condition checked on the current path, and `todo` for a deliberately
unimplemented path. An actually reachable failure instead becomes a typed error or a valid state
in the type. A dependency that panics on input a caller can supply is such a failure too: its owner
refuses that input with a typed error before the dependency reads it, and that guarded read is the
only way the rest of Nervix reaches the dependency. The vocabulary's duration parser,
`parse_duration_text`, refuses text whose spans would overflow `humantime`'s duration arithmetic
with `DurationTextError::TooLong`, and every reader of duration text uses it: Plexus literals, Model
settings, window aggregate arguments, node command-line options and their environment variables,
benchmark settings and test harnesses. Clippy rejects a direct call to `humantime::parse_duration`
and any use of `humantime::Duration`, whose text conversion reads through the same parser. Arrow's
IPC stream reader trusts what a stream declares: it panics on a field type or a type parameter it
does not implement, on a list without its child, on a buffer that reaches past its message body,
on a validity bitmap shorter than the nulls it is declared to hold, on an offsets buffer that ends
inside an offset, on variadic buffer counts no field takes and on a fixed-size list too long to
count, and it allocates a message's metadata and body from their declared lengths before reading
them. Every reader of an Arrow IPC stream from outside the node, a relay body, a snapshot section,
a producer's batch or a WASM guest's generated pool, therefore first scans the stream: the
continuation markers and lengths inside the stream, the schema message first with only the field
types Nervix carries, uncompressed record batches that declare exactly the field nodes and buffers
that schema's fields take with every buffer inside its message body, and the end-of-stream marker
ending the stream, where a generated pool may instead end after its last message, as the Arrow
format allows. The scan alone opens Arrow's reader over such a stream. A stream it refuses fails
before the reader sees it: as misframed or undecodable for a relay body or a snapshot section; as
malformed, of another schema or of invalid data for a producer's batch; and as unreadable, or as
declaring a field Nervix does not carry, for a generated pool. Two readers of Arrow IPC stay
outside the scan because neither reads a stream from outside the node: the Iceberg emitter reads back
the staged files the node itself wrote, and the Rust client reads the deliveries a node wrote. A
panic in either reader is a panic like any other: it ends the node, or poisons the client's
session.
`DurationTextError` describes only the reason, `humantime`'s own for malformed text or
`it is longer than a duration can be`, so each owner keeps its diagnostic around it: the setting,
the text it could not read, then that reason. An owner with a typed error of its own, such as the
command line, an ingestor's start, the activation, entrypoint, runtime and emitter plans, and the
benchmark settings, also keeps the `DurationTextError` beneath it. The benchmark settings name the
parameter and the value it could not use in
`SettingsError::InvalidParameter`, with the parser's own error, a `ByteSizeError`, or a
`ParameterValueError` beneath it: a value that is not a scalar or not a string, one beyond the
template integer range, or a flush interval that would need a run longer than any benchmark can
measure. A node given such a value on its command line or in an environment variable names the
option and the reason and exits with status 2 before it starts. A dropped result with no stated
recovery class does not establish that it was handled.

### Panics End The Process

A panic is a defect in Nervix's own code, and the code that panicked may have left shared or saved
state half changed. Wherever it starts, it ends the process: on the main thread, in an async task
whether or not anything awaits it, in a CPU job behind a semaphore, in a job on the blocking
threads, in a native callback, and in a thread a library starts, from the process's first step
until it exits. No panic becomes a job failure, a row error, a retry, a refusal or a successful
exit.

Each Nervix executable installs its own panic endpoint as one of its first steps:
`nervix-server`, `nervix-cli`, `nervix-plexus-format`, `nervix-deadlock-report` and the paced
simulation each call `nervix_primitives::panic_endpoint::install`; an executable whose `main` has no
typed error to carry a failure to install it calls `install_or_exit`, which writes the failure and
exits with the status the executable names. The endpoint is the process's
panic hook. It runs on the panicking thread before anything unwinds, and:

1. claims the process's one report, so a second panic, on another thread or inside the report,
   waits for the exit instead of reporting again;
2. wakes the watchdog thread it started when it was installed;
3. writes one record to standard error, with no allocation, lock or log call:
   `fatal failure requires immediate process exit: cause=native panic thread=<name>
   location=<file>:<line>:<column> message=<"fixed text" | withheld> status=1`;
4. exits with status 1 without running exit handlers.

The record shows a message only when the source fixed it, as `panic!("text")` does. A message
formatted at run time can carry a value, so it is withheld, and the location names the code that
panicked. If the write blocks, as it does on a full log pipe, the watchdog exits with status 1
after 25 ms. A node saves nothing and hands nothing over after a panic: its supervisor restarts it
from what its stores hold, as after any fatal stop ([Shutdown And Recovery](./shutdown.md)).

A library never installs an endpoint for the process that loads it. The client libraries run in a
customer's process, so a panic in the Nervix client poisons its session instead: the call fails
with the fatal client error, and so does every call waiting on that session and every later one,
while another session keeps working ([Client Host Bindings](./client-host-bindings.md#fatal-client-errors)).

A guest's trap is not a panic. The sandbox reports it as a typed outcome, and it stays the guest
failure its processor's arms handle. A panic in the host while it runs guest code, such as in a
native function a Roto UDF calls, ends the process.

Only a function that declares `nervix::panic_boundary(<kind>, reason = "...")` on itself observes a
panic, and only through the operations its kind allows. A module, impl, type or enclosing
function declares nothing for the code inside it.

| Kind | Owner | What it may do |
| --- | --- | --- |
| `process` | `nervix_primitives::panic_endpoint::install`, and the web console's `main`, whose WebAssembly instance traps and ends after its browser hook reports the panic | Set the process's panic hook |
| `client` | Each client binding's entry and the client host's call on a session | Catch a panic and raise the fatal client error |
| `guest` | The WASM guest SDK's export wrapper | Catch the guest's own panic and latch its error state |
| `join` | The task join of `nervix_primitives::task` | Re-raise in the awaiting task a panic the runtime caught |

A task's join never returns a panic as a value. It re-raises the panic in the task that awaits it,
which a process with an endpoint never reaches, and its only error is the task's cancellation.

The compiler diagnostic `nervix::caught_panic` refuses every other use of `catch_unwind`,
`resume_unwind`, `set_hook`, `take_hook` and `update_hook`, the `catch_unwind` adapters of
`futures-util`, a task join error's panic accessors, JNI's `ErrorPolicy::on_panic` and Magnus's
`Error::from_panic`. It resolves aliases, qualified paths and function values, and names the
operation and, inside a boundary of another kind, that kind. `just validate-panic-boundaries`
applies the same rule to source text, so code behind an inactive `cfg` and the bodies of
`macro_rules!` are checked too. Tests, harnesses and repository tooling are outside both rules: a
scenario runner still catches a panic to tear down its containers and re-raises it. A test whose
evidence is a dying program runs a real process.

### Benchmark Tooling

The rest of the benchmark tooling returns reports too. Catalog discovery and loading name the
benchmark, the implementation and the file, and a template that does not compile or render keeps
the template engine's diagnostic beneath it once. A metrics report names the line, metric, series
or quantile it could not use, with the reason as a typed cause, such as a sample value that is not
a number or a histogram whose buckets decrease. A comparison names the run directory and the
artifact it could not load, an A/B summary the arm whose artifact failed, and topic provisioning
the topic and the partition count it waited for. The benchmark command adds the benchmark and
implementation it was running above those reports and above the client's own report of a
connection or statement, and prints the whole report when it exits with status 1; `run-all`
records each failed implementation with its chain.

### The Reported-Error Guard

`just validate-typed-errors`, run by `just validate`, rejects textual
`Result<_, String>` in product code without a baseline. It remains a separate source rule,
including inactive source. The compiler architecture gate, run by `just ratchet`, owns six
resolved Rust diagnostics:

| Diagnostic | Contract it checks |
| --- | --- |
| `nervix::bare_error_signature` | A canonical `Result` carrying a Nervix-owned standard error returns a contextual `Report`, directly or inside resolved `Future::Output` and `Stream::Item`. |
| `nervix::discarded_outcome` | A `let` wildcard, unused statement or resolved `drop` consuming a `Result`, report, owning collection or transparent wrapper states its handling or recovery class. |
| `nervix::bare_panic` | A resolved inherent `Option` or `Result` `unwrap`/`expect` uses `meticulous` to state its guarantee. |
| `nervix::replaced_error` | A resolved failure replacement retains its informative cause or declares an exact ordinary-outcome boundary. |
| `nervix::partial_report_field` | A tracing field that records an `error_stack::Report`, directly or through a borrow, box or shared owner, renders its whole context chain instead of the report's plain `Display`. |
| `nervix::caught_panic` | A resolved panic catch, rethrow, hook, task join error's panic accessor or binding panic adapter, called or taken as a function value, sits in a function declaring the `nervix::panic_boundary` kind that may use it ([Panics End The Process](#panics-end-the-process)). |

The same driver emits the source-owned layer, Model, language, awaited cluster, identity and
installation-state diagnostics described in
[Data-Plane Concurrency](./data-plane-concurrency.md#resolved-architecture-boundaries). They reject
compiler-visible architectural contract violations and share the exact-operation expectation
checks. They do not classify a product operation's error or replace its contextual report.

Aliases, renamed imports, borrowed failure definitions, associated types, generic substitutions,
inferred closures and boxed future/stream contracts use compiler types and trait obligations.
A same-named method on an
ordinary type carries that type's own contract. A plain value, borrow or optional ordinary value
is not a dropped failure. Matching an outcome, propagation and the resolved recovery traits are
explicit handling.

Resource state and guards can retain already observed reports while owning a separate lifetime.
Releasing such a handle is ordinary lifetime management. The discard check follows transparent
outcome storage and complete standard-error report carriers; it does not recursively treat every
field of an arbitrary resource owner as a new operation outcome.

An error's owner classifies a pure conversion refusal, cancellation signal, semantic row or
record outcome, fixed wire response, or modeled external-library error at its exact type:

```rust,ignore
#[cfg_attr(nervix_lint, nervix::error_boundary(
    outcome, reason = "this conversion returns a pure range validation refusal"
))]
```

The `library` kind names the external contract a modeled primitive preserves. A classification
may also name one exact return contract, including a trait method; it never inherits from a
module, package or enclosing callable. Both kinds require a meaningful reason. Malformed,
duplicate and misplaced classifications fail. Source metadata crosses crate boundaries.
A type's `Error` suffix establishes no classification. A `library` declaration preserves a
foreign signature; it does not classify its informative failures as ordinary outcomes.

The replacement check shares the audit's resolved `Result` operations and unused-failure
analysis. It covers `map_err`, error-producing `unwrap_or_else` and `or_else`, and `Err(_)`
or `let Ok(..) else` branches that construct another error or report. An enclosing function's
classification never classifies a call inside it. Exact producer contracts follow immutable
bindings, awaited calls and canonical `Result` adapters that leave the error unchanged. A success
mapping preserves that producer; `and_then` or `map_err` may introduce a different failure and
does not inherit it. Source metadata preserves declarations across crates. Probe-only
`is_ok`, `is_err`, `ok` and default queries remain audit candidates for review: some are validity
checks and others must propagate or report the operation failure.

An immutable local closure binding, including a borrowed closure, is resolved to the same callback
body as an inline closure. Renaming the callback does not hide an ignored informative failure.

The finite foreign definitions recognized as outcomes are integer range refusals, closed-channel
send errors, permit and empty-queue refusals, and `core::fmt::Error`. Resolved atomic
comparisons return the observed value, slice searches return an insertion point, and Arrow schema
field lookups report an absent field.
Their other methods and similarly named application types receive no exemption. Semantic row,
wire and ABI outcomes are projected only at their declared boundary; they do not carry reports.
Paired compiler controls cover preserved foreign and nested causes, aliases, closures, macros,
metadata, same-named unrelated types and exact-operation expectations.

Foreign hooks that require `std::error::Error` receive a carrier owning the complete report.
The consensus storage and MQTT socket carriers render that report's whole chain even for ordinary
`Display`, so a later report that formats the carrier as a context still shows its inner causes.
The compiler checks that every carrier variant retains a report, including through boxed or
shared ownership. Optional reports do not establish that guarantee. `DnsLookupReport` retains
the lookup report at the Hyper boundary; the node trace connector retains its connection report
through Tonic. The consensus append stream, control-operation responses and handoff responses
keep their fixed semantic wire outcomes; local operation failures acquire context before their
wire projection. VM row reasons and connector record rejections retain their semantic channels.

Node database opening and runtime key reads preserve their storage cause beneath the owning
failure. The paced simulation's ledger, effect store and run return reports, retain decoding and
client causes, and classify exit status from typed contexts. Its terminal reporting prints the
context chain. A newer consumer refusal or node observation may explicitly discard the report it
supersedes.

These diagnostics use normal Rust lint levels and one-operation reason-bearing expectations.
The required gate rejects unresolved warnings, broad suppression and unfulfilled or widened
expectations. No numeric allowance approves a failure site. Fixtures exercise real compiler
resolution; current API doctests pair supported calls with `compile_fail` examples. For a new
fallible site, a reviewer identifies the deciding layer, ordinary outcome or failure class,
actionable fields, context across boundaries and the public diagnostic or recovery that ends the
path. That classification preserves branch and sensitivity rules.

The tracing field check resolves the `display` constructor that the `%` sigil names and the type
of the value it records. A shorthand field, `%error` or `%self.error`, is named at the tokens it
was written with, and a value an authored macro receives or owns is named where it was written. A
debug field, a field that records a report's current context, and a value that only shares the
report's name are not reports rendered by their plain `Display`.

A recovered operation with no other witness uses `nervix_recovery::Reported::reported` at the
decision that continues without its result. That record renders the complete context chain at
`debug`. A success flag used beside the result that the caller still receives loses no failure;
a validity probe states why absence or refusal itself is the answer.

The backup dialog's browser adapter exposes capability outcomes: `Browser::open` answers whether
the browser supplied a socket, and `SocketFailed` means a send could not use that capability.
Their exact contracts declare these refusals; neither declaration classifies JavaScript values
or WebSocket failures throughout the console.

Resource upload form construction renders the browser's exception in its terminal UI message,
the boundary that owns the string shown to the user.

An archive reader or a worker that stops before the protocol projects its fixed upload, restore
or download refusal keeps a diagnostic witness: read and feeder failures are reported before the
stream ends, and the backup-file worker's join error stays inside the I/O carrier. Completion
probes report request failures before retaining their pending state. Formatter UTF-8 failures
render the decoding cause at stderr, and throttled initial-user warnings render their whole chain.

### Tooling And Diagnostic Runs

The compiler architecture gate owns typed tooling failures for invalid source contracts,
conflicting findings and incomplete compiler passes. `ContractProblem` retains the specific
argument, kind or missing contract coordinate inside an `error-stack` report until the Rust
diagnostic boundary formats it. Reports preserve source location, resolved receiver/operation,
owner and compiled configuration context. Missing, stale or incomplete compiler evidence fails the
gate; compiler findings feed no debt count. These are repository validation errors and add no
runtime failure variants.
[Data-Plane Concurrency](data-plane-concurrency.md) owns the gate's coverage and synchronization policy.

`nervix-ratchet` keeps orchestration refusals in typed `error-stack` reports through its command
boundary. Evidence failures retain the configuration, file and target or package identity;
measurement refusals retain the peak and declared bound. The command renders the complete report,
including diagnostic attachments. Cargo progress text is ignored; malformed JSON records stop
analysis with their log path and typed parser cause. Authored-token provenance retains its typed
parser cause beneath the source-file context. Driver compilation records preserve exit status or
signal, resident peak, cgroup OOM observations and admission outcome, so a failed compiler, failed
driver and interrupted compiler keep distinct diagnoses.
[Architecture enforcement](architecture-enforcement.md) owns the matrix, shared admission protocol
and cache evidence that produce these tooling reports.

The isolated architecture compiler emits nineteen ordinary Rust tool diagnostics:
`nervix::sync_acquisition`, `nervix::lifecycle_call`, `nervix::unknown_effect` and
`nervix::invalid_contract`; the five failure diagnostics above; the six architecture diagnostics
[Data-Plane Concurrency](./data-plane-concurrency.md#resolved-architecture-boundaries) describes;
`nervix::clamped_arithmetic` and `nervix::combinator_control_flow`; `nervix::branch_inversion`; and
`nervix::hidden_tunable`, which [Hidden Tunables](./architecture-enforcement.md#hidden-tunables)
describes. The
[architecture rule matrix](./architecture-enforcement.md#rule-contracts) lists them by family.
Source contracts and narrow reason-bearing expectations own the architectural classification. Invalid contracts, unfulfilled or widened expectations, incomplete
compiler reports and changed inputs fail the repository command; they are tooling failures, with
no runtime error or public protocol disposition. The diagnostic gate rejects unresolved Nervix
warnings too. [Data-Plane Concurrency](./data-plane-concurrency.md#diagnostics-and-reviewed-exceptions)
states the rule boundary and the claims the compiler does not make.

The external Chaos controller distinguishes an `observation` failure from a product recovery
failure. A degraded-link bandwidth probe that cannot establish its connection, deliver its full
payload, observe the receiver's successful exit, or retain its helper evidence reports the probe's
sender, receiver, address and port. Its adjacent probe record preserves readiness, transfer
deadline, both helpers' outcomes, received byte count and cleanup outcomes, with raw helper logs.
A timeout of the Docker client also ends the exact sender container; it does not leave a live
transfer to alter a later measurement. A directed-link ICMP probe that fails names its sender,
receiver and address and the stage that took the time: Docker's start of its helper outlasting
the launch bound, its sample outlasting the sample bound, ping's own exit, or a failed log read
or removal. Docker control time has its own launch bound, so a held container start does not
consume the sample's bound. The probe record keeps each stage's outcome and the launch and sample
times on the kernel uptime clock the controller shares with the helper, and a failed helper keeps
Docker's state and events for it before its removal. A failed required attempt remains evidence
even after a subsequent successful qualification. The controller's measurement budget does not extend the
product's recovery budget. [External Cluster Chaos](./cluster-chaos.md#link-degradation) owns
the commands, measurement interpretation and retained artifact paths.
Network-fault preflight refusals retain the failing stage and original command status, exact
arguments and bound, elapsed time, helper identities and both raw streams. The operation record
exists before execution, so an interrupted inspection remains identifiable. Cleanup captures the
injector's state and logs before removing it and records its own failures independently of the
original refusal. A sidecar that disappeared between enumeration and inspection is confirmed
absent and recorded as an ordinary outcome; a failed inspection of a still-present sidecar fails
cleanup. The public setup error reports the actual refusal rather than inferring that the worker
lacks netem or iptables capabilities from a Docker client failure. A successful helper exit alone
does not establish successful Docker-client completion within the inspection bound.
Only the ping helper's missing-replies outcome qualifies blocked traffic. A Docker execution
refusal or a probe timeout supplies no effect observation and fails preflight with its own status.
The real preflight failure controls qualify separately from a scenario's timed verifier self-check.
They resolve the pinned tool images before starting an injector with automatic pulls disabled.
Missing-image preparation retains each inspection, pull and confirmation outcome and its raw streams;
a preparation refusal ends qualification before any fault or product node starts.
CI retains their raw outcomes before starting the suite; failure to complete that qualification
fails the shard without consuming a product scenario's execution window.
Directed-link packet observations distinguish an incomplete sample from an effect outside the
configured limits. The latter is an injection qualification failure whether too few packets were
lost or too few replies remained; it does not assert that the fault was absent or that product
recovery failed. Random, burst and combined loss samples use 400 packets inside the existing
observation window, and the effect verifier preserves the original received and lost fractions.
Failed observations remain retained alongside subsequent qualified samples.

Kafka end-offset observations retain their exact command, raw streams, command outcome, parsed
offset, start time, elapsed time and effective bound before the controller relies on them. Output
stability requires consecutive successful equal observations above the accepted-input minimum.
A failed query or a value below that minimum resets the sequence, and an individual query cannot
outlive the remaining 30-second observation window or the whole-run deadline. The final record
distinguishes an exhausted whole-run budget (`controller`) from failed observations, insufficient
output or a moving boundary (`observation`). None of those observations alone proves a missing
record; the exact ledger owns that verdict. Baseline suite budgets separately account for the full
600-second verifier preparation allowance and the topology's execution allowance, without
extending a product deadline.
Kafka administration borrows no stdin or interactive terminal from the controller. A failed final
query retains its command failure classification even after earlier successful reads, and a
refusal to create or finish an evidence record fails the controller instead of accepting an
unrecorded observation.
End-offset queries execute in the existing broker, with no ephemeral container lifetime inside
each observation window. The packaged-binary preflight retains its labeled helper until final
run cleanup and records the command and container inspection as separate outcomes. An expired
Docker client command remains a failed observation even if inspection sees a successfully exited
helper; a missing or invalid inspection is also a failure. The controller does not reinterpret
such refusals as missing binaries. Its live Docker event recording begins before this probe.
Publishing a validated startup status is a controller operation. Its byte copy and atomic rename
share a bounded command, clipped to the remaining run time, and retain their native outcome and
monotonic elapsed seconds under `diagnostics/startup-status/`. A refused or expired publication
keeps the attempted public status and fails without claiming a product readiness defect. A final
transcript is published only after its copy succeeds; failure to record the operation also refuses
publication. Subsequent container enumeration preserves failure under its own bounded command.

The end-to-end benchmark driver distinguishes fresh Kafka partition leader readiness from a
failed measurement. Before any warm-up input, its empty-topic preparation retries only the
driver's typed `NotLeaderForPartition` and `LeaderNotAvailable` metadata failures within one
thirty-second query budget per topic. A nonempty topic, another query failure, or an exhausted
budget fails preparation with the Kafka cause retained. Measured delivery and output auditing
keep their own failure boundaries and are never repeated by this preparation check.

A diagnostic node's findings retain a typed source. `WaitForGraph`/`ActiveCycle` establishes an
active tracked-lock cycle and ends the diagnostic process with status `3` after recording.
`LockOrderViolation`/`PotentialCycle` is historical order, retained as unreviewed evidence while the
operator's workload continues. It never becomes a confirmed outage merely because the history is
cyclic. Local qualification requires a correction or explicit non-overlap/shared-reader/lifecycle
proof and a retained regression reference, keeping the original cycle. Missing or truncated source
context, unreviewed potential order and active findings cannot qualify; selected exports cannot
qualify the source process by hiding another finding.

An overload identifies the handoff, order history or evidence/output retention owner. Lost context,
failed output/recording and a recording deadline are diagnostic execution failures, exit status
`4`, never a clean run. The recorder writes directly to the standard error descriptor and uses a
cancellable ten-second deadline for each finding. Expiry exits without another write, because the
same descriptor may be blocked. No error is returned to the code whose locks deadlocked. Nothing
logs protected application values or uploads artifacts. The detector callback performs bounded
handoff rather than reporting I/O; an emitter panic aborts so a swallowed callback failure cannot look
clean. A tracked constructor before installation panics with a configuration failure.

`nervix-deadlock` owns `EvidenceError` and review refusals: unsupported format version, malformed or
out-of-bound current values, invalid proof, missing finding, nonpotential finding, incomplete
context, and an exclusive mode contradicting a reader proof. The ordinary local report tool
preserves these in `error_stack::Report`, exits `4` on an operation failure and `5` when valid
evidence does not qualify. Before its verdict, `qualify` prints one `evidence summary:` line of
counts: findings by kind, unreviewed and nonqualifying records, repeated deliveries of a retained
cycle, and findings lost to each overload source. A qualification without that line is a tool
failure, never a clean observation. It does not reinterpret a prior evidence shape.
[Data-Plane Concurrency](./data-plane-concurrency.md#diagnostic-deadlock-detection) owns the selections,
source correlations, deduplication, bounds, triage examples and detection gaps, including omitted
requested-read edges and the upstream dispatcher backlog. Qualification is about recorded evidence
and requires the run's completion/coverage record too. The diagnostic lane classifies each
supervised process's ending, an active cycle, a diagnostic failure, a signal, a timeout, a leftover
process, incomplete accounting, and missing, partly written or nonqualifying evidence, as one named
failure class with its own status, and reports a failed invocation's recorded active cycle as the
failure it is.

## Qualification Evidence

The rules of this chapter are held by the source guard, resolved compiler fixtures, Cucumber
scenarios through the public interface, registered Bolero properties for input a decoder must
refuse, and unit tests beside each owner.

| Guarantee | Evidence |
| --- | --- |
| The guard resolves the contracts it claims | `just test-typed-ratchet-contracts`: resolved error aliases, associated outputs, generic calls, inferred closures, nested `Future` and `Stream` returns, complete foreign report carriers, named discarded outcomes, canonical panic APIs and source classifications across crate metadata. The distinct `Result<_, String>` source rule's unit tests run with `just test-docs` |
| Local storage and foreign hooks retain complete typed causes | `just test-typed-error-runtime` checks database opening and trace DNS causes. Paced-driver ledger and effect-store tests retain typed I/O and decoding causes; `paced_simulation.feature` checks a contextual clock failure and malformed-file causes rendered once on one and three nodes |
| A parse or lex diagnostic locates its token in the submitted source, in any statement of a batch | `typed_error_qualification.feature`: the byte span and underlined text of a single statement, of a later statement of a batch, and of a rejected character |
| A validation failure keeps its owning model and its specific cause | `typed_error_qualification.feature`: a VM compile failure names the model and the unknown function, a message-error branch mismatch names the node and route, and a rejected alteration names the model and the refused operation and changes nothing |
| A message error keeps its branch and omits sensitive input | `typed_error_qualification.feature`, with interleaved records of two branches, and `node_error_policies.feature` for the structured operation of a route filter |
| A runtime event and a failed command render the whole chain | `runtime_report_chains.feature` for an ingestor cadence above its clock arithmetic, `lookup.feature` for a domain build above a lookup, its line and its codec, and `lookup_hash_map.feature` for one internal error of a whole batch |
| A cause appears once in a rendered chain | `inferencer.feature`: the cause of an unreadable ONNX model appears exactly once in the failed command's message |
| A branch is named by its fingerprint | `wasm_processor.feature`: the server error of a branch with a sensitive key carries the fingerprint and not the key value. The runtime's unit tests hold every branch-local context to the same rendering |
| A consensus failure keeps its class at a client mutation | `consensus_failure_reports.feature`: creating a domain or a user, cordoning and draining a node, and queueing a transaction statement each report the failure that rejected the proposal |
| An explicit commit recovers a terminal outcome recorded after an attempt failed | `explicit_commit_recovery.feature` runs the public one- and three-node session cases; `explicit_commit_recovers_the_result_recorded_after_its_attempt_failed` holds a real failed attempt at the transaction owner while another coordinator finishes it |
| A session ends with the status of its failure | `session_protocol.feature`, `authentication.feature` and `cli_session.feature` |
| A damaged TLS file is named with its damage and never shown | `client_tls_files.feature` runs ingestors and emitters with a made-up key whose line breaks are gone on one and three nodes, and reads the log of a node process under `info` and `debug`. Unit tests of the contract and of each connector hold every rendering and every attachment of a report to showing none of the key, as text or as byte numbers. The scenario meets the NATS driver's own log line, and a unit test of the Postgres connector holds SQLx's to the words the log rule expects |
| The formatter reports rejected source with its stage and exit status | `plexus_format.feature` |
| Input a decoder must refuse fails with the owner's typed error and never panics | The registered Bolero targets `plexus-statement-text`, `models-duration-text`, `wasm-protocol-malformed`, `runtime-arrow-bodies-malformed`, `client-producer-batches-malformed`, `relay-wire-messages-malformed`, `client-discriminators`, `backup-malformed-records` and `consensus-state-corruption` |

Every registered Bolero property runs as an ordinary test in the ordinary suites. CI's randomized
and corpus job over the registered targets runs only for a pull request labeled `bolero-random`,
and the sanitizer-backed fuzz campaign over the same targets, the preferred Bolero evidence, only
for one labeled `fuzz`; any other pull request skips them, and a skipped run is no evidence of its
mode.
[Property Testing And Fuzzing](./property-testing-and-fuzzing.md#commands-and-enforcement) owns the
commands and the gate.

Paired `compile_fail` and compiling doctests hold current APIs beside their failure paths. The DNS
hook accepts `DnsLookupReport` as a standard error, and the recovery API classifies a real outcome.
The VM's function injection receives the selected rows' earlier errors together with domain time.
Resolved compiler fixtures hold the contextual-report, discarded-outcome, informative-replacement
and canonical panic rules; the source guard separately rejects textual string errors, including
inactive code.

## Adding A Fallible Operation

A new fallible site, or a change to an existing one, answers these in order:

1. **Which layer decides its meaning.** The failure belongs to the owner that can say what went
   wrong, and that owner's existing error type gains the case. A second form of a failure the owner
   already represents is a duplicate to remove.
2. **Whether it is a failure at all.** An ordinary outcome is a typed value its caller branches on.
   A failure a caller, a payload or a configured limit can reach is a typed error. A condition that
   cannot happen is a broken invariant and takes `assured` or `verified` with the guarantee as its
   reason. A row's or a record's failure stays a typed value in its batch's outcome.
3. **Which typed fields let the caller act.** The context carries the identities and values a
   caller decides from, and no preformatted reason. It carries no payload value, and it names a
   branch by its scope.
4. **Which context must cross each boundary.** The report is created at the failure, and each layer
   that changes its meaning adds its own context above it. A context names its own operation, does
   not print its `#[source]`, and does not repeat a node or a domain that a context above it names.
5. **Where the report ends.** A fixed wire, ABI, stored or public outcome is projected from the
   report where that outcome is constructed, and the owner states which typed data selects it. A
   foreign trait receives a standard error that holds the whole report.
6. **Which diagnostic or recovery class closes the path.** A reporting boundary renders the chain
   once with `{error:#}`. A failure the caller survives states its recovery class with `discarded`,
   `reported`, `means_shutdown` or `means_peer_left`.
7. **Which evidence holds it.** A failure observable through a command, a session, an endpoint or
   a runtime event has a Cucumber scenario that asserts its message, disposition or status there. A
   decoder's rejection has its registered Bolero target. The change keeps `just validate` and
   `just ratchet` passing without raising a count.

The classification preserves branch and sensitivity rules at every step.

## Guarantees And Limits

The model guarantees:

- Every product signature that returns a Nervix error returns it inside a report, apart from the
  shapes [The Reported-Error Guard](#the-reported-error-guard) lists, and no product signature
  returns a `String` error.
- A decision is made from typed data: a current context, a typed context beneath it, a typed field,
  or the class of a remote result. No retry, redirect, acknowledgement or disposition is selected
  from rendered text.
- A projection leaves its fixed outcome as it was. Plexus diagnostics and their spans, VM error
  codes, wire and ABI results, retry and acknowledgement decisions and command dispositions do not
  depend on how many contexts a report holds.
- A failure of one row or one record costs no report and no formatted message until a policy
  reports it.
- No context, message error or log names a payload value or the field values of a branch key.
- No context, attachment, message error or log repeats what a client's TLS file holds.

It does not guarantee:

- **A report does not cross a process.** Another node receives a class and a subject, or reason
  text; a guest receives a code; a client receives a disposition and a message. The frames stay on
  the node that created them.
- **A rendered chain is display text.** Its wording changes with any context in it. A client
  decides from dispositions, statuses and typed outcomes, and a chain is for the person reading it.
- **Compiler checks have a finite surface.** They resolve the declared configurations and the
  documented owning wrappers and APIs. They do not prove whole-program ownership or determine an
  arbitrary resource owner's recovery policy. The distinct string-error guard reads source text.
- **A fingerprint is not a secret.** It hides a branch key only as far as the key is hard to guess.

The shipped code falls short of the model in these places:

- **Reasons that copy a cause as text.** The registry keeps a vocabulary rejection's report beneath
  its invalid-model refusal and also quotes the rejection in the refusal's reason, which is the
  text the session shows. A model alteration's rollback, backup drain timeout and entity gate
  failures, a backup's domain capture failure and timeout, and a restore step's failure, carry the
  failure they report as a reason or details string, the rendered chain or its outermost context,
  with no typed cause beneath them. The interconnect copies a cause's outermost context into the
  transport failure it places above that cause, so the rendered chain says it twice.
- **A decision read from text.** A restore's warnings travel as diagnostics whose text begins with
  `warning:`, and `nervix-cli restore` tells them from its other diagnostics by that prefix.
- **Sources printed by their context.** The interconnect's I/O, TLS and HTTP/2 transport errors
  print the source `error-stack` also records beneath them.
- **A node or a domain named twice.** An emitter's or generator's start and a processor's planning
  name their node above a VM compile failure that names it again, and a start report beneath the
  domain build names the domain again, as in `failed to build domain execution for 'edge': failed
  to start emitter 'audit' in domain 'edge': ...`.
- **Storage failures without their cause.** Some runtime state-store reads, writes and
  synchronizations still report their own context without the storage engine's error. Key walks
  used by replica and WASM state operations retain that cause beneath their read context.
- **The host's trust store in a driver's log.** The AWS SDK's HTTP client and Lapin's TLS stack load
  the platform's roots themselves and log the store reader's error at `warn`. For a damaged file of
  that store it repeats a line of the file. A trust store holds public certificates, not keys.
- **A formatter defect without a statement.** A verification defect the formatter cannot attribute
  to a statement is reported at line 1.
- **A literal canonical Plexus cannot spell.** A float literal too large for `F64` reads as infinity,
  which canonical rendering then refuses.

Connector terminology follows entity ownership: `IngestorError` and `EmitterOpenError` /
`EmitterWriteError` retain typed transport causes until their existing reporting boundaries.
`RejectedEmitterMember` remains the fixed per-record outcome, distinct from the host's rejected
record. Renaming and grouping entity owners changes neither retry classification nor what is
rendered at the boundary. The ingestor planner's input identity/kind errors cover client, endpoint
and native schema references before composition.

RabbitMQ emitter property preparation preserves a typed refusal until the per-record reporting
boundary. A short-string failure keeps the driver's typed cause below the property name and byte
count; a timestamp refusal names the requirement for nonnegative whole Unix seconds. Neither
renders the property value. The publisher projects these reports into the record's message-error
outcome before transport and continues with representable neighbours. A wrong property name or
type at this connector boundary remains a typed contract refusal; normal statements are already
checked against the entity's declaration and exact types at `CREATE` and `ALTER`.

## Ingestor Instancing Boundaries

Execution planning validates scheduled unit identities against the current node declaration before
building tasks. A mismatch is a typed `ExecutionRevisionError::UnitDeclaration` naming the domain
and node and asking for its schedule to be recreated. No branch state is reassigned under a
different unit identity. A WASM reset whose selected local unit has no supervisor reports typed
`UnitUnavailable` with that unit; cleanup still reaches the other selected units and owners.

The registry owns typed `IngestorInstancingError` causes for unsupported instancing, missing or
different construction partition structures, and an instancing form written without the option
choices its entity declares the form needs, such as Kafka's domain-owned offsets for
`INSTANCES PER TRANSPORT PARTITION` or a Pulsar subscription type that more than one consumer reads
for a fixed count above one. The
surrounding report identifies the domain and ingestor. Correct the declaration before activation.
A count change uses the ownership-handoff preparation boundary to preserve the offset lifetime.
Start planning separately validates the complete resolved unit declaration.
`AlreadyRunning` and `IngestorNotRunning` name the exact ingestor unit, allowing a sibling instance
to start or stop independently.

An emitter entity that runs one instance refuses `INSTANCES` with the vocabulary's typed
`SingleInstanceRefusal`, carrying the entity kind and its declared `SingleEmitterReason`, such as
`ICEBERG TABLE emitters commit through one table writer, so they refuse INSTANCES`. The grammar
reports it at the `INSTANCES` token, `ALTER` reports it beneath `AlterEmitterError::SingleInstance`,
and a statement that reaches the registry without the grammar reports it beneath
`EmitterInstancingError::SingleInstance`. The registry's `EmitterInstancingError` also covers a
count whose execution units cannot be represented, `INSTANCES PER PARTITION` over inputs without a
branch, and an input relay that does not share the other inputs' branch; the surrounding
`RegistryError::EmitterInstancing` names the domain and emitter. Emitter execution planning refuses
a scheduled unit set that does not match the declaration with a typed `UnitDeclaration` naming the
emitter, as start planning does for an ingestor.
Per-unit DESCRIBE requests and status records preserve the unit selected by their caller.
`UnitIndexError` is the vocabulary's pure refusal for an instance ordinal outside its compact
identity range. Semantic JSON validates that bound during deserialization. The client wire decoder
preserves the cause under `WireDecodeError::InvalidValue`, and a stored tagged key preserves it
under `StoredStateIssue::KeyUnitInvalid` and `RuntimePersistenceError::DecodeState`.
Allocation-layout validation rejects unaddressable count declarations before materializing units;
every addressable index fits the identity range.

### Credential Cost Refusals

Password credential construction, JSON decoding and archive decoding validate the positive
iteration count against the password policy definition's 1,000,000 maximum before executor
admission. A refusal identifies the cost and bound, never password, salt or digest bytes.
A consensus namespace/state-encoding mismatch requires recreation before any credential is
read; a user backup record with a different version fails its header check before decoding.
Executor refusal continues to mean that credentials were not judged, reported as UNAVAILABLE
or HTTP 503 without changing failure pacing. Wrong passwords remain authentication refusals.

### Licensing Operation Refusals

Cluster-key rotation reports typed `RotationInProgress`, `StaleRotation`, `NoPendingRotation` or
`GenerationExhausted` conflicts. Only its matching operation can complete or abandon a pending key.
Release reports `NotActivated`, a mismatched independent `Binding`, or `Expired` when an ephemeral
binding has reached its expiry. A stale admitted command cannot release a later activation.
These conflicts change no identity, decision or grant. Service refusals retain their protocol
problem kind; signature, trust and binding refusals retain the shared verifier's typed cause.

`LicensingOperationError::LeadershipLost` is the one class of an operation that ended because its
node could not act as the leader: a proposal refused with `ConsensusError::LeadershipLost`, a wait
to [catch up](consensus-storage-and-replication.md#a-leaders-catch-up) that ended with the
leadership tenure or with the node's stop, a request to the licensing service whose tenure ended
before its answer arrived, or a proposal that failed after the tenure the operation read its state
in had ended. It carries what the node observed about leadership and decides nothing about the
operation. The session answers `REFRESH LICENSE`, and an `ACTIVATE LICENSE`, `RELEASE LICENSE` or
`ROTATE LICENSE CLUSTER KEY` that is still prepared, with a redirect; an admitted one stays pending
and is recovered under its original reference. A leadership loss is never reported or counted as the
cluster rejecting the service's answer, in an operator's command or in the leader's automatic
refresh, release confirmation and resumed rotation, which log it at debug and are attempted again.

Every operation reads the state it decides from after its leader caught up, so within that tenure no
other leader's change can precede its proposal. A proposal that fails in the tenure is therefore
definitive, retains the licensing operation context and, for an answer the cluster refused, records
a cluster rejection. Once the tenure ended, the refusal may only mean that another leader changed
what the operation had read.

Licensing limits no base feature: it refuses no domain creation, restore or node join, so no
membership verdict, domain record or Raft response carries a licensing quota refusal.

### Licensing Stop Gate Refusals

While the [stop gate](node-settings.md#cluster-licensing) is closed, every refusal carries the typed
`LicensingStopReason`, which renders `ephemeral activation expired at <instant>`. `START` refuses as `DomainStartError::LicensingStop` naming
the domain before it places the domain's units, and `RESTORE ... RESUME` as
`RestoreRefusal::LicensingStop`, each with `licensing stopped processing` and its reason. The client
receives a definitive failure. Consensus refuses a change that would run a domain, the start of a
domain included, with `ConsensusConflict::LicensingStop`, and changes no state.
Model-pause recovery that the gate refuses keeps the command's paused-domain refusal. An `ALTER` or
a backup whose resume the gate refuses is not failed by it: the operation ends its pause with the
licensing stop under its own mutation lease, and only a failure of that stop is reported, as
`DomainAlterError::LicensingStop` above the consensus report.

## Startup Execution Capacity

[Execution Capabilities](node-settings.md#execution-capabilities) resolves local overrides against
one CPU and memory observation. Scalar refusals name the setting before detection. Contextual
`ExecutionConfigError` causes identify a permit count a semaphore cannot represent, an
unrepresentable blocking-thread ceiling, an operation its class cannot hold or an executor total
above memory. `PreflightError::MemoryBelowBudgets` additionally counts both
client node-credit capacities. Receive-limit and native-runtime relationship errors retain their
typed causes beneath the startup context; they never turn a refused allocation into a decode or
authentication failure. A runtime stack or blocking-thread refusal happens before node listeners.

## Operational Settings And Session Opening

`ClusterParameterDurationError` retains an integer-conversion cause when an external duration
cannot fit the compact nanosecond scalar. Checked parameter definitions retain their own duration
validation reports; every admitted duration is represented exactly.

`NodeOperationalError` owns operational duration, count and dependent session-capability refusals;
`SessionBoundsError` owns the five bound relationships for both configuration and wire conversion.
The CLI adds its settings context while retaining the report. Current gRPC announcement failures
retain `SessionAnnouncementError` through `SessionOpeningRejection` at tonic's foreign status
boundary, including the complete rendered chain and a typed source. WebSocket opening verification
uses `SessionOpeningError` above frame, semantic decode or unexpected-first-message causes.
A transport/authentication refusal before a valid opening keeps its transport status and retry
classification. If an HTTP fallback also lacks valid opening metadata, that report remains the
status's typed source while its HTTP code, message and metadata are retained. No ordinary body is read under a guessed limit.

A native upload or restore offer is validated before the server reads body input. A changed
offer returns `FAILED_PRECONDITION` with a checked complete bound update and the fixed refusal
marker, an ordinary pre-admission retry outcome. Missing or invalid request metadata is an
`INVALID_ARGUMENT` with `SessionOpeningRejection` retaining its typed report. A malformed bound
refusal or accepted response with different limits retains that report under an `UNKNOWN`
status, because a companion may already have handed its archive over. Earlier upload or restore
uncertainty survives a later refusal or encoding failure under the original logical identity.

Native command attempts retain whether an earlier attempt may have been admitted. A later
encoding refusal under a smaller announced frame bound keeps `EncodeRequest` and its
`WireEncodeError` beneath `UncertainCommand` with the original execution reference. A first
attempt refused locally retains its definite encoding refusal.

A forced-recovery request validates its captured budget through the parameter definition and
retains a validation report beneath its handoff context. It can wait for the execution revision
before this node's local policy is ready.

Configured native subscription counts are checked with each opening's announced frame size.
An unrepresentable byte allowance returns `ClientError::InvalidSubscriptionRetention` before
queue activation and retains the prior generation unchanged.

## Licensing Transition Warnings

Nervix emits licensing Warning notices for `transition_started`, `transition_acknowledged` and
`transition_extended`. The typed notice is rendered for native clients and the console with the
transition identity, the changed condition and its effective deadline. A quota's notice also names
the previous and target quota and the affected usage, and explains that growth follows the target
and that remediation means reducing usage, restoring the plan or contacting the organization
administrator. A removed capability's notice, such as one for `storage.encryption`, explains that
its existing uses stay permitted until the deadline, that the capability is disabled from then on,
and that remediation means restoring the plan or contacting the organization administrator. A
transition that removes several capabilities at once, such as two of `storage.encryption`'s
external key providers, gives one notice for each of them, all with the same transition identity
and deadline. Licensing does not remove existing work at the deadline. The current catalog declares no cluster
quota, so no quota transition starts until a capability's own limit brings one.

An unacknowledged grant also ends at its original signed offline deadline, even if a later refresh renews the
activation's offline allowance. Only a signed acknowledgement or administrator extension can move
the committed grant deadline later.

## Public Listener Input Refusals

The [Listener Bounds](node-settings.md#listener-bounds) table owns HTTP input status/reason pairs.
Body size and completion deadline produce 413 and 408. Input memory, including the room a body
move needs, waits within the body's deadline, and produces 503 only when the deadline passes while
the server waits, when the input could never fit in the whole input memory class beside what its
request already holds, or while the node stops; malformed body framing produces 400. Their typed causes remain attached until the HTTP reporting
boundary. Hyper enforces header capacity with 431 and closes incomplete headers at their deadline.
A read into an allocation the input charge does not cover yet waits for room before it reads;
an input-memory refusal passes its complete admission report through the foreign I/O error, and
the request ledger retains only its status classification. Idle and TLS setup expiry also carry typed
connection-expiry reports in their I/O errors. The warning for a failed HTTP or HTTPS endpoint
connection renders Hyper's error with every cause beneath it, so an idle expiry or a client's reset
is named in the log rather than hidden behind "connection error".
After an input refusal, Hyper completes the response and half-closes writes before the node
discards residual transport bytes within `public-listener-http1-refusal-drain-timeout`. This prevents an ongoing
upload's reset from erasing the response. The drain keeps the accepted connection's lease, uses
the declared listener read-buffer capacity, and ends at peer closure, shutdown or that deadline.
It parses no HTTP and decodes no records.
If renewing an idle deadline cannot fit the monotonic clock, the completed read or write keeps its
exact byte count. The next I/O poll fails with the typed clock error before doing more I/O.
A full cleartext connection listener returns 503 with `listener_connection_capacity`. Pre-protocol
TLS/gRPC refusal ends that connection. None of these paths claims graph admission or record decode
rejection, and retryable memory refusal is never classified as a codec failure.

The HTTP input completion budget distinguishes phases: expiry while receiving bytes returns 408;
expiry while the server waits for input memory returns 503. A body move runs on the connection in
cooperative units and keeps its reservation until it ends.

## Licensing Notification Failures

The outbound licensing stream retains typed setup, transport, idle-timeout, content-type,
notification-payload and identifier failures. Each interruption ends that response and reconnects
under the declared backoff; polling and signed deadlines remain independent. Parser failures keep
their concrete cause in a sanitized context whose rendering contains no untrusted event data.
Tickets use sensitive authorization headers and never enter URLs or logs. An invalidation hint
cannot become a permission or a record-rejection outcome.
