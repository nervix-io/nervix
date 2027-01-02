# Connector Crates And The Connector Contract

*Plexus, the Nervix graph definition language.*

An external integration meets Nervix at a data-plane boundary. The [ingestor](./ingestors.md)
and [emitter](./emitters.md) manuals define its Plexus surface and delivery options. This chapter
defines who owns the work after validation: the shared connector contract, each integration's
transport, and the host that drives it. [Data Plane](./data-plane.md) describes what happens to
the resulting Arrow batches inside the graph.

The contract has one shape on both sides of the graph:

- **One lifecycle.** Every ingestor and emitter is opened once, from its typed plan and its host
  handle, and is then resumed, verified, suspended and closed with the same verbs; an emitter also
  finishes what its client still holds. The host keeps an opened instance across failures. See
  [One lifecycle on both sides](#one-lifecycle-on-both-sides).
- **One host handle per side.** A connector reaches its node only through the handle the host gives
  it, and declares the typed services it takes from it. See
  [Host handles and declared services](#host-handles-and-declared-services).
- **Declared host policy.** What the host must know to run an entity is declared once in the
  vocabulary and read by one composition path on each side. See
  [Declared host policy](#declared-host-policy).
- **Plans in vocabulary types.** Planning names no connector crate. The server, the composition
  root, converts each plan into its connector's own plan once. See
  [Plans and the composition root](#plans-and-the-composition-root).
- **One request intake.** HTTP and WebSocket endpoints and client producers hand each request or
  batch to the graph through the same host intake. See
  [The shared request intake](#the-shared-request-intake).

The rest of the chapter states what every connector meets: the declarations each entity makes,
the hygiene and delivery standards, bounds, name resolution and blocking work, the two boundaries in
detail, and what is particular to each integration.

[Execution Plans](./execution-plans.md) describes how one committed revision supplies those typed
ingestor and emitter plans to the host.
[HTTP Emitter Architecture](./http-emitter-architecture.md) follows this boundary for one
outbound request, from Arrow preparation to response and recovery.
[Emitter Batching](./emitter-batching.md) follows compatible rows through bounded encoding,
retained membership, native publication outcomes and the separate flush, request and commit units.

## Connector and entity kinds

The vocabulary owns two related identities. `ConnectorKind` names the integration or Nervix-served
boundary, such as Kafka, HTTP or application sessions. `IngestorEntityKind` and `EmitterEntityKind`
name a connector together with one entity it reads or writes. HTTP request and HTTP endpoint
ingestors therefore have distinct kinds, as do OTEL logs, traces and metrics emitters. A connector
that serves one entity still names that entity explicitly.

### Statement heads and references

The general [statement-head contract](architecture.md#statement-heads-and-body-properties) owns
kind selection, body properties and addressing. Connector declarations specialize that contract.

Plexus selects these identities in the statement head:

| Statement family | Head examples |
| --- | --- |
| Client | `CREATE KAFKA CLIENT`, `CREATE HTTP CLIENT` |
| Ingestor | `CREATE KAFKA TOPIC INGESTOR`, `CREATE HTTP ENDPOINT INGESTOR`, `CREATE CLIENT PRODUCER INGESTOR` |
| Emitter | `CREATE KAFKA TOPIC EMITTER`, `CREATE OTEL METRICS EMITTER`, `CREATE CLIENT CONSUMER EMITTER` |
| Boundary alteration | `ALTER KAFKA TOPIC INGESTOR`, `ALTER OTEL METRICS EMITTER` |

Each connector/entity pair owns its grammar body. Shared combinators compose its keyword head and
the patterns its body shares with other entities; completion offers the composed head as one item.
The selected entity's declaration supplies the reference kind, locator, options, modes and
capabilities. A `TOPIC`, `TABLE` or other locator in the body names the external object; it does not
select another connector or entity. Nervix references remain typed identifiers, while external
locators preserve the text admitted by their entity's name rule.

An ingestor or emitter alteration repeats its stored connector and entity. `SET FROM` or `SET TO`
is parsed as that entity's complete replacement body, and an operation that changes one part of
the body, such as `SET <option>`, `DROP <option>` or `SET MODE`, is parsed by the entity's own
grammar into that entity's typed change. Applying the alteration validates the stored kind before
publishing any operation. Changing the connector/entity pair requires dropping
and creating the boundary node. Addressing uses the node's ordinary identity instead:
`DESCRIBE INGESTOR`, `DROP EMITTER`, `SHOW CREATE CLIENT`, and placement selections name the Model
kind and name without repeating a connector/entity head.

The referenced client need not have the same connector kind as the entity: the entity declaration
owns that relationship. An Iceberg table emitter names an object-store client and a catalog client;
an endpoint ingestor names an endpoint of its declared kind; native client producers and consumers name a schema and
use the session transport without a client Model. The registry validates these reference contracts
before a graph becomes active.

### Identity through Models and plans

The semantic shape carries the selected kind through each boundary:

| Stage | Owner and representation |
| --- | --- |
| Vocabulary | Each connector module declares its client Model, per-entity Models and modes, entity enums, external-name rules and capabilities. `IngestorEntity` and `EmitterEntity` nest connector then entity; the entity Model carries only that entity's fields. |
| Language | The chosen head selects that entity's body parser and produces its structured Model once. Alterations retain the selected pair and its typed replacement operations. |
| Decisions | Validation resolves the declared references and capabilities. `IngestorConnectorPlan` and `EmitterConnectorPlan` nest connector then entity, with a typed leaf for each implementation. |
| Data plane | One composition path on each side opens the matching concrete entity implementation; each leaf plan supplies only its conversion to its connector's own plan. The host executes the plan without reading a Model. |

The vocabulary's shared declaration macros derive kind accessors, metadata and conversions from
the per-connector entity declarations. Their outer unions list connectors, so a second entity
extends its connector's own enum. A kind is derived from the Model's variant rather than stored
beside it as another selector. [Entity declarations](#entity-declarations) owns the complete
capability contract, and [Typed States](./typed-states.md#validation-and-failure-boundaries) explains the
validation boundary.

### Public names and adding an entity

Canonical Plexus, completion and console previews render the selected connector/entity head from
the vocabulary. `Model::connector_kind()` identifies a configured connector, and entity-kind
metadata supplies each boundary's composed name. Inspection, diagnostics, logs and metric labels
derive the connector or entity identity they report from those same declarations. A running task
resolves its label once outside batch publication. There is no separate server spelling or case
table.

Adding a second entity keeps this ownership: extend the connector's vocabulary declaration and
typed union, add its own grammar body, plan leaf, implementation, and plan conversion with its
assertion, and extend the entity-based generators, conformance tests and runtime capability
inventory. Console choices and previews consume the declared pair. Shared encoders stay private,
and neither a body selector nor an implementation mode substitutes for the new entity. The
[integration checklist](#adding-an-integration) applies to an additional entity as well as a new
connector crate.

## Ownership and dependency direction

| Layer | Responsibility |
| --- | --- |
| `nervix-connector-declarations` | Define the driver-free declaration contract (`ConnectorDeclarations`, `ConnectorDefinedNames`), connector and entity kinds, `ClientConfigSchema`, `ClientConfigKey`, `ClientConfigReader`, `PropertyDeclaration` and closed `EmitterValuesDeclaration`. Free of drivers, async runtimes and network code, and buildable for the browser (`wasm32`). |
| `nervix-connector-*-declarations` | Own one integration's driver-free `ConnectorDefinedNames`: client `CONFIG` keys, driver pass-through, emitter `PROPERTIES` names and closed `VALUES` names. Marked `nervix::layer(connector_declarations)` and `nervix::connector(declaration)` so vocabulary, Plexus, registry, console, CLI and docs read them without pulling driver crates. |
| Vocabulary and registry | Define and validate ingestor and emitter capabilities, schemas, delivery modes, header availability, parametrizations, and references before activation, reusing each connector's `ConnectorDefinedNames` through `ConnectorKind::defined_names`. The vocabulary nests every ingestor and emitter Model by connector and entity, and each pair declares its capabilities once there. The registry names no connector driver crate. |
| Decision and composition | Convert a validated Model into a typed ingestor or emitter start plan once. The registry decides every ingestor's connector plan together with its codec and lowered routes, validating the ingestor name, kind, client and route identities as one decision. The server is the composition root and the only crate that names every integration driver crate. One composition path on each side resolves client resource mounts, asserts plan-to-implementation kinds and `DEFINED_NAMES` identity at compile time, opens the connector and pairs it with the host. |
| `nervix-connector` | Define ingestor and emitter operations, typed boundary values, the host handle of each side with the services it hands over, the pooled client a host opens and leases, and `ClientConfigReaderExt` over `nervix-connector-declarations`. It knows neither a driver nor graph execution state. |
| `nervix-connector-*` | Own one integration's driver, connection and configuration interpretation (reading client settings exclusively through `ClientConfigReader` and declared `ClientConfigKey` constants), transport headers, protocol acknowledgements, and per-record results. A crate implements `ConnectorDeclarations` alongside the ingestor contract, the emitter contract, `PooledClient` or `PartitionInspector`. |
| Host data plane | Own tasks, intake and Arrow decoding, branch routing and retention of held emitter work, ACK trees, quiesce, buffering, retry and flush scheduling, metrics, events, and drain. It executes typed plans; it does not parse Plexus or read a Model during data-plane execution. |

The contract may name shared vocabulary types, Arrow, the async and error facilities needed by its
boundary, the node's bounded executor and resolver, and configuration helpers for TLS, HTTP clients,
service URLs, resource mounts, and physical time. It must not name the registry, runtime, relays, branches, schedules, or a driver.
TLS algorithm implementations belong to `nervix-crypto`; the host supplies the node-owned committed
outward policy to shared-provider construction. Every new handshake captures its current pair,
while established connections retain their negotiation and the connector retains its driver.
SDKs that construct their own provider remain inventoried gaps. SQS projects the boundary's typed
outward choice into Smithy's AWS-LC mode, retaining the SDK's cipher filtering. The interconnect
has an independent fixed provider. [Cryptography](cryptography.md#outward-tls-policy) owns
membership and the governed-path inventory; connectors still own trust roots, identities and
protocol negotiation. A new connector TLS path takes the committed policy, or joins that
inventory's driver-owned gaps in the same change. Driver cryptography outside AWS-LC is listed in
the [inventory](cryptography.md#inventory-outside-aws-lc), and a connector change adds none.
The FIPS image review accounts for the shipped libraries. Customers assess their connector
authentication, TLS, credentials and storage settings with the peers and services they use.
See [Customer connector uses](cryptography.md#customer-connector-uses).
An integration crate may depend on the contract, vocabulary, Arrow, and its own driver stack. It
must not depend on the server, another integration crate, or runtime collectors. Driver libraries
belong in that integration's manifest, with test-harness dependencies kept separately. A
connector receives resolved configuration in a typed plan and one
[host handle](#host-handles-and-declared-services), not graph routing authority. Two
ingestors have no external driver and live in the server. The node's own HTTP/HTTPS endpoint uses the
same ingestor lifecycle and host intake. A client ingestor admits the batches applications submit
through their sessions; it has no connector crate, because the session protocol is its transport,
and its host is the client ingestor endpoint described under
[Integration-specific boundaries](#integration-specific-boundaries).

The contract and integration engines declare `nervix::input(plans, reason = "...")` alongside their
source-owned `nervix::layer(engine, ...)` contracts. Resolved configuration Model types, constructors
and matches are rejected in their interfaces and bodies even though other infrastructure engines
may own persisted Models. Module contracts travel with source moves. The compiler and independent
language import/dependency checks run through `just ratchet`; these classifications introduce no
runtime policy or connector lifecycle change.

The contract and every integration crate take their execution-sensitive primitives from
`nervix-primitives`: synchronization, tasks, the timers and monotonic instants their deadlines and
backoff are measured with, and every socket a connector opens itself. A modeled build therefore
selects them for the whole graph, as [Execution Primitives](./execution-primitives.md)
describes. The sockets and timers a driver library creates inside itself stay the driver's and are
outside that selection. A connector's own code never resolves a name through the operating system:
it resolves through the node's resolver, as the sections below describe, and a driver that resolves
inside itself is one of the residual paths [Residual
Resolution](./name-resolution.md#residual-resolution) lists.

## One lifecycle on both sides

Ingestors and emitters go through one lifecycle, with the same verbs and the same meanings. The
host drives every step, and a connector never starts one by itself. Each step answers with a typed
outcome, which the host turns into the instance's status and its next step.

| Step | Ingestor | Emitter | Meaning on both sides |
| --- | --- | --- | --- |
| Open | `IngestorConnector::open(plan, host, instance_index)` | `EmitterConnector::open(plan, host)` | Builds the instance from its owned typed plan and its [host handle](#host-handles-and-declared-services). Acquiring the transport is the work of `resume`: an emitter's open prepares configuration and TLS locally and performs no network I/O. |
| Resume | `resume(host)`, answering `Ready` or `Waiting { until }` | `resume()`, answering `Ready` or `Waiting { retry_after }` | Acquires or repairs the transport of the instance that exists. `needs_resume` tells the host that the retained transport needs acquiring before the next read or publish. |
| Verify | `verify_entity(host)` | `verify_entity()` | After a resume, checks an operator-provisioned entity with a bounded read-only request, as [Verification of provisioned entities](#verification-of-provisioned-entities) describes. An entity that performs no separate check answers `None`. |
| Suspend | `suspend()` | `suspend()` | Stops using the transport and keeps the instance. An emitter keeps its confirmations, prepared requests and staged work. |
| Finish | None | `finish(deadline)` | Sends what the transport client still holds of the records a publish reported delivered. Every emitter answers it, and none inherits a default. See [Finishing an emitter](#finishing-an-emitter). |
| Close | `close()` | `close()` | Ends this exact instance: an ingestor once its intake has stopped, an emitter once the host has received its finish outcome. |
| Readiness | Published by the ingestor's host loop | `EmitterHost::mark_ready` and `mark_unready` | The host publishes the readiness of the exact instance: unready when it suspends the instance or a resume fails or waits, ready once the instance can read or publish again. A predecessor's handle never changes its replacement's readiness. |

Opening is the instance's only construction. The host opens each instance once, from the plan its
side's composition path converted for it, and keeps it for as long as the unit runs. After a
transient failure of a read, an acknowledgement, a publish or a resume, the host resumes that same
instance once the wait the ingestor's [retry cadence](#retry-cadence) or the emitter's retry policy
sets has passed. The instance therefore keeps its native client and everything it holds across a lost
connection or a broker restart, and a driver that reconnects by itself keeps doing so. Nothing
reopens an instance once `open` has returned it. A failed open is retried unless it refused the
configuration itself: the host retries `IngestorError::Open` and `EmitterOpenError::Initialize`,
and never `EmitterOpenError::InvalidConfiguration`.

Between those steps each side reads or writes through the family its entity belongs to. A broker
ingestor reads with `next_batch` and settles its positions with `acknowledge` and `reject`; a paced
ingestor answers each `poll` its statement's `EVERY` schedules. A request or session ingestor reads
nothing itself, because its requests arrive through the host's
[request intake](#the-shared-request-intake). A record emitter prepares payloads and publishes
records, a row emitter publishes projected rows, a row request emitter prepares requests from them
and publishes those, and an HTTP request emitter publishes one prepared request at a time. An
emitter that stages its writes also answers `staged_commit`, `commit` and `abandon_staged`, as
[Staged commits](#staged-commits) describes. [Ingestor boundary](#ingestor-boundary) and
[Emitter boundary](#emitter-boundary) define each family's operations.

A terminal stop ends an ingestor with `close`, and an emitter with `finish` and then `close`.
Only an emitter finishes, because only an emitter's transport client can still hold records that a
publish already reported delivered. The host lets the instance go only afterwards, and then
cancels the token its handle's `cancellation` service hands out. When a graph copy gives an
unchanged live listener to its successor, the connector, its handle and its mounted files keep
their transport lifetime.

`open(plan, host)` is the one constructor of every entity a connector crate implements. The host
calls no other function of the crate to build an instance, and an instance takes every service
through its handle. Server-owned entities follow the same lifecycle. The `HTTP ENDPOINT`,
`WEBSOCKETS ENDPOINT` and `CLIENT PRODUCER` ingestors implement the ingestor contract, open through
the ingestor composition path as request connectors, and hand their requests to the
[shared request intake](#the-shared-request-intake). The `CLIENT CONSUMER` emitter opens through the
emitter composition path and implements `EmitterLifecycle`, but it is no connector crate's entity:
its composition step builds it with `ClientConsumerConnector::new` around the node's client emitter
endpoint, and its `finish` answers `NothingHeld`, because the batches that wait for a consumer's
acknowledgement are payloads the host retains, not records a client holds.

The fake connector proves both hosts the same way. `nervix-connector-fake` implements the broker and
paced ingestor families and every emitter family against the two host handles, so the same scripted
instance shows what each host makes of a declaration, a failure or a stop, as
[Host test fixtures](#host-test-fixtures) describes.
Registered Shuttle checks explore the lifecycle over its production owners: a resume cancelled
midway keeps one emitter owner, which closes only after its finish outcome; an ingestor instance
ends for its connector only after its host loop has closed it; and a composed unit takes in what it
read around a pause as its entity declares.
[Data-Plane Concurrency](./data-plane-concurrency.md#retained-emitter-lifecycle) owns those
protocols.

## Host handles and declared services

Every connector component reaches its node only through its host handle: `IngestorHost` on the
ingestor side, `EmitterHost` on the emitter side, `PooledClientHost` for the pooled client the host
opens before any emitter of its client exists, and `PartitionInspectorHost` for a partition
inspector. A WebSocket signaling session takes a `WebsocketSignalingHost`. A plan carries
configuration and nothing else. No resolver, executor, TLS policy, pooled client, recorder, offset
store or compiled protocol travels in a plan or a connector configuration, or as an argument of a
function the host calls, and no connector crate defines an interface for the host to implement.

The host builds an ingestor's handle for the exact unit before anything of its connector runs. It
hands that one handle to `open`, to every `resume`, and to every read: a broker ingestor's
`next_batch` and a paced ingestor's `poll`. A function of the connector crate that the host calls
while it composes the ingestor, such as a constructor that builds the client a plan carries, takes
the handle in place of the service it needs. A connector takes a service where it uses it and may
keep what it took for as long as its instance lives. The handle is not the host's own loop
interface: intake, quiesce, readiness and acknowledgement records stay with `IngestorLoopHost`,
which no connector sees. An emitter is opened with its handle and keeps it.

A partition inspector runs outside every ingestor instance. The leader opens one for each Kafka or
Pulsar source whose partitions it observes, as [Inherited Partitions](./partitioned-branches.md#inherited-partitions) describes,
keeps it while it watches the source, and opens a new one after an observation fails. The host
builds the inspector's `PartitionInspectorHost` from the node's bounded executor and committed
outward TLS policy and hands it to the inspector's constructor: Kafka's
`TopicPartitionInspector::new` takes from it the executor that runs its metadata lookups and its
consumer's destruction, and Pulsar's `PulsarTopicPartitionInspector::connect` the TLS policy its
client connects under. Neither inspector dials through the node's resolver, because each driver
resolves broker names itself, as [Residual Resolution](./name-resolution.md#residual-resolution)
lists, and neither publishes a status, an event or a measurement: the leader always reports a failed
observation, as `ingestor '<name>' partition observation failure in domain '<domain>': <cause>`.

A WebSocket signaling session borrows its host handle for the handshake. Once `ACCEPT DATA` opens
delivery, it hands off each accepted frame and waits for delivery before reading the next one. A
server endpoint delivers it through the route it selected at upgrade and sends any graph
acknowledgement on the same socket. An outbound connection puts accepted frames in its bounded
handoff for the ingestor to read once the handshake completes.

Every public method of a handle hands over one service:

| Service | Handle methods | Side | What it is |
| --- | --- | --- | --- |
| `status` | `record_transient_error`, `clear_transient_error`, `report_error`. Emitters can also report `record_misconfiguration` and withdraw their status with `clear_connector_error`. | Both | The failure status the entity shows and the error events it reports. A connector publishes beside the host task that drives it, and each withdraws only what it published. A successful read leaves a connector's separate connection failure visible. A connector that recovers withdraws its own status. |
| `readiness` | `mark_ready`, `mark_unready` | Emitter | The readiness of the exact emitter instance. |
| `executor` | `executor`, `held_buffer_line` | Both | The node's bounded executor, through which what the connector reserves counts for its entity, and the line of a buffer the connector measures, which it takes by the buffer's name. See [Blocking work and the node's executor](#blocking-work-and-the-nodes-executor) and [Counting what a buffer holds](#counting-what-a-buffer-holds). |
| `dns` | `dns` | Both | The node's resolver, through which a connector dials every host it names. |
| `tls_policy` | `tls_policy` | Both | The node's committed outward TLS policy. The handle hands over the node's own publication, so a client built from it follows a later commit as [Live Outward TLS Algorithms](#live-outward-tls-algorithms) describes. |
| `cancellation` | `cancellation` | Both | A token cancelled once the host has let the instance go, for work a connector started beside its reads or publishes. |
| `metrics` | `event_counter`, `read_ahead_overflow` on an ingestor, `record_prepared_payload`, `record_payload_subdivisions` and `begin_sign_in` on an emitter | Both | The recorders of what only the connector can count. No connector crate names a metrics type. |
| `staging` | `staging_directory` | Emitter | The directory an emitter stages local files in. |
| `batch_failures` | `handle_batch_failure` | Emitter | The failure of a batch no row of which is at fault, reported and refused on the acknowledgements the emitter retained. |
| `pool` | `pool::<K>` | Emitter | What the emitters of one named client share on a node: its connection pool, or the sign-in of a [client that obtains its own credential](#clients-that-obtain-their-own-credential). The host leased it for the emitter, as the [pooled-client service](#the-pooled-client-service) describes. |
| `domain_offsets` | `domain_offsets` | Ingestor | The offsets an ingestor's domain keeps for it: a Kafka ingestor in `DOMAIN` offset mode reads, replaces and commits them, and registers for the next change of the partitions the cluster commits for it, through `DomainOffsets`, which the contract defines. |
| `session_retirement` | `session_retirement` | Ingestor | The retirement an instance owes the broker session it resumes, which the cluster committed with the alteration that left the session holding a subscription the replacement does not declare. An MQTT topic ingestor takes it once when it opens, retires the session unless the handle says the host already did, records the retirement through `SessionRetirement` and only then subscribes, as [MQTT session retirement](#mqtt-session-retirement) describes. |
| `listener` | `listener_bind_addr` | Ingestor | The address this node's listener binds. The service returns the client's configured address, with a per-node override available to the test harness. `SYSLOG LISTENER` takes the address at `open` and uses it whenever `resume` needs to bind a socket. |
| `signaling` | `signaling_protocol::<P>` | Ingestor | The signaling protocol the host compiled for an ingestor that names one, as the shared value its connector reads. |
| `signaling` | `deliver_data` | WebSocket signaling session | Delivery of one accepted text or binary frame, including any reply the host owes on that socket. |

`PooledClientHost` hands over `dns`, `executor` and `tls_policy`, and `PartitionInspectorHost`
`executor` and `tls_policy`, through methods of the same names and with the same meaning.

The instance's end is not its stop. A stop still ends an ingestor through `close` and an emitter
through `finish` and `close`, and the token of `cancellation` is cancelled only afterwards: when the
ingestor loop that drove the instance has ended and let its host go, when the emitter's task has
ended, when either task was aborted, or when a start was abandoned after the connector had opened.
A connector therefore never cuts work a planned stop still waits for by watching the token. An
emitter's staged work needs no service of its own: the host reads `EmitterLifecycle::staged_commit`
and drives `commit`, as [Staged commits](#staged-commits) describes.

A service the host does not provide is refused with a typed `HostServiceError`, never a panic: the
node runs without its resolver, the host leased no pooled client for the emitter or leased another
connector's, the host keeps no domain offsets for the ingestor, or the compiled signaling protocol
is another connector's value. A connector reports the refusal beneath the context of the step that
needed the service: `IngestorError::Open` or `Resume` on the ingestor side and
`EmitterOpenError::Initialize` on the emitter side, which the host retries, never
`InvalidConfiguration`, which it does not. An emitter whose step failed this way shows the reason
the refusal names, such as `the node DNS resolver is not installed`.

### Declared services

A connector declares the services it reaches, beside its code. A `nervix::host_services` source
contract on a crate, module, type, trait, implementation or function lists them with a reason:

```rust
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        tls_policy,
        reason = "the Prometheus query ingestor dials through its node's resolver under the \
                  node's outward TLS policy"
    )
)]
```

Each handle is marked `nervix::value(host_handle, ...)`, and each of its public methods names its
service in a `nervix::host_service` contract. The `nervix::undeclared_host_service` diagnostic of
the [typed ratchet](./architecture-enforcement.md) refuses a call, a qualified call or a function
reference to a handle method whose service the narrowest contract of the calling code does not
list, and a call no contract covers. A narrower contract replaces a wider one instead of adding to
it, so the list beside an entity is the whole of what that entity's code reaches. The declaration
is a static contract only: at run time the host hands over what it prepared, and
[Data-Plane Concurrency](./data-plane-concurrency.md#source-contracts) owns how the rule resolves
callers and what it does not see. The handles a pooled client and a partition inspector open
through, `PooledClientHost` and `PartitionInspectorHost`, are host handles under the same rule:
each pooled client declares what its `open` reaches, the Kafka inspector declares the executor and
the Pulsar inspector the TLS policy. Harness code is outside it: a test asserts what a handle hands
over, and the fake connectors stand in for any real one, so neither declares services.

### The pooled-client service

A connector whose client pools its connections says how the client opens by implementing
`PooledClient` for its pool type: the connector kind whose `CLIENT` statement the pool serves, the
typed failure of its open, and `open`, which takes the client's resolved entries, its bounds and a
`PooledClientHost` that hands it the node's resolver, executor and outward TLS policy. MySQL,
Postgres, MongoDB and Redis implement it with the `POOL SIZE` their client declares
(`ClientPoolBounds`). A connector whose emitters share something other than connections implements it
with `WithoutPool`: the host opens and leases it in the same way, but reports no pool and no wait for
it, because its client declares no pool size.

The host opens a pool once for one named client in one domain on one node, however many local
emitters of that client start together, from the first user's resolved configuration, and keeps the
client's resource mounts with it. Before the connector sees the configuration, the host refuses an
entry or an address parameter that sizes the pool beside `POOL SIZE`. The service is one registry
keyed by client and generic over the pooled client: the composition root names the pool type of
the emitter it opens, and nothing in the host names a transport. A client another connector opened
is refused by name.

The host leases the pool before it opens the emitter, so opening the emitter performs no I/O for
it, and hands the lease over in the emitter's handle. `EmitterHost::pool::<K>()` answers with a
`PooledClientLease<K>`: `client()` is the shared pool, `checkout` awaits one checkout and publishes
the emitter's wait from the moment the pool does not answer at once until the checkout is
answered, fails or is abandoned, and `begin_wait` publishes a wait a connector bounds itself. A
checkout the pool answers at once publishes nothing. `DESCRIBE EMITTER` shows the wait, and its
duration is recorded in the emitter's pool-wait family when it ends.

Postgres, MySQL and Redis reserve a borrower place before starting the timed driver checkout. HTTP
and ClickHouse use the same admission mechanism when their client declares `MAX REQUESTS`, and
Elasticsearch and Snowflake always do, because their clients must declare it. The runtime leases one
set of request places per domain and named client on each node. The connector holds its place through
the outbound request. A dropped or cancelled operation releases its place for the next request in
arrival order. The host excludes time waiting for places from the retry clock of buffered batches.

The MongoDB driver owns a pool per server inside the shared client. It reports checkout start,
success and failure synchronously to the operation requesting the connection. The emitter scopes
these callbacks to each insert and bulk write, and calls `begin_wait` when the
operation yields with a checkout outstanding. The wait guard is dropped on success, failure or
cancellation. The scope attributes the wait to the borrowing emitter even when several emitters
share the same client and excludes the observed checkout wait from the emitter's retry clock.
The driver owns its checkout queue and connection limits.

The Postgres table emitter uses this service. The server leases the named client's `PostgresPool`
and builds the connector's typed plan with its table name, conflict action and batch limits before
calling `PostgresTableEmitter::open(plan, host)`. The emitter takes the lease from
`EmitterHost::pool::<PostgresPool>()` and prepares its writer locally. The lease publishes any
wait for a database connection. The Postgres crate configures the SQLx pool and reports insert
outcomes. The host owns pool sharing, lease lifetimes and startup retries. A failure to open the
pool keeps its typed cause in the emitter's initialization report. See
[Database Client Connection Pools](database-client-pools.md) for the operator-facing behavior.

The MySQL table emitter uses the same service. The server takes a `MySqlPool` lease for the
named client and its declared `POOL SIZE`. The typed connector plan carries the table name,
conflict action and batch limits. `MySqlTableEmitter::open(plan, host)` takes that lease from
`EmitterHost::pool::<MySqlPool>()` and prepares the writer locally. The MySQL crate configures
the driver's pool and validates one authenticated connection with `SELECT 1` when the pool
opens. Its typed open failure reaches the emitter's initialization report through the shared
service. For each bounded insert, the lease publishes any checkout wait. The write holds the
connection through row isolation and then returns it. The connector supplies the maintenance
work for a positive minimum, and the host runs it once for the shared pool. See
[Database Client Connection Pools](database-client-pools.md) for startup, waiting and maintenance.

Both drivers read the client's TLS files themselves, for each connection they open, and put their
PEM parser's error, which repeats what a damaged file holds, into their own. Each pool therefore
keeps the executor of its `PooledClientHost`. A checkout whose failure can repeat a file drops the
driver's error, looks at the files on that executor and fails with [what is wrong with
them](./errors-and-diagnostics.md#tls-files). A checkout that succeeds or fails otherwise reads no
file.

The host registers an emitter's interest before waiting for the pool to open. A cancelled startup
or a failed open releases that emitter's interest. An open failure keeps the connector's typed
cause beneath `failed to open client '<name>'`, and a waiting or later emitter can attempt the open
again. Each starting or running emitter keeps its own interest. The last release checks the count
and removes the slot in one registry update, so an emitter that has already joined keeps the pool.

If the driver needs help reaching the declared minimum, its connector supplies the maintenance
work with its validated interval. The host starts that work once per shared client and cancels it
when the last emitter leaves. The maintenance task keeps its resource mounts until it ends.

### Clients that obtain their own credential

Some clients name an identity, and the node obtains a short-lived credential for it. A `BIGQUERY`
client with `workload_service_account` is one: the node asks Google's metadata server for a token of
the machine's own identity, and with it Google's IAM service for a token of the named service
account. [Signing in to BigQuery](./emitters.md#signing-in-to-bigquery) describes what an operator
sees. These rules hold for it, and for a client that later obtains its credential in the same way:

- **One owner for each client and node.** The credential belongs to what the client shares
  (`BigQuerySignIn`, a `PooledClient` with `WithoutPool`), never to one emitter. A change to the
  client ends the shared instance with its last emitter and opens a new one, so no credential
  outlives the settings it was asked for with.
- **Asked for by the work that needs it.** An emitter asks when it checks its entity or is about to
  write. No timer and no background task renews a credential. Emitters that need one at the same
  time share one exchange. If the emitter that runs it is cut off, the next one starts its own.
- **Between two writes.** The emitter keeps the connection to its store for as long as the
  credential it was opened with may be used. Before it opens the next one, every write on the old one
  has its answer. A credential the store refuses is marked as refused, and the next attempt asks for
  a new one. A connector never repeats a write in order to renew a credential.
- **Inside the emitter's own limits.** The emitter takes its place under `MAX REQUESTS` first and
  signs in while it holds it, so local waiting uses no time of a deadline and one place is enough.
  The exchange, together with waiting for one that another emitter runs, has `timeout_ms`. The
  request that follows has its own `timeout_ms`: what a slow sign-in used up would otherwise turn a
  write into one without an answer.
- **The outcome is the emitter's.** An exchange makes one attempt at each step. What can pass by
  itself is a transient failure and follows the emitter's retry policy, with any valid
  [back-off hint](#back-off-hints). A refusal is a misconfiguration and names the identity as the
  entity that refused (`EntityVerificationError::Refused`), so an operator can tell it from a refusal
  at the table. The write that needed the credential was never made, which the connector reports as
  `NotWritten`.
- **Nothing of an answer is repeated.** The report of a failed step keeps the HTTP status and the
  reason code the service documents, and drops the rest of the answer. A service can also end an
  HTTP/2 connection with a text of its choice, which an HTTP client's error repeats: the report
  keeps the reason code of that ending alone. The credential is held in storage that is cleared
  when it is dropped, and neither its type nor the request that carries it prints it.
- **Each step is recorded once** through `EmitterHost::begin_sign_in`, which yields one
  [sign-in attempt](./metrics-and-observability.md#sign-in-attempts). Dropping the attempt unanswered
  records it as transient. The composition of an emitter whose client signs in creates the metric
  children with `register_sign_in` before it leases the client. A request only records through them,
  so one without them ends the process.

The credential of the first step may only go to the identity service, and the credential of the
second only to the store. The declaration therefore decides where such a client may connect:
`SignInMethod::validate_endpoint` admits Google's own origins alone, and the schema excludes
`tls_ca_file`, so no statement can name another receiver or vouch for one. `CREATE` and `ALTER` apply
this before the commit.

### Host test fixtures

`nervix-connector-fake` is a test harness outside the product layer order and a server
dev-dependency. Product code never names it. It implements the broker and paced ingestor
boundaries and the record, mapped-row, row-request and HTTP-request emitter boundaries. Its
family kinds use the vocabulary's existing entity declarations; it introduces no connector
kind or Plexus statement. `FakeEntityIngestor` is the scripted ingestor of any one entity a
connector serves, so a test observes what a host makes of that entity's own declaration.

`FakeIngestorHost` and `FakeEmitterHost` put scripted services behind the two host handles. A test
gives its host exactly the services its connector takes, such as a resolver, an executor, a TLS
policy, domain offsets, a compiled signaling protocol or declared events, and a service it left out
is refused as a node without it would refuse. Their observations show what the connector did through
its handle: the status it published and withdrew, the errors it reported, the events and read-ahead
drops it recorded, and, for an emitter, readiness, payload measurements, sign-in attempts and
general errors. Each host ends its instance on request, which cancels the token its handle hands the
connector. `FakePooledClient` and `OtherFakePooledClient` are scripted pools of two connectors that
open through the pooled-client contract, and `FakePooledClientWaits` records the waits a lease
publishes. The fake connectors keep the handle they were opened with, and the fake ingestor
publishes its failed resumes and reads through the handle it is driven with when a test scripts it
to report its own connection. A test builds a `PooledClientHost` or a `PartitionInspectorHost`
itself from the services it gives the handle, because neither handle hides a host type behind it.

`DamagedKeyFile` is a made-up private key in a file a copy mistake damaged, in each way that makes
the PEM parser's own error repeat what it read. A connector's test names such a file where a client
names a TLS file, and holds the refusal to naming the damage and to showing nothing of the key: in
any rendering, in any cause or attachment, as text or as the numbers of its bytes.

Finite publish scripts fail on an unexpected extra call. Repeating answers are explicit.
Scripts distinguish accepted, rejected and unanswered members, infrastructure failures and
typed retry hints. Queued and channel input retain message positions, ordered headers and
typed metadata. Channel reads use the host's cancellation handle and detect a future dropped
before its read completed. Resume, settlement and lifecycle scripts preserve the same host
ordering assertions as the local fixtures they consolidate.

Observations retain the complete current contract values: record identities, admission times,
keys, groups, headers, payloads and HTTP request bodies. Mapped-row observations share Arrow
columns and retain column names and selected row order. Payload preparation and row-request
preparation run through the real host adapters, as do staged writes and commits. A failed
commit retains its staged work and acknowledgements until a successful commit.

A public graph scenario can explicitly observe an emitter's construction count. The cold
composition boundary records an attempt only for an emitter that the scenario armed, across the
nodes sharing its injector. The scenario checks this count alongside actual publication and
acknowledgement; the observation supplies no connector, publication answer or retry decision.
Its keyed counter ends with that scenario and is absent from ordinary builds.

The fake's channels, synchronization and ownership come from `nervix-primitives`; the server's
Shuttle and Loom features propagate through its dev-dependency. Host unit tests check policy
and value retention. Its shared assertion logs serialize one synchronous observation update
per callback, with guards released before waiting. Recurring contract implementations declare
that bounded harness coordination beside their methods. The registered host Shuttle checks
explore the production owners
against scripted boundaries. These checks establish host behavior only. Driver confirmation,
external delivery and transport-specific cancellation still need the real integration's
owner tests and public scenarios. The fake adds no product synchronization protocol and does
not change the applicability of the lifecycle Deloxide lanes.

## Declared host policy

A host has to know a few things about an entity before it can run one: which nodes run it, which
loop drives it, when its intake leaves its ingest group, whether it dials through the node's
resolver, and which input an emitter takes. Each entity declares them once in the vocabulary, beside
its other [capabilities](#entity-declarations), and one composition path on each side reads that
declaration through the connector's `KIND`. No start plan, composer or host loop states any of it
again, and pairing an entity with a loop or an input its declaration does not name fails to compile.

### Ingestor host policy

Every ingestor entity declares how the host runs all of its ingestors, and the generated
[capability matrix](./connector-capabilities.md) renders that declaration.

| Part of the policy | What it says |
| --- | --- |
| Execution | Whether the node a unit is scheduled on runs it, or every live node, because each binds a listener of its own: `HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT` and `SYSLOG LISTENER`. |
| Drive | Which host loop drives the connector: the broker loop reads one batch after another, the paced loop polls on the statement's `EVERY`, this node's listeners hand each request over on its own path, or application sessions submit batches. |
| Flush of a read intake | When an intake the graph acknowledges nothing for leaves its ingest group: with the group, once it is full or idle, after every intake, as for `WEBSOCKETS CONNECTION`, or after every intake of a mode that acknowledges, as for `MQTT TOPIC`. An acknowledged batch dispatched as it is read is always a group of its own. A request is one too, and so is each intake batch of a poll. What a pause retained leaves its group as an intake nothing is acknowledged for does once it is replayed, and at the latest before the next acknowledged batch; each intake batch retained from a poll is a group of its own again. |
| First poll and intake batch | Whether a polled entity's first poll is due as soon as its cadence binds (`HTTP REQUEST`) or one period later (`PROMETHEUS QUERY`), and the most messages of one poll that enter the graph together, which the host lowers to the rows one ingest group holds on its node. |
| Node resolver | Whether the connector resolves every host it dials through its node's resolver. A node that runs without one refuses the start before anything of such a connector runs. |

Two parts of how an ingestor runs follow from other declarations instead of being stated again.
What becomes of input the broker loop takes in while its ingestor is paused follows from the
entity's quiesce modes: where the entity declares `BUFFER` or `DROP`, the loop keeps reading and
that input passes through the ingestor's quiesce control, and where the entity only suspends, the
loop reads nothing further and what it had already read is dispatched, never dropped. A poll's
messages, a request and a session's batch always pass through the control. How many units an
ingestor runs follows from its declared instancing and the count its statement writes.

No entity declares what happens when the node has no place for an intake: every intake waits for
one, as [Ingestor boundary](#ingestor-boundary) describes.

Unit tests compose the scripted connector of every entity through the production path and hold each
one to its declaration: the intake it runs with, what a pause makes of input it had read, its wait
for a place, the resolver it needs and the instant of its first poll. Registered Shuttle checks
compose units of each read policy and explore a pause that meets the read, the dispatch and the
replay.

### Emitter host policy

Every emitter entity declares the form of its body: `ENCODE USING`, `ENCODE USING` or
`WITHOUT BODY`, `VALUES`, or native output. The emitter composition path prepares the matching input
for its connector before anything of the connector opens: records the host encodes with the codec,
requests whose body is the codec's bytes or nothing, mapped rows, or the mapped rows a connector
prepares its requests from. A plan that prepares another input than the body its entity declares
fails to compile, and so does pairing a connector with the input of another family. Native output
needs no codec: the server's client consumer encodes Arrow IPC from the projected columns itself.

The entity's other declarations reach the host the same way: its instancing, `Single { reason }` or
`Instances`, its batching legality, the publishing modes a statement may name, and whether a
transfer of several messages can break partway. A pooled client belongs to the host: the composition
root names the pool type of the emitter it opens and leases the pool before `open`, as
[The pooled-client service](#the-pooled-client-service) describes.

## Plans and the composition root

Planning decides everything a statement says and hands the host a typed plan made of vocabulary
types. A plan names no connector implementation crate's type: connector declarations, vocabulary,
language and decisions depend only on driver-free declarations (`nervix::connector(declaration)`),
the vocabulary and the shared contract, and the compiler refuses any reference from those layers to
a crate declaring `nervix::connector(implementation)`, through a renamed import or a type included.
Validation and the planners read acknowledgement, gathering and retry durations with the same
checks, and a plan carries the values those checks produced. The capabilities planning checks are
the entity declarations of the vocabulary, while client keys, emitter `PROPERTIES` names and closed
`VALUES` names come from each connector's `ConnectorDefinedNames`.

The server is the composition root and the only crate that names every connector driver crate. As
it opens a unit, it converts the unit's leaf plan into the connector's own plan, once, and constant
assertions beside each conversion match the connector's `KIND` to the entity the plan constructs
and assert that the implementation's `ConnectorDeclarations::DEFINED_NAMES` equals its connector's
declaration (`const_eq`).
Registered Bolero properties hold the conversions to the values the operator declared: the plan a
Kafka, Pulsar, RabbitMQ, MQTT, NATS stream, SQS, ZeroMQ, Iceberg, Postgres, MySQL, MongoDB,
ClickHouse, Snowflake, OTEL, HTTP or Sentry connector opens with reads back as its declaration, with
its windows, durations, byte counts, external names and ordered options unchanged.
[Execution Plans](./execution-plans.md#typed-contents) describes how one revision carries the plans.

### Implementation declarations and composition

Each connector crate exposes one concrete implementation and configuration per entity in an entity
module: for example `kafka::topic::KafkaTopicIngestor` and `KafkaTopicEmitter`, Redis `pubsub`,
Syslog `listener` and `collector`, and ZeroMQ `pull` and `push`. An implementation does not select
its entity with a mode flag. OTEL exposes `OtelLogsEmitter`, `OtelTracesEmitter` and
`OtelMetricsEmitter` with distinct configurations; only their private OTLP encoder shares
signal-dependent encoding and transport.

`IngestorConnector::KIND` is the concrete ingestor's compile-time vocabulary declaration.
`EmitterLifecycle::kind()` returns the emitter's declaration through the object-safe lifecycle
contract; concrete emitters expose the same declaration as `KIND`. Every ingestor, emitter,
`PooledClient` and `PartitionInspector` also implements `ConnectorDeclarations`, exposing its
connector's `DEFINED_NAMES`. The server's conversion of each leaf plan, pooled-client lease and
partition inspector contains constant assertions matching the concrete `KIND` to the entity the
plan constructs and matching `DEFINED_NAMES` to the connector's driver-free declaration.
A mismatched kind or declaration fails compilation. One exhaustive match on each side selects the
leaf plan a variant carries; the assertions check its declared identity, while owner tests and
public scenarios verify its behavior.

Each implementation declares `nervix::connector(implementation)` and `nervix::input(plans)` at
its crate root, which keeps it out of connector declarations, vocabulary, language and every
decision, as [Plans and the composition root](#plans-and-the-composition-root) describes.
Implementation code reads client settings exclusively through `ClientConfigReader` and declared
`ClientConfigKey` constants from its declaration crate (`nervix::undeclared_client_config_read`
refuses direct `ClientConfigEntry::key` inspection or destructuring and ad-hoc `ClientConfigKey`
construction). Composition converts the vocabulary and parsed settings of each leaf into the
connector's own configuration.

Every unit then takes the same steps, in the same order. An ingestor unit's path takes the typed
acknowledgement policy from its plan, refuses a node without the resolver its entity requires,
renders the client it reads through with its templates and resource mounts, prepares what its
connector reaches on this node beyond the shared services, converts its start plan to its
connector's plan, opens the connector, and pairs it with the host loop and the intake its entity
[declares](#ingestor-host-policy). Preparing those services refuses a node that does not originate
the domain offsets a unit keeps its positions in. A plan that pairs its entity with a loop the entity
does not declare fails compilation. An emitter's path prepares the input the host hands the
connector, which is its codec, its request body or its compiled `VALUES` columns, takes the handle
with the lease of a client its entity shares, converts its start plan to its connector's plan, opens
the connector, and pairs it with that input. Either conversion can refuse a plan its connector could
never open with, before anything of that connector opens.
A plan that prepares another input than the body its entity declares fails compilation too.
A step that fails ends the composition before the next one runs, and an ingestor unit is registered
only after the last, so one that cannot start leaves nothing running.

A leaf plan supplies only what its statement decided and what is particular to its connector: the
client it reads through, the domain offsets or compiled signaling protocol its connector reaches, the
input its connector takes, and the conversion itself. It states nothing of how the host runs it.
One owner serves the domain offsets of every unit that keeps its positions in its domain,
`runtime::ingestors::domain_offsets`: a leaf plan names the topic, the instances and the originating
node, and that owner provides the service behind the connector's handle and keeps the originator the
running unit commits through. Neither the composition path nor a running unit's registration names
the connector those offsets belong to, and their failures name it from the entity the unit's
statement declares.
Rendering a client for the unit that connects is one function on both sides, which names the unit's
index only for a connector whose clients render it. The MQTT ingestor's connector compares the
sessions of all its instances, so its node renders every instance once and shares that rendering
between the units it runs.

The HTTP connector crate implements the paced `HTTP REQUEST` ingestor and the outbound
`HTTP REQUEST` emitter. It interprets their typed client and entity plans, shares declared-header
and client-transport rules between them, and owns their physical HTTP exchanges. The host schedules
polls and admits their results, prepares emitter bodies, and owns graph routing, acknowledgements,
retry scheduling and drain. The `HTTP ENDPOINT` ingestor is instead a concrete, server-owned
listener: accepting an inbound request is a host intake boundary, not a third entity in the HTTP
connector crate. The [HTTP emitter architecture](./http-emitter-architecture.md) traces these
layers for an outbound request.

## The shared request intake

Three ingestors read nothing by themselves. `HTTP ENDPOINT` and `WEBSOCKETS ENDPOINT` serve the
requests and frames this node's listeners accept, and `CLIENT PRODUCER` serves the batches
applications submit through their sessions. Each declares a request or session drive in its
[host policy](#ingestor-host-policy), implements the ingestor contract as a server-owned request
connector, and opens through the ingestor composition path like any other ingestor. The host's
request loop runs it and owns the unit's task, its exact readiness, its bound routes, its allowance
and its stop.

Every request, frame or batch enters the graph through one host intake, `RequestIntake`, which the
unit binds once: the ingestor's bound routes, arrival filter and timestamp source, its branch
senders and its quiesce control. A request is admitted through that quiesce control and runs
through the filter and routes as an ingest group of its own, under an acknowledgement root of its
own, so each sender learns the outcome of its own request or batch and of no other. Each transport
keeps what is particular to it. An endpoint decodes its body or frame with the ingestor's codec and
keeps its request lifetime, its deadline and its retained requests. The client producer endpoint
keeps its attached producers, their turns in the shared acknowledgement window and their negotiated
limits; its rows enter as the Arrow batch the session carried, validated before decoding, with the
producer's authenticated user as `metadata.user`.

The client consumer is the emitter side of client I/O. It opens through the emitter composition
path, keeps the batches it offers consumers as payloads the host retains, and resolves each source
row only after the application's acknowledgement or a route-level message error, as
[Emitter boundary](#emitter-boundary) describes.

The server endpoint intake and client ingestor entries of
[Integration-specific boundaries](#integration-specific-boundaries) record each transport's own
rules. [Client Ingestors And Emitters](./client-io-architecture.md) follows client I/O from the
session to the graph, and [Data-Plane Concurrency](./data-plane-concurrency.md#client-ingestor-endpoints)
owns the producer endpoint's turns and fences. A registered Shuttle check drives the production
intake with an HTTP request and a client batch at once and holds each to its own acknowledgement.

## Connector hygiene standard

The following standard applies to each connector crate, its declarations, and the server paths
that compose and report it. It also applies when another feature adds or changes one of those
paths.

- **One source for names.** The vocabulary's `ConnectorKind` display supplies connector names;
  ingestor and emitter entity names come from their vocabulary declarations. Configuration errors,
  transport and HTTP-client labels, metrics, logs, dataflow identifiers and `DESCRIBE` output
  derive their names from those sources. A required namespace or prefix is derived once and
  reused, rather than introducing another spelling or case table. The contract's lookup of a
  required client key, `client_config_value`, takes the client's `ConnectorKind`, so a key a
  client leaves out is reported under that display; an endpoint's dispatch diagnostics name the
  connector its `EndpointType` serves; and a dataflow graph's external nodes are named by the
  referenced model kind, or by `ConnectorKind::Client` for the applications a client ingestor
  serves. Protocol field names and external configuration passed through to a driver retain their
  external contract.
- **Typed causes until reporting.** A connector owns semantic error enums using `thiserror` and
  propagates context with `error-stack`. Preserve a driver's typed error beneath the connector's
  operation context instead of replacing it with its `Display` text. A cause that Nervix can
  classify is a typed variant, not a free-text `reason` or `Result<_, String>`. Text received as
  part of an external protocol remains external data; it does not replace an available typed
  cause. Render a report only at the boundary that presents it, retaining the cause for callers
  that must decide whether to retry, reject a record or fail a start. Sensitive payloads and
  credentials stay out of rendered diagnostics.
- **Annotations describe the actual outcome.** A `nervix::error_boundary(outcome|library, ...)`
  contract belongs on the exact error type or return contract it classifies, with a reason
  describing that path. An annotation may call a result a record rejection only when the
  implementation actually returns that record's rejection. A failed connection, refused start
  or failed request is not made record-specific by its annotation. [Errors And
  Diagnostics](./errors-and-diagnostics.md) owns these classifications and reporting boundaries.
- **Unit tests exercise the owning paths.** Cover each implemented publish path, window or batch
  algorithm, header and metadata mapping, and acknowledgement operation through its production
  owner. Include successful delivery and the supported rejection, transient and unanswered
  outcomes, partial confirmations, ordering and bounds where the path has those states. Exercise
  ingestor polling, reads and close when the connector owns them, and an emitter's finish where its
  client can hold records once a publish returns. A path the connector does not
  implement needs no fictional test. Unit tests complement the public Cucumber scenarios and
  concurrency checks required by the behavior; they do not replace them.
- **Properties cover encodings and measures.** Each connector-owned encoding or encoded-size
  measure has a bounded Bolero property over valid current values, registered in
  `tests/bolero-targets.toml` for ordinary and fuzz execution with its source-adjacent corpus.
  Lossless conversions compare the complete original value; size properties compare the measure
  with the exact production encoding, including headers and framing that count toward the limit,
  and exercise the limit boundaries. Lossy or one-way mappings assert their declared contract.
  A crate using a shared encoding or measure exercises that shared owner rather than copying
  its implementation. [Property Testing And Fuzzing](./property-testing-and-fuzzing.md) owns
  registration, budgets, execution and retained failure evidence.

A connector change keeps this chapter and the relevant ingestor or emitter manual current, runs
`just validate` and the focused checks for its changed paths, and leaves the architecture ratchet
at or below its baseline. Documentation changes also run `just book`. Execution-mode evidence
follows the changed protocol or lifecycle, as [Data-Plane
Concurrency](./data-plane-concurrency.md) describes; changing labels or documentation alone does
not introduce a synchronization claim.

The RabbitMQ publication benchmark invokes the public queue emitter against an explicitly
provisioned broker, with bounded write sizes and an exact external message-count check outside
timing. Its driver controls isolate the channel round trip from enqueue completion; neither
control replaces the production delivery contract. The benchmark guide under `benches/README.md`
defines its measurement boundaries and commands. Qualification records distinguish these write
costs from full-graph throughput, flush latency and memory measurements.

Before closing a connector epic, review changes landed from parallel work for additional name
sources, free-text causes, inaccurate boundary annotations, and publish, mapping, batch or
acknowledgement paths missing their unit or property coverage, and hold them to the
[delivery review](#delivery-review) below. Record the review, evidence and any compliance tasks on
the owning ClickUp epic and tasks. Implementation reports and temporary audit findings are not
repository documentation.

## Connector delivery standard

A connector loses, duplicates or stalls nothing beyond what its declarations state. The following
standard applies to each ingestor and emitter, its declarations, and the host paths that drive it,
including a path another feature adds or changes. Each rule names the section that owns its detail.

- **Declarations state what the transport gives.** Every ingestor entity declares its position
  class, what its positions still mean once their connection is gone, and its acknowledgement
  confirmation, how far its transport has confirmed them once acknowledging returns. An ingestor whose
  client returns before its transport answers declares that weaker confirmation rather than
  reporting one it did not get. The host handles each class once after a lost connection: it
  retries a `replayable` ingestor's rejection before reading again, discards and counts the pending
  positions of a `broker_redelivered` ingestor, and keeps nothing for an ingestor of class `none`; see
  [Ingestor boundary](#ingestor-boundary).
- **Progress follows confirmation.** `acknowledge` returns once the transport has confirmed the
  positions as far as the entity declares, or with a typed acknowledgement failure. The host reports
  a batch's progress and releases its work only then, so a drain, an ownership handoff and a
  graceful stop wait for that confirmation within their deadlines; see
  [Confirmed acknowledgements](#confirmed-acknowledgements).
- **A codec's refusal is consumed once.** A payload its codec refuses leaves its batch as a decode
  rejection, which the ingestor's own error arms handle, and in an acknowledged mode its position is
  acknowledged with the batch's other positions, once what the arms send of it is accepted, instead
  of being presented again. A
  refusal for room judged nothing and stays a retry; see
  [Decode Rejections](./errors-and-diagnostics.md#decode-rejections).
- **A cancelled read keeps what it took.** The host awaits every read it starts, and a read it
  cancels ends with every message it had already taken, which the host takes in; see
  [Interrupted reads](#interrupted-reads).
- **Every emitter finishes.** `finish` has no default. It sends what the emitter's client still holds by
  the deadline the host gives it, or reports what it could not send; see
  [Finishing an emitter](#finishing-an-emitter).
- **A brokered emitter never resends what its broker confirmed.** A record emitter that awaits its
  broker's answers in `MODE ACK` does so through the contract's `ConfirmationWindow`, which settles
  every answer already given before a failure ends the publish. The RabbitMQ emitters read theirs from
  the window as a group, every answer already given included, and settle them together, because one
  confirm can carry another message's return; see [Emitter boundary](#emitter-boundary).
- **A transfer that breaks partway follows its statement.** An emitter entity whose transfer
  carries several messages without an answer for each declares whether that transfer can break
  after part of it was written, with its transfer unit and the modes and client transports where it
  can. Its connector reports exactly the records such a transfer at least partly wrote, and only the
  statement's `ON LOST IN FLIGHT` settles them: no connector, host default or fixed rule resends,
  confirms or fails them on its own. An entity refuses the clause only where none of its transfers
  can break partway; see [Transfers that break partway](#transfers-that-break-partway).
- **A driver sends nothing again that its entity does not declare.** A request a driver would send
  again by itself after writing any of it, beneath the host's `RETRY POLICY`, is turned off in every
  client Nervix builds whose settings the operator cannot reach, as in the shared [HTTP
  client](#http-client-transport) and the Iceberg clients. A request a connection pool moves to a
  fresh connection before writing any of it reached no server and is not sent again. A driver retry
  that turning off would make worse is kept and stated with its bound in the entity's driver limits,
  as the Redis command pool's retry of a failed connection open within `connect_timeout_ms` is. A
  resend the operator configures through the client's pass-through driver options, such as
  librdkafka's resends or a MongoDB connection string's `retryWrites`, keeps the driver's default,
  and the entity's driver limits and manual state that default, what it can duplicate or reorder,
  and the option that changes it.
- **Every buffer and every wait is declared with its bound.** The deadline keys keep one meaning,
  no driver call parks an asynchronous worker, and each deadline key an entity's waits name has its
  stalled-peer scenario. A change adds no unbounded buffer and no wait that only a stop ends; one
  that already exists stays declared unbounded until its connector bounds it. See
  [Bounds and deadlines](#bounds-and-deadlines).
- **A delivery defect is reproduced before it is fixed.** A fix for a lost, duplicated or stalled
  delivery starts from a reproducer that fails because of the defect: a public scenario through the
  connector's real transport, and a Shuttle check over the production owner where the defect is an
  interleaving.

The generated tables of this chapter list each ingestor entity's position class and acknowledgement
confirmation, the generated capability matrix shows where each emitter entity's transfers can break
partway, the capability inventory names each entity's stalled-peer scenarios, and the Shuttle
checks of broker ingestor reconnect, confirmation, refused payload confirmation and read
interruption, and of the brokered emitter confirmation window, hold the host's protocols for these
rules; see [Protocols and their checks](./data-plane-concurrency.md#protocols-and-their-checks).

The wide-columnar NATS delivery scenario checks all 32,768 sequence values and repeated headers
through the real broker, on one node and across explicit ingestor-to-relay and relay-to-emitter
remote hops on three nodes. Its observing client retains receipt counts and subject-labelled
driver-event diagnostics; an ingestor sent counter alone does not confirm broker delivery. The
[broker observer contract](./integration-test-lifecycle.md#broker-observers) owns those diagnostics,
their bounds and the unchanged sequence deadline.

### Delivery review

A change that adds or alters an ingestor or emitter entity, or a host path that drives one, checks that:

- each ingestor entity declares the position class and acknowledgement confirmation its transport
  actually gives;
- a read the host cancels returns every message it took;
- a payload its codec refuses becomes a decode rejection rather than failing its whole batch;
- each emitter answers `finish` for what its client can still hold once a publish returns, and a
  brokered emitter in `MODE ACK` awaits its broker through the `ConfirmationWindow`;
- an emitter entity whose transfer carries several messages without an answer for each declares
  whether it can break partway, its transfer unit and the modes and client transports where that
  holds, and its connector reports exactly the records such a transfer wrote;
- every request a driver sends again by itself after writing any of it is turned off, or declared
  in the entity's driver limits with its bound, what it can duplicate or reorder, and the option
  that changes it;
- the entity [declares its failed answers](#failure-and-observation), reports local refusals
  through the [typed helpers](#typed-local-rejections) and sends any [back-off hints](#back-off-hints)
  through the shared path.
- the entity uses the [shared retry cadence](#retry-cadence) and follows the
  [provisioning and verification rules](#verification-of-provisioned-entities).
- any [row-store encodings](#row-store-encodings) and [header models](#header-models) describe
  the production implementation and appear in the generated manual tables.
- the [bounds review checklist](#review-checklist) holds;
- a new host protocol on these paths has a Shuttle check over its production owner.

## Name resolution and outbound connections

The node loads and validates one `nervix-dns` resolver at startup, and every integration below
connects through it. [Name Resolution](./name-resolution.md) owns that resolver: its
configuration, answer order, cache and TTL bounds, lookup budgets and failures, the dependency
features that select it, and the drivers that still resolve by themselves. The sections below own
how each integration connects through it, and how the shared HTTP client transport dials,
negotiates and bounds a connection.

### DNS for HTTP and Iceberg

The HTTP polling and Prometheus ingestors and the HTTP request, Sentry, OTEL HTTP, Elasticsearch,
Snowflake and Iceberg emitters take the resolver from their
[host handle](#host-handles-and-declared-services). The shared `HttpClientConfig` installs it on
the Reqwest 0.13 clients of HTTP polling, Prometheus, Sentry, OTEL HTTP, Elasticsearch and
Snowflake. Their shared TLS trust and identity follow
[HTTP client transport](#http-client-transport), as HTTP request emission does. The HTTP request
emitter resolves each request's target host, or its client's declared proxy's host, itself, as its
[request transport](#emitter-boundary) describes. Iceberg REST uses a separate Reqwest 0.12 client with that same resolver. Iceberg object
storage uses OpenDAL 0.58 with a Reqwest 0.13 client that the connector builds with the node
resolver and installs as the HTTP transport of each operator's `OperationContext`. Every
operation receives that context, and the S3, GCS and Azure signers send the HTTP calls of
OpenDAL's credential providers through its transport too. The object-store client's optional
`timeout_ms`, read through `ConfiguredDeadline`, sets both the operation and I/O timeout of the
OpenDAL operator, including credential HTTP calls, name resolution, connection and TLS. Without
the key, metadata operations (stat, directory creation, rename and presign) allow 60 seconds, and
reads, writes, lists, copies and deletes allow 10 seconds.
Each of the two Iceberg HTTP clients receives the rustls configuration that the shared
`RustlsClientConfigProvider` builds from its own client's entries. It holds the bundled WebPKI roots and the
platform's native roots with the client's `tls_ca_file` added, and the identity of its
`tls_cert_file` and `tls_key_file`. The Reqwest 0.13 object-store client takes its configuration
from the S3, GCS or Azure Blob client, and it serves both OpenDAL's object requests and its
credential providers' HTTP calls. The Reqwest 0.12 catalog client takes its configuration from the
ICEBERG_REST client. The emitter builds both configurations when it opens, under the rustls
provider the host installed or AWS-LC when the host installed none. An unreadable or invalid file is
therefore an open-time configuration failure, with the client it belongs to and the provider's
typed TLS cause beneath it. The three Iceberg backends keep their
S3, GCS, and Azure property mappings and commit boundary. One operator is initialized from the
emitter's location and the initial table's effective storage properties. Table metadata refreshes
retain that table's `FileIO` and its initialized storage, so later object calls reuse the operator;
an object URL for a different storage root is refused. OpenDAL's credential providers keep their
own credential refresh. Storage calls make one attempt: the emitter host owns retry pacing, and
neither an OpenDAL retry layer nor the HTTP client's retry policy multiplies that attempt. Catalog
requests make one attempt too: the Reqwest 0.12 catalog client's retry policy is off, although that
client speaks HTTP/1.1, where the policy never sends a request again.
An Azure location's host names the Blob service for `wasb`/`wasbs` and the Data Lake service for
`abfs`/`abfss`, and the emitter checks that service and the container before `@` when it opens.
Object requests for every Azure scheme go to the account's Data Lake endpoint, which the connector
derives from the location's account and suffix, over HTTPS for `wasbs` and `abfss` and plain HTTP
for `wasb` and `abfs`, with the location's container as the file system. They use the same node
resolver and storage-client operation deadline described here.
The standalone OpenDAL S3 `detect_region` helper constructs its own client, but
Nervix does not call it; S3 operator construction requires its configured region or the driver's
environment policy.

No client Nervix builds ever initializes Reqwest's default Hickory resolver: each replaces it with
the node resolver before its first request. That default could choose a public name server if
reading system DNS configuration failed. A bad node resolver configuration therefore fails node
startup, while a lookup failure reaches the existing ingestor or emitter failure path. Request URLs, HTTP
authority, proxy behavior, TLS verification, custom trust and identity, and connection pools remain
with the HTTP client. A client's `timeout_ms` includes DNS resolution, connection setup, TLS and
response handling; the resolver's own 30 second ceiling only bounds clients without a shorter
request timeout, which includes the Iceberg REST client. DNS failures use the host's existing retry
policy and do not create application-level probes or acknowledgements.

### HTTP client transport

An `HTTP CLIENT` means the same transport whichever statement uses it, and three owners hold that
one contract:

- The shared `HttpClientConfig` in `nervix-connector` builds every Reqwest client an HTTP-speaking
  connector sends through: HTTP polling, Prometheus, Sentry, OTEL HTTP, Elasticsearch, Snowflake and
  the sign-in of BigQuery. Such a client resolves names through the node resolver, never reads
  `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` or their lowercase forms, follows no redirect
  by itself, bounds each request by the client's `timeout_ms` where the client sets it, and presents
  the client's TLS trust and identity. A connector whose wait does not end with one exchange takes
  the client without that bound and applies the deadline itself: HTTP polling, whose response body
  may go on arriving, and Snowflake, whose statement can take several requests. A connector that
  declares `connect_timeout_ms`, as Elasticsearch and Snowflake do, hands that deadline over as
  well. Name resolution, every address attempt and the TLS handshake of one new connection share it.
  It sends each request once. Reqwest's own policy, which would send a request again after an
  HTTP/2 `REFUSED_STREAM` or graceful `GOAWAY`, is off, so the refusal fails the attempt and the
  connector's retry policy decides about the next one. The connection pool beneath still writes a
  request on a fresh connection when the reused connection it chose closed before any of the
  request was written; that request never reached the server, and Reqwest offers no way to turn
  that choice off.
  It obtains its preconfigured rustls client from `RustlsClientConfigProvider`, the same owner the
  HTTP request emitter uses: bundled Mozilla roots plus native roots, with every certificate in
  `tls_ca_file` added and the optional paired client certificate and key. An empty native store
  does not prevent client construction. The HTTP builder advertises HTTP/2 and HTTP/1.1 through
  ALPN; passing a preconfigured TLS client must not drop protocol negotiation.
  Reqwest's `gzip`, `deflate` and `brotli` features, which the OTEL connector selects and Cargo
  unifies across the server's build, make such a client ask for those encodings with
  `accept-encoding: gzip,deflate,br` unless its request writes that field, and decompress a
  response whose `content-encoding` is exactly one of them, removing that field and
  `content-length`. A connector crate built on its own, as its unit tests are, does neither unless
  it selects such a feature itself. The Snowflake crate selects `gzip`, because Snowflake sends
  the later parts of a result compressed.
  It also reads the one proxy a client declares with its `proxy` key, as a `DeclaredProxy`: a
  Reqwest client sends every request through it, and the HTTP request emitter's own transport reads
  the same declaration. Prometheus, Sentry, OTEL HTTP, Elasticsearch and Snowflake declare neither
  `proxy` nor `follow_redirects`, so their clients use no proxy and follow no redirect.
- The HTTP connector's redirect rule decides, for polling and emitting alike, whether a redirect
  answer repeats its request: only when the client declares `follow_redirects = true`; only for a
  `301`, `302`, `307` or `308`, or a `303` to a `GET` or `HEAD`, which asks for the retrieval such a
  request already is; only when the answer carries exactly one `Location`, which resolves against
  the answered request's URL to that request's origin, the same scheme, host and port, without user
  information; and at most 10 times for one request, the limit
  `CreateClientHttp::TRANSPORT` declares. The request is repeated unchanged: the same method,
  headers and body, at the `Location` without its fragment. Any other answer is the response, as it
  is for a client that does not opt in.
- The HTTP polling ingestor and the HTTP request emitter each send the repeated request
  themselves, so a request and the redirects it follows share its one `timeout_ms`: polling gives
  each request what is left of it, and the emitter starts each request's `OperationBudget` from
  what is left.

Through a declared proxy, the node resolves only the proxy's host. An `http` target is sent to the
proxy in absolute form, and an `https` target tunnels through it with `CONNECT`, after which TLS
verifies the configured host; an `https` proxy is itself verified with the client's trust and
offered the client's identity. User information in the proxy URL is percent-decoded and sent as
`Basic` `Proxy-Authorization` credentials to the proxy alone. For the emitter, a proxy it cannot
reach and a tunnel the proxy refuses are infrastructure failures of the attempt, as any other
connection failure is.

A failed poll's report names its status or Reqwest's error without the request's URL, and never
the endpoint's path or query, a request header value or a response header. The emitter's attempt
failures likewise never name an evaluated target, a header value, a body or the proxy's
credentials.

### DNS for RabbitMQ

Every RabbitMQ ingestor and emitter also takes the node resolver from its host handle: an ingestor
instance each time it connects, and an emitter once, when it opens. The connector reads the client's
`addr` as an AMQP URI and takes its host from the URL grammar, because Lapin's own grammar
substitutes `localhost` for an IPv6 literal host and for an address that names no host. One owner
reads the address before a client is committed, when an emitter opens and for each connection of an
ingestor instance: it refuses an address whose scheme is not `amqp` or `amqps`, that names no host
or that names port 0, leaves the credentials, virtual host and query options to Lapin's grammar, and
never repeats the address in a refusal. Opening an ingestor or an emitter connects nothing. A resume
that needs a transport opens the connection, the first as well as every later one, and every
connection resolves that host again through the node resolver. A literal IPv4 or IPv6 address is its
own answer. The connector tries the answers in resolution order, each within an equal share of what
remains of the client's `connect_timeout_ms`, 30 seconds by default, and for `amqps` completes the
TLS handshake within what is left. The handshake verifies the broker certificate against the host
`addr` names, whichever of its addresses was dialled, trusting the platform roots and the client's
`tls_ca_file`, and presents the client certificate chain and private key of `tls_cert_file` and
`tls_key_file` when the client names them. The RabbitMQ client declaration permits each TLS file key
only when `addr` uses `amqps`; authored and rendered configuration cross this shared schema check
before file inspection and commit. Its typed refusal names the key and required scheme without the
address or path. The certificate/key pairing rule also applies. An ingestor instance reads those
files for every TLS connection before it dials, and an emitter once, when it opens, for every
connection it opens later. Either refuses a damaged identity file, or one that holds no PEM
certificate or private key, there rather than in the handshake. A CA file the handshake's TLS stack
refuses is parsed after that refusal, to name [its damage](./errors-and-diagnostics.md#tls-files):
the stack reads some files the parser does not. The connector then hands the established transport
to Lapin through
`Connection::connector`. Lapin's own reconnection stays off, so it asks that hook for a transport
exactly once and runs the AMQP handshake over it, within what remains of the same budget. The
ingestor then opens its channel, sets its prefetch window and starts its consumer, and the emitter
opens its channel, selects publisher confirms under `ACK` and, when the host verifies it, looks up
its queue or its exchange, within the rest. `connect_timeout_ms` therefore bounds every step before
the entity is ready, and a step that runs out of it is reported naming the key and its bound. The
URI's `connection_timeout` query parameter has no effect.

Lapin's `hickory-dns` feature is deliberately not selected. It resolves through one process-wide
async-rs resolver built on first use from the host's `/etc/resolv.conf`, which ignores the node's
resolver configuration, hosts snapshot, lookup budget and concurrency bound. That resolver also
keeps name-server connections whose tasks ran on the Tokio runtime of its first lookup, so a later
runtime inherits connections of one that may have stopped. `just validate-dns-dependencies` keeps
the feature off in the isolated RabbitMQ connector and in the server, and checks that Lapin's TLS
stays on AWS-LC.

A failed connection is a `RabbitMqConnectError`. A lookup failure keeps its `DnsLookupFailure`, and
unreachable addresses, a failed or overdue TLS handshake, and a failed or overdue AMQP handshake are
their own variants, as are a Lapin runtime that could not be created and a socket the node could not
hold a second handle on. A broker that ends the TLS session with an alert, such as one that requires
a client certificate and receives none, is `TlsRefused`, naming the host and the alert. Under TLS
1.3 that alert can arrive after the client's side of the handshake completed, on the first read of
the AMQP handshake, and it is classified the same way there. A channel step that fails or runs out
of the budget is reported beneath the ingestor's or emitter's own context for that step, with the
elapsed deadline as its typed cause. A handshake or a channel step the broker answers by closing the
connection or the channel keeps that answer, its reply code and text, as its typed cause, and the
[declared outcome](#failure-and-observation) of its reply code decides how the entity waits: a
refused login or a user without access is a misconfiguration, and any other answer a resume failure.
An ingestor reports every other failure as a resume failure and retries on its
[retry cadence](#retry-cadence). An emitter reports an invalid address, CA file, client certificate,
private key or deadline key as a configuration failure when it opens and every other connection
failure as a resume failure, and the emitter host resumes the retained publisher on its backoff.
Neither path acknowledges undelivered data: an ingestor that cannot connect holds no delivery, and
an emitter that cannot connect confirms nothing, so the input stays unacknowledged until a later
connection delivers it.

Lapin runs a connection's IO on a thread of its own from the start of the AMQP handshake, and that
thread ends only once its socket fails or the broker closes the connection. Before it hands the
transport over, the connector therefore takes a second handle on the connection's TCP socket. Until
the ingestor's consumer has started or the emitter's destination is verified, dropping that handle
shuts the socket down, whether the budget ran out, a step failed or the caller stopped waiting, as a
stopped resume or verification does; Lapin's loop then fails every read and write, ends with its
thread, and closes the socket. A connection that opened lets the handle go. A connection that fails
before its AMQP handshake has started no Lapin
thread. An established connection is not closed because its host's answer changed or expired; the
next connection uses the new answer.

The stalled-AMQP unit check resolves and dials its loopback broker under a separate setup bound,
then starts its unchanged 500 ms budget at the production handshake. It checks the handshake's
error context, the typed `connect_timeout_ms` expiry and the socket closing. This isolates the
phase under parallel test load; production still shares one deadline across resolution, dialling,
TLS, the AMQP handshake and channel setup. The connection tests separately exercise lookup and
address-attempt expiry.

### DNS for Redis

Every connection of one Redis client opens through one owner, the connector's `RedisServer`, whether
a Pub/Sub ingestor subscribes on it or the command pool keeps it. The owner reads the client's `addr`,
its TLS files and its `connect_timeout_ms`, and for each connection resolves the configured hostname
through the node resolver, dials the answers, completes TLS for a `rediss://` or `valkeys://` address
and hands over the stream, all inside that deadline, 30 seconds by default, which Redis's own setup of
the stream shares. An ingestor builds that owner in `open`, with the bounded executor and outward TLS
policy of its host handle, and takes the resolver from the handle at each resume; the pool builds it
as the host opens the pool, with the bounded executor and outward TLS policy of its
`PooledClientHost`, and keeps that handle's resolver for every connection it opens. Each direction
keeps its own way of dialling: a subscription dials the answers in order, each within an equal share
of what is left; the pool dials every answer at once, TLS included, and keeps the first that
completes, and its lookup also keeps within the node's hook budget. A Unix socket remains a direct
Unix connection with no DNS query.

The pool hands each stream to the driver's `MultiplexedConnection::new_with_config`, which sets up
authentication, the database and the protocol, and drives the connection from a task that ends with
it. `bb8` holds the connections within `POOL SIZE MAX`, and the host owns the node's one instance of
the pool and the lease each emitter borrows through, as the
[pooled-client service](#the-pooled-client-service) describes. `bb8` tests every connection it hands
to a checkout with the manager's `PING`, its `test_on_check_out` default, inside the checkout's
`connect_timeout_ms`, and closes one that fails it. The manager sets each connection's response
timeout to `timeout_ms` in the client's `EMITTER` block. It reads the deadline through
`ConfiguredDeadline::timeout_or`, with the vocabulary's `DEFAULT_REDIS_COMMAND_TIMEOUT` of 500 ms
when omitted. The checkout's `PING` and each `PUBLISH` wait that long for a reply. A
late `PUBLISH` answer fails the publish as transient with the deadline leading its report, the
driver's timeout beneath it, and its retry can deliver a message Redis already published a second
time. A pooled socket may remain open past an answer's TTL until the pool retires it. The pool reads the client's
`pool_idle_timeout_ms` and `pool_max_lifetime_ms` from the vocabulary's client schema, whose
defaults are 10 and 30 minutes: it closes a connection idle that long, the ones it keeps for
`POOL SIZE MIN` included, and a connection that old when a publish returns it or while it is idle,
then opens connections again to keep the minimum. The pool checks idle connections every 30
seconds, `bb8`'s reaper interval, so an idle connection closes up to 30 seconds after it reaches
either lifetime. A replacement socket resolves the host again. Neither lifetime closes a Pub/Sub ingestor's dedicated
connection.

The connector keeps `POOL SIZE MIN` itself rather than through `bb8`'s idle minimum, which counts
idle connections only and would open another connection beside every one a publisher checks out.
Opening the pool establishes the minimum as dedicated connections added to the pool before any
publisher borrows from it, so a connection that fails keeps its typed cause in the open's failure.
Every pooled connection then signals the pool's keeper task when the pool closes it. The keeper
counts the established connections, checked-out ones with idle ones, and, below the minimum, holds
one checkout for every idle connection and every connection missing until all of them finish: the
idle ones are taken once and `bb8` opens the rest, within the maximum it accounts for and the
client's `connect_timeout_ms`. A failed restoration is retried as soon as it ends. The keeper stops
with the pool's last handle.

An ingestor opens a dedicated stream on every initial subscribe and resume. It uses Redis's command
encoder and the driver's bounded reply reader for authentication, database selection, protocol
negotiation and the subscription on that stream: `SUBSCRIBE` for a `CHANNEL` and `PSUBSCRIBE` for a
`PATTERN`, each confirmed by Redis before the ingestor reads its first message. The dedicated
subscription never occupies a pooled command connection.

For a secure address, the configured hostname remains the TLS server name after an address is chosen.
Every connection negotiates under the node's committed outward TLS policy as it is when the connection
opens, and presents the client's optional certificate and key. The contract's `ReplacementCaTls` owns
what it trusts. A configured `tls_ca_file` replaces the native roots; other connectors add a
configured CA to their default roots. The CA and identity files are read once, when the client opens,
and one that cannot be read or used fails that open. A client without a CA file trusts the native
store, which each direction reads at its own moment. An ingestor reads it once, in `open`, so a
subscription that comes back after a disconnect trusts what was read then and waits for no file. The
pool reads it again for each connection, so an authority added to it or withdrawn from it counts from
the next command connection on, without the pool being reopened; a connection that finds the store
unchanged shares the configuration of the one before it, which lets a server resume its session. A
part of the store that cannot be read, or a certificate in it that is no trust anchor, is logged as a
warning when it is first found and leaves the rest trusted. The files and the store are read on the
node's executor through ordinary blocking I/O, never on an asynchronous worker. While
every one of them is busy, an ingestor's `open` waits for one, and a command connection waits for one
within its `connect_timeout_ms`. No connection is opened with the driver's `#insecure` address
fragment, which the network-free address check accepts: the owner refuses it when a connection is
asked for. A plaintext `redis://` or `valkey://` address reads no TLS file.

The command pool waits for an available place. Its `connect_timeout_ms` starts when it grants the
place and bounds checking out the connection. Missing names, empty answers, silence and transport
failures are connection outcomes. They do not
reject a record or confirm a publish; the host resumes the ingestor and retries failed emitter work
according to its existing policy. A Pub/Sub connection broken by the broker or network is dropped
and reopened with a new lookup, while an established connection is not interrupted solely because
its answer expires.

The subscription reads that socket only while the host asks it for a batch, one reply at a time,
so no message waits in the ingestor between reads: what Redis sends meanwhile stays in the
connection, and TCP holds Redis back. A read the host cancels keeps its progress for the next one.
The client key `max_message_size` is required for an ingestor. It is the longest message, in bytes
as Redis sends it with its channel, pattern and framing, that the driver's reply reader holds, a
positive whole number that one allocation can hold. The reader holds at most that many bytes of a
reply and one 8 KiB read. A longer message is read past and discarded as it arrives, never held
whole, and the ingestor returns `IngestorBatch::Oversized`: the host counts it and the next message
still arrives on the same connection; see [Oversized payloads](#oversized-payloads). This bound is
separate from the host's byte-bounded quiesce buffer and from kernel byte buffers. `BUFFER` and
`DROP` retain their host-owned retention and drop counters. Redis Pub/Sub supplies no replay after a
disconnect.

The ingestor client's required `idle_timeout_ms` bounds a silent read. After half the interval
the subscription sends `PING` on its own connection; activity must arrive within the remaining
half. Activity means a complete Redis message or probe reply, and each one starts the interval
again. Both RESP2 and RESP3 are supported: a delivery is a `message` for a `CHANNEL` and a
`pmessage` for a `PATTERN`, as a RESP2 array or a RESP3 push, and the subscription moves its
channel, pattern and payload bytes out of the parsed reply without copying them. Any other reply
ends the read as an unexpected response. The interval runs only while the host reads: between
reads nothing is read and no probe is sent, and a probe a cancelled read began writing is finished
before the next read writes anything else. A failed probe fails the read and closes the
connection, and the host tries again on the ingestor's [retry cadence](#retry-cadence). Suspend and
close drop the subscription with its connection; no task of the subscription outlives a read.

### DNS for MQTT

Every MQTT ingestor and emitter takes the node resolver from its host handle. Both
connect through `rumqttc`'s event loop, which asks a socket connector for the TCP stream of every
connection it opens: the first, and each one after a connection is lost. Each client installs its
own connector with `MqttOptions::set_socket_connector` in place of the driver's default, which
resolves with Tokio's `lookup_host`. On every call the installed connector resolves the host the
driver names, the host of the client's `addr`, through the node resolver, so an emitter's event loop
resolves again on each reconnection and an ingestor instance on each resume; a literal IPv4 or IPv6
address is its own answer. It dials the answers in resolution order with the driver's own
per-address dialer, `connect_socket_addr`, which applies the driver's `NetworkOptions` to each
socket. Each attempt gets an equal share of what remains of the driver's connect timeout, five
seconds, which already bounds DNS, the address attempts, TLS and the MQTT handshake of one
connection together, so resolution adds no deadline or retry of its own.

The driver layers the rest on the returned stream as before. For `mqtts` it completes TLS with
the client's CA and optional client identity and verifies the broker certificate against the host
`addr` names, whichever of its addresses was dialled. It then runs the MQTT handshake with the
client's identity and session. Nervix's build selects neither the driver's proxy nor its WebSocket
transport, so no other connection path exists.

A failed lookup reaches the driver as the resolver's `DnsLookupError`, which the driver keeps as the
cause of its connection error. The connector finds it there and reports `MqttConnectionError::Resolve`
with the host and the lookup failure; every other failure keeps the driver's own description. An
ingestor reports the failure as a resume failure and tries again on its
[retry cadence](#retry-cadence). An emitter's event loop reports it as the emitter's
transient error and reconnects on the emitter's retry policy. Neither acknowledges undelivered
data: an ingestor that cannot connect receives nothing, and a QoS 1 or 2 emitter confirms a record only
once the broker acknowledges it, so the input stays unacknowledged while the broker name does not
resolve. An established connection is not closed because its host's answer changed or expired;
the next connection uses the new answer.

### DNS for ClickHouse and SQS

Every ClickHouse emitter and every SQS ingestor and emitter takes the node resolver from its host
handle. Both connectors keep their driver's HTTP client and hand the
resolver to it at the driver's own DNS hook, so every new connection resolves its host again while
the request URL, its authority, the TLS server name and the signing inputs remain what the client
configured. `nervix-dns` implements both hooks on the node resolver: Hyper's resolver service for
`hyper-util`'s `HttpConnector`, and Smithy's `ResolveDns`.

A ClickHouse client builds `HttpConnector` over the node resolver in both of its forms. An HTTP
address refuses TLS file keys and uses a plain HTTP client. An HTTPS address requires
`tls_ca_file` and wraps the connector in the AWS-LC rustls configuration, trusting the bundled
WebPKI roots, the platform's native roots and the configured CA. Client identity entries may
accompany that trust material. Both forms read `tcp_keepalive_ms` and `pool_idle_timeout_ms` from
the vocabulary's client schema, whose defaults are 60 seconds and 2 seconds respectively. The
first controls TCP keep-alive probing; the second controls reuse of an idle HTTP connection.
The builder supplies Hyper's Tokio pool timer, so idle expiry follows the runtime clock and
retires expired connections even between inserts. Neither setting extends an insert's request
deadline. Hyper dials a literal IPv4 or IPv6 host without asking the resolver,
dials a name's answers under its dual-stack policy, described in [Dialling The
Answers](./name-resolution.md#dialling-the-answers), and applies the URL's port or its scheme's
default. The required positive `timeout_ms` bounds the send and the response of an insert, and the
connection and its lookup run inside that response wait.

Nervix pins the ClickHouse driver to a revision of its
[maintained fork](https://github.com/nervix-io/clickhouse-rs). The fork lets a query attach named,
temporary tables in the same request, using either encoded bytes or a byte stream for each table.
It uses Reqwest's multipart encoder for query parameters and table uploads. The configured Hyper
client sends the request and streams the result through the driver's existing cursors.

An SQS ingestor and an SQS emitter build their client the same way, from the keys the client
declares, and install a Smithy HTTP client whose connector resolves through the node resolver with
Smithy's public `build_with_resolver`: AWS-LC, the platform's native roots without `tls_ca_file` or
that CA alone with it, and no proxy. The client declares no proxy key, so it never reads
`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` or their lowercase forms, with or without a
custom CA. Smithy parses a CA chain only when it builds a connector, and panics on a section that is
not base64 or on a certificate rustls does not take as a trust anchor, so the connector parses
`tls_ca_file` first, with the same parser and root store. A damaged file, or one without a
certificate, which would trust no service, is the contract's
[`DamagedTlsFile`](./errors-and-diagnostics.md#tls-files) beneath
`TlsClientConfigError::ParseCaCertificate`, and a certificate rustls refuses is `AddCaCertificate`
above rustls's error, each beneath `InvalidSqsClientKey` naming `tls_ca_file`. The same parse runs
offline when `CREATE SQS CLIENT` admits the client. The SDK signs each request with SigV4 for the
configured endpoint before the connector resolves its host, so the signature, the `Host` header and
the certificate check all name that host, whichever address accepted the connection. The SDK's
default 3.1-second connect timeout, and the operation and attempt timeouts `timeout_ms` sets for
every request of both directions, include the lookup; a receive's start after the long poll of at
most one second it asks the service to hold it for. The client names static credentials, with
`session_token` where they are temporary ones, and its region, so `aws-config` never consults the
default credential or region chains that could reach IMDS, ECS, STS or SSO over HTTP. It still
builds its SSO token chain, which SQS never asks for a token, because it signs with SigV4; the
loader receives the same HTTP client, so that chain would use the node resolver too.

Both hooks give a lookup at most 30 seconds, like the Reqwest hooks; the client's own deadline
cancels it sooner, and a lookup cut short that way fails as that deadline's timeout rather than as a
lookup failure. A lookup failure reaches the connector as a cause of the driver's connection error,
where the connector finds the typed `DnsLookupError` and keeps it as the context beneath its
existing failure: a ClickHouse publish failure, an SQS emitter start or publish failure, and an SQS
ingestor resume, read or acknowledgement failure. The report's message names the host and the lookup
failure. An SQS ingestor plan builds its client from configuration and TLS material alone. Each ingestor
and emitter instance looks its queue up as the [verification](#verification-of-provisioned-entities)
the host runs once it has resumed, and keeps the queue's URL. A lookup that cannot decide whether
the queue exists, a lookup failure included, is the contract's `EntityVerificationError::Unavailable`,
which the host shows as the instance's transient error and retries on its retry policy. A queue the
service does not have is `EntityVerificationError::Missing`, which names it, whether the service
answers with AWS's query-compatible code `AWS.SimpleQueueService.NonExistentQueue` or the JSON
error type `QueueDoesNotExist`, which the SDK reads from an ElasticMQ refusal. A lookup the service
denies, including a refusal of the configured credentials, is `EntityVerificationError::Refused`.
The host shows either failure as a misconfiguration. Any other failure to reach the service,
including a certificate that does not name the configured host, is
described by every cause of the driver's connection error, which describes the connection and never
a record. An answer of the service itself is the typed `SqsAnswer`, which names the request and the
service's code, such as `SQS ReceiveMessage failed: the queue service answered AccessDenied`, and
never the service's message, which can repeat what the request carried. The original SDK failure
is retained for diagnosis without rendering its raw service response. None of these failures
rejects a record or acknowledges input. Both
directions keep the SDK's own retries disabled, so the SDK makes each request once. The host owns
retry scheduling for resume, read, acknowledgement and publish failures. A request that runs out of
`timeout_ms` keeps the contract's `DeadlineElapsed` as its innermost cause, naming the request and the key.
Pooled connections stay open when their host's answer changes or expires; the next connection
resolves again.

SQS unit checks retain a bound, non-listening socket for each refused endpoint until the request
finishes. The socket keeps another parallel fixture from listening on that address while still
making the SDK observe connection refusal. The ownership check verifies both properties; ingestor
receive stand-ins continue to run independently beside these checks.

### DNS for OTEL gRPC

The OTEL emitter takes the node's resolver from its host handle. Its gRPC transport
builds a Tonic 0.14 lazy channel with a custom Hyper `HttpConnector` that resolves through that
resolver. Constructing the emitter or channel asks no DNS question and opens no connection. When an
export first needs a connection, Hyper resolves the configured endpoint's host, dials its answers
under its dual-stack policy, and applies the endpoint port. Tonic keeps the original URI for HTTP/2
authority and TLS server-name verification, and retains its configured roots, optional client
identity, metadata, compression, and request timeout. Every OTEL client requires `timeout_ms` and uses it as
both the request timeout and the connection timeout, which encloses DNS, address attempts, and TLS.

An unresolved name or failed connection remains an infrastructure export failure under the emitter
host's existing retry and ACK policy; the export failure reports the gRPC outcome, not the lookup
failure beneath it. A successful pooled channel may outlive an answer's TTL; a new connection
resolves again through the node resolver. OTEL HTTP protobuf continues to use the shared Reqwest
path described above.

The native prepared-request check uses a real loopback DNS authority and gRPC receiver. It
observes an initial negative answer without delivering or rejecting the prepared log record,
publishes the receiver's address, and requires another DNS question and exactly one accepted
request with the original prepared bytes inside ten seconds. The public one- and three-node
outline also checks log and trace exports after clearing an unavailable emitter and a negative DNS
answer. These are bounded recovery observations, not a simulation of Tonic or a guarantee about
every external collector's availability.

```mermaid
sequenceDiagram
    participant Plexus as Plexus and Models
    participant Registry as Registry and decisions
    participant Host as Server host
    participant Driver as Connector crate
    participant Graph as Runtime graph
    Plexus->>Registry: Semantic Model
    Registry->>Registry: Validate capabilities and references
    Registry->>Host: Validated typed start plan
    Host->>Driver: Open with resolved configuration
    Driver-->>Host: Ingestor messages or emitter outcomes
    Host->>Graph: Decode, route, and track ACKs
```

## Blocking work and the node's executor

A connector runs on the host's asynchronous tasks and never blocks one. Synchronous work it does
itself, such as writing or reading a local file, goes through the node's bounded executor. The
emitter host supplies it as `EmitterHost::executor`, the ingestor host as `IngestorHost::executor`,
and the host of a pooled client or a partition inspector as `PooledClientHost::executor` or
`PartitionInspectorHost::executor`, the same node-owned handle. The connector chooses whether its
work runs inline, cooperatively, behind a CPU semaphore or on the runtime's blocking threads, and the
memory it charges; the
executor admits that work beside the rest of the node's, and a refusal is the connector's own typed
failure. The Iceberg emitter appends to and reads its Arrow IPC staging files as blocking work, on
the runtime's shared blocking threads. A staging write waits for a blocking thread. If the write
fails, the host retries the publish. A commit reserves memory against Data and the Emitting Extra
for every staged byte it reads back in one group. The emitter reports the wait until the grant
arrives. If the first staged batch alone exceeds that ceiling, the commit reports its size and
keeps the staged rows and acknowledgements for a later attempt.
The read itself waits for a blocking thread in the same way, because nothing could present again
the rows the emitter already accepted.

No driver call that parks its thread runs on an asynchronous worker. A connector runs such a call
through the executor's connector semaphore with a declared deadline, or leaves it to a thread its
driver already owns. Kafka ingestor control calls take a node-wide connector permit. Metadata,
watermark and timestamp lookups, seeks and assignments run off the async workers, and so does the
destruction of a consumer or a producer, as [Kafka client retirement](#kafka-client-retirement)
describes.

Network control calls wait for a connector permit in arrival order. A broker that does not answer
cannot take the protected consensus capacity or every shared I/O thread. Kafka metadata, watermark,
timestamp and seek operations take their control-call budget from the effective native
`socket.timeout.ms`, including its driver default. The budget includes admission and the consumer's
serialized control-operation turn. A cancelled running call keeps its permit and that turn until the
driver returns, so a later assignment or seek cannot overtake it. Group commits have their separate
one-in-flight owner; a failed commit does not prevent attempting unsubscribe. Consumer-group commits
retain one admitted job per ingestor instance until librdkafka ends the native call, including when
the waiting caller is cancelled or its thirty-second deadline expires. librdkafka sends a commit at
most three times and gives each of them `socket.timeout.ms` to be sent and answered. When it loses
the connection to the group's coordinator before it sent the commit, the commit waits for a
coordinator for at most `session.timeout.ms` and is sent as soon as there is one. A broker restart
therefore costs the commits it catches on their way one coordinator lookup, and a broker that is
gone for good gets every commit given up. Nervix's fork of librdkafka keeps that rule. The release
it is based on tried a commit it could not send again without end, and took it for a failure of the
coordinator it had just found, so that it looked the coordinator up again, round after round.
Admission refusals remain transient ingestor failures; they never reject a record as invalid.

librdkafka's producer flush parks its thread until every record was answered, so the producer's own
polling thread makes it, as [Finishing an emitter](#finishing-an-emitter) describes: a finish takes
no connector permit or runtime blocking thread. The producer's destruction uses a connector permit
like a consumer's. No connector is an owner of
the blocking pool, and the boundary check rejects connector code that names it. [Blocking work
outside the executor](./execution-primitives.md#blocking-work-outside-the-executor) lists the owners
there are.

The ingestor and emitter traits carry source-local compiler execution contracts. Polling, message/header
access, acknowledgements, publish, retry, flush and commit callbacks are recurring. Ingestor open and
close are explicit lifetime boundaries; Kafka domain-offset initialization is a resume installation
boundary. Implementations inherit the trait method's frequency. External driver, conversion and
callback dispatch is documented at its owning callable, and local callback bodies remain checked.
These annotations describe this chapter's existing lifecycle; they supply no runtime admission or
ownership proof. [Data-Plane Concurrency](./data-plane-concurrency.md#source-contracts) owns their
syntax, inheritance, diagnostics and operation-specific repair expectations.

### Kafka client retirement

Destroying a librdkafka client is native work that waits, so Nervix never destroys a Kafka consumer
or producer on the thread that lets it go.

Every consumer Nervix creates has a group, a partition inspector's included, and rust-rdkafka closes
such a consumer by polling it in steps of 100 milliseconds until librdkafka reports it closed. Under
`OFFSET BY CONSUMER GROUP` in `MODE NO ACK`, librdkafka first commits what it delivered once more,
and waits for that commit as long as for any other. A consumer that joined its group then waits for
the coordinator to answer its LeaveGroup request, which librdkafka gives five seconds whatever
`socket.timeout.ms` says, and librdkafka joins its threads. Destroying a producer first stops its
polling thread, which finishes its current poll of up to 100 milliseconds and any delivery report it
is serving. rust-rdkafka then purges the records the producer still queues or has in flight, flushes
for up to 500 milliseconds so that their reports are served, and librdkafka joins its threads, a
broker thread still resolving a name included.

An ingestor or partition inspector shares its consumer with the driver jobs it admits, an emitter
shares its producer with the partition lookups it admits, and any of them can hold the last handle.
An ingestor goes when its host's task ends after the ingestor's loop, or when composing its
ingestor's instances fails; an inspector goes when its watch ends; a control job keeps running after
its caller is cancelled, and a job the connector queue refuses lets its handle go unrun; and a
consumer-group commit can be answered after its ingestor is gone. An emitter goes when its emitter's
task ends after the emitter's finish, when a swap or `ALTER` replaces it, or when composing its
emitter fails after the emitter started, and lets its producer go when a resume replaces one that
librdkafka ended. A finish its caller stopped waiting for holds no handle of its own. Whichever of
them lets the last handle go hands the client to its retirement and carries on at once, on an async
worker or a blocking thread alike. The retirement destroys the client in one blocking job with a
connector permit. A full semaphore holds that job until a permit frees, because
nothing could present the client again, and the job runs under a commands charge the client took
before it was created, so retiring a client asks the node for nothing it could refuse. A client that
cannot take that charge is not created: the ingestor's open or the inspector's start fails with the
transient `KafkaTopicIngestorError::RetirementAdmission`, and the emitter's start fails with
`KafkaProducerStartError::RetirementAdmission` beneath `EmitterOpenError::Initialize`, which its
emitter retries after its retry delay like any emitter that could not start. Only a resume that opens
a producer in place of an ended one waits for a retirement, so that an emitter never has two
producers, and nothing cancels one, since a destruction cannot stop part way. It takes the native
client alone, never the ingestor's or emitter's host or its intake, and Nervix never hands a client
to another ingestor or emitter, so a replacement opens a client of its own.

An ingestor-open failure during graph construction propagates through the runtime installation
report, before an ingestor host loop exists. The control-plane installation supervisor retries that
failed application on the admission loop's half-second cadence, or on a committed schedule or domain
update, using the current admitted state. An emitter initialization failure inside an already
running host remains owned by that host's declared retry policy. Neither path requires a fresh
configuration command.

A joined consumer whose coordinator does not answer holds a connector permit for those five seconds,
once its last commit in `MODE NO ACK` has ended, and a producer holds one for its polling thread's
last poll and up to half a second of flushing. A broker that stops answering while its clients
retire therefore delays the node's other Kafka control calls only once all connector permits are
occupied. Node shutdown does not wait for a retirement. The process's runtime finishes or performs
it as it stops after terminal teardown, as [Terminal Teardown](./shutdown.md#terminal-teardown)
describes.

## Bounds and deadlines

Every entity declares, beside the rest of its declaration, what its connector holds and how long
it waits: each buffer between its transport and the host with its capacity and what happens when it
is full, each network wait with what ends it, and the limits its driver imposes that no Nervix key
changes. The [Connector Capabilities](connector-capabilities.md) reference and each entity's manual
render these bounds from the declaration, so a reader sees the same facts a reviewer checks.

A wait that no outside system takes part in is declared as ended by the host's cancellation of the
read, which the host makes at a stop, a pause, a quiesce change or the instance's replacement. The
read of a Pulsar instance dealt no partition topic is such a wait: no peer can stall it, so no
deadline bounds it.

Each buffer also has a name and a mark that says whether the node knows how many bytes it holds, as
[Counting what a buffer holds](#counting-what-a-buffer-holds) describes.

A connector that reads an answer's body whole reads it into the contract's `BoundedBody`. The
body takes chunks as they arrive and refuses one that would take it past its bound, which the
connector reports as its own failure of the read. The body's storage doubles as chunks arrive, or
grows to what the next chunk needs when that is more, but stops at the bound, so neither what it
holds nor what its line counts passes the bound however the chunks arrive. `HTTP REQUEST` and
`PROMETHEUS QUERY` ingestors read whole response bodies within `MAX BODY SIZE` this way, and
OTLP/HTTP emitters read an Export answer within its 4 MiB bound.

HTTP and WebSocket endpoint declarations include the HTTP/1 request head they accept and its
deadline. The WebSocket endpoint also declares its frame and assembled-message caps and the
socket's idle deadline for the next read. A size violation uses `CloseSession`: the listener
keeps serving its other peers and the disconnected client owns any new connection. Connection
admission, TLS, parser storage, keepalive and post-refusal teardown belong to the shared
[listener transport](node-settings.md#listener-bounds).

Prometheus endpoints use the same host and path routing and listener transport. Each installed
route owns a lock-free `PrometheusExpositionRegistry` (`ArcSwap`-backed) shared across its
hostnames and answers `GET` requests by encoding the gathered `MetricFamily`s with
`prometheus::TextEncoder` (never hand-written exposition text). The endpoint is a read surface for
Prometheus, with no connector intake or request acknowledgement.

A buffer is bounded by a capacity Nervix fixes, a statement clause or client key sets, a node setting
an operator chooses when the node starts, or a driver default declares. When it is full, a protocol
with flow control is held back: the connector stops
reading, and the transport's own window or prefetch keeps the peer from sending more, or a publish
waits for the buffer to drain. A protocol without flow control drops what does not fit and counts
it. A buffer that drops without counting, or whose overflow fails the publish for the host to retry,
is declared as it behaves, and a buffer that nothing bounds yet is declared unbounded, so the matrix
shows each gap until its connector closes it. A `PROMETHEUS QUERY` or `HTTP REQUEST` response is
bounded by its statement's `MAX BODY SIZE` (16 MiB where omitted). A successful response that exceeds
the bound fails the poll, which the ingestor reports as its transient error, and the next poll reads
again. The body of an `HTTP REQUEST` answer its `ON RESPONSE` arms refuse is read
whole within the same bound for the refused poll's error payload; a larger one, or one that cannot
be read, leaves the error without a payload (`OmitPayload`). Where an arm tests the body with
`WHERE JAQ`, the poll reads it whole before any arm decides, and a larger one raises a `limit` error on
the ingestor's own arms (`RefuseUnjudged`), as a body above its `MAX RESPONSE SIZE` does on an
`HTTP REQUEST` emitter's. An `HTTP REQUEST` ingestor whose codec reads its payloads value by value, and
whose arms test no body, which the decision layer reads from the codec and the arms into the
ingestor's plan, bounds each value by `MAX BODY SIZE` instead:
the poll answers once the final response head arrived, with the body still arriving
(`IngestorPollAnswer::Arriving`), and the host reads the body only as its decoding needs bytes. It
holds a value that has not ended and the bytes the transport delivered with its last part, and a
value larger than the bound ends the payload there as a decode rejection (`RejectValue`), with the
messages before it already sent on. The HTTP polling request's method, literal or client-secret
header declarations and captured committed header caps are carried by the typed ingestor plan.
After the host resolves client configuration, the connector checks the complete header values and
count before opening the request and retains sensitivity on secret values. Admission and parameter
transitions check every known value and name; a templated secret's full value is checked at open.
Its client supplies the required `timeout_ms` and TLS settings: `timeout_ms` bounds the whole
exchange of a body read whole, and the exchange up to the final response head of a body read value
by value, whose client the connector builds without the transport's whole-exchange deadline. Such
a body's client also supplies `idle_timeout_ms`, which the ingestor then requires and which bounds
each wait for the body's next bytes; a wait the host stops awaiting counts its time, and time the
host spends between waits, while its graph applies backpressure, does not. A body read whole, to
decode it, to judge its answer or to keep it as a refused poll's payload, is bounded by the same key
where the client sets it. The polling client follows
redirects and uses a proxy only as [HTTP client transport](#http-client-transport) describes. An
HTTP response carries its status and scheduled poll instant into the same metadata group as its
response headers, including when quiescence buffers the poll.

A per-connection bound only bounds a listener's total when the listener also limits how many
connections it holds. A TCP or TLS Syslog listener's client therefore requires `max_connections`,
with no default, and a collector's client refuses the key, so one client cannot serve both. The
listener accepts a connection beyond the ceiling and closes it at once, keeping every connection it
already holds reading; the declaration shows this as `RefuseRequest`. Each held connection's
assembly buffer holds at most `max_message_size + 11` bytes, and each may also hold one completed
frame of at most `max_message_size` bytes while its queue send waits, so the listener holds at most
`max_connections` times both. An oversized stream frame closes only its connection; it neither fails
the listener's ingestor read nor makes the host reconnect. A listening ZeroMQ client (`bind =
'true'`) requires `max_connections` the same way and a connecting one refuses it: its socket, in the
ZeroMQ driver fork, counts a connection from its accept until it closes and closes one beyond the
ceiling at once, so a PULL socket holds at most `max_connections` messages of `max_message_size`
bytes and a PUSH socket at most `max_connections` handshakes, and after each handshake one PING
command of at most 32 bytes while it skips the peer's heartbeats. A place is held only while its
peer's handshake is on time: a listening ZeroMQ client also requires `handshake_timeout_ms`, and
its socket closes a peer that has not completed its ZMTP handshake by then, which frees the place
a silent program would otherwise keep. UDP admission separately drops and counts
a datagram above `max_message_size`, after receiving it into a fixed 65,535-byte scratch buffer. The
shared stream intake queue holds at most the node's `syslog-intake-queue-capacity` frames and
applies backpressure.

A byte bound a connector's driver offers is a declared client key whose default is the driver's own
value, which Nervix writes into the driver's configuration so that no such option is left implicit;
an operator who wants another bound sets the key. The Kafka consumer's `max.partition.fetch.bytes`,
`queued.max.messages.kbytes` and `queued.min.messages`, the Kafka producer's
`queue.buffering.max.kbytes`, and the `http2_stream_window_bytes` and
`http2_connection_window_bytes` receive windows of the `HTTP`, `PROMETHEUS`, `SENTRY`, `OTEL` and
`SNOWFLAKE` clients work this way, and an entity's declaration names the key that bounds each
buffer. A driver bound that drops or fails data at the limit, in place of holding the transport
back, is not offered as a default. A byte bound Nervix fixes because the protocol requires the
client to choose one is a declared constant instead, such as the largest packet an MQTT emitter's
broker may send it, which the client advertises in its CONNECT packet and the broker honours by
discarding what is larger. An OTEL emitter requires `BATCH`, so each Export request is divided at
its `MAX SIZE` and no request is unbounded.

A connector that refuses a request it cannot hold declares which refusal it gives. A full queue or
pool refuses the request for its sender to retry. A request above its size limit is refused as too
large, and that refusal is final: the same request sent again is refused again. An `HTTP ENDPOINT`
request passes the node's [Listener Bounds](node-settings.md#listener-bounds) before the endpoint
dispatches it, so the endpoint's declaration names node settings.
`endpoint-http-max-request-body-bytes` refuses a larger request body as too large. Data, which
every HTTP endpoint connection on the node shares as a source, refuses request input it cannot
back, for its sender to retry. `public-listener-http1-request-head-timeout` closes a connection
whose request head is unfinished, without an answer, and `endpoint-http-request-body-timeout`
refuses a request whose body does not arrive in time.

A wait ends at a client deadline key, a statement clause such as `ACK TIMEOUT`, a protocol interval
another client key sets, such as MQTT's `keep_alive_ms`, a node setting such as a listener's
`public-listener-http1-request-head-timeout`, a fixed bound Nervix sets, or the driver's own default. A protocol
interval is not a deadline key: it keeps its protocol's meaning, and the entity declares how its
wait follows from the key and what applies where the client leaves the key out. A node setting is
not one either: it belongs to the node, an operator chooses it when the node starts, no statement or
client changes it, and the entity declares what ending the wait does. Every node setting a
declaration names, whether it bounds a buffer or a wait, is one the node declares, by the name its
definition gives it, which the server's settings tests check. A wait for client capacity is declared
unbounded and can end when a place opens or the host cancels the operation. It uses no time from an
operation deadline or `GIVE UP AFTER`. The deadline keys mean the same thing for every connector:

| Key | What it bounds |
| --- | --- |
| `timeout_ms` | The whole of one request or operation: name resolution, connection setup, TLS and the answer. |
| `connect_timeout_ms` | Establishing a connection the connector opens itself: name resolution, the address attempts, TLS and the protocol's own handshake. |
| `handshake_timeout_ms` | Everything between a listener accepting a connection and that connection being ready: TLS and the protocol's own opening handshake. Expiry closes that connection, and the listener goes on serving its other peers. |
| `idle_timeout_ms` | Silence while waiting for peer activity on an established connection, including its liveness probe; expiry closes the connection. Each entity declares its activity and whether cancellation or handoff backpressure retains the activity deadline. |
| `pool_acquire_timeout_ms` | Opening or testing a connection after a borrower receives a place in the pool, including name resolution, TLS and authentication. The accepted operation has its own deadline. |

A read that waits for whatever the peer sends next is bounded by the protocol's keep-alive or by
`idle_timeout_ms`, and a write by `timeout_ms` or the retry policy. A key's value is a positive whole
number of milliseconds no longer than about 292 years, the vocabulary's `ClientDeadline` rule, and
the connector contract's `ConfiguredDeadline` reads each key once, so no connector parses its own. A
connector that dials for itself and reads `connect_timeout_ms` allows 30 seconds where the client
leaves the key out, except that an Elasticsearch or Snowflake client must set it. The keys split by
direction: a connection the connector opens is bounded by `connect_timeout_ms`, and one a listener
accepted by `handshake_timeout_ms`, which a listening ZeroMQ client requires with no default. The
Syslog listener is the one exception: it still bounds the TLS handshake of a connection it accepted
by `connect_timeout_ms`, 30 seconds where its client leaves the key out, until [its
follow-up](https://app.clickup.com/t/1k5v1m77bp3) moves it to `handshake_timeout_ms`. A connection
that runs out of its deadline is reported naming the key and its bound.

An entity reads exactly the deadline keys its waits name. A client declares each key's readers, so
an entity none of whose waits ends at a key is left out of them, and the registry refuses, at
`CREATE` and `ALTER`, to bind it to a client that sets the key. An operator's limit is then either
used or refused, never ignored. Readers are entities rather than directions, because the entities of
one direction can differ: a NATS client's `timeout_ms` bounds the write of a `NATS SUBJECT` emitter
and the release of a `NATS STREAM` ingestor's pull, while a `NATS SUBJECT` ingestor and a
`NATS STREAM` emitter refuse it. Four pairs still accept a limit they ignore, until
[their follow-up](https://app.clickup.com/t/1k5v1m796e1) closes them: `timeout_ms` on a
`RABBITMQ QUEUE` ingestor, `timeout_ms` and `connect_timeout_ms` on a `ZEROMQ PULL` ingestor, and
`idle_timeout_ms` on a `REDIS PUBSUB` emitter.

A connector that dials for itself spends one `OperationBudget` from `nervix-dns` on an operation. The
caller declares how much of it the name lookup may take: whatever is left for an operation that is
only a connection, or at most a fixed share for one that sends a request after connecting, as the
HTTP request emitter gives its lookup at most half of `timeout_ms`. Each answer is then tried in
resolution order within an equal share of what is left when its attempt starts, and what remains
bounds the handshake and the request that follow. A connection the Redis command pool opens differs
in both: its lookup takes at most the node's hook budget, and its answers are all tried at once
within everything that is left, as [DNS for Redis](#dns-for-redis) describes.

### Counting what a buffer holds

An operator reads how much memory a graph holds in [`DESCRIBE
DOMAIN`](memory-planning.md#read-what-a-graph-holds) and in the [node's
metrics](metrics-and-observability.md#measured-memory-of-a-graph). A buffer whose size nobody knows must not
look like an empty one there. So every `DeclaredBuffer` has a `BufferName` and a `BufferCounting`:

| `BufferCounting` | Who counts the bytes | What an operator sees |
| --- | --- | --- |
| `Measured` | The connector, on a line of the buffer's own. | The buffer with its bytes, and zero while it is empty. |
| `WithHolder` | The host, among everything the ingestor or emitter holds. What the connector reserves through its `executor` counts there too. | The bytes in that sum, and no line for the buffer. |
| `Unknown` | Nobody. A driver keeps the bytes and does not say how many. | The buffer as not measured, with its declared capacity. Every sum it belongs to reads `at least`. |
| `SharedListener` | The node's listener, which serves every domain. | Nothing in the domain. |
| `NoData` | Nobody has to. It keeps connections, positions, receipts, commands or credentials, or records on disk. | Nothing. |

The name is a short word such as `receive_queue`. It is a metric label and part of what `DESCRIBE DOMAIN`
prints, so it names the buffer and never its size, a record or a branch. Declarations of one entity share a
name, and then the mark too, only where they state one buffer under different settings: a test in
`nervix-models` holds every entity to that. [Connector Capabilities](connector-capabilities.md) lists the
name and the mark of each buffer.

Locate each buffer at the owner that creates it and releases it. A receiver queue can belong to a
transport consumer, a frame buffer to a connection, and several emitters can lease one pool from
the same named client on their server. A configured limit uses the owner's unit, such as messages
per consumer or connections per pool. The domain's measured subtotal uses observations of the bytes
that are actually held. It counts each physical allocation once.

An instance owns its buffer from start to teardown. An operation owns its buffer from request
preparation until its result is consumed or discarded. A connection or consumer owns its buffers
until it closes. A client session owns its buffers until the session ends. A named client's pool
lasts until the last local lease is released. The node owns its shared listeners.

Pulsar's driver exposes the IDs of its active consumers. The connector records the number when the
subscription opens and refreshes it during its normal poll when a report asks for a sample. Each
subscription releases its contribution on close, replacement or cancellation. The driver keeps its
receive-queue bytes private, so the report shows the message limit and consumer count with partial
byte coverage. The shared database client registry supplies the pool's identity and configured
ceiling. Internal driver storage and any owner count the driver cannot observe appear as unavailable.

A connector takes the line of each buffer it measures once, when it opens, with
`held_buffer_line(buffer)`. The bytes on it count for the entity, for its domain and in the node's held
memory, under `ingest` for an ingestor and `emitters` for an emitter. The current owner of the storage
raises the line with its allocation and holds the bytes until it releases the storage or hands it on. These
buffers are measured today:

- the frame assembly, the completed frames and the datagrams of a `SYSLOG LISTENER`;
- the response bodies of `HTTP REQUEST` and `PROMETHEUS QUERY` ingestors, as their storage grows, and those
  the `HTTP REQUEST` emitter reads for its `ON RESPONSE` arms;
- the Export requests of the OTLP emitters while they prepare and send them, and the answers they read;
- the serialized rows of a `BIGQUERY TABLE` emitter while it sizes, packs and sends an AppendRows request.

A mark states what the code does, so changing how a buffer is counted changes its mark in the same change.
`Measured` means that all the buffer holds is counted: a number of messages, a capacity or an estimate is no
measurement, and a buffer that is counted in part stays `Unknown`. The connector's tests compare the lines
it opened with its declaration's `measured_buffers`, so an entity can't declare a buffer as measured and
leave it uncounted, or count one it does not declare. The capacity of a buffer and the end of each wait
follow the declaration whatever the mark is.

### Stalled peers

Each deadline key an entity's waits name is a runtime capability, `STALLED PEER <key>`, and the
capability inventory names a scenario that observes it: a peer that stops answering during a wait
the key bounds surfaces as the entity's transient status within that bound, and the connector
retries on its policy. A listener serves many peers, so one that stalls is not the entity's status:
the bound closes that peer's connection, and the scenario observes the connection end no sooner than
the bound while the listener goes on reading its other peers. A silent endpoint accepts connections
and never answers or reads, a stallable endpoint in front of a dependency stops carrying bytes in
both directions while its connections stay open, or, armed with a count, cuts the connection that
carries a client's byte past it as a transfer that breaks partway, the NATS endpoint a scenario
controls can go down and refuse every reconnection, so a Core NATS client cannot flush, and the HTTP
and gRPC receivers can hold a response; scenarios stand them where the stall belongs. A cut resets
the client and ends the dependency's stream right behind the last forwarded byte, or leaves the
dependency's side open until the scenario ends, as a client that vanishes does. A scenario that
expects the forwarded messages at a broker takes the second form: RabbitMQ drops a publish it has
read but not handled yet when its connection ends.

### Review checklist

A change that adds or alters a connector's buffers or network waits checks that:

- every buffer between the transport and the host is declared with its name, its capacity, its overflow
  and [who counts its bytes](#counting-what-a-buffer-holds), and only a buffer already declared unbounded
  stays so;
- every buffer the connector fills itself is measured, or marked `Unknown` with its bound, and a test
  compares the lines the connector opened with its declaration's `measured_buffers`;
- every network wait is bounded by a declared deadline key, protocol interval key, clause, node
  setting, fixed bound or driver default, and only a wait already declared unbounded stays so;
- every refusal it declares says whether its sender may retry the request or the request is too
  large to be accepted at all;
- every node setting its declaration names is a setting the node declares, by its definition's
  name;
- every deadline key it reads keeps the meaning above and is read through `ConfiguredDeadline`;
- every deadline key its client declares has as its readers exactly the entities whose waits name
  the key;
- no driver call parks an asynchronous worker;
- every deadline key its declaration names has its stalled-peer scenario in the inventory.

## Entity declarations

Every connector declares its client configuration, emitter `PROPERTIES` names and closed emitter
`VALUES` names once in its driver-free declaration crate (`crates/connectors/<name>/declarations`).
It implements `ConnectorDeclarations` and exposes those lists through `ConnectorDefinedNames`.
The client schema declares keys by `CONFIG`, `INGESTOR`, `EMITTER` or `QUERY` block. The written form
comes from the key's owner and its spelling. The schema also declares which quoted driver properties
or namespaces the client accepts. See [Names inside option blocks](architecture.md#names-inside-option-blocks)
for examples. An unused list is explicitly empty (`&[]`). Every remaining connector entity fact — modes,
quiesce modes, locators, options, headers, metadata, bounds, waits and host policy — lives once in
its vocabulary declaration. Together, these declarations are the oracle the other layers read: the
grammar takes client keys, property names, closed value fields and external-name completion labels
from them, the Models and registry checks read them, the console and CLI read them without building
any driver crate, generated conformance tests hold the grammar and completion to them, and an
inventory holds the scenario suite to the runtime capabilities. Each example a declaration carries
is a complete clause the grammar accepts, so documentation can show it and generated statements
write it.

A capability joins its entity's declaration in the same change as its grammar and executable
behavior. That change also supplies its generated conformance and runtime scenario registration.
The declaration describes the product a user can execute; plans for additional connector clauses
remain in their owning work records until that delivery.

Every ingestor and emitter also declares its `DeclaredEvents`, a closed set of typed
`ConnectorEvent` identities. The generated matrix and manual regions render those names from the
declaration, including an empty set. Event names are observations, not Plexus options or driver
error strings.

An ingestor with enumerable external partitions declares that capability and the typed native
metadata field that carries its coordinate. Parametrization for inherited partitions consumes this
declaration; it cannot obtain a partition from an expression or manufacture an unobserved count.
The control plane observes source topology and commits the coherent set, grouping and epoch
before the host installs its connector plans. A connector executes that committed read set and
decides nothing about branch placement. A preserving route carries the key's immutable origin.

Readers whose brokers manage assignments still admit only the installed external set. Any retained
unadmitted native position has its capacity and overflow declared with the entity's other buffers;
pausing, seeking and subscription changes retain the normal bounded control-execution contract.

The declaration crosses each boundary once, without becoming runtime graph policy:

| Reader | What it takes from the declaration |
| --- | --- |
| Plexus grammar and completion | The connector/entity head, locator and option forms, mode bodies, header, metadata and payload names, and valid choices. |
| Registry and planner | Reference kinds, exact value and option requirements, legal modes, envelopes and batching; validation produces a typed plan before execution. |
| Connector host | The validated plan, the declared [host policy](#ingestor-host-policy), metadata, payload facts, bounds and waits; the host owns routing, retry, quiesce, flush and acknowledgements. |
| Console and inspection | Entity choices, confidential client keys, effective defaults and the canonical or descriptive presentation. |
| Memory report and metrics | The name, the mark and the capacity of each buffer, so that one nobody measures is [named and not left out](#counting-what-a-buffer-holds). |
| Manuals and checks | The generated capability matrix, conformance tests and scenario inventory described below. |

Three evidence layers hold this boundary to its declaration. Generated Plexus conformance tests
check parsing, completion and accepted or refused construction; the test-only fake connector checks
host policy and value retention, including registered Shuttle interleavings; production-owner tests
and public scenarios through the real transport establish each connector's delivery and declared
runtime capabilities. The matrix and inventory checks catch a missing or stale documentation row
or scenario registration, but neither substitutes for observing the transport.

| Side | What the entity declares |
| --- | --- |
| Ingestor | Header reads, the typed metadata fields in their order, its [host policy](#ingestor-host-policy), the reference its body names, its position class and acknowledgement confirmation; the [outcomes](#failure-and-observation) it declares for its outside system's answers; its [bounds](#bounds-and-deadlines); the delivery modes its ingestors may name and the quiesce modes its transport can honor, each with the option choices it requires; its instancing, with the option choices `INSTANCES PER TRANSPORT PARTITION` requires where the entity offers it and those a fixed count above one requires; the locator, which is the keywords and the external name with its completion label and an example its rule admits, and any alternative locators a body may write instead of it, each with its own keywords and name; and its options in the order a statement writes them, each with its value type, presence and default, and choices. |
| Emitter | Header writes; its [bounds](#bounds-and-deadlines); the reference its body names (a client of one connector, a domain `PROMETHEUS ENDPOINT`, the object store an Iceberg emitter writes to, or the schema of a client emitter's native batches); how its body is formed (a codec, a codec or `WITHOUT BODY`, `VALUES`, or native output); its `BATCH` legality, which is required, optional with the protocol maximum, or unavailable with its reason; whether a batch needs the codec's batch transformation; its publishing modes (or none when writes complete synchronously in process, in which case the execution plan carries `EmitterReopenPolicy::None` explicitly with no hidden default); whether a transfer of several messages can break partway, and if so its transfer unit and the modes and client transports where it can, or that its emitters take no `ON LOST IN FLIGHT`; its locator and options; what its `error.external_code` holds, which is the name of its outside system's code space, the form a code takes there, an example and the [outcomes](#failure-and-observation) it declares for particular answers, or nothing where its destination answers with no code of its own; and its envelope clauses and `PROPERTIES` keys, of which `KAFKA TOPIC` declares `TIMESTAMP`, `PULSAR TOPIC` declares `TIMESTAMP` and `DELIVER AFTER`, `SQS QUEUE` declares `DELAY` and `DEDUPLICATION ID`, the two RabbitMQ emitter entities declare `PERSISTENT`, `MANDATORY`, `TIMESTAMP` and their AMQP basic properties, `MQTT TOPIC` declares `RETAIN` and its publish properties (every entity's `PROPERTIES` keys are written without quotes in lower case), and every entity refuses clauses and keys it does not declare. |
| Client | Whether it is pooled and bounds its pool with `POOL SIZE`, whether `MAX REQUESTS` is optional or required where it takes one, and which other options its statement accepts, such as a WebSocket client's signaling protocol. A client can be declared for exactly one use, so that it holds one use-specific block and never two. Every key declares its clause (`CONFIG`, `INGESTOR`, `EMITTER` or `QUERY`), readers, required or optional presence, default, value type, confidentiality, file role, whether its file must come from the client's own `MOUNT`, and Nervix or driver ownership, which also decides once how the key is written in Plexus: Nervix-owned Plexus-word names are written without quotes in exact lower case, while driver-owned keys, delegated namespaces, `HTTP` `'secret.<name>'` keys and non-word keys stay quoted. The parser checks key names, letter case, block placement, duplicate unquoted keys and allowed quoted forms at the key, and completion offers the block's remaining unquoted names and declared quoted driver keys. The client is validated at `CREATE` and `ALTER`. At a binding, the registry checks shared settings and the block for that entity's use. It refuses keys the entity cannot use and missing required keys, including on an alteration of an already-bound client. An entity can impose an additional rule on its own binding. For example, a SYSLOG LISTENER binds a literal socket address, needs a TLS identity over TLS and can use `connect_timeout_ms` for a TLS handshake. The declaration explicitly names delegated property namespaces and reserved keys, the statement clause that sets a reserved key a statement owns, which its refusal names, and the other names its driver reads for one property: each pair of names with the one the client accepts, and a prefix the driver strips from a key before reading it, with the driver's own properties that begin with it. Parsing, canonical rendering, validation, composed-grammar completion, console previews, public inspection and the generated key reference read this one schema. |

Plexus client definitions start with `CREATE [IF NOT EXISTS] <CONNECTOR> CLIENT <name>`. The
composed head and canonical rendering use the vocabulary's connector kind; a console choice uses
that same head. Pool bounds, when declared, precede the optional resource mount. WebSocket
signaling precedes its mount. This syntax does not change which layer interprets configuration or
how clients connect, pool or execute.

Emitter heads name the connector and entity: `CREATE [IF NOT EXISTS] <CONNECTOR> <ENTITY> EMITTER
<name>`. The shared input grammar owns the optional `ATTACHED | DETACHED` body clause after the
complete relay list and its optional `COLLECT FOR`, before materialized-state dependencies and
`TO`. Its default is `AckMode::default()` (`ATTACHED`); canonical rendering writes it explicitly
there. This input acknowledgement contract is separate from each entity's declared publishing
`MODE`, and its Model field, plan interpretation and runtime completion point keep the same meaning.

Client keys are lowercase and case-sensitive; Nervix-owned Plexus-word keys are written without
quotes in exact lower case, and the parser refuses unknown, wrong-case, misplaced-block, repeated
unquoted, and disallowed quoted keys at the key. The pure registry still performs complete Model
validation and refuses unknown, repeated, missing-required or mistyped Nervix-owned keys, mutually
exclusive keys, incomplete TLS identities and, for a client written for one use, a missing or a
second use-specific block before a candidate can become an active graph. It also refuses a key its
driver reads as another name for a property the client accepts under one name, and a key written
under a prefix the driver strips, since the driver would apply whichever of two entries for one
property it was handed last. Kafka properties and object-store/catalog properties are explicitly
driver-delegated; database, Redis, RabbitMQ and NATS address query options belong to their driver.
Undeclared delegated values are confidential in public inspection. Drivers retain their existing
trust policy: HTTPS without a custom CA uses their built-in roots, while MQTT's `mqtts` address
requires its declared `tls_ca_file` before commit and a plaintext `mqtt` address refuses it, as it
refuses the client certificate pair. Conditional presence belongs to the key declaration.
Configured CA replacement or augmentation follows the connector's documented policy. A Nervix-owned custom file must be readable; it does
not disable verification or silently fall back when unavailable.

The server composition root extends the existing changed-model binding boundary before standalone
mutation or transaction commit. It renders mount templates using the resource resolver and checks
the rendered schema and Nervix-owned file paths on the blocking runtime, charged to command memory.
Where a key takes its file only from the client's mount, a client without a `MOUNT` is refused, and
so is a path that leads out of the mounted version once links and parent components are resolved.
The Elasticsearch API key, password, bearer token and certificate files and the Snowflake access
token and certificate files are such keys.
A full command memory class or busy blocking threads hold the inspection back during request
preflight exactly as when a model step applies under an accepted transaction or restore; lack of
room has not judged the configuration. The service task's existing shutdown cancellation ends the
wait. A charge larger than the whole
class or a closed executor still fails inspection, and no uncharged config copy is made while waiting.
Rendered values also pass the WebSockets configuration owner, which holds a schema-valid
WebSockets client to an endpoint without a fragment or user information, counts within their ranges
and a derivable idle deadline, and the Prometheus API-root owner;
an optional Redis `max_message_size` passes the same range rule a Redis ingestor reads it by. The
two keys only that ingestor requires, `max_message_size` and `idle_timeout_ms`, are required when it
opens, because a client used only by emitters needs neither.
MQTT's representative first instance uses the same instance-template renderer as execution.
Connector-owned offline parsers check librdkafka property names and values, sqlx and mysql_async
options, Redis connection information, lapin AMQP URIs, NATS server addresses, ZeroMQ endpoints,
Sentry project DSNs, the certificate a WebSocket client's `tls_ca_file` holds, Elasticsearch's
selected authentication and certificate file, and Snowflake's access token and certificate file.
They create no connection, consumer, producer, DNS lookup or remote side effect. Checks requiring
the remote service still belong to client initialization. The registry names no connector crate
and runtime receives entries and pinned mounts rather than a Model.

A BigQuery client takes exactly one of `token_file` and `workload_service_account`. The declaration's
`SignInMethod` decides which endpoints the chosen one admits, and the Model, the preflight and the
connector all ask it. Checking a service account's name contacts nobody: whether Google lets the
node act as that account shows when an emitter first signs in.

The Elasticsearch preflight and open read one encoded API key file, a username and password file,
or a bearer token file through the same declared keys. The mount owner checks the selected file's
confinement. The connector reads one bounded credential and builds a sensitive HTTP authorization
header for that named client's HTTPS origin. Its open uses the host's admitted transport, and its
requests use only the established identity. Each named client is configured for one use. Emitters
can share that client and its request limit.

ZeroMQ uses its socket driver's endpoint parser for both TCP and IPC addresses. Its `bind` key
uses the shared Boolean parser at the connector boundary, so a malformed value is a configuration
refusal before either a PULL or PUSH socket opens; an omitted value selects connect. A listening
client's `max_connections` and every client's required `max_message_size` are read by the same
readers that give every socket of the client its limits, so a size above the most one allocation
holds is refused before the client is stored.

The shared ingestor and emitter hosts pass the resolved client settings in each ZeroMQ entity's
plan. `open` prepares the PULL ingestor or PUSH emitter without binding or connecting. On
`resume`, the connector creates its socket if it has none, with the client's `max_message_size`
on every frame its peers send, a listening client's `max_connections`, and a send high-water mark
of one message, since every send waits until the driver has written it, and binds or connects as
configured.
A failed bind or connect leaves the same connector instance available for the host to resume
again.

When a PULL receive or PUSH send fails, the connector drops its socket and reports the failure.
The host controls when to try again and calls `resume` on the retained instance to acquire a new
socket before reading or publishing again. Dropping the PUSH socket also ends any partial frame
write from a timed-out send.

When the host suspends a PULL ingestor, the ingestor keeps its socket open and leaves unread
messages with the transport. Its declared host policy flushes with the intake group, and the
host waits for room before taking more messages.

The MySQL offline check also applies the vocabulary's pooled-client reserved-key declaration to
URL query parameters. A pool override is a value-free refusal naming `POOL SIZE`, before storage
or connection attempts; the host uses that same declaration for resolved configuration. MySQL's
current client schema declares `addr`, the pool acquire/lifetime/maintenance keys, `timeout_ms`,
`tls_ca_file`, `tls_cert_file` and `tls_key_file`, with paired certificate and key files. The
vocabulary validates nonnegative idle milliseconds and positive whole-second maximum ages before
commit; the driver never truncates a declared maximum age. Its
table declaration admits one or two nonempty, case-preserving identifier parts, and the connector
quotes each part separately. Its declared placeholder bound is shared with the statement divider;
the bound narrows rows by mapped column count. The [MySQL manual](emitters.md#mysql) gives its
exact binary binding and conflict semantics.

Its `verify_entity` prepares the emitter's insert for one row, which the server answers as it would
the insert while it stores nothing: a missing table, or the missing database of a two-part name
(1146, 1049), is named, a missing column (1054) is named after the connector reads the table's
columns from `information_schema.COLUMNS`, a target that cannot take the insert (3105, 1471) cannot
be used as configured, another answer the entity declares a misconfiguration refuses the client
access, and every other failure leaves the table undecided. A prepared insert stays good until an
insert's answer says the setup is wrong. The entity's declared table classifies every answer by its
error number first and by its SQLSTATE's class after: classes `22` and `23` and the numbers 1153,
1265, 1366 and 3819 refuse the insert's rows, a refused login, a missing database, table, column or
privilege and a table that cannot take the insert are misconfigurations, and every other answer
leaves the rows unresolved for the host to retry. A pool whose first connection the server refuses
as configured fails to open as a misconfiguration. So does one whose login the driver cannot
complete, because the server asks for an authentication method the client does not use: one the
driver does not implement, such as `sha256_password`, which the server also asks for instead of
refusing an account that does not exist, or a cleartext or old-password login the client's address
does not enable. The connector reads that from the driver's typed error, since the server sent no
answer, and a checkout refused either way fails its write as a misconfiguration and refuses the
table check.

The insert measure counts SQL text and binary bound values, excluding packet headers, parameter
types and the execute null bitmap. It does not narrow a write by the server's
`max_allowed_packet`; operators leave protocol headroom below that setting. Mounted TLS files
enable TLS. They preserve the URL's verification policy when `require_ssl=true` selected one,
otherwise starting from the driver's TLS defaults. The node's shared pool validates
one connection at open, then its minimum keeper waits one second before each pass and counts
checked-out connections together with idle ones. Its `timeout_ms` is an operation bound, shared
with that keeper, rather than a bound on the complete maintenance pass or emitter flush.

The Postgres client schema declares its address as a driver URL whose scheme and `sslmode` Nervix
owns: validation and the connector read the one TLS policy through the same declared option, and
a missing, repeated or undeclared choice is a value-free refusal before storage. The TLS files are
conditioned on `sslmode=verify-full` in that schema. Before commit, sqlx's offline parser refuses a
value it cannot read for an option it knows, such as `port`, and ignores an option it does not
know, logging a warning that names it. Offline validation and pool setup use the same options
builder. URL and driver parsing failures keep their original types beneath the configuration
context. Public configuration messages use safe details without quoting the address or its
credentials. The driver fills what the URL leaves out from the node's environment, its `PG*`
variables and password file, and under `verify-full` trusts its bundled
`webpki-roots` set together with the certificates in `tls_ca_file`; the connector applies the
client's TLS files over the URL's own `sslrootcert`, `sslcert` and `sslkey`. Its `verify_entity`
reads the table and the declared type of every mapped column, and the connector keeps those types
until an answer says the table changed. Each insert binds the types it casts to, and reads the
columns' types again within the same statement: it stores its rows only while they still match, and
answers with the types it read, so a write stays one statement and a column whose type changed is
written with its new type from the next insert on. The entity's declared SQLSTATE table classifies
every answer: classes `21`, `22` and `23` refuse the insert's rows, a refused login (class `28`), a
missing database, schema, table or column (`3D000`, `3F000`, `42P01`, `42703`) and a missing
privilege (`42501`) are misconfigurations, and every other answer leaves the rows unresolved for the
host to retry. An undefined table, schema, column or type, and a cast its column no longer takes
(`42804`), make the next attempt verify the table again. Its table declaration admits one or two
nonempty, case-preserving identifier parts, which the connector quotes separately in the insert and
the table's lookup. Its
declared batch maximum is the largest protocol message the server reads, the same bound the
statement divider keeps every insert within, and its conflict rule is the vocabulary's, which the
grammar applies at `CREATE`. The pool reads `pool_acquire_timeout_ms`, `pool_idle_timeout_ms`,
`pool_max_lifetime_ms` and `pool_test_before_acquire` from the client's effective entries, so each
default is written once, in the client schema, and the same value reaches inspection and the pool.
The [Postgres manual](emitters.md#postgres) gives its native value bindings and conflict semantics.

Offline refusals keep their driver cause beneath `OfflineClientConfigError`; lapin's URI parser
exposes only a string, which remains an attached diagnostic. Public command outcomes select reviewed
key-bearing contexts without rendering driver diagnostics that may contain credentials. Worker
admission and cancellation failures remain inspection failures, rather than invalid-key diagnoses.
`SHOW CREATE CLIENT` and configured-choice/browser previews use the declared confidential
projection, masking secrets and address credentials/query options as `********`. Complete canonical
serialization retains values for strongly persisted configuration and backup archives; archives
remain secret-bearing under [Backup And Restore](backup-and-restore.md). Existing entity `DESCRIBE`
output references clients by name and does not print their CONFIG.

A client schema may also declare a family of secret keys its operator names, as the `HTTP` client
does with `secret.<name>`. Nervix owns these keys and no driver reads them, so the family is not a
delegated namespace: `ownership_label` stays `Nervix`, and the client stays strict about every
other key. Inspection masks them as it masks a key with no public declaration. An `HTTP REQUEST`
ingestor reads one with a `CLIENT SECRET '<key>'` header value. The statement holds only that name,
the registry refuses at `CREATE` and `ALTER` a name its client does not hold or does not keep
secret and a value no header can carry, without quoting the value, and the connector takes the
value from its rendered configuration at open and marks the field sensitive.

`DESCRIBE CLIENT <name>` reads the stored client in the selected domain and reports its connector
and effective CONFIG. The schema represents an optional key with a declared default separately
from a key with no default. It applies defaults only to omitted keys and never substitutes for an
invalid explicit value. Client inspection marks those supplied defaults with `(default)` and uses
the same confidential projection as `SHOW CREATE CLIENT`. Runtime initialization consumes that
same effective-entry projection. Stored Models, archives and canonical `SHOW CREATE` retain the
authored entries; default metadata lives only in the current vocabulary declaration.

A mode or a quiesce mode that needs an option choice declares the choices that meet it: an MQTT
topic's `ACK` modes and its `SUSPEND` require `SESSION PERSISTENT` and `QOS 1` or `QOS 2`, the
session a broker keeps messages for, and the ingestor answers which choices its statement made. A
statement that names a mode without the choices it requires is refused at `CREATE` and `ALTER`
with the vocabulary's typed `UnmetDeliveryRequirement`, which names every required choice and what
the statement writes for each. A publishing mode declares its choices the same way: an MQTT topic's
`NO ACK` requires `QOS 0` and its `ACK` requires `QOS 1` or `QOS 2`, the destination answers which
choice its statement made, and `UnmetPublishingRequirement` is the refusal. Whether an ingestor can
honor a quiesce mode, whether an emitter accepts a publishing mode, whether its body needs a codec,
and the batching contract with its maximum and refusal are all read from the declaration. The
registry, planner and console consume those facts without another allowed-value table.

`REDIS PUBSUB` shares one channel-name rule between ingestion and emission: a nonempty literal
of at most 1,024 UTF-8 bytes, passed through without normalization or wildcard interpretation.
An ingestor's body locates what it reads by that `CHANNEL` or, as the entity's one alternative
locator, by a `PATTERN`: a nonempty literal of at most 1,024 UTF-8 bytes that Redis matches as a
glob, also passed through exactly as written. Every message exposes `metadata.channel`, the
channel it was published to, and `metadata.pattern`, the pattern that matched it, null for a
`CHANNEL` subscription; a delivered channel that is not UTF-8 text reads as a null
`metadata.channel`. Its declaration permits `NO ACK` in both directions and `BUFFER`/`DROP` for
intake, since Redis retains no Pub/Sub backlog. Pub/Sub carries no transport headers or emitter
envelope. Redis's own bulk-length refusal stays a record outcome; the emitter declares optional
batching without a learned size ceiling. The emitter's declared driver limits state that refusal,
after which Redis closes the connection that sent it, and the ingestor's state the server's
`client-output-buffer-limit` for Pub/Sub clients, at which Redis closes a subscription whose
unsent messages it holds and loses them. The Redis-specific declaration tests, generated grammar
conformance and one-/three-node public declaration scenarios qualify these facts together, and
the pattern subscription's runtime scenario observes both metadata fields.

`SQS QUEUE` shares one queue-name rule between ingestion and emission: 1 to 80 ASCII letters,
digits, `-` and `_`, where a FIFO queue's name ends in `.fifo` within those 80 characters, passed
through exactly as written. The ingestor declares `ACK SEQUENTIAL`, `ACK PARALLEL` with a window
of at most the ten messages one receive returns, `INSTANCES`, and `SUSPEND` for intake, since the
queue keeps a message until the ingestor deletes it, and its typed metadata is the message identity,
send and first-receive times, receive count, group and deduplication identifiers, sequence number
and sender identifier. The emitter declares `MODE ACK` alone, a required `SEND SINGLE` or
`SEND BATCH` request shape, and `FIFO GROUP`, which a `.fifo` queue requires and a standard queue
refuses. The request shape is emit-only and the parallel receive ingest-only. Message attributes
are its headers in both directions, as `last_wins` exact names: the ingestor reads each value as
text, and the emitter writes a `STRING` as a `String`, an integer as a `Number` and `BYTES` as a
`Binary` attribute. The emitter declares the `DELAY` and `DEDUPLICATION ID` envelope clauses, which
the registry holds to a standard and a FIFO queue respectively, and optional batching up to the
1 MiB SQS admits in one message. An SQS client declares only the keys its connections read, each
in both directions: the required `endpoint`, `region`, `access_key_id` and `secret_access_key`, and
the optional `session_token`, `timeout_ms`, which bounds every request, and `tls_ca_file`. An SQS
connection trusts `tls_ca_file` alone, or the platform's roots without it, takes no proxy and
presents no client certificate, so the client declares neither a proxy nor a client-identity key.
The SQS-specific declaration tests, generated grammar conformance and one-/three-node public
declaration scenarios qualify these facts together.

The SQS ingestor and emitter open from plans containing the queue name and the rendered client
configuration. The emitter's plan also carries the send shape. At open, each instance builds its
own SDK client through the shared builder, using the node resolver from its host handle. The first
request to SQS is the queue lookup, the host's verification after the instance's first resume. The
instance must resolve the existing queue's URL before it can receive or send messages, and it keeps
that URL once the lookup succeeds. If the service is unreachable, the host retries on the entity's
policy using the same instance. A failed request keeps the instance's client and resolved URL,
except one the service answers with a queue it does not have: the instance then looks its queue up
again before it receives or sends anything more, and settles the messages it already received
through the URL they arrived on. See [DNS for ClickHouse and SQS](#dns-for-clickhouse-and-sqs) for
the connection and deadline contract.

The host owns intake and retry scheduling. On emission it evaluates the planned `FIFO GROUP`,
message attributes and envelope values and passes them with the record. The emitter validates
those values against SQS limits, sends the selected request shape and reports per-record outcomes.
In a batch answer, the first recognized result for each entry decides its outcome. Nervix settles
confirmed or definitively refused records once and leaves the rest for the host to retry. A
temporary failure names the affected entry and the service's code. Repeated results, unknown
entries and omitted results have distinct diagnostics.
The ingestor keeps the receipt handle SQS assigns to each received message. It uses that handle to
delete an acknowledged message or to make a rejected message visible again.

`NATS SUBJECT` holds both directions to one subject rule: at most 1,024 UTF-8 bytes of
`.`-separated tokens, none empty, without whitespace or control characters, kept exactly as
written. A subscription may write `*` for one token and `>` for every remaining token, each only
as a whole token and `>` only last; a publication subject admits neither, since a message is
published to one literal subject. The vocabulary owns the isolated parser for this NATS server
2.11 subject contract; its 1,024-byte bound and refusal of embedded wildcard characters are
Nervix restrictions, rather than server limits. The queue-group name has a separate rule because
it has no subject-token grammar. The ingestor declares `NO ACK` with a required `QUEUE GROUP` and
`INSTANCES`, and `BUFFER`/`DROP` for intake, because Core NATS keeps no backlog, position or
acknowledgement for a subscriber. Both directions retain every header pair in wire order, including
interleaved repeated names, and match names exactly. The ingestor declares `metadata.subject` and
`metadata.reply` as `STRING`; the subject is the concrete delivered subject and the reply is null
when absent. The subject emitter declares Core `NO ACK` publication, codec payloads, the
`REPLY TO` envelope clause, and optional batching without a protocol maximum: each server
announces its `max_payload`, and the client refuses a message above it before writing it. The
unpooled client's Nervix-owned keys are the address, `timeout_ms`, the TLS files and the optional
authentication keys `token`, `credentials_file` and `nkey_seed`. Its schema declares the latter
three mutually exclusive and confidential, and identifies `credentials_file` as a mounted file.
Both sides build authentication and TLS options through one connector-owned builder, then attach
their own connection-loss notifications or reconnect policy. Token authentication uses the driver;
nkey and JWT credentials use its auth callback with AWS-LC Ed25519 signing. The maintained
format-only [NKey fork](https://github.com/nervix-io/nkeys) validates the fixed-size user seed's
canonical base32, exact user prefix and transcription checksum, and encodes its public key.
The maintained [NATS driver fork](https://github.com/nervix-io/nats.rs) parses credentials into
borrowed JWT and seed sections without enabling its signing backend. Parsing preserves LF/CRLF,
trimmed lines, either section order, explanatory text and an end marker at EOF, without allocating
or caching a regular expression. Public-key encoding allocates only its returned string.
The connector reads a mounted credentials file through ordinary blocking I/O. Its immutable mounted length is charged to
credentials memory before allocation or reading, and that charge stays until the temporary bytes
are cleared. Cancellation is checked before and after the bounded file read. Admission or execution
refusal judges no credential and remains a retryable initialization failure, distinct from invalid
configuration. Decoded seed bytes and temporary file bytes are cleared on drop. Reading preserves
the filesystem's typed I/O cause without rendering the path; parsing
preserves a value-free typed authentication cause. A server's refusal of the login, its
`-ERR 'Authorization Violation'`, is the typed answer `NatsAnswer::LoginRefused` beneath the
connection failure, a misconfiguration of every NATS entity; see [NATS server
refusals](#nats-server-refusals). The cryptography chapter records the signing owner and its FIPS
limits.
The address's userinfo and query options belong to the driver and are masked in inspection. The
NATS-specific declaration tests, generated grammar conformance and one-/three-node public
declaration scenarios qualify these facts together.

`NATS STREAM` is JetStream's side of the same client: an ingestor names a stream and one durable
pull consumer of it, both an operator's, each held to the server's own name rule of 1 to 255 bytes
without whitespace, control characters, `.`, `*`, `>` or a path separator. It declares
`ACK SEQUENTIAL` and `ACK PARALLEL`, `SUSPEND`, `BUFFER` and `DROP`, the `broker_redelivered`
position class and the `answered` acknowledgement confirmation, and ordered header pairs.
Its metadata starts with the delivered subject and reply, then the stream and consumer names,
the `U64` stream sequence, the server's publication timestamp as `DATETIME`, and the `U64` delivery
count. The delivered reply is the `$JS.ACK` subject used for settlement. Delivery metadata is
decoded only for fields a program requests. The ingestor retains its opaque acknowledgement
independently of metadata decoding. A malformed metadata field, a nonpositive sequence or delivery
count, or an out-of-range publication timestamp carries a typed field failure through retention
and replay. A requested invalid field refuses its row through the ingestor's own error arms, after
`FILTER WHERE` and before event-time selection. An unread field refuses nothing. One synchronous
visit borrows and parses the acknowledgement once, only if a requested stream field needs it;
no metadata is persisted.
Its connector looks the consumer up when an instance resumes, never creates it,
and refuses a push consumer and one whose acknowledgement policy is not explicit. That lookup is the
instance's verification, so it performs no separate one: a stream or consumer JetStream does not
have is `EntityVerificationError::Missing` naming it, a lookup the server refuses is `Refused`, a
lookup that learns neither is `Unavailable`, and a consumer of the wrong kind or policy is the
setup's too. Each but `Unavailable` makes the resume a misconfiguration. The NATS STREAM client's
required `max_pull_bytes` goes in its `INGESTOR` block. If the consumer's `MaxRequestMaxBytes`
is smaller, the connector reports both values and waits for a configuration that can run.

The NATS connection reader uses the configured client's required `max_message_size` on every
incoming protocol frame, including handshake traffic, server replies and subscription messages.
The driver checks the complete frame size when it reads the size line. The same cap bounds an
unfinished protocol line. It runs before any per-subscription delivery checks and cannot be
increased by a server announcement. A server whose `INFO` announces a larger `max_payload` is
refused: in the `INFO` that opens every connection, before the client sends `CONNECT`, and in an
`INFO` the server sends later on an open connection. An announcement equal to `max_message_size`
is accepted. `max_payload` counts a message's headers and payload but not its protocol line, so a
message within the announced size can still arrive as a frame above `max_message_size`, and the
frame check still refuses it. On either refusal the connection closes without a reconnect and the
driver signals a typed client failure with both sizes, `Announced` or `Frame`, which the shared
NATS client options hand the instance's `ClientReceiveStop`. The host ends the connector instance
and leaves ordinary transport retries and record settlement to their own contracts. The refusal is
never a record's outcome and never retried.

One request at a time asks within the host's delivery window, the consumer's `MaxRequestBatch`
and `max_pull_bytes`. It waits without expiry or for the consumer's `MaxRequestExpires`. The
inbox holds the requested deliveries and the completion notices from the current and preceding
requests. JetStream counts the original subject, acknowledgement subject, headers and payload.
An exact fit ends the request at once. When the next delivery exceeds the remaining bytes,
the connector requests one delivery alone. The driver applies the same subscription size limit
and discards an oversized delivery incrementally. The connector sends `+TERM` for it and hands
the host its permanent error after JetStream confirms the settlement. The host counts the
oversized delivery and reports it as a failure that names no row. A delivery that fits the limit
follows the ordinary intake path.

Each ordinary delivery is settled individually: acknowledging sends `+ACK`
and rejecting sends `-NAK` to the delivery's own subject as a request, and each returns once the
server answered, within the client's request timeout. Suspending or closing releases the pull.
The driver enqueues the drain command. The connection task queues an unsubscribe frame and checks for
incoming deliveries before it closes the inbox. Nervix reads the deliveries already handed to the
inbox, queues each one's `-NAK`, and waits for the driver to flush the writes to its socket. Local
flush completes the release while the server can still be processing those writes. A `-NAK` the
server receives makes its delivery eligible for immediate redelivery. Otherwise a delivery that is
still unacknowledged becomes eligible again at the consumer's `AckWait`, within the operator's
retention and delivery limits.

The client's optional `timeout_ms` covers the whole release from the drain command through the final
flush. Loss of that connection also ends the release, including when the driver is still trying to
reconnect. Without `timeout_ms`, the release can wait on a connection the driver still considers
live. On expiry, Nervix reports the release failure and leaves settlement of any remaining deliveries
to JetStream. The scripted owner tests and one- and three-node JetStream scenarios cover delivery,
redelivery, suspension, the release deadline, missing entities and failover.

A `NATS STREAM` emitter names an operator-provisioned stream and one literal publication subject.
Its `verify_entity` looks the stream up after each connection, and reports the missing external
entity if it is absent. Every record carries the expected-stream header. The stream and the subject
are the same for every record, so a publish no stream answers, because no stream captures the
subject, and one JetStream refuses with error code 10060, because another stream captures it, are
misconfigurations: the records stay pending, and the emitter looks its stream up again before it
publishes more. A record larger than the stream's maximum message size (error code 10054) or the
server's `max_payload` is a `destination_limit` rejection.
`MESSAGE ID` writes `Nats-Msg-Id` from the host's once-evaluated envelope, so an uncertain retry
keeps the same ID and JetStream can deduplicate it. The emitter bounds in-flight publishes by the
ACK window and each PubAck by `ACK TIMEOUT`, settling confirmed records through the shared
confirmation window before retrying unresolved records. It never creates a stream or persists
hot-path records. Core `REPLY TO` is evaluated through the shared envelope owner and retained with
the payload across retry. The connector checks the reply against the publication-subject rule
before handing it to the driver. Both NATS connection builders require TLS for a `tls://` address,
including on subsequent connections. The pinned driver owns ordered header encoding and decoding.
The shared client-options builder selects its validated transport projection: folded values are normalized in the
existing frame allocation, which the payload already retains, and compact checked offsets make
header visits borrow each immutable name and value directly. The offsets fit the NATS server's
[signed 32-bit payload bound](https://github.com/nats-io/nats-server/blob/main/server/server.go);
the decoder still reports an offset-conversion failure for a peer outside that contract. Outbound pairs move into the driver without copying names or values; the driver
checks the complete encoded size before allocating the wire buffer. Stream-reserved message ID
and expected-stream headers override only exactly spelled names and leave other repeats in their
written positions. The SDK authoring view retains indexed lookup and its JSON contract, including keys with empty
value arrays. Header maps use a shared immutable handle, with copy-on-write for SDK authoring;
Nervix constructs its complete outbound projection once. The handle and its optional field are
both smaller than an inline indexed map, including for deliveries without headers. Borrowed
transport visits and clones allocate nothing. Driver-owner checks cover populated shapes,
long repeated names, large values, continuation folding, empty payload ownership, byte counts
and reserved overrides. The connector never reconstructs transport order from a map.

`MQTT TOPIC` keeps a subscription's topic filter and a publication's topic exactly as written,
letter case included, within MQTT's 65,535-byte string. A filter may write `+` for one level and
`#` for every remaining level, each only as a whole level and `#` only last, but its first level
is not `$share`: every instance subscribes through the shared subscription
`$share/<domain>~<ingestor>/<filter>` that Nervix forms, so a filter naming its own would match
nothing. A publication topic admits neither wildcard. Every ingestor statement writes its
`SESSION CLEAN` or `SESSION PERSISTENT` and its `QOS 0`, `QOS 1` or `QOS 2`, neither of which has a
default. The ingestor declares `NO ACK`, and `ACK SEQUENTIAL`, `ACK PARALLEL` and `SUSPEND` only
with `SESSION PERSISTENT` and `QOS 1` or `QOS 2`, the session a broker keeps messages for and
redelivers after a lost connection; `BUFFER` and `DROP` stay connected under any session. The
ingestor's headers are a publish's MQTT 5 user properties, `ordered_repeats` exact names, and its
metadata is the delivered packet's topic, retain flag, quality of service and duplicate flag, then
its content type, response topic, correlation data and message expiry. The emitter writes ordered,
repeated MQTT 5 user properties through its text header model. Every emitter statement writes
`QOS 0`, `QOS 1` or `QOS 2`, which has no default,
and its modes declare what each can complete: `NO ACK` only with `QOS 0`, which nothing answers, and
`ACK` with either window only with `QOS 1` or `QOS 2`, which a broker answers with `PUBACK` or
`PUBCOMP`. The start plan holds the two as one value, so the connector receives no pairing the
declaration refuses. The emitter connects a clean session at `QOS 0` and a persistent one otherwise,
and declares that as a driver limit rather than an option, together with the session a new client
cannot resume. Its envelope declares `RETAIN` and the exact unquoted lower-case `PROPERTIES` keys `content_type STRING`,
`message_expiry U32` (seconds), `response_topic STRING` and `correlation_data BYTES`. The connector
validates MQTT string/binary field bounds and the response topic before handing a record to its
driver. Packet measurement includes the complete property section and its variable-length prefix;
the retained payload keeps the same envelope for every retry. It takes codec payloads and optional
batching up to the Maximum Packet Size each broker declares when the client connects. The unpooled
client's keys are
all Nervix-owned: `addr` names the broker by `mqtt` or `mqtts`, a host and a nonzero port, and
nothing else, since a connection reads no credentials, path, query or fragment from it;
`client_id`; and the TLS files, of which `tls_ca_file` is required exactly with `mqtts` and the
client certificate pair is permitted only with it. The MQTT-specific declaration tests, generated
grammar conformance and one-/three-node public declaration scenarios qualify these facts together.

`KAFKA TOPIC` shares one topic-name rule between ingestion and emission: 1 to 249 ASCII letters,
digits, `.`, `_` and `-`, other than `.` and `..`, passed through exactly as written. Its ingestor
declares `NO ACK`, `ACK SEQUENTIAL` and `ACK PARALLEL`, `SUSPEND` as its only quiesce mode, since
the topic keeps its records after they are read and a suspended ingestor resumes from its position,
and a required `OFFSET BY` choice between the domain's replicated offsets and a named consumer
group. Its emitter declares `NO ACK` and `ACK` with either window, optional batching with no
protocol-fixed batch limit, since the producer's configurable `message.max.bytes` bounds each record
it writes, the `TIMESTAMP` envelope clause it writes as each record's `CreateTime`, and no other
envelope clause or properties. Headers are `ordered_repeats` exact names in both directions; the
ingestor's metadata is the record's topic, partition, offset, binary key, timestamp, timestamp kind
and tombstone flag. A Kafka client
requires `bootstrap.servers`, without which no consumer or producer reaches a broker. Every other
property is librdkafka's, checked offline before commit, except the keys Nervix sets itself on the
consumers and producers it runs, which the client refuses: `group.id`, `auto.offset.reset`,
`enable.auto.commit`, `enable.partition.eof` and `delivery.report.only.error`.
`allow.auto.create.topics` belongs to librdkafka and may be set in the client. The ingestor's
offset and delivery modes own its group and automatic commits. The consumer group's `START AT`
sets `auto.offset.reset`, and domain-offset consumers set it to `earliest`; a client that writes
that key is refused with the statement clause to use. Consumers disable EOF events and
use librdkafka's default of no topic auto-creation when the client does not set the key. Producers
use librdkafka's default of allowing it and request every delivery report so retained records can
be released. If the broker allows implicit creation, a producer's topic lookup may cause it;
otherwise the operator provisions the topic. Nervix sends no topic-creation request. Offline
validation creates only a native configuration object; broker reachability, authentication and topic availability remain
runtime checks.

A Kafka fetch failure ends the batch being gathered. The ingestor hands any gathered records to
the host and keeps the typed failure in its declared one-report buffer. The next admitted read
reports it before polling Kafka, with the same failure classification as on the first fetch. The
buffer also holds a record conversion error or a batch deadline that the clock cannot represent.

librdkafka reads some properties under two names and applies the one it is handed last. The client
declares each such pair, read from
the vendored librdkafka 2.12.1, and accepts only the Apache Kafka Java client's name. It also
declares librdkafka's `topic.` prefix, under which librdkafka reads any default-topic property, and
refuses a key written under it, except librdkafka's own global `topic.` properties. So every
property has one name, and the offline check and every consumer and producer see one value for it.
A Kafka connector test pins the pairs and the prefix exceptions to the linked librdkafka through its
own name lookup. The Kafka-specific declaration tests,
generated grammar conformance and one-/three-node public declaration scenarios qualify these facts
together.

`PULSAR TOPIC` shares one topic rule between ingestion and emission: a local name, which the
connector places in its client's namespace, or a fully qualified
`persistent://tenant/namespace/topic` or `non-persistent://tenant/namespace/topic`, sent as
written; at most 1,024 bytes without whitespace, control characters or an empty level. The
ingestor names a subscription of 1 to 255 bytes with its declared owner and type, declares `NO ACK`,
`ACK SEQUENTIAL` and `ACK PARALLEL` in Pulsar's own delivery-mode type, and quiesces only by
`SUSPEND`, since the durable subscription keeps its backlog. The emitter declares `NO ACK` and
`ACK` publishing, optional batching under the `maxMessageSize` the broker announces, `KEY` and
`PARTITION FROM BRANCH`, and the `TIMESTAMP` and `DELIVER AFTER` clauses it writes as each message's
`event_time` and `deliver_at_time`. It declares no typed envelope properties. Message properties are headers in both directions,
`ordered_repeats` on ingestion and `last_wins` on emission. A Pulsar client declares only the keys
both directions read, and both directions connect through one builder in the connector, so the two
cannot disagree on how they connect. `namespace` holds exactly a tenant and a namespace, with the
default `public/default` written once in the declaration, and topic qualification reads that
effective value, so a namespace that cannot qualify a topic is refused at `CREATE`. `auth_token` is
confidential, so inspection shows it redacted. `tls_ca_file`, `tls_cert_file`, `tls_key_file`,
`tls_allow_insecure_connection` and `tls_hostname_verification_enabled` require a `pulsar+ssl`
address, since a plaintext connection uses none of them, and the certificate and key are a pair.
The Pulsar-specific declaration tests, generated grammar conformance and one-/three-node public
declaration scenarios qualify these facts together.

Every-node execution is independent of the kind of reference an ingestor names. HTTP and WebSocket
endpoint ingestors reference endpoints, while a Syslog listener references a client; all three
declare every-node execution. Scheduling and placement-reference completion read that capability,
so each listener stays outside placement rules.

### Generated conformance tests

Tests generated from the declarations check every entity through the composed statement grammar, as
a REPL or a client meets it, so a grammar module that accepts more or less than its entity declares
fails them. They cover the three statement families:

- Ingestors. Every declared delivery and quiesce mode, together with the choices it requires, parses
  into its kind. So does every form of every option. A mode, a quiesce mode or an option that only
  another entity declares is refused. So is a mode written without its required choices, a statement
  that leaves a required option out, and an empty external name. Completion at the locator, the
  options, `MODE` and `ON QUIESCE` offers exactly the declared items.
- Emitters. Every declared publishing mode, together with the choices it requires, and every body
  and batching choice parses into its kind, every optional option parses, and every declared object
  store names its storage client. A batch above the declared maximum breaks the batching contract.
  An undeclared publishing mode, body, batching clause, option, envelope clause or `PROPERTIES`
  block is refused, and so is a mode beside a choice it does not admit. Completion at `MODE` and
  after the destination offers exactly the declared items.
- Clients. `POOL SIZE` is written exactly where the client declares a pool, and only the declared
  options parse.

Emitter conformance derives each connector/entity head, reference, quoted locator, required
options, policy and payload from the declaration. Each concrete destination Model owns a closed
publishing-policy enum; that enum supplies its capability kinds. There is no separately stored
publishing policy or registry/planner admission table. Grammar modules construct only that entity's
policies, and planning matches its enum exhaustively when delivery has alternatives. Shared
rendering and duration validation borrow the policy without retaining another representation.
External names retain their entity-specific validated types through the plan and connector
configuration. SQS uses one queue-name type on both ingest and emit boundaries.

Iceberg retains a storage-client reference in its destination Model. Validation admits the declared
object-store client kinds; planning resolves the actual S3, GCS or Azure Blob client into the
connector's storage-backend setting. The destination statement does not select that backend.
The host receives the completed plan and performs no Model lookup to choose it.

The Iceberg declaration also requires a case-preserving catalog namespace. Its validated identity
passes from the statement through the execution plan into the connector; the connector supplies
its dot-separated levels to the catalog API. The Nervix domain does not supply an implicit
namespace. Location validation compares the URL scheme with the resolved storage-client kind
before activation. Commit size and batch size share the vocabulary's positive whole-byte value,
so planning consumes the decided count instead of parsing a second size string.

The storage clients declare their Nervix-owned addresses, credentials, booleans, deadlines and TLS
files separately from `s3.*`/`client.*`, `gcs.*` and `adls.*` driver properties. The REST client owns its
catalog locator and warehouse and delegates its catalog headers and storage-property namespaces.
Registry validation, completion, inspection and the generated key reference consume these shared
schemas; they do not keep another Iceberg key table. The network-free composition hook checks
the storage properties the connector can interpret before a table location exists. Building an
OpenDAL operator, credentials and connectivity remain initialization checks.

The REST catalog's property map holds two sets of entries. The first is the storage client's file
I/O properties: each Nervix-owned key under the Iceberg property the vocabulary declares for it,
and each delegated property as written. The second is the catalog client's configuration without
its TLS files. The vocabulary's `IcebergCatalogProperties` pairs the two clients under one rule.
Registry validation refuses an emitter whose catalog client sets a property that its storage client
supplies, and the connector builds the catalog's map through the same pairing, so neither client
silently replaces the other's value. Deadline and TLS-file keys configure the clients' own
transports and stay out of the map. The table's file I/O supplies that map to the configured
storage factory for object operations. The factory retains the selected backend, resolver,
location, storage deadline and object-store TLS configuration; it does not replace the effective
catalog properties with a second client map. The storage reader holds each Boolean property to the
value it states, so `gcs.no-auth` set to `false` keeps the GCS credential loader and signing.

### Capability inventory

The [Connector Capabilities](connector-capabilities.md) reference and each entity's manual
synopsis are generated from these declarations by `just connector-matrix`. The documentation
exporter destructures the ingestor, destination and client declarations exhaustively, so adding a
field requires extending the projection. It emits a temporary JSON projection for the renderer;
this is tooling output, never a stored Model or a runtime input. The transport explanations in
`docs/connector-matrix.toml` supply prose for absent capabilities and differences between ingest
and emit. They supply no capability facts. Missing, empty or stale explanation keys fail the
check. Position-class, acknowledgement-confirmation and header-model membership in this chapter is
generated from the same projection. `just validate-connector-matrix`, included in local and CI validation,
compares every generated region and rejects drift while preserving the surrounding prose.

`tests/connector-capability-inventory.toml` registers, for every entity and every capability it
declares, the scenarios that observe that capability at run time. The capabilities are each delivery
or publishing mode, each option and each choice of an option, each typed metadata field, batching
where it is available, each envelope clause and property, and a stalled-peer check, `STALLED PEER
<key>`, for each deadline key the entity's waits name. `just validate-connector-capabilities`,
which `just validate` runs, fails when a declared capability names no scenario, when an entry names a
capability its entity does not declare or names it twice, and when a named scenario does not exist
in its feature file. A scenario is identified by its feature file and its name exactly as the
scenario line writes it.

Quiesce modes and header access are not inventory capabilities. The host owns how an ingestor is
quiesced, the registry checks a program's header access against the declaration, and the generated
tests hold the grammar to both. A connector that declares a new capability registers the scenario
that observes it in the same change.

### Header models

Each entity declares a header model for each side that carries transport headers, in the
vocabulary beside its other capabilities. The model states what a repeated name keeps, the order
in which names travel, and how names compare. It describes what the connector already does with
its transport's headers: it is not a host abstraction, and no host code rearranges a header list
to fit one. The layouts are:

- `ordered_repeats`: every header in the order it was written, a repeated name once for each of its
  values, such as Kafka record headers.
- `repeats_by_name`: every value of a name, together and in the order written, while the order of
  different names is not declared, such as an HTTP response header map.
- `last_wins`: one value per name, the last one written, while the order of names is not declared,
  such as SQS message attributes.
- `sorted_by_name`: one value per name, the last one written, with names in ascending byte order,
  such as an AMQP field table.

Names are either `exact`, matching only a name spelled the same, or `lowercase`, recorded in ASCII
lowercase so that two spellings that differ in letter case are one name, as HTTP field names are.
Values are text, a `STRING`, on every side but one whose transport types its header values: there
the model lists each exact type a value may have and the transport type it travels as. `SQS QUEUE`
emitters declare `STRING` as `String`, `U8` to `I64` as `Number` and `BYTES` as `Binary`, the data
types of an SQS message attribute. The registry and the VM accept a `write_header` value only of a
declared type, so a float, a `BOOL`, a `DATETIME`, a `DURATION` or a `DECIMAL` is refused on
`SQS QUEUE` and anything but a `STRING` on every other emitter.
On the ingest side the model is what `read_header` and `read_headers` find: `read_headers` returns
a name's values in the order the model keeps them, at most one of them under `last_wins` and
`sorted_by_name`, and a `lowercase` entity's names are read in lowercase. On the emit side it is what
the `write_header` calls of one record become on the published message.

<!-- connector-matrix:headers:start -->
| Header model | Ingest | Emit | Meaning |
| --- | --- | --- | --- |
| `last_wins`, exact names | `SQS QUEUE` | `PULSAR TOPIC` | one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |
| `last_wins`, exact names; STRING as String; U8, I8, U16, I16, U32, I32, U64, I64 as Number; BYTES as Binary | None | `SQS QUEUE` | one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included; a value's exact type decides the type it travels as |
| `ordered_repeats`, exact names | `PULSAR TOPIC`, `MQTT TOPIC`, `NATS SUBJECT`, `NATS STREAM` | `KAFKA TOPIC`, `MQTT TOPIC`, `NATS SUBJECT`, `NATS STREAM` | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `ordered_repeats`, exact names | `KAFKA TOPIC` | None | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included. Nervix reads values as UTF-8, replacing each invalid sequence with U+FFFD. A null value reads as an empty string. Both keep the header in its original position. |
| `repeats_by_name`, lowercase names | `HTTP REQUEST`, `HTTP ENDPOINT`, `WEBSOCKETS CONNECTION`, `WEBSOCKETS ENDPOINT` | None | every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| `sorted_by_name`, exact names | `RABBITMQ QUEUE` | `RABBITMQ QUEUE`, `RABBITMQ EXCHANGE` | one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
<!-- connector-matrix:headers:end -->

`read_header` and `read_headers` are validated against the ingest side's declaration, and
`write_header` against the emit side's. An emitter without a header model refuses
`write_header`. Where the emitter keeps one value per name, under `last_wins` or `sorted_by_name`, a
second `write_header` whose name is a string literal equal, as the model compares names, to an
earlier literal one is refused when the statement is validated, because on every record the later
write would replace the earlier one. The refusal names the emitter, the header and both `INVOKE`
positions. A name an expression computes is the emitter's to settle at run time under its model.
`DESCRIBE INGESTOR` and `DESCRIBE EMITTER` show the side's model as
`headers: <layout>, <names> names`, followed by `; <types> as <transport type>` for each transport
type of a typed model, or `headers: none`, and the per-entity tables of the
[ingestor](./ingestors.md) and [emitter](./emitters.md) manuals and of
[Connector Capabilities](./connector-capabilities.md) state it.

### Shared entity presentation

The vocabulary's `EntityPresentation` projects each configured ingestor or emitter once from its
current Model. Its declaration supplies the connector/entity phrase, locator keywords, option
order and effective defaults. Canonical Plexus and `DESCRIBE` consume that projection; canonical
text preserves omitted optional Model fields, while inspection includes their effective defaults.
`DESCRIBE INGESTOR` and `DESCRIBE EMITTER` begin their configuration block with `from:` or `to:`,
then `options:`, `mode:`, `quiesce:`, `envelope:`, `batch:` and `flush:`. Empty options,
unavailable quiesce, an absent envelope and absent batching print `none`. An emitter's `envelope:`
is the envelope section it writes, as one line of canonical Plexus, and its error arms follow
`flush:` as `error arm <n>: <arm>` lines. An ingestor's flush policies name their output relays; its
own error arms are listed as `error arm <n>: <arm>` lines, or `error arms: none`, before its
outputs, and each route's as `output <i> error arm <n>: <arm>`. Runtime
health and counters follow configuration, including Kafka's observed partition assignments.

`SHOW INGESTORS`, `SHOW EMITTERS` and graph transport labels use the same declared entity phrase.
The console's ingestor choices read the declared entities, locators, options, option choices,
delivery modes and quiesce modes. Required option choices govern whether delivery and quiesce
buttons are enabled, and the draft enforces those same requirements before constructing a Model.
Typed field adapters bind declarations to draft storage; they do not define another allowed list.

### Declaration validation

Each ingestor and emitter entity declares its accepted modes, quiesce forms, client kinds, payload
form, codec and header support, and batching legality in the vocabulary. Direct-value entities
also declare their mapped-value types there, including [row-store encodings](#row-store-encodings).
OTEL protocol fields require their declared exact types and refuse `DURATION` and `DECIMAL`. The
OTEL connector verifies its prepared input schema against that same type table as an internal plan
guarantee.
The registry refuses an impossible mapped type before the connector starts.

The registry checks these declarations against the candidate graph before accepting `CREATE` or
`ALTER`. It rejects duplicate `VALUES` keys, keys the destination cannot hold as a name, unsupported
or wrongly typed mappings, and invalid transport-ingestor delivery durations before any ingestor or
emitter opens. Each emitter entity decides about its own names in
`EmitterEntityBody::check_value_key`: MongoDB refuses a NUL byte in a field name, Elasticsearch the
name of the document ID, and Snowflake a column name that a statement could not repeat exactly.
Expression inference precedes the mapped-type check. An expression that cannot infer a type,
including a null-only mapping, is refused with its declared section and destination key and retains
the typed VM cause. ACK timeouts and retry durations must be positive; a zero batch timeout gathers
without waiting. Every duration must fit the shared schedulable deadline bound, and retry maximum
must be at least its initial backoff. OTEL `RESOURCE` mappings remain literal-only. Required
batching is established by validation, so planning consumes that guarantee rather than discovering a
missing `BATCH` when an emitter starts. OTEL field declarations also own literal severity,
identifier and enum-name constraints. The registry applies those constraints before storing CREATE
or ALTER; values computed from records retain their per-record checks. Client declarations can
restrict an optional key to one URL scheme. OTEL's TLS file keys require an HTTPS endpoint
independently of the selected protocol, before file inspection. Its declared header-pair decoder
validates configuration and supplies the decoded values to both OTLP transports; each export uses
the same once-decoded values. An invalid alteration leaves the accepted graph intact, including when
earlier operations in the same ordered `ALTER` change its client or locator before a later delivery
or envelope check fails. Driver configuration checks and external availability retain their own
boundaries; these declaration checks perform no transport I/O.

### Row-store encodings

A row emitter writes each value exactly in the store's native representation or rejects its row.
The rule applies to each nested element as well as to the top-level value. The vocabulary declares
which mapped scalar, array and vector types the destination accepts. For each Plexus scalar type
at the top level and as a list element, `EmitterDeclaration::STORE_ENCODINGS` names the exact
representation and the values that fit, or declares a refusal.
The generated per-entity tables show the declaration.

The registry refuses a mapping whose type exceeds the declaration at `CREATE` or `ALTER`. Decimal
type limits apply to the declared precision, including the innermost element of a list. An entity
can also declare the largest scale of a decimal and how many lists may lie inside one another.
Snowflake declares both: 37 digits after the decimal point and 32 levels, the depth to which its
statements are built and read back. The host checks fixed value domains in its row projection, such
as the whole milliseconds a BSON Date holds. ClickHouse, PostgreSQL, MySQL and Snowflake check
decimal values at the connector because the destination column declares the precision and scale. A
value outside its destination's representation rejects its row before the write with a `validation`
error naming the field. Other rows keep their own outcomes.

PostgreSQL binds scalar and array elements through the driver's native numeric representation.
Its insert guard compares the catalog's numeric precision and scale with the definitions used
to check the rows. MySQL and MariaDB keep the destination definitions stable during a decimal
insert and bind canonical text to a decimal column. Decimal lists bind as JSON numbers to text
storage, including MariaDB's text-backed JSON alias.

MongoDB encodes the declared decimal scale in BSON `Decimal128`. Iceberg checks the exact precision
and scale against its catalog table when the emitter opens. The staged Arrow schema, table
projection and Parquet writer carry the decimal through to the file and its column bounds. Snowflake
binds a decimal as text with all its digits, at the scale of its column, and the same statement
casts that text to the column's exact type. The public [decimal column
rules](emitters.md#decimal-columns) specify each store's limits.

## Ingestor boundary

Endpoint and Syslog ingestors are assigned to all live voters when a schedule is prepared, including
cordoned nodes excluded from placed work. Restore, rescheduling, and voter removal use that same
decision, so a restored coordinator serves intake after `RESUME` even when its relays run elsewhere.

Each domain revision installs its ingestor plans with its schedule. Building a domain, swapping or
relocating an ingestor, starting the ingestors a runtime revision leaves missing, and placing Kafka
domain offsets all read those same plans; none of them reads the ingestor's Model. Starting an
ingestor binds its codec, node filter, routes and parametrized entrypoints against the installed domain
surfaces and parses its declared acknowledgement before any connector instance opens, so a start
that fails leaves nothing running.
Instance-capable entities declare `Count(NonZeroU64)` or `PerTransportPartition` in the vocabulary.
The registry resolves that declaration into exact `Instance(i)` unit placements and per-unit start
plans; `Single` entities retain their single unit. Each host opens only its plan's global index.
Connector configuration still carries the total count where the transport needs it. A handoff
changes one unit's primary and state originator without restarting its siblings.

The vocabulary declares `Single | Instances | PerTransportPartition` once per entity, and only an
entity whose transport keeps partitions that Nervix observes, KAFKA TOPIC and PULSAR TOPIC, declares
`PerTransportPartition`. Grammar, validation, console drafts, inspection and capability exports
consume that declaration. Transport-partition ingestors bind instance `p` to each constructing
destination's partition `p` and are dealt transport partition `k` by `k mod n`; Kafka requires
domain offsets. [Instances](./partitioned-branches.md#instances) places both declarations, and the
emitter's below, in the partition model.
Before placement materializes fixed instances, the registry refuses a count whose execution-unit
entry layout is unaddressable on the target. The connector receives only its validated unit plan.
All constructing routes agree on key fields and partition count. A count change freezes the
complete preceding intake layout, captures and persists each ingestor unit once, and projects
those exact checkpoints into disjoint target slices. It redistributes positions and complete metric
histories and prepares every target primary and replica before committing the replacement. A retained unit on
the same physical node takes that prepared state too. Ordinary ownership moves still leave
unaffected sibling intake tasks running.

An ingestor plan combines connector-specific settings, validated capabilities, and the host's ACK
policy. Capabilities state whether header reads are available, whether quiesce is supported, the
nonzero instance count, the supported acknowledgement mode, and the position class the ingestor's
entity declares.
The ingestor owns `open`, `suspend`, `resume`, `close`, the next broker batch or scheduled poll, and
the meaning of acknowledging or rejecting its own position. A broker message lends its payload,
headers, typed metadata, and transport position to the host. Positions remain connector-owned;
the host never interprets one as a graph identity. Each ingestor entity also declares its
acknowledgement confirmation, how far its transport has confirmed positions once acknowledging them
returns; see [Confirmed acknowledgements](#confirmed-acknowledgements).

A client ingestor's plan is not a connector plan: it carries the input schema, its compiled form, the
producer policy of window, ACK timeout, and retry backoff, and the endpoint contract digest producers
attach to. The composition path pairs it with the current domain generation as the plan of the
server's client producer connector, which opens through `open(plan, host)` like any other ingestor.
It declares no header model and supports only `SUSPEND`. Its first metadata field is
`user: STRING`, the canonical user name authenticated by the producer's opening session. The
session supplies that typed identity to the local or forwarded open; the endpoint retains it per
attachment and the batch projection supplies it on every row, independently of payload fields.
As with other metadata fields, its schema type is optional; an authenticated producer always
supplies the value. Producers sharing a forwarding link keep their individual identities.

Every ingestor entity declares its required, non-sensitive `payload` fields beside its metadata.
All declare `bytes: U64`; `CLIENT PRODUCER` also declares `rows: U64`. The registry validates the
same declaration that completion, capability exports and the host read. The host obtains byte
counts from the message owner and sends them through the existing value sink only when a program
reads them. It creates no second body and no per-row scalar map. Client intake records the IPC
body's length before decoding and the whole batch's row count before filtering. Retention preserves
the original byte measure, including the response-body measure shared by a Prometheus poll's
samples. [Payload Facts](ingestors.md#payload-facts) owns the public transport boundaries.

HTTP and WebSocket endpoint metadata and Syslog listener metadata include the peer IP without its
port as `remote_ip`. The visitor renders the IP directly into a requested column; an unread IP
allocates no string. Existing peer-address fields continue to describe the complete socket address.

Each ingestor entity declares its typed metadata fields beside its other capabilities in the
vocabulary, in order and each with its exact type: `HTTP REQUEST` declares the response status and
the poll's scheduled instant, `HTTP ENDPOINT` the request's method, path, query, peer address and
routed host, `WEBSOCKETS CONNECTION` the frame kind, `WEBSOCKETS ENDPOINT` the frame kind, the
connection's peer address and its path, `KAFKA TOPIC` the topic, partition, offset, binary key,
timestamp, timestamp kind and tombstone flag, `MQTT TOPIC` the delivered packet's topic, retain
flag, quality of service and duplicate flag, then its content type, response topic, correlation
data and message expiry, `RABBITMQ QUEUE` the delivery's exchange, routing key, delivery tag and
redelivery flag followed by its AMQP basic properties, `SQS QUEUE` the message identity, send and
first-receive times, receive count, group and deduplication identifiers, sequence number and
sender identifier, `SYSLOG LISTENER` the peer address, transport and verified TLS client subject,
`REDIS PUBSUB` the delivering channel and the pattern it matched, `PROMETHEUS QUERY` the query and
the instant it was evaluated at, and NATS the delivered subject and reply with the additional
stream delivery fields above. Every other entity supplies none. The endpoint entities are served by
the host itself rather than a connector crate, so the server's endpoint intake hands their values
over the same way a connector's message does. Registry
validation reads that declaration for the fields an ingestor's route programs and its
`TIMESTAMP AT metadata.<field>` may name, the host builds its metadata columns from it, and a
connector's message hands the host the value of every declared field in declared order, one typed
call per field into the host's value sink, so the three cannot disagree. A value is a `STRING`,
`BYTES`, `BOOL`, `U8`, `U16`, `U32`, `I32`, `I64`, `U64` or `DATETIME`, the transport's own type
rather than a wider or narrower one, and it is absent where the message carries none. A field whose
transport representation cannot be decoded carries its original typed failure. The value sink can
request a deferred field producer; a group evaluates it only for a field its programs read, while
an owned capture evaluates every field once. Each producer emits exactly one value. A typed failure
retains its cause through capture and replay and refuses a row only where the field is read. A connector
that keeps a message whose transport value its field's type cannot hold hands that value over as
unrepresentable, with its declared type and a description of the transport value, never a
substitute value and never an absence: `RABBITMQ QUEUE` does so for an AMQP timestamp after
2262-04-11, the last instant a `DATETIME` holds, and `KAFKA TOPIC` for a record timestamp before
1677-09-21 or after 2262-04-11. `SQS QUEUE` instead fails the read of a message whose system
attribute timestamp is out of range, as its paragraph below states, before any value is handed
over.
A `STRING` such as a socket address may be written into the column in place instead of being
allocated per message.
A message that hands over another number of values than its entity declares, or a value of another
type than its field's, is a connector defect the host refuses as a typed metadata error. A connector
adds a field by declaring it and handing its value over: neither the contract nor the host names any
connector's fields.

The SQS connector requests system attributes with `MessageSystemAttributeNames`, independently
of user message attributes used as headers. It validates the receive count as `U32` and both
millisecond timestamps as `Timestamp` once when constructing a received message. Its metadata
visitor lends strings from the SDK message and hands over those typed scalar values in declared
order. Missing attributes are absent; invalid numbers or timestamps that cannot fit the internal
range retain their typed cause beneath `SqsQueueIngestorError::SystemAttribute` and the host's
read context. They never become absent values. The generic retained row and Arrow builders carry
`U32` through quiesce and projection without widening it; the FIFO sequence number stays text.

The host projects metadata lazily. When an ingestor binds its programs, the host records which
declared fields its arrival filter, route programs and `TIMESTAMP AT metadata.<field>` read, and every ingest
group of the ingestor builds Arrow columns for those fields and no others. A group of an ingestor
that reads none visits no metadata value at all. A message whose value for a read field is
unrepresentable or invalid is refused once its ingestor's `FILTER WHERE` has kept it and before
its event time is selected: the ingestor's own error arms receive one message error
with class `validation` and operation `admit` that names `metadata.<field>` and describes the value
or typed failure. The message's ACK resolves through those arms as any other failed message's
does. An unrepresentable or invalid value in a field no program reads refuses nothing, so the lazy
projection still decides what a message costs and whether it can fail. Transport headers keep their
projection whatever the programs read, because an ingestor's error-route programs may call
`read_header` and are compiled with the domain's routing, outside the ingestor host.

Kafka metadata borrows the record's key without allocating another byte sequence. Missing keys
remain distinct from empty keys. Its timestamp is the exact instant of the driver's Unix
milliseconds, with `create_time` or `log_append_time` as its kind; an unavailable timestamp has no
instant or kind. A present timestamp whose milliseconds name an instant before 1677-09-21 or after
2262-04-11, which no `DATETIME` holds, is handed over as unrepresentable, described by those
milliseconds, and its kind still reads as `create_time` or `log_append_time`. Reading the record
never converts its timestamp: the message converts it only when the host visits its metadata, so
such a record is read, acknowledged and positioned like any other. A null value and an empty
non-null value both lend an empty payload, but their tombstone flags differ. The codec decides
whether an empty payload yields any rows. Every row that it yields shares the originating record's
metadata and transport position. Kafka's `SUSPEND`-only quiesce declaration makes retained quiesce
metadata unreachable for this entity. A record at the last offset Kafka's signed offsets reach has
no next position to acknowledge, which is a typed ingestor read failure. If that failure follows a
valid prefix gathered in the same read, the ingestor returns that prefix and keeps one report for the
next admitted read. A cancelled read leaves the report pending; no later record is taken while it
is pending. The ingestor declares this single-report bound beside its driver buffers.

MQTT metadata and headers borrow the delivered packet the message owns, the one admission copied
out of its frame, so the host copies them only when a quiesce buffer retains the message. The
client's decoder refuses a topic that is not UTF-8 before any message exists, so a message lends its
topic as text. A property the packet does not carry is absent, and one it carries empty is an empty
value. The broker keeps user properties in their publisher's order. Every subscription asks for
Retain As Published so that the retain flag reads what the publisher wrote, and a shared subscription
receives nothing its broker retained earlier. The duplicate flag is the packet's: a publish the
ingestor replays after a host rejection is the same packet, so only a broker's redelivery reads
`true`. An MQTT ingestor names no transport position.

Beside its fields and headers, a message names the position its transport gives it, where the
transport has one: a Kafka record's topic, partition and offset, or a syslog frame's peer. It is the
transport's own coordinate, never a header value its sender wrote, and a decode rejection names it.
A paced ingestor returns each polled message owned, its declared values already copied. A clone of a
retained copy shares its values, so the samples of one Prometheus poll, which all carry the same
query and evaluation instant, hold them once however many samples the poll returned.

Transport headers are visited from the borrowed message in the order the entity's
[header model](#header-models) declares. The host copies them only when the quiesce control decides
on a payload, which may retain it, or a WebSocket session must retain them after the ingestor message
ends. A retained payload keeps the value of every field its entity declares, whichever the programs
read and an unrepresentable one with its description included, and its position, so a replayed
message builds the same columns and meets the same refusal a delivered one would; a
WebSocket frame keeps its connection's exact header snapshot by reference rather than a copy. HTTP
endpoint and polling headers, WebSocket upgrade headers, Kafka record headers, NATS headers, Pulsar
properties, RabbitMQ AMQP headers, and SQS attributes keep their transport's own semantics; other
connector and entity pairs carry no transport headers.
An HTTP poll retains every response-header value whose bytes are valid UTF-8, including non-ASCII
characters, as the same UTF-8 bytes and in each field's repeat order. It drops an invalid UTF-8
value alone while retaining the response body and other headers, and hands the drop count to the
host for
`nervix_ingestor_header_values_dropped_total`. An `HTTP ENDPOINT` request and a
`WEBSOCKETS ENDPOINT` upgrade hand over their request-header values the same way: a value whose
bytes are valid UTF-8 is read as those bytes, and the server's endpoint intake drops an invalid
value alone and counts it once for each ingestor the request or upgrade was routed to. An HTTP
request emitter sends every header its statement declares, a literal or a rendered client secret,
as its exact UTF-8 bytes.
`read_header` and `read_headers` are validated against that declaration, and header values do not
travel through relays unless an ingestor writes them into schema-backed fields. See
[Header Context](./ingestors.md#header-context) for the exact expression behavior. The session
completion resolver uses the same vocabulary ingestor capability before the full ingestor is parsed,
so it offers those functions only for ingestors that can read headers. Its emitter `INVOKE`
completion similarly uses the vocabulary emitter capability to offer `write_header` only for emitters that
can write headers. Runtime validation remains authoritative.

The ingestor host decodes consecutive payloads into one ingest group's Arrow builders. For a
schemaful JSON codec, that group also owns mutable payload scratch and simd-json parser buffers;
the connector continues lending immutable payload bytes, and the host reuses its storage until the
group closes. Compiled field keys direct borrowed JSON values into typed columns without a serde
tree or an intermediate row representation. A rejected payload abandons only the partial Arrow row
it started, including any list value it left half-filled at any depth, preserving the accepted rows
and transport positions around it: every payload decodes into its group exactly as it would alone.
A payload its codec refuses leaves its batch instead of failing it, because presenting it again
would repeat the refusal. The host consumes it as a decode rejection, which the ingestor's own
error arms handle and which names the transport position the payload's typed metadata carries; the
host keeps a copy of the refused bytes (the value that failed, for a payload read value by value)
for the arms only while one of them reads `error.payload`.
See [When The Codec Refuses A Payload](./ingestors.md#when-the-codec-refuses-a-payload).
In an acknowledged mode the host gives the refused payload a confirmed root and resolves it once
the arms are done with it and what they sent is accepted, so its position is acknowledged together
with the batch's other positions and a drain or an ownership handoff waits for that confirmation, as
it waits for a dispatched payload's. In `MODE NO ACK` the host drops it. A payload whose unfolding
finds every data-path permit held has not been judged, so its whole batch waits for a permit,
whatever its delivery mode, as the unfolding admission above describes. At group execution, the host
resolves event timestamps into one Arrow column and tests paced-domain admission with one bitmap. It
selects the accepted batch and its ACK and metadata sidecars together. Each timestamp rejection
retains the source row's ACK for its route-local message-error delivery; accepted neighbors continue
into the graph. An ingestor position is acknowledged only after every message it unfolded into has
completed its own route or error delivery.

Remote delivery retains that host-owned ACK share in a bounded delivery owner, with independent
row outcomes and an exact generation identity. Admission refusal or cancellation before admission
returns the share negatively; admitted records remain pending through keepalives and required
waits until their terminal outcome, or until the receiving node leaves the cluster or the run of it
that admitted them ends. A delivery that finds no room in the node's total for
it, on the receiving node for its grant, or on the sending node for
its acknowledgement records, is held back rather than refused, within one five-minute bound;
[Ingestor loops while a delivery is held](#ingestor-loops-while-a-delivery-is-held) describes what that
means for the ingestor. Relay construction retains the domain's
ACK-root tracker, so intake does not resolve a mutable domain registry for each row. Receiver
watchers retain the sender's full process identity and reserve their memory in the node's total;
sender replacement or shutdown ends them. These correlations remain volatile and are never a
connector position or persisted commit. [Cluster Interconnect](./interconnect.md) owns their
capacity and deadline contracts.

The host refreshes pending ACK progress every committed `REMOTE_ACK_ALIVE_INTERVAL`, 100
milliseconds by default, during connector requests and retries. This cadence must stay shorter than
an ingestor's `ACK TIMEOUT`, such as a one-second one, so a pending attached emitter attempt does not
make the ingestor replay work while the emitter still owns it. Each request or retry wait reads the
interval once it is pending, so a committed change reaches the next one.

Each ingestor host retains its exact instance readiness handle. Poll success and suspend/resume
publish through that scalar, without looking up the ingestor registry. Replacing an ingestor retires
its preceding handles before installing the new instances; host drop also retires its own handle.
Retirement is final, so late polling or teardown cannot mark a replacement ready or unready.
Readiness, transient status, ACK roots and quiesce controls are registered under `DomainNodeUnitRef`.
Every host retains one scalar readiness handle and one intake buffer. Whole-entity operations
select every current unit; ownership handoffs select only the units they transfer. Retiring a
handle or buffer cannot modify a successor's lifetime. A quiesce control belongs to the connector and
entity it was made for, since the metadata a retained payload keeps is that entity's. An ingestor
created as another entity under a dropped one's name therefore gets a control of its own, and what
the former control still retained is dropped and counted.

The host runs three ingestor loop families, with an external transport listener using the broker
loop:

| Family | Host behavior | Ingestor behavior |
| --- | --- | --- |
| Broker and listener | Open instances, manage readiness and quiesce, request batches and await each read to completion, cancelling a read that a quiesce change or a stop meets, decode and dispatch, wait for ACK roots when configured, then acknowledge or reject positions and pace retry. | Subscribe, receive and end a cancelled read with what it already took, expose transport positions and metadata, and perform transport ACK or rejection. Syslog is a listener with no broker ACK. |
| Paced | Bind and wait on the domain cadence, hand the scheduled instant to one poll, admit its returned messages without broker ACKs in intake batches no larger than the bound its entity declares, each executed as its own ingest group, and report poll failures. | HTTP and Prometheus perform one transport poll; they do not bind a domain clock or choose the cadence. An HTTP poll answers one message; Prometheus declares 1024 samples per intake batch. |
| Request scoped | Bind the endpoint routes or the client producer execution to the host's intake. Dispatch the rows of each request through the bound filter and routes, and return its outcome to the sender. Replay any retained endpoint requests when the hold ends. | Endpoints supply HTTP bodies or WebSocket frames. Client producers submit Arrow batches, one at a time through the execution's intake, with one ACK root for each admitted batch. |

The composition path opens every unit through `IngestorConnector::open`, handing over the plan it
converted for that unit alone. A connector can move the parts it keeps for the life of its instance
out of that plan, as the [Prometheus query and Kafka topic](#integration-specific-boundaries)
ingestors do. Units
whose configuration their node renders once for all of them, as
[MQTT's](#shared-instance-configuration) are, each take a plan of their own that shares the rendered
entries.

When an unchanged push listener passes from one graph copy to another, the retiring graph copy
settles its last read, then hands the connector to a reader that only fills the unit's existing
pause buffer or counts drops. That reader stops and settles its last read before the new graph
copy takes the connector. A changed subscription follows the normal lifecycle and the old
transport closes before the next one subscribes.

The broker, paced and request-scoped loops each drain what their unit's quiesce buffer retained once
the ingestor resumes, oldest first and before they read on. The buffer lasts as long as the node
runs the unit, so the loop of the next instance drains what the one before it left; see [What a
pause keeps for the next copy](./data-plane-concurrency.md#what-a-pause-keeps-for-the-next-copy). A
retained payload stays in its buffer, counted with its bytes, until its messages enter their ingest
group, and the buffer hands out nothing behind it until then. The host waits for a data-path permit
to unfold retained work. A stop or a new quiesce interrupts unfolding and returns the payload to the
front. Once it leaves the buffer, the payload counts as work its execution unit admitted, as a live
one does. A payload its codec refuses leaves the buffer as a decode rejection. Input a loop had
already read when a pause ended goes behind everything the buffer retained, and the loop services
the transport's `IngestorReadHold` while the replay or that input waits.

HTTP and WebSocket endpoint declarations list their pause-buffer response timings per delivery
mode. `RESPOND IMMEDIATE` completes admission while retaining the body. `RESPOND AFTER RESUME`
owns a reply until the retained body enters the graph or the wait ends. An acknowledged request
occupies a slot of its existing response window while it waits. A client departure, its physical
`ACK TIMEOUT`, or an intake stop can remove a waiting body before it enters the graph. On resume
the buffer delivers its oldest request first and keeps later live intake behind it.

At the start of a graceful stop, the host closes intake on the stopping node before the control
plane moves scheduled ingestors or emitters. The shutdown quiesce suspends broker polling and
listener admission regardless of the ingestor's declared `ON QUIESCE` mode; what a [read already
underway](#interrupted-reads) returns, already admitted payloads and ACK roots continue through the
graph. The connector does not choose the move or finish its own acknowledgements early. A batch's
work stays outstanding until its ingestor has confirmed the batch's positions on the transport, so
both the move and the in-place drain wait for that confirmation; see [Confirmed
acknowledgements](#confirmed-acknowledgements). An ingestor started on the destination node after
handoff uses that node's open intake.

Every other payload an ingestor hands over waits for a permit too, whatever its delivery mode: a
live batch read in `MODE NO ACK`, a paced poll, and an acknowledged batch, which is never rejected
for its ingestor to present again because every data-path permit is held. Only an endpoint answers a
body its sender still holds with a retryable refusal. A waiting payload holds the ingestor's loop,
so the ingestor takes nothing further from its transport, and the loop keeps driving the
transport's `IngestorReadHold` session control, without a deadline, for as long as the payload
waits; see [Returning excess reads and rate-limit holds](#returning-excess-reads-and-rate-limit-holds). It does the same while the
rows of a batch wait for a relay whose readers are behind. The waiting payload counts
as work its execution unit admitted, so a drain, an ownership handoff and a graceful stop wait for
it. Once dispatched, an acknowledged batch stays outstanding through its ACK roots, while the rows
of input nothing acknowledges stay counted until a flush of their ingest group handed them to their
routes; see [Node quiesce accounting](./data-plane-concurrency.md#node-quiesce-accounting). An
acknowledged batch's `ACK TIMEOUT` starts only once it is dispatched. What each transport does
meanwhile:

| Ingestor | The transport while a payload waits |
| --- | --- |
| HTTP polling, Prometheus | Nothing is read. The next poll is delayed, and the domain cadence coalesces the occurrences it missed. |
| NATS SUBJECT | The client's connection task keeps reading and answering the server, and holds at most the subscription's 65,536 messages before it drops the newest as a slow consumer. |
| NATS STREAM, SQS | Every delivery mode is acknowledged, and the transport keeps what the ingestor has not read. |
| ZeroMQ | `PULL` messages stay in the kernel buffers, and then the pushing peers' sends wait. |
| Syslog | The kernel drops UDP datagrams beyond the socket's receive buffer; TCP and TLS connections fill the listener's 64-frame queue and then push back on their senders. |
| Kafka | A consumer group's member pauses fetching and services its group through the hold hook, so it stays in its group; a domain-offset reader keeps its explicit assignment. |
| Pulsar | The connection task answers the broker's pings, and the broker stops sending once the receiver queue's flow permits are spent. |
| RabbitMQ | Heartbeats run on the client's own task. An acknowledged mode's prefetch bounds what the broker sends; under `NO ACK` Lapin stops reading the connection once its delivery queue holds the client's `no_ack_buffer_messages`, 8 by default, so TCP holds the broker back, and its heartbeats go on without counting the unread connection as a silent broker. |
| MQTT | The driver leaves the next publish unread until the host asks for it. It continues to write keep-alive pings and requested acknowledgements. The broker and TCP govern unread publishes. |
| Redis Pub/Sub | Nothing is read and no idle probe is sent: unread messages wait in the connection, where TCP holds Redis back. Redis closes the subscriber once its unsent messages pass its `client-output-buffer-limit`, and the ingestor subscribes again after its next read finds the connection closed. |
| WebSocket client | The hold hook keeps reading, answering the server's pings and writing the client's own, and parks one data frame in a declared read-ahead that the next read hands over first. Once a frame is parked nothing further is read: unread frames stay with the transport, and a server that pings with a deadline can close the connection. The idle window restarts when reading resumes, so the held time is not counted as the peer's silence. |

A waiting payload races the ingestor's stop and every new quiesce decision. The stop ends the intake
as stopped: the payload never entered its ingest group, and the loop leaves its positions
unconfirmed, so a transport that keeps positions presents it again by its own redelivery contract. A
payload read in a mode that acknowledges nothing would not come again, so the host hands it to the
quiesce control as a pause would: `BUFFER` retains it for the unit's next instance, within `MAX
SIZE` and by its `ON OVERFLOW`, and the intake ends as taken in. Under any other mode, and while the
domain stops, the node shuts down or the ingestor moves, the intake ends as stopped and the payload
is lost with it. A new decision, for an ingestor whose input passes through the quiesce control,
hands the payload to the control as input that arrived under that decision: `BUFFER` retains it,
`DROP` drops and counts it, and a suspension lets it dispatch, so it waits on. An ingestor whose
input bypasses the control waits on whatever the decision. A wait ends in a refusal only once the
node's executor admits no more work, which the host treats as the ingestor's stop.

A payload races them only until its first messages are decoded, and one that a pause kept returns to
the front of the buffer when it loses. From then on no new decision ends it. Nothing else holds a
payload then that was read in a mode that acknowledges nothing, or that was replayed from the
buffer, so the stop does not end it either: the stop waits until the host has delivered all of it,
in however many pieces the codec decodes it. An acknowledged batch still ends with the stop,
unconfirmed.

An enforced stop of the domain ends more than that wait, because the operator no longer lets the
work finish. Right after the stop signal the host ends whatever its loop has under way for a
payload: an intake, wherever it is on its way to the routes, the delivery of a payload the pause
buffer retained, or a flush. Each ends as stopped, so the positions stay unconfirmed in the same
way. The cut never reaches a call into the connector: a cancelled read still returns what it took, a
confirmation or a rejection under way runs to its outcome, and `close` ends the instance as at any
other stop.

For broker ingestors, `None` admits without an ACK root; `Sequential` requests one message and
waits for its ACK tree; `Parallel` requests up to the declared in-flight limit within its batch
timeout. The host takes in an acknowledged batch as one batch acknowledgement and waits for every
accepted message's ACK outcome before acknowledging the batch's transport positions; a message a
quiesce buffer or drop policy took over adds nothing to wait for. A failed or timed-out ACK rejects
the positions and retries according to the ingestor's delivery policy. A successful rejection lets
the host read again after its retry delay. A failed rejection becomes a transient ingestor error;
whether the host retains and retries those positions depends on the position class each ingestor
entity declares, which states what its positions still mean once their connection is gone:

<!-- connector-matrix:position:start -->
| Position class | Entities | Meaning |
| --- | --- | --- |
| `broker_redelivered` | `MQTT TOPIC`, `NATS STREAM`, `RABBITMQ QUEUE`, `SQS QUEUE` | The host retains the positions, suspends the ingestor, and resumes it. Once the resume succeeds it discards the retained positions, counts them in `nervix_ingestor_transport_redeliveries_total`, and reads again: the broker redelivers everything the lost connection did not acknowledge, and the new connection can neither acknowledge nor reject a delivery of the old one. |
| `none` | `CLIENT PRODUCER`, `HTTP REQUEST`, `HTTP ENDPOINT`, `NATS SUBJECT`, `REDIS PUBSUB`, `PROMETHEUS QUERY`, `ZEROMQ PULL`, `WEBSOCKETS CONNECTION`, `WEBSOCKETS ENDPOINT`, `SYSLOG LISTENER` | Nothing is pending. The host keeps no position and reads again after its retry delay. |
| `replayable` | `KAFKA TOPIC`, `PULSAR TOPIC` | The host retains the positions, suspends the ingestor, and reestablishes its assignment. It retries the same rejection before polling any later batch or committing a later position, so a retried rejection must not depend on a poll. The [Kafka ingestor](#integration-specific-boundaries) therefore seeks each rejected partition it is assigned at once, and starts every other one at its earliest rejected record when its consumer group assigns it again, until a commit passes that record. |
<!-- connector-matrix:position:end -->

After any failure of the transport the host waits out the ingestor's [retry cadence](#retry-cadence)
before its next attempt.

The outbound WebSocket ingestor sends a Close frame on suspension or close and waits for the peer's
Close within a one-second budget covering both the send and the reply. The transport is detached
before waiting, so cancellation also drops that exact connection. Suspension retains accepted
signaling payloads; terminal close clears them even if the handshake fails. A peer-initiated Close
is answered within the same control-frame budget before releasing the transport. It becomes a
typed transient resume failure during signaling, or a read failure after readiness, carrying its
status code and reason. A Close without a status remains distinct from an ended stream. An EOF or
transport failure also reaches the host's retry path.

A transport acknowledgement that fails because the connection died is handled the same way: the
host rejects the positions, that rejection fails on the same lost connection, and the class decides.
A `broker_redelivered` ingestor therefore delivers at least once across a reconnect, and a message
whose acknowledgement the broker never received is ingested again. A transport without an
acknowledged delivery mode has no redelivery guarantee from Nervix. The
sequence below shows an acknowledged broker policy. The precise ingestor-specific effects and Plexus
modes are in [Ingestors](./ingestors.md) and
[Shutdown And Recovery](./shutdown.md#connector-contracts).

```mermaid
sequenceDiagram
    participant Ingestor as Ingestor connector
    participant Host as Ingestor host
    participant Graph as Attached graph paths
    Ingestor->>Host: Batch with payloads, metadata, positions
    Host->>Graph: Decode and dispatch Arrow batch
    Graph-->>Host: One ACK outcome per accepted message
    alt All ACK roots succeed
        Host->>Ingestor: Acknowledge transport positions
        alt The transport confirms them
            Ingestor-->>Host: Confirmed
            Host->>Host: Report progress, release the batch's work
        else The confirmation fails
            Ingestor-->>Host: Typed acknowledgement failure
            Host->>Host: Show the transient status
            Host->>Ingestor: Reject transport positions
        end
    else Intake or an ACK root fails
        Host->>Ingestor: Reject transport positions
        Host->>Host: Apply declared retry policy
    end
```

### Retry cadence

The host tries an ingestor's transport again on one cadence, which the ingestor's loop owns as one
`IngestorRetryCadence`: after a failed resume, a failed read, a requested reconnect, a failed
acknowledgement, a failed rejection, and a failed service of a transport it holds while its loop
waits for a step of the host. The cadence is the delivery mode's declared `RETRY POLICY`, or the
node's reconnect policy (`connector-reconnect-initial-delay` and `connector-reconnect-max-delay`)
for a mode that declares none, paced ingestors included. Each wait is exactly the policy's, with no
floor beneath it and no fixed retry beside it: the first failure waits `BACKOFF`, each further one
waits longer up to `MAX`, and a misconfiguration follows the same growing waits. A successful
connection alone does not reset the cadence: the next accepted batch, or a paced ingestor's next
successful poll, resets it and clears the transient failure. This prevents a peer that accepts and
immediately closes from keeping every reconnect at the shortest wait. Stop and quiesce changes
interrupt the wait, including the change that cancelled the read the wait follows; see [Interrupted
reads](#interrupted-reads). A loop that is told to stop before the wait ends makes no further
attempt, whatever ended the wait. The host flushes the open ingest group before it waits, so rows
already taken in never wait for their transport to recover. A transport that is still ready keeps
its session for as long as that flush takes.

Each wait publishes its failure and its length as it starts, so `reconnect wait:` in
`DESCRIBE INGESTOR` is the wait that runs. A failure met while a batch settles is published at once
and again when the wait starts, because settling the rest of the batch and suspending the connection
take time of their own, and another position of the batch may have cleared the failure meanwhile. A
batch the graph failed waits on the same cadence without a transport failure to publish. A failure
of a held transport's service is published the same way and waits on a copy of the cadence that
starts with the step the loop waits for, so the end of that step neither advances nor resets the
loop's.

A paced ingestor's polls keep their `EVERY` beats: a failed poll is followed by the next beat, or by
the instant of a [back-off hint](#back-off-hints). A misconfigured poll follows the same growing
wait from `BACKOFF` to `MAX`, and the beats missed meanwhile coalesce. So do the beats that fall due
while a pause suspends the ingestor: it polls for the newest of them once the pause ends.
`IngestorResume::Waiting` is no failure, and no timer ends it. The connector waits for something
only its host can tell it, such as the partitions the cluster commits for a unit, so it answers
with the `HostAnnouncement` it registered with its host before it read what it waits for. The host
resumes the ingestor again once that announcement arrives, at a quiesce change, or not at all once
the ingestor stops. A registration taken before the read cannot miss a change that lands between
the read and the wait.

A driver's retries do not stand beneath the cadence. A connector turns off every connection or
request its driver would repeat by itself, or gives the driver the policy its plan carries, so the
host never retries on top of a driver that also retries. Where a driver offers neither, the entity's
driver limits and its manual section state what it repeats and its bound, and the host's wait paces
only the next call into it. Kafka declares the librdkafka reconnect interval bounds
`reconnect.backoff.ms` and `reconnect.backoff.max.ms` on both entities. The ZeroMQ PULL declaration lists connecting, including the driver's retries
after a refused connection, and the handshake as unbounded waits, and the driver limits of both
ZeroMQ entities state how often the driver retries a refused connection.

### Ingestor loops while a delivery is held

A remote delivery waits, instead of failing, while the node's total has no room for it. The sending
node holds a delivery back while the receiver refuses its grant for capacity, and it waits for room
in its own total (within Data and the Transfer Extra) to take the delivery's one charge. A delivery
the receiver has granted holds all the memory it needs there. The host's dispatch waits through each
of these within the delivery's five-minute bound, as
[Held Deliveries](./interconnect.md#held-deliveries) describes.

A held delivery is relay backpressure like any other. An ingestor in `MODE NO ACK` stops reading while
its delivery is held, and its output is delivered once the room returns rather than lost; only a
hold that outlasts the five-minute bound fails the delivery and loses its rows. Its loop [services
the transport](#read-budgets-and-rate-limit-holds) for as long as its rows wait, so a `KAFKA TOPIC`
consumer-group member stays in its group. In an acknowledged mode the loop waits for the batch's
acknowledgements instead, and services no transport while it does: a consumer-group member whose
batch waits longer than its `max.poll.interval.ms` leaves its group. librdkafka's default for that
interval is five minutes, the same as the bound, so a consumer that keeps the default leaves its
group only when a hold comes close to the bound. The sending node reports the held rows alive for as
long as their delivery waits, so a hold does not use up the ingestor's `ACK TIMEOUT`. Only a hold
that outlasts the five-minute bound fails the rows, and the ingestor delivers them again.

### Returning excess reads and rate-limit holds

An ingestor's [`RATE LIMIT`](./ingestors.md#rate-limits) is host policy. Each entity declares
whether its delivery modes accept `PAUSE` and the return guarantee its connector upholds when
returning excess messages. Every ingestor reads strictly according to its delivery mode; no
ingestor asks its rate limit before reading, and the connector contract offers no pre-read
allowance budget. The host owns the allowance of each execution unit, splits read batches through
the proved `nervix_rate_limit::split_read` decision, and consumes `SKIP` or never-admissible
payloads as `THROTTLED` / `LIMIT` / `EVALUATION` errors without holding them. A connector learns
of `PAUSE` through `BrokerIngestorConnector::return_positions` and through the optional
`IngestorReadHold` session-control hook, which the loop also drives while it waits for a step of
its host.

**Stop-and-return path (`KAFKA TOPIC`, `NATS STREAM`, `PULSAR TOPIC`, `RABBITMQ QUEUE`, `SQS QUEUE`).**
Every read asks for the delivery mode's full window (one message under `NO ACK` and
`ACK SEQUENTIAL`, `MAX` under `ACK PARALLEL`). At intake,
the host costs the batch once, walks the messages in read order through `split_read`, accepts or
skips the leading messages, and stops at the first message refused by a `PAUSE` clause. Nothing at
or after the stop is judged, charged, decoded, accepted, or skipped. The host drops the returned
messages and releases their held bytes immediately before waiting, settles only the accepted and
skipped prefix (never acknowledging or rejecting returned positions), and hands the returned
positions to `BrokerIngestorConnector::return_positions`. Returning is not `reject`: it reports no
failure, does not advance `RETRY POLICY`, raises no error arm, and increments no
transport-redelivery counter; instead it increments `nervix_ingestor_rate_limit_returned_total` and
answers only once the transport has taken the positions back. For `IngestorSettlement::Batch`
entities, if settling the prefix fails or the graph rejects the prefix, the host runs
`return_positions` before `reject` on the prefix so any partition appearing in both ends rewound to
the earlier prefix offset rather than overwritten forward. For `IngestorSettlement::Individual`
entities in `ACK PARALLEL` (such as `NATS STREAM` and `RABBITMQ QUEUE`), the host returns the
paused suffix immediately
after intake and settles each consumed prefix delivery independently through `IndividualBatch`, so
one failed delivery never rejects a healthy sibling and only deliveries still in the graph remain
pending on the broker. Once the return succeeds, the host waits on the refusing clause's declared
pacing timer (`hold_for_allowance`), flushing its open ingest group on cadence and servicing
`IngestorReadHold` maintenance; `IngestorLoopServices::record_rate_limit_hold_started` counts each
pause as it starts and `record_rate_limit_hold_ended` adds its length once it ends. A quiesce
change, `STOP`, move, or `ALTER` ends the wait immediately with no read underway. A failed
`return_positions` call suspends the transport (for replayable transports) or invalidates the
connector's pull or consumer so the loop resumes cleanly, and retries on the declared retry cadence
before reading again, still without rejecting or charging redeliveries.

The broker loop drives `IngestorReadHold` during a rate-limit pause wait, and beside every step of
its host that waits: the intake of a batch, the replay of what a pause retained, and each flush of
the open ingest group, the ones before a suspension, a retry wait and the end of the instance
included. Such a step waits for a data-path permit, for memory, or for a relay whose readers are
behind, and that wait has no bound of its own. A rate-limit wait passes its allowance deadline to
the hook. A step passes none, and the loop stops polling the hook once the step is done. The loop
drives the hook only for a transport it has resumed and that needs no resume since. A wait for a
batch's acknowledgements is not such a step, and services nothing.

The hook services transport control. A transport that must read to keep its session, such as a
WebSocket client that answers pings, parks what it reads in a declared read-ahead that its next read
hands over first. It reads nothing further once that read-ahead is full. A transport error during a
pause wait follows the broker loop's [retry cadence](#retry-cadence). A transport error beside a
step judges nothing of the step, which goes on to its end: the loop reports the error and services
the transport again on the same cadence.

On RabbitMQ (`RABBITMQ QUEUE` in `ACK SEQUENTIAL` and `ACK PARALLEL`), `return_positions` first
cancels the active AMQP consumer (`basic.cancel` with `nowait = false`, bounded by
`connect_timeout_ms`) so the broker stops pushing deliveries, drains any unread deliveries already
buffered in Lapin's consumer stream before `Basic.Cancel-Ok`, and negatively acknowledges each
returned and unread delivery with `requeue = true` on its channel. The AMQP channel and connection
remain open so already-accepted deliveries from the same batch still settle on that channel and
heartbeats continue during the pause; the next read reopens `basic.consume` on that channel (or
closes the session and lets the host reconnect if the broker closed it while paused).

On Pulsar, `return_positions` pauses the consumer's flow permits so the driver sends no new
`CommandFlow` permits while the host waits (including across reconnects) and sends one batched
`CommandRedeliverUnacknowledgedMessages` per topic naming the returned message ids. Because the
host settles and acknowledges any accepted or skipped prefix before calling `return_positions` (and
in `MODE NO ACK` queues the unawaited `CommandAck` onto the same FIFO engine channel and broker
connection before `return_positions` sends `Pause` and `Redeliver`), accepted messages are
acknowledged before the redelivery request reaches the broker. On `FAILOVER` and `EXCLUSIVE`
subscriptions, the forked `pulsar-rs` driver advances the consumer's PIP-84 `consumer_epoch`,
clears its pending buffer and drains stale-epoch items from the local receiver queue, and discards
in-flight deliveries carrying an older epoch so accepted messages are not repeated and the returned
messages come back to the same consumer. On `SHARED` and `KEY_SHARED` subscriptions, the batched
redelivery names only the returned message ids without disturbing unrelated prefetched messages;
returned messages may reach another consumer or arrive out of order. The next `next_batch` resumes
flow permits once the read is not already cancelled, and `close_consumer` or a closed consumer
clears the paused state.

On SQS, `return_positions` makes every returned message visible again at once with one
`ChangeMessageVisibilityBatch` request (`VisibilityTimeout = 0`) per ten positions, waiting until
the queue service has answered. As with `reject`, failed entries marked as sender faults (messages
already visible or deleted) are ignored, while service faults or failed requests return
`IngestorError::Return`. Because an SQS ingestor only sends `ReceiveMessage` inside `next_batch`,
no receive is outstanding while the host waits out a pause, and the connector needs no
`IngestorReadHold`.

Every Kafka consumer group and every WebSocket client offers `IngestorReadHold`. On Kafka,
`return_positions` first finishes any pending consumer-group rebalance, computes the earliest
returned offset per partition, records consumer-group return floors in `RejectionFloors`, pauses
fetching on the assigned returned partitions immediately (discarding librdkafka's prefetched copies
past the stop), and seeks each assigned returned partition back to its earliest returned offset.
The next read resumes those paused partitions (alongside any hold-paused partitions) while leaving
inherited topology pauses untouched; revocation, reassignment, suspend, and close clear the
return-pause state cleanly. For `OFFSET BY CONSUMER GROUP`, Kafka sets
`enable.auto.offset.store = false` unconditionally and stores offsets only inside `acknowledge`, so
`MODE NO ACK` and consumer-group rebalances never store or commit offsets at or past the stop.
On `NATS STREAM`, `return_positions` retires any still-open pull inbox (opening a fresh inbox and
draining any in-transit deliveries from the old one) so the server delivers nothing during the pause
wait, and sends `-NAK` as a request for each in-transit and returned delivery, answering once the
server has answered each one.
During a long hold, a Kafka consumer's maintenance is due half of librdkafka's configured
`max.poll.interval.ms` after the last poll that handed a read its record, the cadence on which
rust-rdkafka's stream wakes a reader waiting for records. The other half of the interval is left, as
the driver leaves it to a woken reader, for the executor admission of the job that starts the
maintenance. A read that waits out its batch deadline or ends at a failure records no poll, so it
does not postpone maintenance. A hold that ends before maintenance is due takes no extra maintenance
control job beyond the immediate pause and seek that `return_positions` already performed.

Maintenance starts with one control job, a blocking call behind the connector semaphore that pauses
every assigned partition. From then on the connector waits on the driver's stream as a read does,
and the stream wakes it for group events and at its native half-interval cadence. The driver hands
over no record of a paused partition. It queues its log lines, statistics and errors for the same
reader, the log lines ahead of any group event, and each of them costs one poll on the async worker
and no control job. A held consumer therefore hands its partitions over however much its driver
logs, and a hold runs one control job to pause fetching, one for each rebalance and one to resume.

A control job applies each rebalance the stream yields and, in the same job, pauses the partitions
the group assigned, before the consumer is polled again. The driver may be starting those partitions
at that very moment. Nervix's fork of librdkafka then performs the start and the pause in the order
they were asked for, as [Integration-specific boundaries](#integration-specific-boundaries)
describes. The consumer keeps the identity of each topic partition the hold paused, the ones the
group has revoked since included, because librdkafka keeps a revoked partition paused for its next
assignment. The driver can discard prefetched copies as it pauses fetching, and it fetches a
partition from its first unread position once it is resumed. The next admitted read releases the
hold's pauses in one job and leaves an inherited topology's partition pauses in force. A hold or a
read that is stopped while its job runs leaves that job running with the consumer's control turn;
the next one takes the turn after it, and pauses or resumes anew. Settlement and teardown first
finish a rebalance the hold left unfinished. Domain-offset ingestors use explicit assignments and
have no consumer-group membership to maintain.

Kafka reads also service group changes while they are free to take records. When the group gives
the consumer a set of partitions or takes them back, the driver yields the poll and the consumer
keeps that one notice. A connector worker applies it before the ingestor polls for another record.
A notice that arrives during a hold takes the same path. The driver waits for its group thread to
finish each assignment or revocation, with no timer of its own. If a read stops waiting, the notice
stays with the consumer until a worker starts it. Once started, the worker keeps the consumer's
control turn through the native reply. The next read, settlement or lifecycle operation waits for
that turn. Retirement answers any notice the read already took before the native destructor handles
the group's final revocation.

Kafka opens consumers, partition inspectors and both initial and replacement producers on
connector workers. The client waits for a connector permit before it can read its local TLS files
and start its native threads. librdkafka gives its threads 60 seconds to initialize. Permit admission
and local file reads have no timer. Creation takes the retirement charge before the client exists.
If its caller stops waiting after creation started, a resulting client still retires on a connector
worker. An emitter waits for that retirement before opening another producer.

A clause with `OF` is paid once the read returns. The host measures the payloads once before
decoding, then decides each in order. It records an excess payload as `THROTTLED` immediately. A
cost above the burst or a failed measure is consumed through its corresponding `rate_limit`
error. Admission happens inside `intake_unacknowledged` and `intake_acknowledged`, and the
host includes an acknowledged refusal in the same settlement as the admitted part of the batch.
The batch's `ACK TIMEOUT` begins after dispatch. A planned operation drains work already in hand,
including the handling of a refusal. The only allowance wait is before a read, with unread
payloads at their source. A quiesce can keep a payload only after the allowance admits it, and
the unit delivers that retained payload without charging it again.

### Interrupted reads

The broker loop awaits every `next_batch` it starts and never drops a read in flight. An ingestor may
already have taken messages from its transport when its read is dropped, and dropping the read
loses them: a QoS 0 MQTT publish is not delivered again, an SQS message stays invisible until its
visibility timeout, and a Kafka record its consumer has moved past is skipped once a later position
is committed.

Three events reach the loop while a read waits:

| Event | What the host does |
| --- | --- |
| The ingest group falls due for a flush | It flushes the group and keeps waiting for the same read, because a flush needs nothing from the ingestor. A flush that has to wait, for a relay whose readers are behind, is different for a connector with the [`IngestorReadHold`](#read-budgets-and-rate-limit-holds) hook, whose session nothing would drive meanwhile. The host then cancels the read, services the transport until the flush is done, and takes in what the read returned. |
| The ingestor's quiesce state changes | It cancels the read, waits for it to return, and takes in what the read returned. Its next turn then follows the new state: it suspends the ingestor, passes what the ingestor reads to the quiesce control, or reads on. A quiesce also makes the open ingest group due for a flush at once, because what quiesced the ingestor waits for the group's rows. |
| The ingestor stops | It cancels the read, waits for it to return, and takes in what the read returned. It then ends the loop and closes the ingestor. |

`next_batch` receives a `IngestorReadCancellation` for each read. Once the host cancels it, the read
ends as soon as it can and returns `IngestorBatch::Interrupted` with every message it had already
taken, possibly none. A read that completes with messages after the cancellation is taken in the
same way. The quiesce change or the stop also ends the retry delay that the outcome of the batch
would otherwise wait out, as it ends any retry wait. A flush ends no delay: a read that gave way to
one and failed is tried again after its wait. An ingestor that returns `Interrupted` for a read
the host did not cancel violates the contract: the host reports it as an ingestor error and still
takes in the messages it returned.

A taken-in batch follows the same intake as any other: under a quiesce that passes intake through
the quiesce control, the control decides on each of its messages, and under a shutdown or an
ownership handoff a payload already received still dispatches. Whatever suspends the ingestor waits
for the interrupted read and for the intake of what it returned before it takes the [ingestor for
stopped](./data-plane-concurrency.md#when-an-ingestor-has-stopped-admitting). A read that answers
its cancellation late therefore holds up every stop, move and suspending pause of its ingestor by as
much. The host drops the poll of a paced ingestor instead of waiting for it. Each ingestor meets the
cancellation in one of these ways:

| Entities | A cancelled read |
| --- | --- |
| `KAFKA TOPIC`, `PULSAR TOPIC` | Ends at once, while it waits for a batch's first record or between the records of an `ACK PARALLEL` batch, with every record it gathered. |
| `MQTT TOPIC` | Returns the publishes already gathered. Cancellation or batch timeout withdraws the request for the next publish, and if the driver has already read its reply, the next read takes that reply first. |
| `RABBITMQ QUEUE` | Ends at once while waiting for the first delivery or between deliveries of a parallel batch, returning every gathered delivery. A transport failure, or a delivery Lapin refused for a body above the client's `max_message_size`, found after gathering is retained and handed over on the next read, after the gathered deliveries reach the host. |
| `NATS STREAM` | Ends at once while waiting for the first delivery or between deliveries of a parallel batch, returning every gathered delivery. Its pull request stays outstanding, so a delivery that reaches the instance's inbox afterwards waits there for the next read, which sends no new pull request until that one has brought what it asked for or ended. A transport failure found after gathering is retained and reported on the next read. |
| `NATS SUBJECT`, `REDIS PUBSUB`, `ZEROMQ PULL`, `WEBSOCKETS CONNECTION`, `SYSLOG LISTENER` | Reads one message at a time and takes nothing until that read returns, so it ends at once while it waits. |
| `SQS QUEUE` | Sends no further `ReceiveMessage`. SQS hides the messages it returns from other receives until their visibility timeout ends, so the ingestor waits for the receive already in flight and returns its messages with every message the `ACK PARALLEL` batch had already gathered. The receive asks for a long poll of at most one second. If SQS does not answer within 10 seconds of cancellation, or within the receive's `timeout_ms` after its long poll when that ends sooner, the read ends with a typed failure and a message SQS was returning stays invisible until its visibility timeout. A failure found after gathering, such as a failed receive or a message without a receipt handle, is reported on the next read, after the gathered messages reach the host. |

### MQTT ingestor connections

An ingestor instance subscribes at startup, even when its broker kept a persistent session. A
connection with a confirmed subscription reuses it on reconnect. Retain As Published preserves the
flag its publisher wrote.

The connector's event loop services MQTT traffic while the host dispatches a batch or waits for
downstream acknowledgement. The host asks for one publish at a time while collecting the batch.
The driver decodes at most one packet at a time, and handles the next publish only when a read
requests it. A read that loses interest after decoding leaves its one reply available to the next
read. A read cannot request another reply before collecting the previous one. The driver copies
admitted topic, payload and correlation bytes from the raw frame, so a small publish cannot hold
the allocation of an oversized neighbour. The driver's framing buffer can take bytes from several
packets in one socket read. Those bytes stay in the framing buffer until each packet is needed.
The Maximum Packet Size limits how much the decoder requests to finish an incomplete packet.
Incoming topic aliases are disabled so they cannot retain topic bytes after delivery.

Every CONNECT sets a Maximum Packet Size and a Receive Maximum. In an ACK mode the Receive
Maximum is the acknowledgement window, 1 for sequential and MAX for parallel, capped at 65,535.
A host window bigger than the protocol can hold gathers at most that many unacknowledged QoS
1/2 publishes before its batch timeout. NO ACK advertises 65,535 and acknowledges on receipt.
The driver tracks packet identifiers for these exchanges using MQTT's 16-bit identifier range.
The Receive Maximum does not limit QoS 0. When TCP buffers fill, the broker handles further
publishes by its own queue, expiry and session rules. QoS 0 is best effort and can be discarded by
the broker when its queue is full. The connector does not drop an admitted publish because a graph
is slow.

Requests to write an acknowledgement and scheduled keep-alive pings continue when a publish is
waiting for a host read. A broker packet before the waiting publish can still be read. Later
packets, including ping replies, stay in wire order behind that publish. The driver continues
pinging and does not use a missing reply to end the connection until it can read again. A
detected transport error still ends the connection.

Both MQTT topic entities classify the driver's typed `CONNACK` refusal through the connection
outcomes in the vocabulary. Refused credentials or an unsupported protocol are misconfigurations.
The retained emitter client reports these through its host and counts the refused connection as a
misconfigured transport open. The ingestor reports a misconfiguration through its resume. When a
broker explicitly advertises that shared subscriptions are unavailable, the ingestor refuses that
connection before sending `SUBSCRIBE`. A `SUBACK` that refuses permission or shared subscriptions
also reports a misconfiguration. Each misconfiguration retries from `BACKOFF`, increasing to the applicable `MAX`.

Every MQTT subscription checks the `SUBACK` grant against its declared QoS, including under
`NO ACK`. It waits for the grant unless an earlier publish needs a host read to let the driver
reach the answer. A lower grant is
`MqttTopicIngestorError::SubscriptionDowngraded`, carrying the requested and granted levels, beneath
the host's resume context. An explicit refused `SUBACK` reports `SubscriptionRefused`, even if the
broker keeps an empty persistent session. On a fresh session, a refusal or downgrade leaves the
connector in its `RetiringSubscription` phase. Before another subscription attempt, it runs the
retirement exchange: clean CONNECT, UNSUBSCRIBE and
DISCONNECT with session expiry zero, bounded by the client's connection budget. A failed or
cancelled retirement keeps that phase, including across suspension. The phase also survives
cancellation while connecting its replacement, until that connection reaches its subscription
exchange; successful cleanup allows another attempt. The retirement helper carries the recurring
execution contract because `resume` can retry it, and teardown also uses it to release stopped
inputs. If the broker refuses or downgrades a subscription on a resumed session, the ingestor keeps
that session and its queued publishes and asks for a grant again on its next attempt. Filter and QoS
alterations retire the session of the preceding subscription.

After DNS, transport setup and CONNACK complete, the connector owns the fresh session's
SUBSCRIBE/SUBACK exchange. `resume` borrows that exchange's wait: cancelling the caller preserves
its exact future, socket and partial parser state. Suspension keeps that pending subscription
unpolled; resumption continues it. Terminal close drops it. Earlier connection waits remain
cancellable and release their transport and resolver resources when the caller leaves.
A cancelled SUBACK wait therefore cannot mistake a retained empty session for an accepted
subscription, or retire a session whose successful grant and queued publish await observation.
The setup introduces no task, message buffer, timer, retry loop or additional connection, and
leaves the established connection phase's size unchanged. Its network waits retain the driver's
existing bounds. Running subscriptions keep their disconnect and broker-only resume behavior.
Real scripted wire checks cover refused and granted pending subscriptions, early connection
cancellation, retirement debt and terminal close. The registered Shuttle check covers the
production subscription owner's lifetime with controlled completion and no modeled network.

Acknowledging a batch requests a `PUBACK` for each of its publishes at QoS 1, and a `PUBREC` for
each at QoS 2, and returns once the event loop has written all of them to the connection and
flushed them. The broker answers a `PUBACK` with nothing, and a `PUBREC` with a `PUBREL` that the
client completes with `PUBCOMP` on its own, so the written acknowledgement is everything the ingestor
can confirm. A rejected publish asks for no acknowledgement: the ingestor replays it ahead of the
connection and asks for its one acknowledgement once the host accepts it. A batch requests no
more acknowledgements than the client's request queue holds. A publish waiting to be read cannot
prevent an acknowledgement from being written. When the connection ends first, failure keeps the
lost connection beneath `MqttTopicIngestorError::Acknowledge`. A connection whose broker stopped reading
it holds the writes, and the client's flush has no deadline of its own, so the acknowledgement
waits at most one keep-alive interval, the client's `keep_alive_ms` unless the broker's `CONNACK`
announced its own, and then fails with `MqttTopicIngestorError::AcknowledgementDeadline`; a broker
that announces a keep-alive of zero leaves it unbounded, as it leaves a silent connection. Every such failure drops
the connection and the acknowledgements it never wrote: the host shows the failure as the ingestor's transient status and
rejects the positions, a rejection fails once its publishes' connection is gone, and the broker
delivers again every publish the lost connection did not acknowledge once the ingestor resumes; see
[Confirmed acknowledgements](#confirmed-acknowledgements).

Every `CONNECT` advertises MQTT's full framing limit, 268,435,460 bytes: the maximum Remaining
Length plus its fixed header. This transport bound is separate from the admission bound for each
complete publish, including its topic and properties: the client's `max_packet_size`, 10,240 bytes
when omitted, which the ingestor's plan carries to the task. Local admission drops an oversized
publish's bytes and retains only its prepared acknowledgement, if required.
At QoS 1 or 2 under manual acknowledgement the ingestor queues its `PUBACK` or `PUBREC` through the
same request owner as ordinary acknowledgements and waits for its write before returning
`IngestorBatch::Oversized`. Automatic acknowledgement remains the client's responsibility; QoS 0
requires none. Thus an oversized publish releases its broker inflight slot without depending on
the broker's handling of a subscriber's smaller Maximum Packet Size.

A cancelled read retains the discard's queue state, confirmation target and original keep-alive
deadline in its connection. The next read resumes that same acknowledgement and reports the size
rejection once. If a partial batch already holds ordinary messages, it returns them first and
retains the unstarted discard for the following read. MQTT requires acknowledgements in receive
order, so the host settles that ordinary prefix before the next read starts the discard's
acknowledgement and its physical deadline. An acknowledgement failure on this read path preserves
the same typed cause as an ordinary acknowledgement failure and drops the connection. No oversized
payload reaches the codec or the host's acknowledgement trees.

A failed poll ends the connection. The task has handed over every packet outcome it read, so the
ingestor reads the read-ahead empty, and its next read then reports the lost connection beneath
`MqttTopicIngestorError::Receive`. Suspension, close and every connection-ending failure abort the driver
and close the broker connection.

### Oversized payloads

An ingestor whose transport delivers each payload on its own, so dropping one leaves the next intact,
drops a payload larger than its client's message size bound and returns `IngestorBatch::Oversized`
with how many it dropped. The host counts them in `nervix_ingestor_oversized_payloads_total`, which
`DESCRIBE INGESTOR` renders, and reads again at once; the drop is neither a read failure nor a
decode rejection, because the payload never reached the codec. A `SYSLOG LISTENER` does this for a
UDP datagram larger than `max_message_size`; an `MQTT TOPIC` does it for a complete publish above
its client's `max_packet_size`, after acknowledging it when required; a `REDIS PUBSUB` ingestor does
it for a message above its client's `max_message_size`, which the driver reads past without holding
it, since Redis announces every length. A stream ingestor that cannot
identify the next frame closes that connection instead and counts nothing.

An ingestor whose broker keeps an oversized delivery until a client settles it settles that
delivery for good, then returns `IngestorBatch::OversizedRejection` with a typed error that names
the delivery, its size and the limit. The host counts it in
`nervix_ingestor_oversized_payloads_total` and reports the error as a `LIMIT` failure that names no
row, before it reads again. A `NATS STREAM` ingestor sends `+TERM` for it. A `RABBITMQ QUEUE`
ingestor's Lapin refuses a delivery whose content header announces a body above the client's
`max_message_size` and drops each body frame as it arrives, so it holds at most one frame of that
body. The ingestor then rejects the delivery without requeue in an acknowledged mode, so the broker
drops it or routes it to the queue's dead-letter exchange, and settles nothing under `NO ACK`,
where the broker removed it when it sent it. A refusal that ends a parallel batch reaches the host
on the next read, after the deliveries gathered before it.

### MQTT session retirement

MQTT ingestor identities default to `<domain>~<ingestor>` for one instance and
`<domain>~<ingestor>~<instance>` for multiple instances. The emitter default is
`<domain>~<emitter>`. An explicit identity is the client's `client_id` template, which the
composition root renders once for each instance, an emitter as instance 0. The connector compares
the rendered identities, so instances whose identities render alike carry the identity conflict,
however the template spells its `{{instance}}` placeholder.

Stopping an execution retains its persistent broker state. Retiring a declared input is a
separate host operation after its exact ingestor tasks stop. The host compares the previous and
replacement typed plans, including a stopped domain's passive plan, on the previous scheduled
owner. The MQTT retirement resolves their client entries and retains their resource mounts
through the operation. The connector validates an immutable catalog of configured broker
endpoints and effective client identities; matching subscription settings retain their sessions.
Each distinct obsolete identity is retired once, including a declaration that repeats an explicit
identity and therefore could not resume.

Retirement opens a clean connection, sends `UNSUBSCRIBE`, checks `UNSUBACK`, and sends
`DISCONNECT` with session expiry zero. The clean connection also releases state from an ingestor
that already stopped or suspended. The driver's broker-only resume mode deliberately refuses
new subscription packet identifiers without a local protocol checkpoint; retirement needs no
checkpoint or persisted hot-path state. A refused unsubscribe remains a typed failure and still
attempts the disconnect. A silent peer ends at the client's existing five-second connection
budget, which encloses the whole network cleanup after configuration and client construction.
The node resolver and the ordinary MQTT dialer remain in use.

Cleanup of the preceding endpoint is best-effort and reports every failure. Each changed identity is
retired at the replacement's own endpoint before the replacement subscribes, so an unreachable
preceding endpoint cannot pin the input there or make the replacement inherit its filter. Matching
sessions keep their queues; retired subscriptions lose theirs. Each phase runs at most its declared
instance count of connections concurrently for each ingestor, and keeps no discovery-map guard while
awaiting a connection.

An entity swap orders these steps around the point after which it can no longer be undone. Before
that point the host only prepares the replacement's changed sessions at a broker session the
preceding input never connects: another endpoint, transport or client identity. A failure there
fails the swap, and the restored previous ingestor finds every session it left, with what the broker
queued in them meanwhile. Once nothing else of the swap can fail, and before the revision publishes
and the replacement starts, the host retires the preceding sessions, including one the replacement
shares: the same broker, transport and client identity under another filter or quality of service.
What an instance owes its session is cluster state, not node state. The write that changes a
persistent MQTT topic ingestor's topic or quality of service commits, with the Models, a debt for
every instance the preceding input had, stamped with the generation of that write; a later write
that removes the ingestor or makes its session clean drops it, and one that changes the subscription
again restamps it. Every node reads the committed debts with the runtime state it applies, so the
instance that starts next pays the debt wherever it runs: after the change, after a restart of its
node, after a move and after a failover. An instance that owes one connects with a clean start,
which discards the session and everything it holds, and then records the payment through the
leader, which commits it only under the generation it names and only from the node the committed
placement runs the instance on; only once the cluster committed the payment does the instance connect
to the session it keeps and subscribe. A node applies runtime state through a linearizable read, so
the node a move or a failover gives the instance either sees the payment committed or knows no
instance subscribed under it: an instance left behind can no longer pay. A payment the cluster did
not record leaves the debt owed, and the instance retires the session again before it asks again,
so nothing it subscribed is ever discarded by a later retirement. The host's own cleanup on the
node that starts the instance counts as the retirement: the instance then only records the payment.
A node keeps no debt beyond what the cluster committed and what it paid itself, so no swap, rebuild,
move or domain removal settles or forgets one first. Every instance subscribes as it starts, also to
a session the broker kept, so a session the broker resumes without a subscription still delivers
the declared topic.

A domain rebuild, which never puts a previous execution back, retires the preceding sessions of the
instances that end on its node best-effort, and reports every failure. It retires those of every
ingestor it replaces at once, so it waits for brokers that do not answer no longer than the budget of
one connection. It does not clean the replacement's changed sessions first, and no broker that fails
to answer these cleanups fails it: the change is already committed, and so are the debts of the
instances whose sessions may still hold the preceding subscription, which they pay as they start.
A broker that does not answer an instance's retirement is then the transient error of the instance,
which its host retries. The [ingestor manual](./ingestors.md#mqtt) owns the public behavior.

### Pulsar received metadata

The Pulsar connector converts each driver delivery once into a message owning its payload,
ordered properties, complete acknowledgement position and validated metadata. The visitor lends
the nine fields declared by `PulsarTopicIngestor` in declaration order; it renders the message id
only when read and lends binary ordering keys without a retained metadata row. Publish and optional
event milliseconds become checked `Timestamp` values; sequence ids are checked into `I64`.
The driver expands a stored batch before this conversion: a present member sequence id or event
time overrides its envelope field, including zero; an omitted member field uses that envelope
value. Event time remains absent when neither carries it, without substituting publish time.
Missing event time and keys remain absent, including the distinction from present epoch or empty
values. The external `CommandMessage` contract defaults an omitted redelivery count to zero; the
connector exposes that count losslessly as `I64`.

A failed conversion preserves its typed timestamp or integer cause under the connector's field
error and `IngestorError::Read`, including topic and message identity. During batch gathering the
ingestor returns the valid prefix and retains one pending failure for the next active read. A cancelled
read preserves that pending failure. This state is instance-local, bounded to one report and never
persisted. No receive queue, network wait or host cadence changes. The public field contracts live
in the [Pulsar ingestor manual](./ingestors.md#pulsar).

### Pulsar ingestor preparation and resume

The host converts the unit's [ingestor plan](#ingestor-boundary) and resolved client entries into a
`PulsarTopicIngestorPlan`. The plan carries the qualified topic, subscription, base consumer name,
acknowledgement settings and any partition assignment. The ingestor prepares its client locally
in `open(plan, host, instance_index)`, taking the node's outward TLS policy from its host handle.
The Pulsar ingestor and [emitter](#emitter-boundary) use the same driver client builder. Each
prepares its own client during `open` and first contacts the broker during `resume`.

The installed ingestor's first `resume` connects the client, looks up the broker's partition topics
if the plan has an assignment, then joins the subscription with that instance's consumer. A unit
whose assignment selects no topics stays idle: each of its reads waits until the host cancels it,
at a stop, a pause, a quiesce change or the unit's replacement, and hands back nothing. A changed
partition count or assignment replaces the unit with one that reads the topics it is dealt.
Suspending a connected ingestor closes its consumer.
The next resume rejoins using the connected client and its retained partition selection. A close
that fails, on suspension or on the ingestor's own close, reports the driver's error beneath the
ingestor's `Close` failure; the ingestor lets that consumer go either way, so the next resume joins
again.

Nervix can finish applying the graph while the ingestor waits for the broker. A failed connection
or join appears in the ingestor's transient status, and the host retries the resume at its configured
cadence. The shared builder gives the driver one attempt per connection or operation. A broker that
refuses a join, including with `ConsumerBusy` or `ServiceNotReady`, leaves its server error and
reason in `PulsarTopicIngestorError::SubscriptionRefused`. The ingestor's declared outcomes make a
refused credential (`AuthenticationError`), a role the broker does not authorize
(`AuthorizationError`), and a topic or a subscription the broker does not have and creates none of
(`TopicNotFound`, `SubscriptionNotFound`) the ingestor's setup: its resume then fails as a
misconfiguration, which names a missing topic or subscription with the broker's answer beneath it.
A `PROVISIONED` subscription that the ingestor's check finds missing is the same misconfiguration.

### Pulsar client receive limit

Every Pulsar connection a connector opens, for a lookup, a consumer, a producer or a partition
inspection, keeps the client's required `max_message_size`, which the shared builder hands the
driver with the instance's `ClientReceiveStop` from its host handle. The driver refuses a
connection whose broker announces a larger `maxMessageSize` in its handshake, Pulsar's 5 MiB
default when it announces none, and reads no frame above `max_message_size` and the 10 KiB of
room a frame has for its command and metadata, whatever the broker announced. It reports either
refusal to the stop handle before the operation that met it fails, so the host ends the ingestor
or emitter instance with a typed client failure naming both sizes, `Announced` or `Frame`, even
while the instance waits for a receipt or for nothing at all. The refusal is never a record's
outcome and never retried: a consumer whose reconnection meets it ends with it, and neither
connector maps it to a transport outcome of its own. A partition inspector's client keeps the same
limit; its refused connection fails only that observation, since the ingestor's own client stops
the ingestor.

### Pulsar subscription ownership

A Pulsar ingestor's Model declares who owns its subscription, and its plan carries the declaration.
The owned variant carries a required `EARLIEST` or `LATEST` start position; the provisioned variant
has no creation position. Consumer options use the declared position each time an owned
subscription is joined, so Pulsar applies it only when creating the subscription. Existing cursors
remain authoritative, including after `SET START AT`. Subscription identity comparison ignores
that creation policy, so changing it cannot retire a subscription or clear its backlog.
The short-lived durable consumer used for removal uses the same declared position if its join
creates an absent subscription before unsubscribing it.
The plan of an input whose subscription its ingestor owns requires retirement when that ingestor
changes or disappears. The same retirement step as MQTT's runs on the node the installed revision
assigned the ingestor to, once that ingestor's exact tasks stopped, before its replacement
starts; a stopped domain's passive plan participates too. In an entity swap it runs only once
nothing else of the swap can fail, so a failed swap restores the previous ingestor on its
subscription and backlog. The composition root resolves both
clients through their pinned mounts. The connector compares service URL scheme, host and effective
port, the topic qualified through the client's namespace, and subscription name, without connecting
or resolving DNS. Implicit ports mean 6650 for `pulsar` and 6651 for `pulsar+ssl`; different host
names remain distinct endpoints. The comparison ignores consumer names, acknowledgement policy
and subscription ownership. A replacement reading the same subscription keeps it and its backlog,
including an ownership handoff to `PROVISIONED`. Routes and codecs alone create no retirement.
A preceding provisioned subscription is never retired.

Each statement declares the subscription's `TYPE` as a required entity option, and the Model holds
it in the subscription. The plan carries it, and the connector passes it to every consumer it
builds: the data consumers, the non-durable existence probe and the removal consumer. Subscription
identity ignores it, like ownership and the start position, so `SET TYPE` and a `SET FROM` that
changes only the type retain the subscription. The `PULSAR TOPIC` declaration requires
`TYPE SHARED` or `KEY_SHARED` for a fixed count above one, because `FAILOVER` and `EXCLUSIVE` keep
one consumer per topic: the grammar refuses such a count on a statement it reads whole, and the
registry's declared instancing check refuses an alteration that would leave the two together.
`INSTANCES PER TRANSPORT PARTITION` is accepted with every type: the plan deals
the observed partition topics among the units, and every unit opens its own consumer, with its
stable global index, on the partition topics dealt to it, so each partition topic has one consumer
of the ingestor. Until the leader has observed the topic, the units' plans are suspended and open
no consumer. `SHARED` and `KEY_SHARED` also accept fixed counts, whose units each consume the whole
topic.

The broker treats a redelivery request as a rewind on a `FAILOVER` or `EXCLUSIVE` subscription,
and the driver keeps its receive queue, so a rejection there can deliver the messages behind it
twice. The position class is replayable and delivery is at least once.

The Pulsar retirement resolves the preceding input's client entries through its pinned mounts
and keeps their lease through the removal. The connector connects a client, joins the subscription
with a durable consumer of its declared type registered under `<domain>~<ingestor>-removal` and
unsubscribes it,
and the broker removes the subscription with its backlog. An absent subscription is created by the
join and removed again. The broker refuses while another consumer is connected, and the removal
then closes its own consumer so that it does not keep the subscription busy. The driver's
ten-second connection timeout encloses the whole removal: connecting, joining and unsubscribing.
Every failure, whether of resolution, connection, join, unsubscribe or the deadline, is rendered
once into runtime error events and never fails the drop or replacement. If resolving or comparing
the replacement fails, removal is skipped and the uncertainty is reported; normal replacement
startup still owns validation of its client.

A node applies a revision once every removal it retires has ended. A drop removes the subscriptions
of the ingestors it drops one at a time, so an unreachable broker delays the drop by up to the
timeout for each. A rebuild removes every subscription it retires at once. The preceding execution
stays installed while it does, and the cluster waits only a limited time for a node to apply a
revision, so the removals must not add up: however many ingestors a rebuild retires, it waits for
brokers that do not answer no longer than one removal, the driver's ten-second connection timeout.
An entity swap retires its inputs one after another.

Several ingestors may own one subscription. Their removals run at once like every other, and the
broker refuses to unsubscribe while another consumer is connected to the subscription. A removal the
broker refuses for that tries once more, one after another, when every other removal of the
subscription has ended. The broker itself says who else is connected, so this does not depend on the
address each ingestor was given: one broker cluster answers at several addresses, and a node cannot
tell which of them name the same one.

Nothing waits for another removal before the broker has refused it. A broker that does not answer, or
stops answering after the connection, therefore holds up only the removal it was asked for, also when
another cluster has a subscription of the same topic and name. A removal the broker refused waits for
the others, and that wait counts toward its own time: one whose time is over by then ends with
`RemovalDeadline`. A lone removal the broker refuses, because someone else is connected, is reported
at once.

An owned subscription is created when a resume first joins it. For a provisioned subscription,
the instance first checks for the durable subscription by subscribing with a non-durable cursor of
the same name. While the durable subscription exists, the broker refuses that with
`NotAllowedError` and the reason `Durable subscription with
the same name already exists`; the reason, not the error code the broker also answers for other
refusals such as a topic's subscription limit, is what says the subscription exists. Otherwise the
broker opens the non-durable cursor, which the instance closes again before reporting the
subscription missing; while the cursor is open, the broker refuses to create a subscription of
that name as a conflict. Each instance's consumer registers under `<domain>~<ingestor>-<instance>`.
The [ingestor manual](./ingestors.md#pulsar) owns the public behavior.

When an endpoint has multiple ingestor bindings, its host dispatches them concurrently and waits
for all acknowledged bindings before completing the response. Each binding keeps its own declared
window and deadline. A partial admission reports a processing failure rather than claiming that
no input was admitted.

### Confirmed acknowledgements

`acknowledge` returns only once the ingestor's transport has confirmed the positions, as far as the
ingestor's entity declares in its acknowledgement confirmation, or with a typed acknowledgement
failure. An ingestor whose client returns before that declares so rather than reporting a confirmation
it did not get:

<!-- connector-matrix:confirmation:start -->
| Acknowledgement confirmation | Entities | Meaning |
| --- | --- | --- |
| `answered` | `KAFKA TOPIC`, `PULSAR TOPIC`, `NATS STREAM`, `SQS QUEUE` | Once the broker answered: SQS messages are acknowledged by `DeleteMessageBatch` requests of up to ten entries, a message left alone by a `DeleteMessage` request, and acknowledging returns once the service answered every request and deleted every message. A Kafka ingestor in an `ACK` mode commits each acknowledged batch's offsets, and acknowledging returns once the consumer group's coordinator answered the commit, or, under `OFFSET BY DOMAIN`, once the offsets' state replicas acknowledged it. A Pulsar ingestor in an `ACK` mode acknowledges a batch's positions of each topic in one command that carries a request id, and acknowledging returns once the broker's `CommandAckResponse` arrived, within the client's operation timeout. A NATS STREAM ingestor acknowledges each delivery with a request to its acknowledgement subject, and acknowledging returns once the server answered it, within the client's request timeout. |
| `none` | `CLIENT PRODUCER`, `HTTP REQUEST`, `HTTP ENDPOINT`, `NATS SUBJECT`, `REDIS PUBSUB`, `PROMETHEUS QUERY`, `ZEROMQ PULL`, `WEBSOCKETS CONNECTION`, `WEBSOCKETS ENDPOINT`, `SYSLOG LISTENER` | The ingestor acknowledges nothing on its transport. |
| `written` | `MQTT TOPIC`, `RABBITMQ QUEUE` | Once the acknowledgement is written to the connection. AMQP does not answer a `basic.ack`, and MQTT answers a `PUBACK` with nothing and a QoS 2 `PUBREC` only with the `PUBREL` the client completes on its own, so nothing more can be confirmed. An MQTT ingestor returns once the client's event loop, which its connection's driver task keeps polling, has flushed every `PUBACK` and `PUBREC` the batch asks for to the connection. An MQTT subscription becomes ready only when its declared QoS is granted; a lower `SUBACK` grant fails in every mode, including `NO ACK`. |
<!-- connector-matrix:confirmation:end -->

`HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT` and `CLIENT PRODUCER` declare `none` as both their position
class and their acknowledgement confirmation because they hold no transport position. In an
acknowledged mode an endpoint answers its sender for each payload, and the client ingestor for each
batch, once that payload's or batch's acknowledgement root resolves; the answer settles nothing on
a transport that the host could confirm or ask to deliver again.

A Kafka consumer group in `MODE NO ACK` leaves its commits to the driver, which commits the
positions it delivered on its own cadence, `auto.commit.interval.ms`, so acknowledging such a batch
confirms nothing. Suspending or closing that ingestor commits what the cadence has not committed yet
and waits for the coordinator's answer before the consumer leaves its group. An ingestor in an `ACK`
mode has nothing outstanding at that point, because each acknowledged batch's commit was answered
before acknowledging it returned.

A Pulsar subscription in `MODE NO ACK` acknowledges each message without waiting for the broker's
answer: that mode reads one message at a time, and waiting would add a broker round trip to every
read, so acknowledging such a batch confirms only that the client queued it. In an `ACK` mode the
broker either confirms the acknowledgement or refuses it, and a refusal fails with the broker's
server error and reason. An acknowledgement the broker does not answer within the client's
operation timeout, or whose connection closes first, fails as unconfirmed, because the broker may
or may not have applied it; the host then rejects the positions, so the message may be ingested
again. A Pulsar rejection is a redelivery request, which the broker does not answer, so rejecting
returns once the consumer sent the request. It fails when the consumer could not send it within the
operation timeout, such as while it reconnects to a broker it cannot reach, or when its connection
closed first, and the broker redelivers the message once the consumer's connection is replaced.

An SQS ingestor deletes the messages of an acknowledged batch with one `DeleteMessageBatch` request
for each ten of them, and a message left alone, as every batch `ACK SEQUENTIAL` reads is, with one
`DeleteMessage` request. Acknowledging returns once the service answered every request. A request
that fails, or an entry the service did not delete, fails the acknowledgement, with the service's
code for the entry, and the host then rejects the batch. An SQS rejection makes the rejected messages visible again at once with
`ChangeMessageVisibilityBatch`, so the ingestor receives them again after its `RETRY POLICY` delay
rather than after the queue's visibility timeout. An entry the service refuses as the sender's fault
names a receipt handle that no longer holds its message invisible, because the message was deleted
or its visibility timeout ended, so the rejection needs nothing more for it; an entry the service
fails on its side fails the rejection.

RabbitMQ registers `NO ACK` as an automatically acknowledging AMQP consumer, with no `basic.qos`
request and no later ACK or NACK traffic. With no broker prefetch to bound it, the connector bounds
its Lapin delivery queue through the driver's `with_max_buffered_deliveries`, set from the client's
`no_ack_buffer_messages`: once the queue holds that many deliveries, Lapin parses and reads nothing
more from the connection, so TCP holds the broker back, until the ingestor took half of them. The
acknowledged modes leave the queue to their prefetch. In every mode the connector bounds the body of
each delivery through the driver's `with_max_delivery_size`, set from the client's required
`max_message_size`; see [Oversized payloads](#oversized-payloads). Closing the
connection drops any auto-acknowledged deliveries it still held, and
there is no transport position to recover. The gathered batch itself is bounded by the host's
request: one delivery under `NO ACK` or `ACK SEQUENTIAL`, and at most the parallel maximum otherwise.

Acknowledged RabbitMQ consumers use prefetch one under `ACK SEQUENTIAL` and their typed nonzero
16-bit maximum under `ACK PARALLEL`. The connector declares individual settlement. The host admits
each delivery with its own confirmed root, waits for those outcomes concurrently, and settles
each position separately with AMQP `multiple = false`. A successful sibling is never negatively
acknowledged because another root failed. Each resolved root remains outstanding for drain and
handoff until its own transport settlement completes. If the connection is lost, only unresolved
positions follow the broker-redelivered recovery path; already confirmed positions are not counted
again. Commit-oriented ingestors retain their declared batch settlement boundary.

A RabbitMQ delivery hands its metadata over from the borrowed delivery itself, so a message copies
nothing for it: the exchange it was published to, `''` for the default exchange, its routing key,
the delivery tag its channel assigned and its redelivery flag, then the basic properties it carries,
each absent where the publisher left it unset. The AMQP timestamp is a count of whole seconds since
the Unix epoch and becomes that exact `DATETIME` instant; a count past 2262-04-11 is handed over
unrepresentable, never absent.

Once an individual transport settlement fails, the host retains the other admitted graph waits
until they finish, without sending more operations on that transport. Only then does it reopen
the consumer and hand the retained positions to recovery. This prevents broker replay from
overtaking downstream work admitted on the preceding connection. A stop ends those waits and
reports every still-unconfirmed retained or pending position.

The host reports progress for a batch only once acknowledging it returns. Until then the ingestor's
transient status stays as it was, and the batch's work stays outstanding: the last of the batch's
acknowledgement roots to resolve keeps counting against its domain and ingestor until the ingestor
loop drops the batch acknowledgement after `acknowledge` or `reject` returns. A drain or an
ownership handoff that waits for admitted acknowledgement roots therefore also waits for the
ingestor's confirmation. A domain's graceful `STOP` and a node's save, neither of which has a limit
of its own, wait for it as well before the ingestor closes: they count a batch the graph
acknowledged, on whichever node it was delivered, as an [acknowledgement on its
way](./data-plane-concurrency.md#acknowledgements-on-their-way). A root that waits only on what
a drain does not wait for, such as a `REQUIRED WAIT` dependency or a window that retains its row,
still does not hold the drain, and neither do the resolved roots of the batch it belongs to, because
the batch cannot be acknowledged until it resolves.

A confirmation that fails is the ingestor's transient status, which `DESCRIBE INGESTOR` shows until
a later acknowledgement is confirmed, and the host rejects the positions for their position class to
handle. A rejection that fails is the ingestor's transient status as well, whether the host rejects
a batch whose confirmation or acknowledgement roots failed or retries a rejection it holds. Only
a `replayable` ingestor retries that same rejection after resuming, before reading another batch.
A `broker_redelivered` ingestor such as RabbitMQ instead discards and counts the pending positions
once resume succeeds, then reads the deliveries the broker presents again; an ingestor of class `none`
retains no pending positions. The status reports the settlement failure while recovery follows
that class's contract. A stop that reaches the ingestor loop once a batch's
acknowledgement roots have resolved does not abandon the batch: the loop takes the resolved outcome
before the stop and confirms the batch first. A batch whose roots had not all resolved when its
ingestor stopped is left unconfirmed; the ingestor instance logs `ingestor instance stopped before its
transport confirmed positions it read; the transport presents them again` with the count, and its
transport's own redelivery contract applies.

A batch acknowledgement's wait returns a typed `IngestorAcknowledgementOutcome`: `Acknowledged`,
`Failed { reason }` for a tree the graph failed, `TimedOut { silence }` for a tree that reported no
progress for the ingestor's `ACK TIMEOUT`, or `Shutdown`. The loop hands each outcome to
`IngestorLoopHost::record_acknowledgement` exactly once, for a batch or for each individually settled
delivery, before it confirms or rejects the positions; the host counts it and reports a failed or
timed-out tree as an error event that names which it was. The loop times every `acknowledge` and
`reject` it asks of the connector, the retried rejection of a replayable ingestor included, and
records the operation, whether it succeeded and its elapsed time through
`record_transport_settlement`. It records every resume that completes through `record_resume`
with its `IngestorResumeOutcome`, every suspension of a ready connector through `record_suspend`
with its `IngestorSuspendCause`, and the count `record_unconfirmed_stop` reports. A connector that
needs a resume after a failed read is suspended by that failure, which the loop records as
`read_failure`. These observations change no settlement, delivery, retry or error policy. [Ingestor
Acknowledgement And Lifecycle](metrics-and-observability.md#ingestor-acknowledgement-and-lifecycle)
owns their families and inspection.

## Emitter boundary

The [internal-batch host](./emitter-batching.md) owns ordered packing, exact size subdivision,
the source membership of each prepared payload, and the retry limits on work it holds. The
emitter role supplies its grouping rules and connector adapter, then confirms the source or routes
a failure when the adapter answers or a retry limit is reached. A query role can hold and retry
its requests in the same host while handling their result rows itself.

Each committed domain schedule becomes one complete typed execution revision before it reaches the
host. That revision carries placement, entrypoint and emitter plans, and the exact ownership-handoff
fingerprint of the committed schedule. It decides one typed emitter execution plan per scheduled
emitter before publishing the domain execution. The plan resolves its emitter clients and codec,
retains its ordered source relay edges and lowered source predicates, and lowers its route, SQS
ordering group, envelope and the mappings of row and row request emitters. It decides an HTTP
emitter's request head, its method, its target normalized on the client's origin and its declared
headers, and records whether an emitter publishes `WITHOUT BODY`. It also converts OTEL resource
literals and the Iceberg commit cadence and size into connector values.
A Kafka or Pulsar emitter's plan keeps the window and timeout its `MODE` declares, and the
composition root converts them to the confirmation its connector publishes under. A Sentry emitter's
plan keeps its client and its effective platform, and the composition root converts the rendered
client to the project its `dsn` names, read by Sentry's own parser, beside the client's other
settings in their order. A `dsn` that names no project makes no plan: the conversion refuses it as a
configuration the emitter could never open with, and never shows it.
Initial startup, reassignment and an entity swap use that same plan. A swap publishes new ingestor and
remote consumer edges from the new plan; it does not reconstruct the emitter from a Model in the
host. The host resolves resource mounts and binds the lowered VM programs to installed schemas and
UDFs when it starts the task. `EmitterConnector::open(plan, host)` consumes the typed configuration
and the emitter's [host handle](#host-handles-and-declared-services) once. It performs local validation and TLS preparation without network I/O.
The awaitable `suspend`, `resume` and `close` hooks return `EmitterLifecycleStep`: immediate outcomes
stay inline, and only asynchronous transport work owns a boxed future. A retained usable client
therefore adds no allocation to recovery. The host protocol borrows its existing readiness service.
Preparation adds nothing to an emitter's native footprint. Pulsar's startup preparation shares a
mutually exclusive state with its live producer, and only that temporary preparation is boxed. A
Kafka emitter keeps its preparation for another producer, since librdkafka can end the one it has
for good, in one box beside the producer. Their live producers and existing confirmation or
retirement owners stay inline.

Every emitter entity declares `Single { reason } | Instances` once in the vocabulary, beside its
other capabilities. Grammar, validation, inspection and the capability export consume that
declaration, and a `Single` entity refuses `INSTANCES` with its declared reason before the statement
reaches the registry. The registry resolves `INSTANCES n` or `INSTANCES PER PARTITION` into exact
`Instance(i)` unit placements, and the emitter execution plan records which units of each input
relay every instance serves: relay partition `p` for instance `p mod n`, and an unpartitioned
relay's single unit for instance 0. The host runs each locally placed instance as its own emitter
task, with its own connector instance, buffer, retry schedule and backoff, readiness handle,
confirmation window and metric children, and resolves client configuration templates for the
instance's index. Each instance registers as a reader of every relay unit it serves, so a
partition's handoff waits only for its own partition's work. An instance that serves no relay unit
runs no task. Moving one instance stops and starts only that instance; its siblings keep their tasks
and open connectors.

`EmitterLifecycle::resume` acquires the connection; a transient publish failure calls `suspend`
then `resume` on that same instance after the policy's backoff. A failed resume retains that owner,
its prepared configuration, pool lease, staged data and pending confirmations for another attempt.
An explicit local configuration refusal is not retried as transport acquisition. Composition may
retry before any instance exists when host pool acquisition or bounded local preparation refused
without judging the configuration; after an instance exists it is never opened again. A resume
failure retains a typed lifecycle context and
its driver cause and is transient. A resume may return `Waiting { retry_after }`; the host waits
at least that long before trying again. Drivers that own reconnect keep their native client and its
existing internal reconnect behavior; the host never repeats connector configuration preparation.

The MQTT topic emitter shows how a connector can own its connection. The host calls
`open(plan, host)` with the emitter's typed fallback client identity and retry policy. Opening
prepares the client and its event loop locally. The first `resume` starts the event-loop task,
which connects asynchronously through the node resolver and uses the plan's retry policy to pace
reconnections. It reports failures and clears its transient status on progress through
`EmitterHost`. The host still owns record retries, flushes and the emitter's lifecycle. The [shared instance
configuration](#shared-instance-configuration) follows the same plan boundary on the ingestor side.

The Pulsar emitter keeps the producer its first resume opened. A broker stops holding that producer
when the connection ends, and when it closes the producer on a connection that stays open, as it does
to unload the topic or to move it to another broker. A broker neither stores nor answers a message of
a producer it does not hold, so the emitter then needs a resume before it publishes. The resume
registers the same producer again, under the id and name it has, and its messages go on in their
sequence, which a broker that deduplicates reads. A registration the broker refuses, such as one past
a topic's `maxProducers`, fails the resume with the broker's server error, which a record the emitter
gives up on names as `error.external_code`; the emitter keeps its records meanwhile, in either mode.
A partitioned topic has one producer for each partition. The emitter publishes while a broker holds
any of them, and each other partition registers with the next message routed to it, so one
unavailable partition does not hold the others back.

The Kafka emitter keeps the producer its first resume created for as long as it takes records.
librdkafka reconnects to its brokers on its own. After a broker restart, a lost connection or a
failed publish, the emitter reuses the producer and its identity, such as its idempotent producer
ID. Before publishing starts or resumes, verification asks for the topic's metadata under the
producer's `allow.auto.create.topics` setting. A missing topic or a refused login becomes a
configuration diagnostic. A refused login reaches the emitter on the producer's event queue, not
as the answer to the lookup it interrupts: a refusal whose code the authentication section of the
Kafka outcome table declares explains that lookup, and no list beside the table picks those codes.
A write whose delivery report or refused record says the topic does not exist keeps the topic as
`MissingExternalEntity` beneath its misconfigured failure, as
[Verification of provisioned entities](#verification-of-provisioned-entities) requires. Any other
answer stays as librdkafka gave it, even for a topic deleted under the write, which librdkafka can
report as an unknown partition (`_UNKNOWN_PARTITION`); the verification before the next attempt
then names the missing topic. The host's retry policy paces the next attempt.

librdkafka can end an idempotent producer for good, with a fatal error it keeps for that producer.
Every place it ends a producer in belongs to idempotence or to a transaction, which Nervix never
begins, so no other producer ends this way. An ended producer takes no record, gives back the ones
it queued and answers the ones it already sent. The emitter then needs a resume, and a publish that
fails meanwhile fails under `KafkaProducerEnded`, which keeps the driver's own failure beneath it
and the code the broker ended the producer with. The same Kafka outcome table classifies its cause.
A setup refusal such as `CLUSTER_AUTHORIZATION_FAILED` becomes `EmitterWriteError::Misconfigured`.
Other causes of producer termination become `EmitterWriteError::Publish`.

The resume opens another producer from the preparation the emitter keeps. It first lets the ended
one go, once the broker answered every record the ended one sent. Until then it fails under
`KafkaProducerUnanswered` with how many it waits for, because destroying a producer gives up what it
sent. It then waits until the ended producer is [destroyed](#kafka-client-retirement) before it
creates the next one, so an emitter has one producer at a time however often its broker ends them,
and the connections of the ended producer are closed before the next one's open. The new producer
has an id of its own at the broker, so idempotence holds within one producer: a retry sends the
records the ended one left unresolved through the new one, and the broker cannot tell a record that
the ended one had stored without an answer from a new one.

A producer takes a record into its queue before its broker refuses it an id, and gives the record up
once it did, so a `NO ACK` publish would lose everything to each producer such a broker refuses. A
producer that replaced an ended one is on trial instead: a `NO ACK` publish hands it one record,
sent at once, and keeps that record until the broker answers it. The first answer ends the trial,
and the following records are handed over as the mode declares.

RabbitMQ isolates an uncertain publish's connection and channel before recovery, and the host's
verification repeats its passive destination-existence check within the new connection's budget.
This is readiness validation,
not repeating configuration or resolving an SQS queue URL. A missing queue or exchange must still
refuse recovery before the next write; otherwise an unrouteable `NO ACK` write could be discarded.

Readiness is reported through `EmitterHost::mark_ready` and `mark_unready`, independently of
transient failures. The host marks the instance unready before suspension and ready after a ready
resume. Its scalar handle belongs to the exact task lifetime; retirement removes only that handle,
so a predecessor cannot change its replacement's readiness. Successful resumption does not clear
the failure of unresolved work: publication or commit must resolve that work first. A retry during
a drain uses the same protocol, ACK keepalive and original stop deadline. Cancelling a resume keeps
the instance and its completed suspension, so a later attempt resumes it without constructing again.

The host observes record refusals, terminal failures and retried source membership through its
retained emitter metric handle. Typed refusal sites carry their observation class alongside one
owned error body; routing accumulates completed outcomes locally and records each class once when
that routing scope ends. Retry delays are observed at successful scheduling. A pending pool borrow
owns its elapsed-time guard through success, failure or cancellation. Acquisition includes initial
resume and retained recovery, and finish records its typed answer and exact unsent count. The
shared confirmation window supplies its typed timeout cause; the host classifies that report.
The failure gauge projects the existing host and connector failure publication for the exact task
lifetime. [Emitter outcomes and lifecycle](metrics-and-observability.md#emitter-outcomes-and-lifecycle)
defines the families, labels, units and owner-routed inspection.

A `CLIENT CONSUMER EMITTER ... TO SCHEMA` is a native emitter plan, not an external connector plan. Its typed
plan carries the exact output schema, declared `BATCH` limit and required ACK window, timeout and
retry pacing, with no client object or codec. The host constructs Arrow IPC from the projected
columns, retains each payload's bytes and source member positions through the common prepared
payload contract, and resolves every member only after the application ACK or route-level message
error. A failed or interrupted attempt retains the prepared payload for the host's next publish.
The node's client emitter endpoint owns competing consumer attempts and physical retry; the host
continues to own flush, branch routing, quiesce, ingestor ACK propagation and message errors. No
connector crate reads the native output or chooses its graph semantics.

The host prepares one write for one of five emitter contracts. A **record emitter** receives
keys, prepared payloads, headers, optional ordering groups, envelopes, timestamps, and the identity
the host assigned each record of the write. For each new payload, the host calls
`RecordEmitter::prepare_payload` with the codec's bytes and the payload's execution time.
The connector either returns its external bytes or refuses the payload with a definitive
structured message error. The ordinary preparation returns the codec's bytes unchanged. The host
retains the successful preparation with its source members for both single-row and batch payloads;
retries receive those same bytes without re-encoding or preparing again.
A **row emitter** receives a run of host-projected Arrow
carriers of one source relay and branch, the target columns their mapped columns are
written to, and each carrier's selected rows, execution time and, for an emitter that retains them,
acknowledgements; it encodes its external representation from those columns. A **row request
emitter** receives the same projected columns one carrier at a time and prepares requests from them
once: each prepared request is the exact bytes the connector will send and the source positions of
the rows it carries. The host retains every prepared request and hands it back, under an identity
it assigns for the write, until the connector answers for it. A **row write emitter** receives the
same run of projected carriers as a row emitter and answers with the writes it would make of them;
the host then hands each write over under a key, with the mapped columns of its rows, until the
connector learns what became of it ([Row write emitters](#row-write-emitters)). An **HTTP request
emitter** opens
with the request head its statement fixes, the validated method, the target normalized on the
client's origin and the declared headers, and receives prepared requests: each carries the identity
the host assigned it, its admission time, and the exact body bytes the codec produced or no body at
all, which the connector sends with that head. The host evaluates `VALUES` once per
batch and excludes rows with mapping errors before calling an emitter that takes mapped rows. It
retains the ACKs of the source rows every record, mapped row or request carries, so no runtime ACK
map enters the connector. Each publish is one call per write, never a virtual call per row. An HTTP
request emitter's write is one request: the host resolves its record from the response before it
hands over the next request.

The host compiles the `VALUES` projection of an emitter that takes mapped rows before opening that emitter. A failed VM
inference or compilation retains its typed VM report beneath a `MappedValuesError` that names the
connector and the emitter, then the emitter-initialization context. The emitter follows its existing
initialization retry policy; the connector never receives a partially compiled mapping.

The ClickHouse row emitter reads the mapped columns' destination types with `DESCRIBE TABLE`
and gives those types and values to the RowBinary writer. It prepares one
`RowBinaryWithNamesAndTypes` header and encodes each selected row in mapping order. A `String`
column receives the original bytes, at any array depth. Values that do not fit their destination
follow the emitter's validation error arms, with the mapped field identified. The cache refreshes
when an answer indicates the columns may have changed.

The table locator holds one or two case-preserving parts, which the connector quotes individually.
The client requires a positive `timeout_ms`. An HTTPS address requires mounted CA trust, while an
HTTP address refuses TLS file keys. The deadline covers DNS, connection, TLS, upload, and the
response. The emitter keeps the host's request cadence and per-record outcomes.

An ordering group exists only where the emitter plan declares one; today that is the SQS
`FIFO GROUP`. The host binds the lowered declaration, evaluates it once per filtered source batch, and
carries the result beside the batch as a string column from the declared expression, whose null
rows keep the reason they have no group. The expression can read the source's exact branch fields
with their declared types and sensitivity. It selects that column
through the rows the emitter's route keeps, so each record keeps the group of its own input row. A
record without a group is rejected by the host through the emitter's error arms and never
reaches the connector, which receives each remaining record's group already evaluated. An emitter
whose plan declares no group carries nothing beside its batches.

An envelope exists only where the emitter's statement writes
[envelope clauses](emitters.md#envelope-clauses) or properties, or where its destination computes a
value for every record, and the registry refuses any clause or property its entity does not
declare. A `RABBITMQ EXCHANGE` emitter's `ROUTING KEY` is a destination value which
the envelope carries with the clauses because it is computed from the same record at the same
point. The plan fixes the flag and duration clauses and lowers the routing key, the expression
clauses and the properties, in that order, into one program that writes each value into a non-null
field of its admitted exact type. `KEY` admits `STRING` or `BYTES`; its runtime bytes preserve the
string's UTF-8 encoding or the binary value verbatim. Exact clause schemas retain their direct
compile path; only `KEY` infers an admitted value type. The host compiles the program over the source record as `input`, the
published record as `message` and, where the route constructs the published record, that output
as `output`, with the materialized state and lookups the emitter reaches. A key expression also
binds each source's exact branch schema and sensitivity. Source-dependent programs are compiled
once for each declared input and selected by the admitted batch's source relay; the source's
resolved partition count participates in plan equality. It evaluates the selected program
once per admitted batch, after the route, and carries each row's `RecordEnvelope` beside the batch:
the fixed clauses with the row's own values, or the reason the row has none. Where the envelope
computes no value and selects no source partition, every row of every batch shares the one envelope
its fixed clauses form. A source partition is resolved once per admitted branch batch and
retained with its rows' envelopes. A record
without an envelope is rejected by the host through the emitter's error arms, as an
`evaluation` error of the `publish` operation, and never reaches the connector. Packing seals a
batch payload where two members' envelopes differ. A payload shares its members' envelope with the
batch they came from rather than copying it, and a retained payload keeps it with its bytes. An
emitter that writes no envelope carries nothing beside its batches or in its payloads.

Kafka verifies the topic on its retained producer before marking the emitter ready. The
metadata request runs under a connector permit, and the native call is bounded by the
client's effective `socket.timeout.ms`. Kafka also reads the destination partition count per
publish attempt for `PARTITION FROM BRANCH`. Queue retries within that attempt reuse the discovered
count. Ordinary key or unkeyed publication reuses readiness. Both metadata checks use the
producer's `allow.auto.create.topics` setting; with librdkafka's default, the broker may create a
missing topic when its own policy permits it.

A record emitter reads its record's `write_header` writes in the form its entity's header model
declares. `EmitterRecord::headers` holds them, name and text, where the model's values are text,
and `EmitterRecord::typed_headers` holds them as `TypedRecordHeader`s, each a name and a
`PropertyValue` of exactly one declared type, where the model's values are typed; the other field
is empty. The host evaluates each write once, when it admits the record, keeps the writes in the
order the route makes them and retains them with the payload, so every attempt carries the writes
the first attempt carried.

An explicit destination lives in `EmitterRecord::destination`, an optional shared
`RecordDestination` holding the exact STRING/BYTES key and optional source partition ordinal.
The batch and retained payload share that owner across attempts. An absent destination allocates
nothing, and key bytes contribute to the host's retained-byte accounting. Source relay and
branch remain independent packing fences even for an absent key.

A record emitter reads its record's envelope from `EmitterRecord::envelope`: the three flags, the
timestamp, the two durations, the reply target, the message and deduplication identities, the
routing key, and the properties in written order, each a `RecordProperty` under the name its entity declares with a
`PropertyValue` of exactly the declared `PropertyType`. A property is never a float, so equal
envelopes always compare equal. A connector receives only what its entity declares, and an entity
that declares nothing always receives the empty envelope. Kafka and Pulsar consume the destination's
optional key bytes directly, keeping an empty key distinct from an absent key. Their optional
source partition selects the source ordinal modulo the broker topic's partition count independently
of the key. Topic partition discovery and concrete topic selection use the maintained drivers;
Nervix provisions no topic or partition. `KAFKA TOPIC` declares `TIMESTAMP`, which
it writes as each record's Kafka `CreateTime`, in the millisecond that contains it; it rejects a
record whose millisecond is not after the Unix epoch before its producer takes it, because
librdkafka reads a zero timestamp as the time it takes the record, and a record without a timestamp
gets that time from librdkafka. `PULSAR TOPIC` declares `TIMESTAMP` and `DELIVER AFTER`. It writes a
record's timestamp as its message's `event_time`, in the millisecond that contains it, and the
record's `occurred_at` plus its `deliver_after` as its `deliver_at_time`. `occurred_at` is the
execution time of the batch the record's first source row came from, which the host retains with
the record, so a retry writes the times of the first attempt and the connector reads no clock. It
rejects a record before its producer takes it where the timestamp's millisecond is not after the
Unix epoch, because Pulsar reads a zero event time as none, or where the delivery time leaves the
range of a timestamp. `SQS QUEUE` declares `DELAY`, which it sends as each message's
`DelaySeconds`, and `DEDUPLICATION ID`, which it sends as each message's `MessageDeduplicationId`;
the registry refuses `DELAY` for a FIFO queue, outside whole seconds from `1s` to `900s`, and
`DEDUPLICATION ID` for a standard queue. Only an entity whose body is a codec, whose records a
record emitter publishes, declares envelope clauses or properties, so no envelope is evaluated for a
row, row request, HTTP request or native client emitter.

Each connector classifies definite delivery and rejection per record, and may report one
infrastructure failure for the attempt. A record emitter answers for a record under the identity the
host gave it, and a row emitter answers for a mapped row under that row's source position. A row
request emitter refuses a mapped row under its position while it prepares requests, and answers for a
prepared request under the identity the host gave it. The host checks a record or request emitter's
answers against the write before applying any of them: an answer for a record the write did not
carry, or a second answer for one record, breaks the contract and fails the attempt without a
retry. A record left unanswered without a reported failure leaves the attempt unresolved, and the
host retries it, because nothing says that record was not written. It checks a row request emitter's
preparation the same way before it retains anything: every row it handed over must be a member of
exactly one request or refused, every request must carry a row, and every member must follow the
members of the requests before it in source order, so the retained requests are sent in the order
the connector prepared them. A preparation that breaks any of these fails the attempt without a
retry and retains nothing, because the same connector would prepare the same rows the same way
again. Every request a row request emitter is handed carries how many rows it holds. When the
outside system refuses a request of several rows as a whole, in an answer that names none of them,
the connector may divide the request instead of rejecting it: it prepares each part once from the
request's own bytes, every part carrying a run of the request's rows in their order, and the
division ends the write. The host checks a division before it applies any answer of the write: it
must name a request the write handed over, have at least two parts, and its parts must carry that
request's rows once each, so every part holds fewer rows than the request did and divisions end.
A division that breaks any of these fails the attempt without a retry and resolves nothing. The
host then applies the answers for the requests before the divided one, replaces the divided
request in its buffer with its parts, each keeping the request's execution time, and sends the
parts, followed by the requests the write left after them, at once in its next write; those
requests were not sent, which is no failure. A part is then retained and answered like any request,
so its rows are never mapped or prepared again, and a part whose outcome is unknown is sent again
byte for byte. The host applies the answers to the corresponding ACK roots and error arms. They are all it
knows of a delivery: a record is delivered once the connector answers that it is, whatever the
connector and its driver waited for, and a stop counts as undelivered every record the emitter holds
that is neither delivered nor rejected. The emitter task owns its buffer, maximum batch size, flush
cadence, the commit cadence of the rows a staging emitter holds, retry schedule, fault injection,
stop deadline, and metrics. The connector owns the external operation and its completion point. A
receiver's back-off hint, which a connector attaches to a transient failure as described in
[Back-off hints](#back-off-hints), can extend, but cannot shorten, the host's retry backoff, and
extends it only up to the retry policy's `MAX`; the backoff sequence advances as it would without it.
A connector's own `EmitterResume::Waiting` delay is no hint: it bounds the next attempt from below
whatever `MAX` says, and one whose end the host's monotonic clock cannot represent leaves the backoff
alone. Every emitter retains its instance across transient failures; lifecycle recovery never
discards staged work, a persistent session or the transient failure its pending work is still waiting
out.

Every `EmitterWriteError` is retried on the emitter's declared retry policy, `Misconfigured`
included: a destination that refuses the write as the emitter is configured says nothing about the
records, so the host keeps them, shows the refusal as the emitter's misconfiguration and counts the
attempt as `misconfigured`. Only the emitter's declared `GIVE UP AFTER` ends a retry, and the host
alone applies it: it starts each buffered unit's clock at the unit's first failed attempt, decides
between attempts, and fails the rows a unit still holds once its limit passed, with every unit that
shares one of its retained payloads. A connector never measures the limit and never fails a record
for it; the [give-up contract](./emitters.md#giving-up) states what the user observes.

### Transfers that break partway

An entity declares in `EmitterEntityCapabilities::lost_in_flight` whether a transfer of several
messages can break after part of it was written: either its emitters take no `ON LOST IN FLIGHT`,
or a partial transfer is possible, with its transfer unit, the publishing modes where it is, and
the client transports, as a choice of one declared client `CONFIG` key, where it is. The grammar
offers the clause after a mode's retry policy only where the entity declares a partial transfer in
that mode and refuses it by name elsewhere; the registry requires it where the mode and the
client's literal transport can break a transfer partway and refuses it everywhere else, on the
complete result of every change; the console, the generated capability matrix and the capability
inventory read the same declaration. These entities declare a partial transfer:

| Entity | Modes | Client transports | Transfer unit |
| --- | --- | --- | --- |
| `SYSLOG COLLECTOR` | `MODE NO ACK` | `tcp` and `tls`, the choices of the client's `protocol` key | The frames of the current batch written on one connection, a partly written frame included |
| `NATS SUBJECT` | `MODE NO ACK` | Every client transport | The records one Core NATS write handed to its client before the same connection finished flushing them |
| `RABBITMQ QUEUE`, `RABBITMQ EXCHANGE` | `MODE NO ACK` | Every client transport | The messages of one write whose round-trip answer was lost or late, a partly written message included |
| `ELASTICSEARCH INDEX`, `ELASTICSEARCH DATA STREAM` | `MODE ACK` | HTTPS | Documents offered to the HTTP upload for which no trustworthy outcome arrived |
| `CLICKHOUSE TABLE` | `MODE ACK` | Every client transport | The rows of one insert whose upload began before its connection broke or its `timeout_ms` expired without an answer |

Every other entity declares that its emitters take no `ON LOST IN FLIGHT`, because none of its
transfers can leave several messages with no outcome:

- **Each message is settled on its own.** `KAFKA TOPIC`, `PULSAR TOPIC`, `MQTT TOPIC`,
  `NATS STREAM` and the RabbitMQ emitters in `MODE ACK` get an answer for each message, or, where a
  mode settles a message when its client accepts it, that client takes each message whole.
- **One message per transfer.** `SENTRY EVENT`, `HTTP REQUEST` and `REDIS PUBSUB` send one message
  per transfer; a `BATCH` payload is one message. `ZEROMQ PUSH` belongs here too: ZeroMQ has no
  batch that streams, its peer receives each message whole or not at all and never learns where a
  publish begins or ends, so each message is its own transfer.
- **Applied whole or not at all.** `POSTGRES TABLE`, `MYSQL TABLE`, `SNOWFLAKE TABLE`,
  `ICEBERG TABLE` and the three `OTEL` emitters apply a write, a commit or an export request as a
  whole or not at all.
  `MONGODB COLLECTION` belongs here too: the server reads a whole write command before it applies
  any of its documents and finishes a command that has arrived even after its client disconnected,
  so a broken connection leaves each command applied whole or not at all.
- **The receiver cannot act on part of a transfer.** SQS signs a `SendMessageBatch` request as a
  whole, so `SQS QUEUE` refuses the clause, and a `CLIENT CONSUMER` application receives a whole
  batch, whose partial progress belongs to the client protocol rather than to a statement.
- **Its transport sends each frame whole.** A `SYSLOG COLLECTOR` over `udp` sends one datagram per
  frame, which its client's transport choice declares.

A transfer that can only succeed or fail as a whole, such as one message or one all-or-nothing
write whose answer was lost, is no partial transfer: its entity's retry rule applies to it, and the
clause is never offered for it. A new entity, a new mode, or a change to how an entity frames or
answers its transfers states this fact in the same change. An entity whose transfer can break
partway declares it, and its connector reports what such a transfer wrote; no connector, host
default or fixed rule decides for it.

The connector decides nothing about the action. When its transfer breaks, it fails the write with
`PerRecordOutcome::fail_in_flight`, naming the infrastructure failure and every record the transfer
had at least partly written, in the order it wrote them; the records it never reached stay
unanswered. Only a connector of an entity that declares a partial transfer reports any. The host
checks those records like every other answer, against the write and at most once across every
answer, and refuses a report from an emitter that declares no action as a broken contract, which
fails the attempt without a retry. It then settles them in one owner, `emitter_lost_in_flight`, by
the action the emitter's plan carries: `RESEND` keeps a record or request emitter's payloads
retained with their bytes and members and a row emitter's rows pending, for the retry policy and
`GIVE UP AFTER`; `ASSUME DELIVERED` resolves every member as delivered, acknowledging it as a
confirmed member is, in the step that stops retaining its payload; and `FAIL` returns every member to
the pending rows, as a rejected payload's members are, until each has an `unavailable` message
error of the `publish` operation, without an `error.external_code`, that the emitter's error arms
handle and that counts as a failed record. The records the transfer never wrote stay unresolved
under every action, so the write's failure is retried. The host counts the members each occurrence
settled in `nervix_emitter_records_lost_in_flight_total` by `action`, publishes the latest
occurrence for `DESCRIBE EMITTER` and logs each at `debug`. A rebuilt outcome, such as the fault
injector's stall, replaces the connector's failure and with it the records lost in flight. The
[emitters manual](./emitters.md#lost-in-flight) states what the user observes.

### Finishing an emitter

The host calls `close` only after it has received the terminal finish outcome, or after an ending
without a finish deadline has been explicitly reported unfinished. Close ends the exact instance
and marks it unready. It ends only what the connector holds, and any transport work it does
ends within its client's own declared deadlines, so the host waits for it with no limit of its
own. A failed or expired stop drain retains the running instance; it does not close or replace its
staged work.


Every emitter implements `finish`, and no emitter inherits a default. A publish reports a record
delivered at the completion point its mode declares, and for `NO ACK` on Kafka, Pulsar and MQTT
QoS 0 that point is the client taking the record, so the client can still hold delivered records
when the emitter stops. A Core NATS write delivers only after its queued bytes drain and flush on
the same connection. A failed or timed-out write retains its pending count and connection
expectation; it reports the records it handed to the client as lost in flight for the host's
declared action, while records it had not handed over stay unresolved for retry. The pending count
still includes records the client may send and records a failed connection may have discarded,
until a later flush settles the client's buffer. A replacement connection cannot certify the
preceding connection's unwritten bytes.
`finish` sends what the client still holds by the deadline the host gives it and answers with one
of two outcomes:

- **Nothing held.** The client holds no record once a publish returns, so there is nothing to send.
- **Flushed.** The client held records and sent every one of them before the deadline.

A finish that cannot send everything is a `EmitterFinishError`: `Unsent` when the deadline passes with
records still held, counting them, and `Flush` when the client fails while it sends them, with the
driver's cause beneath. The host retries neither.

The host calls `finish` once the emitter will publish nothing more through the emitter. A stop drains
the emitter's buffer, publishes and commits everything it holds, and then finishes the emitter by the
stop's own deadline; an alteration, placement move or ownership handoff that replaces the emitter
stops it this way. A failed finish fails that stop, so the emitter keeps running and the stop can be
asked again. The host bounds the buffer drain by the stop deadline and gives `finish` that same
deadline, by which the emitter answers. The host waits for that answer with no limit of its own and
judges it against the deadline: a finish that reports success only after it fails the stop with a
stop deadline error, and one that reports its own failure keeps that failure and its count however
late it answers. Either retains the running instance, as a failed finish does. Waiting gives no
emitter more time to send.

Terminal teardown of a domain execution, when the domain stops, its execution is
rebuilt or the node shuts down, ends the emitter task wherever it is, including in the middle of a
publish, and then finishes the emitter. A graceful `STOP` and a node's save never reach a publish
this way: their drain rests only with no publish on the wire, and their teardown lets an attempt a
retry began since run to its outcome, by the emitter's deadline. Only then does the emitter answer
what it still holds, which they report. A force-flush generation that a stopping domain's drain
requests gets one publish attempt from an emitter: a retryable failure hands the records to the
emitter's own retry schedule, and an emitter already waiting for a retry completes the generation
at once, so a destination that stays down never holds the stop open. Every other drain's
generation, from an alteration's pause, a backup cut or a terminating node, publishes what the
emitter holds at once, a record a retry holds included, and retries inline with its backoff until
the destination takes it, the stop deadline passes or the task shuts down; once the domain begins
stopping, it hands the records to its retry schedule instead. The stopping execution
gives every emitter its deadline before
it signals the shutdown: the domain drain timeout from that moment, whether the domain or the node
stops. A task whose relay interaction ends without a stop or
a teardown drains its buffer and finishes the emitter by the stop deadline it holds; a task that holds
none, because its execution was dropped without stopping, leaves the emitter unfinished. Teardown can cancel a publish before it reports its
records: their acknowledgements end unresolved, so an acknowledged ingestor delivers them again, and
a finish that flushes the client also sends the ones the client had already taken, which the
destination then receives twice.

The host records every outcome on the emitter: a flush at `info`, and a failed finish at `warn`, as
the emitter's transient error that `DESCRIBE EMITTER` shows and as an error event. What a stop leaves to a finish, and what the finish does with it, differs by emitter:

| Emitter | What the client holds once a publish returns | What finishing does with it |
| --- | --- | --- |
| Kafka | `NO ACK`: records librdkafka has queued and not yet sent, for up to the client's `linger.ms` or until a batch fills. `ACK`: nothing a completed publish reported delivered, but a record a failed publish stopped waiting for stays until librdkafka gives it up | Has the producer's polling thread flush, which sends the queued records at once whatever `linger.ms` says, in both modes, until the last record's delivery report is served or the deadline passes, and counts the records whose report has not been served by then |
| Pulsar | `NO ACK`: accepted messages whose broker receipts have not arrived. `ACK`: nothing a completed publish reported delivered | Retains the receipts and waits for them until the finish deadline; reports a driver failure or the count still unanswered at that deadline |
| MQTT | `QOS 0`: publishes the client took and its event loop has not yet written and flushed to the broker connection, which a client cut off from its broker holds until it connects again. `QOS 1` and `QOS 2`: nothing | Waits until the event loop has flushed every publish the client took or the deadline passes; reports a failed flush or the count still unflushed at that deadline |
| NATS SUBJECT | Nothing after a write whose connection flushed; after a failed or timed-out write, its pending count and connection expectation until the client's buffer is settled | Drains and flushes the Core NATS client by the deadline, then verifies the pending write's connection. A connection change fails finish with the uncertain record count; a driver failure retains its typed cause; an expired deadline reports the pending count. Only a flush on the expected connection answers Flushed |
| NATS STREAM | Nothing a completed publish reported delivered: JetStream answers each record | Nothing to send |
| ZeroMQ | Nothing a publish reported delivered: a completed send has flushed its frame to a peer's socket, and a send that ran out of `timeout_ms` failed its record | Nothing to send |
| RabbitMQ, Redis Pub/Sub, SQS, Sentry, OTEL, HTTP, Syslog, ClickHouse, Elasticsearch, Snowflake, Postgres, MySQL, MongoDB, client emitters | Nothing: a publish returns once its transport answered for or wrote each record | Nothing to send |
| Prometheus exposition | Nothing: a publish updates the in-memory exposition series and republishes the snapshot before returning | Nothing to send (`NothingHeld`); `close` clears the snapshot and unregisters the collector from the endpoint's exposition registry before subsequent scrapes read it, removing its descriptor metadata so `ALTER` or `DROP`/`CREATE` can immediately re-register the metric name |
| Iceberg | Rows it staged and has not committed, which only a commit publishes | Nothing to send: a stop commits the staged rows before it finishes, and teardown leaves them uncommitted, as [Shutdown And Recovery](./shutdown.md#emitters) describes |

A drop destroys an emitter without a stop and without a finish. The host first removes the
emitter's registration from every relay it reads, then ends its task's loop wherever it is, a
publish on the wire or a retry wait included, and releases as done every record the emitter holds:
the input its relays delivered that it had not buffered, a batch whose required state, program or
error arm it still waited for included, every row of its buffer that no answer resolved, a row a
cut-off attempt prepared included, and the rows an emitter that commits on its own staged. The host
reaches staged rows through the lifecycle's `release_staged_as_done`, which an emitter that retains
acknowledgements implements: it acknowledges what it retained, forgets the staged rows without
publishing them and answers how many they were, so nothing it does afterwards, its own end included,
resolves those acknowledgements again. This also counts and acknowledges Iceberg rows whose staging
files were being removed after `GIVE UP AFTER` expired. The drop ends that wait and lets the staging
directory go with the emitter. The host then closes the transport without finishing it and reports
the released records as the drop's undelivered records.

librdkafka sends lingering records at once only while a call to its flush is waiting: each broker
thread checks that state when it next serves its partitions. rust-rdkafka's `flush` calls
librdkafka's flush without waiting and polls in between, so on a loaded node the broker threads miss
that instant and the records linger past the deadline. A call that waits parks its thread for as
long as a record has no answer. The Kafka finish therefore asks the producer's polling thread for
it, through the `flush_in_background` of Nervix's `rust-rdkafka` fork: for as long as the finish
waits, that thread makes librdkafka's flush wait in rounds of ten milliseconds and serves every
delivery report that is ready between them. The finish itself waits for the last report, so it parks
no thread, and nothing else the node does delays it. Dropping the finish ends the flush: what the
producer still holds lingers again, and a later finish sends it.

The Kafka emitter counts the records its producer holds itself. librdkafka's out-queue length adds
every event waiting in the producer's queue, its errors, statistics and unserved delivery reports
among them, so it would report events as unsent records and take a producer that holds only events
for one that still holds records. Each record instead carries a retention as its delivery opaque,
from just before the emitter hands it over until librdkafka gives the opaque back: with the refusal
when the producer does not take the record, or to the producer's polling thread with the record's
served delivery report. The report ends the record's retention before it reaches a confirmed
publish awaiting it, so a publish that read every answer leaves nothing a finish counts. A finish
that finds no retained record has nothing to send. A finish ends with the last record's report, also
while librdkafka still holds the message whose report its polling thread is serving, since no record
is left. At its deadline `Unsent` counts the records still retained.
Because a record stays retained until its report is served, the producer always asks for every
record's report and sets `delivery.report.only.error` to `false` after the client's own entries.
That property is reserved for Nervix, so client admission refuses it rather than accepting a value
the producer cannot honor.

The MQTT emitter hands each QoS 0 record to its client with a flush notice, which the client's event
loop ends once it has written the publish and flushed the connection, or fails when that write or
flush fails, or when a clean session's next connection drops the publishes a lost connection left
behind. The emitter keeps every notice until it ends and drops the ended ones at the start of each
publish, so it holds one notice for each publish the client still holds: the one request its queue
takes, and those a lost connection left for the next. A notice that failed before the finish lost
its record with a connection whose failure the event loop already reported as the emitter's
transient error. The finish drops the notices that ended before it, answers nothing held when none
is left, and otherwise waits for the rest in the order the client took them until its deadline.
Every notice ending in time is a flush, and one that failed fails the finish with the driver's
cause beneath; `Unsent` counts the notices still open at the deadline. A client that is connecting
when the finish begins sends what it holds as soon as the broker answers its `CONNECT`; one waiting
out its reconnect backoff sends it on its next connection.

### The confirmation window

A brokered record emitter in `MODE ACK` awaits its broker's answers through the contract crate's
`ConfirmationWindow`. It tracks at most `MAX` records, starts each record's `ACK TIMEOUT` at its
hand-over, and collects replies already given when a wait ends. In the independent-reply mode the
emitter hands each record to its driver and gives the window the record's identity, its execution
time and the future through which the broker answers for it: a
confirmation, a refusal for good with the message its message error reports and the code the broker
refused it with, if it gave one, or a failure that leaves the record's outcome unknown. The connector maps its driver's answer to one of those three;
the window decides nothing else about the driver. A record's deadline is `ACK TIMEOUT` after its own
hand-over. While the window holds `MAX` records it waits for the oldest answer until the oldest's
deadline and no longer before the emitter hands over another record, so at most `MAX` records await
answers at once and `ACK SEQUENTIAL` is a window of one. Once every record was handed over, the
window waits for each remaining answer, oldest first and each until its own deadline. An answer
given at the instant of its deadline is an answer. A connector whose driver queue fills before
`MAX` can call `settle_next` to wait for and settle the oldest answer on demand. It returns that
record's identity, or no identity when the window is empty, and uses the same per-record deadline
and failure settlement as ordinary window admission. A failure ends the publish at once: the driver
could not take a record for a reason that is not the record's own, the oldest answer failed or
missed its deadline, or a deadline is past the monotonic clock's range. The window describes a
failure of its own, a missed deadline or one past the clock's range, in a printable attachment,
which the emitter shows as its transient error; a failure the connector hands it carries the
connector's own description. The window holds the publish's outcome, and both ways of ending a
publish go through it, so before it reports a failure it settles every answer the broker already
gave, the oldest's included: a confirmed record is delivered and a refused one rejected, and the
host's retry never resends a record the broker confirmed. It reads each of those answers once,
without waiting, and outside the runtime's cooperative budget. Drivers answer through runtime
channels, which read as empty once a task has spent its budget even though their answer has
arrived, so a failure that found more given answers than one budget allows would otherwise leave
the rest unresolved. A record without an answer, or whose answer failed, stays unresolved and is
sent again, which is the at-least-once delivery `MODE ACK` promises.

RabbitMQ uses the grouped-reply mode because one reply can include the return for another record.
The window collects the full group before admitting more records. If a reply fails or misses its
deadline, it returns the records in publication order with any replies already given. The RabbitMQ
publisher matches those replies against the original messages and decides which records are
delivered, rejected, or still unresolved. The host counts a missed RabbitMQ confirmation
deadline through the shared typed timeout in the publish report.

A driver can keep trying to deliver a record after the window stopped waiting for it, and so deliver
its own copy beside the one the host's retry sends. A connector whose driver does ends a failed
publish another way. It waits for the answers still awaited through `settle_awaited`, which returns
the failure that would end the publish instead of ending it as `finish` does; it then has its driver
give up every record the driver still holds, and ends the publish through `fail_once_given_up`. A
driver answers at once for each record it gives up: with the broker's verdict, where the broker
answered before the record was given up, and otherwise with the failure of giving it up. The window
waits for those answers, oldest first, until `ACK TIMEOUT` after the give-up, and then settles the
publish as `fail` does. A record the broker confirmed before its driver gave it up is therefore
delivered rather than sent again, and the records left unresolved are ones the driver no longer
holds. An answer the give-up does not produce within that bound leaves its record unresolved, as
any missing answer does. The registered Bolero property `connector-confirmation-window` holds the window to a
reference model of this rule over scripted answers given within, at, past or never by each deadline,
failed answers, driver failures and drivers that give their records up, and the Shuttle checks of the
[confirmation window](./data-plane-concurrency.md#protocols-and-their-checks) hold its settlement
while answers arrive concurrently with the publish.

The MQTT emitter awaits its QoS 1 and QoS 2 answers through the window. A completed handshake confirms
a record, a reason code about the record itself (not authorized, an invalid topic name or an
invalid payload format) refuses it, and every other ending leaves it unresolved: the client, its
connection or its session failed, or the reason code is not about the record. The client's request
queue holds `MAX` requests, as many as the window awaits, and the event loop takes them in order,
so the client can refuse a record only while the queue still holds an earlier failed attempt's
requests, before the broker answered any record of the publish.

The Kafka emitter awaits through the window the delivery report librdkafka produces for each record it
hands the producer. A delivered record is confirmed, a delivery error about the record itself (an
invalid or oversized message, timestamp or record) refuses it, and every other report leaves it
unresolved, including a producer that drops the record without one. A temporary `QueueFull` in a
confirmed publish waits through `settle_next` for the oldest outstanding answer and then tries the
same refused record again. The effective window is the smaller of `MAX` and the native queue's
record and byte capacities. librdkafka releases a queue place after its delivery callback returns,
so a report can arrive before that place is free. When no current-window answer remains, the
publish checks admission again at one-millisecond intervals, with an `ACK TIMEOUT` bound starting
at that empty-window wait; it never spins or changes an admitted record's confirmation deadline.
A missed queue-admission bound or another producer failure ends through the window, preserving
every answer already given. The emitter reads the effective `queue.buffering.max.kbytes` from
librdkafka's validated native configuration once at startup. In both modes a payload larger than
that entire byte capacity is a record rejection naming its size and the capacity, since no retry
can admit it. Native queue accounting charges payload bytes alone, independently of the Kafka
record's wire-size limit. A temporary full queue in `NO ACK` remains an infrastructure failure
paced by the host's retry policy. The emitter also hands librdkafka the window's bound. Under `MODE ACK` it sets the
producer's `delivery.timeout.ms` to `ACK TIMEOUT`, rounded up to the millisecond, replacing the
client's own entry. A Kafka client accepts that librdkafka property under this name alone, so no
other entry can set it. A
producer left at librdkafka's five-minute default would keep retrying a record after the publish
stopped waiting for it, and could deliver that copy beside the one the host's retry sends. The
bound alone does not prevent that: librdkafka checks message timeouts only about once a second, and
it still sends a record whose timeout has passed, granting its request a further 100 milliseconds,
until that check fails the record. A broker that takes writes again within that second would store
the copy beside the retry's. A confirmed publish that fails therefore gives up every record its
producer still holds before it ends: it purges what the producer queues or has in flight, without
waiting inside librdkafka, and ends through `fail_once_given_up`, which settles the report
librdkafka then gives each purged record. A record the broker took before the purge is confirmed by
its report and is not sent again; a record already on its way to the broker when the purge runs
stays ambiguous, like any unanswered record. An `ACK TIMEOUT` longer than the 2147483647
milliseconds librdkafka holds refuses the emitter when it starts. In `MODE NO ACK` the producer taking a record into its queue
delivers it, and the client's own delivery bound applies.

The NATS STREAM emitter awaits its `PubAck`s through the window: a `PubAck` confirms a record, a
message above the server's `max_payload` or its stream's maximum message size is rejected for good
as `destination_limit`, an answer that the emitter's setup prevents every message, because no
stream or another stream captures its subject, and the server's notice that it refused the publish
end the publish as a misconfiguration with the unanswered records pending, and any other ending of
the wait leaves the record unresolved with the driver's typed cause. A client that does not take a record
within `ACK TIMEOUT`, because its connection stopped draining what it queued, ends the publish
through the window, so the retry resends none of the records JetStream confirmed before it.

The Pulsar emitter awaits its send receipts through the same window. A receipt confirms the record,
a refusal about the record itself rejects it, and a driver or connection failure, or a broker that
closes the producer, leaves it unresolved with its typed cause. An enqueue failure ends through the
window, which settles every answer already given before the retry. The emitter sets the driver's
`operation_timeout` to the declared `ACK TIMEOUT`, so the driver's thirty-second default cannot end
a longer declared wait. Driver retries remain disabled; the host's declared retry policy owns
another attempt.

Under Pulsar `NO ACK`, accepting a record still delivers it. The emitter retains its receipt until
it resolves, without retaining the payload or its upstream acknowledgement. Completed receipts
are collected during subsequent publishes, and the first driver failure is retained for finish.
The receipt set and the driver's outbound channel each hold at most 100 entries, from one shared
connector-owned capacity. When the receipt set is full, another hand-over waits for a receipt to
finish, under the driver's operation timeout, before accepting another record. This bounds the
additional bookkeeping while preserving the completion point of records already accepted.
Finishing awaits all outstanding receipts under the host's existing physical deadline before the
producer is dropped. A late broker refusal is a finish failure, never a rejection of an already
delivered record; an unanswered receipt is counted as unresolved when that deadline expires.
These receipt futures and their outcome are task-owned, in-memory state.

### Emitter tasks through handoffs, backups and teardown

The task loop keeps the connector state, buffer, retry schedule, backoff, and reconnect decision in
one mutable owner. Force flushes, cadence or retry wakes, and input-triggered publishes all apply one
outcome transition: success clears retry state and records in the sent metrics the rows the emitter
delivered, each once however many attempts that took and never a rejected one, a retryable failure
defers the owned work and decides whether to reconnect, and a terminal failure records the rows
delivered before it and offers every other still-owned source row to the emitter's error arms. Stop
requests retain their separate deadline-bounded final flush and transport finish, and a stopped
interaction performs its final drain before the loop exits.

While work is deferred or parked on `REQUIRED WAIT` the loop takes no further input, except while
every node stops the domain: then it takes everything its relays hold in arrival order, so nothing
upstream waits for the destination or missing state. A teardown that reports what it cuts asks the
task what it still holds. The task lets the attempt it has on the wire run to its outcome, begins
no other, and answers before it finishes its client. [A retry or `REQUIRED WAIT` while its domain
stops](./data-plane-concurrency.md#a-retry-or-required-wait-while-its-domain-stops) owns both rules
and their checks.

An ownership handoff closes ingestor admission and boundary dispatch while installed routes and
emitters finish their admitted work and requested flush. Engagement confirms the closed admission
hold; the participant's exact-operation drain-status query publishes its ownership freeze only
when that local drain completes. Capture requires the held operation and its exact freeze identity,
so it cannot prevent a route from completing its flush. Preparation retains its original deadline; the distinct gate lease protects capture
and activation. [Shutdown And Recovery](./shutdown.md) owns the complete
handoff lifecycle and failure outcomes.

A quiesced backup keeps these ingestor and emitter tasks installed. The host stops domain ingestor
admission according to each ingestor's declared quiesce policy, reports admitted ACK roots and
publishing emitters to the domain drain, and runs a confirming force flush after admitted work clears.
Listeners for other domains continue serving. An emitter that does not confirm before the backup's
quiesce timeout leaves the backup incomplete; it is not treated as a successful publish.

Generated ingestor loops flush pending work when paused and release their in-flight work guard
before waiting for resume. They acquire a new guard before executing again. This lets the host
finish quiescence and capture fresh materialized state while the installed generator task waits.

Terminal node or domain teardown is a different boundary from a successful stop request. After
its drain budget ends, it cancels an emitter task even when the connector is waiting for an
external answer. The host drops that task's prepared payloads and unresolved ACK guards without
turning the cancellation into a delivered response or a record-specific message error. The
ingestor's acknowledgement and recovery contract then decides whether the record returns. An
entity-pause swap uses the stop request instead and cannot install the replacement until its old
task drains successfully.

Forced ownership recovery treats the unavailable former owner separately: after closing local
dispatch gates, the host retires changing relay routes' preceding delivery generation before
waiting for quiescence. An unresolved admission to the former owner uses the existing bounded
cancellation path. Rows that owner confirms it never admitted go to the replacement route without
the connector's help, and unconfirmed record ACKs fail, allowing an acknowledged ingestor to retry
there. Already admitted work keeps its ACK obligations and can replay after an uncertain outcome.
The connector receives the same ingestor and emitter plans and retains its external commit boundary;
a successful planned handoff still completes its drain before replacement.

### Error arms over emitter records

When an error arm reads a failed emitter record, the host executes the condition and the SET
programs bound during domain installation or replacement. The prepared arms retain the input and
optional attempted codec-record schemas, the source's parametrization, and each relay target and
flush cadence. The connector receives no error-record Model or VM program and makes no error-arm
decision.

### Batch packing and retained payloads

For a record emitter using the emitter `BATCH` clause, the host selects rows from successive
Arc-backed Arrow carriers released by one flush. It retains each carrier's source relay, exact
branch key, execution time and original batch and row position. The host prepares members in
arrival order and seals a payload when the source relay, branch, key, ordered headers, ordering
group or codec container metadata changes. That order is the host's receive order across its
independent input queues; intake admission on one source does not order another source's delivery.
The host never rejoins compatible members across an intervening source. The codec encodes each
candidate under `MAX SIZE`, and the host subdivides a candidate that does not fit; Arrow memory
accounting still belongs to `FLUSH`. The connector sees one encoded record per completed payload
and answers for it under the record's identity, without learning which rows the payload carries.
A candidate whose container cannot be produced fails each of its members with one message error,
which the container failure's typed reason decides; the evaluation failure beneath that reason can
quote the payload it evaluated and is never rendered.

The host owns that membership. It keeps every payload it offers the emitter, with its exact bytes,
key, headers, ordering group, envelope and member positions, in the buffer beside the batches the
members came from, and marks the members prepared so that no later attempt packs them again. A
confirmation delivers every member at the completion point `MODE` selects. A rejection offers every
member to the emitter's error arms with the emitter's one error reference, each member keeping its
own execution time, branch and acknowledgement. A payload the attempt left unanswered, because the
emitter failed or its outcome is unknown, stays retained unchanged. The next attempt, whether a
retry, a force flush or a drain, writes it again byte for byte with the same members, ahead of any
payload packed after it, and never writes a payload the emitter already confirmed or rejected. The
retry schedule keeps the members' acknowledgements alive while they wait, and the buffer counts them
as work the node still holds until they resolve. The retained payloads live with the buffer rather
than the connector, and transport resumption keeps them; only a failure that ends the attempt for
good releases them, and their members are then offered to the error arms with every other
unresolved row. A row emitter names every member itself, so its retry writes only the rows it left
unresolved; MongoDB's per-document results shrink a retried bulk write this way. That includes a
MongoDB write whose write concern failed: the server applied every document it did not refuse and
reports the write concern error beside them, so the documents it applied are delivered, a document
it refused for good is rejected, and the failure leaves only the rest of the write unresolved.

### Destination limits on a record

The connector owns the destination's own limit on each record, whether the record carries one row
or a whole batch payload, because only the connector knows what it writes around the payload.
Where it can learn that limit it measures the complete message and rejects a record that cannot
fit before writing it, with a reason naming the size and the limit, so the rejection follows the
error arms instead of failing the transport: the MQTT emitter measures the `PUBLISH` packet
against the Maximum Packet Size of the broker's latest `CONNACK` and the largest packet MQTT can
express, the SQS emitter counts attributes and the FIFO group against 1 MiB, and the Kafka producer,
the NATS client and the Pulsar client check `message.max.bytes`, `max_payload` and the
`maxMessageSize` of the connection's `CommandConnected` with the key, headers or message metadata
they write. A limit the connector cannot learn stays with the destination, and the destination's own
answer decides the outcome. A Pulsar broker answers a message above a topic's own `maxMessageSize`
policy, or one due beyond its namespace's or topic's maximum delivery delay, with `NotAllowedError`,
a definitive rejection of that message. A `NotAllowedError` with a reason the Pulsar emitter's
outcomes do not name is transient. RabbitMQ never tells a client
its `max_message_size`, but its refusal of a larger body closes the channel with the limit named,
so the RabbitMQ emitter rejects the first message of the write the broker had not answered whose body
exceeds that limit, with the same kind of reason, and writes the messages the broker discarded
behind it again on a new channel. Anything else a destination reports when a message exceeds its
limit is classified like any other publish failure.

### Syslog frames

Syslog sends a completed codec payload as one transport frame. Its UDP writer rejects a frame above
65,507 bytes, octet-counted TCP and TLS reject a count needing more than ten digits, and
non-transparent TCP rejects one containing LF. These frame limits are declared once in the Syslog
vocabulary, which the collector's payload checks, the listener's octet-count decoder and the
generated SYSLOG COLLECTOR reference all read. The [Syslog emitter manual](syslog.md#emitter)
states the framing bytes and local completion boundary; the
[emitter limits table](emitters.md#broker-and-message-emitters) applies those limits to a complete
codec payload, including a batch container.

### The Sentry writer

The Sentry writer accepts one
JSON event per envelope and prepares that envelope once, before the host retains it. Preparation
validates the event, preserves a supplied `event_id` with its exact spelling, generates one UUID
only when the field is absent, and fills an absent `timestamp` from the batch's execution time.
An absent `platform` takes the typed plan's platform, resolved from the entity's `PLATFORM` option
or its declared `other` default. A codec-supplied platform is preserved. The strict Sentry client
schema requires a positive request timeout, and its native DSN parser runs at the existing
pre-commit offline boundary without network I/O, and again when the emitter's plan is converted.
Both the envelope header and the event carry that identity, and every attempt sends the retained
envelope byte for byte, including after the host resumes the emitter. Preparation checks the final event
against the vocabulary-owned 1 MB decompressed event limit. It writes every other member with the value it
read, a number exactly within the 64-bit integer range and otherwise as the nearest 64-bit float.
When preparation refuses a payload, every record of it is a record rejection, as it is when Syslog
refuses a frame. A request that gets no answer, and an answer that neither takes nor rejects its
event, leave the event to the host's retry policy, as the next paragraph describes.

The HTTP status Sentry answers an envelope with decides the event in it, by the
[outcome](#failure-and-observation) the entity declares for that status: `400`, `413` and `422`
reject the event, `401`, `403` and `404` are misconfigurations, and `429` is transient. A status the
entity does not name, such as a `5xx` or a redirect, is transient too. The crate reads an answer
that did not take its envelope in one place, where the status still has its type, and never reads
the body. A rejection settles its event, and the write goes on with the next envelope. Any other
answer ends the write beneath `EmitterWriteError::Misconfigured` or `EmitterWriteError::Publish` and
leaves its event and every later one unanswered, and only a transient one keeps the
[back-off hint](#back-off-hints) its headers state.

### Row emitter division

A row emitter divides its own writes, because only the connector can measure what it sends. The
host projects each buffered carrier once and hands the emitter every run of successive carriers of
one source relay and branch in one call, so a write never spans relays or branches. The
typed plan passes the emitter's `BATCH` limits to the connector, which narrows them to what its
destination takes in one request and divides the run by one rule the contract crate owns:
candidates in packing order of at most the row limit, a candidate whose exact measured size exceeds
the byte limit halved and measured again with the rest returned to the front, and a single row that
still exceeds it rejected alone. A row over `MAX SIZE` is a `limit` error of the `encode`
operation; a row within it that the destination could never take is the destination's refusal of
the row, a `refused` error of the `publish` operation. Every request answers for the rows it carried, and a failed request leaves its
rows and every later request's unresolved for the host to retry. The host retains per-row outcomes,
while the connector divides the unresolved rows on the next attempt.

### Row write emitters

A store that recognizes a request it already took needs more than a row emitter's contract gives. A
row emitter's rows are mapped and divided again on every attempt, so the request after a lost answer
can carry other rows, or other values where `VALUES` calls a volatile function. A **row write
emitter** implements `RowWriteEmitter` instead, and the host keeps each of its writes whole:

1. `prepare(rows)` receives every run of successive carriers of one source relay and branch, plans
   the writes and names the rows no write can carry. It measures candidates with the encoder it
   sends with, under the shared division rule, and performs no external write. The host refuses a
   plan that leaves a row out, names one twice, names one it was not given or changes their order.
2. `publish(writes)` receives at most `outstanding_writes()` writes, each with an
   `EmitterRowWriteKey`, its rows and their mapped columns. The host retains a write before it hands
   it over, so an attempt cut short at any point still leaves the write to be repeated.
3. The connector answers each write with one `RowWriteAnswer`, or leaves it without an answer.

| What the connector learned | Answer | What the host does |
| --- | --- | --- |
| The destination applied the write | `Delivered` | Confirms its rows |
| It applied nothing, and named the rows it refuses | `RowsRefused` | Rejects those rows and makes one new write of the others |
| It applied nothing because of the write's rows, and named none | `Refused` | Divides the write into halves; rejects the row of a write that holds one |
| The write was never made, or proved to have changed nothing for another reason | `NotWritten` | Returns its rows to the pending rows, to be planned again |
| Nothing the connector can prove | no answer | Hands over the same write under the same key at the next attempt, alone, before it plans another |

A key names one write and its exact content. The host never gives it to other rows, to other values
or to the same rows in another order, and a write made from part of another one gets a key of its
own. A connector whose store takes a request identity sends the key as that identity; one whose
store has none ignores it and still gets the same rows again. What a connector must also keep to
repeat a request, such as the statement's text, the values a guard compares or the handle of a
request the store runs, it keeps in its own memory under the key, from before its first network
call for that key until it answers for it. A key that arrives without such a record was never sent.
The write stays with the connector instance that took it, across `suspend` and `resume` too, so
settings that changed since never reach it.

What the host keeps of a write [counts for the emitter](#counting-what-a-buffer-holds): its rows as
buffered batches, and the columns `VALUES` computed for them, once for all the writes that share
them.

`RowsRefused` and `Refused` state that the destination applied no row of the write. A connector that
cannot prove that leaves the write unanswered and reports the failure with
`RowWriteOutcome::fail`. It never divides such a write and never sends its rows under another
identity.

Dividing a refused write into halves finds one refused row among a thousand in about twenty writes,
where writing the rows one at a time takes a thousand. Every part is a write of its own, sent in
source order ahead of the rows after it. With one outstanding write the destination therefore takes
all rows in source order; with several, the parts of a refused write follow the writes that were
already handed over beside it.

An emitter whose entity takes a write whole declares no partial transfer, so this contract has no
answer for a write that was partly applied.

`SNOWFLAKE TABLE` implements this contract with one outstanding write. It sends the write's key as
the request ID of the Snowflake SQL API. Beside the key it keeps the insert the write was made with
and, once Snowflake has named it, the statement's handle. After a lost answer it asks for the
statement by that handle, or sends the same body again under the same ID, marked as a repetition.
A guarded insert that appended no row is `NotWritten`, and the table is checked again before its
rows are planned anew. [Lost Snowflake answers](emitters.md#lost-snowflake-answers) describes the
public behavior and what can still store a row twice.

Two of its decisions are in a crate of their own, `nervix-connector-snowflake-writes`, where the
registered [Kani proofs](./kani-proofs.md#the-registered-families), `just test-kani
snowflake-write`, check them for every input. `Runs` cuts rows into the runs that one statement can
carry, by the constants one `VALUES` takes and the memory the node has for one request. A row is in
exactly one run unless it passes a limit alone. `WriteState` says what an attempt has shown about
its write: that its rows are stored, that they are not, or neither. Only an answer about the insert
settles a write, or the refusal of the only request that was ever sent for it. The refusal of a
repeat leaves it open, because the first request may have stored the rows. A failure whose answer
names no statement is such a refusal, not the failure of an insert: Snowflake names every statement
it has taken.

### Database emitters

The database emitters divide the whole run. ClickHouse measures the complete binary body,
including the column names and types sent with each insert. Rows are encoded once and reused when
the write is divided or a refused batch is isolated. The driver compresses the body with LZ4.
Postgres measures the one `unnest` statement every insert of the write executes and the
native parameters it binds, including the bounds of each list within its typed array, exactly as
the driver encodes them; its declared batch maximum, which `CREATE` holds `MAX SIZE` to, is the largest
protocol message the server reads, so the measure also bounds the Bind message that carries the
arrays. MySQL measures each multi-row statement and every
value's binary-protocol encoding, and narrows the row limit to the rows whose placeholders fit the
65,535 one statement binds. MongoDB measures each inserted document with the `_id` the driver
prepends, or each upsert's filter and update documents, and rejects a row whose document exceeds
the server's 16 MiB document limit before any write, because the driver would refuse the whole write
for it. Snowflake measures the complete JSON body of a request before compression: the statement's
text with its names and its guard, every bound value, and the database, schema, warehouse and role
the statement runs under. The encoder that writes the body also measures it, into a writer that only
counts. One `VALUES` takes at most 200,000 rows and every element of a list is one, so a write with
more elements in one list column is divided, and a row that alone holds more is refused.

A record-specific failure of a multi-row Postgres, MySQL or ClickHouse write is isolated by writing
its rows one at a time, and one of a Snowflake write by halves, as
[row write emitters](#row-write-emitters) describes; a Postgres cardinality violation, which is how
`ON CONFLICT DO UPDATE` refuses one insert that carries a key twice, is isolated the same way.
Postgres and MySQL write the isolated rows on the connection the refused insert borrowed, so an
insert borrows once and its per-record outcome never waits for the shared pool again during
isolation. Postgres also runs a write's metadata lookup on its first insert's connection, and the
lookup and the insert quote each declared table part as one identifier, so they name the same
relation. Both release the connection before the next bounded insert or retry backoff. MongoDB
answers per document, so it needs no isolation pass.

An infrastructure failure during SQL row isolation preserves the outcomes already returned for
individual rows. The interrupted row and the unanswered suffix are divided again on retry, so an
unanswered single-row INSERT can be retried inside a new multi-row INSERT. The interrupted
isolation pass's request boundaries are not retained. A destination can already have applied the
unanswered row; its conflict policy must account for that uncertainty. The
[Postgres manual](emitters.md#postgres) describes the resulting retry behavior.

A Postgres client's optional `timeout_ms` is validated as positive whole milliseconds within the
server's `statement_timeout` range, at most `2147483647`. Its connection options and typed statement
deadline are built together once: each new connection receives the server bound, after the URL's
other startup options, and each borrowed connection retains the same bound for every catalog query
and INSERT response. Each query has a separate budget, independent of pool checkout and of the
whole flush or retry schedule. Omission sets no Nervix response deadline. A local timeout keeps
`DeadlineElapsed` beneath the publish context and marks the interrupted connection to close instead
of returning it idle. SQLx's five-second close-on-drop bound retains the pool permit through closing;
the declaration names that driver-owned cleanup wait. It also declares, as unbounded, the test SQLx
runs on every connection returned to the pool, which keeps the connection's permit until the server
answers it. SQLSTATE `57014` remains a transient canceled
statement; when a deadline is configured the diagnostic names it without claiming that an operator
cancellation proves it elapsed. An unanswered INSERT remains unresolved and can be retried even
when its external outcome is unknown.

The MongoDB declaration owns the BSON document limit; the encoder consumes that same constant. Its
mapped type family admits the current scalars and typed arrays/vectors, and shared validation
refuses duplicate keys and types outside that family. MongoDB's vocabulary field-name predicate also
refuses NUL bytes in `VALUES` keys during CREATE and ALTER; every other key retains its external
spelling. Collection locators use a MongoDB-specific rule and retain their spelling through Models,
plans and the connector. The complete namespace is checked with the resolved database before opening
the emitter.

The MongoDB client accepts paired `tls_cert_file`/`tls_key_file` entries. Its offline configuration
owner merges explicit CA and identity paths into native URL TLS options without losing other
options, and refuses explicit files with `tls=false`. Runtime preparation streams the identity parts
into a private combined PEM as an ordinary blocking call through the node's bounded executor,
preserving typed I/O causes. Native client construction is another such call: the driver
synchronously reads TLS files and parses PEM there, before its asynchronous validation ping. Its
refusal of the combined file can repeat what that file holds, so the report names the [client's own
file](./errors-and-diagnostics.md#tls-files) and its damage in its place. Each
job is charged before it runs, the construction for its prepared envelope. Driver-owned TLS, client
and pool allocations retain their driver contract. The shared client owns the file through its last
clone. The final drop releases it for an ordinary blocking deletion through the executor. The
connector registers the cleanup before writing the file, so a failed or cancelled open also gives it
back to the executor. Terminal node teardown waits for these cleanups after stopping the graph tasks
and before closing the executor. The generated path and combined contents are not added to stored
client configuration. Uploaded resources keep their own storage contract.

### Registered properties of emitter writes

Registered Bolero properties hold these rules against their owners, with measures that grow and
shrink with a candidate: `connector-row-request-division` the division rule and both limits,
`emitter-batch-subdivision` and `emitter-batch-packing` the candidates, seals, relay, branch and
envelope grouping and the exact container bytes, `codec-bounded-encodings` and
`bounded-write-limits` the exact sizes under `MAX SIZE`, `emitter-row-preparations` and
`emitter-retained-payloads` the membership and byte-for-byte retry, text and typed headers
included, `emitter-row-writes` the writes a row write emitter makes whole, under one key and with
one content each until they are answered for, `sqs-batch-requests`, `mqtt-publish-packets`,
`postgres-insert-measures` and `mysql-insert-measures` the connector-specific measures.
`prometheus-sample-encoding` checks the
bytes of the object a query ingestor delivers for a sample against the vocabulary's declaration. The
MySQL property compares the complete statement and bound parameters with the driver's binary
serializer, including qualified table names, quoted column keys, nulls and nonempty slices of a
rotated membership sequence.
`snowflake-requests` runs the emitter's statements, text and bound values alike, in an independent
interpreter and checks that every row is stored once and exactly or refused, within both limits.
`snowflake-answers` and `snowflake-malformed-answers` check what each answer of the SQL API means,
and `snowflake-error-outcomes` that each code and status reaches its declared outcome.
`snowflake-statement-names`, `snowflake-column-types` and `snowflake-malformed-column-types` hold
the names a statement writes and the column types a table shows.
`mongodb-write-answers` checks the rows a failed MongoDB write delivers, rejects and leaves unresolved.
`mongodb-bson-mapping` checks the complete native document encoding and stored-size measure:
integer widths, floating-point bits (including non-finite values), native dates at millisecond
precision, binary subtype, recursive arrays, nulls and field order.
`sentry-prepared-envelopes` checks complete event preservation, defaults, framing and attempt
bytes, `sentry-refused-envelopes` what each answer that did not take its envelope means, and
`sentry-emitter-plan` the plan the composition root converts a client and its platform to. The one-
and three-node Sentry scenarios qualify those bytes through a resumed connector after
a mock endpoint's `503` response, and the client that sends them, whose TLS files are removed before
the retry, as the one the emitter opened with. See
[Property Testing And Fuzzing](./property-testing-and-fuzzing.md#behavioral-properties).

### The Iceberg writer

Iceberg is a row emitter. It appends every staged batch as its own Arrow IPC record-batch message
to one local staging file, which begins with the staged schema's message, and records the exact
byte range of each. Every write appends to the same staging file until a commit begins and seals
it, so a commit reads one staging file however many carriers, source relays and branches its
writes carried, and a write that follows starts the next file. Without `BATCH` each carrier of a
write is one staged batch, and its commit writes the rows with the 512 MiB Parquet rollover target.
With `BATCH`, the typed
start plan hands the row and byte limits to the connector. It projects selected rows onto the
loaded table schema, counts the complete Parquet encoding behind the node's data-path semaphore, and
uses the shared fallible row division to make staged Arrow IPC segments. A row whose own file is
too large is refused alone through the emitter's error arms; each accepted segment is one staged
batch, which becomes one data file in the catalog commit. The connector retains a carrier's one
acknowledgement handle on its final staged batch, so splitting it into segments neither
acknowledges at staging nor repeats a commit acknowledgement. A carrier is staged whole or not at
all: an append that fails cuts the staging file back to where the carrier's first batch began and
leaves the host's unresolved rows retryable, and carriers staged before it stay staged. An append
also cuts off whatever follows the end its emitter recorded, so bytes an interrupted append left
behind never precede a staged batch. Commit reads back the contiguous span of staged batches each
load group takes from a staging file, decoding it after the file's schema message, and with `BATCH`
checks each written file's physical row and byte counts before appending it. The property target
`iceberg-staging-file-spans` checks that every span of staged batches reads back exactly what its
appends wrote and that a refused append leaves the file as before, and
`iceberg-staged-file-encoding` that rows read back from a staging file count the same Parquet bytes
the encoded data file holds.

### The OTEL emitters

The OpenTelemetry (OTEL) logs, traces and metrics emitters each open through `open(plan, host)`.
The server's composition root turns the validated configuration into a typed plan for each
entity. The plan carries the resolved client entries, the mapped Arrow schema, the ordered signal
and attribute fields, resource attributes, instrumentation scope and optional batch limits. The
metrics plan also carries its metric declaration. The shared row-request host applies the compiled
projection and hands the connector mapped rows. The connector converts them to OpenTelemetry
Protocol (OTLP) records, encodes requests and interprets the collector's replies. When an emitter
resumes after a failed publish, it keeps the HTTP client or lazy gRPC channel it opened with. The
host keeps the requests that still need an answer.

The host hands OTEL one carrier per preparation. Without `BATCH` the connector
prepares the successfully mapped rows of the carrier as one Export request. With `BATCH`, its typed
plan passes the emitter's limits to the connector, which divides the successful positions by the
same rule, measuring the exact uncompressed protobuf Export request, including resource and scope,
before optional gzip or transport framing; a record whose request alone exceeds `MAX SIZE` is
refused while preparing, as a `limit` error of the `encode` operation. The connector converts
each row once and samples the log records' `observed_time_unix_nano` from actual UTC once per
preparation, then encodes each request once.

The OTEL vocabulary declares each log, span and metric field once, including its exact type,
requiredness and record constraints. Plexus reads those closed `VALUES` names directly from
`ConnectorDefinedNames` so OTEL (and any other connector declaring closed `VALUES`, such as
`PROMETHEUS EXPOSITION`) accepts only unquoted, exact lower-case declared keys in `VALUES` and
refuses unknown, wrong-case, repeated or quoted keys while parsing; `ATTRIBUTES`, `RESOURCE`,
`LABELS` and database column `VALUES` remain quoted. That declaration also projects the type table
consumed by both
registry validation and the connector's schema admission. The registry also reads required keys
and DELTA's required `start_time` from it. Histogram counts use U64, bucket counts use U64 arrays
or vectors, and histogram sum/min/max use F32 or F64. The generated capability reference renders
these same tables, the recursive attribute and literal-resource contracts, unsupported OTLP
features and their reasons, literal header-pair decoding, and the protocol-independent HTTPS/TLS
pairing requirement. `timeout_ms` is required in the client schema and becomes one required
duration when opening either transport; a schema refusal stays beneath the connector open context.
The declaration adds no learned BATCH limit and changes no export, acknowledgement or retry owner.

The retained boundary is that encoding: the exact protobuf bytes of the Export request and the
positions of the rows it carries, kept in the emitter buffer beside the batch payloads and HTTP
requests other emitters retain. It is the quantity `MAX SIZE` measures and the message the receiver
decodes. Gzip and the gRPC or HTTP framing are applied to it on every attempt; both are
deterministic functions of those bytes and of the client configuration, which cannot change while
the emitter runs, so an attempt compresses the retained bytes exactly as the one before it did.
Keeping compressed or framed bytes instead would tie the retained request to one transport
attempt, and the gRPC client compresses a message itself. Over gRPC the connector sends the retained
bytes through a pass-through codec rather than re-encoding a message.

The host hands the retained requests to the connector in the order they were prepared, ahead of any
request prepared after them. An accepted request delivers every row it carries and is not sent
again. A request whose outcome the connector did not learn stays retained with its bytes and rows,
and so does every request after it in that write. The next attempt, whether a retry, a force flush
or a drain, sends it byte for byte, observed timestamps included, through whichever connector the
emitter holds by then; the host resumes the retained OTEL connector after a failed publish, and the
retained request lives with the buffer. Its rows are never mapped or converted again. A receiver's
`partial_success` still acknowledges the whole request with a warning, because OTLP does not
identify the rejected members.

An OTLP/gRPC export whose receiver never answered because of a timeout or lost connection is
retried. Tonic gives those failures a local cause. A response above the declared 4 MiB receive
bound, including after decompression, can follow an accepted export over either transport. OTLP
requires a client to limit that response and to end the export without an automatic resend when it
passes the limit. Tonic enforces the bound on a gRPC response. The connector distinguishes that
local size error from a real collector `OUT_OF_RANGE` or `RESOURCE_EXHAUSTED` status by marking
those codes when the collector actually sends them in response headers or trailers. The connector
reads an OTLP/HTTP response itself, as it arrives and as Reqwest decompresses it: a response that
declares a longer body fails before any of it is read, and one that declares none, or grows once
decompressed, fails at the first chunk that takes it past the bound, so the connector never holds
more of a response than the bound. It counts what it holds of a response on the emitter's
held-memory line until it decodes it. The host removes the unreadable request from its retryable
store, keeps its member rows prepared while it reports one shared `unavailable` / `publish` error
without an external code for each, and can resume that error delivery after an interrupted drain.
Later prepared requests remain ready for another write. OTLP/HTTP still retries a connection
failure, a timeout, a lost response and a response it could not read. An answered status,
the decimal gRPC status code
or the three-digit HTTP status, is classified in one place by the outcome the OTEL emitters declare
for it in `OTEL_EXPORT_STATUS_CODES`, which the capability matrix renders as their `External
outcomes`: `400` and `INVALID_ARGUMENT` refuse what the request carries, and so does `413`, which
says the request is larger than the receiver takes; `401`, `403`, `404`, `UNAUTHENTICATED`,
`PERMISSION_DENIED`, `NOT_FOUND` and `UNIMPLEMENTED` are misconfigurations; `429` and the gRPC
codes the OTLP specification lets a client retry — `CANCELLED`, `DEADLINE_EXCEEDED`,
`RESOURCE_EXHAUSTED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE` and `DATA_LOSS` — are transient,
with the answer's `RetryInfo` or `Retry-After` as their back-off hint. A status the declaration
names nowhere is transient when it is an HTTP `5xx` and otherwise a misconfiguration, because the
OTLP specification forbids sending it again unchanged. A transient answer or a misconfiguration
ends the write and leaves the request, and every request after it, unanswered, keeping the status as
`error.external_code` for a later give-up.

A refusal of a request that carries one record rejects that record, as `destination_limit` for a
`413` and `refused` otherwise, and the write goes on. A refusal of a request of several records names
none of them. For `413` the emitter's requests are larger than the receiver takes, a
misconfiguration whose reason names the emitter's `BATCH MAX SIZE`, or asks for `BATCH` when the
emitter declares none. Any other refusal divides the request as a row request emitter may: the
connector decodes the request's exact bytes once and encodes one Export request for each record it
carries, in their order, each with the request's resource and scope and its record exactly as the
request carried it, observed timestamp included. The host sends the parts at once, ahead of the
requests after the divided one, so the receiver's answer to each part settles only its record: a
record the receiver refuses alone is rejected, and the others are delivered. The division prepares
no payload of its own, so payload preparation totals count the request once.

### The HTTP request emitter

An HTTP emitter's request head belongs to its plan, and its body to the host. The composition
root converts the plan into the connector's `HttpRequestEmitterConfig`: the client's resolved
entries, an `HttpRequestHead` of the method, the normalized target and the declared headers, and
the cluster's header limits when the connector opens. The connector renders each client secret
from those entries when it opens, marks that field sensitive and holds the fields to the limits;
a field it cannot carry refuses its configuration. When the emitter admits a batch, its rows take
the path every emitter's rows take, and route `WHERE` keeps or drops each. When a flush releases a
row, the host encodes its body, the exact codec bytes or none for `WITHOUT BODY`, and retains it as
an `EmitterHttpRequest` of the record's identity, body and admission time: a prepared payload with
that one member, in the same buffer that retains batch payloads, beside the row's original source
record and the batch's materialized state, which the message error of a later rejection reads.
Every attempt hands the connector the retained requests unchanged, ahead of any request prepared
after them, so a retry repeats the request the destination may already hold.
One connector publish call awaits at most one request across the emitter
execution's served sources and branches. It sends them in their handed-over order, each on a
fresh connection using the node resolver and the shared rustls trust and client-identity
configuration, through the client's declared proxy when it declares one. The connection closes
after final headers; no unread body can be reused. One attempt's physical `timeout_ms` spans DNS,
connect, the proxy's TLS and tunnel, TLS, send, interim headers and complete final headers, of the
request and of every redirect its client follows, and an `OperationBudget` started from what is
left when each request begins divides it: resolving the target's host, or the proxy's, through the
node resolver takes at most half of it, each answer is then dialled in resolution order within an
equal share of what is left when its attempt starts, so an answer whose handshake never completes
leaves the next one time to connect, and what remains bounds TLS, the send and the final headers. A
lookup that runs out of its half fails the attempt as a DNS timeout, and an answer that runs out of
its share fails it as a connection that was not accepted in time when no later answer connects.
The connector sends no startup probe, follows a redirect only as
[HTTP client transport](#http-client-transport) describes, stores no response cookie, answers no
authentication challenge with another request, and has no independent retry policy. The host alone
schedules another application attempt.

Over HTTP/1.1 the transport generates `Host` and `Connection: close`, and over HTTP/2 hyper sends
the authority as `:authority`. The request declares `Content-Length`: the length of a present
body, and `0` for a bodyless request whose method defines request content, `POST`, `PUT` or
`PATCH` in any ASCII case, as RFC 9110 asks of a client so that a server requiring a length accepts
it. Another bodyless request declares no length. It does not add `Accept-Encoding` or
`Content-Type`. Declared headers can supply `Accept`, content type, authorization and cookie
values. Without a declared `Accept`, the transport adds `Accept: */*`.

hyper speaks HTTP over that connection, HTTP/2 where the endpoint's TLS negotiates it and HTTP/1.1
otherwise, so no HTTP is written or parsed by the connector itself. hyper refuses an HTTP/1.1
response head of more than 100 fields or 417,792 bytes, or an HTTP/2 header list of 16,384 bytes or
more as HTTP/2 counts it, and invalid final framing, before the status is classified, and the
connector refuses a status above `599`. The statement's `ON RESPONSE` arms then judge the answer, so
the connector holds no status table of its own: the first arm that names the status and, where it
has a `WHERE JAQ` condition, whose condition the body satisfies decides, and `ON RESPONSE ANY` takes
every other answer. The body is awaited only when the first arm naming the status has a condition.
The connector then reads it whole, at most `MAX RESPONSE SIZE` bytes and within the attempt's
`timeout_ms`, counts it on the emitter's held-memory line, ends the exchange, and runs the arms'
programs as one job behind the data-path semaphore. A body above the bound, or not one value of
`RESPONSE FORMAT`, rejects the one request with class `limit` or `codec`. `OK` delivers the one
request. `RETRY` ends the attempt as transient, with the current and later requests unresolved.
`MISCONFIGURED` leaves the same work unresolved and reports a misconfiguration. `REFUSED` and
`REFUSED AS DESTINATION LIMIT` reject the one request with a structured external message error of
class `refused` or `destination_limit` that keeps the status as its code, or the service's own code
where the arm's `CODE JAQ` program takes one from the body, then publication continues with the next
request. A proxy that cannot be reached or refuses its tunnel, and transport, TLS or header
failures, never reach the arms: they end the attempt as transient. The host applies delivered and
rejected members, branches and acknowledgements and keeps unresolved prepared bytes for retry.

A failed attempt keeps its cause beneath the attempt's own error: the resolver's lookup failure,
or the socket or TLS error. The connector attaches the description of that chain to the attempt's
publish failure, and the host reports the runtime event and the typed status in `DESCRIBE EMITTER`. It
names the status or the transport cause and never the evaluated target, a header value or a body.
The connector keeps its client after a failed attempt, so the host's retry sends the pending
request without reopening it, and the failure stays reported until the request resolves. The
host's sent metrics count a delivered request's codec record as payload, or nothing for a request
without a body; the method, target and headers are request metadata.

When the final head of a status the arms call `RETRY` carries a `Retry-After`, the
connector reads it through the contract's one reading, described in
[Back-off hints](#back-off-hints), with the actual UTC the contract's physical-time owner reports
as the response arrives, and attaches the hint to the attempt's failure. An interim head and a
delivered, rejected or misconfigured request attach nothing. The host waits for the longer of this hint, up to the
retry policy's `MAX`, and its backoff on its monotonic clock, so the domain's `TIME RATE` never
shortens it.

### Staged commits

For an emitter that stages writes, the lifecycle reports what it holds for its next commit, either rows
that wait for a domain-logical commit cadence or rows that reached its maximum commit size, together
with a staged-message count, pending ACKs, and a commit operation. The host owns the cadence. It
arms the cadence's logical deadline at the first cadence check that finds rows staged, which follows
the write that staged them, so rows that waited in the emitter buffer still wait the whole cadence
after they are staged, and rows that later writes stage join that commit without moving it. The host
includes the deadline in the emitter wake and commits once it is reached or the emitter reports its
size boundary. A retry and a drain force the commit without reading the domain clock, which a
stopped domain no longer has. The host keeps retained ACKs alive during commit and retry, and
reports sent metrics only after the commit reports publication. A failed commit retries on the
emitter's declared backoff until it succeeds, the stop deadline ends the attempt, or the emitter's
`GIVE UP AFTER`, counted from the first failed commit attempt, passes. Then the host calls
`EmitterLifecycle::abandon_staged`, which drops what the emitter staged, with its staging state, and
returns the staged rows' acknowledgements. While cleanup waits, the emitter retains the rows' count
and acknowledgements for a drop. If a stop deadline interrupts cleanup, the host answers the stop
and resumes cleanup before staging or committing more rows. Once the emitter returns the
acknowledgements, the host reports a batch failure with the class `unavailable` and refuses them.
Giving up undoes nothing the destination applied, such as a commit it applied without its answer
reaching the emitter. A connector that stages nothing keeps the default, which returns nothing.
See [ACK Semantics And Effective
Delivery](./emitters.md#ack-semantics-and-effective-delivery) for the user-visible delivery
consequences.

```mermaid
sequenceDiagram
    participant Graph as Runtime graph
    participant Host as Emitter host
    participant Emitter as Emitter connector
    participant External as External system
    Graph->>Host: Arrow batch and attached ACKs
    Host->>Host: Buffer, encode or project, and flush
    Host->>Emitter: One publish call per write
    Emitter->>External: Write records or mapped rows
    Emitter-->>Host: Delivered, rejected, and attempt failure
    opt Emitter retains staged ACKs
        Host->>Emitter: Commit on cadence, size boundary or drain
        Emitter->>External: Publish staged data
        Emitter-->>Host: Commit report and resolved ACKs
    end
    Host-->>Graph: Apply completion or failure
```

## Back-off hints

An outside system that asks its client to wait before the next attempt states how long in one of
three fields, and every connector reports what it states as one `BackoffHint`: the wait, and the
field it was stated in, `BackoffHintSource`.

| Source | Field | Read by |
| --- | --- | --- |
| `Retry-After` | An HTTP response's `Retry-After` | The HTTP REQUEST emitter and ingestor on every status their `ON RESPONSE` arms call `RETRY`, the OTLP/HTTP emitter on transient `429` and `5xx` responses, the Sentry emitter on every transient status, the two Elasticsearch emitters on an answer that refuses the request or one of its documents for now, and, on `429` and `503`, the PROMETHEUS QUERY ingestor, the SNOWFLAKE TABLE emitter and the BIGQUERY TABLE emitter, in its table check and in its client's sign-in |
| `gRPC RetryInfo` | The `google.rpc.RetryInfo` detail of a gRPC status | The OTLP/gRPC emitter on `RESOURCE_EXHAUSTED` and the codes OTLP lists as retryable, and the BIGQUERY TABLE emitter on a refused append |
| `X-Sentry-Rate-Limits` | Sentry's rate-limit field, the longest wait its quotas name | The Sentry emitter, beside `Retry-After`; the longer of the two is the hint |

The contract owns the one reading of `Retry-After`, as RFC 9110 section 10.2.3 defines it:
exactly one field, whose value, without the whitespace around it, is `delay-seconds` (whole ASCII
digits) or an `HTTP-date` in IMF-fixdate, RFC 850 or asctime form, which the `httpdate` crate
reads. Seconds count from the response's arrival; a date counts from the actual UTC its connector
read as the response arrived. Two such fields state no hint, however valid either one is, and so
does any other value (fractional seconds, a signed number, a date in a zone other than `GMT`), a
number beyond 64 bits, a date already past or after 2262, and a delay that would end after 2262.
A wait of zero states no hint either. `BackoffHint::slow_down` reads the hint of an HTTP answer
asking its client to slow down, a `429 Too Many Requests` or a `503 Service Unavailable`, and of no
other status; the PROMETHEUS QUERY ingestor and the SNOWFLAKE TABLE and BIGQUERY TABLE emitters read
their answers' hints so. An HTTP REQUEST entity reads the hint of every status its `ON RESPONSE` arms
call `RETRY` with `BackoffHint::retry_after`. No connector parses `Retry-After` itself.

A connector attaches the hint to a transient failure report. The host applies it within the
entity's own schedule.

- An emitter waits for the longer of its declared backoff and the hint, up to its `RETRY POLICY`
  `MAX`. A misconfigured destination follows the configured retry cadence without a hint.
- A paced ingestor defers its next poll to the instant the hint names, by at most one `EVERY`
  interval: a poll whose instant passed before its beat runs at its beat; one whose instant falls
  before the beat after it runs at that instant and keeps its own beat as its scheduled instant;
  and one whose instant falls at or after the beat after it is dropped, and that beat polls. The
  hint is a physical wait and the beat a domain-clock instant, so a paced domain's clock caps it in
  its own coordinate.

`DESCRIBE EMITTER` and `DESCRIBE INGESTOR` show the hint the node honours on their
`server back-off:` line, its source and the wait it asked for, such as
`server back-off: Retry-After 1h`, beside the failure whose answer stated it: the two clear
together, and a later failure replaces both. An emitter's `reconnect backoff:` shows the wait it
scheduled, so a capped hint reads shorter there.

## Integration-specific boundaries

- **Kafka connector.** The `KAFKA TOPIC` ingestor and emitter each open from a typed plan and
  receive services through their [host handles](#host-handles-and-declared-services). The
  connector owns the Kafka consumer and producer. The ingestor reads records and manages their
  offsets. In `OFFSET BY DOMAIN` mode it uses the `DomainOffsets` service from `IngestorHost`,
  backed by state that Nervix stores and replicates. The emitter publishes records, interprets
  Kafka's delivery reports, and uses the executor from `EmitterHost` for its partition lookups
  and producer retirement.

  The cluster leader runs the partition watch independently of either entity. It opens a
  `TopicPartitionInspector`, which takes the executor for Kafka metadata lookups and consumer
  retirement from `PartitionInspectorHost`. Nervix commits the partition changes it observes
  and uses them to plan ingestor units. The ingestor follows the committed partition plan.

- **Kafka ingestor.** The ingestor's consumer and both partition inspectors use the client's
  `allow.auto.create.topics` entry when provided; otherwise librdkafka's consumer default is
  `false`. A broker that permits implicit creation may create a missing topic when the client sets
  the entry to `true`. A topic the broker still does not have is the typed missing-topic failure,
  from the subscription's error or from the topic's metadata. The host shows it as
  `misconfigured` until the topic becomes available. Nervix issues no topic-creation request.
  Partition inspectors preserve that typed outcome across their admitted control call so their
  watches observe an empty topology until the topic becomes available, then publish its partitions.
  The consumer settings Nervix owns are reserved in client `CONFIG`. They select the statement's
  `group.id`, disable partition EOF events and enable auto-commit only for consumer-group
  `MODE NO ACK`. `auto.offset.reset` follows the group's declared `START AT`, the client schema
  refuses the key and names that clause, and a domain-offset consumer sets it to `earliest`, so a
  position retention passes while it reads resumes at the next retained record rather than past
  every record the partition still holds. Domain-offset consumers assign partitions directly and inspectors only
  fetch metadata, so their Nervix-generated group identifiers create no broker-managed group or
  stored group offsets. A user-named consumer group and its committed offsets remain on the broker
  after its ingestor is dropped; Nervix does not delete the operator's group.
  Under `OFFSET BY CONSUMER GROUP` in an `ACK` mode, the ingestor commits the latest offset of each
  partition of an acknowledged batch and waits for the coordinator's answer, one round trip per
  batch, which `ACK PARALLEL` amortizes over the batch. A commit the coordinator refuses fails the
  acknowledgement with the driver's typed cause, and the host rejects the positions. The declared
  outcome table classifies setup refusals as misconfigured. librdkafka keeps retrying a commit
  it could not send for as long as the group has no reachable coordinator. The ingestor waits for
  an answer at most thirty seconds and then fails the acknowledgement. Such a commit stays in flight
  until librdkafka answers it, and the ingestor's next commit waits for it first, so an instance never
  holds more than one blocking job with a connector permit on commits. Cancelling an awaiting caller retains
  that same job. In `MODE NO ACK` the driver commits on its
  own cadence, and suspending or closing the ingestor commits what it delivered since.
  A rejection seeks each rejected partition the consumer is still assigned back to its earliest
  unacknowledged record. Under `OFFSET BY CONSUMER GROUP` the group can revoke that partition
  before the record is read again: a rebalance moves it while its batch is in flight, the host's
  suspend and resume after a failed rejection leaves and rejoins the group, and a broker outage
  that outlasts the group session takes it away. Each revocation loses the seek, and the next
  assignment resumes the partition from the group's committed offset, or, where the group
  committed none, from where the group's `START AT` starts it, which `LATEST` places
  past the rejected record. The ingestor therefore records each rejected partition's earliest
  rejected record in its consumer's context before it seeks, and the context starts the partition
  there whenever the group assigns it to this consumer again, until a commit that passes the
  record forgets it. A retried rejection depends on no poll: it records the floor and seeks what
  the consumer holds. An eager assignment lists every partition the group gives the consumer, so
  a floor it omits is forgotten, and the member it went to resumes the partition from the
  committed offset; a cooperative assignment lists only what it adds and forgets nothing.
  The plan of a consumer group carries the partitions the cluster committed for its topic as the
  vocabulary's `ExternalPartitionSet`, with nothing of a running reader. An instance builds the reader
  that holds back records of partitions not committed yet when it opens. The leader watches the
  topic's partitions and commits a changed set, which changes the plan, so the host starts the unit
  again over the new set.
  With `OFFSET BY DOMAIN`, the host supplies typed access to replicated next-offset state and a
  committed partition schedule. The leader observes partition topology and commits assignments;
  executing ingestors follow that schedule. A unit that finds no partitions committed for it
  answers its resume with `Waiting`, carrying the registration `DomainOffsets::assignment_change`
  gave it before it read the schedule. The registration completes once this node installs a
  revision of the domain that changes the partitions committed for the unit, and the host then
  resumes the unit. A topic whose metadata lists no partitions fails the resume with the transient
  `NoPartitions` error, on the declared retry cadence. An explicit `START AT` resolves every partition once per
  domain generation. The host stores that
  generation with the offset checkpoint, and serializes the first reset against concurrent
  instances. A later resume uses recorded positions and the original timestamp for an unrecorded
  partition. The reset and a retry after interrupted persistence complete their persistence and
  replica boundary before the ingestor polls. Native replication and backups preserve the exact
  optional applied-start generation. Instance zero retains the canonical cut's pending positions;
  each other instance persists its own slice before acknowledging adoption. Its pending slice is
  then released. A delayed initializer can adopt these positions after a plain start advances the
  domain generation. The canonical start remains distinct from subsequent per-unit progress.
  A one-unit ingestor keeps the direct native reset and durability path; it encodes no distributed
  candidate and sends no coordination request. Cold startup admission shares a mutex with ownership capture and the final offset write; a
  captured or stopped unit cannot admit a later initialization. A start-coordination request, its
  mutex wait included, has no deadline of its own: the unit waits for the answer for as long as the
  coordinator lives.
  After submitting an explicit start, the connector rereads the host's canonical positions and
  assigns from them before polling. A late initializer's independently resolved timestamp lookup
  cannot substitute its own positions for the start another instance already accepted.
  This handoff accepts one explicit start and then requires a canonical resume. A further explicit
  start ends that resume attempt with typed generation context, allowing the host to retry it.
  The leader's partition watcher retries a connection that failed, a refused startup admission
  included, at its broker poll, and reports the full failure for diagnostics; the failure does not
  end the watcher. The leader starts and stops its watchers as the committed schedule and the
  leadership announce, and a watcher that crashed is not started again.
  The domain offsets record only acknowledged positions and
  the start of each partition an instance took up without one, so whichever instance the schedule
  assigns a rejected partition resumes it at or before the rejected record. A partition without a
  domain offset in a generation begun with plain `START` starts at a concrete offset the instance
  resolves when it takes the partition up:
  in a paced domain its first record at or after the domain's current logical time, or its end as
  it stood before that lookup when it has no such record yet, and in an unpaced domain its
  earliest retained record. The instance records that start before it reads, so a reconnect resumes there
  instead of placing the partition again past records it has not acknowledged. Offset snapshots
  can lag a crash, so this mode remains at least once. Commits and start-point resets wait for the
  assigned state replicas without a deadline of their own: a slow replica delays them and never
  fails them, and one that leaves is replaced by one that catches up. [Kafka
  ingestion](./ingestors.md#kafka) defines the recovery details.
  Replica ACKs reach that installed offset state through a resolved, retired-on-ending route and
  the existing assignment publication. The host's announcer retains its route and follows replica
  assignment changes without reading node-wide state or execution registries. The Kafka commit and
  acknowledgement boundary remains the highest revision the assigned replicas reported holding.
  A change of the offsets' replicas rebinds them while the unit keeps running on its node. The unit
  holds the originator of the new binding before that rebinding ends, so a commit the change overtakes
  is recorded under it. The change itself refuses no commit and so has no record delivered again, as
  [Incremental changes and rebuilds](execution-plans.md#incremental-changes-and-rebuilds) describes.

- **Kafka client build.** Kafka clients, ingestors and emitters run librdkafka 2.12.1 through
  Nervix's fork of `rust-rdkafka`, `nervix-io/rust-rdkafka`, which carries the librdkafka backport
  of the duplicate `FETCH_STOP` fix and builds librdkafka's TLS on AWS-LC instead of OpenSSL. The
  fork also names an error code as librdkafka's `rd_kafka_err2name` does and tells a broker's codes
  from librdkafka's own, which the Kafka emitter's `error.external_code` reads. It flushes a
  producer on its polling thread while a `BackgroundFlush` lives, which the Kafka emitter's finish
  asks for; the released crate's `flush` parks its caller. It gives every failed HTTP request of
  librdkafka's OAUTHBEARER OIDC token refresh an error message: libcurl's name for its result when
  libcurl described nothing, or the absence of a reason when a refusal's body has no text.
  librdkafka records a failed token request, reports it as an authentication failure and asks again
  ten seconds later only when the failure has a message, so without one a client would stay without
  a token, reporting nothing. It lets an offset commit that was never sent wait for its group's
  coordinator, as [Blocking work and the node's executor](#blocking-work-and-the-nodes-executor)
  describes; the released librdkafka looks the coordinator up again and again instead. It numbers a
  command to a partition and queues it in one step, so a pause or a resume that meets the driver
  starting the partition takes effect before or after the start and undoes neither. The released
  librdkafka can drop the start as outdated, and then the partition stays assigned and unread,
  without an error, until its group assigns it again. It can drop the pause too, although the call
  succeeded. Its `aws-lc` feature compiles librdkafka with CMake against the libcrypto and libssl
  that `aws-lc-sys` builds with its `ssl` feature: the same `aws-lc-sys` `aws-lc-rs` links, so Kafka
  TLS, SASL SCRAM and OAUTHBEARER share the product's one AWS-LC. The fork's build reads the `links`
  metadata of the AWS-LC crate its backend selects under that crate's versioned key, so a new
  `aws-lc-sys` release changes only the version the fork requires. An upgrade of `aws-lc-rs` that
  moves to another `aws-lc-sys` moves the fork in the same change, because `just ratchet` refuses a
  product that links two; [Cryptography](cryptography.md) owns that rule and lists what librdkafka
  and the libcurl of its OAUTHBEARER token requests implement themselves.

  Nervix pins a commit of the fork's
  [`nervix-integration` branch](https://github.com/nervix-io/rust-rdkafka/tree/nervix-integration),
  which carries these changes and bundles librdkafka from the
  [branch of the same name](https://github.com/nervix-io/librdkafka/tree/nervix-integration) in
  Nervix's fork of librdkafka. A further change gets a branch and a pull request of its own in the
  fork it belongs to. Merge the branch into `nervix-integration` and leave the pull request open. To
  take an upstream release, merge it into librdkafka's `nervix-integration` first and then into
  `rust-rdkafka`'s, and drop each change the release already has. Move the commit in `Cargo.toml` and
  `Cargo.lock` together, and run the Kafka crate's tests and the Kafka scenarios on it.

- **Pulsar client.** The Pulsar ingestor and emitter build on Nervix's fork of `pulsar-rs`,
  `nervix-io/pulsar-rs`, because the released crate discards delivered redelivery counts and
  `CommandConnected`, and returns from an
  acknowledgement before the broker answers it. Its received-message envelope carries the optional
  `CommandMessage.redelivery_count` through the bounded consumer channel, including every member
  of a broker batch. The public `Message` constructor and getter preserve wire presence; message-id
  equality and hashing remain identity operations. The fork keeps each connection's announced
  `maxMessageSize`, refuses a message whose serialized metadata and payload exceed it before
  writing it, as the Java client does, and resolves a send the broker answers with `SendError` with
  that error's server code and reason. The broker itself only closes the connection on a frame
  larger than the maximum plus 10 KiB of framing, which would fail every other message in flight on
  it. For a consumer that enables ack receipts, as the ingestor does in an `ACK` mode, the fork sends
  each acknowledgement with a request id, acknowledges several messages of one topic in one
  command, and resolves the acknowledgement with the broker's `CommandAckResponse`, its server
  error, or the client's operation timeout. A negative acknowledgement returns whether the consumer
  sent its redelivery request, with the connection error that kept it from being sent, where the
  released crate only logs that error. A producer holds a registration or none. It takes one only
  together with the connection the broker took it on, where 6.9.0, which the fork builds on, moves
  the producer to its new connection before the broker answers, so that a broker which refuses the
  producer receives its messages and stores none. The fork reads the broker's
  `CommandCloseProducer`, which 6.9.0 drops: the close ends the producer's registration, and the
  messages that wait for a receipt resolve with it. `Producer::is_registered` says whether a producer
  has to register first, and `Producer::reconnect`, which the emitter's resume calls, registers it
  without a message. A send registers by itself, once, only a partition no broker holds a producer
  of, or a producer whose registration ended since the emitter looked. A connection attempt runs to
  its end although its caller was dropped, where 6.9.0 leaves every later operation on that broker
  waiting for it. A TLS connection takes a complete rustls client configuration from Nervix, because
  the released crate's rustls path presents no client certificate and reads neither of its insecure
  options, so the shared TLS provider owns trust and identity for this connector as it does for the
  others. A connection that failed for good returns its error, where the released crate replaces it
  with a fixed message, so a broker's `AuthenticationError` reaches the host, and the fork logs
  neither the `CONNECT` frame nor an authentication response, which carry the client's credential.
  The connector authenticates a token under the broker's `token` method. A certificate without a
  token authenticates under `tls`, the method that makes a broker read the TLS session, and carries
  no data. With both, the token names the role and the certificate satisfies a broker's
  `tlsRequireTrustedClientCertOnConnect`.
  The driver's retries are off in both directions: no connection retry and no operation retry, so
  a `ServiceNotReady`, a refused connection or a failed consumer reconnect reaches the host at once.
  The host owns the retry: a failed read or resume follows the ingestor's retry policy, a failed emitter
  open follows the emitter's, and a failed start, which an owned subscription's join or a client
  that cannot connect ends, is retried by the node's runtime reconciliation. An unreachable broker
  at start therefore keeps the domain from starting rather than becoming a transient status.
  The one retry left in the driver is a partitioned topic's: a consumer of one partition whose
  single reconnect fails ends, and the multi-topic consumer resubscribes it at its 30-second topic
  refresh while the other partitions keep flowing.
- **NATS.** `NATS SUBJECT` is an ingestor and an emitter of Core NATS, and `NATS STREAM` an
  ingestor and an emitter of JetStream, in one crate. The four share no connection. They share the
  builder of a client's connection options, which checks the client's rendered entries against its
  declared schema, parses `addr` with the driver's own parser, selects the one authentication the
  entries name (`token`, `nkey_seed` or a mounted `credentials_file`), requires TLS for a `tls://`
  address, hands the driver the client's CA and identity files, and keeps every header pair in wire
  order. Each plan carries configuration only. An ingestor's is its client's resolved entries with
  its subject and queue group, or with its stream and durable consumer. An emitter's is its client's
  resolved entries with its subject, or with its stream, its subject and the ACK window and
  `ACK TIMEOUT` of its mode, and the pacing of its `RETRY POLICY`. Each reaches its node's bounded
  executor, which reads a mounted credentials file and looks at TLS files the driver refused: an
  ingestor takes it when it opens and reads its credentials in every `resume` that connects, and an
  emitter reads them once, in `open`. None takes the node's resolver. The driver resolves each
  server name itself, as [Residual Resolution](./name-resolution.md#residual-resolution) records,
  and both ingestors' host policy declares the resolver unused.

  The two ingestors connect their clients one way, and the two emitters another. An ingestor's
  client reports the loss of its connection instead of reconnecting in the background: the driver
  cannot be told to make no attempt of its own, so it makes one, which only lets its connection task
  end. The instance ends its subscription or its pull once it has handed over every message the
  client received before the loss, so the host shows the loss as a transient error and resumes the
  instance on its [retry cadence](#retry-cadence). An emitter's client keeps its connection and
  reconnects in the background, for the `NATS SUBJECT` and the `NATS STREAM` emitter alike: it waits
  its emitter's `BACKOFF` before the first attempt after a lost connection and doubles the wait for
  each further attempt up to `MAX`. Every TLS connection the driver opens builds its TLS
  configuration again. It reads the CA and identity files the client names on Tokio's blocking pool,
  and when the client names no `tls_ca_file` it loads the platform's trust store with blocking file
  I/O on the asynchronous task that connects, where [Blocking work and the node's
  executor](#blocking-work-and-the-nodes-executor) gives such work to the node's bounded executor.
  That configuration is the driver's own rather than the node's outward TLS policy, a known gap that
  [Outward TLS Policy](./cryptography.md#outward-tls-policy) lists. An error the driver gives for
  those files, or for a trust store it cannot read whole, can repeat what they hold. The connector
  drops it and reports [what is wrong with them](./errors-and-diagnostics.md#tls-files), which it
  finds on the node's bounded executor, and the node's log leaves out the driver's own line about
  the attempt.

  Both ingestors implement `BrokerIngestorConnector`, and neither connects in `open`. The
  `NATS SUBJECT` ingestor reads nothing there either, so a client it cannot read fails its resumes,
  not its start. Its `resume` connects the client, joins the queue group on the subject and flushes
  the subscription to the connection, and is ready once that local flush completes; `suspend` and
  `close` drop the subscription with its client. A read takes one message at a time, and a cancelled
  read takes nothing. A login the server refuses fails the resume as a misconfiguration, and the
  server's notice that it refused the subscription ends a read as one once every message received
  before it was read; the instance subscribes again on its growing retry cadence. `acknowledge` and `reject` do nothing: the entity declares `NO ACK` alone,
  `none` as its position class and its acknowledgement confirmation, and `BUFFER` and `DROP` as its
  quiesce modes, because Core NATS keeps no backlog, position or acknowledgement for a subscriber,
  so a message published while an instance reconnects never reaches it. The `NATS STREAM` ingestor
  reads the client's `timeout_ms` in `open`, and a value it cannot read is a misconfiguration. Its
  `resume` connects the client, looks the stream and the durable consumer up through the JetStream
  API, never creating either, refuses a push consumer and one whose acknowledgement policy is not
  explicit, and subscribes the inbox its pull requests deliver to. That lookup is the entity's
  check, so the ingestor implements no `verify_entity`. A stream or a consumer that does not exist
  fails the resume as a missing external entity, with its name beneath, a lookup the server refuses
  as a refused one, and a consumer the ingestor cannot read as its own; the host shows each as the
  instance's misconfiguration and resumes it on the growing retry cadence. A lookup that learns
  nothing is the instance's transient error. The ingestor settles each delivery on its own, declares
  `broker_redelivered` as its position class and `answered` as its acknowledgement confirmation,
  and declares `SUSPEND`, `BUFFER` and `DROP`. A stream keeps what it holds for its consumer while
  an instance reconnects, as long as the stream's retention and limits allow. [Entity
  declarations](#entity-declarations) describes its pull requests, its settlement and the release
  that `suspend` and `close` make. Both ingestors' host policy declares that a unit runs on the node
  it is scheduled on and that an intake leaves with its ingest group.

  Both emitters implement `RecordEmitter`. `open` prepares the client's connection options and
  connects nothing: an entry it cannot read, a mounted credentials file included, is a configuration
  failure, and credential work the executor does not take an initialization failure. `resume`
  connects the client when the emitter has none, and a login the server refuses fails it as a
  misconfiguration. The default `suspend` keeps the client, so the background reconnection repairs
  a lost connection. The `NATS SUBJECT` emitter also reads
  `timeout_ms` in `open` and implements no `verify_entity`, since a subject is nothing an operator
  provisions. A write completes once the connection's local flush has drained the records it handed
  over, within `timeout_ms` when the client sets it, and `finish` flushes on their connection the
  records a cut-short write left with the client, as [Finishing an emitter](#finishing-an-emitter)
  describes. A failed or timed-out write reports precisely the records it handed to the client as
  lost in flight; the host applies the emitter's required `ON LOST IN FLIGHT` action, as
  [Transfers that break partway](#transfers-that-break-partway) describes. The client's refusal of
  a payload above the server's `max_payload` rejects its record
  as `destination_limit`, and a reply subject the publication rule refuses rejects its record. The
  server's notice that it refused a publish on the emitter's subject fails the next write as a
  misconfiguration, so its records wait, as [NATS server refusals](#nats-server-refusals)
  describes. The `NATS STREAM` emitter's `resume` also builds the JetStream context, whose requests and
  acknowledgements each wait at most `ACK TIMEOUT` and which keeps at most the ACK window's
  publishes in flight. Its `verify_entity` looks the stream up within `ACK TIMEOUT` after each
  connection, and again after a publish its setup prevented, never creating it. A stream the server
  does not have is a missing external entity, and a lookup the server refuses a refused one, which
  the host shows as the emitter's misconfiguration and retries on the growing cadence; a lookup that learns nothing
  leaves the stream unverified, which the host retries as transient. A write awaits each record's
  `PubAck` through the shared `ConfirmationWindow`, so `finish` answers that nothing is held. A
  JetStream answer that refuses a publish carries the server's `err_code` as `error.external_code`.
  A message above the server's `max_payload`, or above its stream's maximum message size (10054),
  is rejected for good as `destination_limit`. A publish no stream answers, or one another stream
  captures (10060), is a misconfiguration: the records stay pending, and the emitter looks its
  stream up again before it publishes more.

  The NATS vocabulary declares each entity's table of its server's answers, which the capability
  matrix shows as its `External outcomes`. A refused login (`Authorization Violation`) is a
  misconfiguration of all four entities, and so is the server's notice that it refused a publish or
  a subscription (`Permissions Violation for …`) of each entity that publishes or subscribes. A
  stream (10059) or consumer (10014) JetStream does not have is a misconfiguration of the
  `NATS STREAM` entities that look it up, and a publish no stream answers, or one another stream
  captures (10060), of the `NATS STREAM` emitter. A message above the server's `max_payload`, or
  above its stream's maximum (10054), is a record rejection. Every other failure of a connection, a
  lookup, a read, a settlement or a write is transient. What an entity cannot read when it opens is
  a misconfiguration too: an emitter's configuration and a `NATS STREAM` ingestor's `timeout_ms`.
- **Syslog stream listener.** Each accepted TCP or TLS connection has one task that owns its frame
  buffer and reads into it directly, at most the node's `syslog-read-chunk-bytes` per read and never
  beyond the connection's frame bound of `max_message_size` plus the eleven bytes of the longest octet count and its
  space. Framing moves a cursor through the buffer and copies each payload into the frame the
  intake queue carries; the bytes before the cursor are discarded once, when the next read needs
  room, so the bytes a read delivers are moved at most once however many frames they hold. The
  decoder finds a space or LF with `memchr` and remembers how far it has examined the frame at the
  cursor: an octet-counted frame keeps its parsed count until its payload is complete, and an
  unterminated non-transparent frame is searched for its LF only in the bytes a read added. An
  octet count, at most eleven bytes with its space, is read whole again when a read splits it. A
  frame split anywhere across reads yields the same payload and the same typed framing failure as
  one read holding the whole stream. [Syslog ingestion](./syslog.md#tcp) defines the framing rules.
  Each frame retains its peer address and transport. A successful TLS handshake supplies the
  verified leaf client certificate, when client authentication is configured; its subject is
  decoded once and shared by the connection's frames. UDP, TCP and TLS without a verified client
  identity project a null TLS peer. A subject decoding failure retains the typed X.509 cause and
  ends that connection before it hands over a frame. The generic metadata visit, lazy projection
  and quiesce retention carry the entire declared row.
  Once a connection decodes a frame, it completes the bounded intake-queue send even if SUSPEND
  engages while that send waits for a place; suspension stops its next read. An accept failure
  retires only the listening socket. The ingestor retains established connection tasks, their
  in-progress frames and its intake queue, reports the typed read failure through the host, and
  rebinds the socket on resume. A later bind failure keeps those tasks and queued frames while the
  host retries. Closing the ingestor ends the retained connection tasks and queue together.
  Plans, ingestors and stream listeners retain a configured accept capability. Ordinary builds keep
  zero-sized fault markers; the testing module owns the harness channel and selected bound address.
  The harness retains one named request carrying the bound address and its acknowledgement in a
  watch channel until the selected listener claims it
  and acknowledges it once. Cancelling an accept does not consume that request, and arming another
  fault before acknowledgement is a harness error. The one- and three-node Cucumber checks hold a connection open
  across that failure, observe the fault, and send through both the retained connection and a
  freshly accepted connection after rebind.
- **Syslog decoding, SQS bodies and OTEL identifiers.** The SYSLOG codec checks header fields and
  scans `STRUCTURED-DATA` through byte classes of `nervix-simd-kernels`: the first byte outside
  printable US-ASCII ends a header check, and two forward scans find the byte that ends each
  `SD-ID` and `PARAM-NAME` and the `"`, `\` or `]` in each `PARAM-VALUE`, classifying each 64-byte
  block at most once. The codec resolves its schema's fields against the fixed contract when it is
  compiled, so decoding appends each column by a typed field rather than by reading its name. The
  SQS emitter takes a record's body in one pass that validates UTF-8 with `simdutf8` and classifies
  characters against the XML 1.0 `Char` production over the same bytes while they are cached, and
  turns the admitted bytes into the request body without validating them again; invalid UTF-8
  outranks an excluded character, and either is a record rejection. Attribute values pass through
  the same character classifier. The OTEL emitter decodes trace and span identifiers with
  `faster-hex` after checking their exact length and refuses all-zero identifiers. The registered
  `otel-hex-ids` property compares all bytes and acceptance with an independent per-digit scalar
  decoder for trace, span and parent-span keys, including lowercase, uppercase, mixed case,
  arbitrary UTF-8 text and the exact key and reason of every refusal.
- **Iceberg table.** `ICEBERG TABLE` is an emitter; the crate has no ingestor. It implements
  `EmitterConnector` and `RowEmitter`, and the composition root asserts at compile time that its
  `KIND` is the vocabulary's table entity. Its plan carries configuration only: the storage backend
  its object-store client's kind selects, that client's resolved entries, the name and resolved
  entries of its `ICEBERG_REST` catalog client, the namespace, table and location the statement
  names, the Arrow schema of the mapped columns in `VALUES` order, each nullable exactly when its
  expression can produce a null, the optional `BATCH` limits, the `COMMIT EACH` duration and
  `MAX SIZE`, and the emitter's name, which begins the name of every data file it writes. The
  composition root makes that plan from the decided `IcebergTableEmitterPlan`. Before a client is
  committed, the crate's `validate_client_configuration` and `validate_catalog_configuration` run
  the object store's own property readers over its entries, with no table location, operator or
  connection. The emitter declares the six services it reaches. `open` takes its node's resolver,
  outward TLS policy, executor and staging directory. Its writes and commits reach the `metrics`
  and `status` services through the handle it keeps: a write records how `BATCH` divided a
  carrier, a commit records each data file it wrote, and a commit that waits for memory shows the
  wait as the emitter's transient status. A node without its resolver fails the start beneath
  `EmitterOpenError::Initialize`.

  `open` refuses a mapped column named twice and derives the staged schema, in which every UTC
  datetime is narrowed from nanoseconds to the microseconds an Iceberg `timestamptz` holds, at
  every depth. It creates the emitter's own staging directory inside the host's, checks that
  `LOCATION` is a URL of one of the storage backend's schemes that names a bucket, and for Azure a
  container and the storage service its scheme names, reads the object-store client's
  `timeout_ms`, pairs the two clients' properties through the vocabulary's
  `IcebergCatalogProperties`, builds each client's TLS configuration from its own files, and builds
  the factory of the object-store operator, whose HTTP client dials through the node's resolver,
  as [DNS for HTTP and Iceberg](#dns-for-http-and-iceberg) describes. It makes no lookup and no
  connection. A configuration it cannot use fails the start as
  `EmitterOpenError::InvalidConfiguration`, beneath which a TLS failure names its client, and the
  host does not open the emitter again; a staging directory it cannot create, or an object-store
  HTTP client it cannot build, fails it as `EmitterOpenError::Initialize`, which the host retries.
  The Iceberg emitter's operation context preserves the underlying filesystem or client error.
  Reading the TLS files and the host's trust store, and creating the staging directory, still run on
  the host's asynchronous task rather than on the
  [node's bounded executor](#blocking-work-and-the-nodes-executor).

  The first `resume` builds the REST catalog client and keeps it for subsequent requests.
  The host calls `verify_entity` before marking the emitter ready. The hook loads the declared
  table, requires its registered location to equal `LOCATION`, and plans how its commits write
  the mapped columns into the table. It checks the names, Iceberg types and nullability, including
  whether `VALUES` supplies every required column. If the table is absent, the hook checks its
  namespace so the diagnostic says which entity to provision. Permission failures, missing
  entities and incompatible locations or schemas are misconfigurations. An outage uses the
  ordinary backoff. The shared
  [verification contract](#verification-of-provisioned-entities) reports each outcome. The emitter
  keeps its catalog and retains staged work when a failed catalog write requires re-verifying the
  destination. It keeps the contract's defaults for `suspend` and `close`. Catalog failures retain
  their typed driver cause, and object-store failures identify the operation and keep the typed
  OpenDAL error across Iceberg's storage interface.

  The Iceberg declaration classifies the catalog's typed HTTP or OAuth refusal and the object
  store's permission, signing credential or configuration answer as misconfiguration. The
  OpenDAL drivers for S3, GCS and Azure Data Lake expose HTTP 401 and 403 as permission failures,
  with the response diagnostics still attached. A commit conflict, an unavailable store and every
  answer the declaration does not name use the transient class. The entity declares
  `ExternalAnswers::WholeOperation`: every answer judges a table check or a commit as a whole, so
  a commit failure applies to the staged work it covers and no answer rejects a record. Only an
  answer the declaration names carries an external code. A failure the drivers name only
  `Unexpected` carries none and is transient: a request that got no answer, one past its
  deadline, a server error whose status the drivers do not keep, or an answer they could not read.
  A storage configuration OpenDAL refuses before it sends a request carries none either, and is a
  misconfiguration. The emitter keeps the typed driver cause beneath its report and leaves the
  retry schedule to the host.

  The emitter stages its writes and commits them later through the staged-commit hooks of the
  shared `EmitterLifecycle`, which every emitter has with defaults that stage nothing. The host
  drives them as [Emitter boundary](#emitter-boundary) describes for any emitter that stages, with
  no path of its own for Iceberg, so another emitter that stages answers the same hooks.
  `retains_acknowledgements` answers `true`, so the host hands each carrier's acknowledgements to
  the emitter with its rows. A publish stages each carrier's selected rows in the staged types,
  appends them to the open staging file as blocking work, as
  [Blocking work and the node's executor](#blocking-work-and-the-nodes-executor) describes, and
  keeps the carrier's acknowledgements on its last staged batch, as the Iceberg paragraph of the
  emitter boundary describes. It answers the staged rows delivered: staging resolves no
  acknowledgement, and only a successful commit does.
  `staged_commit` is absent while nothing is staged, and otherwise names the `COMMIT EACH`
  duration, which the host measures from the staging, or `SizeReached` once the Arrow IPC bytes of
  the staged batches reach `MAX SIZE`. `staged_messages` counts the staged rows, so a
  drain waits for their commit, and `pending_acks` hands the host every acknowledgement the
  emitter retains, which the host keeps alive while a commit and its retries run. `commit`
  publishes everything staged and acknowledges what it published. `abandon_staged`, which the host
  calls once `GIVE UP AFTER` has passed since the first failed commit, removes every staged batch
  with the staging files that held them and hands their acknowledgements back; the data files the
  abandoned commit already wrote stay in object storage, referenced by no snapshot.
  `release_staged_as_done`, which a drop calls, acknowledges what the emitter retained and forgets
  the staged rows, whose files go with the staging directory when the emitter ends. `finish`
  answers that nothing is held, because a stop commits the staged rows before it finishes the
  emitter. An emitter that ends with acknowledgements still retained, as after a teardown, rejects
  them.

  A commit covers the batches staged when it begins and seals the staging file writes append to,
  so rows staged while it runs or waits for its retry start a file of their own and follow in a
  commit of their own instead of being acknowledged unwritten. It reads the covered batches back
  in groups of consecutive staged batches sized to Data and the Emitting Extra. An individual
  batch larger than that ceiling is reported before any of its bytes are read. It admits each
  group before it reads it, as
  [Blocking work and the node's executor](#blocking-work-and-the-nodes-executor) describes, and
  returns the charge once the group's rows are in data files. Before it writes a group it reloads
  the table, refuses a table whose properties declare `encryption.key-id`, whatever its format
  version, because the emitter writes its data files and manifests unencrypted and such a table
  receives neither, and plans again against the table's current schema. It lays
  each staged batch out as the table's columns, in the table's order, because the Parquet writer
  pairs a batch's columns with a data file's by position: a mapped column lands in the column of
  its name, and an optional column `VALUES` leaves out is written as null. Without `BATCH` each
  group's rows go into data files of their own, rolling over at 512 MiB; with `BATCH` each staged
  segment is one data file. The commit then reloads the table again and appends the data files of
  every group in one fast-append snapshot, in a single attempt: the catalog library's own commit
  retries are turned off. The snapshot's summary carries the commit's own identity,
  `nervix.emitter.append-id`. Before it appends, and after a catalog answer that fails, the commit
  looks for that identity in the table's history, so a retry never appends the same staged rows
  twice. A failed commit keeps its staged rows, their acknowledgements, its catalog client and the
  data files it finished writing, so the host's retry on the emitter's backoff writes only the
  groups it had not. A commit that publishes reports the rows and staged bytes it published and
  their latest domain time, with what an earlier attempt published before it failed or before the
  host ended it, and removes each staging file once no staged batch holds it. Before it waits for
  the first removal, it acknowledges the rows it published, forgets them as staged and keeps their
  report, because the host can end the commit at that wait, as a drop or a stop deadline does. A
  drop that ends it there finds none of those rows staged, so it neither releases nor counts them as
  undelivered, and after a stop deadline the next commit reports them. That removal goes through
  Tokio's file system, on the runtime's blocking pool outside the executor, and the staging
  directory, with any staging file still in it, is removed by whichever thread drops the emitter.

  The entity declares `MODE ACK` with its `RETRY POLICY` as its only mode, a single instance,
  because one writer stages the rows and commits each snapshot of the table, an optional `BATCH`
  with no protocol maximum and no batch transformation, `VALUES` as its body, no headers,
  envelope, `PROPERTIES` or events, an external code, which is the catalog's HTTP status, an OAuth
  error code of the catalog's token endpoint or the name the catalog library, the object store or
  its request signer gives a failure, with the outcome it declares for each, one buffer, the rows
  staged on disk until a commit, which `COMMIT EACH ... MAX SIZE` bounds and which holds back what
  fills it, and three waits: catalog requests, which nothing bounds, and the object store's
  metadata operations and its reads, writes, lists, copies and deletes, which the storage client's
  `timeout_ms` bounds, 60 and 10 seconds when it is omitted. [Iceberg emission](./emitters.md#iceberg)
  defines the public behavior and the external commit and duplicate limits.
- **RabbitMQ.** `RABBITMQ QUEUE` is an ingestor and an emitter, and `RABBITMQ EXCHANGE` an emitter,
  in one crate. The three share no connection. They share the owner that opens every connection of a
  client, which [DNS for RabbitMQ](#dns-for-rabbitmq) describes, and the owner that reads the
  broker's answers. Each plan carries configuration only: the ingestor's is its client's resolved
  entries, its queue, the consumer tag its instances register under, each with its own index added,
  and the consumer its delivery mode decided: an automatic one, or an acknowledged one with its
  prefetch window. An emitter's is its client's resolved entries, its queue or its exchange, and its
  publishing mode. Each declares the one service it reaches, its node's resolver: an ingestor takes
  it in every `resume` that connects, and an emitter once, in `open`. Each reads its client's TLS
  files on the asynchronous task that opens or resumes it, not through the node's executor that
  [Blocking work and the node's executor](#blocking-work-and-the-nodes-executor) asks for and that
  none of them declares.

  Every close the broker sends is read once, by the crate's answer owner, against the
  [outcomes](#failure-and-observation) the RabbitMQ vocabulary declares for the entity. It checks the
  numeric reply code first, then looks for a declared fragment in the reply text. All three entities
  treat `403` and `404` as misconfigurations. The emitters declare `311` and `312` as record rejections
  for returned messages. For a `406` channel close, the emitter recognizes the declared
  `PRECONDITION_FAILED - message size` text and reads the reported limit before attributing the
  rejection to a message. Other closes, including a size reply that identifies no message, leave
  unanswered work pending on the ordinary retry schedule. The answer stays the typed cause of the
  failure it ends, on every step and operation, a read, an acknowledgement and a requeue included.
  A failure no broker answered keeps Lapin's error, typed, instead, and the emitter's own write
  failures are typed too, as [Errors And Diagnostics](./errors-and-diagnostics.md) lists them. The
  crate names its connector by `ConnectorKind`'s keyword and each entity by its kind's phrase, held
  once in the crate as the vocabulary's kind, so no report spells either another way.

  The ingestor implements `BrokerIngestorConnector`. `open` reads nothing and connects nothing, so a
  client it cannot read fails its resumes, not its start. `resume` reads the client, opens the
  instance's one connection and its one channel, sets the prefetch window of an acknowledged mode
  and starts the consumer, all within `connect_timeout_ms`, and is ready once the broker started the
  consumer. The consumer is also how the instance looks its queue up, so the ingestor has no
  separate check, as [Verification of provisioned entities](#verification-of-provisioned-entities)
  describes. `suspend` and `close` drop the channel and the connection, and the broker requeues
  every delivery they still held unacknowledged. A failed read drops the consumer the same way, and
  the host resumes the same instance on its [retry cadence](#retry-cadence). `acknowledge` and
  `reject` settle each position on its own, with one `basic.ack` or one `basic.nack` that requeues
  it, on the channel its delivery arrived on, and return once the settlement is written; under
  `NO ACK` they do nothing. The connector declares individual settlement, and the entity
  `broker_redelivered` as its position class and `written` as its acknowledgement confirmation,
  because AMQP answers neither settlement. Its host policy declares that a unit runs on the node it
  is scheduled on, that an intake leaves with its ingest group and that the node's resolver is
  required. `SUSPEND` is its one quiesce mode, so a paused ingestor reads nothing further.

  Both emitters implement `RecordEmitter` over one shared publisher, which writes a queue emitter's
  messages to the default exchange under the queue's name and an exchange emitter's to its exchange
  under each record's evaluated routing key, and refuses a key longer than an AMQP short string as a
  rejection of its record. `open` takes the resolver, reads the client with its TLS files once and
  connects nothing: an address, a file or a deadline key it cannot read is a configuration failure,
  and a node without its resolver an initialization failure. `resume` opens the connection and its
  channel, selects publisher confirms under `ACK` and publishes nothing. `verify_entity` then looks
  the queue or exchange up with a passive declaration, on the channel the emitter is about to
  publish through, and the connection stays in its opening state until the broker has answered it.
  `EntityVerificationError::Missing` names a queue or an exchange the broker does not have, and
  `Refused` one its user may not look up. `suspend` lets the connection and its channel go, so a
  retry shares no pending return or confirm with the write it repeats, and the next `resume` opens
  new ones that are verified again. `finish` answers that nothing is held, because a publish returns
  only once the broker answered for, or took, every record it settles. A publish the broker answers
  with 404 names its exchange beneath the misconfigured write, whose records stay unresolved for the
  host's retry.

  A record whose envelope carries `MANDATORY` is published mandatory, and a message the broker
  returns unrouted rejects its record in either mode. Under `ACK`, the driver can attach a return to
  another message's confirm. The shared `ConfirmationWindow` retains at most `MAX` messages and
  collects their answers as a group. The RabbitMQ publisher attributes all returns before refilling
  the window. It indexes borrowed routing keys and bodies, then compares the actual AMQP properties
  through the message owner; payloads are not cloned for attribution. Each return rejects the first
  matching mandatory message in publication order, including when identical messages cannot be
  distinguished. A positive mandatory answer in an interrupted window stays unresolved if another
  answer can still carry its return; known rejections and safe nonmandatory answers are retained
  before retry. Every message keeps its own handover deadline. Under `NO ACK` the emitter drains
  the returns available at the end of the write, including on a lost or timed-out round trip.
  It attributes them by the same transport contents to matching mandatory messages in written
  order. An unmatched return fails the write. Size-refusal recovery waits for a determinate
  mandatory outcome before continuing on a replacement channel. The host retries an undecidable
  prefix.

  The publisher converts each retained record envelope into its complete AMQP basic properties
  before sending that message: persistence, whole-second timestamp, the declared string properties
  and U8 priority, plus the independent header table. A nonrepresentable timestamp or string longer
  than 255 bytes is a typed per-record refusal before transport. Timestamp zero is present, not
  absent. Every retransmission on a replacement channel and every mandatory-return comparison uses
  those same prepared properties. Host retries rebuild them from the original retained envelope,
  whose expressions are never evaluated again.

  The emitter ends a `NO ACK` write with one round trip on its channel. Once the broker takes
  the preceding messages, its answer delivers the write. The connection records each publish
  start at the AMQP stream boundary. If the channel is lost or the answer misses `timeout_ms`,
  the publisher reports the written records that have no definite outcome through
  `PerRecordOutcome::fail_in_flight`. This includes a publish whose first frame began before the
  driver failed. The host applies the required `ON LOST IN FLIGHT` action and retries records
  the writer had yet to reach. A missed deadline keeps the key and configured bound as its typed
  cause. Omitting `timeout_ms` makes the round trip wait for an answer or the connection to end.
  A broker that closes the channel names its reason, and Lapin hands it only to
  what was waiting on the channel at that moment, so the emitter reads the reason from its
  connection's events, once for every channel it loses. The size refusal leaves the connection open,
  and the emitter opens its next channel on it; a message the broker had not confirmed ahead of the
  refused one may be in its queue, so the attempt then fails for the host's retry. A close with 403
  or 404 is a misconfiguration and any other loss an infrastructure failure; after either the host
  resumes the emitter and verifies its destination again. Lapin logs every message the broker
  returns at `warn` with the whole message, its body and properties included, so the node drops that
  event beneath every trace filter ([The Node's Log](./errors-and-diagnostics.md#the-nodes-log)),
  and what the log carries about a return is the emitter's own report of it, which names the
  broker's reply code and text and never the record. [RabbitMQ emission](./emitters.md#rabbitmq)
  defines the public behavior.
- **Client ingestor.** Each client ingestor a node executes has one endpoint task that outlives
  a single execution of the ingestor. It owns the attached producers, the batches each queued,
  their round-robin admission into the execution's one acknowledgement window, and every batch's
  outcome. The execution's admission worker validates a batch as one canonical Arrow IPC stream of
  the input schema, checking bounded IPC message and buffer declarations before Arrow decoding.
  It then tracks a new ACK root with the ingestor's drain accounting, counts the batch among the
  ingestor's admitted work until its rows are handed to the routes, reads the quiesce state, and
  only then dispatches the batch through the ingestor's filter and routes, so a quiesce either
  counts the batch or refuses it with nothing dispatched. The batch's outcome is its ACK
  root's resolution under the declared ACK timeout, which counts time without acknowledgement
  progress. An alteration that keeps the endpoint contract finds the same producers attached once
  the new execution is installed; a changed contract, a new domain generation, removal,
  relocation, and shutdown end them with the reason that applies.
  Before a model alteration closes a shared downstream relay gate, an intake-only hold suspends
  the affected ingestors across the cluster and force-flushes their buffered routes. Their
  admitted ACK roots drain through the open relay and emitter. The full entity hold takes over
  suspension before the intake hold is released; a failed drain retains the committed execution
  and the admitted batches' original outcome ownership.
  [Ingestors](./ingestors.md#client-ingestors) defines the public behavior.
- **Pooled emitters.** The connector owns the driver's pool and borrowed connection, and says how
  the pool opens by implementing `PooledClient`. The host owns the one instance of the node's named
  client, the lease each local emitter holds on it and the runtime wait while no connection is
  available, and hands the lease to the emitter through its handle, as the
  [pooled-client service](#the-pooled-client-service) describes.
  [Database client pools](./database-client-pools.md) defines the bounds.
- **MongoDB collection.** `MONGODB COLLECTION` is an emitter; the crate has no ingestor. It
  implements `EmitterConnector` and `RowEmitter`, and the composition root asserts at compile time
  that its `KIND` is the vocabulary's collection entity. Its plan carries configuration only: its
  client's resolved entries in their order, the collection, its conflict action and its `BATCH`
  limits. The composition root converts the statement's conflict action to the connector's own,
  and leases the node's shared client of the emitter's `MONGODB` client before the emitter opens,
  as the [pooled-client service](#the-pooled-client-service) describes. The emitter declares the
  three services its code reaches: the lease on that client, which it takes in `open`, the host's
  measures of each write it prepares and of each write it halves, and the node's executor, which
  the shared client opens through and looks at refused TLS files on. It declares neither the
  resolver nor the outward TLS policy: the MongoDB driver resolves the hosts it connects to itself,
  as [Residual Resolution](./name-resolution.md#residual-resolution) lists, and builds its own TLS
  configuration, one of the driver-owned gaps of the [outward TLS
  policy](./cryptography.md#outward-tls-policy).

  The crate's `MongoDbClient` is the pooled client of a `MONGODB` client. Its `open` reads the
  client's entries with the check the server runs before the client is committed, the crate's
  network-free `validate_client_configuration`. The check admits an `addr` of explicit seeds only,
  never one that needs a lookup, refuses `minPoolSize` and `maxPoolSize`, which `POOL SIZE` owns,
  resolves the one database the client writes into, and merges the client's CA and identity files
  into the driver's TLS options without reading them. `open` then writes the private combined
  identity file a certificate and its key become, builds the driver's client with `POOL SIZE` as
  the bounds of each server's pool, and asks the deployment for one `ping`. Writing the identity
  file and the driver's constructor, which reads and parses the TLS files, are ordinary blocking
  calls through the node's executor, each charged before it runs. Entries the check refuses, and
  TLS files the driver's constructor cannot use, fail the open as
  `EmitterOpenError::InvalidConfiguration`, which the host does not try again. Beneath it, a refusal
  of the identity file's content names the client's certificate or key file and [its
  damage](./errors-and-diagnostics.md#tls-files), never the driver's error. A failure to write
  the identity file, to run on the executor or to have the `ping` answered fails it beneath
  `EmitterOpenError::Initialize`, which the host retries on the emitter's `RETRY POLICY`. A
  ping that reaches an authentication or authorization refusal instead fails beneath
  `EmitterOpenError::DestinationMisconfigured`. The client keeps the identity file for as long
  as any handle of it lives.

  The emitter's `open` takes the lease from its handle, and an emitter whose host leased it no
  client fails beneath `EmitterOpenError::Initialize`, naming the lease. It reads the client's
  entries once more for the database and checks the collection's complete namespace in it,
  refusing either as `InvalidConfiguration`. It makes no lookup and no connection. The emitter
  keeps its lease for as long as it lives and holds no connection of its own: the driver checks one
  out of the shared client's pools for each command, and opens and replaces connections itself. It
  therefore keeps the contract's defaults for `resume`, `suspend`, `close` and `needs_resume`.
  The emitter uses the default `verify_entity`, which sends no collection lookup. MongoDB can
  create a missing collection on the first insert or upsert, so checking for it would prevent a
  write the server accepts. A write answered with command code 26 still names the missing
  collection as a misconfiguration and keeps unresolved rows for retry without a lookup.
  `finish` answers that it holds nothing, because each publish awaits the driver's write result.

  A write maps each carrier's columns to BSON once and goes directly to MongoDB. It encodes each
  row's document in `VALUES` order and rejects alone a row with
  a value BSON cannot hold or a document above MongoDB's 16 MiB document limit, while field names
  no BSON document can hold fail the whole write beneath `EmitterWriteError::Misconfigured`. It
  divides the documents into unordered inserts, or under `ON CONFLICT` into unordered bulk writes
  of upserts, under the emitter's `BATCH` limits, and measures each as the BSON it carries: an
  insert's documents with the `_id` the driver adds, an upsert's filter and update documents. A row
  whose own measure exceeds `MAX SIZE` is rejected alone, and each prepared write and each halving
  is recorded with the host. While the driver's checkout for a write is pending, the
  emitter publishes its wait through the lease, as the pooled-client service describes. MongoDB
  answers for every document of an unordered write, even one that failed: a document it applied
  is delivered, one it refused with code 121, 10334 or 11000 is rejected, and every other one stays
  unresolved, whether or not the write's write concern failed. Command codes 13, 18 and 26
  fail the request as misconfigured. A write-concern, topology or network failure stays transient.
  The report retains the typed transport cause and the external code where the server gave one.
  A failed request stops the rest of the publish. The driver may send a command again as the
  entity's driver limits declare, and the host's retry policy sends what a write left unresolved.

  The entity declares `MODE ACK` as its only mode, that it may run as several instances, a required
  `BATCH` with no protocol maximum, no headers, a `VALUES` body of BSON values, the `COLLECTION`
  locator with its name rule and the optional `ON CONFLICT` choices, MongoDB's decimal error codes
  with their declared outcomes, one buffer, the pool's connections, bounded by
  `POOL SIZE MAX`, and three waits: a connection's name resolution, TCP and TLS, which the driver's
  `connectTimeoutMS` ends, server selection, which its `serverSelectionTimeoutMS` ends, and the
  handshake, a pool wait and a write, which have no overall command deadline. MongoDB can create
  a missing collection when it accepts the first insert or upsert, including after a drop.
  [MongoDB emission](./emitters.md#mongodb) defines the public behavior.
- **Redis Pub/Sub.** `REDIS PUBSUB` is an ingestor and an emitter in one crate. They share the owner
  that opens every connection of a client, which [DNS for Redis](#dns-for-redis) describes, and no
  connection. Each plan carries configuration only: the ingestor's is its client's resolved entries
  and its channel or pattern, and the emitter's is its channel. Each side declares the services it
  reaches: the ingestor its node's executor and outward TLS policy, taken in `open`, and the
  resolver, taken in each `resume`; the emitter the lease of its client's pool and its event
  counter, and for that pool the resolver, the executor and the outward TLS policy its
  `PooledClientHost` hands over.

  The Redis reply classifier reads the [outcomes](#failure-and-observation) declared by the entity
  that called it. The ingestor reads its subscription declaration. The emitter and its command
  pool read the publish declaration. Both declarations classify `NOAUTH`, `WRONGPASS` and `NOPERM`
  as misconfigurations, together with the two `ERR` texts for a password sent to a server that has
  none. The emitter also declares the two `ERR` texts that reject a published record because of its
  size. Text fragments apply only to replies with the prefix `ERR`. Other replies are transient.
  Both sides send their own login and database selection through the shared setup code and read the
  reply Redis gave.

  A command connection's setup is one sending: the login, the database selection, the client library's
  name, exactly as the driver would send it, and a `PING`. A connection Redis refuses there fails to
  open, and `bb8` pauses before it opens another. `bb8` makes no pause when the check of a connection
  it already holds fails, so that check alone must not decide whether Redis accepts the client. `bb8`
  also hands a waiting checkout no failure of a connection it opens or tests. The pool's connection
  manager therefore keeps what Redis last refused: a connection that opens clears it, and any other
  failure replaces it. A checkout that runs out of its deadline reports it when the pool has no
  connection established.

  The ingestor implements `BrokerIngestorConnector`. `open` reads the client: its address, its
  deadlines, its `max_message_size` and, for a secure address, the files and trust its connections
  use, which it reads on the node's bounded executor. It makes no lookup and no connection. A client
  it cannot read fails the ingestor's start, and a later resume reads no file. `resume` opens the
  instance's one dedicated connection and returns ready once Redis confirmed the subscription; a
  connection that is lost afterwards fails the read, and the host resumes the same instance on its
  [retry cadence](#retry-cadence). The instance hands over one message at a time. Acknowledging or
  rejecting a message does nothing, because Redis keeps none for a subscriber: the entity declares
  `none` as its position class and as its acknowledgement confirmation. Its host policy declares
  that a unit runs on the node it is scheduled on, that an intake leaves with its ingest group and
  that the node's resolver is required. Its quiesce modes, `BUFFER` and `DROP`, keep the host reading
  while the ingestor is paused.

  The emitter implements `RecordEmitter` and opens no connection of its own. `RedisCommandPool`
  implements `PooledClient`: the host opens the pool once for the named client on the node and leases
  it before the emitter opens. The emitter's `open` takes that lease and the counter of its declared
  event from its handle and performs no I/O. Opening the pool establishes its `POOL SIZE MIN`
  connections; one that cannot be established fails the emitter's initialization, and the host opens
  the pool again on the emitter's `RETRY POLICY`, from `BACKOFF` up to `MAX` where Redis refused the
  login, the database or the `PING`. The open's failure carries Redis's prefix as the external code.
  Each record borrows one command connection for its `PUBLISH` through `PooledClientLease::checkout` and
  returns it with Redis's answer. The emitter therefore holds no connection between publishes, its
  `suspend` and `resume` have none to end or acquire, and its `finish` has nothing to send. A
  connection that broke fails the `PING` of a later checkout, and the pool replaces it. That test
  makes every checkout wait for Redis, so each `PUBLISH` follows one published wait, however short.

  The manual sections of [Redis ingestion](./ingestors.md#redis-pubsub) and
  [emission](./emitters.md#redis-pubsub) define the public behavior, and
  [Database client pools](./database-client-pools.md) the bounds.
- **Prometheus query.** `PROMETHEUS QUERY` is the ingestor entity of the Prometheus crate. It implements
  `IngestorConnector` and `PacedIngestorConnector`. Its plan carries configuration only: the API
  root its client's `addr` names, the statement's query and `MAX BODY SIZE`, and the client's other
  resolved entries. The composition root makes that plan with
  `PrometheusQueryIngestorPlan::from_rendered_config`, which reads `addr` once, through the
  vocabulary's `PrometheusApiRoot`, the owner of the rule the registry and the pre-commit check hold
  the same client to. Entries that break the rule fail the ingestor's start, with the broken rule as
  the typed cause, and no poll parses an address again. `open` moves the root, the query and
  the bound out of the unit's plan into its instance. The ingestor declares the two services it
  reaches, its node's resolver and outward TLS policy. It takes both as it opens, and a poll takes
  nothing from the handle it is given.

  Opening builds the one HTTP client the instance sends through, with the shared `HttpClientConfig`
  that [HTTP client transport](#http-client-transport) describes. It reads the host's trust store
  and the client's TLS files, and a file it cannot use fails the start. It makes no lookup and no
  connection. The instance keeps that HTTP client, whose own pool holds the connections, for as long
  as it lives. It therefore has none to acquire, end or repair, and keeps the contract's defaults
  for `resume`, `suspend`, `close`, `needs_resume` and `verify_entity`: it is ready before the API
  has answered anything, an API it cannot reach shows as failed polls, and a failed poll leaves it
  ready for the next.

  A poll sends one instant query, evaluated at the instant the host scheduled the poll for, and
  reads the answer within the client's `timeout_ms` and the statement's `MAX BODY SIZE`. Each float
  sample becomes one message: the object the vocabulary declares as `PrometheusSample`, no headers,
  and the query and evaluation instant as metadata, one copy of which all messages of the poll
  share. A sample whose value or instant that object cannot hold goes to
  `IngestorPoll::undecodable`, and the samples beside it are delivered. Any other failure ends the
  whole poll. What a refusal means is the entity's [declaration](#failure-and-observation), which the
  connector reads by the answer's HTTP status, or else by the `errorType` of the API's own words: a
  `401`, a `403` and a `bad_data` end the poll beneath `IngestorError::Misconfigured`, and the failure
  of such an answer in the API's words names the query. Every other failure ends it beneath
  `IngestorError::Read`, which is transient, with the [back-off hint](#back-off-hints) a `429` or
  `503` states. The connector sends no failed query again. The host drops a poll that a stop or a
  quiesce change meets, and nothing of its answer enters the graph. Reading the TLS files and
  decoding an answer still run on the host's asynchronous task rather than on the
  [node's bounded executor](#blocking-work-and-the-nodes-executor).

  The entity declares that the node a unit is scheduled on runs it, that the host polls it on the
  domain cadence its `EVERY` names, for the first time one period after that cadence binds, that a
  poll's samples enter the graph in batches of at most 1024, and that the node's resolver is
  required. It declares the outcomes of `401`, `403` and the API's `errorType` values. `NO ACK` is its
  only mode, and its position class and acknowledgement confirmation are `none`. Of its two quiesce
  modes, `BUFFER` keeps the host polling while the ingestor is paused and `SUSPEND` does not.
  [Prometheus ingestion](./ingestors.md#prometheus) defines the public behavior.
- **Prometheus exposition.** `PROMETHEUS EXPOSITION` is the emitter entity of the Prometheus crate.
  It implements `EmitterConnector` and `RowEmitter`, publishes onto a domain `PROMETHEUS ENDPOINT`
  with no `MODE` clause (`publishing_modes: &[]`, because writes complete synchronously in
  process), no client, no codec, no reopen policy (`EmitterReopenPolicy::None`, explicitly carried
  by the start plan with no hidden retry default), and single-instance execution
  (`EmitterInstancingCapability::Single`). Its plan (`PrometheusEmitterPlan::Exposition`) carries
  the endpoint name, validated metric name, optional non-empty `HELP`, `COUNTER`, `GAUGE`, or
  `HISTOGRAM` (with validated strictly increasing finite `BUCKETS`) kind, `MAX SERIES` bound, and
  lowered `VALUES` (unquoted lower-case `value` declared in `ConnectorDeclarations`) plus optional
  `LABELS` projections (refusing `__`-prefixed names, `domain`, `emitter`, and Prometheus-reserved
  `le` on histograms). At open it takes the endpoint's lock-free `PrometheusExpositionRegistry`
  (`ArcSwap`-backed) through `EmitterHost::exposition_registry` (`host_service(listener)`), reports
  its live active series count against `MAX SERIES` lock-free through
  `EmitterHost::record_exposition_series` (`host_service(metrics)`, surfaced in `DESCRIBE EMITTER`
  as `exposition_series: <active>/<max_series>`), and registers one per-emitter
  `ExpositionCollector` backed by a drop guard so `close`, drop, `ALTER`, or reopen clears its
  snapshot and removes its descriptor metadata cleanly without leaving a stale family or hitting
  `AlreadyReg` while sibling emitters keep serving. The emitter task owns an ordinary `HashMap` of
  single-series `IntCounter`/`Counter`, `Gauge`, and `Histogram` handles carrying `domain`,
  `emitter`, and the series' user labels as const labels — never `prometheus::MetricVec`, whose
  internal `RwLock<HashMap>` would introduce a hot-path lock. `publish` updates handles in source
  order and republishes `StdArc<Vec<SeriesHandle>>` through `nervix_primitives::publication::ArcSwap`
  only when a new series is added; scrapes gather `MetricFamily` values from
  `PrometheusExpositionRegistry` and encode them with `prometheus::TextEncoder` (never hand-written
  exposition text). Invalid rows (negative counter increment, null or non-finite value, null label)
  and `MAX SERIES` overflow are rejected per row without failing infrastructure; `finish` answers
  `NothingHeld`. Declared bounds: one bounded series table capped by `MAX SERIES`
  (`RejectNewSeries`, `MAX SERIES × (buckets + 3)` samples for histograms), no network waits, and
  no driver limits. [Prometheus exposition](./emitters.md#prometheus) defines the public behavior.
- **Sentry event.** `SENTRY EVENT` is an emitter; the crate has no ingestor. It implements
  `EmitterConnector` and `RecordEmitter`, and the composition root asserts at compile time that its
  `KIND` is the vocabulary's event entity. Its plan carries configuration only: the project its
  client's `dsn` names, the platform an event takes when its codec writes none, and the client's
  other resolved entries in their order. The composition root makes that plan with
  `SentryEventEmitterConfig::from_rendered_config`, which reads the `dsn` once with Sentry's own
  parser, the parser the pre-commit check holds the same client to through the crate's
  `validate_client_configuration`. Entries without a `dsn` that names a project fail the emitter's
  start as `EmitterOpenError::InvalidConfiguration`, with the parser's cause beneath it and never
  the DSN's value. The emitter declares the two services it reaches, its node's resolver and
  outward TLS policy, and takes both in `open`. A node without its resolver fails the start beneath
  `EmitterOpenError::Initialize`, which the host retries.

  `open` builds the one HTTP client the emitter sends through, with the shared `HttpClientConfig`
  that [HTTP client transport](#http-client-transport) describes, and derives the envelope endpoint
  and the `X-Sentry-Auth` header from the `dsn`. It reads the host's trust store and the client's
  TLS files, and a file it cannot use fails the start as `InvalidConfiguration`. It makes no lookup
  and no connection. The emitter keeps that HTTP client, whose own pool holds the connections, for
  as long as it lives. It therefore has nothing to acquire, end or repair, and keeps the contract's
  defaults for `resume`, `suspend`, `close`, `needs_resume` and `verify_entity`: it is ready before
  Sentry has answered anything, a Sentry it cannot reach shows as failed writes, a failed write
  leaves it ready for the next, and a refused key or a missing project shows only in Sentry's
  answer to an envelope. `finish` answers that it holds nothing, because each envelope is answered
  before its publish returns.

  `prepare_payload` turns each new payload into its envelope once, before the host retains it, as
  the Sentry writer paragraph under [Emitter boundary](#emitter-boundary) describes. A write sends
  the envelopes it is given one at a time and in order, each within the client's `timeout_ms`, and
  reads each answer's status and headers, never its body. A `2xx` delivers the event, and a status
  the entity declares as a record rejection rejects it, after which the write goes on. Any other
  answer, and a request that got no answer, ends the write and leaves that event and every later one
  unanswered: beneath `EmitterWriteError::Misconfigured` for a status the entity declares as a
  misconfiguration, and beneath `EmitterWriteError::Publish` otherwise, with the
  [back-off hint](#back-off-hints) a transient answer states. The connector sends no envelope
  again; the host's retry policy sends what a write left unanswered, byte for byte. Reading the TLS
  files and the trust store still runs on the host's asynchronous task rather than on the
  [node's bounded executor](#blocking-work-and-the-nodes-executor).

  The entity declares `MODE ACK` as its only mode, that it may run as several instances, an
  optional `BATCH` that requires the codec's batch transformation because an envelope carries one
  event, no headers, the optional `PLATFORM` with its `other` default, the outcome of each status
  it names, no buffer between its transport and the host, one wait, for a request, which the
  required `timeout_ms` bounds, and the 1,000,000-byte event limit.
  [Sentry emission](./emitters.md#sentry) defines the public behavior.
- **Elasticsearch index and data stream.** Both emitters accept a host-projected Arrow batch.
  The client declaration owns the verified origin, connection deadline, whole-request deadline
  and file roles. The composition root supplies the named client's request places, DNS and TLS
  policy. Client validation reads the mounted credential and trust anchor offline. The connector
  sends the credential only in the authorization header. It resolves the target and checks mapping
  and effective settings using read-only requests, with one place per exchange. No lookup creates
  an index or writes a probe document.
  The connector sizes the two JSON lines per document directly from the projected Arrow columns.
  The shared row request divider enforces the declared limits before the connector acquires Emitting
  Extra for the request. The connector admits the position buffers and the whole projected reply
  through Data Completion Extra before opening the request. The reply asks for settlement fields
  and error types. A synchronized prefix records documents offered to the HTTP client. The reply parser checks ordered items
  against that request, keeping a trustworthy prefix across connection failures or invalid replies.
  The host owns retry, the disposition of unanswered documents, and acknowledgement release.
  The connector reports shard shortfall as a declared event on an otherwise successful create.
  `ELASTICSEARCH DATA STREAM` requires a non-null timestamp in its projection. It verifies the
  standard stream and its current write index, then submits creates to the logical stream with
  `require_data_stream`. If a bulk item names an unverified index, the connector fetches one
  bounded stream metadata reply and checks membership. That check can extend the prefix that
  settles without withdrawing a result it already verified. The connector checks the effective
  field mappings before continuing with a changed write index. The connector reserves room for
  this metadata together with the bulk reply through Data Completion Extra.
  For a `date` field, the encoder checks the nanosecond remainder after division by one million
  and accepts only zero. For `date_nanos`, it accepts every nonnegative Nervix `DATETIME`. The
  Elasticsearch timestamp proof checks every possible signed remainder and every signed 64-bit
  nanosecond count at these decisions. The timestamp property exercises the division and verifies
  the encoded instant through the production document writer.
  [Elasticsearch emission](./emitters.md#elasticsearch) describes the public behavior.
- **Snowflake table.** `SNOWFLAKE TABLE` accepts host-projected Arrow batches as a
  [row write emitter](#row-write-emitters). The client declaration owns the verified HTTPS origin,
  the database, schema, warehouse and role, the two deadlines, the interval between status reads and
  the file roles. The composition root supplies the named client's request places, DNS and TLS
  policy. Client validation reads the mounted access token and trust root offline, and no refusal
  shows what a file holds. `open` reads both files once, so a replaced token reaches the emitter only
  with a new resource version. The connector sends the token only in the authorization header and
  only to the declared origin.

  One statement runner serves table lookups and inserts. It submits every statement as an
  asynchronous one, asks for its outcome at the declared interval, reads every part of its result,
  and cancels one that outlasts `timeout_ms`. Snowflake would hold the answer to a synchronous
  submission back for up to 45 seconds, and until then nobody could cancel the statement, because
  the answer is what names it. Only the statement's own status shows how a cancelled one ended. An
  answer the SQL API does not document settles nothing, but the statement it names is asked about
  next. All of this happens under one request place. The emitter waits for the place first and for
  memory second, and neither wait counts against a deadline. The memory for a request and for its
  answers is Emitting memory. Rows that wait for this emitter can fill Data and the Data Completion
  Extra, so an answer that needed room there could wait for itself.

  A check of the table first asks with `SHOW PARAMETERS` whether the user's statements commit
  themselves, and stops there if they do not. It then reads the facts of the table and its columns
  from `INFORMATION_SCHEMA`, and the whole column types with `DESCRIBE TABLE`. It creates and changes
  nothing. The checked definition becomes the plan of every insert until an answer shows that the
  table may have changed. Each insert compares the facts again in its own statement, so a table
  altered after the check takes no row. A value that does not fit the remembered definition is
  refused only after the definition was read again.

  Statements are built as syntax trees and printed by the SQL library. Every row value, and every
  name the guard compares, is a bound value and never part of the text. Such a tree takes several
  times the memory of its text for a moment, which the division counts, so a write also stays
  within the memory the node has for one request.
  [Snowflake emission](./emitters.md#snowflake) describes the public behavior.

- **ClickHouse table.** `CLICKHOUSE TABLE` is an emitter; the crate has no ingestor. It implements
  `EmitterConnector` and `RowEmitter`, and the composition root asserts at compile time that its
  `KIND` is the vocabulary's table entity. Its plan carries configuration only: its client's
  resolved entries in their order, its table and its `BATCH` limits, which
  `ClickHouseTableEmitterPlan::connector_config` takes from the decided plan. Before a client is
  committed, the pre-commit check holds its rendered entries to the vocabulary's
  `validate_clickhouse_client_config`, which checks the declared keys, among them `tls_ca_file` for
  an `https` address, and adds that an `http` address names no TLS file; the check also opens each
  file the client names. The emitter declares the three services it reaches: its node's resolver and
  outward TLS policy, which it takes in `open`, and the `metrics` recorders, through which each
  write reports the inserts it prepares and the candidates it halves. A node without its resolver
  fails the start beneath `EmitterOpenError::Initialize`, which the host retries, before anything
  the client's entries say is read.

  `open` reads the client's entries once, with their declared defaults, into the one ClickHouse
  client the emitter inserts through: its address, user, password and database, the request
  timeout of every insert from the required `timeout_ms`, the HTTP connector over the node's
  resolver with `tcp_keepalive_ms`, and the Hyper pool with `pool_idle_timeout_ms`, as
  [DNS for ClickHouse and SQS](#dns-for-clickhouse-and-sqs) describes. Where the client names TLS
  files, the shared `RustlsClientConfigProvider` builds its TLS from them and from the host's trust
  store. An entry it cannot use fails the start as `EmitterOpenError::InvalidConfiguration`, with
  the entry's typed refusal beneath it: `ClientConfigError` for a required key it leaves out,
  `ClientConfigSchemaError` for a value its declaration refuses, and `TlsClientConfigError` for a
  TLS file it cannot read or parse, with the file's own `ClientConfigError` beneath. That refusal's
  description, or the contract's [description of the file](./errors-and-diagnostics.md#tls-files),
  is how the start describes its failure to the host. Either names the key or the file and never
  what a file holds. It
  makes no lookup and no connection. The emitter keeps that client, whose Hyper pool holds the
  connections, for as long as it lives. It therefore has no transport to acquire, end or repair,
  and keeps the contract's defaults for `resume`, `suspend` and `close`. It verifies its table
  with `DESCRIBE TABLE`. The lookup goes through the same client and uses the same request-place
  and `timeout_ms` policy as the insert. It retains the types of the mapped columns. The emitter
  reports a missing table or database by its declared name. A refused lookup is a misconfiguration
  when its declared exception says so, and other failures leave the table undecided. The emitter
  refreshes its cached description when an insert reports a missing table, column or mismatched
  header. [Verification of provisioned entities](#verification-of-provisioned-entities) describes
  the host's handling of these outcomes. A connection loss alone leaves the cached description
  usable. `finish` reports that the connector holds nothing, because each insert is answered
  before its publish returns.

  A write encodes its rows once and divides them by the rule for a row emitter's run, measuring
  every candidate insert at the exact size it would send. Each insert names the mapped columns in
  SQL and includes their names and types at the front of the body. ClickHouse checks the header and
  refuses a missing column with `NO_SUCH_COLUMN_IN_TABLE`. The driver quotes the table parts and
  columns and compresses the insert body with LZ4.
  `timeout_ms` bounds its send and its answer. The inserts go one at a time and in order. A row
  whose own insert exceeds `MAX SIZE` is rejected without reaching ClickHouse. An insert ClickHouse
  stores delivers its rows. An insert refused for a row rejects that row when it carried no other,
  and is sent again one row at a time when it carried more: each row stored alone is delivered, and
  each row refused alone is rejected, with ClickHouse's exception name as its
  `error.external_code`, or as over the destination's limit, with no code, where the HTTP interface
  refused the body as too large. Which answer refuses a row, and which refuses the setup, is the
  exception table the entity declares in the vocabulary as `CLICKHOUSE_EXCEPTION_NAMES`, matched as
  declared text: of the declared exceptions an answer names, the one it names last decides, since
  ClickHouse names its exception after a message that can quote the refused row. An answer the table
  declares a misconfiguration ends the write beneath `EmitterWriteError::Misconfigured`, with
  `MissingExternalEntity` for its table beneath where the table or its database does not exist; any
  other answer, and an insert that got no answer, ends it beneath `EmitterWriteError::Publish`,
  which is transient. Either leaves that insert's rows and every later one unanswered for the host's
  retry policy, with a declared exception attached as the external code, and a failed lookup as the
  typed `DnsLookupError` beneath it. No report keeps ClickHouse's text, which can quote a row.
  Every diagnostic, failure and rejection names the connector `CLICKHOUSE` and the emitter
  `CLICKHOUSE TABLE` as their declarations display them, such as `CLICKHOUSE rejected record with
  VIOLATED_CONSTRAINT`. A row over `MAX SIZE` is rejected naming the body it measured by the entity
  and the format the body is written in, `CLICKHOUSE TABLE RowBinaryWithNamesAndTypes body`, and a
  value its column cannot hold exactly is rejected naming its column beneath the lowercase
  `clickhouse` namespace of the host's mapped-value diagnostics, such as `clickhouse.sample`.

  Reading the TLS files and the trust store still runs on the host's asynchronous task rather than
  on the [node's bounded executor](#blocking-work-and-the-nodes-executor).

  The entity declares `MODE ACK` as its only mode, that it may run as several instances, a required
  `BATCH` with no protocol maximum, no headers, a `VALUES` body written as `RowBinaryWithNamesAndTypes`, a
  case-preserving `TABLE` of one or two parts, no options, envelope clauses or `PROPERTIES` keys, no
  connector events, no buffer between its transport and the host, and three waits: for room to run
  a request when the client sets `MAX REQUESTS`, unbounded, and for an insert with its connection,
  TLS, upload and answer and for the `DESCRIBE TABLE` verification with its connection, TLS and
  answer, which the required `timeout_ms` bounds each; and the exception table
  `CLICKHOUSE_EXCEPTION_NAMES` as its external outcomes.
  [ClickHouse emission](./emitters.md#clickhouse) defines the public behavior.
- **Listening entities.** A configured server-side listening port is bound on every live Nervix
  node, independent of leadership and placement. This includes Syslog and server endpoint
  listeners. The host owns their lifecycle across joins, restarts, elections, and shutdown;
  their transport implementations remain in their owning integration or server edge.
- **Syslog listener and collector.** `SYSLOG LISTENER` declares `IngestorExecution::EveryNode`
  and a read loop that flushes with its ingest group. The host runs one listener on each live
  voter with the graph installed, including cordoned voters. It waits for room at intake and
  manages the ingestor's quiesce buffer. The connector asks `IngestorHost::listener_bind_addr` for
  its node's address at `open` and binds or rebinds there during `resume` when it needs a socket.
  The client supplies a literal address. At `open`, `SYSLOG COLLECTOR` takes its resolver and TLS
  policy from `EmitterHost`, checks its client configuration and loads TLS material. Its `resume`
  resolves the destination and creates the UDP, TCP or TLS sender when one is needed.
  The host drives both lifecycles through the shared contract. See [Syslog](syslog.md#ingestor)
  for the listener and [Syslog emission](syslog.md#emitter) for the collector.
- **Named Syslog and WebSocket clients.** Outbound Syslog UDP, TCP and TLS senders and WebSocket
  `ws` and `wss` ingestors resolve through the node's asynchronous resolver for each new connection
  attempt. The node resolver owns DNS cache and TTL policy; the connectors keep their framing,
  upgrade, TLS, signaling and retry behavior. DNS and ordered address attempts share a physical
  connection budget: the client's `connect_timeout_ms`, 30 seconds by default. Syslog UDP binds a socket in each attempted address's IP family and sends to
  the first address whose socket setup succeeds. TCP and TLS senders and WebSocket clients try
  successive answers within that budget.
  TLS verifies the configured name, and a WebSocket upgrade retains its original URL authority,
  path and query. The ingestor host cancels a pending resume when shutdown or quiesce changes its
  lifecycle state. DNS and connection failures remain infrastructure outcomes for the host to retry,
  except that a WebSocket client's [declared outcomes](#failure-and-observation) make some of its
  server's answers misconfigurations; a resolved address alone never completes a Syslog record or an
  input acknowledgement.
- **WebSocket client ingestor.** The WebSocket connector crate supplies the outbound
  `WEBSOCKETS CONNECTION` ingestor through `IngestorConnector` and `BrokerIngestorConnector`. It has
  no emitter or listening endpoint. Its plan carries resolved client configuration and validated
  literal upgrade headers; it takes the node resolver, the outward TLS policy and the compiled
  signaling protocol of an ingestor that names one from its host handle. The
  client's declared key schema is its one key validator: the endpoint, positive
  connection/ping/idle durations, positive handoff/message/frame limits with their declared
  defaults, and TLS file keys restricted to secure endpoints with paired client identity files.
  The vocabulary's typed WebSockets configuration converts schema-valid entries once and adds
  only what the schema cannot state: an endpoint without a fragment or user information, which
  the upgrade would never send, each count within its range, and three ping intervals within the
  schedulable bound when they derive the idle deadline. Registry creation and ingestor construction
  after template rendering both validate it. The omitted connection
  timeout is thirty seconds; omitted ping cadence means only answering peer pings. `open` prepares local transport and TLS
  state without resolving a name or connecting. For a `wss` endpoint it takes the rustls
  configuration that the shared `RustlsClientConfigProvider` builds from the client's entries: the
  bundled WebPKI roots and the platform's native roots with the client's `tls_ca_file` added, and
  the identity of its `tls_cert_file` and `tls_key_file`. A file it cannot parse therefore fails
  `open`, and with it the ingestor's start. A `tls_ca_file` with no certificate section fails
  nothing there and adds no root, so the connector's offline check reads the file before a client
  or a rebinding commits, with the provider's PEM parser, and refuses it as
  `OfflineClientConfigError::NoCertificate`; a section it cannot parse stays the `open` refusal.
  That check belongs to this connector rather than to the shared provider: the provider runs as a
  connection opens, for every connector that adds to the default roots, and each of them takes the
  same refusal with its own manual and scenarios. `resume` resolves and connects, completes any
  signaling handshake, and only then reports readiness. Accepted data from a successful
  handshake stays in one bounded `HandshakeFrames` handoff for polling before new socket frames.
  Its capacity is `handshake_buffer_capacity` (default 16 messages), with each message bounded by
  `max_message_size` (default 64 MiB) and each transport frame by `max_frame_size` (default 16 MiB).
  The full handoff backpressures signaling, retaining at most one further accepted frame while
  waiting for room within the protocol's `TIMEOUT`. The negotiating future owns this queue, so a
  failed or cancelled handshake discards its handoff before another connection starts. Only
  successful signaling publishes it for ingestor reads. The channel is created only for signaling and released after handoff
  drains; ordinary socket reads then inspect task-owned absence. Text and binary payload-carrying
  variants retain their kind through signaling and become bytes for the host to decode. Each
  connection captures its printable ASCII upgrade response headers once; queued and delivered messages
  share that immutable snapshot, so suspension, reconnection and quiesce replay preserve the
  correct headers. The host builds the typed `frame_type` STRING column and supplies header
  reads from that snapshot. Request headers use the validated vocabulary collection; protocol
  fields and repeated names cannot override the generated upgrade. The one protocol field the
  collection accepts is a `sec-websocket-protocol` offer of unique subprotocol tokens, written as
  the tokens joined by commas: the transport compares the peer's selection with each
  comma-separated element exactly, so whitespace would become part of a token. The transport
  fails an upgrade whose answer contradicts the request. `resume` turns that refusal into a typed
  connection failure, keeps the transport's refusal attached, and tries no further address,
  because the endpoint, not an address, refused the offer. Neither that failure nor a refusal of
  a malformed offer prints a subprotocol, since an offer can carry a credential. Every other failed
  connection, TLS handshake or upgrade, an answer other than `101` and an opening response beyond
  the transport's fixed header-count and head-size limits included, gives way to the next resolved
  address within the same budget; the declaration states those limits as driver limits.

  The `opening` module keeps why each address attempt failed as a typed `AttemptFailure` that names
  the address: an HTTP status other than `101`, a failure of TLS, a transport failure or the attempt's
  share of the deadline. The `outcomes` module reads the answer of a refused upgrade, a failed TLS
  session and a peer's Close against the outcomes the entity declares: `401`, `403`, a failure of
  TLS and the close code `1008` are misconfigurations, `1011`, `1012` and `1013` are transient, and an
  answer the entity declares nothing for is transient. rustls's failure inside the driver's I/O error is
  a failure of TLS, whether the handshake reports it or the first read of a server that refuses the
  client's identity, and an I/O error without one is the network's. Where no address opens the
  connection, an attempt whose answer is a misconfiguration decides the failure over the others;
  otherwise an opening that ran out of `connect_timeout_ms` keeps its deadline, and any other the last
  attempt, with the remaining attempts attached. A resume it ends is
  `IngestorError::Misconfigured` or `IngestorError::Resume`. A peer's Close during signaling or after
  readiness ends that resume or read beneath the declared outcome of its code, with the code and
  reason as the typed cause. A message a signaling protocol's `FAIL JAQ` guard rejects is what the
  protocol declares, no answer of the transport, and stays a resume failure. Client pings begin after
  signaling at the configured cadence, with the close handshake's existing one-second budget
  declared once in the vocabulary and shared by both transport operations, and continue alongside
  data reads. Protocol control frames remain transport concerns.
  `idle_timeout_ms` bounds silence; omission derives three configured ping intervals, or thirty
  seconds without configured pings. Received data and control frames refresh the absolute activity
  deadline; regular local pings and read cancellation do not. An explicit idle value overrides
  derivation. At expiry, two ping intervals without an inbound frame or successfully written client
  ping establish a missed client interval. The connection writes one catch-up ping and allows one
  existing idle-bound response window from its successful write. This window survives cancelled
  reads and is never renewed by further pings or another local delay; an inbound frame restores
  ordinary activity tracking. The ping write keeps its fixed one-second bound. The same rule
  applies to an explicit idle value; without client pings the physical activity deadline is retained
  across handoff and cancellation. On-schedule pings keep the ordinary silent-peer bound.
  The connection that owns the deadline ends itself once the peer is judged silent: it polls one
  going-away Close (status `1001`, RFC 6455 section 7.1.7) outside the cooperative budget, writing it only if the
  transport takes it at once, and is then released. The verdict waits for neither the write nor a
  reply, so it adds no network wait and never delays the host's reconnect; a write the transport
  refuses is recovered and reported at `debug`.
  Incoming frame or message overflow fails the read and ends the connection, as `fail_read` declares.
  The outgoing direction is declared too. The transport collects outgoing frames until it holds
  more than `write_buffer_size` bytes (default 128 KiB). Its cap, `max_write_buffer_size`, is that
  buffer plus one frame of the largest message the client sends: `max_message_size` or the 125
  bytes of a control frame (RFC 6455 section 5.5), whichever is larger, plus 14 bytes, the header of
  a masked frame with a 64-bit length (sections 5.2 and 5.3). The transport writes its buffer out
  whenever it holds more than the write buffer, so while the peer reads, every frame within that
  size fits. When the peer stops reading, the transport still buffers the automatic pong to each
  ping it reads. At the cap, a pong waits as the one pending reply instead; section 5.5.3 lets an
  endpoint answer only the latest ping. The client's own frames first flush what the transport
  holds, within the budget that bounds them, so a buffer the pongs filled holds them back instead
  of refusing them. Those frames are its ping, its Close on suspend and close, and the Close a
  failure offers. The offered Close keeps its single poll, so a transport that cannot take what it
  already holds takes no Close either. A `SEND JAQ` output is checked against `max_message_size`
  before it is written. Only the client's signaling session carries that bound, and the endpoint's
  carries none. A larger output fails the handshake with `SendTooLarge`, which names the program,
  the output's size and the bound.
  Every failed read keeps the transport's typed cause beneath the host's read failure, and the
  connection classifies that cause before it is released. A frame the client refuses earns the
  peer the Close RFC 6455 section 7.1.7 asks for, offered exactly like the idle verdict's:
  `1009` (message too big) for a frame or message beyond `max_frame_size` or `max_message_size`,
  `1007` (invalid frame payload data) for message text or a Close reason that is not UTF-8, and
  `1002` (protocol error) for any other framing violation. A transport that broke, already ended
  or is already closing can carry no frame and is released without one.
  The connection is established from the moment its upgrade completes, so a signaling handshake
  that fails ends it the same way before `resume` returns the failure, its typed causes unchanged.
  `resume` classifies the engine's typed failure and offers the Close exactly like the idle
  verdict's. A read that fails while signaling takes the read's own status: `1009`, `1007`,
  `1002`, or a release. A frame a `FAIL JAQ` guard rejects earns `1008` (policy violation), and
  the protocol's `TIMEOUT` earns `1001` (going away), the idle verdict's status, since the peer
  left the handshake unfinished and the client leaves for another connection. A failure of the
  client's own handshake programs earns `1011` (internal error): a `SEND JAQ` program that does
  not produce exactly one value, an output the wire format cannot encode, an output larger than
  `max_message_size`, or a `CAPTURE` program that fails or produces no object. RFC 6455 erratum 3227 extends `1011` from servers to clients. A handshake
  whose own write failed or whose TCP ended can carry no frame and is released without one. A
  failed handshake still drops its attempt's handoff, so frames it accepted never reach a read.
  A peer's Close during signaling is a distinct typed failure carrying its status and reason, or
  the explicit absence of a status. Before returning that resume failure, the connection flushes
  what the transport holds and then its queued reply within the existing one-second control-frame
  budget, preserving
  the peer's exact Close rather than sending a new failure status. Cancellation drops that exact
  transport. An ended stream queues no reply.
  The host reconnects on its policy. Suspension closes the connection while retaining successful
  handshake payloads, which drain before another connection opens; close clears the queue.
  Transport failure requires another resume of the retained ingestor.
  The entity's [host policy](#ingestor-host-policy) declares that each intake flushes its ingest
  group, and its quiesce modes that what it reads while paused passes through the quiesce control.
  The start plan carries the signaling protocol its client names as the decision layer planned it,
  and the composition path hands the connector what that plan compiled to. While its loop waits for
  the host, such as while a frame waits for a data-path permit or its row for a relay whose readers
  are behind, the ingestor's hold hook keeps reading so it answers the peer's pings, parking the
  first data frame it reads for its next read.
  The ingestor's position carries no external acknowledgement, and its acknowledge and reject operations are
  no-ops; reconnection supplies no durable replay guarantee. The host owns graph intake, routing,
  quiesce, admission and retry cadence. Server endpoint listeners use the server's request-scoped
  ingestor and share only the signaling engine with this outbound connector.
- **WebSocket signaling.** The WebSocket crate owns the compiled signaling engine shared by
  client ingestors and server endpoint sessions. Its ordered send and wait clauses, acceptance
  policy, per-connection state and handshake timeout govern when frames become payload; the
  caller supplies the accepted-data emitter, and the host still owns intake and routing. A failed
  handshake returns its typed failure and leaves the connection to the caller, which decides how
  that connection ends: the outbound connection offers the Close its classification names, and an
  endpoint session keeps its own contract.
  The compiler takes a typed `SignalingPlan` and nothing else: the protocol's name, its wire format,
  its steps in order with their programs, matchers, captures and guards, the matchers that end any
  step, when received data becomes payload, and the time the whole handshake may take. The wire
  variant of a protobuf format holds the send and wait message descriptors, so a plan cannot lack
  them. Domain activation plans every declared protocol and reads its `TIMEOUT` there, and resolves
  an endpoint's VHOST and signaling reference; the runtime loads the protobuf resource version a
  protocol pins, converts the planned protocol to the connector's plan and compiles it. Sharing the
  engine with endpoint sessions transfers no planning, resource resolution or routing into the
  connector. The compiled artifact retains the wire format, compiled jaq programs and time limit;
  each connection owns its handshake state. The compiler never chooses a graph route or an
  endpoint listener. A number keeps its value between a frame and the programs that read and
  write it: a protobuf `double` to its bits.
  A domain's execution compiles each planned protocol once, when it is built, and every endpoint and
  ingestor of the domain shares it. Declaring a protocol by itself changes nothing a running domain
  executes. A revision that the execution takes in place keeps each protocol it compiled from the
  same plan, drops the others, and compiles one that only an endpoint declared since names. That
  revision is committed, so an endpoint whose protocol a node cannot compile is reported there and
  not published. The execution may still lack the protocol an ingestor's client names by now. An
  ingestor's start therefore takes the shared protocol only when it was compiled from exactly the
  plan the start carries, and compiles that plan otherwise.
  A registered property plans generated declarations in every wire format and requires their
  conversion to the connector's plan to preserve the complete handshake.
  Registered conversion properties exercise complete messages with explicit scalar presence:
  double and float bits, full-width integers, booleans, strings, ordered repeated fields and
  absent defaults. The generated JSON omits empty repeated fields, which protobuf does not
  distinguish from absent ones. A separate malformed-frame property refuses invalid field tags,
  truncated fixed-width and length-delimited fields, oversized varints and incomplete packed
  float elements through the production decoder.
- **Server endpoint intake.** `HTTP ENDPOINT` and `WEBSOCKETS ENDPOINT` ingestors share one
  server-owned intake; each head names the protocol its endpoint serves, and the registry refuses an
  endpoint of another `TYPE` before activation. The endpoint ingestor binds one prepared intake
  lifetime to its seat on each of its configured routes before reporting readiness. Domain
  definitions and seats share one immutable publication. An installed revision publishes the
  definitions of every domain in one step. A hostname that the revision gives to another domain
  keeps the definitions and seats of its previous owner until the next owner's ingestors are bound,
  and then changes whole, as [Hostnames That Pass Between
  Domains](./execution-plans.md#hostnames-that-pass-between-domains) describes. A lifetime bound for
  the next owner is on no route of the hostname before that, and one of the previous owner is on none
  after it. HTTP resolves the publication once per request; a WebSocket retains its route, the seats
  on it and its signaling protocol for the connection, including data accepted during signaling. The
  lifetimes of one ingestor take its seat in turn, so a connection goes on with the next one. A
  lifetime that stops leaves a stand-in in its seat until the ingestor's next one starts. The
  stand-in admits only into the ingestor's quiesce, which outlives both: a request on the route, a
  connection's next frame, or whatever still holds the ended intake follows `ON QUIESCE`, during a
  pause and outside one, and the next lifetime delivers what the quiesce kept. The seat ends with the
  ingestor, when a statement drops it or replaces it with another entity, when its node no longer
  runs it, or when its domain stops, so a retained route cannot attach to a replacement ingestor. A
  request already holding an intake may finish. Configured routes without a live intake reject with
  HTTP 503, and an established WebSocket closes with 1013 on its next payload that no ingestor takes
  and no acknowledgement reports, during signaling too. Where other ingestors of the endpoint are
  left, they alone decide what the client is told. An ingestor whose next lifetime replies to frames
  otherwise, or whose route changed its signaling protocol, takes another seat, and the connections
  of the first close the same way, as do those that lose their last ingestor in `MODE ACK`.
  Each host and path belongs to the one domain whose VHOST serves the hostname, and reaches only
  that domain's ingestors. Domain teardown removes only that domain's routes and ends its bound
  lifetimes. The host continues to own quiesce, buffering, decoding, routing, flush cadence, and
  error reporting.
  Both entities execute on every live node, independently of leadership and placement. The host
  captures HTTP method, path, raw query, TCP peer and routed host, or WebSocket data-frame kind,
  upgrade path and TCP peer. Requested metadata columns are projected from this retained context,
  including during signaling and after buffered replay. Header reads retain the request's
  lowercase names and repeated values in their per-name order; WebSocket reads use upgrade headers.
  The [endpoint manual](ingestors.md#http-endpoint-and-websockets-endpoint) owns the public fields
  and exact value contracts.
  `MODE ACK MAX <n> ACK TIMEOUT <duration>` gives each node's intake an explicit 1–65,535-response
  window. Immediate permit admission holds one response through the payload's existing ACK root;
  codec or local route refusal yields HTTP 400, successful graph completion 200, and downstream
  NACK, timeout, full capacity or intake ending 503 with the declared `RETRY AFTER`. ACK requires a
  quiesce that rejects or that buffers and responds after resume. Intake stop observes the quiesce
  owner's publication; exact ingestor ending cancels the lifetime before vacating its seat. A
  resumable quiesce preserves admitted work.
  The host projects only the existing client outcome class and cause into the public object;
  diagnostics retain their ordinary error owner. WebSocket ACK requires an explicit signaling
  protocol whose outbound encoder can represent every fixed outcome. Its optional data-emitter reply
  also sends the frame during `ACCEPT DATA`. The request policy is a typed decision plan; it is
  separate from broker positions, broker commits and the ingestor loop's acknowledgement cadence.
  Shared YAML encoding uses JSON-compatible flow syntax with quoted strings, preserving their
  complete contents through signaling and codec round trips.
  The ingestor remains request-scoped. HTTP body reads and the driver's frame limits retain their
  separate bounds. The absolute physical ACK deadline starts at payload admission and is not
  extended by keepalive. `MODE NO ACK` confirms HTTP admission with 202 and sends no per-frame
  graph acknowledgement on WebSockets. Only that mode accepts `BUFFER MAX SIZE <bytes>`, with no
  overflow clause: capacity refuses new input instead of discarding accepted bodies.

## Failure and observation

A connector keeps the typed cause of a failed external answer and classifies it once into one of
three outcomes. For example, a Sentry or OTLP/HTTP service's `403 Forbidden` refusal means the
operator needs to fix access. Both entities declare it a misconfiguration, which leaves the
emitter's unresolved work pending. An `HTTP REQUEST` entity declares no outcome of its own: the
statement's `ON RESPONSE` arms give every answer, a `403` included, the outcome they name.

- A record rejection identifies the record that cannot be accepted. The host resolves that
  record through its error arms and keeps the outcomes of the other records independent.
- A transient failure leaves the affected work pending and uses the ordinary retry schedule.
  It can carry a [back-off hint](#back-off-hints).
- A misconfiguration means the external setup prevents the operation, for example because the
  service refused the credentials or a required external entity is missing. The host retains
  the affected work, shows the cause on the `misconfigured:` line of `DESCRIBE`, and records the
  outcome in connector metrics and events. Retries start at the configured `BACKOFF` and grow to
  `MAX` on further failures. They can succeed after the operator repairs the setup. An emitter's
  `GIVE UP AFTER` still applies. Ingestors with no declared retry policy use the node's
  [reconnect settings](#retry-cadence).

An entity declares the outcomes of its outside system's answers as `ExternalOutcomeDeclaration`
rows: an emitter in its external-code declaration, beside the code space `error.external_code`
reads, and an ingestor as its `EXTERNAL_OUTCOMES`. An emitter whose outside system answers with no
code an error route could read, such as Core NATS, declares its outcomes as its own
`EXTERNAL_OUTCOMES` instead and keeps no external code; the declaration checks at compile time that
an emitter declares its outcomes in one place. `EmitterEntityKind::external_outcomes` and
`IngestorEntityKind::external_outcomes` read them wherever they are declared. A row maps a numeric
status, a named code such as a SQLSTATE or a Prometheus `errorType`, a class of named codes that
every code beginning with it belongs to, such as SQLSTATE class `23`, which a code the entity
declares on its own row precedes, the name an entity gives a failure that carries no code, such as
a WebSocket client's `TLS failure`, or identified text where a driver provides only text, as AMQP
does for a message above RabbitMQ's `max_message_size`. A row may also name a code together with
identified text, matched in any letter case, where one code covers refusals that only the answer's
text tells apart, as SQS's `InvalidParameterValue` names a message's body, attributes or group; a
row naming the code alone, or its class, covers every answer of that code whatever its text. The
capability matrix projects these mappings as `External outcomes`. The connector classifies the answer where it still has the
transport type. Runtime scheduling, inspection and metrics consume that typed classification.

An entity whose transport carries no answer at all declares `ExternalAnswers::None` as its
`EXTERNAL_ANSWERS`, and the capability matrix states that in the same `External outcomes` row.
Such an entity has nothing to classify, so it declares no outcome and no external code, which its
declaration checks when it compiles. Every failed send or receive is transient, no record is
rejected by its peer, and its connector verifies no entity. `ZEROMQ PULL`, `ZEROMQ PUSH`,
`SYSLOG LISTENER` and `SYSLOG COLLECTOR` declare it. A ZeroMQ peer never answers a frame.
A Syslog peer never answers a record over UDP, TCP or TLS. The socket address identifies a
transport endpoint.

An entity whose outside system answers, but whose every answer judges a whole operation, never a
single record, declares `ExternalAnswers::WholeOperation`. Its declared outcomes classify the answers
they name, none of them a record rejection, which its declaration checks when it compiles, and
every answer they do not name is transient. The capability matrix states it in the same `External
outcomes` row, after the declared outcomes. `ICEBERG TABLE` declares it: the catalog answers a table
check or a commit, and the object store a file operation of a commit, so each answer applies to
every row the operation covers. Every other entity keeps the default, `ExternalAnswers::Classified`.

### Typed local rejections

A connector can tell that a record cannot be published while it prepares or measures the record.
It returns the affected record through the contract's `RejectedEmitterMember` helpers.

| Fault found while preparing the record | Helper | Class | Operation |
| --- | --- | --- | --- |
| The record exceeds the emitter's `MAX SIZE`. | `oversize` | `limit` | `encode` |
| The record exceeds the destination's size or part-count limit. | `over_destination_limit` | `destination_limit` | `publish` |
| The connector cannot represent a value in the outgoing record. | `unrepresentable` | `validation` | `publish` |
| A mapped value fails validation. | `invalid` | `validation` | `values` |

A refusal discovered before sending carries no `error.external_code`. The connector keeps its typed
cause until it becomes the structured message error. The reporting boundary renders its reason once.
The emitter's error arms receive that record's rejection, and the host keeps the outcomes of other
records independent. The public classes and operations are defined in
[Errors And Diagnostics](./errors-and-diagnostics.md#the-message-error-record).

### NATS server refusals

A NATS server refuses a client's login with `-ERR 'Authorization Violation'` before the client is
connected, which the driver reports as a typed connection failure. A logged-in client's publish or
subscription on a subject its user may not use gets no answer of its own: the server drops the
message, or ignores the subscription, and sends a separate `-ERR` notice naming the subject, which
the driver hands to its event callback on a task of its own and gives no code. The NATS outcomes
therefore declare the refused login by the protocol's name and each notice by the text it begins
with, `Permissions Violation for Publish to` or `Permissions Violation for Subscription to`, as
misconfigurations of each entity that publishes or subscribes that way.

Each NATS entity's client leaves every notice the entity declares a misconfiguration in a watch the
entity owns (`NatsRefusals` and `NatsRefusalWatch` in the connector's `answer` module). The entity's
next step that waits on its server, or checks before it sends, ends on it: a `NATS SUBJECT`
ingestor's read, which then lets its subscription go; a `NATS STREAM` ingestor's consumer lookup,
pull or settlement; a `NATS STREAM` emitter's stream lookup, as refused access, and each record's
`PubAck`, which the refusal answers before `ACK TIMEOUT`. A `NATS SUBJECT` emitter checks before
each core write and once its flush completed. A core publish has no answer to wait for, so the
records of a write flushed before its refusal arrived count as delivered, as every flushed core
write's do, and the next write is the first the emitter holds. A misconfigured `NATS STREAM` emitter
looks its stream up again before it publishes more.

### Verification of provisioned entities

Nervix never creates an external entity explicitly: it sends no create command, administrative
call or declaration that creates a queue, topic, stream, subscription, exchange, table or other
database object, collection, catalog, namespace or bucket. Some drivers and servers create an
entity implicitly as part of their own semantics: a Kafka or Pulsar broker can create a topic a
producer opens, and MongoDB creates a collection on the first insert into it. That creation is the
driver's or server's decision under its own configuration, and no connector switches it off with a
setting it forces. A connector lookup sends no explicit create request, but the external system
may still create an entity in response under its own policy, as a Kafka broker can when a producer
asks for topic metadata. A lookup never refuses an entity the external system would create as part
of its semantics, unless the statement itself declares the entity provisioned, as a Pulsar
`SUBSCRIPTION … PROVISIONED` does: its connector then checks the entity without creating it, and a
missing one is a misconfiguration. An entity the external system does not create is provisioned by
test setup, deployment policy or operator action, and the lookups this section describes check it.

A connected client can still be missing the exact queue, topic or table it was configured to use.
The ingestor and emitter hosts call the connector's `verify_entity` hook after a ready `resume`
and before marking the instance ready. A connector that has a separate check uses a lookup through
its retained transport and existing deadline, without an explicit creation call. Each readiness
attempt records one connector outcome.

When the external system confirms that an entity is missing, the typed cause names its kind and
its configured name. When it refuses the lookup itself, such as for a user without permission, the
typed cause names the entity the same way and says that access to it was refused. A check that
finds the entity but cannot use its setup reports the incompatibility and keeps its cause. The
host reports these cases as misconfiguration in `DESCRIBE` and uses the
[retry policy for that outcome](#failure-and-observation). An outage during lookup leaves the
entity's existence unknown and uses the transient retry schedule. `DESCRIBE` shows a refused,
incompatible or undecided lookup with the cause beneath it. A lookup that keeps no typed cause
beneath it, such as an SQS request whose TLS handshake failed,
shows the description its connector attached to it instead, every cause of the driver's connection
error. The same instance retries until the lookup can succeed. An emitter's `GIVE UP AFTER` still
applies to the work it holds.

An ingestor or an emitter whose `resume` is itself the lookup performs no separate one, and keeps
the same typed cause beneath its resume failure. A `RABBITMQ QUEUE` ingestor registers its consumer
there, which the broker answers with the missing queue or the refused access. A `NATS STREAM`
ingestor looks its stream and consumer up there, and the host shows a missing one, a lookup the
server refuses and a consumer the ingestor cannot read as a misconfiguration, as for any other
check. A `NATS STREAM` emitter looks its stream up in a `verify_entity` of its own.

If a write reports that an entity disappeared, the connector retains the typed cause, such as
`MissingExternalEntity`, in the failure report. Where the connector verifies that entity, the
next attempt runs through readiness verification before sending more work. A successful check is
used until the connector next needs to resume or learns that the entity is missing. The host keeps
unanswered work through recovery.

The table describes the lookup each shipped entity currently performs and the permission for that
lookup. The permissions for sending, receiving and committing work are additional.

| Entity | Lookup | Permission for the lookup |
| --- | --- | --- |
| `KAFKA TOPIC` | The ingestor fetches topic metadata for partition assignment. The emitter verifies its topic on resume and fetches metadata for explicit partition routing. A broker that allows implicit creation may create a missing topic during either lookup when the client's `allow.auto.create.topics` setting permits it. Nervix sends no CreateTopics request. | `Describe` on an existing topic; broker policy and `Create` permission may also matter for implicit creation. [Kafka authorization and ACLs](https://kafka.apache.org/39/security/authorization-and-acls/) |
| `PULSAR TOPIC` | The emitter registers its producer and the ingestor joins its subscription, each after the driver looks the topic up, and the ingestor looks up partitions when it has an explicit assignment. A broker whose namespace creates topics and subscriptions creates a missing one then; one whose namespace creates none answers `TopicNotFound` or `SubscriptionNotFound`, which names the missing topic or subscription. The ingestor checks a `PROVISIONED` subscription before it joins with a non-durable probe that creates nothing. | Produce access for the emitter and consume access for the ingestor's subscription; a role without them is refused with `AuthorizationError`. The standard broker grants topic lookup through consume or produce access. [Pulsar authorization](https://pulsar.apache.org/docs/next/security-authorization/) |
| `NATS STREAM` | The ingestor's resume reads its durable pull consumer, including its stream and pull configuration, and performs no separate lookup. The emitter reads its destination stream after each connection, and again after an answer that no stream of its takes its subject. A lookup the server refuses is refused access. | JetStream consumer-info access on the ingestor and stream-info access on the emitter, with access to the corresponding reply inbox. [JetStream API](https://docs.nats.io/reference/jetstream/api/) |
| `RABBITMQ QUEUE` | The ingestor opens a consumer on the named queue. The emitter checks the queue with a passive declaration. | Read access on the ingestor's queue. On RabbitMQ 4.3.1 and later, a passive declaration requires any of `configure`, `write` or `read` on the target. [RabbitMQ access control](https://www.rabbitmq.com/docs/next/access-control#passive-declarations) |
| `RABBITMQ EXCHANGE` | The emitter checks the exchange with a passive declaration. | On RabbitMQ 4.3.1 and later, any of `configure`, `write` or `read` on the exchange. [RabbitMQ access control](https://www.rabbitmq.com/docs/next/access-control#passive-declarations) |
| `SQS QUEUE` | The ingestor and emitter resolve the configured queue name to its URL. | `sqs:GetQueueUrl` on the queue. [Amazon SQS permissions](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-api-permissions-reference.html) |
| `ICEBERG TABLE` | The emitter loads table metadata from the catalog. When the catalog reports an absent table, the emitter reads namespace metadata to identify which entity is missing. | The catalog grants access to table and namespace metadata. [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/) |
| `POSTGRES TABLE` | The emitter reads whether its table exists and the declared type of each mapped column from `pg_attribute`, and keeps the types until an answer says the table changed; each insert checks them again within its own statement. | Read access on the system catalogs, which every role has by default. |
| `MONGODB COLLECTION` | None. The emitter sends its first insert or upsert directly, allowing MongoDB to create a missing collection. A later `NamespaceNotFound` answer fails the write and is retried without a lookup. | Permission to insert, and to update under `ON CONFLICT`; server authorization determines whether the write may create a missing collection. |
| `ELASTICSEARCH INDEX` | The emitter resolves one open concrete index and reads its mapping and effective settings. | `view_index_metadata` on the provisioned index. |
| `ELASTICSEARCH DATA STREAM` | The emitter resolves one standard data stream and reads the effective settings and mapping of its write index. It checks the stream metadata after a reply names a previously unverified index. | `view_index_metadata` on the provisioned data stream. |
| `SNOWFLAKE TABLE` | The emitter reads the user's `AUTOCOMMIT` with `SHOW PARAMETERS`, the facts of the table and its columns from `INFORMATION_SCHEMA` and the whole column types with `DESCRIBE TABLE`, before its first write and after an answer that shows the definition may have changed. Snowflake shows a role only the tables it has a privilege on, so a table without a grant is reported as missing. Each insert compares the facts again in its own statement. | `USAGE` on the database, schema and warehouse, and a privilege that shows the table's structure, such as `REFERENCES`. [Snowflake access control privileges](https://docs.snowflake.com/en/user-guide/security-access-control-privileges) |
| `CLICKHOUSE TABLE` | The emitter reads the mapped column types with `DESCRIBE TABLE` before its first write and after an answer that invalidates the cached definition. | `SHOW COLUMNS` on the table, which the emitter’s `INSERT` privilege implies. [ClickHouse SHOW privileges](https://clickhouse.com/docs/sql-reference/statements/grant#show) |
| `BIGQUERY TABLE` | The emitter verifies the literal table in the configured project and dataset with a read-only REST `tables.get` call on resume, reconnect, schema mismatch, or after a confirmed response reports `updated_schema`. It validates table kind, mapped columns, modes, lengths, decimal precision/scale, nested `RECORD`/`STRUCT` depth (at most 15), and unmapped column omission rules, and compiles a self-contained proto2 `DescriptorProto`. | `bigquery.tables.get` for verification and `bigquery.tables.updateData` on the target table's `_default` stream for appends. No query job permission is required. With `workload_service_account`, the service account needs them, and the identity of every node that can run the emitter needs `iam.serviceAccounts.getAccessToken` on that account. |
| `MYSQL TABLE` | The emitter prepares its insert for one row, which the server answers as it would the insert without storing anything, and keeps that until an insert's answer says the setup is wrong. When the answer is a missing column, it reads the table's columns from `information_schema.COLUMNS` to name it. | The insert's own privileges: `INSERT` on the table or on its mapped columns, and `UPDATE` under `ON CONFLICT`. Naming a missing column reads only the columns the client may see. |
| `MQTT TOPIC`, `NATS SUBJECT`, `REDIS PUBSUB` | The connector uses the subject or channel directly. | Publish or subscribe access as appropriate. |
| `HTTP REQUEST`, `WEBSOCKETS CONNECTION`, `PROMETHEUS QUERY`, `SENTRY EVENT`, `OTEL LOGS`, `OTEL TRACES`, `OTEL METRICS`, `SYSLOG COLLECTOR` | The operation addresses a service endpoint. | Access to the external service. |
| `ZEROMQ PULL`, `ZEROMQ PUSH` | None. The entity declares that its peer answers nothing: the address locates a peer socket, not a queue, topic or table a lookup could confirm, so `verify_entity` performs no lookup. | None. |
| `HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT`, `PROMETHEUS EXPOSITION`, `SYSLOG LISTENER`, `CLIENT PRODUCER`, `CLIENT CONSUMER` | The operation uses a listener, a domain exposition endpoint, or a Nervix client session. | The listener, endpoint, or session's access rules. |

The host records each external interaction it owns through the node's connector-interaction metric
families. The typed outcome used by the data plane also selects the observation. For example, a
publish attempt reports its attempt outcome once, and the host counts any settled record rejections
by their own typed codes. Driver calls made inside the attempt contribute to that one host outcome.
The host resolves labels and metric children at unit startup. The recurring path records through
those retained handles.

A connector reports a transport-specific fact using a host-handle method or a declared event, or,
from a task that polls its transport apart from the host's loop, a typed report it took from its
handle.

- `IngestorLoopHost` exposes `record_read`, `record_read_payloads`, `record_acknowledgement`,
  `record_transport_settlement`, `record_resume` and `record_suspend` for host observations.
  `record_transport_redeliveries`, `record_oversized_payloads` and `record_unconfirmed_stop`
  report transport facts. `record_rate_limit_hold_started` and `record_rate_limit_hold_ended`
  report allowance holds.
- `EmitterHost` exposes `record_prepared_payload` and `record_payload_subdivisions` for native
  preparation measurements.
- `IngestorHost` and `EmitterHost` expose `record_transient_error` for connector status. Its
  reason is a display diagnostic. Labels and delivery choices come from typed classes.

`ConnectorEventProvider` is exposed through both connector handles. During construction the connector
resolves a `ConnectorEventCounter` by typed event identity and retains it. An undeclared event
returns a typed refusal. Keep metric types, registration, labels, wall rates and inspection in the
host. [Connector Interaction Metrics](metrics-and-observability.md#connector-interaction-metrics)
owns the family inventory and inspection format. The generated capability reference owns each
entity's declared events.

The ingestor host resolves its interaction counter children once at startup for its exact execution
unit. The retained group preserves each instance's counters, including decode rejections, without
resolving labels or looking up a shared registry while recording a payload outcome.

Broker read results and scheduled polls are observed once through the host's typed
`IngestorReadOutcome`. The host counts returned raw payloads and bytes before decoding and only
times paced polls; internal buffer replay is not another transport read. Neither observation
changes delivery, cancellation, acknowledgement, error reporting or retry policy. An unfolding
refusal is counted only for an endpoint request the node could not unfold at all, because it is
stopping or the unfolding needs a charge larger than its whole memory class; every other payload,
endpoint bodies included, waits for a data-path permit, which is not a refusal.
The request path records each endpoint request or frame
once for every ingestor bound to its route, through retained children of that ingestor's unit,
from the typed outcome that ingestor reached. A route that refuses a request before reading it
records each ingestor's refusal there, and a request it admits is recorded at dispatch alone.
[Ingestor Source Interactions](metrics-and-observability.md#ingestor-source-interactions)
owns the outcome and inspection contracts.

The emitter host observes one publish or due staged-commit attempt through retained metric
children. Its existing typed result selects `succeeded`, `transient`, `misconfigured` or
`violation`; cancellation before a definitive answer is transient. A settled record rejection
does not itself fail the attempt. Unknown or repeated record answers remain contract violations.
The observation keeps the original report, retry decision, pending acknowledgements and error arms
intact. The owner reports the attempt and its duration under `destination:`.

Each entity's vocabulary declaration names its native payload format; codec formats and their
batch container selection remain with the codec Model. Inspection projects the emitter and codec
from one registry view of an admitted revision or one schedule publication, so an ALTER cannot
combine unrelated versions of the policy and container.

Payload preparation uses those same retained children. The host observes codec, HTTP, client IPC
and prepared row-request content; a native row connector reports its already measured request or
completed data-file size through its opaque host service. The observation carries only source
membership and byte counts. It introduces no driver metric registry, payload label, extra encoding
pass, changed request grouping or delivery decision. Size-driven subdivisions are reported where
the existing divider produces them. Retained payloads count once across unanswered retries;
reconstructed native requests count each preparation. [Emitter payload
preparation](metrics-and-observability.md#emitter-payload-preparation) defines the measurement
boundaries and distinguishes preparation from delivery and driver attempts.

The compiler failure-contract gate reads exact source-owned outcome classifications at the
contract's payload preparation and Sentry's override of it, Kafka's `ACK TIMEOUT` conversion,
Postgres's per-record array-shape refusal, Snowflake's refusal of a value its column cannot hold,
and MongoDB's value and document refusals. A value BSON
cannot hold is rejected with its record position and safe field path, and an oversized document
with its record position. A mapped column type that MySQL, Postgres or MongoDB cannot bind, and
field names no MongoDB document can hold, fail the whole publish. Postgres detects an unsupported
type before binding any rows and retains the typed column refusal beneath the publish failure.
Infrastructure and batch failures return contextual reports.
[Errors And Diagnostics](errors-and-diagnostics.md) owns the compiler classification contract.
Acknowledgement and retry policy remain with their runtime owners.

Each ingestor unit opens its connector before registration, so a failed unit start leaves no running
intake for that unit; its sibling units retain their own lifecycles. An invalid emitter declaration
or expression fails planning before its new
execution plan is published. An emitter initialization failure is reported as an emitter initialization error;
the emitter remains unavailable and retries opening on its configured backoff. Invalid settings,
and a missing topic, queue, table, namespace or other required entity that its external system
does not create itself, surface as start errors, as [Verification of provisioned
entities](#verification-of-provisioned-entities) describes. During execution, read and publish
failures are classified separately from definitive record rejections. A connector builds each
definitive record rejection with the helper that names its class: `RejectedEmitterMember::external`
for a refusal of the outside system (`refused`), `over_destination_limit` for a record larger than
its destination can take, whether the destination answered so or the connector found the limit
before sending (`destination_limit`), `oversize` for a record over the emitter's own `MAX SIZE`
(`limit`), `unrepresentable` for a value the destination cannot hold in the form or type it gives
it (`validation` of `publish`), and `invalid` for a mapped value a row emitter cannot write
(`validation` of `values`); `EmitterRecord` and `EmitterHttpRequest` offer the record-level
shorthands, and a broker's answer through the confirmation window is
`BrokerVerdict::Rejected` or `BrokerVerdict::OverDestinationLimit`. Its message is the connector's
typed cause rendered once with `{error:#}`, without a prefix naming the connector, since the error
names its emitter. A definitive record rejection carries the code its outside system answered
with, which the helper takes beside the message, and a failure that leaves its records for
`RETRY POLICY` carries one as an
`ExternalErrorCode` attached to its report, which the host reads when `GIVE UP AFTER` fails the
records that failure held. The connector takes the code from the typed answer it classified, a
status, a reason code or an error code its driver hands it, never from message text, and gives none
for a refusal its own client made before the outside system answered; the entity's declaration
states what the code holds. The host reports transient and misconfigured status and events,
retries unresolved work, and preserves the configured error arms. A failure that ended a batch's
work and names no row has no policy: the host always reports its typed report, as `emitter '<name>'
batch failure in domain '<domain>': <cause>`, rendering its whole chain once, and refuses the
acknowledgements the work held. The event and every negative acknowledgement carry it after the
emitter's name and domain, and the log records it beside them. A batch failure the connector reports
itself, through `EmitterHost::handle_batch_failure`, is reported the same way with the connector's
description and the error class the connector names, because only the connector knows what failed;
the event carries that class and the emitter as the producing node. An emitter that does
not start on a node reports an `EmitterStartError` naming the emitter, its domain and the step that
failed, such as a client configuration that does not resolve, a codec that cannot hold a batch, or a
program that does not compile. A swap whose old task does not stop keeps that task installed and
running, and fails with the task's own description of its drain failure, or with the stop failure
when the task did not answer. A commit failure keeps staged ACKs pending and visible until retry or
drain failure; it never turns staging into success. A forced ending loses in-memory batches and ACK
state, leaving external redelivery to each ingestor's contract.

Connector-owned fallible helpers return contextual reports. Syslog TLS material and frame
decoding create a report at the failed read or framing check; the ingestor adds its connection
or lifecycle context before the host receives it. The Syslog collector's address attempts and
frame writes keep the socket's error with the address or the step that failed. WebSocket signaling
keeps its jaq,
frame encoding, and transport causes beneath the compiled protocol or session failure, and reads its
connect timeout through the vocabulary's guarded duration parser, keeping its `DurationTextError`
beneath the invalid-timeout failure. The server
retains the Syslog plan and signaling compiler reports in its runtime startup errors. A connector
may turn a report into the existing ingestor or emitter outcome only at that boundary, while preserving
the typed cause and rendering only non-sensitive configuration or transport details.

Client template compilation and rendering keep the template engine's typed error beneath
`ClientConfigError`; the resource resolver adds `RuntimeResourceError` above that same report.
A TLS file the node cannot read keeps the filesystem's error the same way, beneath
`ClientConfigError::ReadTlsFile`, which names the file. A damaged one is
`ClientConfigError::DamagedTlsFile`, which names the file and the kind of its damage above no cause,
because the PEM parser's error repeats what it read. [TLS
Files](./errors-and-diagnostics.md#tls-files) states that rule and what a connector does with a
driver's error that carries the parser's.
NATS subject subscription, flush and connection failures likewise keep the actual driver error
as a context, with the ingestor operation above it. Printable attachments do not replace these
causes. An unadmitted ingest batch, a closed channel and a refused permit are ownership or
admission outcomes rather than underlying operation failures.

MongoDB request failures retain the driver in a typed diagnostic frame whose rendering exposes
the operation, I/O class or numeric command code. Free-form driver and document text stays private.
The BSON construction check separately declares its exact semantic record/configuration refusal;
it does not classify network or server failures as validation outcomes. HTTP response parsing
retains its UTF-8 and numeric parsing causes beneath the response-head failure.

A Snowflake failure retains the service's code and SQLSTATE and, for a request that was refused
before a statement ran, the HTTP status. The message in such an answer can repeat a value of a row,
so it is neither kept nor read. An answer that names its statement but does not say how it ended
leaves the statement's handle in the report, where the runner finds it for the next attempt.

A MySQL mapped column that the emitter cannot bind fails the whole publish with its exact column
and Arrow type retained beneath the publish context. It is not a per-record rejection. A mapping
one row of which needs more placeholders than one statement binds fails the write as
`Misconfigured`, with the mapped column count as a typed cause beneath it, since no insert can
carry the row. The task
that keeps a MySQL pool at `POOL SIZE MIN` reports a pass that ends below it as
`PoolMinimumError::NotRestored`, naming the minimum, above the failed checkout's `CheckOut` and the
driver's error, or the failure of the TLS file the driver refused, before its next pass retries; a
later writer's failure remains a separate
diagnostic. MySQL retains its effective `pool_acquire_timeout_ms` checkout budget, defaulted by
its client schema to 30 seconds, and optional `timeout_ms` operation budget through
`ConfiguredDeadline`. Every checkout, including the minimum keeper's, takes the shorter applicable
bound and names that bound's key on expiry. Initial validation, the table check's prepare and its
`information_schema.COLUMNS` read, and each insert separately retain the operation bound; without
`timeout_ms` those operations remain unbounded after checkout.
An elapsed operation keeps the typed `DeadlineElapsed` beneath its MySQL and host contexts and
attaches its safe operation, key and duration for public emitter diagnostics. MySQL composition
preserves the shared-client report through initialization. An elapsed operation is infrastructure
failure, never a row rejection. Cancelling a driver command marks its connection disconnected,
and the recycler discards it before handing out capacity again. The pool's immutable policy
reads effective defaults once, applies idle and optional absolute lifetimes to the driver, and
passes `pool_maintenance_interval_ms` to the unchanged minimum keeper. Driver expiry scans retain
their own cadence; [Database Client Connection Pools](database-client-pools.md#connection-lifetimes)
defines retirement and in-flight operation boundaries. A lifetime or maintenance value that violates
its declared schema rule retains `ClientConfigSchemaError` beneath `MySqlPoolPolicyError::InvalidKey`
at open.
TLS files extend the URL's existing `SslOpts`, retaining verification and trust
choices, and paired identity files install the driver's RSA PKCS#1 identity. The silent-handshake,
locked-insert/retry and shared-pool-contention scenarios own the public deadline observations;
the mounted-certificate scenario uses an account that requires a client certificate.

The host's ingestor start keeps every connector report it composes an ingestor from. A client
configuration that does not resolve, a connector plan that fails, such as a Syslog, WebSocket,
Pulsar or SQS plan, a signaling protocol whose descriptors do not load or whose programs do not
compile, an instance whose `open` fails, and a domain cadence that does not bind all stay beneath
the ingestor's initialize failure, which names the ingestor and its domain. Host-owned refusals,
such as a missing node resolver or endpoint, `DOMAIN` offsets this node does not originate, or a
delivery-mode duration that does not parse, are typed causes in the same place. Host decoding
returns the codec's report through the ingest group unchanged, and the decode rejection that
replaces the refused payload renders its whole chain once as the rejection's message; the host never
renders a codec failure into text before that boundary. A refusal for room keeps the executor's
report beneath the intake's dispatch failure, which an ingestor loop reports with its whole chain. A
context whose
parser or driver error is its `#[source]` leaves that error out of its own message, because the
report carries the source as the frame beneath it: a rendered chain names each cause once. A
Syslog `addr` that does not parse therefore reads as the key and the shape it expected, followed by
the address's failure and the parser's error, both at the ingestor's start and in the Syslog
emitter's configuration diagnostic.

The endpoint ingestor also reports the full ingest-group dispatch or flush chain in its runtime event
and log. A refusal to admit unfolding, which only a stopping node or an unfolding larger than its
whole memory class leaves, keeps the executor cause in its diagnostic without treating the payload
as decoded or rejected.

Paced ingestor resume and poll events, ingestor suspend and close events, and cadence failures render
the full report supplied by their owner. A misconfigured ingestor displays the specific cause on
the `misconfigured:` line and the active retry interval on the `reconnect backoff:` line.
Kafka partition-watch failures similarly name the ingestor
and domain before the full inspection report, both during its initial inspection and subsequent
polls. A stopped clock or timestamp arithmetic failure therefore remains visible beneath the
cadence context. Rendering keeps the ingestor's existing readiness, retry and acknowledgement
decisions and includes only the non-sensitive details the typed errors own.

For OTEL, each selected row's conversion report becomes that row's existing invalid-record
outcome, with its signal key as the affected field. Postgres, MySQL, ClickHouse and Snowflake
inspect the typed insert error before deciding whether to isolate a rejected row or fail the whole
attempt.
The whole-attempt report retains a transport driver or pool cause beneath `EmitterWriteError`; a row
rejection keeps the destination's safe SQLSTATE, error code, or named rejection reason. These
context changes do not alter request grouping, successful delivery, retries, or ACK ownership.

Ingestor and emitter tasks retain an immutable failure publication. An emitter's task and its retained
connector background task report and clear their own failures independently within that atomic
publication. EmitterHost transient-status callbacks own the connector failure; publish and commit
outcomes own the task failure. Connection progress therefore preserves a pending publish or commit
failure, and task success preserves a connector failure awaiting recovery. DESCRIBE renders every
retained error from one coherent publication, labeling simultaneous failures as `task` and
`connector`. Its retry is selected from that same publication: an active task retry first, then an
active connector retry, and then a task error without a retry. Retry state still counts toward a
drain when the payload buffer is empty. Pooled Redis and SQL emitters retain one wait
slot per emitter and publish it only after a connection borrow returns Pending. Its guard clears on
completion, error or cancellation; emitter teardown removes its own registration. Confirmation
attempts retain the emitter's startup counter. Quiesced payload and client outcome metrics use
children resolved with their owning task. See [Data-Plane Concurrency](./data-plane-concurrency.md#retained-task-dependencies)
for publication and lifetime rules. Ingestor
open, resume, suspend, and close transitions have lifecycle logs; publish, retry, and commit
failures carry connector identity without sensitive payload values. For metric names and
`DESCRIBE` fields, use [Metrics And Observability](./metrics-and-observability.md). A client
ingestor's endpoint publishes its producer, outstanding, and window counts after every change and
counts every batch it answers by outcome and cause. The
[Ingestors](./ingestors.md) and [Emitters](./emitters.md) manuals document connector-specific
status and delivery output; [Shutdown And Recovery](./shutdown.md#connector-contracts) owns the
drain boundary. This chapter does not redefine those output formats.

## Adding an integration

1. Declare the connector's defined names once in a driver-free declaration crate under
   `crates/connectors/<name>/declarations`, marked `nervix::layer(connector_declarations)` and
   `nervix::connector(declaration)`, implementing `ConnectorDeclarations` (`ConnectorDefinedNames`)
   with its client `CONFIG` keys and driver pass-through, emitter `PROPERTIES` names and closed
   `VALUES` names (stating empty kinds explicitly as `&[]`), and wire it into
   `ConnectorKind::defined_names` in `nervix-models`.

   For each new client key, declare its block, readers, owner, value type, required or optional
   presence, default when applicable, and confidentiality. Declare any driver pass-through in the
   same schema. Add each new unquoted name to `Identifier` in `crates/plexus/src/lexer.rs` and
   `nervix_arbitrary::KEYWORDS` in `crates/arbitrary/src/text.rs`. Read the setting through
   `ClientConfigReader` and its declared `ClientConfigKey`. Cover the key's written form and block
   in parse and completion conformance tests, update the owning manual and regenerate the
   connector capabilities manual (`just connector-matrix`).

   Declare each entity it serves in the vocabulary, with one Model and one
   [declaration](#entity-declarations) per entity. That declaration states its
   modes, quiesce modes, locator, options, body, batching, connector events,
   [bounds](#bounds-and-deadlines), its [host policy](#declared-host-policy), its position class
   and acknowledgement confirmation as its transport gives them, and every other fact a statement
   can say about it, and a typed name, checked by the entity's own rule, for each external name its
   statement writes. The connector and entity together name the statement's head, such as
   `KAFKA TOPIC INGESTOR`, including when it is the connector's only entity. Add its typed entity
   variant inside that connector's union; add a `ConnectorKind` and outer union arm only for a new
   connector. Then add the entity's grammar body in its connector module and compose its CREATE and
   ALTER heads from the shared tokens and declared kind. The generated conformance tests hold
   parsing and completion to the declaration. Keep external driver configuration raw only where
   pass-through is its intentional contract.
2. Validate schema, reference, branch, header, quiesce, delivery, and external contract rules in
   the registry. Convert the validated Model into one typed start-plan variant before execution;
   an ingestor's variant belongs to the registry's ingestor planner and nests connector then entity.
   The plan is made of vocabulary types and names no connector driver crate, as
   [Plans and the composition root](#plans-and-the-composition-root) requires.
3. For a new integration, add one implementation crate under `crates/connectors/` with its
   ownership header, driver dependencies, and ingestor or emitter contract implementation, with one
   entity module, concrete type and named configuration per entity. Mark the crate with
   `nervix::input(plans)` and `nervix::connector(implementation)`. An additional entity extends
   that crate (and its sibling declaration crate). Host-owned endpoint and native-client entities
   retain their declared host boundary. Implement `ConnectorDeclarations` on every ingestor,
   emitter, `PooledClient` and `PartitionInspector`, declare `IngestorConnector::KIND` or the
   emitter's `KIND` and `EmitterLifecycle::kind()`, and add the compile-time kind and
   `DEFINED_NAMES` identity assertions beside its plan conversion in the server. Read client
   settings exclusively through `ClientConfigReader` and declared `ClientConfigKey` constants from
   the declaration crate (applying declared defaults in one place), and map declared emitter
   `PROPERTIES` and closed `VALUES` directly from the declaration with no second local name table.
   Implement the [one lifecycle](#one-lifecycle-on-both-sides): `open(plan, host)` is the
   instance's only constructor, `resume` acquires or repairs its transport, and every node service
   comes through the [host handle](#host-handles-and-declared-services), listed in the crate's
   `nervix::host_services` contracts. Derive labels from the vocabulary declaration. A brokered
   emitter that awaits its broker's answers in `MODE ACK` does so through the contract's
   [`ConfirmationWindow`](#the-confirmation-window), never a window of its own. An emitter answers
   `finish` for what its client can still hold once a publish returns, as
   [Finishing an emitter](#finishing-an-emitter) describes, and adds its row to that table. A broker
   ingestor ends a read the host cancels with every message it already took, as
   [Interrupted reads](#interrupted-reads) describes, and adds its row to that table. Its
   `acknowledge` returns at the confirmation its entity declares. The
   [connector delivery standard](#connector-delivery-standard) lists the remaining rules. Add the
   conversion of its start plan in the server and its arm in that side's one selection; the
   composition path does the rest. Do not teach the contract or registry about the driver.
4. Extend entity-based Model, statement and plan generators and their registered Bolero
   properties, preserving every field and the selected pair. Update domain versions and corpora
   when their generated shapes change. Add unit coverage for transport behavior and feature
   scenarios through Plexus, including
   three-node execution and failure paths, and register the scenarios that observe each declared
   capability in the [capability inventory](#capability-inventory). Check each host interaction's
   typed outcome and metric family. Declare connector-specific events on the entity or use a typed
   host report. Register any new family in the node metric store with vocabulary-derived labels
   and declared constants, and project it under `source:` or `destination:`. Confirm the crate
   boundary and run the repository's validation and connector tests.
5. Extend the console's declared entity choices and canonical previews, and verify kind-qualified
   completion, inspection and diagnostics. Update the [Ingestors](./ingestors.md) or
   [Emitters](./emitters.md) manual, relevant client and
   metric documentation, and the [Plexus skill](https://github.com/nervix-io/nervix/blob/main/.agents/skills/plexus/SKILL.md) routing when its
   user-facing guidance changes. Regenerate the book.

The connector split was functionally qualified across 46 integration feature files and 359
scenarios, including three-node examples, in [Connectors 14's evidence](https://app.clickup.com/t/86bc21vve).
That evidence supports the current ingestor and emitter behavior; it does not claim throughput parity.
Its Kafka A/B measurements found lower bounded-pressure rates and a separate 16-partition commit
failure that require owner investigation. An integration must preserve its own transport and
delivery semantics rather than assuming a generic envelope or exactly-once external outcome.

### Shared instance configuration

The host prepares MQTT's connector plan, rendered client entries and resource mounts once per
logical ingestor and installed declaration on each node. The composition root creates the
fallback client identity from the typed domain and entity names for both ingestors and emitters.
A configured `client_id` takes precedence. Ingestor instances share a subscription group named
from the fallback identity, and each instance has a distinct fallback client identity when there
is more than one instance. The connector checks the rendered `client_id` values for duplicates
in the prepared plan. Unit plans share immutable entry arrays, and each host unit retains only
its selected instance's mount. The connector takes its resolver and read-ahead overflow report from its host
handle and connects on `resume`. The [declared ingestor policy](#ingestor-host-policy) tells the
shared host loop to flush each intake in acknowledged modes.

Input replacement compares external sessions once per local logical input and retires only the
explicitly ending global indices. This keeps preparation and retirement proportional to the
declared instance count. A declaration change invalidates the prepared entry. Each unit owns its
driver and ingestor task.

## Committed Host Bounds

The Nervix host validates batch counts and client-emitter batch bytes against the committed
cluster policy. An HTTP polling ingestor or request emitter captures the typed header-byte and
field-count bounds when it opens. Transition validation counts the declared `HEADERS` of both, a
client secret whose value is not known yet by its name alone. `HttpApplicationHeaders` enforces the
captured limits and the syntax contract on the declared headers once their secrets are rendered.
Connector transport ownership and per-record acknowledgement boundaries stay with the connector and
the host as above.
The `HEADERS` of an HTTP polling ingestor or request emitter are literal plan inputs. Their complete
count and byte requirements are checked against that same committed policy at model admission and
parameter transitions; a statement names each header once. A lowering cannot invalidate an existing
request. The field-count setting ends at 16,384 application fields, leaving native capacity for
client and transport fields. The connector receives the validated literal fields without a second
fixed default.
Each declared name and value, and all of them together, must fit the byte cap.
WebSocket upgrade headers use the same committed caps at model admission and parameter
transitions. Their canonical subprotocol offer counts as one field, and its comma-joined tokens
contribute to the byte count. Syntax and plan conversion enforce physical HTTP representation
bounds; they impose no second fixed default on a model admitted under raised cluster caps.

## Live Outward TLS Algorithms

The host supplies a node-owned `OutwardTlsPolicy` to every shared-provider TLS construction path.
A connector retains its native client, pool, prepared requests and confirmations across an algorithm
change. The rustls configuration captures the current complete pair for each new connection,
including a driver-created reconnect; an established connection keeps its snapshot. Policy changes
do not re-open the connector or alter its retry, quiesce, finish or acknowledgement contract.
Trust roots, identity and ALPN remain properties of the concrete client configuration.
[Cryptography](cryptography.md#outward-tls-policy) owns the exact governed-path and driver-owned-gap
inventory.

## Local Host Capabilities

The shared host retry law takes a validated positive multiplier and a jitter percentage from
`NodeCapabilities`. Initial delay and maximum delay come from the declared retry policy, or from the
node's reconnect policy where a mode declares none. Between attempts the host multiplies the delay,
optionally adds zero through the selected percentage, and clamps it to the policy ceiling, including
arithmetic overflow. Defaults preserve doubling without jitter. MQTT's event-loop reconnect uses the
same law as ingestor and emitter host retries. Reset still restores the policy's initial delay.

Kafka's partition watch and the Syslog stream intake queue and read chunk likewise receive typed
node capabilities. The stream queue remains bounded with
backpressure, and each read remains bounded by the remaining frame allowance. Driver deadlines,
prefetch, pool lifetimes and keep-alive depend on an external system and belong in that entity's
declared client keys or Plexus clauses. The complete local options and defaults are in
[Node Settings](node-settings.md#engine-and-connector-host-capabilities).
