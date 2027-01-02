# Architecture Overview

*Plexus, the Nervix graph definition language.*

At a high level, Nervix has two major halves:

- a control plane that owns definitions, scheduling, lifecycle, and coordination
- a data plane that moves records through the runtime graph

The graph itself is built out of persisted Plexus models:

- `SCHEMA`
- `WIRE JSON SCHEMA`
- `WIRE CBOR SCHEMA`
- `WIRE AVRO SCHEMA`
- `CODEC`
- `RELAY`
- `PARAMETRIZER`
- `CLIENT`
- `VHOST`
- `ENDPOINT`
- `SIGNALING PROTOCOL`
- `INGESTOR`
- `JUNCTION`
- `DEDUPLICATOR`
- `REORDERER`
- `WINDOW PROCESSOR`
- `CORRELATOR`
- `REINGESTOR`
- `GENERATOR`
- `INFERENCER`
- `WASM PROCESSOR`
- `HASH MAP`
- `UDF`
- `EMITTER`
- `PLACEMENT`

These Model kinds identify named definitions in a domain. Inside an ingestor or emitter Model,
the vocabulary nests connector then entity, with a distinct typed payload for each pair. A client
Model names its connector. Plexus selects those identities in heads such as `KAFKA TOPIC INGESTOR`,
`OTEL METRICS EMITTER` and `KAFKA CLIENT`; the chosen entity owns its grammar body and an alteration
retains its kind. Each connector declares the names it defines — client `CONFIG` keys, driver
pass-through, emitter `PROPERTIES` names and closed `VALUES` names — once in a driver-free
connector declaration crate below vocabulary (`nervix::layer(connector_declarations)` and
`nervix::connector(declaration)`), so Models, Plexus, registry, console, CLI and generated
reference reuse them without building any driver crate. Entity capabilities and reference kinds are
declared once per entity in the vocabulary.

Those models are stored in the registry and scheduled into a `ScheduledDomain`, which keeps two
parts apart. Its `DomainSchedule` holds the Models: which nodes exist in a domain and under which
contracts. Its `DomainPlacement` says, for each unit of those nodes, which server is primary and
which servers hold replicas. Consensus commits the Models and [each unit's placement as records of
their own](./consensus-storage-and-replication.md#domain-schedule-records). A relay is one of those
runtime nodes. Each relay unit has one owner, and scheduler-selected relay replicas carry
materialized state. [Parametrization](./parametrization.md) explains how keys and their branches
span these units.

The decision layer converts each committed domain schedule into one in-memory typed execution
revision, including node identity, placement, parametrization and schema contracts, resources,
ingestor and emitter plans, processor programs, and message-error routes. The runtime binds local
resources and executes that revision without reading a Model. [Execution Plans](./execution-plans.md) follows
construction, publication, incremental application, rebuilds, and recovery end to end.

Each declared layer module carries a gated `nervix::layer` source contract alongside its ownership
documentation. The compiler uses that semantic owner through aliases, re-exports and source moves.
Driver-free connector declaration crates declare `nervix::layer(connector_declarations)` and
`nervix::connector(declaration)` and may be consumed by vocabulary, language, decisions and edges;
connector implementation crates stay in engines (`nervix::connector(implementation)`) and are
refused in inner layers and decisions. Configuration Models cannot enter data-plane interfaces or
bodies; connector engines explicitly declare that they consume plans. General infrastructure,
including consensus persistence, may retain Models when its owning contract requires them. Parser
definitions belong to the language, edges and harnesses; import and manifest provenance is checked
separately before cfg selection. The session command, mutation, transaction and subscription
adapters are edges, as are archive section encoding and restore intake. Their consensus and
decision dependencies retain those layers' ownership.
[Data-Plane Concurrency](./data-plane-concurrency.md#resolved-architecture-boundaries)
states the finite compiler rules and their supported effects.

This graph configuration is persisted with strong control-plane consistency. It is separate from runtime execution state and from the hot-path records moving through the graph.

The engines layer also contains `nervix-rate-limit`, a unit-owned allowance engine. It consumes
validated quotas, per-payload costs and key fingerprints, and returns admission outcomes and
clock-independent generations. It knows no Model, Plexus syntax, connector, graph or persistence
policy. Governor owns GCRA arithmetic; the engine owns bounded stores, whole-payload refund and
injected-time conversion. [Unit Allowance Transactions](./data-plane-concurrency.md#unit-allowance-transactions)
defines its ownership and synchronization boundary.

Before a transaction changes that graph, the control plane plans its ordered execution steps and
their before/after affected topology. Its typed report separates required pause scopes from actual
gate engagement and remains inspectable through commit and retention. [Transaction Quiescence And
Impact Inspection](./transaction-quiescence.md) defines those guarantees.

Each boundary carries its decisions forward as types: absence stays explicit, distinct states
carry their own data, and required identities are validated before execution or recovery. The
[Typed States And Validation Boundaries](./typed-states.md) chapter covers these rules across the
language, registry, runtime, connectors, and clients.

The [Errors And Diagnostics](./errors-and-diagnostics.md) chapter explains which layer owns each
failure, how typed reports cross boundaries, and how runtime and public edges report them.

Consensus access is restricted by operation. Observers can read locally applied state and watch
changes. Proposers can also attempt replicated mutations, administrators manage membership and
leadership transfers, and protocol receivers apply Raft messages independently of those capabilities.
Consumers receive only the capabilities their responsibilities require. Observation does not imply a
linearizable read, and proposal authority does not imply that the node is currently leader.

Raft still checks leadership when accepting a proposal. If leadership changes after a command is
admitted, the server preserves the leadership-loss result so the client can redirect to the new
leader or wait for an election. Long-running transaction commits validate leadership between steps;
their replicated progress survives leader loss so the new leader can continue execution. Raft
protocol listeners remain available on every live node through elections and membership changes.

The runtime then instantiates that schedule:

- ingestors attach to external systems or local endpoints
- relays buffer each branch's records and hand them to consumers, to other consumer nodes and to
  sessions
- junctions, deduplicators, and reingestors transform or route records between relays
- emitters encode records and publish them externally

Ingestors and emitters meet external systems through connector crates. The server composes a
validated typed plan with an integration-specific ingestor or emitter, and its data-plane host owns
intake, routing, buffering, acknowledgements, and lifecycle. The
[Connector Crates And The Connector Contract](./connector-contract.md) chapter defines that
boundary, its ingestor and emitter families, delivery and commit points, special integrations, and
failure semantics. Its [connector and entity kinds](./connector-contract.md#connector-and-entity-kinds)
section follows the selected kind through the Model, typed plan, concrete connector and compile-time
composition assertion, and defines how a second entity extends a connector. The
[Ingestors](./ingestors.md) and [Emitters](./emitters.md) manuals define the public Plexus forms.

[HTTP Emitter Architecture](./http-emitter-architecture.md) traces one HTTP request from its
validated configuration and Arrow source record through preparation, response classification,
retry, acknowledgement, and recovery, with the one- and three-node qualification evidence.

Every expression follows the same one-way conversion. Parsing produces expression Models;
registry validation compiles them to check exact types and sensitivity. The decision layer lowers
the committed schedule into typed programs, and node installation compiles them against its bound
schemas and UDFs. The data plane executes those programs over Arrow batches with a caller-supplied
domain timestamp. The
[VM Functions](./vm-functions.md) chapter defines that pipeline, columnar execution and its
selected-row conditionals, row and batch errors, kernel and SIMD choices, every function family,
branch-local window aggregates and sketches, and how to add a function. [Expression
Functions](./filter-map-functions.md) owns the public function contracts.

Clock ownership follows the same one-way conversion. Plexus parsing turns `PERIOD`, `SKEW`, start
timestamps, and rates into validated vocabulary values. The control plane commits one mapping and
fenced authority for a paced `START`. Each data-plane execution binds a capability for the exact
domain and generation and obtains one timestamp snapshot before calling an expression engine or a
WASM guest. Engines accept that timestamp as input and cannot read actual UTC. Logical deadlines
carry their domain and generation; operational deadlines are a separate process-monotonic type
whose construction is limited to timeout, retry, and external-I/O owners. Actual UTC enters the
data plane through one physical-time owner in the connector contract and is projected into logical
time or used by an explicit external observation contract.

The [Domain Clock](./domain-clock.md) chapter defines the mapping, lifecycle generation,
authority fence, progress delivery, local installation, execution snapshots, admission arithmetic,
and logical-deadline boundary in detail.

Runtime execution has its own persistence boundary. Selected execution-node state is persisted
through periodic snapshots and replication, but in-flight message batches and ACK state are hot-path
memory only. A relay's buffered batches and metrics are not replicated; optional materialized
records use the relay's state replicas.

`RESOURCE` sits between the control plane and the runtime. The control plane numbers each uploaded
version and completes it only after every live node has verified and installed the same archive.
Every model that uses a resource pins one completed version, and its runtime consumers load exactly
that version from their node's local copy. An upload adds a version and moves nothing; only a model
mutation, such as `REBIND RESOURCE`, changes the version a model binds. A TLS `VHOST` is one such
binding: the HTTPS listener of every node presents the certificate of the version it pins.

The [Resource Versions And Bindings](./resource-versions.md) chapter defines catalog and store
ownership, the version lifecycle, what each binding loads and when, `LATEST` resolution, rebinding,
the `DYNAMIC` TLS refresh, and failure and recovery.

All node-to-node traffic uses one mutually authenticated TLS 1.3 and HTTP/2 listener. Independent
management, command, replication, relay, and bulk connection pools isolate traffic, while typed operations,
bounded payloads, reserved stream slots, memory budgets, and deadlines keep one workload from exhausting
the node. Application health is observed separately from transport connectivity.

The [Cluster Interconnect](./interconnect.md) chapter defines peer identity, connection topology,
wire contracts, resource isolation, exchange forms, relay delivery and reconciliation, consensus
and bulk traffic, domain-clock progress, application health, lifecycle behavior, and observability.

Clients reach the cluster through a separate public boundary. Every node serves the client session
protocol: FlatBuffers frames, verified against one public schema and bounded by fixed session
limits, over native gRPC and the console's binary WebSocket. A request identity pairs each reply
with its request, while a durable execution reference names a command's effects across retries,
redirects, reconnects, and restarts, so a client recovers an uncertain outcome exactly instead of
repeating it. Row subscriptions deliver typed cells encoded directly from Arrow columns.

The [Client Session Protocol](./client-session-protocol.md) chapter defines that boundary, its
framing, correlation, dispositions, exact recovery, redirect and reconnection, subscriptions,
uploads, bindings, and guarantees, and the [Client Implementation
Manual](./client-implementation-manual.md) states what a client implementation must do.

Stopping a node is its own ordered lifecycle. One owner advertises that the process incarnation is
terminating, closes public admission, keeps the services admitted work depends on alive while the
local graph drains, and only then tears down the node's tasks, connections, and storage. One
physical deadline bounds all of it, and a repeated signal or an expired deadline ends the process
the way a crash would.

The [Shutdown And Recovery](./shutdown.md) chapter defines stop requests, phases and outcomes, the
deadline and exit statuses, cordon versus terminating placement eligibility, intake stop, graph
drain and force flush, ownership handoff during shutdown, connector acknowledgement and commit
boundaries, terminal teardown, what survives each ending, and restart recovery.

The rest of this section splits control-plane semantics from data-plane semantics because that distinction is fundamental to how Nervix behaves.

## Statement heads and body properties

Plexus parses text once into structured semantic Models. A `CREATE` head selects the entity's
kind as one composed keyword phrase; that kind owns the body grammar and the semantic shape it
can produce. The registry then validates references, exact types and graph contracts. It does not
repair a body that belongs to another kind or reject a combination the selected kind cannot
express in the first place.

| Selected head after `CREATE [IF NOT EXISTS]` | Contract selected by the head |
| --- | --- |
| `HTTP ENDPOINT` | A VHOST and path, with no signaling field |
| `WEBSOCKETS ENDPOINT` | A VHOST and path, with an optional signaling protocol |
| `WIRE JSON CODEC`, `WIRE CBOR CODEC`, `WIRE AVRO CODEC` | A reference to a wire schema of that format and its binding to an internal schema |
| `JAQ JSON CODEC`, `JAQ YAML CODEC`, `JAQ TOML CODEC`, `JAQ XML CODEC`, `JAQ CBOR CODEC` | Directed transformations over the selected format |
| `PROTOBUF CODEC`, `SYSLOG CODEC` | The resource-backed Protobuf contract or the predefined Syslog contract |
| A connector/entity phrase followed by `INGESTOR` or `EMITTER` | That declared pair's reference, locator, options and delivery contract |

The endpoint Model carries HTTP and WebSockets as distinct variants. Only the WebSockets variant
can hold signaling. A wire codec's `FROM WIRE SCHEMA` resolves the format its head selected;
the body does not select the codec family again. The [codec manual](schemas-and-codecs.md#codecs)
and [connector contract](connector-contract.md#statement-heads-and-references) own the detailed
bodies and declaration rules.

### Properties and alterations

An alterable property stays in the body and pairs with its corresponding alteration operation.
Input acknowledgement is the optional `ATTACHED | DETACHED` body clause on junctions,
deduplicators, reorderers, window processors, correlators, inferencers, WASM processors,
reingestors and emitters. It follows the complete input list and optional `COLLECT FOR`; on a
correlator it follows the `RIGHT FROM` list and its collection policy. Omission means `ATTACHED`.
Canonical rendering writes the clause explicitly there. The supported `SET ATTACHED | SET
DETACHED` operations change the same property where a kind offers them; the `ALTER` of a window
processor, correlator, inferencer or WASM processor changes only its error arms and does not offer
them.

An emitter's publishing `MODE` is one body clause: the mode with its own settings, then its retry
policy, the optional `GIVE UP AFTER` and, where its entity takes one, the `ON LOST IN FLIGHT RESEND
| ASSUME DELIVERED | FAIL` action. The entity's declaration requires the action in a mode and over
a client transport where a transfer of several messages can break after part of it was written, and
refuses it everywhere else; the registry checks that on the complete result of every change. `SET
MODE` replaces the whole clause, `SET ON LOST IN FLIGHT <action>` changes only the action, and a
change that makes the action required or refused, such as `SET CLIENT` to another transport, writes
the action change in the same statement. The [emitters manual](emitters.md#lost-in-flight) owns the
contract, and the [connector contract](connector-contract.md#transfers-that-break-partway) the
declaration and its host boundary.

A supported kinded `ALTER` repeats the stored kind. For example, a client alteration retains its
connector (`ALTER <CONNECTOR> CLIENT`), an ingestor or emitter alteration
retains its connector and entity, a wire-schema alteration retains its format, and a schemaful
codec alteration retains its wire format (`ALTER WIRE JSON|CBOR|AVRO CODEC`). Changing a
kind requires dropping and creating the entity. Endpoints, `JAQ` codecs, `PROTOBUF` codecs and
`SYSLOG` codecs currently have no `ALTER`.
Other body properties, such as collection, filtering, parametrization and batching, keep their
own supported alteration operations and execution semantics.

Addressing statements use the named Model's identity: `DROP ENDPOINT`, `DESCRIBE ENDPOINT`,
`SHOW CREATE ENDPOINT`, `DROP CODEC` and `SHOW CREATE CODEC` need no kind selector. Wire schemas
are the exception because each format is a separate Model kind and their names can coincide:
`DROP WIRE JSON SCHEMA`, for example, includes the format in the identity. A codec reference
uses the format already selected by its head.

All persisted domain Models share the optional trailing `LABELS` creation clause. Common
`SET LABELS ON` and `SHOW LABELS ON` statements use those same typed entity references, including
the distinct wire-schema kinds; one `SET LABELS` sets and removes keys in a single edit. They edit
or inspect descriptive metadata without selecting another configuration grammar or introducing
configuration `ALTER` for a kind that lacks it. Shared reference and label clauses have one grammar implementation. The
[Entity Labels](entity-labels.md) chapter owns their validation, transactions and execution
independence.

The existing `SIGNALING PROTOCOL ... FORMAT ...` and `UDF ... WITH ROTO_0_13` choices stay within
their respective statement families. Each family owns those body alternatives, neither has an
`ALTER`, and both are referenced generically. They do not grant a new endpoint, codec or connector
kind a body selector under a generic head.

### Names inside option blocks

The way you write a name depends on who defines it. In an HTTP client, `timeout_ms = 5000`
sets a timeout that Nervix reads. Plexus checks the name when it parses the statement. In a Kafka client,
`'bootstrap.servers' = 'kafka:9092'` supplies a property to the Kafka driver. Keep the quotes on
that property name. Each client's declaration determines the names and written forms it accepts.
For example, `token` is a Nervix setting on a NATS client, while `'token'` is a catalog property
on an Iceberg REST client.

Write a Plexus-word name defined by Nervix as a declared lexer token, without quotes, in its exact
lower-case spelling. The rule applies to these blocks.

| Block | Examples of names declared for the block |
| --- | --- |
| Client `CONFIG`, `INGESTOR`, `EMITTER` and `QUERY` | Each client declares its shared and use-specific settings, such as `endpoint` and `timeout_ms` for HTTP. `ALTER <CONNECTOR> CLIENT` selects the same declarations as `CREATE <CONNECTOR> CLIENT`. |
| Protobuf `CONFIG` | `file`, `files`, `include` and `includes` on a codec or a signaling protocol. The vocabulary owns this list for both forms. |
| Emitter `PROPERTIES` | `content_type` for RabbitMQ and MQTT, and `message_id` for RabbitMQ. |
| Closed emitter `VALUES` | `severity_text` for OpenTelemetry logs and `value` for Prometheus exposition. The emitter and its selected signal or mapping shape determine the available names. |

Use quoted strings for external or operator-defined names, including delegated driver properties,
HTTP header names, SQL column names, and labels. HTTP clients also accept operator-defined
`'secret.<name>'` keys. Iceberg REST accepts the quoted catalog property `'oauth2-server-uri'` and
checks its URL value. Value syntax, required settings and validation follow each block's declared
contract. The [connector contract](connector-contract.md#entity-declarations) explains how the
parser, Models, console and reference use the same declarations.

### Adding a kind

1. Define the kind and its valid semantic payload in the vocabulary. Keep kind-specific fields
   inside their variant; derive the kind from that variant rather than storing another selector.
   A connector entity also declares its references, options and capabilities there.
2. Compose the full head from shared case-insensitive keyword tokens and phrase primitives. Give
   the kind its own body grammar, reusing focused shared clauses. Parsing converts once into its
   public semantic Model; runtime execution receives typed plans rather than executable text.
3. For each [option block](#names-inside-option-blocks), declare its names once with their owner
   and written form. Give each new unquoted name a shared lexer token and use the declaration to
   match its exact lower-case spelling. Use quoted keys for the block's permitted external or
   operator-defined names.
4. Keep alterable properties in the body and add their supported alteration operations. Decide
   whether the kind participates in identity before defining addressing and reference forms.
5. Derive completion from the composed top-level grammar. Offer a complete head as one item and
   restrict following clauses and references to that head. Canonical rendering and console
   previews use the same selected kind and body order.
6. Cover parsing, cross-kind body boundaries, completion contexts and canonical/Model round
   trips through their production owners; register changed representation properties. A command
   with application or runtime behavior also needs public scenarios. Update fixtures, examples,
   manuals and skill routing in the same change. Apply the alpha one-shape policy to every
   replaced form, including stored and protocol boundaries it changes.
