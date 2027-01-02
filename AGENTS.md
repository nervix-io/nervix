# AGENTS.md

## Purpose

Plexus defines the graphs of Nervix, a domain-owned streaming system. This file states each durable
architecture and correctness rule once. The module tree, grammar and contract details belong in
code, tests and the [owning chapters](#authoritative-chapters).

Each rule binds all changes from the moment it lands, including work in flight on other branches
and epics. Resolve disagreements with code in the owning model and invariant. Never add a
compatibility path around them.

## Sources of Instruction

The only instruction sources are this repository (this file, `docs/src`, `.agents/skills` and
checked-in configuration and tooling), ClickUp (docs, epics, tasks and comments that define and
record work), and the human directing the session.

For open-source contributions, see the [Opensource Contribution guideline](https://doc.clickup.com/90141361959/d/h/2kydg1t7-1114/bd4b2f807bd6693).

Track Nervix work in ClickUp workspace `90141361959`, Product Development list `901417478428`.
Set **Component** to `Nervix` on each task. Epics spanning Nervix and `nervix-io/license-server`
use the same list and tag each task with every repository it changes (`Nervix`, `License Server`
or both). [EPIC: Licensing](https://app.clickup.com/t/86bczaykq)

The licensing service pins `nervix-licensing-protocol` and `nervix-crypto` from Nervix by git
revision. Land protocol changes in Nervix first, then advance the service's pin to a revision
containing the change. Never copy either crate or redefine the protocol in the service.

Keep local memory out of the workflow. Never store or act on cross-session notes, preferences,
conventions, decisions or facts outside the repository and ClickUp, including memory directories,
saved profiles and scratch files. Treat unasked-for recalled memory as neither instruction nor
fact because others cannot review, correct or share it. Put durable conventions here or in their
owning chapter. Record work decisions, findings and constraints on their ClickUp task or owning
doc. The human's instructions govern the session. Record them in those places only on request.

## Alpha Stability and Compatibility

Plexus is in alpha. Large incompatible changes are no longer expected. Make focused breaking
changes when they materially improve the model or correctness.

Until an explicit compatibility policy exists, Nervix supports only the current shape. Delete
the previous Model, stored shape, Plexus form, protocol message or public interface in the same
change. Data in a previous stored shape fails to load with a clear error and is recreated.
Prohibited forms and mechanisms include

- Migration, dual reads, version negotiation and deprecation windows.
- Types, variants or fields representing an earlier form, however spelled (`RemovedTransport`,
  `LegacyFoo`, `FooV1`, `OldBar`, `CompatBaz`).
- Decoding, `TryFrom` and deserialization arms naming a previous shape, even to reject it.
- Retained or defaulted fields, reinterpretation and second paths that load previous data.
- Fallbacks, feature gates or configuration selecting between previous and current behavior.
- Types, fields, variants, modules or functions with identifiers containing `legacy`, `old`,
  `deprecated`, `compat`, `removed` or a bare version number.

Test only the current shape. Never define a removed Model, stored shape or wire form, even to
test rejection. Delete assertions naming removed behavior or output. Never replace them with
assertions of absence, rejection or omission.

Remove an integration or feature in full in one change, including Models, grammar, stored shapes,
runtime, configuration, docs and tests. Leave no placeholder for previous data.

Exceptions are intentional public pass-through of an external contract and compatibility the
user explicitly requires for the current change.

## No Regressions

Changes must leave all properties outside the requested change at least as good. This covers
behavior, correctness, guarantees, failure handling, performance, latency, resource use and
bounds, the number, size and layout of writes, stored data and transmissions, observability and
operability, including internal and unobserved properties. Requested changes and removals follow
[Alpha Stability and Compatibility](#alpha-stability-and-compatibility).

- No regression is acceptable, even temporarily, as a trade-off or known limitation, or in a
  port, refactor, move, extraction or migration. Size, scope and the target design are no
  exceptions. No task, epic plan or PR can redefine a degradation as a purpose to ease another
  goal.
- A replacement preserves all properties, including those tests miss. The PR names those
  properties and how they were verified. Extend a target that cannot express them.
- Fix each regression in the change that introduces it, before landing or calling the task
  finished. Follow-ups, comments, known-limitation notes and documentation never substitute
  for a fix.
- Fix existing regressions or record them as ClickUp defects. Never build on, extend or widen them.
- If preserving one property appears to degrade another, stop before writing the change and
  report the conflict to the human directing the session.

## Architecture

### Layer order

Each layer may name only layers inside it, from innermost outward.

1. **Primitives.** Self-contained structures and conversions that name nothing in Nervix,
   including `nervix-primitives` for all [execution-sensitive primitives](#execution-sensitive-primitives).
2. **Connector declarations.** The driver-free declaration contract
   (`nervix-connector-declarations`) and each connector's driver-free declaration crate under
   `crates/connectors/<name>/declarations`. Vocabulary, language, engines, decisions, data plane,
   control plane and edges may name these crates. Connector driver implementations stay in engines
   and infrastructure and are named only by the server. The [Connector crates](#connector-crates)
   section defines what each declaration owns.
3. **Vocabulary.** Models, names, timestamps, branch keys and node references.
4. **Language.** Plexus lexing, parsing, completion and lowering to Models. Only the language
   crate, formatter, client tools and session adapter name the parser. Other layers consume Models
   where their boundary permits them.
5. **Engines and infrastructure.** The expression VM and frontend, UDF and WASM hosts, wire
   codecs, connector contract and driver crates, consensus, interconnect, gossip, state and resource
   stores. Callers drive engines, which make no graph decisions.
6. **Decisions.** Registry validation, placement, scheduling and planning. Use synchronous pure
   functions with typed inputs and outcomes, no Tokio types, locks or shared maps in signatures,
   and unit tests directly over those inputs.
7. **Data plane.** Per-node execution of relays, branch-local processor tasks, the connector host,
   materialized state and acknowledgement tracking. Apply decisions and execute plans.
8. **Control plane.** Transactions, domain lifecycle, schedule application, observation,
   subscriptions, resources and cluster coordination.
9. **Edges.** Session service, HTTP endpoints, cluster API, metric exposition, web console and
   client tools.

Test and benchmark harnesses may name any layer. Product code never names them.

Convert once at each boundary from text to Model to validated node to execution plan to running
tasks. Each type carries its stage's guarantees. The data plane never reads a `Model`. Reuse one
typed key per identity.

Open each crate and layer module's `//!` documentation with its layer and three lines stating
what it **owns**, may **depend on** and **must not know**. These lines must suffice to review
ownership. State the target contract and name any contradiction and the layer it violates.

### Language pipeline

- Lex and parse Plexus once into structured public semantic Models consumed directly by the
  compiler. Keep spans and recovery state in parsing and diagnostics. Prohibit a second public
  AST, raw expression fields, raw executable Plexus in public or persisted Models and runtime
  parser adapters. Keep connector configuration raw only for intentional public pass-through.
- Derive completion from the composed top-level grammar's expectations. REPLs and clients never
  merge independent feature-parser suggestions.
- Statement families own their grammar. Implement shared lexical and grammatical concepts
  once. Use focused shared parser primitives for semantic reference kinds and repeated patterns.
  Prohibit ad hoc word parsers and duplicate statement-local grammar.
- Define keywords and type literals as shared case-insensitive tokens. Original spelling may
  survive for diagnostics. Prohibit undeclared words and grammar-local string matches.
  Compose multi-word logical keywords as single parsing and completion units.
- In client `CONFIG`, `INGESTOR`, `EMITTER` and `QUERY`, protobuf `CONFIG`, emitter `PROPERTIES`
  and closed emitter `VALUES`, match and complete Nervix-defined Plexus-word names as shared
  lexer tokens in their exact lower-case spelling without quotes. Diagnose an invalid name at the
  name itself. Use quoted strings for permitted external or operator-defined names, such as Kafka
  driver properties, HTTP `secret.<name>` names and Iceberg's `oauth2-server-uri`. A new setting,
  block or closed set of names ships with its declaration, the shared lexer tokens for unquoted
  names, parse and completion conformance tests, and its manual.
  [Names inside option blocks](docs/src/architecture.md#names-inside-option-blocks)
- Use underscore grammar labels (`field_name`, `string_literal`) and space-separated,
  human-readable completion labels for composed keyword phrases.
- Compose each `CREATE` head from shared tokens and vocabulary as one kind phrase that selects
  its own grammar and Model. Prohibit kind selection in generic statements through `TYPE`,
  `FROM <KIND>` or grammar-selecting `FORMAT`. Exclude unsupported combinations in the kind
  grammar before registry validation. Put alterable properties in the body with matching `ALTER`
  operations. Kinded `ALTER` repeats the stored kind. Addressing statements name just the Model
  kind unless the kind is part of the identity, as for wire schemas. Connector heads name the
  connector and entity even for a single entity. Client heads name the connector. The chapter
  owns these rules, existing body formats and the checklist for adding a kind.
  [Statement heads and body properties](docs/src/architecture.md#statement-heads-and-body-properties)

### Control plane and runtime

- Models and execution-graph configuration are strongly persisted control-plane state. Records,
  batches, payload attempts, handoff state, ACK guards, ACK tokens and ACK maps are in-memory
  hot-path state, never persisted. Selected execution state may use node-owned snapshot or
  replication mechanisms.
- Execution state that a node snapshots, replicates or moves never lives only in memory: a node
  stores a revision before it offers it to another node, and every copy it keeps for another node
  (a replica's checkpoint, a prepared handoff or forced recovery, a Kafka start offer or seed, an
  ingestor layout's projected checkpoint) lives in its state store. A copy crosses the interconnect
  as a stream of bulk chunks, read from the store or from a save the sender already holds and
  written to the receiver's store as each chunk arrives, so no side reserves memory for the whole
  copy; only a node that decodes a copy, to run its unit or to project or apply it, reserves the
  copy's exact size, once, before it reads the copy. [Cluster
  Interconnect](docs/src/interconnect.md#membership-consensus-and-bulk-transfer) owns the transfer.
- The registry validates domains, references, schemas, branches, capabilities and execution
  contracts before a graph becomes active.
- Apply every statement in a model run to its candidate Models in written order, checking each
  statement's own targets as it applies. Only a completed run supplies Models to the graph
  builder. Build and validate the graph from the result of that run. A resource or reset step ends
  the preceding run, so each run that can publish and run receives its own graph verdict.
- A change that passed validation commits, and nothing after the commit fails it on a node:
  everything after the commit is scheduling and connector behavior. Whatever is structurally wrong
  is found before the commit, a WASM module and every plan and program included. An external
  system that does not answer never fails a committed change; it is the entity's transient error,
  which the entity retries. Placement after the commit belongs to the scheduler, which starts the
  new instance and then removes the old one. A check that can run before the commit moves there,
  and a check that runs after it and can fail the change is removed, never added. An existing one
  is debt recorded on ClickUp, never extended or copied, and a test never injects a failure into a
  step that cannot fail after the commit.
- Gossip carries only membership-scoped state: identities and endpoints, prerequisites, admission
  verdicts, cluster parameters, termination and subscription interest. Application progress stays
  in one incarnation-bound local record and travels by typed interconnect reports and queries;
  no per-command or per-revision progress fact becomes a gossip key. An application revision barrier
  judges progress only from its local record, received reports and query replies, under its fixed
  revision, deadline, leader tenure and required-incarnation checks. Availability determines its
  participants, never their readiness.
- A membership event reports only a node joining, leaving or changing incarnation. A live-state
  key-version change still refreshes interests, prerequisites and routes without offering a
  membership event. Every server notice carries its semantic kind, and clients and bindings route
  notices by that kind; notice text is display-only.
- A typed command outcome travels as tables of the session protocol, never as JSON or another
  document inside a string field or a string cell. The command's text and JSON messages are
  projections of that one value, and clients and bindings read the typed value, never its rendering.
- Branch runtime ownership and its relation to scheduling are defined in
  [A branch owns its runtime](#a-branch-owns-its-runtime).
- Server endpoint definitions and their ingestors' seats form one immutable host-and-path
  publication. A request resolves it once, and a WebSocket connection keeps its route, the seats on
  it and its signaling protocol. An ingestor's seats last as long as the ingestor is installed on the
  node, as its quiesce does, never only as long as one copy of it. The copies take the seat in turn,
  so a connection goes on with the next copy. Between two
  copies a stand-in has the seat and admits only into the quiesce, whether a pause holds it or not:
  a request or frame reaching the stand-in, or still holding the ended intake, follows the mode, and
  what the mode keeps reaches the next copy only through the quiesce, oldest first. An ingestor that
  a statement drops or replaces with another entity, that its node no longer runs or whose domain
  stops ends its seats, so retained routes reject further intake and never reach a replacement
  ingestor; a request admitted before that ending may finish through the intake it borrowed. A copy
  that the node's termination cuts off leaves no stand-in. An ended seat, or an ingestor
  dropped while its quiesce held the payload, has no part in an answer the route's other ingestors
  can give; a quiesce that a stop ended refuses in full. A frame waiting at several ingestors is
  called off at all of them or at none. A connection goes on only while what it opened under stays
  unchanged: the address, the signaling protocol and whether its frames are answered. When one of
  these changes, the connection closes with 1013 at its next frame, which no ingestor takes. An
  ingestor that goes on has another seat by then, so a client that connects again at once finds it
  there. A frame that no ingestor takes and no answer reports closes its connection, during
  signaling too. A pause holds new intake through the quiesce alone, never through the domain's
  clock.
- An ingestor unit's quiesce, with what its `ON QUIESCE` mode kept, lasts as long as the node runs
  the unit, never only as long as one copy of it, for every connector. The end of a hold ends the
  pause alone. What was kept is delivered before anything read after it, oldest first, by the next
  copy too. An unchanged push listener the next copy can reuse has one reader at a time and keeps
  taking input under the original pause mode through the handoff. Close a changed subscription
  before starting its replacement. A drop, a stop, a shutdown or a unit that leaves the node ends
  the quiesce and reports how many payloads it still kept.
- Every server-side runtime entity that binds a configured listening port runs on every live node,
  with a listener independent of leadership and placement that stays present across every cluster
  event: leader changes, node joins, node restarts and recovery.
- Every public listener enforces its declared
  [listener bounds](docs/src/node-settings.md#listener-bounds), node capabilities logged at startup
  and shown in `DESCRIBE CLUSTER`: a connection ceiling, request-head, TLS-handshake and idle
  deadlines, keepalive, and body and message caps. Graph endpoint WebSockets use the committed
  cluster frame and message limits. HTTP body storage and endpoint WebSocket frame and message
  allocations reserve in Data as new work from a source before they hold payload bytes.
  A listener waiting for Data pauses its read and the deadline that
  would expire while the client waits for the node. Protocol size limits still produce a typed
  refusal. The listener bounds document the transport buffers covered by their own size and
  concurrency limits. An accept failure never stops an accept loop, the interconnect's included,
  and a node-local one waits the declared pause.
- A consensus append-stream adapter consumes the caller's first request before attempting peer
  admission, so the caller's retry and cancellation gates also govern immediate failures. Leading
  empty probes use management capacity, where an unconfirmed first-data prefix is checked before
  data admission within its ordered append stream's own idle bound, `raft-append-idle-bound`, a
  Raft protocol timer that also bounds the open stream's progress and never a transport deadline;
  a rejected or incomplete prefix ends that input with its exact result. Admitted requests are
  submitted intact exactly once on their owning path, later empty commit updates share the data
  stream, and ended input opens no transport.
- Connectors adapt external systems at explicit data-plane boundaries and never weaken internal
  schema, branch, error or sensitivity rules.

### Client sessions and tools

- A client restores a subscription or domain clock only while it still wants that observation.
  During restoration, a typed refusal that the domain or relay is gone or that the relay changed
  ends the observation exactly as a server ending would. A temporary refusal keeps it interrupted
  until the condition carried by the typed result permits another attempt. [Restoration And
  Bounded Consumers](docs/src/client-session-protocol.md#restoration-and-bounded-consumers) owns
  these outcomes.
- The CLI selects its exit status from the typed disposition or error context. A completed run
  returns 0, a definitive failure 1, and invalid arguments 2. A command or upload whose outcome
  is uncertain returns 3 and prints its original execution reference or upload identity. A
  completed backup whose archive could not be downloaded returns 3 with its execution reference.
  Cancellation of a command before admission returns 130. A successful exit from an interactive
  or streaming observer returns 0. [Exit Status](docs/src/client-tools-cli.md#exit-status) owns
  the mappings.

  [Cluster User Management](docs/src/cluster-user-management.md) owns the directory authority,
  immutable account identity, session cutoff, redaction, and FIPS boundary rules;
  [Cluster Users](docs/src/cluster-users.md) owns the operator walkthrough.

### Cluster users

- Cluster user management lives in one persistent consensus directory with equal cluster-wide
  administrative authority across all domains and no data-plane awareness. Changes commit through
  ordinary Raft; no separate revocation protocol, lease, or poll exists.
- Anchor ownership of cluster work (command executions, replicated transactions, restore
  executions, resource upload namespaces, backup downloads, and credential sessions) to the
  monotonic immutable `UserAccountId`, never to `UserName`. Deleting a user removes its record,
  credential, and labels atomically; reusing a deleted name allocates a fresh `UserAccountId` that
  never inherits prior ownership.
- Initial provisioning (`InitializeUserDirectory`) commits one permanent
  `UserDirectoryBootstrap::Initialized` transition when the directory is empty. Once initialized,
  startup password settings never recreate a deleted initial login or overwrite existing accounts.
- Authenticate every client and console transport once through `src/application/authentication.rs`,
  bound to `(UserAccountId, UserName, CredentialRevision)` via `CredentialSessions`. Check password
  profile bounds before PBKDF2 work behind the password semaphore, keep unauthenticated refusals
  uniform across missing, disabled, and wrong-password attempts, and publish local session
  revocation atomically with both log application and snapshot installation. Guard admissions and
  protected outbound frames with `while_current` and wake idle or backpressured callers on
  `revoked()` with `SessionEnding::AuthenticationRevoked` without revealing why credentials changed.
- Keep user passwords out of persisted state, REPL and console history, diagnostics, autocomplete,
  `SHOW CREATE USER` (`<redacted>`), logs, and metrics, and zeroize temporary credential buffers.
- Every change adding a command, credential writer, user-bearing consensus/archive record,
  observer, or session transport must follow the
  [Contributor Checklists](docs/src/cluster-user-management.md#contributor-checklists).

### Client host bindings

- A host-language binding is a Rust crate on its host's Rust binding library: pyo3 for Python,
  magnus for Ruby and `jni` for the JVM. Each calls the shared host runtime over the Rust client.
  The C ABI serves C and C++ only; hand-written ctypes, Fiddle, Foreign Function and Memory or
  cgo declarations of that surface for another host are a change to reject.
- Beside its conformance probe, a host binding ships a suite in its host's standard test framework
  under `tests/client_conformance/<host>/suite` and a guide chapter under the [Client
  Libraries](docs/src/client-libraries.md) index. The suite has a boundary tier that needs no
  cluster and a cluster tier on one and three nodes, registers every test in
  `tests/client-suites-inventory.toml`, and references the binding's whole public surface under
  `just validate-client-suites`. The guide keeps the section order every guide shares, and every
  code block in it is an include of an anchored suite test.
- A public surface change reaches the suite and guide of every host that exposes it in the same
  change, and a Python surface change updates the typed stub `nervix_client.pyi`. Host how-to
  lives in its host's guide and never returns to the [Rust Client
  Library](docs/src/client-library.md) chapter.
- A new binding or probe ships with its conformance-ledger row, its one- and three-node examples
  in all three core conformance outlines, its registered Bolero batch property and the
  `client-conformance` PR label; a new host or binding also ships its suite and guide. [Client
  Host Bindings](docs/src/client-host-bindings.md) owns the boundary, qualification, suite and
  guide contract.

### Connector crates

Every external integration is its own crate under `crates/connectors/` implementing the ingestor
contract, the emitter contract or both from `nervix-connector` in `crates/connector`. [Connector
Crates And The Connector Contract](docs/src/connector-contract.md) owns the contract and its
[hygiene](docs/src/connector-contract.md#connector-hygiene-standard) and
[delivery](docs/src/connector-contract.md#connector-delivery-standard) standards with their review
checklists.

- A connector is an engine the host drives. The host, the server's data plane, owns task lifecycle,
  branch routing, acknowledgement tracking, quiesce, retry and flush cadence, buffering, metrics and
  events; the connector owns its driver, configuration interpretation, header semantics and
  per-record outcomes and decides nothing about the graph. It reads no Model, only its typed plan:
  connector declarations (`nervix::connector(declaration)`) stay driver-free so vocabulary,
  language, decisions, console and CLI read them directly, while the decision layer, vocabulary,
  language and connector declarations name no connector implementation crate, which the compiler
  refuses through `nervix::connector(implementation)`. The server, the composition root and the
  only crate that names every connector implementation, converts each vocabulary plan once into the
  connector's own plan. [Plans and the composition root](docs/src/connector-contract.md#plans-and-the-composition-root)
- Ingestors and emitters share one lifecycle. `open(plan, host)` is the only constructor of a
  connector crate's entity, and the host opens each instance once and keeps it across failures:
  `resume` acquires or repairs its transport, `suspend` stops using it, `verify_entity` checks a
  provisioned entity, and `close` ends the exact instance, once an emitter has answered `finish` for
  what its client still holds. The host publishes each instance's readiness on both sides. Client
  producers and consumers are server-owned entities that follow the same lifecycle: a producer opens
  through the ingestor composition path as a request connector and hands each batch to the request
  intake HTTP and WebSocket endpoints share, and a consumer opens through the emitter composition
  path.
  [One lifecycle on both sides](docs/src/connector-contract.md#one-lifecycle-on-both-sides)
- What the host must know to run an entity is declared once beside its capabilities and read
  through its `KIND` by one composition path on each side: whether every node runs it, the loop
  that drives it, when an intake leaves its group, a paced entity's first poll and intake batch,
  its use of the node resolver, the input an emitter takes and its instancing. No start plan,
  composer or host loop decides any of it again, and no entity declares a refusal for a full node:
  every intake waits for its place. [Declared host
  policy](docs/src/connector-contract.md#declared-host-policy)
- Every connector component reaches its node only through its host handle: an ingestor or emitter
  through `IngestorHost` or `EmitterHost`, which the host hands to `open` and to every ingestor
  `resume` and read, a pooled client through `PooledClientHost` and a partition inspector through
  `PartitionInspectorHost`. The resolver, the bounded executor, the outward TLS policy, the
  pooled client, status, readiness, recorders, the end of the instance and an entity's own
  services (domain offsets, a compiled signaling protocol) are typed services of the handle. A
  plan or connector configuration carries configuration only, never a service, and no connector
  crate defines an interface for the host to implement: a pooled client implements the contract's
  `PooledClient`, the host opens and leases it, and its emitter takes the lease through
  `EmitterHost::pool`. A connector declares the services its code reaches in a
  `nervix::host_services` source contract, and a refused service is a typed `HostServiceError`
  beneath the step that needed it. [Host handles and declared
  services](docs/src/connector-contract.md#host-handles-and-declared-services) owns the services
  and the pooled-client service.
- Models, plans and runtime composition nest connector, then entity. Every entity, a second one
  included, has its own plan variant and concrete connector type; no mode flag or shared private
  mechanism replaces an entity boundary. The type declares its vocabulary kind
  (`IngestorConnector::KIND`, or the emitter's `KIND` and object-safe `EmitterLifecycle::kind()`)
  and exposes its connector's `ConnectorDeclarations::DEFINED_NAMES` alongside pooled clients and
  partition inspectors; the composition root asserts plan-to-implementation kinds and declaration
  identity at compile time.
- Every connector declares its client keys and driver pass-through, emitter `PROPERTIES` names and
  closed `VALUES` names once in its driver-free declaration crate through `ConnectorDeclarations`
  (`ConnectorDefinedNames`), stating empty kinds explicitly (`&[]`). The declaration supplies
  each key's owner and written form. The parser and Models reuse that declaration.
  Every remaining connector and entity fact a statement can name lives in its vocabulary
  declaration: reference kind, external locator and name rule, ordered options and required
  choices, delivery and publishing modes, quiesce, header model, typed metadata, envelope clauses,
  batching, transfers that can break partway, bounds and waits. Registry, planning, completion,
  console, CLI and documentation also consume the declarations. The host executes their typed
  projection in the plan. No reader keeps a second case table or default, and
  the registry names no connector driver crate
  ([Entity declarations](docs/src/connector-contract.md#entity-declarations) owns the checklist).
- Plexus writes only the modes each entity declares, with `MODE NO ACK`, `MODE ACK SEQUENTIAL`,
  `MODE ACK PARALLEL MAX <n>` or a request-response `MODE ACK` as appropriate. An emitter entity
  whose write completes synchronously in process (such as `PROMETHEUS EXPOSITION`) may declare no
  publishing modes (`publishing_modes: &[]`) and omit `MODE`; its typed execution plan explicitly
  carries no reopen policy (`EmitterReopenPolicy::None`), never a hidden retry default, and the
  host accepts no reopen policy only for an entity that declares none. Transport levers
  are entity options, not mode variants. External locators are string literals validated by the
  entity and sent with their spelling intact; Nervix references stay typed identifiers.
- Every connector client declares its `CONFIG` keys, types, presence/defaults, confidentiality,
  file roles, readers and Nervix or driver ownership in its connector's `ConnectorDefinedNames`.
  `CREATE` and `ALTER` validate Nervix-owned keys and run available network-free driver checks
  before storage; only declared driver pass-through remains raw. Connector implementations read
  client settings only through `ClientConfigReader` and their declared `ClientConfigKey` constants
  (which apply declared defaults in one place and are enforced by
  `nervix::undeclared_client_config_read`), never by literal key name or raw
  `ClientConfigEntry::key` inspection, and map emitter `PROPERTIES` and closed `VALUES` directly
  from their declared names without local name tables.
- Connector names come from `ConnectorKind`'s display and entity names from their declarations, and
  every label and prefix (configuration errors, transports, metrics, logs, dataflow identifiers,
  `DESCRIBE`) derives from them, with no other spelling or case table; external protocol and
  pass-through names keep their contract. Use ingestor and emitter for transport boundaries, never
  sink or source in that sense.
- Errors keep typed causes (`thiserror`, `error-stack`) until the reporting boundary, never driver
  `Display` text or free-text reasons, and no `nervix::error_boundary` claims a record rejection the
  path does not perform.
- Every failed external answer has one [connector outcome](docs/src/connector-contract.md#failure-and-observation):
  record rejection, transient failure or misconfiguration. Classify at the transport boundary
  from the entity's declared table, or, where the entity declares that its statement writes the
  table, as HTTP's `ON RESPONSE` arms do, from the statement's arms alone, with no fixed table or
  fallback beside them. Preserve typed codes and declare any required text match.
  Use the contract's [typed local rejection helpers](docs/src/connector-contract.md#typed-local-rejections)
  before sending a record the connector cannot publish.
- Route [back-off hints](docs/src/connector-contract.md#back-off-hints) through the shared parser
  and host policy. Only a transient failure can use one, within the emitter's retry maximum or
  the paced ingestor's poll interval. A visible misconfiguration follows the same configured
  backoff growth, without a hint.
- Use the [shared retry cadence](docs/src/connector-contract.md#retry-cadence) for ingestor resume,
  read and acknowledgement failures. Derive driver retries from the declared policy or turn
  them off where the driver permits it. Declare any driver retries that remain and their bounds.
- Declare [row-store encodings](docs/src/connector-contract.md#row-store-encodings) for scalars
  and nested values. Write each value exactly in the store's native representation or reject
  its row before writing it, naming the field.
- Declare each side's [header model](docs/src/connector-contract.md#header-models) in the
  vocabulary. The declaration owns order, repeated names, name matching and value types.
  The registry refuses repeat literal writes where the model keeps one value per name.
- The host records every external interaction it owns through the connector-interaction metric
  families, once at its typed outcome boundary. Connector crates report transport-specific facts
  through a declared event or a typed host-handle `record_*` method and name no metrics types. A new
  family joins the node's metric store with vocabulary-derived labels, declared buckets, windows
  and bounds, and its `source:` or `destination:` projection in `DESCRIBE`.
- Every publish, window or batch, header and metadata mapping and acknowledgement path has unit
  coverage through its production owner, and every connector-owned encoding or encoded-size measure
  a registered, bounded Bolero property (shared implementations keep theirs with their owner).
  Generated grammar and completion conformance tests read the entity declaration; every declared
  runtime capability has a registered public scenario, checked by
  `just validate-connector-capabilities`. The generated capability matrix is checked against the
  declarations by `just validate-connector-matrix`. Unit tests never replace required scenarios
  or concurrency evidence.
- Every buffer between transport and host is declared in the entity's `DeclaredBounds` with its name,
  capacity and overflow and [who counts its
  bytes](docs/src/connector-contract.md#counting-what-a-buffer-holds), and every network wait with
  what ends it, unbounded ones included. A buffer nobody measures is declared so, and no report or
  metric shows it as empty. A change adds no unbounded buffer and no wait only the host's stop ends,
  and an existing one stays declared unbounded until bounded. Client deadline keys (`timeout_ms`,
  `connect_timeout_ms`) keep their one contract meaning and are read through `ConfiguredDeadline`,
  no thread-parking driver call runs on an async worker, and every deadline key an entity's waits
  name has its `STALLED PEER` scenario in the capability inventory ([Bounds and
  deadlines](docs/src/connector-contract.md#bounds-and-deadlines)).
- A connector loses, duplicates or stalls nothing beyond its declarations. An ingestor entity declares
  the position class and acknowledgement confirmation its transport gives, and `acknowledge` returns
  only once that confirmation arrives, so progress, drains and handoffs wait for the transport. A
  cancelled read returns every message it took, and a payload the codec refuses is consumed as a
  decode rejection, offered to the ingestor's own error arms, never presented again. Every emitter
  implements `finish` for what its client holds, by the host's deadline, and a brokered `MODE ACK`
  emitter awaits its broker through the shared `ConfirmationWindow`, so a retry never resends a
  confirmed record. An emitter entity whose transfer can break partway declares it with its
  transfer unit, modes and client transports, its connector reports what such a transfer wrote, and
  only the statement's `ON LOST IN FLIGHT` settles that, never a fixed rule ([Transfers that break
  partway](docs/src/connector-contract.md#transfers-that-break-partway)). A delivery defect is fixed
  red first: a public scenario through the real transport and, for an interleaving, a Shuttle check
  over the production owner.
- Before closing a connector epic, review landed parallel work against both standards and record
  evidence and compliance tasks on ClickUp. Check coverage of host interactions, typed outcomes and
  event reporting, metric ownership, labels, declared constants and inspection placement. A connector
  change keeps the contract chapter, the relevant manuals and the ratchet current in the same
  change. `just ratchet` and the clock-boundary check treat connector crates as data plane.

### Execution-sensitive primitives

`nervix-primitives` (`crates/primitives`) selects execution-sensitive primitives for ordinary,
`shuttle`, `loom`, `turmoil` and diagnostic `deloxide` builds. It sits below vocabulary and exposes
operations independent of their backend. `just validate` and `just validate-ci` run
`just validate-primitive-boundary`, `just validate-execution-mode-dependencies` and
`just validate-execution-mode-conflicts`. Clippy resolves re-exports, so it prohibits only types
and operations, with import paths checked separately. See the surface, observations and permitted
real primitives in [Execution Primitives](docs/src/execution-primitives.md).

- **Boundary imports.** Use these named imports across authored Rust, including tests, harnesses,
  benchmarks, examples, macros and `tools/nervix-lint`. Exclude Cargo build output. Confine
  reimported aliases and reject root globs.

  | Operation | Boundary |
  | --- | --- |
  | Atomics, `Ordering`, `fence` | `sync::atomic` |
  | Shared ownership, async synchronization, waker registration, cancellation tokens | `sync` |
  | Thread-blocking locks with `parking_lot`'s interface, condition variables, barriers, one-time initialization, synchronous channels | `sync::blocking` |
  | Tasks, cooperative budget, task tracking | `task` |
  | Timers and monotonic instants | `time` |
  | Sockets | `net` |
  | Runtime | `runtime` |
  | Channel streams | `stream` |
  | Atomic reference publication | `publication` |
  | Concurrent maps and queues | `collections` |
  | Threads and thread-local storage | `thread` and `thread_local!` |
  | Deadlock detection | `deadlock` |
  | Async tests, mains and select | `#[nervix_primitives::test]`, `#[nervix_primitives::main]`, `nervix_primitives::select!` |

  Use triomphe `Arc` by default for Nervix-owned state. Confine `StdArc` and `StdWeak` to weak
  references and external APIs that require the standard type.

- **Backend exclusions.** Prohibit equivalent `std` (`Arc`, `Weak`, locks, threads, `Instant`,
  sockets included), `core`, Tokio `sync`/`task`/`runtime`/`time`/`net` and their attributes and
  macros, Tokio Util `sync` and `task`, Tokio Stream, Turmoil `net`, `futures` channels, locks,
  executors, atomic waker, `select!` and abort handles, Shuttle and Loom primitives, Shuttle
  wrappers, Deloxide locks and detector, and `parking_lot`, `dashmap`, `concurrent-queue`,
  `arc-swap`, `triomphe` and `atomic-waker`. This includes renamed, grouped, qualified and
  globbed imports, renamed `std`, `core` or `sync`, aliases, macros and inactive `cfg`.
  Only `nervix-primitives` depends on libraries whose families it selects. No tracked or new
  manifest renames a governed crate. `Duration`, Tokio I/O traits and filesystem, process and
  signal modules, and pure Tokio and `futures` polling combinators stay real in every mode.
- **Resolution and clocks.** Resolve names through the node's `nervix-dns` resolver. Reject
  `tokio::net::lookup_host` and `ToSocketAddrs`. The boundary's own lookup is Turmoil-only.
  UTC and physical deadlines keep the owners in `scripts/check_clock_boundaries.py`. Logical
  deadlines use the domain clock's coordinate. Only elapsed-time tests enable `test-util`'s
  paused clock.
- **Execution.** Run CPU work through `nervix-execution` with a memory charge, in one of its
  forms. Small bounded work runs inline on the async worker. Work that can yield runs on the
  async worker in cooperative units (`COOPERATIVE_UNIT_BYTES`, `COOPERATIVE_UNIT_ITEMS`) with a
  yield between them. Data-plane and interconnect work that cannot yield runs behind the data-path
  semaphore, one permit per CPU, unbounded operator code (UDF, JAQ, ONNX and WASM state render)
  included; a job sized by its input runs inline up to `INLINE_JOB_BYTES` and behind the semaphore
  above it. Heavy control-plane work that cannot yield, such as compiling for a statement,
  inspection captures and restore conversions, runs behind the control semaphore. Password
  hashing uses one password permit. Operator files, non-consensus database calls and probes that
  may never return use the blocking runtime directly. Connector calls use one node-wide FIFO
  semaphore. Consensus uses one ordered lane with runtime capacity protected alongside the
  semaphores. Wait without a thread, run admitted CPU work on a protected blocking thread and check
  `Cancellation` between bounded units. Pin or disable embedded parallelism when the executor owns
  it (ONNX Runtime threads, WASM parallel compilation).
- **Backpressure.** A CPU semaphore is FIFO with no queue or waiter cap. Semaphore and memory
  admission apply backpressure to all work, including requests. While
  waiting, the owner holds back input, honors its own limit (statement deadline, request
  lifetime, shutdown, new quiesce) and keeps or re-decides the work. Admission fails only for
  work exceeding the entire class or closed executor admission, treated as the owner's own stop.
  Only a cluster disruption may lose work.
  [Planned operations cost backpressure, never data](#planned-operations-cost-backpressure-never-data)
- **Memory admission.** Admit the full working set before spending and while holding none of
  that budget. Work in motion reserves in the node's total by its kind (`DataKind`); other memory
  is charged to a class. A queued charge of a class takes each freed byte, and a request of the
  total waits for its whole size, so holding a partial charge while waiting can deadlock. Wait for room until the owner's limit, such as the caller's deadline, and refuse
  only an impossible size immediately (`AdmissionError::ExceedsBudget`). Use one charge or
  `Executor::within_allowance` for that class, with all steps drawing from it without waiting or
  failing for memory. `try_reserve` and `Reservation::try_grow_to` serve optional extras only,
  such as caching or rows after the first on an inspection page. A miss skips the extra (leaving a
  continuation for a short page) and never reruns an operation within an allowance. Release all
  holdings before admitting a larger or newly known size, such as from a descriptor naming
  bodies. Synchronous work that outgrows its charge reruns via `Executor::run_growing`.
  Give the stream's Transfer charges back before waiting for Data to decode a staged copy.
  Account for retained inputs when admitting the next working set. Derive sizes from actual work
  (such as lengths supplied before bytes) and the spending owner's charge rule. Keep derived
  invariants executable and use bounded units and backpressure when size is unknown.
  [Panics and recovery](#panics-and-recovery)
- **Dispatch permissions.** The executor dispatch owner uses `task::spawn_cpu` and
  `task::spawn_blocking_on`. It uses `task::spawn_blocking` for ordinary I/O and admitted connector
  jobs, with the consensus lane using the selected blocking primitive in modeled builds. No
  file gets `block_in_place` by default. For any other `spawn_blocking` or `block_in_place` use
  or `thread::{spawn, Builder, scope, spawn_detached}` or `unmodeled::thread::Builder` use, list the
  exact items, file, owner, reason to bypass the executor and work bounds in
  `crates/primitives/blocking-permissions.toml`. Include thread count and lifetime. See the
  replacement of memory classes and `spawn_blocking` ownership in
  [Node memory and CPU](#node-memory-and-cpu).
- **Unmodeled permissions.** Take real primitives outside every model from
  `nervix_primitives::unmodeled`. In `crates/primitives/unmodeled-permissions.toml` record the
  exact file, items, owner, why the primitive must be real and what remains unverified. The real
  thread builder needs both permissions. Permitted uses include runner statistics, threads a
  model never runs, once-initialized process state, external API types and observation without
  scheduling. They never carry the protocol, select its branches, supply wakeups or order
  assertions. The browser console uses `unmodeled::futures` for its `futures` channel, `select!`
  and abort handles. Both permission checks include tests, models, harnesses, `cfg(test)`,
  inactive branches and authored macros. Reject unlisted uses, unused entries, nonexistent
  items, and directories, globs or ungoverned files as entries.
- **No ambient atomics.** The model execution constructs selected atomics. Never place them
  directly or indirectly in `static` or `thread_local!`, or build them in a const context
  (unsupported by Loom). Put process-wide state on its lifetime owner, such as a node service or
  Raft network. Keep unit-test counts per thread and state outliving all tests and models in
  permitted real atomics. The boundary's own statics use real atomics except a shared queue with
  Shuttle-checked selected atomics compiled only in a `deloxide` build.
- **Mode selection.** Use features only. Reject bare `loom`, `shuttle`, `turmoil` or `deloxide` in
  `cfg` predicates and `--cfg` in recipes, Cargo configuration, workflows or build scripts.
  Only Turmoil recipes pass `--cfg tokio_unstable`. Only the synchronization analysis driver
  sets `nervix_lint`, which selects no mode and gates only `nervix::` contracts and lint levels.
  A pair of mode features fails compilation naming both. `cfg(test)` never selects a mode.
  Unsupported operations fail compilation without real fallback. Modeled primitives outside their
  model fail test configuration. Loom models atomics, threads and thread-local storage only.
  Loom-only model code may also use real shared ownership and permitted unmodeled primitives.
  Shared ownership is real in every mode, so claims cannot rely on reference-count ordering.
  Model checkers simulate no network. Creating a Tokio socket inside a Shuttle check panics.
- **Deloxide.** Diagnostic only. It replaces only thread-blocking locks and their condition variable,
  preserving supported semantics such as nonwaiting `Debug` and exact notification wake counts.
  Unsupported operations fail compilation. Install once through `nervix-deadlock`'s diagnostic
  run after signal registration and before tracked locks or runtime workers exist. Earlier
  tracked locks panic. Never reinstall or reconfigure.
- **Builds and dependencies.** Mode-owning packages depend directly on `nervix-primitives` and
  forward their mode to it and every workspace dependency owning that mode, using dev-dependencies
  for test-only packages. Build ordinary and modeled suites separately with explicit features.
  Exclude mode-owning packages from workspace `--all-features`. Only `nervix-primitives` and
  `nervix-model-harness` may depend on `loom`, optionally. The boundary selects Loom and only the
  harness runs Loom models and Shuttle checks with optional model checkers. Only
  `nervix-primitives` may depend on `deloxide`, optionally. A simulation harness uses Turmoil
  through its own optional `turmoil` feature. Ordinary graphs with or without defaults exclude
  checkers, simulators, modeled wrappers, detectors, modes and paused clocks. Ordinary builds
  re-export directly with zero added allocations, wrappers, dispatch, locks, refcounts or
  scheduling points. The one exception is the task join: `task::JoinHandle`, `JoinSet` and
  `AbortOnDropHandle` wrap the runtime's own in every build so a join never hands back a panic,
  with one branch when a join completes and no allocation, lock, refcount or scheduling point
  ([Panics and recovery](#panics-and-recovery)). Only modeled and diagnostic builds otherwise
  adapt while preserving library semantics and stating their observations.
- **Targets.** Atomics and shared ownership work in the browser. Other families need `native`.
  Unsupported modes or capabilities fail with the boundary diagnostic first. Vocabulary and
  browser graphs contain no async runtime or network library. Release-image binaries declare
  `nervix_primitives::product_binary!` and fail in modeled builds. A `deloxide` build is
  diagnostic-only and never released. Its sole binary `product_binary!("nervix-server", diagnostic)`
  starts the diagnostic run at startup.
- **Guest exclusion.** WASM guest code, its SDK and guests built on it run inside the user's guest,
  with no mode or source rules. Guests never depend on the boundary. Add new execution-sensitive
  primitives to the boundary before use. Prohibit bypasses.

### Migration discipline

Mechanical moves and behavior changes never share a commit: a move-only commit changes no behavior
and is verified by the build and the existing tests. A port or migration that changes how code works
preserves every property of what it replaces ([No Regressions](#no-regressions)), and architecture
debt only decreases ([the ratchet](#the-ratchet)).

## Authoritative Chapters

Update each affected owning chapter in the same change. Where areas meet, each chapter keeps its
own contract.

- Language-to-Model boundary, statement heads and body properties, kind-preserving alterations,
  addressing identities and new statement kinds.
  [Architecture Overview](docs/src/architecture.md#statement-heads-and-body-properties)
- Parametrization vocabulary, topology and lifecycle, the points where a record gains or leaves a
  branch key, and how these identities travel across layers. [Parametrization](docs/src/parametrization.md)
- Connector crates, shared contract, planning, composition and host ingestor and emitter
  execution. [Connector Crates And The Connector Contract](docs/src/connector-contract.md)
- Compatible-row packing, exact encoded-size boundaries and subdivision, retained payload
  membership and outcomes, observation units and tuning evidence scope.
  [Emitter Batching](docs/src/emitter-batching.md) The connector contract owns the host and engine
  boundary. The Emitters and Schemas And Codecs manuals own public clauses and containers.
- Interconnect code and all node-to-node operations, including application progress reports,
  queries, completion-participant views, peer liveness and exchange deadlines.
  [Cluster Interconnect](docs/src/interconnect.md)
- `nervix-dns`, node and native-client resolver loading, hostname resolution paths, hooks,
  budgets, dialling policy, resolver-selecting dependency features, DNS checks and fixtures.
  [Name Resolution](docs/src/name-resolution.md)
- All client-to-node operations and protocol code, including the session schema, wire crate,
  service and transports, Row encoder, Rust client, shared host runtime and binding crates,
  console and CLI session handling, notice kinds and routing in every client and binding.
  [Client Session Protocol](docs/src/client-session-protocol.md) Update its normative
  [Client Implementation Manual](docs/src/client-implementation-manual.md) when client
  implementation obligations change.
- Binding crates, shared host runtime, host probes, suites and inventory, `validate-client-suites`,
  host guide structure and conformance ledger. [Client Host Bindings](docs/src/client-host-bindings.md)
- Error types, propagation, failure classification and diagnostic reporting at layer or public
  boundaries. [Errors And Diagnostics](docs/src/errors-and-diagnostics.md)
- Consensus durability, replication pacing, log reading and retention, snapshot storage and
  transfer, and the dedicated consensus database.
  [Consensus Storage And Replication](docs/src/consensus-storage-and-replication.md)
- Transaction operation and step impact, affected topology, preview identity and freshness, actual
  engagement, report persistence and inspection presentation.
  [Transaction Quiescence And Impact Inspection](docs/src/transaction-quiescence.md)
- State tables (`SHOW`, `DELETE` and `UPDATE ... STATE <table>`) and every other `StateInspection`
  read (`DESCRIBE LICENSE`, `SHOW OPERATIONS`). Covers per-kind table declarations and accepted
  changes, `WHERE` scopes and ordered seeks, owner routing and origins, sealed value-based
  continuations, typed refusals, bounds and memory admission, sensitivity, WASM guest tables and
  their trust boundary, state changes beside data, cancellation and transactions, `DESCRIBE`
  summaries, and adding readable or changeable state tables.
  [State Tables](docs/src/state-inspection.md) The
  [Client Session Protocol](docs/src/client-session-protocol.md#state-inspection-envelope)
  owns the wire envelopes and [Cluster Interconnect](docs/src/interconnect.md) the page and change
  operations.
- Domain-clock architecture, how domains establish, propagate and consume time, client session
  attachment and following, and receiver node attachment to its authority.
  [Domain Clock](docs/src/domain-clock.md)
- Primitive families, backend selection, feature propagation, target capabilities, authored-source
  scope, permissions, build contracts and API, graph, compiler and execution evidence distinctions.
  [Execution Primitives](docs/src/execution-primitives.md)
- Hot-path state publication, task and branch ownership, control commands beside data work,
  acknowledgement shares and the pass-through or terminal role of every node kind, delivery and
  assignment fences, typed synchronization ratchet and execution contracts, Shuttle and Loom, and
  diagnostic deadlock detection and evidence.
  [Data-Plane Concurrency](docs/src/data-plane-concurrency.md) Update
  `tests/concurrent-map-inventory-ledger.md` for new concurrent maps or changes to their access
  frequency or disposal.
- Parametrizer partition ownership, branch membership publication, branch-owned parts and the
  partition invariant. [Branch-Owned Runtime](docs/src/branch-owned-runtime.md)
- Partition declarations and the partition seed, execution units and the schedule of each unit,
  inherited Kafka and Pulsar partitions and their grouping, ingestor and emitter instances, record
  keys and destination partitions, hop correspondence classes, partition epochs, key catalogs and
  claims, and their failures, guarantees, limits and observability.
  [Partitioned Branches](docs/src/partitioned-branches.md) How claims publish, wait and recover
  belongs in [Data-Plane Concurrency](docs/src/data-plane-concurrency.md#partition-transitions-and-key-claims),
  and placement statements in [Placement Policies](docs/src/placement.md).
- Expression lowering, semantic catalog and registration, type and sensitivity checking, constant
  folding and expression sharing, compiled programs and prepared artifacts, runtime bridge and
  context, scalar operands, selected-row conditionals, row and batch errors, kernel selection
  and SIMD, conversion rules, chosen result types and what a conversion error shows, function
  families, list kernels, injected functions, window aggregation and sketches, retained sequences,
  bounds and recovery, and adding internal types or functions.
  [VM Functions](docs/src/vm-functions.md) Public function contracts belong in
  [Expression Functions](docs/src/filter-map-functions.md).
- Kernel ownership, dispatch and build targets, arithmetic and bitmap contracts, byte scanning,
  typed runs, scalar and level qualification, and SIMD performance claims.
  [SIMD Kernels](docs/src/simd-kernels.md)
- Wire vocabulary and Models, internal type binding, codec `ENCODE` rules, schemaful decoding,
  encoding and decoded value models, value fidelity, stored shapes and canonical text.
  [Wire Schema Binding](docs/src/wire-schema-binding.md) Statements, internal types and the public
  binding table belong in [Schemas And Codecs](docs/src/schemas-and-codecs.md).
- Resource catalog, upload installation and replication, version resolution, binding validation,
  classification, pinning and loading, `REBIND RESOURCE` and HTTPS certificate installation.
  [Resource Versions And Bindings](docs/src/resource-versions.md)
- What each graph node can hold by the limits its graph declares, `MEMORY REQUEST`, how branches and
  units multiply both, their part in choosing a server, the warnings of a change that does not fit,
  where the plan is shown, and what a graph holds now beside it: what counts for whom, and what
  nobody measures. [Planning Memory For A Graph](docs/src/memory-planning.md) The order
  of all placement inputs belongs in [Placement Policies](docs/src/placement.md#memory-for-new-units)
  and the room of a server in [Sizing A Node](docs/src/sizing.md#how-much-room-a-server-has).
- Guest save contents, the save that completes a callback and the acknowledgements it holds, the
  save's copies on disk and replicas, generations and what advances them, ownership fencing and
  forced recovery, coordinated, guest-requested and rejected-state resets, save/restore/reset ABI
  and rebinding. [WASM State And Recovery](docs/src/wasm-state.md)
- Per-branch inferencer `STATE` tensors, schema and model identity, publication after admitted
  batches, snapshot frame, cadence and bound, branch-incarnation restore, eviction, replicas,
  planned handoff, forced recovery, archive sections, rebinding and redeclaration, and recovery
  skips and replay. [Inferencer State And Recovery](docs/src/inferencer-state.md)
- Archive crate and format, domain backup cuts and state capture, staging, transfer, assembly,
  retention and serving. Restore receipt, preparation, planning, admission, step recording and
  resumption, plus state conversion, staging, publication, gating, reclamation and resumption.
  [Backup And Restore Architecture](docs/src/backup-and-restore-architecture.md) Statements, CLI
  and console, archive section and record tables, operator limits and failure reports belong in
  [Backup And Restore](docs/src/backup-and-restore.md).
- When runtime state is saved, copied and forced to disk, what each level of a `SYNC` protects
  against and what survives a loss, plus shutdown phases and deadlines, signals, terminating
  placement eligibility, intake stop, graph drain and force flush, terminal teardown and startup
  recovery. Extend the single canonical [Shutdown And Recovery](docs/src/shutdown.md) chapter.
- Modeling and validating missing values, state variants, required identities, conversion
  failures and boundary representations. [Typed States And Validation Boundaries](docs/src/typed-states.md)
- Label vocabulary and owners, captured policy and checks, owner commit paths, inspection and
  revisions, label-only change guarantees, stored and archived labels, and adding labelled
  entities. [Entity Label Architecture](docs/src/entity-labels-architecture.md) Statements, limits
  and operator guarantees belong in [Entity Labels](docs/src/entity-labels.md).
- Setting declarations, defaults, derivations, fixed contracts, validation, carriers, change
  procedures, capability sizing and enforcement. [Node Settings](docs/src/node-settings.md)
  Operator node and cluster sizing and settings during a roll belong in [Sizing A Node](docs/src/sizing.md).
- The files `nervix-server` options name and the node reads again on SIGHUP: which take part, the
  first read, request admission, the round of checks and the all-or-nothing apply, outcomes and
  their logs, overlapping signals and the stop, the renewal the Kubernetes operator drives, and the
  checklist for a new node-local file input. [Node File Reload](docs/src/node-file-reload.md)
- TLS providers, security digests, randomness, password and key derivation, signatures, fixed
  interconnect TLS, outward policy and paths, non-approved hashes and their purpose records,
  cryptography dependencies in the `nervix-server` graph, authored-cryptography check,
  `non_aws_lc_crypto` and FIPS migration. [Cryptography](docs/src/cryptography.md)
- Persistent cluster user directory, immutable `UserAccountId` ownership, single-decision
  bootstrap, ordered mutation and restore safety decisions, password profile and admission,
  atomic local session cutoff across all transports, redaction boundaries, contributor checklists,
  and FIPS claim limits. [Cluster User Management](docs/src/cluster-user-management.md) Operator
  walkthrough, syntax, outputs, and operational recovery procedures belong in
  [Cluster Users](docs/src/cluster-users.md).
- Cluster identity and trust, licensing record and commands, committed time, policy publication
  and enforcement, disconnected operation, transitions, inspection and test service integration.
  [Licensing Architecture](docs/src/licensing-architecture.md) The signed contract belongs in
  [Shared Licensing Protocol](docs/src/licensing-protocol.md) and public statements in
  [Cluster Licensing](docs/src/node-settings.md#cluster-licensing).
- Revision construction, typed node/resource/ingestor/emitter/processor/message-error plans,
  schedule-delta application, graph publication and plan-based recovery.
  [Execution Plans](docs/src/execution-plans.md)
- Contract matrix, source contracts, analysis toolchain, workaround audit and ratchet, plus the
  pinned nightly's consumers, declarations and compiler flags.
  [Architecture Rules And The Debt Ratchet](docs/src/architecture-enforcement.md) This file
  summarizes the rules under [Architecture Rules and the Debt Ratchet](#architecture-rules-and-the-debt-ratchet).
- Timer purposes, event delivery and reconciliation waits.
  [Event-driven waits](docs/src/data-plane-concurrency.md#event-driven-waits)
  [Declared timers](docs/src/architecture-enforcement.md#declared-timers)
- Coverage producers and exports, source mapping and exclusions, ordinary report ownership, merge
  records and integrity verdicts, patch coverage, advisory CRAP, workspace union and mandatory
  complexity count. [Coverage Reports And The Complexity Gate](docs/src/coverage-reports.md)
- Build, lint and test parallelism, local and CI: the sizing owner's readings, modes, overrides,
  start gate, memory shares and decision record, each test runner's count, where each run takes its
  count, the contract register and its validator, and the evidence behind each value.
  [Build And Test Parallelism](docs/src/build-and-test-parallelism.md)
- Bolero target registry and documentation-only CI selection.
  [Property Testing And Fuzzing](docs/src/property-testing-and-fuzzing.md)
- When a decision needs a Kani proof, proof domains and assumptions, full-width and bounded-sequence
  claims, witnesses, negative qualification, the inventory, runner and evidence reader, the pinned
  verifier and its upgrade, CI selection and release records. [Kani Proofs](docs/src/kani-proofs.md)
- Starting, observing, diagnosing and stopping in-process nodes, server processes, scenarios or
  entire runs, harness budgets and their measurements, and suite CI.
  [Integration Test Lifecycle](docs/src/integration-test-lifecycle.md)
- `turmoil` mode, dependency and scheduler-conflict checks, socket, certificate-clock, entropy
  and CPU seams, runner, scenario driver, failure records and replay, scenarios and their committed
  seeds and bounds, recipes and CI. [Deterministic Interconnect Simulation](docs/src/interconnect-simulation.md)
- `scripts/chaos`, Compose deployment, fixtures, image pins, verifiers and self-tests, how a task
  proves a [correctness fix](#correctness-fixes), `justfile` chaos recipes, the `Chaos` workflow
  and `Docker Build` chaos and diagnostic-image jobs. Product contracts verified by chaos remain
  with their owners. [External Cluster Chaos](docs/src/cluster-chaos.md)
- All CI-affecting labels. [Developing Nervix](docs/src/developing-nervix.md#ci-labels)
- What licensing grants and never limits, unlicensed operation, persistent and ephemeral activation,
  maintaining and obtaining a license. Update for every change to licensing behavior, free policy,
  condition catalog or statements. [Licensing](docs/src/licensing.md)

## Language and Model Invariants

### Structured semantics

- Every executable expression is a structured Model: filters, assignments, inheritance, `VALUES`,
  invocations, ordering, deduplication keys, correlations, window expressions, inferencer mappings
  and error mappings.
- Models preserve every semantically significant order, including routes, assignments, invocations
  and materialized-state dependencies.

### Graphs without loops

- A domain's graph has no loops: data never comes back to a relay it already passed, whether it
  travels along a route, the `SEND TO` of an error arm or an `ON CORRELATION TIMEOUT SEND
  TO` action, or reaches a node as a relay's materialized state. The registry refuses a change that
  would close one before any of it applies, and names the loop.
- `Model::relay_access` in the vocabulary owns every Model kind's record inputs, materialized
  state reads and relay writes, including how each write delivers rows. Route, node and emitter
  error arms all contribute their `SEND TO` writes. Use these declarations as the sole source for
  loop refusal, swap stop order, model-change gates, ownership handoffs and repartition planning.
- In the same change that adds a clause or graph node, declare every relay connection it adds in
  that owner. This includes `FALLBACK SEND TO`, the reads and writes of query nodes, and sends
  from `CATCH` arms. When adding a `CATCH` arm, also account for the result hop from each attached
  graph node whose result the origin awaits. Reject an arm that sends back into the path it came
  from. A record the arm sends starts a separate path from those original results.
- Every order that follows the data may rely on it, such as the order in which a change stops the
  parts it replaces. No placement, scheduling, runtime or rendering path keeps a case for a loop in
  one domain graph; a view that overlays a graph before and after a change still meets cycles.

### Entity labels

- A label set is one `EntityLabels` map of exact keys to exact UTF-8 values. It is a field of the
  record that describes its entity: every domain Model payload, the domain record, the logical
  resource's catalog entry and the user record. It is committed and removed with that record. No
  second copy, side map keyed by entity, managed label definition or inherited set exists, no
  value is trimmed or normalized, and no key carries meaning: labels grant, select and place
  nothing.
- Every entity an operator creates by name and Nervix persists carries labels: each domain Model
  kind, a domain, a logical resource and a cluster user. A resource version, a runtime branch, a
  partition, a session and a cluster node carry none. A change that adds a Model kind, a connector
  or entity variant, or another named owner delivers in the same change its trailing `LABELS`
  creation clause through the shared grammar, `SET LABELS` and `SHOW LABELS` on its established
  reference, its canonical text, the labels in every `DESCRIBE` it has, its archive records and
  its console form.
- The four `ENTITY_LABELS_MAX_*` cluster parameters bound a set. The complete resulting set is
  validated against one captured committed policy before any effect, and again at every boundary
  that decodes a stored or transmitted set. Nothing truncates or repairs a set, and a limit
  reduction that a committed set exceeds is refused.
- A change that edits only labels is control-plane metadata. It changes no execution or state
  identity, plan, task, allowance, resource binding, connection, buffer or acknowledgement
  outcome, needs no pause, flush, rebuild or relocation, and commits while a unit's owner is
  unavailable. Whatever decides how an entity runs, such as a fingerprint, a change
  classification, a plan or an endpoint contract, reads the Model's execution configuration,
  which holds no labels. No data-plane path, metric label or automatic log field reads a label.
- Inspection is one typed result: the typed owner, the complete map, a committed revision or an
  explicit staged transaction view, and the captured policy. Text and JSON are projections of it.
  Every client and host binding exposes the typed result, and none parses display text.
- Stored schedules, snapshots and archives keep every included entity's labels exactly, under
  their existing scope rules.
- Label evidence runs through production owners and generated coverage. An interleaving of
  commit, inspection, drop or recreation is a Shuttle check over the replicated state's label
  owner, and a representation that carries labels has its registered Bolero property. Coverage of
  entity kinds comes from the exhaustive Model generator, the vocabulary declarations and the
  grammar, never from a list of kinds a test keeps by hand: the description scenario of
  `tests/features/runtime/entity_labels.feature` is held to every Model kind the grammar can
  describe.

### Types and sensitivity

- All schemaful operations are exact-type operations. Implicit casts, parsing, stringification,
  numeric widening or narrowing, datetime/string and duration/number interchange and wire/internal
  coercions are forbidden.
- Every boundary an internal type reaches (a codec, a function family, a client binding, a guest or
  UDF signature, a connector's mapped value, a stored or peer shape) either carries it in a
  representation the boundary declares or refuses it when the statement is created, with a typed
  error naming the field. A statement that creation accepted never fails at run time because a path
  forgot the type. A change that adds such a boundary, or a type, follows [Adding An Internal
  Type](docs/src/vm-functions.md#adding-an-internal-type).
- Scalar operators and scalar functions use their declared scalar operands. Computation on
  `ARRAY` and `VEC` elements uses named list functions, with distinct names for list/list and
  list/scalar arithmetic. New list functions start with `list_` and have names distinct from
  window aggregates.
- `CAST` converts a typed value and `PARSE` reads one from text, for scalars, list elements and list
  containers alike. A `TRY_` form gives a typed null for the failure of its own conversion only.
  Conversions are exact except when converting to a float or casting a float to a decimal. A
  conversion into a float gives the closest value the type holds and fails beyond its range or
  when a nonzero value would become zero. A cast from a float to a decimal rounds its shortest
  round-tripping text to the target scale, with halves away from zero.
- The expression VM's conversion module owns every conversion rule, and no conversion uses Arrow's
  cast. Never give a rule a second copy in a function, a compile-time path, a host or a connector. A
  new internal type decides its `CAST` and `PARSE` in the change that adds it. [Conversions And
  Result Types](docs/src/vm-functions.md#conversions-and-result-types)
- A function whose result type the author chooses, such as a conversion, a JSON read or a total,
  takes it from the declared field it fills or from `::<TYPE>` after its name, never from an
  argument.
- A `CAST` or `PARSE` error may show its value only when the operand is not sensitive.
- A list conversion names the full target list type and preserves the nesting depth. Use
  `list_reshape` to give a fixed array a new shape and `list_flatten` to remove one list level.
  Expressions share one declared-type grammar.
- Nullability is part of the type contract: required uninitialized fields are errors, and optional
  uninitialized fields finalize as typed nulls.
- Equality (`=`, `!=`, `IS [NOT] DISTINCT FROM`, `IN`/`NOT IN`, simple `CASE`, `nullif`, and
  constructed processor keys) returns a required `BOOL` where two missing values compare equal
  (`NULL = NULL` is `TRUE`) and a missing value differs from any present value. Ordering
  comparisons (`<`, `<=`, `>`, `>=`) and three-valued Boolean operators (`AND`, `OR`, `NOT`) keep
  their own null contracts. [Comparison And
  Equality](docs/src/filter-map-functions.md#comparison-and-equality)
- Sensitivity may be promoted but never downgraded implicitly. External emission of a sensitive
  value requires explicit leakage, including codec payloads, direct `VALUES`, inherited fields and
  written headers. For WASM guest state-table sensitivity, see [State tables](#state-tables).
- Multiple ordinary inputs to one processor reference the same declared schema Model, and they
  share the exact parametrizer or are all unparametrized. Correlators apply the same rule
  independently to the left and right sides.

### Wire schemas

- A wire type names a representation its format actually has, never a Nervix type, and a format
  declares no wire type that no internal type can bind.
- A wire type binds an internal type only through a representation that returns every value it
  carries unchanged. The exact-type rule above admits no widening or narrowing binding: of the
  integer types, AVRO `int` binds only `I32` and `long` only `I64`.
- An interchange of a non-text internal type, as text or as a number of a unit, is an explicit
  `ENCODE` rule on the codec, and a value the format carries natively takes no rule. A rule may
  select among the representations its internal type declares: `DATETIME` and `BYTES` keep their
  single rules, RFC 3339 text and base64 text, while a `DURATION` travels as ISO 8601 text under
  `ISO8601` or as a number of a unit under `NANOS`, `MICROS`, `MILLIS` or `SECONDS`. A
  representation that cannot carry every value refuses the values it cannot carry, or rounds them
  only under a rounding word the rule writes, `ROUND`, `CEIL` or `FLOOR`; nothing is changed
  silently.
- An AVRO array declares its item type, `array<item>`, nested exactly as deep as the internal
  `ARRAY` and `VEC` levels, while JSON and CBOR arrays stay bare. Every element binds by the scalar
  rule of its innermost type, under the list field's `ENCODE` rule.
- A format's decoder and encoder work from the validated pair of wire type and internal type, with
  the rule where the pair leaves a choice, and never read or write a Nervix type name in a payload.
- A change to a wire type enum or to the encoding rules changes the consensus keyspace namespace
  and the interconnect's wire contract in the same change. A new
  wire type or rule lands with its binding-matrix entry, a public scenario and its generator, as the
  checklist in [Wire Schema
  Binding](docs/src/wire-schema-binding.md#adding-a-wire-type-or-an-encoding-rule) sets out.

### Construction

- Construction is route-local: there is no global `SET`, global `INHERIT` or implicit input identity
  transformation.
- Transforming routes begin empty and may use `INHERIT` and ordered `SET`.
- Generated and other set-only routes begin empty, do not support `INHERIT`, and explicitly
  initialize required outputs. Generated state is immutable and independent for every route.
- During normal set-only construction, inferencers and WASM processors expose neither `message` nor
  `input`; additional schema-backed data comes from declared materialized state.
- Window output is set-only. Live `input` values are available only inside aggregate arguments,
  although aggregate calls may participate in larger scalar expressions; aggregates never nest
  inside aggregates.
- An aggregate argument that becomes a list element must be required. Every list element is
  non-null.
- Correlators use explicit `left` and `right` scopes and never expose an ambiguous default input.
- Deduplicators (`DEDUPLICATE ON SCHEMA`), reorderers (`BY SCHEMA`) and correlators (`CORRELATE BY
  SCHEMA` with independent `LEFT` and `RIGHT` constructions) build typed keys against one existing
  internal domain schema using shared `INHERIT` and ordered `SET` rules: required fields must be
  initialized at exact type and sensitivity, and omitted optional fields finalize as typed nulls.
  Processor key fields follow standard internal schema rules, including nested `ARRAY` and `VEC`
  combinations: equality compares sequences recursively by length and element order, reorderers
  compare keys lexicographically in schema declaration order regardless of `SET` order (with typed
  nulls before present values and proper prefixes first), and a missing optional list is distinct
  from a present empty list. Renaming a deduplicator key field changes execution identity and clears
  remembered keyspaces even when it reads the same value; label-only schema edits preserve execution
  identity. In `SHOW ... STATE`, deduplicator `seen_at` takes the first free `_<n>` suffix on
  collision, while reorderer and correlator key fields stay separate under the `ordering_key.<field>`
  and `correlation_key.<field>` scopes.
- Relay names are graph references, never top-level field qualifiers; materialized state is the
  explicit exception, through the `relay_state.<relay>.<field>` namespace.

### Branches

- **Parametrization** splits records into keyed branches. A **parametrizer** is the named declaration
  of its key schema, idle lifetime, partitions and live-branch limit. A **branch** is a key mapped
  to the running subgraph for that key, with isolated execution and state. **Unparametrized** work
  runs once outside any branch, with no branch key.
- Use the *parametriz-* root for the declaration and the operation. Use *branch* for one path or its
  key. Apply the rule to Models, statements, types, labels, messages, metrics, protocol names and
  documentation. The terms "branch schema" and "branch fields" refer to the key. Prohibit using
  "branch" for the declared entity, "branched", "unbranched" or "branching" for the procedure, and
  qualifying a branch as "concrete" or an "instance".
- A branch key is non-empty and typed. Never encode unparametrized execution with an empty string,
  empty map, zero-field schema, synthetic root branch or reserved user identifier.
- Ingestors parametrize their output route by route.
- Reingestors are parametrization-boundary nodes. Each normal output route becomes unparametrized
  or constructs a key for a parametrizer distinct from every input relay's. Equal key schemas or
  values still require the route to evaluate the destination's key assignments.
- Junctions, deduplicators, reorderers, window processors, inferencers, WASM processors, correlators
  and generators preserve the parametrization. Their parametrizer is declared node-wide, and every
  input and output uses that exact parametrizer.
- Emitters collapse branch identity only at the successful external boundary. Their envelope and
  ordering-group expressions may read each source branch's typed fields before that boundary;
  every input retains its own branch schema and partition count through evaluation and publication.
- Normal processors never subscribe to a mixed logical relay, combine branch keys, share mutable
  processing state across branches, or publish through a fallback that bypasses branch
  routing.
- Error routes preserve the branch in which the failed operation executed, and their target relay
  has the same exact parametrizer; ingestor errors are unparametrized.

### A branch owns its runtime

A branch owns its parts: for its key, one part of each relay (with its materialized state),
processor and generator in its subgraph. Each part owns its own state, buffers, timers and
metrics. Create and remove them with the branch. Relays, processors and generators are templates
that branches instantiate; ingestors, reingestors and emitters are the edges of the subgraph and
are never instantiated per branch.

- Each parametrizer partition is one scheduled unit with one owner node. It alone holds its
  registry, counts its limit and decides creation, draining, eviction and expiry for its own
  branches. It publishes its decisions as its branch table. Each cluster node running that
  partition's branch parts keeps one view updated only by those decisions. The registry, table
  and these views are the only branch-keyed collections. Relay, processor and other units
  follow the partition's decisions on every node.
- Producers, consumers and tasks resolve and keep their branch part's handle at binding. No
  per-record, batch, frame or acknowledgement lookup. The entry point computing a record's key
  resolves it once through the branch table at computation.
- Unparametrized execution uses the single-instance case of this ownership.
- Each hop from the creating route to the ending reingestor or emitter keeps the message in the
  same partition of the same parametrizer. Crossing requires a reingestor route computing a new
  branch key or leaving parametrized execution. Repartition moves a whole branch and its state while
  preserving exactly one partition owner at every moment. Write placement rules against graph
  nodes and apply them uniformly to every partition. No rule, node or task addresses another
  partition's data from its own.

Reject branch keys, branch objects or per-branch state in any collection owned by a node or its
task, including maps, sets, registries, indexes, caches, sorted sequences and scanned vectors.
The rule covers fingerprints, optional keys, wrappers, aliases, interned indexes, tuples and
generic parameters, including collections behind helpers, traits, modules or crates. One task
cannot serve several branches using maps of buffers, queues, timers or lanes. Only the partition
may decide, repeat or cache branch lifetime, limits, eviction or membership, with the published
views as the sole exception.

Extend the partition when it lacks a capability. Temporary, smaller or faster changes, existing
examples and ports or migrations never justify an inversion. If a task appears to require one,
stop before writing it and report to the human directing the session. Record existing inversions
as ClickUp defects against their repair tasks. Never extend, copy, re-create or cite them as
precedent.

### Partitioned branches

[Partitioned Branches](docs/src/partitioned-branches.md) owns the partition model.

- The partition count belongs to the parametrizer, so every graph node it divides has the same
  partitions and partition `p` lines up end to end. Every parametrizer has a count, and one
  partition is the shape `PARTITIONS 1` writes: it runs as the `Single` unit unparametrized work
  uses, with no second Model, plan or path.
- A direct parametrizer places a key by its fingerprint's partition seed. The key-to-partition
  function of an inherited parametrizer belongs to its external producer: only a transport whose
  partitions Nervix observes, Kafka and Pulsar, constructs its keys, never a reingestor or a
  transport without partitions. No route expression chooses a partition.
- Schedulable state is keyed by execution unit. Every state placement, schedule entry, replication
  route, handoff, backup section and restore destination names its unit, and branch-local state is
  never placed, replicated or captured once for a whole graph node.
- A placement policy applies to a hop only through that hop's unit correspondence class, validated
  on the winning policy and again on every candidate graph. A domain has no default placement; a
  `DOMAIN WIDE` rule is an ordinary ranked rule.
- A broker emitter writes a record key only through `KEY <expression>`. Nothing derives a record
  key from the branch key: there is no `KEY FROM BRANCH` and no implicit key. `PARTITION FROM
  BRANCH` selects the destination partition only.
- A partition count changes only by beginning a partition epoch. In a running domain a key's state
  reaches another partition only through a per-key claim from the one unit that may hold the key
  outside its partition, and `ALTER PARAMETRIZER … SET PARTITIONS` is refused until the transition
  retires. No count change rebuilds the domain.
- Unqualified, *partition* names a parametrizer partition in Models, statements, messages, metrics
  and documentation. An external system's own partition is always qualified: a *transport
  partition*, as in `INSTANCES PER TRANSPORT PARTITION`, or an external partition. *Shard* names
  an external unit Nervix does not observe, and never a Nervix partition.

### Materialized state

- Materialized dependencies are explicit, node-wide, same-domain and compatible with the node's
  exact parametrizer; state is never scanned across branches.
- Dependency declarations execute strictly in written order. Available state binds immediately;
  defaults bind typed constant records; `REQUIRED SKIP` skips the message; `REQUIRED WAIT` retains
  it in memory and applies backpressure, and resolution restarts from the first declaration after
  the wait wakes.
- Duplicate dependencies are invalid. Defaults initialize every required field; omitted optional
  fields become typed nulls.
- Individual materialized records may become ready and update independently. When the parametrizer
  partition removes a branch, its materialized records and suspended or buffered work follow that
  decision.
- Ingestors cannot access materialized state. Reingestors resolve state in the incoming branch,
  never in an outgoing branch whose key is still being constructed.
- A generator declares exactly one materialized relay in the simplified dependency form. The
  parametrizer partition's branch creation starts the generator task for that branch, and its
  removal ends the task and drops its buffered output. Generators may have multiple routes, all
  preserving that source branch.

### Flush and route errors

- `FLUSH` is a route-local contract. Error arms are route-local or the node's own: a node with
  routes, a generator excepted, writes its own arms once before its first `TO`, and they handle
  only what fails before its routes, a route's arms only what fails inside that route. Neither
  level handles the other's errors: an error a route's arms rethrow or leave unmatched never
  reaches the node's arms. A failure that names no row has no arms and is always reported and
  refused.
- Every flush-based route requires either `FLUSH EACH <duration> MAX BATCH SIZE <bytes>` or
  `FLUSH IMMEDIATE`; hidden defaults and optional fallback cadences are forbidden. Emitters always
  require a flush policy, and Iceberg also requires an explicit commit cadence and maximum commit
  size. Window processors use `WIDTH` and `STEP` instead of `FLUSH`. WASM processors are not
  flush-based: guest output and guest-requested timeouts own their emission cadence.
- A route's flush is an upper bound on how long it holds a row, and an unguaranteed one, never a
  promise to hold the row that long. `FLUSH EACH <duration>` sends what the route holds about
  `<duration>` after the batch opened, or sooner when it reaches `MAX BATCH SIZE`. Anything that
  forces a flush sends it early, for example a failover, forced recovery, move or alteration
  anywhere in the domain, an entity gate, a drain, a stop or a backup. On an overloaded machine it
  may leave slightly after the bound. Early delivery is perfectly fine and correct behavior, never
  a defect to repair or report, and sending early or late never by itself loses or repeats a row.
- Message errors are structured and carry a stable reference, class, operation, affected fields,
  timestamp and non-sensitive message. Error arms may inspect the original eligible input, the exact
  captured materialized-state snapshot and an all-optional `partial_output` view; an ingestor's
  own arms also read the sensitive `error.payload` of a payload refused before it became rows,
  and the registry refuses an arm that reads `input` where its class can arrive without a row.
- A route, a node's own list, or an emitter, which has no routes, handles the errors that reach it
  with the ordered `ON <class> ERROR [WHERE …]` arms it writes, and nothing else handles one: the
  first arm whose class covers the error and whose condition holds runs, an arm no error can reach
  is refused before the commit, and a row no arm handles is reported and not acknowledged; a
  payload refused before it became rows is consumed whatever its arms do, since presenting it again
  would repeat the refusal. `LOG`, an unhandled error and a
  failed arm report; `RETHROW` writes no event and no warning, since rethrowing can be the ordinary
  way to handle data on the hot path. [Message errors](docs/src/processors.md#message-errors) owns
  the outcomes.
- Error handling never recurses: an arm that fails is reported, its row is not acknowledged, and no
  arm is offered that failure.

### Connector envelopes and subscriptions

- Header capabilities are connector-owned: preserve each underlying system's `read_header`,
  `read_headers` and `write_header` semantics, with no generic envelope extraction or injection
  abstraction. Header values do not propagate through relays unless copied into schema-backed
  fields.
- Kafka ingestion metadata remains a typed integration-specific scope.
- Session subscriptions keep their creation, deletion, delivery, sampling and backpressure
  semantics. They are read-only filtered views without construction, inheritance, values or side
  effects.

## Runtime and Infrastructure Invariants

### Columnar data plane

- Arrow columnar batches are the only data-plane payload representation, end to end: ingest
  decoding, relay carriage, VM input and output, stateful processor state, error handling, emission,
  sessions and interconnect. A batch with one row is still a batch.
- A retained sequence travels as one `ARRAY` or `VEC` field in one record, built by a window
  processor from the rows its branch retains. A generator samples materialized state one record
  at a time without accumulating a window of its own.
- No row-oriented payload representation is introduced, reintroduced or extended: no
  `HashMap`-of-fields records, per-row boxed value maps or dual row-plus-column carriers kept in
  sync. A single message is addressed through a row view over an Arc'd Arrow batch (a batch
  reference plus a row index), never a materialized row copy.
- Scalar value enums are permitted only for genuinely scalar concerns: branch keys, literals,
  configuration and boundary key extraction. They are never a payload container.
- Program inputs are built by projection: reuse the carrier batch's Arc'd columns and construct only
  genuinely new columns, such as uninitialized outputs, broadcast state and computed lookups.
  Rebuilding a column from row data that already exists in columnar form is a defect.
- Wire codecs decode directly into typed Arrow builders and encode directly from column values at
  the external boundary, with no decoded intermediate row maps.

### Ownership and execution policy

- The type or crate that owns a dangerous operation exposes one public API enforcing its execution
  policy, with no unsafe synchronous or reactor-blocking alternative publicly callable beside it.
  Callers never choose blocking, yielding, batching, throttling or similar safety behavior unless it
  is an explicit typed part of the operation's contract.
- Planned operations cost backpressure, never data. A stop, a shutdown, an ownership move or an
  alteration waits for the work in motion, a payload an ingestor holds while it waits for a permit or
  for room on the bounded executor included, rather than cutting it, and a full queue or memory
  class holds back what feeds it rather than dropping or refusing what it was handed.
- Backpressure is the one control of data-plane resources, and the data plane has no magic limits.
  What a data-plane path holds, the bookkeeping that keeps its processing correct included (channel
  watermarks, acknowledgement and admission state, outcomes kept for reconciliation), is reserved
  in the node's total, charged to an executor memory class or held within a bound declared with its
  capacity and overflow. A full bound holds
  back the work that would fill it, as a capacity refusal its sender retries, a held delivery or a
  wait for a place, until room returns. No count, cap, budget, quota or eviction of its own drops,
  forgets, refuses or invalidates work or that bookkeeping when it fills, and work fails only when
  its own captured deadline passes or the cluster is disrupted. An existing limit that loses,
  forgets or refuses work in place of backpressure is a defect recorded on ClickUp, never extended
  or copied. [Node memory and CPU](#node-memory-and-cpu) specifies the replacement for class-based
  charging, capacity refusals and held deliveries.
- Control commands are answered apart from data-plane work. Commands (lifecycle steps, checkpoints,
  handoffs, resets, partition-move steps, inspections, stops) are light, rare and time-sensitive;
  data work is heavy and backpressured. A command never triggers heavy work by blocking the answers
  to its owner's other commands, and never refuses that work to stay responsive: the heavy work a
  command needs runs on the owner's data side, and the command is answered when that work completes
  while the owner keeps answering its other commands. New owners serve the two planes from separate
  tasks. A loop that still serves both runs the heavy work a command needs on a task of its own that
  reports back to the loop, which holds back only what that work changes, or as an attempt that
  runs alone while it makes progress and answers commands beside it while it waits for capacity.
  [Data-Plane Concurrency](docs/src/data-plane-concurrency.md#control-commands-beside-data-work)
  owns the rule and names the loops that still serve both planes.
- In async code, a loop whose body performs async work calls
  `nervix_primitives::task::consume_budget().await` once per iteration, near the top of the body.
- State that changes for every record, row, batch, remote frame or acknowledgement has exactly one
  mutable owner: a task, a branch, a delivery channel or an ingestor attempt. The owner keeps
  it in ordinary collections and uses their `entry` API freely; exclusive ownership does not pin the
  task to an operating-system thread. Other tasks observe it only through an immutable value the
  owner publishes when it changes, never through the owner's collection.
- A recurring record, batch, remote-frame, acknowledgement or steady-poll path never reaches a
  shared concurrent map, through `entry` or a borrowed `get`, `contains_key` or iteration (a
  borrowed DashMap read takes a shard lock too); it keeps the handle resolved when its task, branch,
  channel or attempt was created. Registration, first installation, replacement, teardown and
  observer reads are cold paths, classified separately. Hot-path synchronization that remains is an
  ordering fence or bounded protocol named in [Data-Plane
  Concurrency](docs/src/data-plane-concurrency.md), with the key that scopes it and the capacity or
  deadline that bounds its wait.
- Prefer `nervix_primitives::collections::DashMap` over `Arc<Mutex<HashMap<...>>>` for a map that is
  justifiably shared, because several owners register into it or observers read it across owners,
  and whose accesses stay off recurring data-plane paths. State one owner mutates stays in an
  ordinary collection that owner holds.

### Node memory and CPU

[EPIC: Node memory and CPU](https://app.clickup.com/t/86bd821ec) defines the transition to these
rules. They govern new work now. The class-based rules elsewhere in this file describe the
mechanisms still in service. Each removal task updates the passages that describe its mechanism
in the same change.

- **One total.** A node accounts for everything its graphs hold in one total. It includes work in
  motion, batches at rest and state, including inferencer sessions and WASM guest memory. Data is
  a limit on that total. The embedded database stays outside it. What a unit holds counts in the
  unit's account too, so a new holder takes its executor or its line from its unit, and what serves
  no single domain takes the node's ([What Counts For
  Whom](docs/src/memory-planning.md#what-counts-for-whom)).
- **Streaming and allocation.** Stream data wherever possible. When an operation needs a buffer,
  identify which bytes must coexist and derive the bound from the operation's contract or set it
  through an explicit operator control. Charge and allocate bytes only as arriving or running work
  needs them. A declared capacity bounds growth. Memory requests and possible branch populations
  serve placement planning.
- **Four extras.** The Data Completion Extra lets accepted work finish. The Transfer Extra covers
  transfer bytes on both nodes, including copies of state. The Emitting Extra supports sends to
  external systems. The Quiesce Extra supports draining behind a closed gate when Data and the
  Data Completion Extra are full, and capturing and saving state and unprocessed input locally.
  Work can reserve above Data within the unused allowance of its kind. Every reservation counts
  in the same total, and using one extra leaves the others' allowance available. A reservation
  keeps how many of its bytes its extra let it take above Data and gives exactly those back to that
  extra when it ends. Whenever memory frees and the extras' use adds up to more than the total
  holds above Data, the use leaks back into Data, the extra taken first first. An extra admits no
  work of its own and never sets the size of a batch or buffer.
- **Admission order.** Work this node has accepted comes first, then a batch arriving from another
  node, then what a source brings in, including an ingestor's read or a generator's output. While
  the total is above Data, freed memory goes to no request without an extra. A query's input
  batch counts like any other retained batch. Its request uses the Emitting Extra, and the rows
  that return are accepted work eligible for the Data Completion Extra.
- **At the limit.** Work waits for room. An ingestor stops reading and an endpoint's request
  waits. Each transport determines what happens to input it cannot hold while Nervix stops
  reading. Nervix never drops, rejects or fails work because memory is short. A wait for memory
  has no time limit and engages no `ON QUIESCE` mode. A unit keeps its accepted work and resumes
  when room returns, even when the scheduler has nowhere to move it.
- **A point of rest.** Work holding memory may wait for more only before it makes an effect
  visible, where it can withdraw its request and be put down. A planned move carries that input
  with the unit and a stop saves it as unprocessed input.
- **Control-plane memory.** Its buffers and channels have declared capacities. Control work has
  no memory pool, no reserve and no memory-admission backpressure.
- **Outside Data.** Every buffer outside the total has a declared bound. The node declares no
  reserve. Driver and listener buffers count in the total where Nervix supplies the buffer or
  holds the read back. Otherwise their owner sets a bound through the component's configuration.
  Database write buffers keep their database bounds. Operator bulk work streams in bounded
  chunks and reserves in Data for memory that grows with the state or archive.
- **Deliveries between nodes.** The sender names the size in the stream head. The receiver
  reserves room in Data for that delivery before reading its body. The transport holds the sender
  back on that stream while other streams, including messages that free memory, can progress. The
  node sets no limit of its own on the largest delivery.
- **First placement.** The scheduler applies the placement rules to choose a physical server,
  even before runtime measurements exist. Plan memory for every graph node from what its graph
  declares: each declared limit times the copies of what it limits, with the partition's share of
  the parametrizer's `MAX BRANCHES`, which is the parametrizer's total across its partitions.
  Unparametrized work contributes one instance, and a shared allocation counts once on its physical
  target. Where nothing limits what a graph node holds, its figure is a lower bound that names what
  has no limit, never an invented number. A written per-instance request replaces that maximum in
  the plan, multiplied by the same share; the parametrizer's total request is the per-instance
  request times `MAX BRANCHES`, whatever its partition count. An omitted request stays unspecified
  and leaves the calculated maximum. The plan is for placement only: it reserves nothing and refuses
  no change. A request may part a graph node from what it reads; a calculated maximum only decides
  between servers that suit the graph node alike. Report the planned figure with its basis and the
  branch maximum used, alongside the live branch count and measured memory. If the known
  requirements fit and the planned figure alone exceeds the room of its server, report a shortfall
  warning. One pure calculation owns every figure
  ([Planning Memory For A Graph](docs/src/memory-planning.md#how-it-works)): a change that adds a
  clause that limits memory, or something a graph node holds, gives it its case there.
- **CPU and blocking calls.** There are no worker classes or CPU priorities. Work that can yield
  runs cooperatively on the async workers. Work that consumes CPU and cannot yield uses
  `spawn_blocking` behind the data-path semaphore, the password semaphore, or the control
  semaphore for heavy control work such as compiling a statement. Connector-related blocking
  calls that use little CPU use `spawn_blocking` behind the node's connector semaphore. Other
  blocking calls use plain `spawn_blocking`. Consensus storage keeps its writes ordered on one
  lane of its own.

**Defaults.** Each value can be set explicitly. A node whose memory is unknown requires an
explicit size at startup and reports the setting to supply. An unknown CPU count gives the
data-path semaphore one permit.

| Setting | Default | What it limits |
| --- | --- | --- |
| Data and the four extras together | 70% of the node's memory | The most the node's graphs can hold |
| Data | 80% of that combined budget | The total for requests without an extra |
| Each extra | 5% of that combined budget | How far its kind of work can take the total above Data |
| Data-path semaphore | One permit per CPU | Concurrent data-path CPU work that cannot yield |
| Password semaphore | One permit | Concurrent password work |
| Control semaphore | One permit | Concurrent heavy control-plane CPU work that cannot yield |
| Connector semaphore | Half the blocking pool's thread ceiling | Concurrent connector-related blocking calls |

**Transition.** The mechanisms below are still present. Each is debt until its removal task lands.
Never extend, copy or cite one as precedent. New work adds no memory pool, memory class, worker
class or control-plane charge to a pool. The rules above on waiting and declared buffer bounds
apply throughout the transition.

| Current mechanism | Removed by |
| --- | --- |
| The `state_read` and `state_read_cache` pools | [Node Memory 06](https://app.clickup.com/t/86bd821t8) |
| The `management`, `commands` and `credentials` pools and the memory-class machinery | [Node Memory 08](https://app.clickup.com/t/86bd821tw) |
| The allocator watermarks and the memory-pressure pause | [Node Memory 12](https://app.clickup.com/t/86bd821vf) |
| Relay grants, capacity refusals, held deliveries and `REMOTE_RELAY_TOTAL_TIMEOUT` | [Node Memory 16](https://app.clickup.com/t/86bd8220c) |

### Saving state

- Each kind of runtime state has one way to be saved and one way to be copied. The regular save,
  `SYNC` and the last save of a stop all use them, and a new kind of state joins them in the change
  that adds it, by [Adding A Kind Of State](docs/src/shutdown.md#adding-a-kind-of-state).
- Nothing reports state as durable before it is forced to disk, and no replica confirms a copy it
  does not hold.
- A statement that waits for a save never holds up messages, transactions or a stop.

### Branch-local runtime state

- A branch-local runtime state kind, state a placement names by its branch, joins the shared
  periodic snapshot owner, `ReplicatedBranchState`, instead of a persistence path of its own: its
  branch task publishes immutable generations there, and the shared writer persists, announces and
  replicates them. The change that adds the kind also ships its fingerprinted placement identity,
  its archive section, its typed inspection, its external chaos coverage and its qualification
  ledger. The rows a reorderer holds and the records a correlator holds are the two exceptions: they
  have no archive section until [Graceful Lifecycle 05](https://app.clickup.com/t/86bd1jrzn) and
  [Graceful Lifecycle 06](https://app.clickup.com/t/86bd1jt22) add it together with their
  acknowledgements, because a source sends a row it was never answered for again after a restore,
  and an archived copy would come out beside it. [Data-Plane
  Concurrency](docs/src/data-plane-concurrency.md#periodically-snapshotted-branch-state) owns the
  carrier. A WASM guest saves after every callback, and its newest save is such a generation, so no
  message waits for a copy of it. [WASM State And Recovery](docs/src/wasm-state.md) owns the save.

### State tables

- Every runtime state a graph node keeps is a named table of its kind, declared once with its
  origin (built by work vs. waiting to be sent) and the changes it accepts, and readable through
  the typed `StateInspection` envelope (`StateTablePage`) by `SHOW <kind> <name> [MATERIALIZED]
  STATE <table>`. [State Tables](docs/src/state-inspection.md#guarantees-and-limits) names the
  state no statement reads yet and the state that stays outside inspection by decision.
- Branches are selected only by `WHERE` (over `partition`, `branch.<field>`, `state.<column>`, and
  table-specific key scopes); no statement gets a branch selection clause of its own.
- A change of runtime state (`DELETE` or `UPDATE ... STATE <table>`) is never a transaction step,
  never refuses input, never waits for a disk or a replica, and yields to every transaction: a
  transaction touching the target cancels the running state statement with a typed error while
  keeping what was already applied.
- Messages a graph node holds until it sends them on are read-only, and so are derived columns
  (such as `seen_at` and watermarks).
- No structure (no secondary index, cursor cache, or extra branch map) is added to a graph node for
  inspection or manipulation; every walk goes through the partition's ordered branch table,
  answers from published or batch-boundary state, bounds the page before it crosses the
  interconnect, and never changes the state it reads or holds up data-plane work.
- A continuation is a sealed position by values (partition, branch key, row value or opaque guest
  position), never a count of rows to skip and never readable or modifiable by a client; it
  outlives state changes and becomes stale only on another statement, state identity, partition
  count, bound WASM module or rotated continuation secret.
- WASM guest state is read and changed only through the guest's own exports (`nervix_state_tables`,
  `nervix_scan_state_table` on a scratch instance of the newest save, and `nervix_delete_state_rows`
  / `nervix_update_state_rows` on the live instance between callbacks). The guest's declared
  sensitivity is a trusted boundary: Nervix passes input-field sensitivity at initialization and
  redacts every column the guest declares as sensitive, while preventing a guest from copying
  sensitive input into a non-sensitive column is the guest author's responsibility.
- A change that adds a kind of runtime state or a table (or a new section, count or bound of an
  inspected kind) delivers its table declaration, its `SHOW` read, its `DESCRIBE` counts and every
  client surface in the same change, following [Adding A Readable
  State](docs/src/state-inspection.md#adding-a-readable-state).

### Inference

- Every inferencer runs through one implementation: the model runs once for each admitted batch,
  before any route, batched or one message at a time, and a route's `FLUSH` governs dispatch only.
  `STATE SCHEMA <schema> INITIALIZE { ... } SAVE { ... }` is a variation of one message at a time
  that carries named fields of an internal schema from message to message, never a second execution
  path, and an inferencer behaves differently with and without carried state only where [Carried
  state](docs/src/processors.md#carried-state) declares it: `INITIALIZE` sets every field once with
  `ZEROS` or a deterministic constant of its exact non-null type, `INPUTS` reads each field whole
  via `state.<field>`, `SAVE` binds each field directly to one model output port (never declared in
  `OUTPUT SCHEMA`), and all state fields advance atomically only for accepted calls.
- An inferencer form the grammar accepts is honoured by the runtime in the same change; no accepted
  clause, declaration or mode is stored and ignored. [Inferencer State And
  Recovery](docs/src/inferencer-state.md) owns the carried state's contract.

### WASM guest ABI

- Every export the host resolves on a guest is required, and a module without one fails
  instantiation rather than falling back to a host default. A change that adds an export adds in the same change
  its default in the Rust SDK's `Processor` trait and export macro, the export in the [Go
  sketch](docs/src/wasm-processor-guests.md#go-sketch) and the Rust and Go example guests, and the
  WAT fixtures that instantiate a guest. [WASM Processor Guests](docs/src/wasm-processor-guests.md)
  owns the ABI.

### Domains and external systems

- Domains are explicit and must already exist: there is no implicit, default or auto-created runtime
  domain. All entities are domain-owned; a globally scoped legacy lookup is technical debt, not
  desired behavior.
- Nervix never creates an external entity explicitly: it sends no create command, administrative
  call or declaration that creates a topic, queue, stream, subscription, exchange, table or other
  database object, collection, catalog, namespace or bucket.
- A driver's or server's implicit creation of an entity as part of its own semantics is that
  system's decision, as when a Kafka or Pulsar broker creates a topic a producer opens or MongoDB
  creates a collection on the first insert into it. Nervix never overrides it with a forced setting
  or with a check that refuses the entity, unless the statement itself declares that the entity
  must already exist, as a Pulsar `SUBSCRIPTION … PROVISIONED` does: its connector then checks the
  entity without creating it, and a missing one is a misconfiguration.
- An entity the external system does not create is provisioned by test setup, deployment policy or
  operator action. A connector looks it up where a read-only lookup exists, and a missing one
  surfaces by kind and name as an initialization or publish error in the misconfiguration class.
  [Verification of provisioned
  entities](docs/src/connector-contract.md#verification-of-provisioned-entities) owns the lookups.

### Acknowledgements

- Every holder answers each acknowledgement share it keeps exactly once. A path that drops a share
  unanswered or answers one twice is a defect.
- A node that can name the input rows each output row came from is pass-through: it gives that row
  shares of exactly those rows and answers at the node only the rows that end there. A WASM
  processor names them by the lineage its guest returns, in whatever mode the guest implements.
- An aggregating node, whose results cannot be traced to the rows they came from, is terminal: it
  answers each input row at its own completion point, a window at admission into its state and a
  query, in both matching modes, once its result batch is in the outgoing relay. Its results are
  new rows: each starts its own root on the domain's root tracker, resolved once per branch task,
  carries no share of any input row, and fails no input row when it fails.
- Only a `REQUIRED WAIT` dependency parks a share. A change that adds a node kind gives it its role
  in [Pass-through and terminal
  nodes](docs/src/data-plane-concurrency.md#pass-through-and-terminal-nodes).

### Planned operations cost backpressure, never data

- A cluster disruption alone can lose, refuse or repeat a record. Disruptions include node
  crashes, network partitions, failover or forced recovery of an unresponsive node, expiry of an
  operator's whole-operation ceiling, and external connections that close or stop answering with
  data in flight. Limit and report any loss to what the disruption forces.
  [Liveness and deadlines](#liveness-and-deadlines)
- After a multi-message transfer breaks partway, apply the statement's `ON LOST IN FLIGHT` policy
  to resend, count as delivered or fail its messages. Report and count each outcome. Never guess
  what the receiver kept or let a host, connector or fixed rule override the declared policy.
- Keep all accepted records through planned and routine operations (alteration, move, drain,
  cordon, rebalance, handoff, pause, quiesce, repartition, reconciliation retry, orderly restart)
  and healthy-cluster or internal-reconfiguration conditions (closed gate, full queue or buffer,
  held CPU permits, owner or channel replacement, slow consumer or peer, temporarily unplaced
  downstream consumer). Wait, hold or apply backpressure until placement or readiness is restored.
  Never negatively acknowledge, drop, fail, falsely confirm, return for resending or divert
  accepted work to an error route to make progress. Hold only as much and as long as the change
  needs.
- Internal planned behavior and internal reconfiguration never cause data loss. The only
  acceptable cause of data loss is a failure outside Nervix's scope, such as a physical server
  crash. Whenever internal reconfiguration leaves a required downstream part unplaced or
  temporarily unavailable, pause the data path through backpressure and resume automatically once
  everything is placed; never propose or implement refusing or dropping records as a substitute for
  pausing.
- Repair apparent deadlocks by reordering closes, drains and handoffs. Resending duplicates
  work for consumers that already took it, and a `MODE NO ACK` source loses it.
- Transient refusal or loss of accepted work is a defect regardless of its comments, docs, tests
  or Shuttle checks. Record existing paths on their ClickUp repair tasks. Never add, widen, rely
  on or cite them. Tests assert preservation.

### Liveness and deadlines

The interconnect's HTTP/2 pings and application-health probes, and membership (`TargetLeft`,
failover and resulting route changes), alone decide peer or connection liveness beneath every
exchange. A cross-node request, stream, relay delivery, acknowledgement, handoff, gate or drain step
may end unanswered only through liveness, its operation ceiling, the waiting caller's deadline,
or owner shutdown or cancellation.

- A busy, slow or backpressured live peer, including closed flow-control windows and waits for
  a queue, memory or a permit, costs time only. Surface a counterpart that never answers as a defect.
  No exchange, stream, request, delivery, task or step timer declares it dead or converts that
  defect into failure and retry. The transport has no per-stream progress timeout or per-request
  deadline class.
- Owners identify the kind of each absolute deadline. A whole-operation ceiling is an operator-set
  cluster parameter, node setting or Plexus clause documented as the operation budget
  (`REMOTE_RELAY_TOTAL_TIMEOUT`, `ENTITY_GATE_DEADLINE`, `DOMAIN_DRAIN_TIMEOUT`, shutdown timeout,
  `STOP` or backup `TIMEOUT`). A caller's deadline applies while it retains its input and waits
  for the answer, with a typed retryable refusal. Protocol timers include Raft elections and
  heartbeats, leases, and liveness pings and probes. A fixed constant, fraction or multiple of
  another setting never bounds a wait for a live counterpart. An inactivity bound restarts on
  every successful part.
- Retry admission, terminal acknowledgement, cancellation and status answers the other node
  needs until delivery, the peer's liveness ends or the operation ceiling passes.
- On expiry, fail only the bounded operation. Keep, return or carry its work. Never negatively
  acknowledge it, abort it in flight or reset it while a live owner or replica still holds it.
- These rules govern exchanges between nodes and within a node. External systems use their
  connector's operator-declared deadlines read through `ConfiguredDeadline`.
  [Bounds and deadlines](docs/src/connector-contract.md#bounds-and-deadlines)

The interconnect chapter owns the contract. [Cluster Interconnect](docs/src/interconnect.md#liveness-and-deadlines)

### Event-driven waits

- Use a timer when time is an input to the decision. These purposes are silence detection, a
  deadline or operation budget, a cadence declared in Plexus, periodic measurement, an outside
  system that cannot notify, deliberate pacing, and retrying a failure whose recovery nothing
  can announce. Give that retry its own declared setting and arm it only while a retry is owed.
- Subscribe to every input before reading any of them. Use an event to trigger a fresh read.
  Run one pass at a time and coalesce changes during it into one more pass. Wait until the
  exact instant when a time-dependent state will change. Publish only when state changes so a
  pass that wakes on its own publication converges.
- Wait for an input that can clear a failed step, and include each child task's completion in
  the wait. A node reads its files again only when SIGHUP asks it to; nothing watches or polls
  them, and no periodic check is kept beside the signal ([Node File
  Reload](docs/src/node-file-reload.md)). Send live events only through committed state or the
  interconnect, and preserve any
  announcement the waiter depends on. Declare each channel's capacity and keep the cooperative
  budget call in every loop.
- Declare each timer's purpose at its source operation. Existing polls carry a narrow expectation
  naming the ClickUp task that removes them. Use the event behind an existing poll when new code
  needs the same fact. Each changed polling loop names the inputs that will wake it. The set of
  polling expectations can only shrink.
  [Event-driven waits](docs/src/data-plane-concurrency.md#event-driven-waits)

### Time limits belong to whole operations

- An operator-requested operation waits for completion, cancellation or a limit the operator
  supplied. Node termination uses its termination timeout. Nervix-initiated changes use their
  declared setting. Outside or peer waits end at the system's declared deadline or peer failure
  detection.
- Tasks, branches, routes and unit handovers have no limits of their own. On stop, units finish
  the work they hold and end. An enforced operation or failure ends them immediately, without
  grace. Reorder an operation that waits on its own hold or other release. Never add a timer to
  break that wait.
- Specify every limit as a setting of its owning operation, a fixed contract or a derivation
  the contract fixes. Record existing unit graces and limit ratios on their ClickUp repair
  tasks. Never extend, copy or cite them as precedent. [Node Settings](#node-settings)

### Observability

- `info` is reserved for lifecycle, topology, startup, shutdown, administration and unusual state
  transitions. Per-message, per-record, per-batch, payload-bearing, duplicate-drop and branch-churn
  details belong at `debug` or `trace`.
- Hot-path logs and structured errors never expose sensitive payload values.
- [Metrics And Observability](docs/src/metrics-and-observability.md#connector-interaction-metrics)
  owns the connector-interaction families, their labels, lifetimes and inspection format.
- Server-served Prometheus exposition is encoded by the `prometheus` crate (`TextEncoder` over
  `MetricFamily` values gathered from a route-owned registry); never concatenate or hand-write
  Prometheus exposition text anywhere in product code.
- A hot-path metric or exposition series owner keeps single-series handles in a task-owned
  ordinary map and publishes immutable snapshots through `nervix_primitives::publication::ArcSwap`
  (with lock-free collector registration and unregistration on the route's
  `PrometheusExpositionRegistry` and lock-free series-count reporting for `DESCRIBE EMITTER`);
  never use `prometheus::MetricVec` on a data-plane hot path, because its internal
  `RwLock<HashMap>` is a hot-path lock.

## Node Settings

- Every `nervix-server` option belongs to a class-typed settings group or node provisioning
  (identity, addresses, TLS and resolver files, paths, bootstrap, trace export). Use one options
  file per area. Help lists class, default and derivation for the generated reference. The
  composition root constructs every owner and engine with resolved typed inputs. Prohibit
  `Default`, positional values and ambient configuration there. Validate client-local options
  by the same rules before connecting and keep them off the wire.
- Each group carries `Setting<D>` fields. Each `SettingDefinition` declares one sealed class
  (`Prerequisites`, `ClusterParameters` or `NodeCapabilities`), semantic value, name, single
  default, optional derivation and validation. Validate defaults and explicit values through
  the same typed boundary.
- A **prerequisite** is required to reach the live cluster and must be available before joining.
  Gossip and handshake carry it. At join or return, the leader checks it against every live
  voter. A refusal stops only that run. Justify any new prerequisite by showing why a cluster
  parameter applied by rebuilding its owner cannot express it. The chapter owns the closed list
  and timing bounds. [Node Settings](docs/src/node-settings.md)
- A **cluster parameter** defines cluster acceptance or guarantees. The first bootstrap alone
  seeds its Raft value, and every other start refuses the seed option. Only `ALTER CLUSTER SET`
  changes it. Validate at commit against existing Models and every admitted node's committed
  capabilities. Joining nodes check these constraints before ready. Apply live and rebuild
  owners that captured the value at construction in place. Joining or returning nodes take the
  live record and ignore stale local log values. Each operation retains its admission values.
  Registry validation and statement, Model or record outcomes use cluster parameters or fixed
  values only. Prohibit independent node flags or second defaults at consumers.
- A **node capability** declares what one node can carry, without changing cluster acceptance or
  guarantees. Detect or override it locally and announce via Raft. Placement requires its
  committed record. The owner announces each bound peers must honor (receive bound in that
  record, session limit at open, heartbeat at link open). Peers use the announced value without
  assuming agreement or using local defaults.
- Derive values from settings or the machine through named derivations on the owner. Each
  expresses a contract-fixed relationship, such as the detector's timeout from its heartbeat.
  Fractions, multiples and offsets chosen to reproduce a convenient default are hidden tunables.
  Copy a charge, chunk, deadline, default or bound only from the resolved setting or definition.
  Charges cover allocation at every valid value. Write defaults and bounds once at the owner.
  Dependent defaults stay `Option` at the edge until typed resolution. Preserve valid explicit
  values exactly and refuse invalid ones without rounding, clamping or reducing. Validate
  operator-supplied relationships before I/O and transitions at commit.
- Before binding any listener or opening any store, check environmental prerequisites including
  memory against budgets, directories and resolver. Failure refuses startup with a typed
  report naming the setting and values. [Startup preflight](docs/src/node-settings.md#the-startup-preflight)
- Set every embedded-library bound, deadline, capacity and pool explicitly from a setting,
  derivation or fixed contract, including HTTP, gRPC, WebSocket, consensus, databases, WASM,
  ONNX and connector drivers. Review catches omitted options.
- An embedded library's own default at the pinned release is the default of the Nervix value
  that replaces it: copy it, rule and all, citing the release and the library's name for it.
  That copy is not a hidden tunable. A setting that exists stays configurable; only its default
  moves into Nervix. Depart from the library's default only for how Nervix drives the library on
  one path, such as the interconnect, never for ingestors or emitters. A dependency upgrade that
  moves a library default revises every Nervix default copied from it in the same change.
- Declare fixed constants with `nervix::constant(fixed, reason = "...")` under
  `cfg_attr(nervix_lint, ...)`. Name the wire format, RFC, persisted layout, ABI, invariant or
  adopted library default that fixes the value. Use the maintained implementation's typed
  constant where it defines one.
  Cite the specification or owning chapter and add the contract there when needed.
- The connector epic owns external-system-dependent values as Plexus clauses or declared client
  keys. Node settings own host policy.
- Node capability and in-bound prerequisite timing changes work through a rolling restart in
  any order. Full effect follows the last adoption, with rollback in reverse. Other prerequisites
  change only by provisioning. Cluster parameters cannot change in a roll. Only prerequisites
  reject incompatible peers. Mixed values in the current shape add no alternate representation.
- Name each option for what reads it and what it is: its consumer (one service or operation, or
  `node-` for the node itself), then the transport when the consumer has several, the property, and
  the direction and unit when the value does not show them, such as
  `--client-session-grpc-server-https-listen-addr` beside `--endpoint-https-listen-addr`. A protocol
  or library word alone never names a consumer. A control several services read stays one option
  named for its actual shared scope, such as `--public-listener-*`, and its help names every
  consumer. The definition's `NAME`, or the provisioning argument, is the one source of every
  spelling: the environment twin is `NERVIX_` plus the name in upper snake case, and a cluster
  parameter's `ALTER CLUSTER SET` keyword is that upper case too. A rename replaces every spelling in
  one delivery, with no alias. [Option Names](docs/src/node-settings.md#option-names)
- Expose resolved settings with secrets redacted, including per-node capabilities and
  committed-versus-running drift.
- Server command-line, startup settings or initialization changes update the operator's generated
  startup command, chart and example in the same delivery, verified by the server image
  deployment check. [Kubernetes operator](docs/src/installation-kubernetes.md#deployment-qualification)
- A node reads each file a `nervix-server` option names as it starts and again only when SIGHUP
  asks it to reload its files; one round checks every such file and the node applies the whole set
  or none of it. A new option whose file a running node keeps using joins that reload in the same
  change: one check shared with startup, an apply that cannot fail once checked, no change for a
  file that holds what the node uses, a typed refusal that names the input by its role and never a
  secret or its path, help that says SIGHUP rereads the file, and the documentation and evidence the
  [checklist](docs/src/node-file-reload.md#adding-a-node-local-file-input) lists. A new option whose
  file the node never reads again, such as a directory it writes, says in its help when the node
  reads or writes it.
- `nervix::hidden_tunable` rejects governed numeric constants and literals choosing durations,
  capacities, channel capacities or permit counts outside definitions, group defaults, typed
  derivations or fixed contracts. It rejects duration multiplication or division by numeric
  literals outside the setting's definition. Review all other arithmetic and whether derivations
  follow the contract. A value outside the setting classes requires a reason-bearing fixed
  declaration. Retained exceptions need a reason-bearing expectation on the single site naming
  its repair task. [Hidden Tunables](docs/src/architecture-enforcement.md#hidden-tunables)

## Licensing

- A licensed permission comes from the node's published `LicensingPolicy`. Owners read its typed
  verdict, and metrics and inspection report from the same authority. A signature, a successful
  request, a stream hint or connectivity on its own grants nothing.
- A licensing command carries its inputs, including observations of time. The state machine
  performs no clock or network I/O. Licensing time moves forward through committed commands.
- Verify decisions and trust against the committed identity and activation on apply, and rebuild
  verification from the original signed bytes on state load and snapshot installation.
- Licensing never limits base features. The free policy disables optional capabilities. Firm
  ephemeral expiry uses the committed stop gate, and transitions preserve their committed grace.
- Use the Component values and shared-crate pins in [Sources of Instruction](#sources-of-instruction)
  for work spanning Nervix and the licensing service.

## Cryptography

[Cryptography](docs/src/cryptography.md) owns the boundary, the algorithm policy, the classification
register, the inventory, the check and the count these rules refer to, and their evidence.

- Nervix-authored cryptography (TLS providers, digests used for security, secure randomness,
  password and key derivation, authenticated encryption, key wrapping, keyed lookup tags, signing)
  comes only from the `nervix-crypto` boundary on AWS-LC.
  `nervix-crypto-policy` names TLS algorithms and `nervix-tls` publishes the outward policy; neither
  implements any. `just ratchet`, in `just validate`, refuses every other authored use, which the
  stable source parser finds in every configuration, `nervix_lint` included; no baseline admits
  one.
- Anything that protects confidentiality, integrity or authenticity uses an algorithm AWS-LC
  provides and FIPS 140-3 approves.
- A non-approved hash (BLAKE3, MD5, SHA-1, xxHash, CRC) is allowed only for a non-security purpose,
  which the site records and the chapter's classification register lists; a BLAKE3 operation,
  import or field records it in a Rustdoc line beginning `Non-security BLAKE3:`. A security purpose
  takes SHA-256 from the boundary.
- The interconnect's TLS algorithms are a fixed contract, never a setting. Every outward TLS
  listener or client takes the committed policy through `nervix-tls`; one whose driver owns its
  configuration joins the chapter's known gaps in the same change.
- No change adds a dependency that brings a cryptography implementation other than AWS-LC into the
  `nervix-server` product graph; a connector need that cannot be met is recorded on its connector
  epic.
- The product links one AWS-LC module: `aws-lc-sys`, or `aws-lc-fips-sys` alone in the FIPS build,
  the `fips` feature of `nervix-server` and `nervix-cli`. Each crate that links AWS-LC selects the
  FIPS module under its own `fips` feature, as `aws-lc-rs` does, and the FIPS build enables it. A
  second module or version, or a crate in the FIPS build that depends on `aws-lc-sys` without being
  such a selector, is a defect that `just ratchet` refuses. An `aws-lc-rs` upgrade that moves to
  another `aws-lc-sys` or `aws-lc-fips-sys` moves Nervix's `rust-rdkafka` fork to it in the same
  change.
- The `non_aws_lc_crypto` count, of each dependency edge of the `nervix-server` normal and build
  graph onto a crate implementing other cryptography, only decreases until the FIPS migration and
  the connector epics drain it; `just ratchet --show non_aws_lc_crypto` lists every edge.
- A change to the boundary, the algorithm catalog, the outward policy or a governed TLS path runs
  the focused checks the chapter's
  [evidence](docs/src/cryptography.md#guarantees-limits-and-evidence) names. A change to a signed
  document's shape rewrites and commits both AWS-LC builds' vectors together
  (`just signature-vectors ordinary` and `fips`), and `just test-signature-vectors` verifies both
  on either build.

## Maintained Implementations

Use maintained or approved custom implementations for external protocols, formats, encodings
and algorithms (HTTP, WebSocket, TLS, DNS, URLs, MIME and multipart, JSON, CSV, base64,
percent-encoding and RFC 3339 dates), including handshakes, escaping, quoting and compression.
Reuse the workspace's maintained implementation or add a maintained crate within the
[Cryptography](#cryptography) rules. Fix shortcomings upstream or in a maintained Nervix fork.

Prohibited fragments include

- Inline syntax generation by concatenation, `format!`, `write!`, `push_str`, byte literals,
  `extend_from_slice` or joined delimiters.
- Inline parsing by splitting delimiters, scanning terminators, matching keywords or reading
  lines in place of the parser.
- Caller-specific subsets limited to one version or variant, the common case, or omitting
  escaping, continuation, extensions, errors or limits.
- Reimplementing the library's framing, escaping, checksums, handshakes or negotiation, or
  post-processing its output to change it.
- Pinning a negotiable version or variant without a documented contract requiring it.

Internal, tiny, temporary, single-use, faster and probe fragments are also prohibited. A larger
dependency, larger change or nearby example never justifies one.

A custom implementation requires evidence that no maintained implementation can express the
contract or that its measured cost exceeds what the product can afford. It must meet all
four conditions.

1. **Isolation.** One crate or module names the specification in its ownership contract. Only
   it produces or parses the syntax, and callers reach it only through its API.
2. **Tests.** Bolero properties cover every owned encoding, unit tests cover specification
   examples and edge cases, every parser has malformed-input targets, and an existing reference
   implementation gets differential tests even when the product does not use it.
   [Property tests and fuzzing](#property-tests-and-fuzzing)
3. **Typed API and complete scope.** Expose messages, fields, states and errors without raw
   syntax. State supported versions, variants and extensions and reject everything else with
   a typed error. Own every allocation and wait bound. Implement the entire stated contract.
4. **Prior approval.** Report contract, maintained-implementation evidence and scope to the
   human directing the session before writing it. Record approval on the owning ClickUp task.
   It covers only that contract and scope. Expansion needs new approval.

Plexus, client session protocol, interconnect, stored and archive shapes each have one owning
implementation on maintained lower layers (for example FlatBuffers, rkyv and Arrow), as their
chapters specify. Connector codecs use maintained or approved parsers or tokenizers for external
syntax and own only mapping to Arrow builders. [Columnar data plane](#columnar-data-plane)

Only fixtures excluded from every product build (`tests/` or `#[cfg(test)]`) may write or parse
external bytes inline, solely for exact or malformed test inputs such as scripted HTTP, Redis
or NATS peers. Product code never calls them. Record existing product fragments or custom
implementations missing a condition as ClickUp defects. Never extend, copy or cite them.

### HTTP

Use `reqwest` for HTTP, or `hyper` where `reqwest` cannot express the contract. Use `hyper-util`
and `tower-http` for their services and `tokio-tungstenite` for WebSocket handshakes. The node
resolver handles budgeted dialling and `tokio-rustls` handles TLS below HTTP. Hand their stream
to `hyper`, which speaks every HTTP byte. No approved custom HTTP implementation exists.

- Never assemble request or status lines or header blocks inline, or parse a head by splitting
  `\r\n` or `:`, scanning `\r\n\r\n`, reading to a blank line or using `httparse` directly.
- Never frame bodies inline by counting `Content-Length`, encoding or decoding chunks or
  reading to connection close.
- Never implement inline `CONNECT` tunnels, proxy exchanges, `Upgrade` handshakes or
  `Sec-WebSocket-Accept` derivation.
- Negotiate all supported HTTP versions, including HTTP/2 through ALPN, unless a documented
  contract requires a pinned version.
- Follow redirects by issuing new requests through the same stack. Never rewrite the request
  or connection in place.

Only `nervix-scenarios` under `tests/` depends on `httparse`.

## Failure Handling and Panics

### Typed error conversions

- Fallible operations return `error_stack::Result<T, E>`, with `E` a semantic `thiserror` enum owned
  by the module that decides what the failure means; a bare `Result<T, E>` lacks the contextual
  `Report`. Extend the owning module's enum when one already represents the operation; a second enum
  for the same failure is a duplicate to remove. `anyhow` is only for boundaries where callers
  cannot make a semantic choice, and `String` is never a domain error type:
  `just validate-typed-errors`, in `just validate` with no baseline, rejects `Result<_, String>` in
  product code, and the `nervix::bare_error_signature` diagnostic rejects replacing a `String` error
  with an unreported failure, through aliases, associated outputs, generic calls or inferred future,
  stream and closure contracts included.
- Variants carry the values a caller can act on as typed fields, never preformatted reasons.
  Validation failures identify the owning node, the route when the contract is route-local, the
  operation and the relevant fields, never sensitive payload values. Hot-path errors format no
  per-row or per-batch message when the variant names the failure; formatting happens at the
  reporting boundary.
- A report is created at the failure, and each layer that changes its meaning adds context with
  `change_context`; never format a cause into a `String` field or clone `current_context()` to
  satisfy a signature. A context names its own operation and neither prints its `#[source]`, which
  the frame beneath records, nor repeats a node or domain named above it. Fixed wire, ABI, stored
  and public outcomes are projected from the report only where they are constructed.
- A reporting boundary renders `{error:#}`, since plain `Display`, `to_string` and `%error` show
  only the outermost context and attachments are not part of the chain; a tracing field records a
  report as `%format_args!("{error:#}")`, which the `nervix::partial_report_field` diagnostic
  enforces.
- A decision reads typed data (the current context, a typed context beneath it, a typed field),
  never rendered text. A foreign trait that accepts only a standard error receives one holding the
  whole report, never a clone of its current context.
- Pure conversion refusals, cancellation signals, semantic row, record and wire outcomes and modeled
  library error contracts carry a reason-bearing `nervix::error_boundary(outcome|library, ...)` at
  the exact error type or return contract, naming the actual behavior and never inherited from an
  enclosing callable, module or package; no numeric allowance replaces it ([Errors And
  Diagnostics](docs/src/errors-and-diagnostics.md)).
- Text naming a branch uses the runtime's `BranchScope`, the key's fingerprint, never its
  field values. Parse errors report precise expected and found tokens with renderable source spans,
  and messages prefer semantic labels to generic ones.

### Fatal stops

- **Immediate local database and node-owned file failures.** Route every local node and consensus
  database call (open, read, iterate, write, sync, close and engine background poison) through the
  storage-failure owners (`src/local_database.rs`, `crates/consensus/src/local_database.rs`) and
  every node-owned file operation (resource store, snapshot staging, and consumer reads of
  installed lookup files, WASM modules, protobuf sources/imports and VHOST TLS material) through
  `NodeFiles` (`src/node_files.rs`). A genuine storage fault ends the process immediately with
  status `1` before returning to callers and never enters save, drain, handoff or retry. Keep
  typed non-fatal errors for absent keys/files, validation or decode refusals, quotas,
  cancellations, operator-supplied files (including SIGHUP reload candidates and storage-key
  inputs), connector-held files and ONNX model/weights load errors
  ([Local Database Failures](docs/src/shutdown.md#local-database-failures),
  [Storage Faults In Node-Owned Files](docs/src/shutdown.md#storage-faults-in-node-owned-files)).
- **No lower-level panic catches and fatal host invariants.** Every native panic and broken host
  invariant ends the affected process immediately (or poisons the session in the embeddable client
  library, using `Poison::run_to_its_end` so callers never wake before poison is recorded, and
  stopping reconnect loops immediately on `ClientError::Fatal`). See [Panics and
  recovery](#panics-and-recovery) for `nervix::panic_boundary`, `nervix::caught_panic` and
  `just validate-panic-boundaries`.
- **Preload native libraries before serving.** Load mandatory ONNX Runtime and probe optional
  CUDA/NVML capabilities once during startup preflight under its detection timeout; refuse to start
  if ONNX Runtime fails to load, and exit immediately if a startup probe stalls. Graph binding,
  validation, execution, recovery, relocation and placement reuse startup's outcome and never open
  a native library after readiness ([Native Libraries](docs/src/node-settings.md#native-libraries)).
- **One bounded fatal shutdown owner.** Route unexpected vital-service endings (gossip, public
  listeners) and fatal reports through the single shutdown coordinator
  (`--shutdown-fatal-timeout` / `NERVIX_SHUTDOWN_FATAL_TIMEOUT`, default `30s`, monotonic deadline
  armed at first detection, OS-thread watchdog with 25 ms diagnostic handoff). The earliest fatal
  deadline survives later reports; immediate fatal exits interrupt every phase without waiting on
  blocked loggers, stalled workers or peer coordination
  ([Fatal Shutdown](docs/src/shutdown.md#fatal-shutdown)).

### Panics and recovery

- A panic ends the process where it starts. Each executable calls
  `nervix_primitives::panic_endpoint::install` among its first steps; the endpoint writes one
  record and exits with status 1 before anything unwinds. Below that top level, never catch,
  re-raise or hook a panic: no `catch_unwind` (a future's or stream's included), `resume_unwind`,
  panic hook or reading of a task's panic. A `nervix_primitives::task` join re-raises a task's
  panic in its awaiting task, and its only error is `Cancelled`. Only a function declaring
  `nervix::panic_boundary(process | client | guest | join, reason = "...")` on itself observes a
  panic: the endpoint and the browser console's `main`, a client binding's entry and the client
  host's session call (which poison the session and raise the fatal client error), the WASM guest
  SDK's export wrapper and the task join. `nervix::caught_panic` and `just validate-panic-boundaries`, which reads inactive `cfg`
  code and macro bodies as text, enforce this in non-test code; harnesses keep their catches. A
  test whose evidence is a dying program runs a real process
  ([Panics End The Process](docs/src/errors-and-diagnostics.md#panics-end-the-process)).
- A genuine host invariant failure is fatal whether it is a panic or a typed impossibility: a
  typed impossibility ends the process through the fatal stop, with a cause naming the work.
  Malformed external input, validation refusals and guest traps stay typed outcomes and are never
  implemented with a panic.
- Replace bare `unwrap` and `expect` with `meticulous`'s `ResultExt` and `OptionExt`, imported as
  `use meticulous::{OptionExt as _, ResultExt as _};` to avoid colliding with `error-stack`'s
  `ResultExt`. The method says why failure cannot happen: `assured` (by construction or target
  platform), `verified` (checked earlier in the same code) or `todo` (not implemented yet), and its
  reason states the actual guarantee: `verified("the has_errors branch above already returned")`,
  not `verified("parse must succeed")`.
- A site with no guarantee is a defect, not a renamed `unwrap`: propagate a typed error or make the
  invariant hold in the type, and never invent a guarantee. A build script is the exception and
  panics with its cause.
- `let _ = …` states no recovery class. Use `nervix-recovery`'s `discarded` with the reason dropping
  is correct, or `reported` where the call is the failure's only witness.
- A failed channel send means no receiver is left: `means_shutdown` when it stopped with its node,
  domain or task, `means_peer_left` when the requester, session or observer withdrew. A receiver
  held as long as its sender is a guarantee, so its absence takes `assured` or `verified` and
  panics.
- A `watch::Sender` whose value must be current for later subscribers uses `send_replace`; a failed
  `send` keeps the old value, so discarding its result publishes a stale one.
- Arithmetic is checked, because bare `+`, `-` and `*` wrap silently in release builds: sizes,
  offsets, counters, capacities and timestamps from untrusted or unbounded values use `checked_*`
  and say what bounds them. An overflow ruled out by construction takes `assured` or `verified` with
  the bound as its reason, and one a caller, payload or configured limit can reach is a typed error.
  `saturating_*` and `wrapping_*` serve only computations whose meaning is saturation or wrapping,
  such as a clamped backpressure budget, a bounded retry delay or a hash mixer, and the site says
  which.
- Related compile-time constants make their relationship executable: name the independent policy
  inputs, derive the rest with const arithmetic, and assert what derivation cannot express with
  static `const` assertions, as a capacity partition asserts that each required reservation is
  nonzero, that they fit the owning capacity and that they sum to it. Never align independent magic
  literals by hand.

## Engineering Conventions

### Structure and control flow

- Organize modules by ownership. Avoid technical grab bags such as `clients`, `helpers`,
  `utils` and `common`. Shared logic gets a focused abstraction. Setup, configuration
  interpretation, state transitions, I/O, encoding, decoding and lifecycle stay on their
  owning structs.
- Use inherent methods (`&self`, `&mut self`, `self`) for behavior of a model, AST, runtime
  object or domain type, including private helpers. Put enum predicates on the enum. Reserve
  free functions for symmetric operations on independent types, parser-combinator plumbing
  and small lexical primitives without an owner.
- Collapse duplication into the owning parser, model or runtime path and remove obsolete
  layers. Add wrappers, adapters or helpers only to reduce total complexity or isolate a
  real boundary.
- Prefer named, sequential steps to dense expressions. Reject multi-stage iterators that
  select, reject or classify, nested closures, expression-position `match` to save a binding,
  and lines performing unrelated steps.
- Unpack `Option` or `Result` with `match`, `if let`, `let ... else` or `?` and continue in
  statements. Write explicit arms for adapter chains (`map` then `unwrap_or_default`,
  `and_then` then `ok_or_else`), `map_or`, `map_or_else` and statement-block closures. A single
  non-deciding transformation is fine (`map_err` or `ok_or_else` into `?`, `unwrap_or` for a
  default). Keep sequence pipelines (`map`, `filter`, `collect`) whose closures only shape
  elements. Name steps that decide, branch, accumulate or fail.
- In `if` conditions, prefer `if let` and `if let` chains when clear. Use `matches!` where
  that form is unclear or outside an `if` condition.

### State and types

- Absence is `Option`, and distinct semantic states are enum variants with their own data, never
  `0`, an empty string or collection, a numeric extremum, an all-zero hash or a reserved identifier,
  which a named constant does not repair. Keep related state and data together so callers cannot
  construct contradictory combinations. Genuine zero counts, empty content, documented
  scalar-function results and format signatures remain ordinary values.
- Unavailable expression scopes and internal special cases are typed variants or internal-only
  structures, never fabricated names that flow through user-name resolution; diagnostic labels and
  display strings describe a typed state and never select behavior.
- A default is a valid value with the intended meaning, never a substitute for missing required
  state, a failed conversion or a type mismatch: validate at the owning boundary and propagate a
  typed error.
- A required external encoding or packed atomic representation may use raw tags only inside its
  owning boundary, documented there, behind an API that exposes typed states and enforces valid
  transitions and bounds; its sentinels never leak into Models, plans or callers, and no lock is
  added merely to replace an atomic encoding with an enum.
- A structure that can hold a value with a contradicting description of it, such as a string payload
  labeled as an integer or a wire schema paired with a format that reads another kind, is wrong: put
  the kind and its payload in one variant or let a type parameter drive the value's type, then
  delete the consistency checks and unreachable mismatch errors. A hot path may carry a descriptor
  beside its value only where deriving it per batch or row is a measured cost; such a site is agreed
  with the user before it is written and carries a comment naming the path and the cost.
- Avoid tuples beyond a trivial local pair, nested tuples, and tuples shaped by whatever the
  construction site produced. Returns of three or more elements, map keys and values, iterator
  accumulators and channel payloads of several unrelated values are named structs with named fields,
  declared inside the function when their use stays there and at module level otherwise; a type
  alias for a tuple is not a name for its elements.
- Internal runtime, application, persistence and domain-clock time uses semantic datetime or
  timestamp types, never raw Unix integers. A length of time in a Model, a plan or a public value is
  a `DURATION` or a typed duration, never a bare integer with an unwritten unit; a clause's fixed
  duration may stay the text its statement wrote, read only by the vocabulary's one duration parser.
  Nanosecond integers, since the Unix epoch or of elapsed time, are boundary representations for
  serialization, public or cross-node protocols and Arrow timestamp and duration arrays, converted
  to the typed value immediately after decoding and back only at the boundary.

### Collections, conversions and sharing

- Do not scan a `Vec` to look a value up: "`n` is small" needs proof at the call site that keeps
  holding as domains, graphs and clusters grow. Key the data: `BTreeMap` for small keys where
  ordered comparison costs less than hashing, `HashMap` otherwise, and `IndexMap` or a sorted
  sequence with binary search where order must be kept and keys resolved, never a map and a parallel
  order sequence kept in sync by hand. Sequence types are for genuine sequences, a surviving scan
  states the bound that makes it correct, and a sorted invariant uses `sorted-vec`'s `SortedVec` or
  `SortedSet`.
- Values shared and living together belong in one named struct behind a single `Arc`, with a thin
  cloneable handle over it; a type accumulating independent `Arc` fields is a missing struct whose
  every clone pays one refcount per field, per batch on a hot path. A field keeps its own `Arc` only
  when a second owner outlives the handle's borrow, and says who that owner is. Never wrap a handle
  that is already one `Arc` in another.
- Convert through `From` and `Into` when total and `TryFrom` and `TryInto` when fallible,
  classifying the failure like any panic site. `arch-into` covers pointer width and
  `nervix-approx-into` integer and floating point: `approx_into` rounds to the nearest representable
  value, and `try_approx_into` gives a float no integer value unless it is finite and in range.
- `as` is denied workspace-wide by `clippy::as_conversions`, so a cast is written as its operation:
  `cast_unsigned` for a two's complement reinterpretation, `addr` for a pointer's address, a typed
  binding or annotated collection for an unsizing coercion. The rounding and truncating casts live
  inside `nervix-approx-into`, each behind an `#[expect(clippy::as_conversions, reason = "...")]`
  naming the operation, and generated code that casts carries a reason-bearing `#[expect]` its build
  script applies.
- Prefer deriving declarative enum string conversions and metadata with `strum` (`AsRefStr`,
  `EnumString`, `EnumProperty`, `FromRepr`) over manual match-based helpers. Parse URLs and URL-like
  service addresses with the `url` crate, never by splitting schemes, authorities, hosts, ports,
  paths or query strings by hand, unless the format is not URL-compatible.

### Hygiene

- Do not add `#[allow(...)]` annotations without explicit approval.
- Do not keep browser callbacks alive with `std::mem::forget`, `Closure::forget`, leaked boxes or an
  equivalent lifetime leak; use explicit ownership and cleanup or a crate-managed abstraction.
- Preserve unrelated user changes in dirty worktrees.

## Architecture Rules and the Debt Ratchet

[Architecture Rules And The Debt Ratchet](docs/src/architecture-enforcement.md) owns the complete
contract matrix, source-contract annotations, source and compiler scope,
report identity and reuse, the analysis toolchain and its upgrade, qualification and its CI
selection, what each form of evidence establishes, and the workaround audit and its review limits.

### Source contracts

Real Nervix compiler diagnostics, across the complete declared configuration matrix, check Model
consumption, language and connector dependencies, recurring cluster awaits, node identities, installation state,
synchronization, failure signatures, discarded outcomes, canonical panic APIs, report-bearing
tracing fields, integer and `Duration` clamped arithmetic, `Option` and `Result` adapter control
flow, [numeric policy outside declared settings](#node-settings), [branch collection
ownership](#a-branch-owns-its-runtime) and the [host services a connector
declares](#connector-crates). Finite API recognition is Rust
code in the rules, and no policy is inferred from filenames,
sharing traits or method names. Contracts and reviewed exceptions live beside their source owners
under `cfg_attr(nervix_lint, ...)`, move with their module, and state the actual recurring,
lifecycle, observer, outside or bounded execution with reasons and bounded identities; no owner
catalog, count allowance or filename exception substitutes for one.

- `nervix::layer` marks each documented layer boundary, including `connector_declarations` for the
  driver-free declaration contract and per-connector declaration crates. Connector declaration
  crates declare `nervix::connector(declaration, reason = "...")` so vocabulary, language,
  decisions and edges may consume them; connector driver crates declare
  `nervix::connector(implementation, reason = "...")` and `nervix::input(plans, reason = "...")`
  and are refused in primitives, connector declarations, vocabulary, language and decisions by
  `nervix::connector_dependency`. Connector engines and their contract declare
  `nervix::input(plans, reason = "...")`, because their layer grants no permission to consume
  configuration Models. `nervix::value(model, ...)` marks the public configuration union,
  `nervix::value(name, ...)` shared name types, `nervix::value(cluster_access, ...)` the cluster
  observation capability, and `nervix::value(client_config_entry|client_config_key, ...)` the
  client-configuration entry and declared-key types, as reviewed semantic roles rather than
  spellings. `nervix::undeclared_client_config_read` refuses direct `ClientConfigEntry::key`
  inspection or destructuring and ad-hoc `ClientConfigKey` construction inside non-harness
  connector implementations. Resolved references and normalized interface and body types enforce
  the Model and language boundaries, recurring data-plane call edges diagnose awaited cluster
  access, and language dependency and inactive import provenance stay a separate source and
  manifest check.
- `nervix::value(host_handle, ...)` marks a handle a host gives the connector it drives, and each
  public method of one names the service it hands over with `nervix::host_service(<service>, ...)`.
  `nervix::host_services(<service>, ..., reason = "...")` on a crate, module, type, trait,
  implementation or function lists the services its code reaches; the narrowest such contract
  replaces a wider one, and `nervix::undeclared_host_service` refuses a call, qualified call or
  function reference that reaches a service it does not list, or that no contract covers. Harness
  code, outside the product layer order, declares none. The finite list of services is Rust code
  in the rules.
- `nervix::timer(<kind>, reason = "...")` classifies one resolved timer operation.
  `nervix::timer(caller, ...)` gives each caller of a shared timer helper the obligation to classify
  its call. `nervix::undeclared_timer` enforces the rule across the checked configurations.
- `nervix::identity(node, ...)` marks the shared vocabulary identity types and every field,
  parameter, alias or return interface whose value is a node identity; a mixed aggregate is not one
  because one member is typed.
- `nervix::state(installed, ...)` marks installation-only fields and fails on a resolved `RwLock`
  anywhere in their representation, and `state(mutable, ...)` marks genuinely replaceable fields
  with their lifetime reason; `RwLock<Option<name or shared handle>>` without a lifetime contract
  needs explicit review and proves no write-once behavior ([Typed
  States](docs/src/typed-states.md#source-owned-identity-and-installation-contracts), [Data-Plane
  Concurrency](docs/src/data-plane-concurrency.md#resolved-architecture-boundaries)).
- Supported local helper and callback edges are re-evaluated, and callee and trait contracts cross
  compiler metadata boundaries: a hot caller of a lifecycle-only helper is diagnosed, and unknown
  dispatch needs a callable source contract or a diagnostic, never an inherited cold module
  classification. Disjoint structural and primitive provenance checks still cover inactive cfg and
  authored macros ([Data-Plane Concurrency](docs/src/data-plane-concurrency.md#source-contracts),
  which claims no universal ownership proof).

An exception is a reason-bearing expectation on one operation, `expect_lint!` included, and retained
debt names its repair task, which passes to another task only with the approval of the human
directing the session, recorded on both tasks; a blanket `allow` and a broad, undocumented,
unfulfilled or widened expectation fail, and expectations never form a second allowance catalog.
Generated reports are outputs under `target/`, never enforcement inputs. A new or changed semantic
rule ships with allowed and rejected compiler fixtures distinguished by the resolved fact,
false-positive and false-negative controls, precise diagnostic and span assertions, and invalid,
unfulfilled and widened-expectation checks; source rules also qualify inactive configuration and
authored macro fragments, and bounded Bolero properties qualify changed source parsing and lossless
tooling representations. A replaced detector and its numeric entry go at the same cutover.

### Analysis toolchain

Repository enforcement that reads or writes compiler evidence belongs in the isolated
`tools/nervix-lint` Rust workspace: the driver, report vocabulary, ratchet binary and compiler
fixtures with their macro crate. Matrix reports, compiler side reports, compilation records,
completion evidence and audit reports are consumed through their shared Rust types; Python under
`scripts/` neither reads nor writes them. Add a structural count or gate rule to `nervix-ratchet`,
and give each tooling encode/decode pair its registered bounded Bolero property. Source validators
for primitives, clocks, typed errors and mode dependencies, and the coverage, Bolero and CI runners,
keep their own inputs and evidence; they may invoke the Rust owner as a process without interpreting
its compiler evidence.

The synchronization driver, its isolated artifacts and Bolero's sanitizer campaigns build on the
[pinned nightly](#commands-and-documentation) with its compiler flags. An upgrade moves every
declaration of that nightly in one change that keeps every compiler fixture's result. The driver's
workspace wrapper composes beneath the configured kache. Analysis requires current source,
annotations, rule, dependency and configuration inputs and complete declared target evidence, zero
findings included, and missing evidence rebuilds only isolated authored artifacts in a supported
cache namespace. `just test-typed-ratchet` and `just qualify-typed-ratchet-cache` qualify the
diagnostics, the current paired API doctests and completion and cache behavior. Tooling Bolero
targets use the shared inventory and CI policy, and native coverage uses matching LLVM tools.

### The ratchet

Architecture debt is counted and only decreases. `just ratchet` counts oversized files, actual Rust
cast expressions, struct fields whose presence depends on `cfg(feature = "testing")` and functions
whose cyclomatic complexity exceeds 30 over tracked and newly authored Rust,
[`non_aws_lc_crypto`](#cryptography) over the product dependency graph, and
[`branch_inversions`](#a-branch-owns-its-runtime) over the complete checked compiler matrix.
`timer_expectations` pins the resolved polling waits from that matrix. Removing an expectation
updates its set and count together with `just ratchet --update`. A wait that moves with its owner,
or whose expectation passes to another task, lists its accepted and new identities under
`timer_expectation_renames`, keeping its operation and its reason apart from the task it names.
Its stable source parser sees inactive branches and named or tuple fields; raw identifiers, import
aliases, qualified paths and conditional documentation attributes are not those facts. CI fails
when a structural count exceeds `debt-baseline.json`. A change may lower a count, never raise one;
when a count falls, run `just ratchet --update` and commit the baseline.
The branch ownership baseline also pins the resolved declarations. Its count and set of sites can
only shrink, and each existing expectation names the task that will remove it. A change that renames
the item holding a pinned declaration lists the accepted identity and its new one under
`branch_inversion_renames`: the gate applies each rename to the accepted baseline and refuses one
whose old declaration the change still holds or whose new identity was already pinned, and
`just ratchet --update` drops a rename with the site it renamed.
`just ratchet --show <count>` lists a count's sites. Some defects have no count: the gate refuses
authored cryptography outside AWS-LC and a second AWS-LC module outright, whatever the baseline
holds.

Complexity is measured by the cargo-crap version `nervix-ratchet crap` pins, which
`just install-cargo-crap` builds through kache; another version is refused, and an analysis that
misses a source never reads as zero. That count, which reads no coverage, is the mandatory
complexity verdict: a new function above 30 fails `just validate` and the `checks` job, and
decomposing it is the repair.

A rule that misjudges code is repaired in the rule, or the misjudged operation carries a narrow
reviewed exception; correct code is never reshaped only to satisfy it. Respelling an operation,
splitting one lookup into two, moving code into a helper or another file, or defaulting a failure to
lower a finding is a workaround, and the owner it degraded keeps the repair. `just lint-audit`
reports resolved workaround candidates, attributed to the commits and counts that introduced them,
as review input under `target/`; dispositions and measurements belong on the owning task. A claim
that a workaround costs performance, or that its repair saves it, needs that provenance and a
same-host measurement of the lookups, comparisons and allocations it changes over hit-heavy and
miss-heavy keys; a lower count or a shorter function is not a speedup.

## Specifications

Define externally observable concepts, states, guarantees, interfaces, limits, failures and
behavior changes. Keep implementation material out of specs and proposals, including code
sketches, type definitions, paths or module lists, line references and size estimates.

Deliver one complete document unless the user requests phases, milestones or staged delivery.
Verify claims against the current system and resolve every design question. Defer work or mark
open questions only at the user's request or with their agreement.

## Validation and Testing

- A held-session scenario step that receives `OutcomeUnknown` for a transaction-binding command
  learns the outcome on the current leader using the same prepared command, execution reference
  and transaction position. It retains the answering session for later binding commands and
  preserves the original exchange while it still has observations or unread work. Raw probes
  that deliberately assert an intermediate disposition keep that observation. [Integration Test
  Lifecycle](docs/src/integration-test-lifecycle.md#product-deadlines-and-harness-deadlines) owns the harness
  contract.

### Test-first changes

- For bugs, add or identify a focused test or Cucumber scenario. Confirm the expected failure
  before implementing, rerun until green, then run broader validation.
- For new runtime, persistence, API, CLI, scheduling, cluster, metric or domain behavior, add
  or update public-interface Cucumber coverage and confirm the expected failure before product
  changes. Unit tests supplement coverage of Plexus, HTTP and public API behavior, cluster
  state, runtime output and persisted state. Replacing such scenarios requires the user's
  explicit approval for the task. Executable statements with application or runtime handling
  fall under this rule.
- Parser-only work needs nearby positive and negative parse and completion-context tests
  guarding against grammar-branch leakage. Cover completion of composed phrases.
- A new window aggregate exposes structure in `DESCRIBE WINDOW PROCESSOR`, evaluated argument
  columns in `SHOW WINDOW PROCESSOR STATE`, and has snapshot and archive coverage. A new
  builtin needs a qualification-ledger row, registered Bolero property and benchmark.
- Check compile-time rejection with paired Rustdoc `compile_fail` and compiling examples of the
  current imports and supported signatures beside the owning API. Prohibit `trybuild` and
  its dependencies, harnesses, fixtures and snapshots. Run the doctests in ordinary tests
  and label changes to these APIs `extra-doctests` for CI.
- Match claims to evidence. Paired doctests qualify one API in the selected build. Cargo
  graph, feature-conflict and target probes qualify their configurations. Compiler fixtures
  qualify resolved diagnostics. Primitive conformance compares backends. These checks and
  mode compilation supply no production-owner concurrency execution evidence. Exclusively
  owned collection or compiler-analysis changes make no concurrency claim and need no model.

### Correctness fixes

A correctness fix removes a way for Nervix to lose, repeat, reorder or change data it accepted,
or to tell a source something untrue about that data. Its ClickUp task carries the
`correctness` tag, and the fix is proven on the packaged image by the external chaos suite, as
part of that task and never as a task of its own.

- **Red first.** Before the fix is written, a chaos scenario fails on the image built from the
  base revision, with the defect's own symptom named in its ledger or verdict. The task adds a
  scenario the suite lacks. A load shape, source kind or verdict the reproduction needs joins
  the one shared harness under `scripts/chaos`, never a second harness.
- **Green after.** The same scenario, unchanged, passes five consecutive runs on the release
  image and one on the diagnostic image built from the fix.
- **Strict.** Its verdict admits no tolerance that could hide the symptom. An operation meant
  to lose and repeat nothing allows no duplicate, replay duplicates included.
- **It stays.** The scenario joins a suite, so the defect cannot return unnoticed.
- **Recorded.** The task records on ClickUp the base and fixed revisions, the image digests,
  the commands, and the red and green results with their artifacts.

When chaos cannot reproduce the defect, the task says why and names the Shuttle, Loom, Turmoil
or Cucumber evidence that covers it instead, and the human directing the session approves that
exception on the task before the fix is accepted. A scenario that never failed proves nothing
about the defect and does not count. A change that rewrites a path such a scenario covers,
without being a fix itself, keeps that scenario green before and after.

### Property tests and fuzzing

- Bolero is the default for lossless encode/decode pairs and representation conversions. Each new or
  changed pair ships with a property over bounded, valid current values asserting that the round
  trip equals the complete original, with every significant field, order, branch, identity, null,
  type and sensitivity, using an explicit complete oracle where equality falls short (float bit
  equality; Arrow schema and logical values with validity), never selected fields or a normalized
  failure.
- Canonicalizing, lossy and one-way conversions test their actual contract, with exact round trips
  tested separately on a lossless domain where one exists. Malformed-input rejection gets separate
  targets, so generators cannot pass on mostly invalid values. Generators produce bounded current
  shapes with supported variants and deliberate boundaries, never historical fixtures.
  Model/reference, operation-sequence, scalar/SIMD differential and encoded-size properties also use
  Bolero when appropriate.
- Every property is also a registered custom fuzz target in `tests/bolero-targets.toml` (stable ID,
  exact package and test identity, required features, domain version, source-adjacent corpus, input
  and case budgets, invariant), running the same production path and complete assertion in
  randomized/corpus and libFuzzer runs; registration in both modes is mandatory, even while other
  work is concurrent. Adding or changing a target updates the register in [Property Testing And
  Fuzzing](docs/src/property-testing-and-fuzzing.md) and any owning representation coverage map,
  with matching domain version, case count and input bound. Generators stay in dev and test code,
  and modeled features and model checkers stay out of ordinary and fuzz builds.
- `just test-bolero [filter]` runs bounded random cases and corpus replay, `just fuzz-list` lists
  registered targets, `just fuzz <target> [duration]` and `just fuzz-all [duration] [shard]` run
  sanitizer-backed libFuzzer, and `just fuzz-replay` and `just fuzz-reduce` handle saved exact
  inputs; a sanitizer finding replays only through `just fuzz-replay-sanitizer`. These commands
  enforce the inventory and scoped discovery, which `just validate-bolero` checks alone, and Bolero
  checks never join `just validate`, `just validate-ci` or Check's validation job. A seed identifies
  one case, not a campaign; keep failures, their minimization and their revision, toolchain and flag
  metadata before cleanup.
- Live campaigns collect source coverage with the pinned sanitizer toolchain through
  `scripts/bolero_coverage.py` under `target/native-coverage/bolero-fuzz/`. Only a `complete` record
  beside a report is evidence: discovery, probes, replay and failure qualification supply no
  counters, stable and nightly profiles never mix, a failed campaign keeps its failure, and only
  `just combine-bolero-fuzz`'s record of every whole-harness shard of one plan claims the inventory.
  These reports stay out of ordinary coverage and CRAP.
- Check calls the reusable Bolero workflow with its tested SHA, event and label snapshot, running
  sanitizer mode for `fuzz` and randomized/corpus mode for `bolero-random` ([CI
  labels](#ci-labels)), and skips it only for a verified prose-only pull request with neither label;
  called runs stay mandatory even on single-job reruns, and a deliberate sanitizer skip publishes no
  fuzz coverage. Check verifies its exact tested merge before skipping ordinary suites for
  documentation-only changes, `test-selection` is not property evidence, and `no-docker` never
  authorizes a test exclusion; [Documentation-only
  selection](docs/src/property-testing-and-fuzzing.md#documentation-only-selection) owns this, and
  `just test-ci-selection` tests it.

### Kani proofs

- A synchronous decision ships with a Kani proof of the production decision when a wrong boundary
  answer would lose, repeat or hold accepted work, exceed a declared bound, misreport progress,
  damage accepted bytes, convert a value without its declared rule or confuse two identities, and its
  full-width or short-sequence inputs are beyond what examples reach. When the verifier cannot
  reach the decision, move it into a synchronous function beside its owner that the production
  path calls, preserving its interface, errors and hot-path code; never prove a copy.
- Register each proof's package, harness, source, solver, budget, bound, assumptions, invariant
  and witness count in `tests/kani-inventory.toml`. A bounded-sequence claim states its depth,
  byte lengths, target widths and assumptions; each assumption names the guarantee that justifies
  it, and each reachable `kani::cover!` witness names a boundary case. Before a proof is accepted,
  one deliberate error at a time in a disposable copy of its decision fails it; keep the
  counterexample on the task.
- Use the pinned verifier through `just install-kani`, `just validate-kani` and
  `just test-kani [proof-id]`; retain typed results and raw logs under `target/kani/results`. A
  timeout, unsupported reachable operation, absent witness or missing compiled harness is a failed
  claim, never a passing skip, and a failure is reproduced from its concrete playback as an owner
  unit test that fails before the fix.
- A change to a proved decision, its inputs, its encoding or its invariant updates the harness,
  its registration and the owning chapter in the same change, runs the affected proofs and carries
  the `kani` label; removing the decision removes its proof. A changed bound, assumption, witness
  or budget is a reviewed change of the claim, never a way to pass. CI verifies the complete
  inventory for a pull request labeled `kani` and judges its run record for the tested revision;
  release evidence requires that check.
- Proofs complement owner unit tests, Bolero properties, public scenarios and applicable
  concurrency checks; they assert nothing about waiting, interleaving, network delivery or physical
  durability, and a proof's result is never coverage. [Kani Proofs](docs/src/kani-proofs.md) owns
  applicability, domains, witnesses, qualification, the verifier and its upgrade.

### Concurrency evidence

- The evidence forms are complementary and none replaces another: Shuttle for interleavings of
  production owners, Loom for memory-ordering claims of synchronous production owners, Turmoil for
  network claims within the supported simulation, Deloxide for active deadlocks among tracked
  thread-blocking locks of real diagnostic processes, Cucumber for public behavior, and the external
  Chaos suite, against an immutable product image and its diagnostic image, for real-process
  recovery. A model-verification claim records its invariant, selected inventory, completed
  exploration, and weakening and replay evidence.
- **Shuttle.** A lock-free or wait-and-notify data-plane protocol ships with a Shuttle check over
  its production owner that names and asserts its invariant, explores through
  `nervix_model_harness::shuttle`, registers in `crates/model-harness/shuttle-inventory.toml`, runs
  through `just test-shuttle` and keeps a failing schedule for replay. Concurrency tests express
  deadlines and progress as scheduler-visible events, never wall-clock bounds or sleep polls. A
  waiter registers for its notification before reading the state it waits on; the boundary's
  `Notify`, `watch` and atomic waker make registration a Shuttle scheduling point, so the check, not
  review, holds that order. A public outcome still needs its Cucumber scenario.
- **Loom.** A memory-ordering claim, such as cross-location publication or a fence protocol, ships
  with a Loom model over its actual synchronous production owner, because Shuttle's sequentially
  consistent scheduler cannot establish it. When the protocol is embedded in async orchestration,
  make the synchronous protocol independently testable and have the runtime use that same owner; a
  copied algorithm, test-only reconstruction, witness published by a join or extra lock, or real
  atomic does not qualify. The model names an `InvariantId`, explores through
  `nervix_model_harness::loom::explore`, registers in `crates/model-harness/loom-inventory.toml`,
  and registers a `[[qualification]]` weakening that must make it fail; qualifications retain
  counterexample and replay checkpoints, outputs, source, bounds and weakening metadata, which CI
  uploads on success and failure. A standalone relaxed counter carries no cross-location claim, and
  an operation inside an opaque dependency is excluded from a claim rather than modeled fictionally.
  A store-load claim holds only under sequential consistency, which Loom cannot check because it
  models `SeqCst` as acquire and release, so the side off the hot path reads the other side's
  location by read-modify-write.
- **Deloxide.** A change to thread-blocking synchronization, a `sync::blocking` lock or condition
  variable, tracked-lock acquisition order, or a shutdown, drain, restore, cancellation, handoff or
  other lifecycle or ownership path using tracked locks runs `just test-deloxide`,
  `just test-deloxide-order`, `just test-deloxide-stress` and `just test-deloxide-stress-restore`
  locally, under the lane [Data-Plane Concurrency](docs/src/data-plane-concurrency.md) owns:
  - The lane reaches the changed path, or the change extends its probes, owner tests or tagged
    scenarios (`@deloxide_stress` for lifecycle scenarios, `@deloxide_stress_restore` for capture,
    restore and checkpoint transfer) and registers each in `tests/deloxide-inventory.toml` with a
    stable identity, invariant, selections and declared coverage; a scenario that joins the
    active-only selection joins its family's stress selection under a `stress.` identity. A source
    file that starts acquiring tracked locks gets an `[[owner]]` record naming the workloads that
    reach them, or the unreached path and why, which `just validate-deloxide-applicability` checks
    against the compiler's acquisition catalog; a recorded gap is a reviewed declaration, never a
    waiver.
  - Findings are fixed in their owner. A failing stressed workload is first reproduced as a focused
    failing owner test, never hidden by a passing rerun, a wider product deadline or a weaker
    assertion, and an active cycle is never suppressed, retried away or excluded. A potential-order
    finding stays visible until its owner fixes it or records a specific non-overlap, shared-reader
    or lifecycle proof with retained regression evidence. In the lane a potential cycle fails the
    run: the lane keeps no ledger of approved cycles, so a correction removes the order from the
    exercised workload, and a reviewed proof qualifies only the evidence it reviews. Missing source
    context, truncated cycles, overload and unreviewed findings prevent qualification, and a run
    that executed nothing, lost a finding or could not record one failed. A build with graph
    instrumentation and runtime checking disabled remains instrumented, and its cost is reported
    separately.
  - The change records what the run covered and cannot see and the evidence kept: attempts under
    `target/deloxide/test-deloxide`, and CI artifacts when the `deloxide` label ran it. The task and
    pull request record the tested revision and inventory digest, each selection's discovered,
    selected, executed and completed counts, the retained artifacts and which registered workloads
    reached the changed owner. An earlier revision's result never qualifies a later change, and a
    clean run never proves an untracked path or an untaken interleaving deadlock-free.
  - Every concurrency-related change states whether the rule applies. Async-only or otherwise
    untracked work, such as Tokio locks, channels and `Notify`, DashMap, atomic protocols or network
    waits, records that the detector does not see it and keeps its Shuttle, Loom, Turmoil, Chaos and
    Bolero evidence; documentation-only or unrelated work records that the rule does not apply.
- **Mode commands.** A change to a primitive adapter or synchronization protocol runs the checks of
  every mode it affects beside the ordinary suite: `just test-shuttle [filter]`,
  `just test-loom [filter]`, `just test-turmoil` and the four Deloxide lanes. `just test-primitives`
  runs the boundary's own conformance checks once per mode. Every mode command reports discovered,
  selected, executed and completed counts, and fails when its selection executes nothing across its
  whole scope (a package without matches inside a nonempty selection is fine), when a registered
  check, model, test or workload is missing, ignored or incomplete, or when an unregistered one
  appears; `just test-turmoil` also fails when any of its invocations executes no test, and its
  register is `tests/turmoil-inventory.toml`. Shuttle and Loom run each check in its own process,
  Shuttle also under the nondeterminism detector. A failed Shuttle check or Loom model keeps its
  schedule or checkpoint for `just test-shuttle-replay` or `just test-loom-replay`, and every
  Deloxide run keeps an attempt that `just test-deloxide-replay` replays;
  `just test-shuttle-replay-check` proves a persisted schedule reproduces,
  `just test-loom-qualification` that each model fails under its weakening, and
  `just test-deloxide-qualification` that the lane fails, keeps its evidence and leaves no process
  behind for each way a diagnostic process can fail. `just cargo-clippy-loom` and
  `just cargo-clippy-shuttle`, both in `just lint`, keep every Loom build compiling, the server and
  consensus libraries included as shipped and in test mode, and every Shuttle build, each explored
  package in test mode, free of warnings.

### Scenarios

- Use `Given` for preconditions, `When` for the action or event and `Then` for observable outcomes.
- Unless explicitly topology-specific, use one- and three-node outlines for runtime behavior.
  Three nodes default to the conditionally compiled random scheduler, which places schedulable
  graph nodes independently to exercise cross-node paths and keeps assignments stable as long
  as domain, model and topology inputs stay fixed. Configure production sticky scheduling
  before starting a scenario about production placement, cordon, drain, scheduled-node
  failover or full-cluster recovery from node-owned data. Give scheduling, leader/follower
  restrictions and inter-node mechanics dedicated scenarios or lower-level tests.
- Prove stateful processor branch isolation and field preservation with interleaved records
  from two or more branches. Test browser behavior through the web-console suite's
  Playwright-facing steps and public browser flow.
- Use explicit conditions with generous bounded timeouts and useful failure messages. Use short
  polling intervals only within these waits. A bound that works only on an idle host is a test defect.
- A test that needs saved state calls `SYNC`. Only a test of the regular save waits for its
  interval. [Saving State](docs/src/shutdown.md#saving-state)
- Run all scenarios alongside the rest, with no isolation or blocking through tags, locks or
  harness modes such as `@exclusive`. Use only declared weights and retry shares. `@slots_N` on a
  feature, rule, scenario or examples block declares measured load. Use the largest inherited
  declaration. Each attempt holds the larger of weight and retry share, capped at one-quarter
  of the pool and at least one slot. Judge measured weights across complete sharded runs for
  stalls, retries, utilization and total length.
  [Integration Test Lifecycle](docs/src/integration-test-lifecycle.md)
- Weights and retries can absorb contention or mask bugs. Check correlation with host load
  (CPU steal, stalls and unrelated retries), repetition on a quiet host and whether delay
  could cause the failure. Record why on the ClickUp task. Missing effects, duplicates and
  wrong values stay defects even after a passing retry. Fix them at the owner and remove
  unnecessary timing assumptions.
- Anchor cadence delays to the actual triggering event and measure elapsed time. A "not yet"
  window races a running cadence and host load. Assert a minimum flush delay only if nothing
  forces a flush. When a domain move, alteration, failover, drain, stop or gate can flush held
  rows, assert delivery within cadence plus load allowance. Reserve "never arrives" for
  forbidden output. Exact batch counts need flush windows much wider than the grouped arrival
  spread. Anchor unit-test wall-clock bounds to an instant after computing the tested value.
  [Flush and route errors](#flush-and-route-errors)
- Keep scenario and harness regressions in `nervix-scenarios` rooted at `tests/`, with test
  targets and dev-dependencies only. This avoids linking the server twice or enabling its
  `testing` feature in ordinary builds.
- Set options with `Given <node> starts with <setting> = <value>` and configure capacities
  that an invariant depends on. Never add a step per setting or rely on host-derived defaults
  for those capacities.
- Run scenario nodes in-process. For process behavior (signals, status, command line,
  open-file limits, crashes), rerun the test executable via `tests/common/process_program.rs`.
  It starts `current_exe` with `arg0` set to `nervix-server` so `main` calls
  `run_server_process`, the executable entry point. Add helper processes to `ProcessProgram`.
  Tests never use `CARGO_BIN_EXE_nervix-server`, find a server in a target directory or require
  a build recipe for one. A test of a specific build, such as the release protocol baseline,
  uses the server its recipe builds and names.
- Tests never compile or run Cargo, compilers or package managers. Build every tool beforehand
  with `just` through `tests-deps` and the `scripts/scenario_shards.py` packlist because shards
  have no toolchain. Declare all services in `crates/test-environment` and start them lazily via
  Testcontainers. Recipes, workflows and CI steps never prepare, start or stop them.

### Coverage

[Coverage Reports And The Complexity Gate](docs/src/coverage-reports.md) owns producers, reports and
their verdicts. Coverage percentages and CRAP scores are advisory and never fail a build, and no
text calls CRAP a gate; report integrity is mandatory, and the only complexity verdict is the
[ratchet's](#the-ratchet) count.

- Every ordinary consumer reads the one merged, repository-relative `lcov-workspace.info`. A new
  ordinary producer registers as a merge input, and a producer outside it states its scope and why;
  mode, diagnostic and live fuzz reports stay out of it and its CRAP report. A merge missing an
  input or workspace member, or an analysis matching nothing or mismatching the sources, fails:
  missing analysis is never zero coverage or zero debt.
- `just coverage-native-extras [producer ...]` instruments the native extra checks inventoried in
  `scripts/native_coverage.py` beneath kache, one build directory per mode, into a fresh
  `target/native-coverage/<producer>/<mode>/<toolchain>/<attempt>/`. Only a report beside a
  `complete` completion record counts, for its tested revision and selection; incomplete collection
  keeps its evidence and fails before export, and coverage bookkeeping stays outside model
  processes. A check that starts executing Nervix code natively joins the inventory with a prepare,
  instrumented and finish recipe, while existing tests, properties, models and scenarios keep their
  canonical runners; a producer change updates its merge inputs or full-union requirement,
  eligibility, workflow downloads and command and artifact tests together.
- `just coverage-patch [base] [report]` writes advisory patch coverage under `target/`
  (`--pr <number>` updates the marked comment after verifying the head; the Turmoil job uses
  `--scope turmoil`). `just check-coverage [report] [record]` publishes the advisory CRAP report
  under `target/crap-report/`, fails only on vacuous analysis, and lists functions in unrecorded
  files as unmeasured, never uncovered. `just coverage-full [input ...]` merges the producers a CI
  run selects (`just coverage-full-select`) into a line-coverage union in `target/coverage-full/`,
  failing on any missing, stale, foreign, corrupt, failed, incomplete or unselected input, and a run
  without `fuzz` requires the Bolero call's deliberate skip. Nothing ordinary reads the union, and a
  change to a producer job, its producer or its artifact updates the requirement table in
  `scripts/coverage_full.py`.
- `just test-native-coverage`, `just test-patch-coverage`, `just test-crap-report` and
  `just test-coverage-full` test these tools, and `just coverage-patch-runner`,
  `just coverage-crap-report-runner` and `just coverage-full-runner` collect their Python coverage.

## Repository Workflow

### Code search

- Default to `ast-grep` for searches that depend on syntax or code structure. Use
  `ast-grep run --lang <language> --pattern '<pattern>' <path>` for simple patterns and
  `ast-grep scan --rule <rule.yml> <path>` for relational or composite rules. Check a query
  on a known match before trusting an empty result. Inspect how `run` parses a pattern with
  `--debug-query=pattern`. Use `rg` for literal text and `rg --files` for file discovery.
- Follow the skill for query syntax and workflow. If it is unavailable locally, read upstream
  [`SKILL.md`](https://github.com/ast-grep/agent-skill/blob/main/ast-grep/skills/ast-grep/SKILL.md)
  directly. [ast-grep agent skill](https://github.com/ast-grep/agent-skill)

### Commands and documentation

- Use semver-compatible Rust dependency requirements in `Cargo.toml` and record the exact
  resolved versions in `Cargo.lock`. An exact `=` requirement is an exception. Document the
  contract or incompatibility and the condition for removing the pin beside its declaration.
  For dependency upgrades, review `cargo outdated` for new major and minor releases and update
  manifest requirements where the new release meets the repository's contracts.
- Prefer `just` to invoking Cargo or scenario binaries directly. Recipes set dependencies,
  environment and order. Add and use a focused recipe when needed. Run `just validate` for
  formatting and validation after each development cycle, plus changed or added focused tests.
  `just test` runs the suite and `just test-scenarios --input <feature> ...` selects scenarios.
- Run every Rust build, check, lint and test through host-configured kache. Bypassing it
  recompiles cached work and copies artifacts privately. Never unset, clear or override
  `RUSTC_WRAPPER`, `CARGO_BUILD_RUSTC_WRAPPER` or `build.rustc-wrapper` (an empty
  `RUSTC_WRAPPER` disables it), or hide host configuration with another `HOME` or `CARGO_HOME`.
  Stop and report if kache is unavailable or a build under it fails. Use the matching
  toolchain's declared `llvm-tools` for coverage.
- Build product code with `rust-toolchain.toml`'s stable toolchain. For formatting, Miri,
  analysis driver and tooling workspace, and Bolero sanitizer campaigns, use only
  `nightly-2026-11-21`, named once in `justfile` as `nightly_toolchain`. Never name a second
  nightly or use a floating channel (`+nightly`, `rustup run nightly`, `RUSTUP_TOOLCHAIN=nightly`
  or an undated manifest, script or workflow channel). Pass `-Znext-solver=coherence` on every
  nightly compilation through `nightly_rustflags` and `nightly_rustdocflags`. Unrestricted
  next-generation solving needs about four times the memory for server library analysis. On
  stable the solver is used for coherence alone, and the compiler refuses that flag. The
  pinned toolchain chapter owns all declarations, flags and coordinated upgrades.
  [Pinned Toolchain](docs/src/architecture-enforcement.md#pinned-toolchain)
- Put task artifacts (implementation reports, reviews, audits, validation results, logs,
  benchmarks and screenshots) on the corresponding ClickUp task. Textual reports enter the
  repo only as stable documentation. Before executing an epic or task that specifies committing
  these artifacts, update its definition to require delivery to ClickUp.
- Public interface or Plexus surface changes update the relevant `docs/src` pages and the
  Plexus skill together and regenerate `docs/book` via `just book` after `just test-docs` passes.
- `.agents/skills/plexus/SKILL.md` is the canonical vendor-neutral user skill for authoring,
  explaining, reviewing and troubleshooting Plexus. Read it directly when automatic discovery
  is unavailable. Keep parser, Model, compiler and runtime extension workflows out. The skill
  and references may route docs and provide workflow and concise checks. Put detailed syntax,
  semantics, rationale, examples and tuning in `docs/src` without duplicating it in the skill.
  CI runs the Agent Skills publication checks through `just validate-skill`. The public default
  branch serves installs without a GitHub release.
- `docs/book.toml` allowlists user-facing Plexus chapters for the versioned `llms.txt` index.
  Exclude architecture, repository development and local operations.
- `just plexus-completion-walk` runs outside `just test` and fails on any branch the parser's
  completion suggestions cannot finish. Keep grammar changes passing. Every new finding is a
  defect and may not enter a baseline. `just plexus-completion-walk-deep` relaxes deduplication
  to reach beyond the gate's budget.
- `just test-client-conformance [tags]` runs all host suites' boundary tiers, then cross-language
  probes and cluster tiers on one and three nodes.
- `just chaos suite smoke|soak --image IMAGE` takes one built image. Run each suite against the
  release and same-revision Deloxide diagnostic images. Diagnostic runs require qualifying
  deadlock evidence from every process started by their nodes. Exercise the suite locally on
  runner, membership, failover, recovery or verified delivery changes. Keep both suites green
  when changing the diagnostic image, its evidence collection or paths exercised under tracked
  locks.
- `just release-evidence <pull-request>` enforces `tests/release-evidence.toml` at the PR head.
  All required labels must be present and each required check's latest run must pass at that
  revision. The register lists reviewed tracked-lock owner gaps without refusing the revision.
  Record the register on the ClickUp qualification task. Renamed inventoried jobs or new
  matrix values update it, checked by `just test-release-evidence` against the Deloxide and
  release-image workflow matrices.

### CI labels

[Developing Nervix](docs/src/developing-nervix.md#ci-labels) lists every label that changes what CI
runs, and adding, removing or renaming one updates that table. Adding or removing any label cancels
and restarts a running Check, so set labels before the run you mean to keep.

- Carry the label of each optional check a change affects: `shuttle`, `loom` or `turmoil` for that
  mode, each running in its own job with its replay check or qualification; `kani` for a registered
  proof, a decision one proves or the Kani tooling; `client-conformance` for
  the client protocol, a binding, a probe or a host suite; and, for the optional `extra-tests` job,
  which runs only the steps its labels select, `extra-compiler` for a compiler rule or fixture,
  `extra-primitives` for a primitive, `extra-completion-walk` for grammar, `extra-connector-matrix`
  for a connector declaration, `extra-runners` for a CI reporter, gate or collector,
  `extra-doctests` for an API with paired doctests, `extra-miri` and `extra-mutation` for the expiry
  map, and `extra-bench-smoke` for a benchmark. A new `extra-tests` step takes a label, and
  `tests/release-evidence.toml` requires every one.
- Carry `book` only when the task requires the rendered book (its build, theme, structure,
  screenshots or generated chapters, or a reviewer's preview); `build-book` then publishes the book,
  its PDF and the Plexus agent index and repoints the `snapshot` alias docs.nervix.io serves, as on
  a manual run, while `checks` runs `just test-docs` for every pull request. Carry `bolero-random`
  only when the task requires the randomized/corpus run itself, such as a change to it or a release
  qualification, `benchmark` only for a required measured comparison, and `no-docker` only when
  nothing needs an image.
- `fuzz`, `chaos`, `chaos-soak` and `deloxide` are expensive, so they stay off by default and their
  checks run locally first; `fuzz` is the preferred Bolero evidence. A pull request carries one only
  for a strong, task-specific need local verification cannot reasonably meet, not for touching
  related code; it enables the fewest lanes, and its description says why and records the local
  commands, revision, seeds or scenarios and results. Release qualification still needs them,
  because `just release-evidence` requires their checks. Once a label enabled a check, its result
  stands, and removing the label never hides a failure.
- An agent never changes a job's runner on its own: no `runs-on` label, runner size or provider, or
  the cache bucket that follows them, in any pull request. When CI malfunctions, it stops, reports
  the evidence to the user and asks for approval; a runner change lands only with the user's
  explicit approval for that change, never inside a feature or a fix.
- How much work runs at once is policy that only the human directing the session decides, for
  every local and CI run: the recipe bodies started together, Cargo compiler jobs, test, scenario
  and runner concurrency, the typed ratchet's configurations, the memory shares of server compiles
  and the compiler cache's scheduler settings. The sizing owner, `scripts/build_parallelism.py`,
  applies the policy: right before a step, Cargo invocation or test run starts, it measures the
  machine and sizes the work in the mode `NERVIX_PARALLELISM` selects, `measured` by default,
  `full` or `cautious`. An agent never changes or adds a parallelism value or derivation, in the
  owner or in a workflow, action, Dockerfile, recipe, script, harness default or cache setting, on
  its own initiative, and never inside a change for another purpose. When a run appears to need
  different parallelism, it stops, reports the evidence (durations, memory peaks, runner-load
  records with the owner's decisions, the out-of-memory kill or timeout) to the human and proposes
  a change to the policy for every run. It proceeds only once the human agrees to that global
  adjustment; agreement to a temporary, per-job or per-change alignment does not count and is not
  sought. A concurrency a test's own contract fixes, such as a model checker's serial run, a
  Turmoil simulation, a Deloxide inventory's declared load or a benchmark's measurement settings,
  is part of that test, not parallelism policy, and `tests/parallelism-contracts.toml` declares it
  with its reason. `just validate-parallelism` refuses every undeclared count in the files it
  reads. [Build And Test Parallelism](docs/src/build-and-test-parallelism.md) describes the owner,
  its modes, the register and the validator, and how to propose a change.

### Finishing a change

- Name the added or updated Cucumber scenario in the final implementation report, or the
  explicit user-approved reason none was needed.
- For concurrency work, state Deloxide applicability, runs for every required selection,
  registered workload reach and added inventory and owner records. For async-only or
  untracked work, name what Deloxide cannot see and the applicable Shuttle, Loom, Turmoil,
  Chaos or Bolero evidence.
- In the final response for repository changes, propose a Conventional Commit title and
  description together in one fenced block. Use `./commitlint.config.js`'s current `type-enum` and
  [Commit Types](#commit-types). Keep the title and each description paragraph on one line
  for Git and GitHub wrapping. Regenerate both for the complete resulting change after
  follow-ups.

## Commit Types

Use `./commitlint.config.js`'s `type-enum` for commits and PRs. Choose the most specific type for
the whole change. Feature tests stay `feat` and a defect's reproducer stays `fix`. Keep this
section current with any `type-enum` change.

- `feat` adds or extends functionality visible to users, developers building on Nervix,
  operators or administrators.
- `fix` repairs a product defect. Test repairs use `test` and CI or script repairs use `build`.
- `perf` improves product performance. Test speedups use `test` and script speedups use `build`.
- `refactor` changes product code while preserving behavior and performance. Use `perf` for
  product code changes that also affect performance.
- `style` changes style or formatting anywhere.
- `test` adds, fixes or changes tests of any kind.
- `build` changes scripts, `justfile` recipes, CI, Cargo invocations or other build and CI tooling.
- `doc` changes published product docs (`docs/src`) or code documentation.
- `chore` covers unmatched or hard-to-classify changes.
- `version` changes the product version.
- `dep` changes Cargo dependencies, typically upgrades.
- `security` is preferred for security issues, including dependency upgrades fixing vulnerabilities.
- `revert` reverts a commit.
- `drop` removes product functionality.
- `agent` updates `AGENTS.md` or its referenced agent instructions, such as `.agents/skills`.
- `bench` changes benchmarks only.
