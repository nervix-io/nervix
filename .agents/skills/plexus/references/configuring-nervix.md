# Configuring Nervix with Plexus

Use this reference to turn a deployment request into a complete Nervix configuration. Open the
public Plexus documentation index linked from `SKILL.md` and read its relevant Markdown entries for
exact syntax and connector-specific options. Examples here describe the configuration process,
not a second grammar.

## Contents

- [Public documentation routes](#public-documentation-routes)
- [Configuration decisions](#configuration-decisions)
- [Graph construction order](#graph-construction-order)
- [Choosing processing nodes](#choosing-processing-nodes)
- [Correctness checks](#correctness-checks)
- [Verification and troubleshooting](#verification-and-troubleshooting)

## Public documentation routes

Always read `Plexus Overview`. Add the indexed topics relevant to the requested graph:

Its `Statement catalog` explains kinded heads and addressing. Read `Schemas And Codecs` → `Codecs`
for the complete codec head and wire reference, `Ingestors` for endpoint declarations, and the
`Processors` or `Emitters` input synopsis for acknowledgement placement and supported alterations.
Keep detailed grammar in those chapters when reviewing a configuration.

| User need | Documentation index entry |
| --- | --- |
| Domain timing and lifecycle | `Domains And Time` |
| Detected or overridden node CPU/memory, committed capability rolls, negotiated peer receive bounds and proportional placement | `Node Settings` → `Committed Node Capabilities`, then `Placement` → `Capacity At The Load Tier` |
| Detected node properties (architecture, CPU model, GPUs, ONNX Runtime and its CUDA provider), the FIPS image's model library policy, operator tags from `--node-tags`, and the node record `DESCRIBE CLUSTER` prints | `Node Settings` → `The Node Record` |
| How much more memory a node can take now and which limit leaves the least, in `DESCRIBE CLUSTER`, `SHOW NODES` and the `nervix_physical_memory_*` metrics | `Sizing A Node` → `How Much Room A Server Has` |
| What each graph node can hold by its declared limits, `MEMORY REQUEST`, how a server is chosen by it, the warnings of a `COMMIT` that does not fit, and the `memory plan:` of `DESCRIBE TRANSACTION` and `DESCRIBE DOMAIN` | `Planning Memory For A Graph` |
| What a graph and each of its nodes hold now, beside the request and the limit, what is shared, which connector buffers nobody measures and why a figure reads `at least`, in the `memory now:` of `DESCRIBE DOMAIN` and in Prometheus | `Planning Memory For A Graph` → `Read What A Graph Holds`, then `Metrics And Observability` → `Measured Memory Of A Graph` |
| Which memories a server has, how two equal GPUs are told apart, GPU partitions and GPUs that use the server's RAM | `Node Settings` → `Physical Memory` |
| Executor CPU semaphore permits, memory ceilings, runtime threads and pressure thresholds | `Node Settings` → `Execution Capabilities`, then `Capacity Planning` |
| Native client-session gRPC server addresses, TLS files and connection limits | `Client Session Protocol` → `Transports, Endpoints, And Authentication`, then `Node Settings` → `Listener Bounds` |
| Cluster-wide WebSocket endpoint frame and message limits, startup checks and Data backpressure | `Node Settings` → `Listener Bounds`, then `Ingestors` → `WEBSOCKETS ENDPOINT` |
| Administrative durability, storage errors, and recovery of uncertain commits | `Control Plane` → `Durability and recovery` |
| Preparing or moving the secret used for private lookups, including HashiCorp Vault Transit and Azure Key Vault wrapping | `Storage Keys` → `Protecting The Metadata Secret` |
| Internal/wire schemas, schema evolution, codecs, JAQ, Protobuf, and type mapping | `Schemas And Codecs` and `Control Plane` |
| Expressions, operators, casts, built-in functions, window aggregates, and approximate sketches | `Expression Functions` |
| Trusted Roto user-defined expression functions | `User-Defined Functions` |
| Roto language syntax for UDF bodies | `Roto Language Reference` |
| Parametrization, branch keys and boundaries | Follow `Relay` → `Parametrization` in the selected documentation version |
| Relay capacity, TTL and materialized state | `Relay` |
| Resources, uploads, mounts, and TLS files | `Resources` |
| Fatal node stops (vital service loss, local database failures, node-owned file storage faults, native panics, startup-only ONNX Runtime), the server's fatal timeout (`--shutdown-fatal-timeout`) and Kubernetes overrides | `Shutdown And Recovery` → `Fatal Shutdown`, then `Kubernetes Operator` → `Shutdown And Grace Periods` |
| Syslog wire schema, codec fields, UDP/TCP/TLS framing and frame limits, buffer bounds, per-direction client keys, listener quiesce and collector delivery | `Common` → `Syslog`, then `Ingestors` → `Syslog`, `Emitters` → `Syslog` and `Connector Capabilities` |
| Ingestor transports, delivery modes, headers, and routes | `Ingestors` |
| HTTP polling requests and client secrets, responses, failed polls, the response bound, and the `HTTP CLIENT` keys, redirects and proxy both directions share | `Ingestors` → `HTTP REQUEST`, then `Emitters` → `HTTP client transport` |
| Client, ingestor and emitter heads, their connector/entity choice, and kind-preserving ALTER | `Plexus Overview` → `Statement catalog`, then `Connector Capabilities` and the entity's manual section |
| Kafka domain offsets across explicit starts, reconnects, instance changes and restored backups | `Ingestors` → `Kafka`, and `Backup And Restore` |
| Pulsar topic names, subscription ownership/TYPE/start position, received metadata, shared client authentication/TLS, receipt deadlines and delayed delivery, which broker answers reject a message, which show the entity as misconfigured and which retry | `Ingestors` → `Pulsar`, `Emitters` → `Pulsar`, then the `PULSAR TOPIC` mirror in `Connector Capabilities` |
| Plexus entity modes, ordered options, typed metadata, generated client CONFIG key/type/confidentiality tables and directional differences | `Connector Capabilities`, then the entity's `Ingestors` or `Emitters` section |
| MQTT shared-subscription support, session/QoS/mode pairings, client identities, keep-alive and recovery | `Ingestors` → `MQTT`, `Emitters` → `MQTT`, then `Connector Capabilities` → `MQTT TOPIC` |
| Typed batches applications publish through client sessions, producer outcomes, and limits | `Ingestors` → `Client Ingestors`, and `Sessions` → `Producers` |
| Constructed Arrow output applications receive and explicitly ACK, retry or reject | `Emitters` → `Client emitters`, `Sessions` → `Emitter Consumers`, and `Client Implementation Manual` → `Emitter Consumers` |
| Junctions, deduplication, ordering, windows, inference, WASM, correlation, reingestion, and error routes | `Runtime Nodes` |
| Processor and emitter input attachment, its body-clause position and default | `Runtime Nodes` → `Shared input and parametrization contracts`, and `Emitters` → `Statement heads and external names` |
| Timed generation from materialized state | `Plexus Overview` and `Examples` |
| Emitter transports, publishing modes, confirmation windows/timeouts, retry pacing, headers, direct values, flush/commit, and ACK behavior | `Emitters` |
| Concurrent requests shared by emitters of a named HTTP, ClickHouse, BigQuery, Elasticsearch or Snowflake client, changing `MAX REQUESTS`, and when a deadline starts | `Database Client Connection Pools` → `Limiting active requests` |
| Emitter batching legality, compatible membership, encoded limits, native containers, retained retries and measured sizing | `Emitters` → `Batching`, then [Emitter Batching](../../../../docs/src/emitter-batching.md) and `Metrics And Observability` → `Emitter payload preparation` |
| Emitter envelope clauses and `PROPERTIES`: timestamps, flags, delays, reply targets and message identities a transport carries beside each payload | `Emitters` → `Envelope clauses`, then `Connector Capabilities` |
| MongoDB collection names and implicit creation on the first write, BSON field-name admission, native widths/date precision, conflict filters and upserts, which codes reject a document, which show the emitter as misconfigured and which retry, write-concern outcomes, client URL configuration, the client database, paired TLS identity files, pool waits and driver deadlines | `Emitters` → `MongoDB`, `Database Client Connection Pools`, then `Connector Capabilities` |
| MySQL table path parts, the prepared-insert check of the table and its columns before the first write, exact value bindings, duplicate-key actions, which error numbers and SQLSTATEs reject a row, which show the emitter as misconfigured and which retry, a login whose authentication method the client cannot use shown as misconfigured, placeholder and packet limits, operation deadlines, TLS verification and identity file formats, the declared checkout budget, connection lifetimes and maintained pool minimums | `Emitters` → `MySQL`, `Database Client Connection Pools`, then `Connector Capabilities` → `MYSQL client` |
| Postgres table path parts, the table and column check before the first write and the type check in each insert, value bindings and the column types that read them, conflict rules, which SQLSTATEs reject a row, which show the emitter as misconfigured and which retry, the `sslmode` policy and TLS trust, URL options and the node defaults the driver fills in, statement versus checkout deadlines, connection lifetimes, the borrow and return tests, and prepared statements behind a pooler | `Emitters` → `Postgres`, `Database Client Connection Pools`, then `Connector Capabilities` → `POSTGRES client` |
| BigQuery sign-in as a Google service account or with a token file, what each node and the account need at Google, endpoints, value types and list columns, request size limits, lost answers, and which codes reject a row, show the emitter as misconfigured or retry | `Emitters` → `BigQuery`, `Database Client Connection Pools`, then `Connector Capabilities` |
| Snowflake names and their case, grants, access tokens and their rotation, the check of the table and its columns, value types and native arrays, request size and list limits, lost answers and request IDs, and which codes reject a row, show the emitter as misconfigured or retry | `Emitters` → `Snowflake`, `Database Client Connection Pools`, then `Connector Capabilities` |
| Sentry platform options, event defaults and limit, batch transformations, strict DSN/timeout configuration, the inherited HTTP transport, rejected, misconfigured and retried statuses and retry hints | `Emitters` → `Sentry`, then `Connector Capabilities` |
| Domain `PROMETHEUS ENDPOINT` scraping, `PROMETHEUS EXPOSITION EMITTER` (`COUNTER`, `GAUGE`, `HISTOGRAM BUCKETS`), `MAX SERIES`, unquoted `VALUES { value = ... }`, `LABELS`, failover counter resets and `DESCRIBE EMITTER` `exposition_series` | `Metrics And Observability` → `Domain Prometheus Endpoints`, `Emitters` → `Prometheus`, then `Connector Capabilities` → `PROMETHEUS EXPOSITION` |
| Partition declarations, execution units, ingestor and emitter instances, hop classes and repartitioning | `Partitioned Branches` |
| Execution-unit colocation, spreading preferences, path-gated rules, and named domain-wide placement | `Placement Policies` and `Control Plane` |
| Hash maps and lookup expressions | `Lookups` |
| Session subscriptions and domain clock attachment | `Sessions` |
| Configuration backups, their archives, bounded waits and exact-reference recovery, `DESCRIBE BACKUP`, and `RESTORE` | `Backup And Restore`; cut timeout phases and their elapsed measurements: `Backup And Restore Architecture` → `Observability` |
| Metrics and runtime inspection | `Metrics And Observability` |
| Reading the state a running graph holds with `SHOW ... STATE`: selectors, paging, typed rows, sensitivity and refusals | `Relay` → `Inspect Materialized State`, then the inspected kind's `Runtime Nodes` section |
| Making a deduplicator forget keys or a relay drop records while the graph runs, with `DELETE ... STATE` | `Runtime Nodes` → `Delete Remembered Keys`, `Relay` → `Delete Materialized Records` |
| Correcting fields of a relay's materialized records while the graph runs, with `UPDATE ... STATE` | `Relay` → `Correct A Materialized Record` |
| Transport attempts, endpoint outcomes, acknowledgements and retries in `/metrics` and `DESCRIBE` | [Connector Interaction Metrics](../../../../docs/src/metrics-and-observability.md#connector-interaction-metrics) |
| Labels on Models, domains, logical resources and users: bounded metadata, staged inspection and execution continuity | `Entity Labels` |
| Emitter record outcomes, retries, acquisition, pool waits, finish outcomes and current failure | `Metrics And Observability` → `Emitter outcomes and lifecycle` |
| Persistent-command history size, retry-fence age and admission refusal metrics | `Metrics And Observability` → `Command Execution History` |
| Full graph examples | `Examples` |
| Applications that pace producers and consumers by an attached domain clock, and the `TIMESTAMP AT`/`TIMESTAMP NOW` admission they meet | `Paced Simulation Drivers` and `Domains And Time` |
| WASM guest ABI and output timing | `WASM Processor Guests` |
| Writing Rust WASM guests with the SDK | `Rust WASM Guest SDK` |

For the memory stateful steps keep, use the private and shared resident counts in
[State Tables](../../../../docs/src/state-inspection.md#resident-memory). For a node-wide
reading, use the `state` holder in `DESCRIBE CLUSTER` or `SHOW NODES`. A row slice can keep a
whole input allocation alive. Each step reports the backing it retains and the physical node
total counts each allocation once.

For transaction preview scopes, operation and step impact, actual engagement, and retained
inspection, read [Transaction Quiescence And Impact Inspection](https://docs.nervix.io/transaction-quiescence.html)
directly. It is an architecture chapter and is outside the curated Plexus index.

For how a `SHOW ... STATE` read is answered (the order of its rows, seeks, owner routing,
continuations, refusals, bounds and sensitivity) and how a `DELETE ... STATE` or
`UPDATE ... STATE` runs, read [State Tables](https://docs.nervix.io/state-inspection.html)
directly. It is an architecture chapter and is outside the curated Plexus index.

For native application graphs, endpoint ownership, Arrow/credit limits, ACK boundaries, ALTER,
restoration and replay, read [Client Ingestors And Emitters](https://docs.nervix.io/client-io-architecture.html)
directly. Follow the same documentation version as the selected index; this architecture chapter
is outside the curated Plexus index.

For the CLI's `subscribe` and `domain-clock` shell streams and their line formats, read
[Command Line Client](https://docs.nervix.io/client-tools-cli.html) directly. Follow the same
documentation version as the selected index; this client chapter is outside the curated Plexus index.

For Ruby applications driving a configured graph, read
[Client Library → Through The Native Ruby Gem](https://docs.nervix.io/client-library.html#through-the-native-ruby-gem)
and [Client Implementation Manual → Using The Ruby Gem](https://docs.nervix.io/client-implementation-manual.html#using-the-ruby-gem)
for the native gem's lifetime, GVL, typed-column and exact-recovery rules. Follow the documentation
version selected by the index; these client chapters are outside its curated Plexus topics.

For native subscription and clock recovery, read [Rust Client Library](https://docs.nervix.io/client-library.html)
and [Client Implementation Manual](https://docs.nervix.io/client-implementation-manual.html), especially
S-7 and K-5. Keep an unanswered reopening distinct from a refusal, and account for the live-edge gap.

For browser controls waiting behind commands, lookup replacement, uncertain-command recovery on
the open session, unreadable replies, replies of another kind, replies naming another execution,
uncertain restore outcomes, and reconnect behavior, read
[Web Console](https://docs.nervix.io/client-tools-web-console.html#bounded-buffers) and
[Client Session Protocol](https://docs.nervix.io/client-session-protocol.html#restoration-and-bounded-consumers)
directly. Follow the same documentation version as the selected index; these client chapters are
outside the curated Plexus index.

For native command or restore recovery after an execution-reference mismatch or a reply of another
kind than its request, read [Client Library](https://docs.nervix.io/client-library.html) and the
command and restore contracts in
[Client Implementation Manual](https://docs.nervix.io/client-implementation-manual.html) directly.
Keep the original execution reference when recovering an uncertain outcome.

Prefer the narrow indexed topic over an old copied snippet. Do not leave the immutable version
selected by the documentation index when following related material.

## Configuration decisions

Capture these decisions before choosing syntax:

| Concern | Questions to answer |
| --- | --- |
| Domain | Is input paced by event time or admitted on arrival? What are period, skew and restart semantics? |
| Input contract | What sample payload and wire format arrive? Which fields are optional or sensitive? |
| Runtime record | What exact internal type and nullability does each field have? |
| Isolation | Which routes are unparametrized? For each parametrizer, which fields form the key, how long can a branch stay idle, and what branch limit and partition policy should apply? |
| Ingest | Which connector/client, external entity, offset policy, delivery mode, ordering, timestamp source, and headers are required? Or does an application publish typed batches through a client ingestor, and with which acknowledgement window, ACK timeout, and retry backoff? |
| Processing | Which records are filtered, transformed, deduplicated, reordered, aggregated, correlated, inferred, enriched, or handled by a trusted Roto UDF? |
| State | Which relays are materialized? Should missing state wait, skip, or use a typed default? |
| Output | Which connector or native client emitter, publishing mode, confirmation window/timeout, retry pacing, payload shape and size, codec or direct mapping, headers, sensitivity leaks, and application ACK boundary are required? |
| Placement | Which domain-wide or corridor rules are applicable to the unit classes, which units should stay together or spread softly, and what ranks express precedence? |
| Operations | What input collection and output flush size/cadence, error behavior, TLS resources, metrics, and subscriptions are required? |

If the user supplied a real payload, derive wire and internal schemas field by field and call out
ambiguous types. Do not silently choose numeric width, datetime parsing, optionality, or branch
keys.

## Graph construction order

Use separate execution phases so transaction and active-domain rules stay clear.

1. **Domain bootstrap:** create one paced or unpaced domain as its own server command. `CREATE DOMAIN` is never transaction content.
2. **Domain selection:** run `USE <domain>;` as a client-local command outside a transaction. A
   transaction cannot open until a selected domain exists.
3. **Resources:** create resource declarations, then upload local directories as separate client
   actions. Resources are domain-owned, so both act on the selected domain.
4. **Graph transaction:** wrap multiple queueable configuration statements in `BEGIN;` and
   `COMMIT;`. The transaction is bound to the selected domain and every queued statement must
   select it. A consecutive model-mutation run is one atomic candidate-graph update, including
   mixed `CREATE`, supported model `ALTER`, and `DROP`. Each statement is preflighted against the
   queued prefix without applying its effect; a rejection can be corrected before commit. Queued
   model mutations report their own preflighted quiesce levels, and `COMMIT` reports only the
   maximum level actually executed. `CREATE DOMAIN`, `CREATE USER`, `START`, `STOP`, `SYNC`, other
   read-only statements, subscriptions, domain clock attachment, uploads, backups, restores, and
   node administration remain outside the transaction.
   `DESCRIBE TRANSACTION;` and `SHOW TRANSACTIONS;` run on their own beside an open transaction;
   they read impact or status without becoming content or shifting operation numbers.
5. **Lifecycle:** use `START`, `START AT ...`, or `STOP` against the active domain as intended,
   each on its own after `COMMIT`: queuing either inside a transaction is refused, and the open
   transaction keeps its other statements. A
   paced `START` establishes one replicated clock generation that joining nodes install before
   execution. One committed authority revision identifies the producing node incarnation; owner
   changes preserve the mapping, `STOP` revokes the authority, and automatic ALTER quiescing keeps
   the generation and authority running.
   Losing the authority's node, including one that also leads consensus, moves the authority to
   another live voter without changing the mapping. Progress resumes once the replacement and each
   peer install the new fence, which they do ahead of graph installation and activation.
   Run and monitor UTC synchronization on every cluster host. Per-node reads do not move backward
   within a generation, but simultaneous cross-host reads need not match; `SKEW` controls event
   admission and does not compensate for host-clock offset.
   Explicit start timestamps must fit the inclusive signed Unix-nanosecond range from
   `1677-09-21T00:12:43.145224192Z` through `2262-04-11T23:47:16.854775807Z`, and `TIME RATE` must
   be positive and finite.

Within the graph transaction, declare dependencies before consumers:

1. internal and branch-key schemas;
2. parametrizers;
3. wire schemas and codecs;
4. clients, protocols, vhosts/endpoints, hash maps, and UDF declarations;
5. relays, including materialized relays;
6. ingestors;
7. parametrization-preserving processors and generators, plus reingestors at parametrization
   boundaries;
8. emitters;
9. placement rules, after every runtime-node member they reference, including relays.

Resource upload paths, credentials, broker addresses, and external object names are deployment
inputs. Keep placeholders obvious and list provisioning that must happen outside Nervix.

## Choosing processing nodes

| Desired behavior | Plexus graph element |
| --- | --- |
| Decode an external feed and apply the initial parametrization | `<CONNECTOR> <ENTITY> INGESTOR`, such as `KAFKA TOPIC INGESTOR` |
| Accept typed batches an application publishes and apply the initial parametrization | `CLIENT PRODUCER INGESTOR ... FROM SCHEMA` |
| Filter, transform, or fan out records without changing branch identity | `JUNCTION` |
| Suppress repeated keys for a time bound, and no longer than their branch lives | `DEDUPLICATOR` with `DEDUPLICATE ON SCHEMA <schema>` and a key construction |
| Order records by a named key within a time bound | `REORDERER` with `BY SCHEMA <schema>` and a key construction |
| Produce width/step aggregates | `WINDOW PROCESSOR` |
| Run an ONNX model | `INFERENCER`; read `Runtime Nodes` → `Execution` for when the model runs and how a `BATCH` model takes its batch from `COLLECT FOR` |
| Carry ONNX state between rows of each branch | `INFERENCER` with `STATE SCHEMA`, `INITIALIZE` and `SAVE`; read `Runtime Nodes` → `Carried state` for the schema, initialization, port binding and reset contract |
| Run custom guest processing | `WASM PROCESSOR` |
| Reuse trusted batch-column logic inside expressions | `UDF` |
| Match records from left and right relay sets | `CORRELATOR` with `CORRELATE BY SCHEMA <schema>` and independent `LEFT` and `RIGHT` key constructions |
| Change or remove the parametrization | `REINGESTOR` |
| Produce timed records from one materialized relay | `GENERATOR` |
| Publish records outside Nervix | `<CONNECTOR> <ENTITY> EMITTER`, selected from the declared pairs |
| Deliver constructed Arrow batches to competing application consumers | `CLIENT CONSUMER EMITTER ... TO SCHEMA` |
| Read a session-local filtered view | `CREATE SUBSCRIPTION` |
| Follow the active domain's clock from a client session | `ATTACH DOMAIN CLOCK` |

For deduplication, reordering and correlation, define the key fields in an internal schema and
construct the key with `INHERIT` and ordered `SET` (separately for `LEFT` and `RIGHT` on a
correlator). The processor key is separate from the branch key that places the record, follows
schema declaration order for reordering, supports nested `ARRAY`/`VEC` fields, and uses the same
`NULL = NULL` equality rule as Plexus `=`, `!=`, `IN`, simple `CASE` and `nullif`. Read
`Runtime Nodes` for `SHOW DEDUPLICATOR ... STATE keys` (`seen_at` collision suffixing),
`SHOW REORDERER ... STATE pending` (`ordering_key.<field>`), `SHOW CORRELATOR ... STATE left|right`
(`correlation_key.<field>`), and `DELETE DEDUPLICATOR ... STATE` to let a record through again.

Use materialized relay dependencies when a node needs the latest record from another compatible
relay. Do not use them to scan across branches. To correct a wrong value of such a record without
waiting for the source, use `UPDATE RELAY ... MATERIALIZED STATE record SET ...`: the record keeps its
timestamp, so the source's next newer record replaces it.

## Correctness checks

Choose each ingestor or emitter's complete connector/entity head from the current catalog, and
keep that pair in its ALTER head. A client head names its connector. Follow the selected entity's
declared reference kind and body; inspection and addressing use the Model kind and name. Read
`Plexus Overview` → `Statement catalog` for the forms.

Client CONFIG keys follow the generated schema: Nervix-owned Plexus-word keys are written without quotes in exact lower case, while driver-owned keys, delegated driver namespaces, `HTTP` `'secret.<name>'` keys, and non-word keys (`'oauth2-server-uri'`) stay quoted. Unknown, wrong-case, misplaced-block, repeated unquoted, and disallowed quoted keys are syntax errors at the key. Declare each key at most once, supply required keys and pair TLS identity files. Only declared driver namespaces accept extra property names. Treat SHOW CREATE as a confidential inspection projection, and backups as complete secret-bearing configuration. Offline CREATE checks need no broker; runtime initialization still owns remote checks.

For `ZEROMQ CLIENT`, use a `tcp://host:port` or `ipc://path` address. Set `bind = 'true'` on a
socket that listens for peers and `bind = 'false'` on a socket that connects; omission also
selects connect. The Boolean accepts those two values ignoring letter case. A listening client must
set `max_connections`, without a default: its socket holds at most that many peer connections and
closes one more at once, before its handshake. It must also set `handshake_timeout_ms`, without a
default: a peer that has not completed its ZMTP handshake that long after it connected is closed,
which frees its place. A connecting client refuses both keys. Every ZeroMQ
client must set `max_message_size`, in bytes and without a default: a peer announcing a larger
message, or a larger handshake frame, loses its connection before anything is reserved for it. So
does a peer that sends a command after its handshake, such as a heartbeat or a second `READY`, or a
command the socket cannot parse; the socket keeps serving its other peers. `ZEROMQ PULL` and
`ZEROMQ PUSH` both use `MODE NO ACK`; only the first received frame is ingested, with no transport
headers or peer metadata. Messages with no frames are skipped, while additional frames are
discarded. A PUSH publish sends one payload frame and has no receiver delivery receipt. For TCP
hostnames, the ZeroMQ driver uses the system resolver instead of the node resolver. Prefer a bound
PULL ingestor with connecting PUSH peers when a peer can restart: a connecting PULL socket does not
detect or recover a lost peer. Read the ZeroMQ sections of Ingestors and Emitters for the current
connection, retry and deadline limits.

- Check [ingestor instancing](../../../../docs/src/ingestors.md#instancing) before adding placement
  rules. Validate connector capability, count addressability, the routes' partition structure and
  Kafka offset ownership; inspect each instance with `DESCRIBE INGESTOR`.
- Every referenced name is declared in the active domain before use.
- A corridor rule has non-empty `FROM` and `TO` sets of existing schedulable runtime nodes; a
  domain-wide rule covers every eligible hop without endpoint pins. Every relay participates,
  materialized or not. A route from error arms to an error relay is no hop, so no rule covers it
  and no corridor runs through it. Read `Placement Policies` for path-gated coverage, hop classes and exact-unit
  relocation. Validate the winning policy on every hop, allow a valid empty corridor, and use
  lower `RANK` numbers for stronger claims. Colocation joins corresponding units, never all
  partitions merely because they belong to the same runtime node.
- `HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT`, and `SYSLOG LISTENER` ingestors follow live cluster
  membership because their listeners execute on every cluster node. Every other ingestor, a
  `WEBSOCKETS CONNECTION` included, keeps its existing live primary and replicas through ordinary
  schedule recomputation.
- For `WEBSOCKETS CONNECTION` literal upgrade headers, subprotocol offers, frame metadata, strict client CONFIG,
  TLS trust roots, handshake capacity, message/frame limits, inbound idle bounds, recovery and graceful close,
  read `Ingestors` → `WEBSOCKETS CONNECTION` in the selected documentation index.
  A successful upgrade does not establish data delivery or reset repeated-failure backoff.
  Committed `connector-http-request-max-header-fields` and `connector-http-request-max-header-bytes` caps govern literal upgrade headers,
  including the canonical subprotocol offer, at admission and during parameter changes.
  Check the effective idle bound together with the ping cadence and the peer's inbound activity.
  `DESCRIBE INGESTOR` shows a `401` or `403` to the upgrade, a failure of TLS and a Close with `1008`
  as `misconfigured:`: correct the access, the client or what it sends first. Every other refusal,
  Close or lost connection is its transient error. Read `Ingestors` → `WebSocket answers and outcomes`.
- Every internal schema and every declared JSON, CBOR, or AVRO wire schema is non-empty; types and
  optionality match exactly. Declared wire formats are separate entity kinds even when their names
  coincide. They declare `MODE STRICT|LOOSE` after their names, and a mode-only change uses `ALTER
  WIRE <format> SCHEMA <wire_schema> MODE STRICT|LOOSE`. SYSLOG is a predefined singleton wire
  schema selected by a `SYSLOG CODEC` head; it has no name or model lifecycle.
- JSON wire fields use exactly `string`, `number`, `integer`, `boolean`, or `array`; CBOR fields
  `integer`, `float`, `boolean`, `text`, `bytes`, `array`, or `decimal`, where `bytes` carries native
  CBOR byte strings; AVRO fields `boolean`, `int`, `long`, `float`, `double`, `string`, `bytes`,
  `decimal<p, s>`, or `array<item>`. `DATETIME` binds a JSON or AVRO `string` or a CBOR `text` with `ENCODE field AS
  RFC3339`, and of the integer types AVRO `int` and `long` bind only `I32` and `I64`. A `DURATION`
  binds a text field with `ENCODE field AS ISO8601`, or an integer or float field (AVRO `long` or
  `double`, never `int` or `float`) with `NANOS`, `MICROS`, `MILLIS` or `SECONDS`, the last three
  with an optional `ROUND`, `CEIL` or `FLOOR`. A JAQ or protobuf codec sees a `DURATION` as ISO 8601
  text. An AVRO `decimal<p, s>` binds the same precision and scale as the internal decimal,
  including as an array item. A CBOR `decimal` binds a scalar decimal field and carries a native
  decimal fraction whose exact value must fit that field. A scaled-integer decimal binds JSON
  `integer`/`array`, CBOR `integer`/`array` (native integers only) or AVRO `int`/`long` (and
  arrays thereof) with `ENCODE field AS FIXED POINT <n>` (`0 <= n <= 76`), using checked exact
  arithmetic with no silent rounding or overflow. Schemaful codecs support kinded
  `ALTER WIRE JSON|CBOR|AVRO CODEC <name>` with `SET WIRE SCHEMA`, `SET SCHEMA`,
  `SET ENCODE <field> AS <rule>` and `DROP ENCODE <field>`. See
  [Decimal Wire Fields](../../../../docs/src/schemas-and-codecs.md#decimal-wire-fields) and
  [Fixed-Point Decimal Rules](../../../../docs/src/schemas-and-codecs.md#fixed-point-decimal-rules).
- AVRO arrays declare their item type, `array<item>`, nested exactly as deep as the internal
  `ARRAY`/`VEC` layers, and the item binds the innermost element as a scalar field would. JSON and
  CBOR arrays stay bare; a `DATETIME` element in any format, a `BYTES` element carried as text,
  a `DURATION` element, and a scaled-integer `DECIMAL` element need the list field's `ENCODE` rule.
- Every codec explicitly declares text interchange with `ENCODE field AS RFC3339` for datetimes and
  `ENCODE field AS BASE64` for bytes in JSON or AVRO strings, and a duration rule for durations.
  Read `Schemas And Codecs` for the exact binding matrix and native byte representations. Every
  JAQ-backed codec uses `WITH JAQ TRANSFORMATIONS` and declares `ON INGESTION`, `ON EMITTING`, or
  both in that order; `ON EMITTING BATCH` may follow `ON EMITTING` and yields exactly one value per
  batch. Every `ON INGESTION` output is an object that fits the internal schema, and a payload that
  unfolds into several messages is acknowledged and redelivered as a whole; a `JAQ JSON` or
  `JAQ CBOR` payload's messages move on while the rest of it is read, and a failure ends it there,
  keeping the messages before it.
- Protobuf codecs (`CREATE PROTOBUF CODEC`) and protobuf signaling protocols (`FORMAT PROTOBUF`)
  write their `CONFIG { ... }` keys unquoted in lower case using only `file`, `files`, `include`,
  and `includes`; quoted keys, other letter cases, and unknown names fail at parse time. See
  [Schemas And Codecs](../../../../docs/src/schemas-and-codecs.md#codecs).
- Every codec using the SYSLOG wire schema uses a `SYSLOG CODEC` head and only the exact fixed fields
  documented in `Common` → `Syslog`; keep the format separate from the `SYSLOG CLIENT` transport,
  use only `MODE NO ACK` on a `SYSLOG LISTENER` ingestor and a `SYSLOG COLLECTOR` emitter,
  configure TLS identity for the client direction that consumes it, and set a key only one side
  reads, such as `max_message_size`, `idle_timeout_ms`, `tls_client_ca_file`, `timeout_ms` or
  `tls_ca_file`, only on a client that side uses, because the statement that binds a client refuses
  the other side's keys. A listener's `addr` is a literal IP address and port; the SYSLOG client
  reference in `Connector Capabilities` names those keys. Read `Common` → `Syslog` →
  `Ingestor` for transport metadata and when a TLS connection exposes a verified client subject.
  Check its `Quiesce` section before promising retention and its `Emitter` section before sizing
  the complete codec payload or interpreting a local write as delivery.
- Every relay declares a schema and explicit parametrization. Its `CAPACITY` is the number of
  batches one branch can hold in the relay, one when it is left out, and not a bound for the whole
  relay, a partition or a reader; each other node that runs a reader of the relay holds as many of
  the branch again. A branch with a slow reader holds back its own producers only, but an ingestor
  or reingestor whose input mixes it with other branches moves at its pace. `ALTER PARAMETRIZER
  <parametrizer> SET PARTITIONS <n>` changes the count on a running domain and moves each key's
  state to its new partition; confirm with `DESCRIBE PARAMETRIZER` that no previous count is still
  moving before changing it again; read `Relays And State` → `Changing the partition count`. `MAX
  BRANCHES` is the parametrizer's total, which its partitions share, so it must be at least the
  partition count; `ALTER PARAMETRIZER <parametrizer> SET MAX BRANCHES <n>` changes it, and
  `DESCRIBE PARAMETRIZER` shows each partition's share; read `Relays And State` → `The Branch
  Maximum`. For automatic or grouped transport partition inheritance, source agreement and
  Kafka/Pulsar reader placement, read `Partitioned Branches` → `Inherited Partitions` before
  choosing a declaration. Do not invent a count while discovery is pending or choose a transport
  partition with a branch key expression. On native 64-bit targets, its positive integer range ends
  at `18446744073709551615`, and stored, replicated, and restarted definitions retain the exact
  accepted capacity.
- Every ordinary processor input/output uses the same parametrizer, or all are unparametrized.
- Every multi-input emitter relay declares the same payload schema. Its inputs may use different
  parametrizers, but each input retains its own branch through collection and external publish;
  node-wide materialized dependencies and message-error relays match every input parametrization
  exactly.
- Every emitter declares its transport-supported `MODE` in the documented position and
  supplies the complete retry policy plus the confirmation window and timeout when that mode
  confirms asynchronously. No operational mode variable is inferred.
- Write an envelope clause or `PROPERTIES` key only where the emitter's entity declares it, after
  the payload and before the construction, in the documented order; write declared `PROPERTIES`
  keys without quotes in lower case (exact declared spelling); see
  [Emitters → Envelope clauses](../../../../docs/src/emitters.md#envelope-clauses).
- For Pulsar subscription ownership and the required creation position of an owned subscription,
  read [Ingestors → Pulsar](../../../../docs/src/ingestors.md#pulsar). Distinguish creation policy
  from the existing broker cursor when explaining `ALTER` or recovery.
- For Pulsar receipt deadlines and the final wait after `NO ACK` acceptance, read
  [Emitters → Pulsar](../../../../docs/src/emitters.md#pulsar) and
  [Finishing an emitter](../../../../docs/src/connector-contract.md#finishing-an-emitter).
- For RabbitMQ consumer modes, per-instance prefetch, the `NO ACK` window the client's `INGESTOR`
  block sets with `no_ack_buffer_messages`, settlement, metadata and sorted headers, read
  [Ingestors → RabbitMQ](../../../../docs/src/ingestors.md#rabbitmq). For queue/default-exchange
  shorthand, named-exchange routing, `MANDATORY`, persistence, timestamp and typed properties, read
  [Emitters → RabbitMQ](../../../../docs/src/emitters.md#rabbitmq). Keep consumer acknowledgements,
  publisher confirms, routing and durability distinct when choosing a delivery policy.
- Both RabbitMQ directions use the shared [client contract](../../../../docs/src/ingestors.md#rabbitmq-client)
  and [generated CONFIG keys](../../../../docs/src/connector-capabilities.md#rabbitmq-client).
  Provision queues, exchanges, bindings and any durable destinations explicitly before starting.
- For Core NATS completion, JetStream PubAck, reconnect retries and finish outcomes, read
  [Emitters → NATS](../../../../docs/src/emitters.md#nats) and
  [Finishing an emitter](../../../../docs/src/connector-contract.md#finishing-an-emitter).
  For NATS client authentication, secret inspection and mounted credentials, read
  [Ingestors → NATS](../../../../docs/src/ingestors.md#nats) before choosing a client CONFIG key.
- CLIENT, ClickHouse, BigQuery, Postgres, MySQL, MongoDB, Elasticsearch and Snowflake emitters declare `BATCH
  MAX MESSAGES <n> MAX SIZE <bytes>` before `FLUSH`; other supported emitters may, with `MAX
  MESSAGES` from 1 to 65,536, a positive whole-unit `MAX SIZE`, at most `1MiB` for SQS,
  `ON EMITTING BATCH` in a batching Sentry emitter's codec, and `BATCH MESSAGE` in a batching
  emitter's protobuf codec. A batching Kafka, Pulsar, RabbitMQ, Redis, MQTT, NATS, ZeroMQ, SQS,
  Sentry or Syslog emitter publishes each run of compatible records from successive Arrow carriers
  in one flush, one source relay and one exact branch (or unparametrized source) as one payload. For
  JAQ JSON and CBOR, use `ON INGESTION '.'` to read each object in a value sequence as a message.
  Use `ON EMITTING BATCH` when the receiver expects one wrapper value. Choose the program for the
  codec's [batch container](../../../../docs/src/schemas-and-codecs.md#batch-containers). `MAX SIZE`
  is the exact encoded payload length, including escaping, the container and any transformation
  expansion; an oversize candidate is halved, and a record that alone exceeds it goes to the
  emitter's error arms as a `validation` error, so leave headroom for the largest record rather than
  sizing it to a typical one. A failing `ON EMITTING BATCH` rejects every member of that batch with
  one shared error reference. A payload whose outcome is unknown is retried with the same bytes and
  members, so consumers deduplicating a retry see a whole repeated batch, never a regrouped one.
  Keep `MAX SIZE` below the destination's own message limit with room for the key, headers or
  attributes written around the payload: a batch message over a limit the client can see (Kafka,
  MQTT, NATS, Pulsar, SQS) is rejected with every member as a `refused` `publish` error, as is one a
  Pulsar topic's own `maxMessageSize` refuses under `MODE
  ACK` and one whose body RabbitMQ refuses as larger than its `max_message_size`. RabbitMQ counts
  the body alone, so a `MAX SIZE` no larger than `max_message_size` suffices there; see
  [Emitters](../../../../docs/src/emitters.md#broker-and-message-emitters). A ClickHouse, Postgres,
  MySQL or MongoDB emitter writes the rows of successive carriers of one relay and branch as inserts
  or bulk writes of at most `MAX MESSAGES` rows whose measured request — the `JSONEachRow` body, the
  statement text and bound values, or the member documents — is at most `MAX SIZE`; a row that alone
  exceeds it goes to the emitter's error arms as a `validation` error. MySQL also caps each insert
  at the rows whose placeholders fit 65,535, and a MongoDB document above 16 MiB is rejected before
  its write. A Snowflake insert counts its whole JSON request and holds at most 200,000 elements of
  one list column; see [Database writes](../../../../docs/src/emitters.md#database-writes). A
  batching OTEL emitter bounds each export request by the number of successfully mapped source
  records and the exact uncompressed protobuf size, including resource and scope. An oversized
  candidate is divided and an oversized singleton goes to the emitter's error arms; without the
  clause, OTEL keeps one export request per pending Arrow batch. Unlike the database emitters, an
  OTEL request never combines records of two Arrow batches, with or without the clause. A receiver's
  HTTP `413` is not retried or divided, so keep `MAX SIZE` within the receiver's limit. With or
  without the clause, a request whose outcome is unknown, such as one that timed out or lost its
  response, is retried with the same bytes and records rather than prepared again. A batching
  Sentry emitter places its members inside one event in one envelope, and a `SYSLOG` codec places
  complete member messages in one frame's JSON-array `MSG`.
  Check SQS `.fifo` queue and group-expression requirements against the
  [SQS emitter contract](../../../../docs/src/emitters.md#sqs), including branch-field scope.
- For a Postgres list mapping, provision a PostgreSQL array column with the matching element
  type, such as `bytea[]` for `VEC<BYTES>`. Check the array shape and precision rules in
  [Emitters → Postgres](../../../../docs/src/emitters.md#postgres) before choosing column types
  or writing an explicit conversion in `VALUES`.
- For decimal mappings, check the [destination column rules](../../../../docs/src/emitters.md#decimal-columns).
  Use `numeric[]` for a PostgreSQL decimal list and text storage for a MySQL or MariaDB decimal
  list. Send the emitter's validation errors to a relay so a row the column would round names
  the column that refused it.
- Every MongoDB emitter maps integers that fit the BSON signed 64-bit range. A `U64` value above
  that range is rejected through the emitter's error arms instead of being written or used as an
  `ON CONFLICT` target, so map such a column to `STRING` when the full unsigned range must reach
  the collection.
  BSON `VALUES` keys cannot contain NUL. Mutual TLS uses paired `tls_cert_file` and `tls_key_file`
  entries alongside optional `tls_ca_file`; any of these files enables TLS without `tls=true`, and
  explicit files cannot be combined with `tls=false`. A MongoDB client resolves its database from
  `database` or the `addr` path and is refused with neither; `addr` names its hosts with
  `mongodb://`, never `mongodb+srv://`.
- A MongoDB emitter sends its first write without checking for a collection. MongoDB creates a
  missing collection when it accepts an insert or upsert. Provision any validator or indexes the
  collection needs before writing. A write answered with `NamespaceNotFound` (26) remains
  misconfigured and retries without a lookup, starting at `RETRY POLICY`'s `BACKOFF`. `ON CONFLICT`
  names mapped `VALUES` keys as its target, and `DO UPDATE` also needs one mapped field outside it.
  Both forms upsert by equality with the target values, so back them with a unique index on
  exactly those fields; `DO UPDATE` keeps the document's unmapped fields. See
  [Emitters → MongoDB](../../../../docs/src/emitters.md#mongodb) and its
  [answers and outcomes](../../../../docs/src/emitters.md#mongodb-answers-and-outcomes).
- Every optional `COLLECT FOR` policy follows the complete relay input list, has a positive
  duration, and is absent when immediate input execution is intended. Correlator sides are checked
  independently; ingestors never declare input collection. Treat the duration as domain-logical
  and start it only on an empty-to-buffered source-and-branch collector transition.
- Every route constructs all required output fields. `INHERIT` appears only on a transforming
  route; set-only routes use explicit `SET` assignments.
- Every field scope is valid for its node: use documented `input`, `message`, `output`, `branch`,
  `left`, `right`, `relay_state`, `metadata`, `error`, and `partial_output` availability.
- Every `IF` condition and searched `CASE WHEN` condition is Boolean; simple `CASE` match values
  have the operand's exact type; all result arms have one exact type.
- Every UDF call uses `udf::<name>(...)` and has the declaration's exact arity and argument types.
  UDFs using the domain clock or randomness declare `VOLATILE`; untrusted third-party code remains
  in a WASM processor.
- Every agent-generated UDF includes Roto `test` blocks. Those tests run during `CREATE UDF` and
  must pass before the declaration is persisted.
- Every flush-based route has a flush policy and every failure the user wants handled has an error
  arm on its route. For key failures, check the [Reingestor](../../../../docs/src/processors.md#reingestor)
  and [expression error](../../../../docs/src/filter-map-functions.md#errors) contracts. Treat
  `FLUSH EACH` as a branch-local domain-logical duration and `FLUSH
  IMMEDIATE` as a branch-local physical 100 µs minimum; start either only when its route buffer
  changes from empty to non-empty.
- Treat an emitter's `FLUSH EACH` and the Iceberg `COMMIT EACH` as domain-logical, and its publish
  retry backoff, acknowledgement keepalive, emitter acknowledgement timeout, stop and drain deadlines,
  and any server-supplied HTTP `Retry-After` as physical. A failed attempt keeps the pending
  batches, their acknowledgements, and the unchanged cadence; never describe a paced domain as
  shortening or lengthening a real retry wait.
- Size an Iceberg emitter's worst-case latency as `FLUSH EACH` plus `COMMIT EACH`: the commit
  duration starts when a flush stages rows while none are staged, not when the rows arrived.
- Keep `MAX BATCH SIZE` well below 32 MiB on routes that feed an Iceberg emitter. A commit charges
  its staged batches to the node's 32 MiB bulk memory class and reads a larger staged batch only
  once the whole class is free; `DESCRIBE EMITTER` shows a commit waiting for that memory as its
  transient error while the emitter retries.
- Provision Iceberg table columns with names and types matching the emitter's `VALUES`. A
  required `NAMESPACE` names the catalog namespace independently of the Nervix domain; provision
  each of its case-preserving dot-separated levels before starting the emitter. The emitter
  verifies the table before writing. `DESCRIBE EMITTER` reports a missing namespace or table,
  incompatible location or schema, and refused catalog or storage credentials as
  `misconfigured`. Read `Emitters` → `Iceberg answers and outcomes` for the outcome of every
  catalog and object-store answer, and `Iceberg retries` for how it retries. An Azure `LOCATION`
  without its container or storage service, or a client TLS file the emitter cannot read, stops
  it at open until the emitter is replaced. Move an emitter to another namespace with
  `SET NAMESPACE '...', SET LOCATION '...'` in one `ALTER`, naming that table's `LOCATION`, or with
  `SET TO` restating its complete destination. A
  `DATETIME`, at the top level or inside a `VEC` or `ARRAY`, is written at the containing
  microsecond and needs a `timestamptz` column, not `timestamptz_ns`. A commit writes each mapped
  column into the table column of its name, in any `VALUES` order, and a null into each optional
  column `VALUES` leaves out. Verification refuses, before staging records, a mapped column
  the table lacks or types differently, a required table column `VALUES` leaves out, and a required
  column, or a column whose nested values are required, mapped from an expression that can produce
  a null, such as an `OPTIONAL` field; wrap it in `coalesce(...)` with a never-null argument. A
  commit refuses a table changed after open in the same way, naming the column, and retries until
  the table can take the mapped columns again.
- Point an Iceberg emitter at an unpartitioned, unencrypted table. Its data files carry no partition
  values, so a table whose current partition spec has a field opens but fails every commit, and the
  emitter retries it without end; a table whose properties declare `encryption.key-id` does the
  same, because the emitter writes no encrypted files. The emitter only appends Parquet data files with the Parquet library's
  default writer properties: it writes no deletes or upserts, never changes the table's schema and
  commits only through an `ICEBERG_REST` catalog client. Set `path_style_access = true` on an
  `S3` client whose S3-compatible store serves buckets as paths, or whose bucket name contains a
  dot; requests otherwise address the bucket as a virtual host. Read `Emitters` → `Iceberg data
  files` and `Iceberg object storage`.
- Set each Iceberg file I/O property on one client only. An Iceberg emitter whose catalog client
  sets a storage property its storage client already supplies, such as `s3.endpoint` beside the S3
  client's `endpoint`, is refused at `CREATE` or `ALTER`. Put each client's `tls_*` files on that
  client and mount their resource there: the `ICEBERG_REST` client's files apply to catalog requests,
  and the storage client's files apply to data files and credential calls.
- Every `MAX BATCH SIZE` is chosen as a logical Arrow payload boundary, excluding unused buffer
  capacity and object overhead. Delivery-mode `MAX <n>` appears only on `ACK PARALLEL`, never on
  an ingestor's `NO ACK` or an emitter's `NO ACK`.
- Every Kafka client sets `bootstrap.servers`; `CREATE KAFKA CLIENT` refuses a client without it.
  Treat `TOPIC` as a literal, case-preserving Kafka topic name in both directions, and give every
  `KAFKA TOPIC` ingestor `OFFSET BY DOMAIN` or
  `OFFSET BY CONSUMER GROUP '<group>' START AT EARLIEST|LATEST` and `ON QUIESCE SUSPEND`.
- For Kafka record metadata, nullable keys, tombstones and `TIMESTAMP AT metadata.timestamp`,
  follow `Ingestors` → `Kafka`; convert a binary key explicitly before using it as text.
- Choose `START AT` for what a new consumer group should do with the records a topic retains:
  `EARLIEST` reads them and `LATEST` skips them. A partition the group holds an offset for ignores
  it. `CREATE KAFKA CLIENT` refuses `auto.offset.reset`, and `OFFSET BY DOMAIN` takes no `START AT`:
  in an unpaced domain a plain `START` reads what a partition retains and `START AT NOW` skips it.
- For Kafka's reserved client keys and offline configuration checks, follow `Ingestors` → `Kafka`
  and `Connector Capabilities` → `KAFKA client`. A client may set `allow.auto.create.topics`;
  otherwise librdkafka defaults it to `false` for consumers and `true` for producers. A broker
  may create a missing topic when its policy and the client setting permit it; otherwise provision
  the topic. Nervix sends no topic-creation request. Offline validation establishes no broker
  availability.
- Every Kafka client writes each librdkafka property under the Apache Kafka Java client's name,
  such as `bootstrap.servers`, `linger.ms`, `acks`, `retries`, `compression.type` and
  `delivery.timeout.ms`, and writes no `topic.` prefixed key other than librdkafka's own
  `topic.metadata.*` and `topic.blacklist`. `CREATE KAFKA CLIENT` refuses librdkafka's other
  name for a property, even alone, and a `topic.` prefixed key. Read `Connector Capabilities` →
  `KAFKA client` for each refused name and the name to write.
- For Kafka ingestor control-call deadlines and bounded execution, follow `Ingestors` → `Client
  Deadlines`. Keep `socket.timeout.ms` distinct from the consumer-group commit caller deadline;
  an unanswered commit is retained before another can start.
- Kafka `OFFSET BY DOMAIN` commits and start-point resets wait until the assigned state replicas
  have acknowledged the position, with no deadline of their own. A slow or unreachable replica
  delays the ingestor's next read and never fails the commit; this mode remains at least once.
- A Kafka `OFFSET BY CONSUMER GROUP` ingestor in an `ACK` mode waits for the broker to answer each
  batch's commit before it reports progress, one round trip per batch, so prefer `ACK PARALLEL`
  where throughput matters. A refused or unanswered commit is the ingestor's transient status and
  its batch is read again, so downstream output can repeat.
- Every ingestor head names its connector and entity, such as `CREATE KAFKA TOPIC INGESTOR`, and
  its body after `FROM` names no connector. Its client belongs to the head's connector, and an
  `HTTP ENDPOINT` or `WEBSOCKETS ENDPOINT` reads an endpoint declared with its matching kinded
  head. Read `Ingestors` → `HTTP ENDPOINT And WEBSOCKETS ENDPOINT` for endpoint declarations.
  Every ingestor body declares `MODE`, with `MODE NO ACK` where nothing waits on an acknowledgement,
  and only a mode its entity accepts. Every ingestor `ALTER` repeats the stored ingestor's head;
  reading another connector or entity takes `DROP INGESTOR` and a new `CREATE`.
- Delivery-policy durations and direct-value keys and types are checked at `CREATE` and `ALTER`.
  For OTEL's per-signal field constraints, histogram types, required client deadline, header
  decoding, TLS pairing and trust roots, receiver answers and unsupported features, read the
  generated `Connector Capabilities` tables and `Emitters` → `OTEL` before constructing mappings.
  Follow `Ingestors` → `Delivery Modes` for duration bounds and retry ordering, and `Emitters` →
  `Direct-emitter values` for exact types and literal-only OTEL resources. For example, supply an
  I32 expression for OTEL `severity_number`; an integer literal is I64. OTEL also checks literal
  field ranges before storing the statement. Read its client header-pair format before supplying
  credentials: values are percent-decoded once, and TLS file keys require an HTTPS endpoint for
  either transport. A refused alteration
  preserves the accepted graph.
- For acknowledged HTTP or WebSocket endpoint intake in Plexus, read `Ingestors` → `HTTP ENDPOINT
  And WEBSOCKETS ENDPOINT` for the explicit response window and deadline, reject-only quiesce,
  shared client outcome labels, and sender retry semantics. Check that a WebSocket endpoint's
  declared signaling format can encode its acknowledgements, including during `ACCEPT DATA`.
  That response deadline is absolute on the physical clock, so keepalive cannot extend it and
  retry can duplicate admitted effects. Use `BUFFER MAX SIZE <bytes>` only with `MODE NO ACK`,
  without an overflow clause; an endpoint refuses new input when that buffer is full.
- To route endpoint requests by their method, path, query, peer address or host, or WebSocket
  frames by their kind, read the metadata tables in that same section before writing a
  `metadata.<field>`. An endpoint admits only `POST` at its exact `PATH`, so route on
  `metadata.query`, `metadata.host` or `metadata.remote_addr` rather than expecting the method or
  path to vary, and read a forwarding header such as `X-Forwarded-For` with `read_header`, because
  `metadata.remote_addr` is the TCP peer.
- Every external name an ingestor reads, such as a topic, consumer group, subscription, queue,
  channel, subject, queue group, or MQTT topic filter, is a string literal spelled exactly as the
  external system names it and within the rules of `Ingestors` → `External Names`.
- Every transport ingestor body ends with its documented `ON QUIESCE` body immediately before
  `DECODE USING`, with a positive `MAX SIZE`, explicit non-endpoint overflow policy, or endpoint
  `RETRY AFTER` wherever that mode requires it. An `MQTT TOPIC` ingestor writes its `SESSION` and
  then its `QOS 0`, `QOS 1` or `QOS 2` before `MODE`; its `ACK` modes and `SUSPEND` also declare
  `SESSION PERSISTENT` at `QOS 1` or `QOS 2`. Do not mix mode bodies between entities or infer a
  default.
- MQTT ingestor client identities default to the domain and ingestor, with an instance suffix for
  multiple instances. A `client_id` is a template whose `{{instance}}` renders each ingestor
  instance's index, and every instance must render its own identity; an emitter connects as
  instance 0. Account for the broker state that input replacement and `DROP INGESTOR`
  retire; ordinary stop retains a persistent session. Read `Ingestors` → `MQTT` for identities,
  session lifetime, the separate raw-frame and admitted-publish bounds, oversized-payload counts
  and cleanup failures, and `Emitters` → `MQTT` for emitter identities.
- For MQTT publish metadata, user properties through `read_header`, and what `metadata.retain` and
  `metadata.message_expiry` can read, follow `Ingestors` → `MQTT`; convert
  `metadata.correlation_data` explicitly before using it as text.
- An `MQTT TOPIC` emitter writes its `QOS 0`, `QOS 1` or `QOS 2` before `MODE`, `NO ACK` only at
  `QOS 0` and `ACK` only at `QOS 1` or `QOS 2`. `SET MODE` stays within the written quality of
  service; `SET QOS` changes it, beside `SET MODE` in the same `ALTER` when it crosses `QOS 0`, and
  `SET TO` changes both. Read `Emitters` → `MQTT` for what each level completes on and for the
  persistent session a new client cannot take over. Use that section for `RETAIN`, typed publish
  `PROPERTIES` and ordered, repeated user properties written with `write_header`.
- An `MQTT CLIENT`'s `addr` is `mqtt://` or `mqtts://`, a host and a port, with no credentials,
  path or query: write `username` and `password` (redacted on inspection), `keep_alive_ms` as
  milliseconds representing whole seconds and the ingestor admission bound `max_packet_size` as
  their own keys, checked against the client key table in `Ingestors` → `MQTT`; its `tls_*` files
  belong only with `mqtts`. Write
  MQTT wildcards only in an ingestor's `TOPIC`, as whole levels with `#` last and never a leading
  `$share` level, which Nervix forms itself; an emitter's `TOPIC` is one literal topic. Check both
  against the MQTT sections of `Ingestors` and `Emitters`.
- A Redis Pub/Sub ingestor reads one message at a time, only while the host reads, and its client
  requires `max_message_size` and `idle_timeout_ms`. Check both keys against `Ingestors` →
  `Redis Pub/Sub`; retain the ingestor's explicit `BUFFER` or `DROP` policy in generated Plexus.
- Redis Pub/Sub uses `NO ACK` in both directions. Treat `CHANNEL` as a literal, case-preserving
  name. An ingestor writes exactly one of `CHANNEL` and `PATTERN`; use `PATTERN` only for a Redis
  glob over channel names, and read `metadata.channel` and `metadata.pattern` to tell deliveries
  apart. Consult the Redis manual sections for the byte bounds, how a pattern matches, the
  metadata's nulls and unavailable header operations.
- Choose Redis Pub/Sub only where losing and repeating messages is acceptable. Redis keeps nothing
  for a subscription that is closed: a disconnect, an ownership handoff, a graceful shutdown and
  intake that falls behind Redis's Pub/Sub output-buffer limit each lose what is published
  meanwhile. An emitter retries a `PUBLISH` answered after its deadline, so a subscriber can
  receive it twice. Set `timeout_ms` in the client's `EMITTER` block to change the 500 ms default.
  The Redis sections of `Ingestors` and `Emitters` state each window.
- An `SQS QUEUE` ingestor uses `MODE ACK SEQUENTIAL`, or `MODE ACK PARALLEL MAX <n> BATCH TIMEOUT
  ...` with `n` at most 10, with `ON QUIESCE SUSPEND`; a rejected batch returns on its
  `RETRY POLICY`, and a queue visibility timeout shorter than `ACK TIMEOUT` can hand a message still
  awaiting its acknowledgement to another receive. An emitter writes its request shape,
  `SEND SINGLE` or `SEND BATCH`, before `MODE ACK RETRY POLICY ...`; `SEND BATCH` is independent
  of the `BATCH` clause. Treat `QUEUE` as a literal, case-preserving SQS name, and check
  `SQS CLIENT` keys against `Ingestors` → `SQS`: `endpoint`, `region`, `access_key_id` and
  `secret_access_key` are required, `tls_ca_file` replaces the platform's roots rather than adding
  to them, and it declares no proxy or client certificate keys. After `ENCODE USING`, an emitter may
  write `DELAY <whole seconds from 1s to 900s>` for a standard queue or
  `DEDUPLICATION ID <string_expression>` for a `.fifo` queue. Its `write_header` values may be
  `STRING`, an integer type or `BYTES`, sent as `String`, `Number` and `Binary` attributes; read
  `Emitters` → `SQS`.
  For message identity, redelivery routing and event time, read the metadata table in `Ingestors` →
  `SQS`; use its exact field types and `TIMESTAMP AT metadata.sent_at` where appropriate. User
  message attributes remain transport headers, which an ingestor reads as text, so a `Binary`
  attribute that is not UTF-8 does not survive the read.
- `NATS SUBJECT` ingestors use `NO ACK` with a required `QUEUE GROUP` and `INSTANCES`, and
  `BUFFER` or `DROP` quiesce. Write NATS wildcards only in an ingestor's `SUBJECT`, as whole
  tokens with `>` last; a `NATS SUBJECT` emitter uses `MODE NO ACK` and one literal subject.
  Subject names are at most 1,024 UTF-8 bytes and have no whitespace, controls, empty tokens or
  embedded wildcards; these limits are Nervix's declared contract. Check both against the NATS
  sections of `Ingestors` and `Emitters`.
- A `NATS STREAM` ingestor reads a durable pull consumer an operator provisioned:
  `STREAM '<stream>' CONSUMER '<consumer>'` with `MODE ACK SEQUENTIAL` or `MODE ACK PARALLEL`, and
  `SUSPEND`, `BUFFER` or `DROP` quiesce. Nervix creates neither the stream nor the consumer, and it
  refuses a push consumer and one whose acknowledgement policy is not explicit. `SET STREAM` and
  `SET CONSUMER` move it in place, and it continues from the position of the consumer it then
  names. The stream keeps unread messages only as long as its own retention and limits allow, so
  check them before relying on `SUSPEND` across a long pause. Read `Ingestors` → `NATS` for
  redelivery, `MaxRequestBatch`, `MaxRequestExpires` and `AckWait`.
- A `NATS SUBJECT` emitter writes one `ON LOST IN FLIGHT` action after its `MODE NO ACK` retry
  policy. Choose `RESEND`, `ASSUME DELIVERED` or `FAIL` for an uncertain Core NATS write; a
  `NATS STREAM` emitter refuses the clause. Read `Emitters` → `NATS` for the precise outcomes.
- For NATS routing by the actual delivery, use the metadata fields declared in `Ingestors` →
  `NATS`; a wildcard subscription's subject is concrete, and a stream's reply is its acknowledgement
  subject. `NATS SUBJECT` emitters can write `REPLY TO`; read `Emitters` → `NATS` for its value
  rules and retry boundary. Both directions preserve header order and require TLS for `tls://`,
  and a client with `tls_ca_file` trusts only that file, not the platform's roots.
- A `NATS STREAM` emitter publishes to an operator-provisioned `STREAM '<stream>'` and a literal
  `SUBJECT '<subject>'` that stream captures. Use `MODE ACK SEQUENTIAL` or `MODE ACK PARALLEL MAX
  <n>` with an `ACK TIMEOUT` and retry policy. The stream is looked up when the emitter connects,
  and a missing stream, a subject the named stream does not capture, and a login, subject or lookup
  the server refuses make the emitter misconfigured, holding its records until an operator repairs
  the setup; a message above the stream's maximum message size or the server's `max_payload` is
  rejected per record as `destination_limit`. `MESSAGE ID <expression>`
  writes `Nats-Msg-Id` so a retry after a lost PubAck can be deduplicated by JetStream within the
  stream's duplicate window. The emitter's own `Nats-Expected-Stream`, and under `MESSAGE ID` its
  `Nats-Msg-Id`, replace a written header spelled exactly that way. Read `Emitters` → `NATS` for the
  full declaration and guarantee boundary.
- For `PULSAR TOPIC`, read [Ingestors → Pulsar](../../../../docs/src/ingestors.md#pulsar)
  before selecting subscription ownership, creation position, TYPE, instances or a metadata time.
  Keep an existing cursor distinct from its creation policy, and preserve null metadata and
  explicitly present zero values. The manual owns the exact fields, consumer rules and recovery semantics.
  Read [When The Codec Refuses A Payload](../../../../docs/src/ingestors.md#when-the-codec-refuses-a-payload)
  before promising redelivery.
- Read [Emitters → Pulsar](../../../../docs/src/emitters.md#pulsar) before choosing event time,
  delayed delivery or a receipt deadline. Check the subscription type and the broker's timing
  policy before promising a delay.
- Both directions use the [Pulsar client reference](../../../../docs/src/ingestors.md#pulsar-client).
  Verify the topic's qualification, namespace, TLS scheme, credential pairing and secret redaction
  there. Check the generated capability mirror for options that belong to only one direction.
- Nervix creates no Pulsar topic or subscription; a broker whose namespace allows it creates them.
  `DESCRIBE` shows a Pulsar emitter or ingestor as `misconfigured:` when the broker refuses its
  credential or role, when its topic or owned subscription does not exist where the broker creates
  none, and when its `PROVISIONED` subscription does not exist: repair the access or provision the
  entity first. A message above the topic's `maxMessageSize` or beyond its maximum delivery delay
  goes to the emitter's error arms; every other answer, a `NotAllowedError` with another reason
  included, is retried. The `External outcomes` rows of the generated capability mirror list them.
- Every client ingestor is a `CLIENT PRODUCER INGESTOR` whose body is `FROM SCHEMA <schema> MODE
  ACK SEQUENTIAL|ACK PARALLEL MAX <n> ACK TIMEOUT <d> RETRY POLICY BACKOFF <d> MAX <d> ON QUIESCE
  SUSPEND` and nothing else: no external connector client, codec, `DECODE USING`, headers, or `NO ACK`. The
  schema is the exact contract producers declare, including optionality and sensitivity, and a
  paced domain requires its timestamp source. Changing its schema, mode, timestamp, filter, routes
  other than `FLUSH`, or parametrizations ends attached producers. The Rust client may restore a
  producer handle with a fresh attachment after a session gap or relocation only when the domain
  `START` generation and endpoint contract still match; unresolved sent batches remain of unknown
  outcome. A row that fails on a route is offered to that route's error arms, so when it is rethrown
  or no arm handles it, its whole batch fails processing as `rejected`.
- Every client emitter declares `CLIENT CONSUMER EMITTER ... TO SCHEMA <output_schema> MODE ACK SEQUENTIAL|ACK
  PARALLEL MAX <n> ACK TIMEOUT <d> RETRY POLICY BACKOFF <d> MAX <d>`, a required `BATCH` row and
  byte limit, and an explicit `FLUSH` policy. It constructs exactly that schema as native Arrow;
  a sensitive input needs explicit leakage, and a row whose encoded IPC cannot fit alone goes to its
  error arms. They read each failed row's source record as `input` and the constructed record as the
  all-optional `partial_output` of the output schema. There is no external client, codec, header
  operation, or direct `VALUES` body. An attached emitter holds ingestor acknowledgement until the
  application ACKs; a detached emitter releases it earlier. Consumers compete for output and are
  volatile across session or owner loss. The Rust client may restore a matching consumer handle with
  a fresh attachment, but reports the gap before new output and never sends an old delivery
  reference to the replacement. Applications must handle a repeated delivery identity with a fresh
  ACK reference and uncertain ACK confirmation.
- HTTP `EVERY`, Prometheus `EVERY`, and generator `EACH` use domain-logical cadence. HTTP and
  generators run once immediately; Prometheus first runs after one interval. Keep later work on
  the original schedule, coalesce missed periods without a catch-up burst, query Prometheus at the
  due instant, and use a fresh execution snapshot for returned data and generated routes.
- An `HTTP REQUEST` ingestor sends its `METHOD` and `HEADERS` to its client's `endpoint` exactly as
  written, path and query included, so declare one `HTTP CLIENT` for each polled resource; a client
  an `HTTP REQUEST` emitter also uses must name an origin. Keep credentials in `secret.<name>` keys
  read through `CLIENT SECRET`, never in a `HEADERS` literal. A status outside `2xx`, a redirect the
  client does not follow, or a body above `MAX BODY SIZE` (`16MiB` when left out) fails the poll as
  the ingestor's transient error, and the failed instant is not polled again; `204` delivers
  nothing. A `JAQ JSON` or `JAQ CBOR` codec with an `ON INGESTION` program reads each answer value
  by value as it arrives instead: `MAX BODY SIZE` then limits one value, a larger one is a decode
  rejection, the client must set `idle_timeout_ms` for the answer's silences, and `payload.bytes`
  is refused. A `gzip`, `deflate` or `br` response arrives decompressed and without its
  `content-encoding` and `content-length` headers. Read `Ingestors` → `HTTP REQUEST` for the
  request, responses, failures and the shared client keys, and `Emitters` → `HTTP client transport`
  for redirects, proxies and the common TLS trust policy used by polling and emitting.
- Every `PROMETHEUS CLIENT` sets `addr` to the API root, an `http` or `https` URL without a
  query string or fragment, and a positive `timeout_ms`. It sets no key beyond `tls_ca_file` and
  the paired `tls_cert_file` and `tls_key_file`; `CREATE PROMETHEUS CLIENT` refuses any other. It
  follows no redirect and uses no proxy, whatever the environment names, so `addr` names the root
  that answers. It declares no bearer token: authenticate with a client certificate or with Basic
  credentials in the user information of `addr`. Read `Ingestors` → `Prometheus` for the keys and
  the transport.
- A `PROMETHEUS QUERY` ingestor reads at most `MAX BODY SIZE` bytes of each response, written
  between `QUERY` and `EVERY` and `16MiB` when left out. A larger response fails the poll as the
  ingestor's transient error rather than delivering part of it; raise the bound for a query that
  legitimately returns more. Samples enter the graph in batches of at most 1024.
- A `PROMETHEUS QUERY` ingestor delivers one object per sample in the API's own shape,
  `{"metric":{...},"value":...,"timestamp":"..."}`, with `NaN`, `+Inf` and `-Inf` as strings. Labels
  sit under `metric`, which `WIRE JSON` cannot read, so write a JAQ codec such as
  `'{job: .metric.job, value, timestamp}'`, or a `MODE LOOSE` wire schema when no label is needed.
  Use `metadata.query`, `metadata.evaluated_at` and `TIMESTAMP AT metadata.evaluated_at` for the
  query and its evaluation instant. A `matrix`, `scalar` or `string` result or a native histogram
  fails the poll; ask for an instant vector. A failed poll is not sent again, so its instant stays
  a gap in the series. `DESCRIBE INGESTOR` shows a query the API finds invalid, and a `401` or `403`,
  as `misconfigured:`: correct the `QUERY` with `ALTER`, or the access, and the next poll reads. Every
  other failure is its transient error. Read `Ingestors` → `When A Prometheus Poll Fails`.
- Treat Kafka `NO ACK` emitter success as local librdkafka producer-queue admission. Even in
  `ATTACHED` mode, Nervix does not wait for a broker delivery receipt before completing its ACK
  share. `ACK` waits for each record's delivery report, and its `ACK TIMEOUT` replaces the
  client's `delivery.timeout.ms` as the producer's delivery bound. The producer always requests
  every delivery report; `CREATE KAFKA CLIENT` refuses `delivery.report.only.error` as Nervix-owned.
- A `KAFKA TOPIC` emitter's `TIMESTAMP <expression>` is each record's Kafka create time: an exact,
  non-null, non-sensitive `DATETIME`, written as the millisecond that contains it. A time before
  `1970-01-01T00:00:00.001Z` rejects its record through the emitter's error arms. Read `Emitters` →
  `Kafka`.
- Every Sentry emitter references a `SENTRY CLIENT` with a project DSN and a positive `timeout_ms`,
  encodes one event JSON object per record, or per batch through `ON EMITTING BATCH`, and has no
  `write_header` invocation. `DESCRIBE EMITTER` shows a `401`, `403` or `404` of Sentry as
  `misconfigured:`: repair the project or its key, and the held event is sent at the next retry. Read
  `Emitters` → `Sentry outcomes and retries` before changing the client of an emitter that holds one.
- A Redis PUBSUB emitter counts successful publications with zero receivers as
  `published_without_subscribers`; they still satisfy its server-acceptance delivery boundary.
  Read [Connector-declared events](../../../../docs/src/metrics-and-observability.md#connector-declared-events)
  for cumulative totals and inspection-sampled wall rates, and the generated connector capability
  reference for each entity's declared events.
- Every custom WASM guest is built for the current ABI, accepts
  `nervix_process_batch(ptr, size)`, validates that exact range against its reusable buffer,
  defines at most one linear memory and one table, uses only the WebAssembly features
  `WASM Processor Guests` lists (a shared memory, atomics, exception handling or `externref` is
  refused when the node compiles the module), and declares positive `MAX FUEL`, then
  `MAX MEMORY`, then `MAX TABLE ELEMENTS` covering its linked table, immediately after `FILE`. Its
  Rust `nervix-wasm-sdk` `Processor` callbacks return `error_stack::Result<_, GuestError>`;
  follow the `Rust WASM Guest SDK` chapter for the callback contract. Its
  `nervix_dump_state` saves only durable computation state, never buffered input, ACK tokens,
  pending output, timeout handles, or latched error state, and reports a failed save with a
  negative code, after which Nervix keeps the state saved last. It exports the required
  `nervix_state_tables`, `nervix_scan_state_table`, `nervix_delete_state_rows`, and
  `nervix_update_state_rows`, which the SDK's `Processor::state_tables`,
  `Processor::scan_state_table`, `Processor::delete_state_rows`, and
  `Processor::update_state_rows` provide (defaulting to no tables, refusing unknown tables, and
  refusing every change without latching error state); a module missing any of those four exports
  or returning an invalid declaration is refused before commit. A per-branch scan failure during
  `SHOW WASM PROCESSOR ... STATE <table>` is reported by branch fingerprint and typed reason in
  `branch_failures` on the `StateTablePage` without affecting other branches or the live guest.
  `DELETE` and `UPDATE WASM PROCESSOR ... STATE <table>` run between callbacks on the live instance
  without refusing input or discarding `REQUIRED WAIT` work; a guest refusal leaves the branch
  unchanged (`GUEST_REFUSED`) and a guest trap drops the live instance so the next callback
  restores from the newest save (`GUEST_TRAPPED`). Its `nervix_load_state` rejects
  unusable saved state only with the reserved `-7` or `-8` codes; read a WASM failure by its
  `<stage> failed` diagnostic, and treat only `snapshot envelope decoding` and `application state
  restoration` as a verdict on the saved state, which Nervix keeps unless the processor declares
  `ON REJECTED STATE RESET` and thereby spends that lifetime's single recovery attempt. Owner loss
  without a surviving checkpoint of the current state generation, or whose recovery the new owner
  cannot prepare, resets the affected branches; a returning former owner or stale replica never
  restores the state of a replaced generation. A WASM processor acknowledges an input
  once the callback's deliveries succeeded and the guest's state is saved in the owner's memory,
  unless the processor is `DETACHED`, whose input relay fan-out acknowledges upstream. It waits for
  no disk and no replica, as a window or a deduplicator does: the copy to the replicas follows
  within about one `--runtime-state-publication-interval`, one second by default, and the disk
  write within one `RUNTIME_STATE_SNAPSHOT_INTERVAL`, thirty seconds by default. A planned stop,
  restart, move or backup loses no state. Losing the owner loses the changes since the last copy,
  and a process crash without a replica those since the last disk write, although their sources
  were answered and send nothing again; say so when a user picks the replica count or the interval
  of a processor that must not lose state. Newly bootstrapped clusters default
  `RUNTIME_STATE_REPLICA_COUNT` to `1` (`0` remains valid to disable replicas, and existing
  clusters keep their committed value); any stateful unit assigned fewer replicas than requested
  shows `requested_replicas=<n>` in `SHOW CLUSTER STATUS` (and in `ClusterStatus.under_replicated_units`
  and `nervix_placement_under_replicated_units{domain}`). A failed callback, a failed save included, negatively
  acknowledges its inputs, and the guest continues from its newest save. Output leaves before that
  save, so a redelivered input can emit again: the path stays at least once, and a guest that must
  not double-count redelivered input has to recognize it.
- Paced ingestors declare their timestamp source.
- External sensitive values use the required explicit leakage operation.
- Transactions queue only the bound domain's replicated configuration statements. Commit progress
  survives leader failover, while only consecutive model-mutation runs receive atomic
  candidate-graph validation and persistence; `CREATE DOMAIN`, `CREATE USER`, read-only, and
  session/client-local commands remain outside. Placement changes that move running owners use an
  effective `ENTITY_PAUSE`, and `COMMIT` also reports the total planned relocations.
- Interdependent schema evolution is one transaction, preserves ALTER operation order, and includes
  all wire schema, internal schema, codec, and dependent-node mutations needed by the new graph.
  Expect it to recreate the runtime state laid out by the altered schemas, such as deduplicator
  keys, windows, materialized records, and WASM guest state; domain-owned Kafka offsets and node
  metric summaries carry over.
- Model-alteration entity holds, domain pauses, and memory-pressure quiescing consult the
  ingestor's mode. Planned drain, placement relocation, and explicit `RELOCATE` ignore that mode:
  they stop new intake only for moved ingestors, drain already admitted ACK work, then switch
  ownership. Graceful shutdown ignores it too: after moving what it can, the terminating node stops
  intake on all of its ingestors and completes already admitted work in place, even when no
  replacement node exists. Stop and drop terminate the ingestor session; unexpected owner loss uses
  immediate failover. Do not emit `PAUSE` or `RESUME` syntax.
- `RELOCATE <selection> ONTO NODE <node_id> FOLLOW PREFERENCES | IGNORE PREFERENCES [FOR <kind>
  <name> ...];` moves a selected subgraph onto a named cluster node as one atomic gated handoff.
  The selection is a kind-qualified list or a `FROM ... TO ...` corridor, `REQUIRE COLOCATION`
  groups always move whole, and the statement is immediate, non-transaction content that is
  mutually exclusive with model changes and `DRAIN NODE` in the same domain. It is a one-time move,
  not a pin.
- External entities and resource contents are provisioned before the graph is started.

## Verification and troubleshooting

For a diagnostic node's lock findings, read
[Data-Plane Concurrency](https://docs.nervix.io/data-plane-concurrency.html#diagnostic-deadlock-detection).
Use the local `nervix-deadlock-report inspect`, `triage`, and `qualify` commands on retained
artifacts. A potential cycle requires an explicit source-based correction or infeasibility review
with a retained regression. Preserve the original whole-process evidence: filtered exports cannot
qualify its run. Combine qualification with the actual process outcome and the detector's stated
coverage limits, including requested-read historical edges and untracked async synchronization.

Choose checks relevant to the configured graph:

- `SHOW CREATE <kind> <name>;` confirms the stored canonical definition.
- `DESCRIBE RELAY <relay>;` reports the relay owner and optional materialized-state replicas, or
  one owner line per partition of a partitioned relay;
  `DESCRIBE RELAY <relay> WHERE (...);` is owner-authoritative for branch state and names
  the key's partition and its owner.
- `SHOW RELAY <relay> MATERIALIZED STATE record [WHERE <condition>] [LIMIT <n> [AFTER '<token>']] [FORMAT TEXT|JSON];`
  and `SHOW <DEDUPLICATOR|REORDERER|CORRELATOR|WINDOW PROCESSOR|INFERENCER|WASM PROCESSOR> <name> STATE <table> [WHERE <condition>] ...;`
  inspect one flat state table (`record`, `keys`, `pending`, `left`/`right`, `rows`/`header`/`accumulators`,
  `header`/`state`, or `header`/guest-declared tables for a WASM processor) with optional `WHERE`
  filtering over `partition` (`U32`), `branch.<field>`, and `state.<column>`, masking `SENSITIVE`
  payload fields, branch-key fields, and guest-declared sensitive state columns in returned rows.
- `DELETE DEDUPLICATOR <name> STATE keys [WHERE <condition>] [CANCEL AFTER <duration>];`,
  `DELETE RELAY <name> MATERIALIZED STATE record [WHERE <condition>] [CANCEL AFTER <duration>];`,
  `DELETE INFERENCER <name> STATE state [WHERE <condition>] [CANCEL AFTER <duration>];`,
  and `DELETE WASM PROCESSOR <name> STATE <table> [WHERE <condition>] [CANCEL AFTER <duration>];`
  remove the rows the same condition lists in a `SHOW`. For an inferencer, deleting a branch's
  carried record resets it so its next accepted message starts from `INITIALIZE`; for a WASM
  processor, the guest applies the deletion between callbacks without refusing input. Check the
  reply per partition, and run the `SHOW` again to see what a cancelled or failed statement left.
- `UPDATE RELAY <name> MATERIALIZED STATE record SET <field> = <expression>[, ...] [WHERE <condition>] [CANCEL AFTER <duration>];`,
  `UPDATE INFERENCER <name> STATE state SET <field> = <expression>[, ...] [WHERE <condition>] [CANCEL AFTER <duration>];`,
  and `UPDATE WASM PROCESSOR <name> STATE <table> SET <field> = <expression>[, ...] [WHERE <condition>] [CANCEL AFTER <duration>];`
  correct fields of the records the condition selects. An expression reads `state.<field>`,
  `branch.<field>` and constants. The rules for types, `OPTIONAL` and `SENSITIVE` fields are those of a
  route's `SET`, and functions must be deterministic (for an inferencer, results keep exact `F32`
  bits and declared shapes, and unadorned numeric literals take `F32`). A branch key field and the
  watermarks cannot be set, `header` stays read-only, and WASM tables require `allows_delete` or
  `allows_update`. Look at the values with a `SHOW` before
  you repeat an `UPDATE` whose answer was lost: no client sends it again by itself, because a
  second `SET quota = state.quota + 1` raises a quota twice.
- `SHOW WASM PROCESSOR <processor> STATE header [WHERE <condition>] [LIMIT <n> [AFTER '<token>']] [FORMAT TEXT|JSON];`
  reads guest-state lifetimes, revisions, replica progress, state byte sizes, and recorded
  recoveries; `SHOW WASM PROCESSOR <processor> STATE <table> ...;` scans a guest-declared state
  table on scratch instances restored from each branch's newest save in memory, redacting columns
  the guest declared `SENSITIVE` and reporting any per-branch scan failure in `branch_failures`
  without interrupting other branches or live processing.
- `DESCRIBE INGESTOR`, `DESCRIBE JUNCTION`, other processor-specific `DESCRIBE` commands, and
  `DESCRIBE EMITTER` inspect runtime state and edge metrics. `SHOW INGESTORS;` lists every ingestor
  with the connector and entity it reads (`from=<CONNECTOR> <ENTITY>`), its owner and state, and a
  client ingestor's admission, producers, outstanding batches and bytes, and admitted batches. A
  client emitter's description also counts active and forwarded consumers and retained output,
  incomplete application batches, retries, ACKs and rejections.
- Read `Ingestors` and `Emitters` for the `SHOW INGESTORS`, `SHOW EMITTERS` and `DESCRIBE`
  inspection contracts, including effective options versus canonical `SHOW CREATE` configuration.
- `DESCRIBE EMITTER` also reports connector publish/commit attempts and wall durations under
  `destination:`. Read `Metrics And Observability` → `Connector Interactions` for the bounded
  outcomes, registered-at-zero children and process-local history. These attempts are separate
  from edge counters, which count each delivered record once.
- The observability server's `/metrics` endpoint reports raw graph-edge counters and histograms,
  including batch-size resolution for tuning collection and flush boundaries. Read `Metrics And
  Observability` for the current histogram buckets. The endpoint also reports
  `nervix_branches` per domain, parametrizer, and physical node, plus
  `nervix_branch_evictions_total` split by `reason="lru"` or `reason="ttl"`, and
  `nervix_window_dropped_rows_total` for the rows that went with a removed branch's window.
- A server error, negative acknowledgement or log names a branch as `branch <fingerprint>`
  or `unparametrized`, never by key values. Match the fingerprint to the one
  `SHOW WASM PROCESSOR <processor> STATE` and `DESCRIBE BACKUP` print, and read key values from a
  subscription, which masks `SENSITIVE` key fields.
- `DESCRIBE RESOURCE` confirms uploads and reports `latest`, the completed version `VERSION LATEST`
  would bind now; `SHOW CREATE` shows the version each existing binding stores.
- `BACKUP CLUSTER TO '<file>';` or `BACKUP DOMAIN [<name>] TO '<file>' [WITHOUT RESOURCES]
  [WITHOUT STATE | WITHOUT PAUSE | TIMEOUT <duration>];` writes an archive on the client's machine,
  sent alone from `nervix-cli`, a native client, or the web console, which saves it as a verified
  browser download. A normal backup quiesces each running domain
  before capturing WASM guest state, Kafka domain source offsets, branch lifecycle, fresh
  materialized relay generations, deduplicator keys and the rows windows retain. A backup is
  refused while a node that owns the domain's state is down or no node can host part of it, and a
  normal backup also while a node that runs its work is; send it again once the node is back,
  failover has moved its work, or a node is uncordoned.
  Materialized capture also refuses insufficient overlapping bulk memory; release competing bulk
  work and send a fresh backup rather than extending `TIMEOUT`. Read the backup chapter's capacity
  failures before sizing or retrying a capture.
  `WITHOUT PAUSE` reads the state each branch published last, a WASM guest's newest save included,
  while execution continues, and reads the domain again when a statement, a move or a failover
  changed it meanwhile. A domain that keeps changing for the cluster's `DOMAIN_DRAIN_TIMEOUT`, 30
  seconds by default, fails such a backup, which names the last change; send it once the changes are
  done, or send a normal backup. While a partition count changes, an archive taken `WITHOUT PAUSE`
  can lack a branch that is on its way between two nodes. A normal backup holds it.
  `WITHOUT STATE` captures only configuration.
  `DESCRIBE BACKUP '<file>';` verifies one offline in `nervix-cli` and inventories
  its state, domains, users, and resource versions. Treat an archive as a secret. Kafka offset and
  branch lifecycle sections stream within the 32 MiB bulk budget up to the 64 MiB record limit;
  their conversion is charged to the node's `restore_metadata` grant, sized below.
- `RESTORE CLUSTER FROM '<file>' [RESUME] [ON EXISTING USER FAIL | SKIP | REPLACE] [DRY RUN]
  [WITHOUT STATE | WITHOUT SOURCE OFFSETS];` or
  `RESTORE DOMAIN <name> [AS <new_name>] FROM '<file>' [RESUME] [DRY RUN]
  [WITHOUT STATE | WITHOUT SOURCE OFFSETS];` recreates users, domains,
  resource versions under their archived numbers, models, and compatible runtime state from an archive, sent alone from
  `nervix-cli`, a native client, or the web console's Backups dialog, which streams an archive file
  you choose. The default leaves restored domains stopped. `RESUME` makes them
  running at the archived start generation and clock mapping after complete publication, preserving
  materialized rows, deduplicator keys and windows. Paced mappings project downtime; normal `START`
  establishes a new generation and clears materialized state. Restored deduplicator keys expire at
  their archived first sighting plus `MAX TIME`; a window whose model or branch incarnation changed
  starts empty, as does a deduplicator branch whose incarnation changed, and the restore warns about
  it. A window confirms each row as it admits it, so a
  Kafka ingestor restored with its offsets reads none of a quiesced cut's retained rows again; a
  window restored from a `WITHOUT PAUSE` archive continues without the rows it confirmed after its
  copy, and the restore reports it. `START` remains blocked until the complete state installation
  succeeds, including after a failed restore or restart. A domain name that exists is
  refused, so copy a domain with `AS`. An archived branch key that is not a key of the branch its
  restored entity declares refuses the restore before anything changes, naming the section, entry
  and field. A fresh cluster already has its bootstrap user, so a cluster
  restore there needs `ON EXISTING USER SKIP` or `REPLACE`. Run `DRY RUN` first to see the plan and
  each domain's impact report without changing anything.
  Failed unpublished checkpoint data is reclaimed on every node while the failed target's
  `START` gate stays closed. The same maintenance also reclaims restored chunks made unreachable
  by resumed checkpoints, module rebinding or entity removal; existing snapshot readers can
  retain their disk data.
  Size the server's `--restore-staging-max-bytes` or `NERVIX_RESTORE_STAGING_MAX_BYTES` allowance
  for all concurrent unpublished checkpoints on that node; it defaults to the smaller of `128GiB`
  and the node database's volume, a larger value refuses the node's start, and it counts keys and
  values, including incomplete chunks. It is separate from archive-file staging and does not bound
  snapshot retention or filesystem overhead. Observe `nervix_restore_staging_bytes`,
  `nervix_restore_staging_limit_bytes` and `nervix_restore_staging_reclaimed_bytes_total` at
  `/metrics`, and the staged restore archives a node still retains as
  `nervix_restore_archive_bytes`; the backup chapter distinguishes logical usage from SST allocation
  and says when a node releases a restore's archive. Recover an uncertain restore under its
  original execution reference. Read [Backup And Restore](https://docs.nervix.io/backup-and-restore.html)
  for recovery through the CLI or a fresh sign-in after an account's password was replaced.
  After a terminal failed restore, restore into a fresh target name.
  Restore metadata preparation has a separate per-node `restore_metadata` memory grant, defaulting
  to 2 GiB and admitted before decoding or planning. Native lifecycle, Kafka, deduplicator and
  window checkpoints are converted on disk and sent in 64 KiB chunks with a fixed 2 MiB bulk
  I/O grant per operation, so a keyspace or window larger than the 32 MiB bulk budget restores; a
  deduplicator conversion also charges its resident keyspace to `restore_metadata` while it runs.
  Observe `nervix_execution_memory_reserved_bytes` by class; database and runtime `START` memory
  have separate owners. The backup chapter documents record limits and preparation sizing.
  Decoded materialized snapshots use the independent `state_read` class through installation or
  source evaluation and dispatch. Materialized generators retain unchanged remote generations in
  `state_read_cache` class, whose capacity equals the relay budget, 192 MiB by default. A full
  cache reads the complete generation without retaining it or waiting for cache space. Include
  both read pools in node sizing: the default execution pools total 2,723 MiB, checked at startup.
- `SHOW UDFS`, `DESCRIBE UDF <name>`, and `SHOW CREATE UDF <name>` inspect trusted Roto functions.
  Creation itself is the test gate: a rejecting Roto `test` block prevents persistence.
- `SHOW PLACEMENTS`, `DESCRIBE PLACEMENT <name>`, `SHOW CREATE PLACEMENT <name>`, and
  `DESCRIBE DOMAIN` inspect placement coverage, hop classes, effective policies, exact unit
  groups, their hosts, and domain-wide scope, and for a node rule its selector, the nodes it
  matches, each unit's satisfaction and the units violating or waiting for it.
- `DESCRIBE DOMAIN;` also shows what is planned for each graph node under `memory plan:`, and under
  `memory now:` what it holds on every server, whichever node answers.
- `DESCRIBE RELOCATION ...;` shows the unit, quiesce level, gated relays, corridor coverage, and
  unsatisfied preferences a `RELOCATE` with the same clauses would execute, without moving
  anything.
- `LOOKUP <hash_map> KEY '<key>';` checks a loaded lookup.
- `CREATE SUBSCRIPTION ...` checks live relay output without modifying the graph. A subscription
  ends when its relay is redefined or removed, and no client reopens it on its own, even after a
  reconnect; create it again under the same name to read the current definition. In the web console
  the tab turns ended and its resubscribe button does this.
- `nervix-cli --domain <domain> subscribe <name> <relay>` streams subscription rows to a shell.
- `ATTACH DOMAIN CLOCK;` shows the active domain's `START` generation and clock state, including a
  paced domain's committed origin, UTC anchor, and rate, then reports each state change and newest
  accepted tick until `DETACH DOMAIN CLOCK;`. Use it when paced ingestion rejects `TIMESTAMP AT`
  values: the mapping and tick frontier show which logical centers the admission window has reached.
  A node that is still starting answers it once it has installed the committed domains, so a
  `does not exist` refusal means the cluster has no such domain, not that the node restarted.
- `nervix-cli --domain <domain> domain-clock` follows that clock from a shell until Ctrl-C, or until
  the server ends the attachment, printing the attach reply, state changes, and tick lines.
- When a clock loses its owner, first check cluster leadership and the domain's status. A refused
  clock move waits for the event that lets the leader try again. See
  [Domain Clock](../../../../docs/src/domain-clock.md) for authority recovery and progress delivery.
- A host using the shared C binding executes attach and detach through `nx_session_execute`, reads
  the clock the attach reported, generation and paced mapping included, with
  `nx_session_domain_clock` before it uses a tick, and reads later states and ticks with
  `nx_session_next_clock_event`. The clock's projections give the logical time, the wait until a
  logical target, and the `TIMESTAMP AT` values the ingestor admits.
- `SHOW CLUSTER STATUS;` checks cluster topology before diagnosing a graph as unavailable. Follow
  [the membership status contract](https://docs.nervix.io/consensus-storage-and-replication.html#follower-catch-up-and-learner-promotion)
  when deciding whether an observed voter list has converged; a joint configuration's union is
  insufficient. A `[schedule]` row with `move=<id> move_kind=planned move_phase=…` names a recorded
  move that is still running; read
  [The Record Of A Move](../../../../docs/src/control-plane.md#the-record-of-a-move) before treating
  its held traffic or its `state_recovery=reset` as a fault.
- Its `[graphs]` section says which revision's graphs the answering node has loaded.
  `loaded_revision=none` means that this node runs no graph, for example after an upgrade to a
  version that refuses a stored one; `[warnings]` then names the domain and the reason. Ask the node
  in question itself. [The Registry View](../../../../docs/src/control-plane.md#the-registry-view)
  says what the other nodes do meanwhile and what repairs it.
- For the public identity that `DESCRIBE CLUSTER;` reports, read
  [Permanent Cluster Identity](../../../../docs/src/node-settings.md#permanent-cluster-identity).
  Read [What A Restore Recreates](../../../../docs/src/backup-and-restore.md#what-a-restore-recreates)
  before using a backup's source UUID to interpret recovery or cloning.
- `DESCRIBE CLUSTER;` lists the prerequisites every live node brings and the nodes whose Raft
  heartbeat, gossip interval or clock-skew tolerance differs from the leader's, what each live node's
  graphs hold and how much room is left as that node reads it when asked, then each node's committed
  record: the memories of its server, its detected properties and its tags. Read
  [The Node Record](../../../../docs/src/node-settings.md#the-node-record) for what each property
  means and how tags are given. A node refused as it
  joins, or by its startup checks, names the setting and both values; read
  [Node Settings](https://docs.nervix.io/node-settings.html) directly for the rules, which is
  outside the curated Plexus index.
- `SHOW OPERATIONS;` lists every operation that waits with no time limit, a `STOP` or a `SYNC`, with
  the id that ends it: `CANCEL '<id>';` calls either off, and `ENFORCE '<id>';` forces a `STOP`
  through. A `DELETE ... STATE` or `UPDATE ... STATE` that waits is not listed: Ctrl-C in the CLI,
  the end of its session or its `CANCEL AFTER <duration>` ends it. Write one when a host library or
  the web console sends the statement, which cannot end it otherwise.
- `SHOW TRANSACTIONS;` checks open/committing progress and retained commit, revert, failure, or
  expiry outcomes.
- Recover an interrupted command under its original execution reference. A transaction's state
  alone does not establish that command's outcome; follow `Client Session Protocol` → `Exact Recovery`.

For a parse error, follow the reported expected token and compare clause order with the relevant
public example. For an MQTT QoS, session or mode pairing refusal, use the underlined token and the
connector's Ingestors or Emitters section to choose an accepted value or quiesce mode.
For a validation error, trace exact types, declaration order, domain ownership,
branch compatibility, construction completeness, and connector capabilities. For missing data,
check domain lifecycle, source offsets, timestamps, filters, branch keys, route filters, flush
boundaries, input collection boundaries, and external entity provisioning in that order.

Runtime events and report-bearing log fields show the owning operation followed by its cause
chain. Read the deepest cause together with the node or clock context when diagnosing cadence,
partition inspection, relay delivery, checkpoint, or error-route failures. A failed error-route
dispatch includes the same report chain in its runtime event and negative acknowledgement;
the configured error arms and retry classification still determine recovery.
