---
name: plexus
description: Design, author, explain, review, and troubleshoot Nervix configurations written in Plexus. Use for parametrization and branch keys, unparametrized processing, domains, schemas, codecs, relays, resources, clients, ingestors, processors, emitters, placement policies, lookups, Roto UDFs, subscriptions, lifecycle commands, and complete Nervix streaming graphs. Produce current, valid Plexus and identify required external provisioning.
license: FCL-1.0-ALv2
---

# Configure Nervix with Plexus

Use Plexus, the Nervix graph definition language, to turn a user's streaming requirements into an explicit, deployable Nervix graph. Open the public
[Nervix Plexus documentation index](https://docs.nervix.io/llms.txt), then read the linked Markdown
needed for the request. Treat that versioned documentation as the authority; never reconstruct
clause order or connector options from memory.

For keyed processing, open the Relay chapter in the selected documentation version and follow its
Parametrization link. It defines the vocabulary and the lifecycle. Use the Ingestors, Runtime
Nodes and Emitters manuals for the clauses that apply at each boundary.

For Plexus connector choices, read [Connector Capabilities](https://docs.nervix.io/connector-capabilities.md)
alongside the entity's Ingestors or Emitters section. Its generated tables show modes, option
requirements, metadata types, each side's header model, batching, buffer bounds, network waits and
the reasons ingest and emit differ. Read `Plexus Overview` → `Statement catalog` for connector and
entity heads, kind-preserving alterations, and name-based inspection. Choose the complete declared
pair before assembling its body, including when its connector has one entity. Read headers the way
the ingestor's model records them, such as
lowercase HTTP field names, and on an emitter that keeps one value per header name write each literal
header name once: a repeated literal name is refused when the statement is validated.
For outbound WebSockets, read the `WEBSOCKETS CONNECTION` section of Ingestors for literal upgrade
headers, subprotocol offers, response-header reads, frame metadata and the closed client CONFIG key
set, including idle deadlines after a delayed host handoff, the trust roots `tls_ca_file` adds to,
peer Close diagnostics during signaling, which refusals and closes are shown as `misconfigured:` and
how inspection redacts an endpoint. Offer
subprotocols only through `HEADERS { 'sec-websocket-protocol' = '...' }`, and expect the peer to
select one of them: any other answer fails the connection.
Write `ON LOST IN FLIGHT RESEND`, `ASSUME DELIVERED` or `FAIL` after the retry policy of every
ClickHouse table emitter. The action handles the rows of one insert whose upload starts and whose
answer is then lost. Match each `VALUES` expression to its ClickHouse column type. For a `U32`
column that receives text, write `PARSE::<U32>(input.code)`.
[ClickHouse emitters](../../../docs/src/emitters.md#clickhouse) describes the actions, the replies
that reject rows, and the client connection settings.
`DESCRIBE CLIENT <name>` shows configured values and defaults by block.
`SHOW CREATE CLIENT <name>` preserves authored blocks. Both redact secrets. Put shared settings
in `CONFIG` and use-specific settings in the sibling block the connector declares.
For changes to individual client settings, follow
[Altering client settings](../../../docs/src/plexus-overview.md#altering-client-settings).

For delivery durations and direct-value mappings, follow the Ingestors delivery-mode and Emitters
direct-value sections. Nervix validates the entity's declared limits and exact mapping types at
`CREATE` and `ALTER`; correct a refused declaration before starting the domain.
For statement heads, endpoint and codec kinds, addressing and input acknowledgement, read
`Plexus Overview` → `Statement catalog`, `Schemas And Codecs` → `Codecs` and the processor or
emitter input synopsis. Select the full kinded head before assembling its body; use only the
alteration operations that the owning chapter supports.
For a domain address that Prometheus can scrape, use `CREATE PROMETHEUS ENDPOINT <name> ON <vhost>
PATH '<path>'`. Declare the VHOST in the same domain. Each running node answers the address, and
it serves an empty response until measurements are registered. See [Domain Prometheus
endpoints](../../../docs/src/metrics-and-observability.md#domain-prometheus-endpoints).
For MQTT ingestors, read [Ingestors → MQTT](../../../docs/src/ingestors.md#mqtt) for the session/QoS/mode
pairings and the broker's shared-subscription requirement, including with one instance. Read its
session and identity rules before sharing a client between entities or promising recovery after an
owner change. Its acknowledgement section explains the MQTT Receive Maximum, keep-alive during a slow graph,
and the broker policies that govern unread QoS 0 publishes.
For MQTT retained publication, typed publish properties and user-property headers, read
[Emitters → MQTT](../../../docs/src/emitters.md#mqtt) for their exact types, limits and retry contract.
For an MQTT broker refusal, check the outcome tables in the MQTT sections for the affected ingestor or
emitter before changing the record, the broker settings or the retry policy.
For Pulsar topic names, subscription ownership, creation position, startup readiness, `TYPE` and
instances, read [Ingestors → Pulsar](../../../docs/src/ingestors.md#pulsar). Its client
reference owns the shared authentication and TLS keys, and its metadata table owns message identity,
keys, redelivery and event-time windows. Choose
`TIMESTAMP AT metadata.event_time` or `TIMESTAMP AT metadata.publish_time` deliberately: an absent
event time stays null, while an explicit epoch time is preserved.
For Pulsar receipt deadlines, event times and delayed delivery, read
[Emitters → Pulsar](../../../docs/src/emitters.md#pulsar). Check the generated capability mirror
before carrying an option from one direction to the other.

For NATS consumption, choose `NATS SUBJECT INGESTOR` for a Core NATS queue subscription, which
reads in `MODE NO ACK` with a required `QUEUE GROUP` and `INSTANCES` and never sees what is
published while it is not subscribed, or `NATS STREAM INGESTOR` for a JetStream stream and durable
pull consumer an operator provisioned, which acknowledges each delivery. Give the STREAM
ingestor's client a positive `max_pull_bytes` in its `INGESTOR` block. Read
[Ingestors → NATS](../../../docs/src/ingestors.md#nats) for the client's authentication and TLS
keys, the consumer checks, the pull byte limit, redelivery and what a stream keeps.
For an alteration that pauses a push ingestor, read
[Quiesce Modes](../../../docs/src/ingestors.md#quiesce-modes).
A graph-only change can reuse its subscription or socket on the same node when the original
listener has no rate limit. A change that needs a new subscription closes the old one first,
so check whether the source retains input while neither listener is connected.
For NATS publication, choose `NATS SUBJECT EMITTER` with `MODE NO ACK` and a required
`ON LOST IN FLIGHT` action after its retry policy for Core NATS. Choose `RESEND`,
`ASSUME DELIVERED` or `FAIL`. Choose `NATS STREAM EMITTER` with a provisioned `STREAM`, a literal
`SUBJECT` captured by that stream, and `MODE ACK SEQUENTIAL` or `MODE ACK PARALLEL MAX <n>` for a
JetStream PubAck. The stream emitter refuses `ON LOST IN FLIGHT` and may set
`MESSAGE ID <expression>`, which JetStream deduplicates across retries within the stream's
duplicate window. Read [Emitters → NATS](../../../docs/src/emitters.md#nats) for both
entities' complete clause order, failure outcomes and retry boundary.

For RabbitMQ consumption, read [Ingestors → RabbitMQ](../../../docs/src/ingestors.md#rabbitmq)
before choosing a mode: consumer prefetch and per-delivery settlement differ from publisher
confirms. Follow its metadata, sorted-header, recovery and shared client sections.
For RabbitMQ publication, read [Emitters → RabbitMQ](../../../docs/src/emitters.md#rabbitmq) for
the queue/default-exchange and named-exchange choices, `MANDATORY`, persistence, exact AMQP
`PROPERTIES` types and envelope alterations. Do not promise consumer completion from a publisher
confirm or message durability from routing alone. Provision the queue or the exchange and the user's
permissions first: while the broker has no such queue or exchange, or refuses the login or the access,
`DESCRIBE INGESTOR` and `DESCRIBE EMITTER` show it as `misconfigured:`.

For connector-specific event counts, including Redis publishes with no subscribers, read
[Connector-declared events](../../../docs/src/metrics-and-observability.md#connector-declared-events)
and the entity's generated capability reference before interpreting delivery.
For connector calls waiting on a node, read
[Node Settings → Execution Capabilities](../../../docs/src/node-settings.md#execution-capabilities)
before interpreting the blocking capacity in `DESCRIBE CLUSTER`.
`DESCRIBE CLUSTER` and `SHOW NODES` show each live node's `held memory`: the total its graphs hold
and a line per kind of holder, read from that node when the command asks it; the lines overlap where
holders share a batch and need not add up to the total. The `memory room:` line beneath it is how much
more memory the node can take now and what limits it: Data, the RAM available on the server or a
control group, such as its container's. File cache counts as room, `(incomplete)` means that a limit
could not be read, and nothing is reserved. Read
[How Much Room A Server Has](../../../docs/src/sizing.md#how-much-room-a-server-has),
[Reading DESCRIBE CLUSTER During A Roll](../../../docs/src/sizing.md#reading-describe-cluster-during-a-roll)
and [Metrics And Observability](../../../docs/src/metrics-and-observability.md) before judging how
full a node is from them. `COMMIT` warns with `the memory planned for this change does not fit` when a
server has less room than a change could need. The change was made: name the graph nodes the warning
lists, what each figure comes from and the limit to lower, as
[When Nervix Warns](../../../docs/src/memory-planning.md#when-nervix-warns) explains.
`DESCRIBE TRANSACTION` shows the same plan before the commit and `DESCRIBE DOMAIN` that of the whole
graph, with every sum behind it. Below the plan, `memory now:` says what each graph node holds on all
servers, beside what is planned for it and beside the limit its statement sets. A figure that reads `at
least` misses something: name the buffer that is `not measured` or the server that is `not known`, and
never read either as zero. Lines of graph nodes that share memory need not add up, as [Read What A Graph
Holds](../../../docs/src/memory-planning.md#read-what-a-graph-holds) explains. `physical memory:` lists the
server's RAM and its GPUs, each by a permanent identity; a listed GPU is not proof that a model can run on
it.
Read a connector's configured limit with its unit and owner. A Pulsar receive queue is limited in
messages per topic-partition consumer. Emitters using the same database client on one server share
its pool. Use the measured byte subtotal to describe current memory use.
Use `DESCRIBE INGESTOR` and `DESCRIBE EMITTER` for one connector's details. In a scrape, check each
limit's `unit` and `scope` and read the matching owner metric before interpreting its value.

For applications submitting Plexus, use [Client Libraries](../../../docs/src/client-libraries.md)
to select the host guide; Python programs follow [Python Client Library](../../../docs/src/client-library-python.md),
Java and JVM programs follow [JVM Client Library](../../../docs/src/client-library-jvm.md),
Ruby applications follow [Ruby Client Library](../../../docs/src/client-library-ruby.md),
and C and C++ programs follow [C And C++ Client Library](../../../docs/src/client-library-c.md).
Read its execution, clock and endpoint sections before choosing application-side lifecycle handling.
For using the authenticated producer identity in arrival filters and routes, read
[Client Ingestors](../../../docs/src/ingestors.md#client-ingestors) before choosing metadata fields.
For typed state inspection in Python, Ruby or JVM applications, read that host guide's
`Inspect Materialized State` section for page/refusal metadata, opaque continuation and retained
schema/frame lifetimes before suggesting application code.
For a runnable paced graph and its Rust or Python application, read
[Paced Simulation Drivers](../../../docs/src/paced-simulation-drivers.md) for generation changes,
deliberate rejection inputs, application effects and the final drain before suggesting driver options.

For deduplicator keys and retained window state, read [Runtime Nodes → Inspect Remembered Keys](../../../docs/src/processors.md#inspect-remembered-keys)
and [Inspect Retained Window State](../../../docs/src/processors.md#inspect-retained-window-state).
Follow those sections for sensitive argument projection, branch selectors, paging and the distinction
between retained rows and window metadata; use each processor's `DESCRIBE` for a count summary.
Deduplicator state shows the fields of the named key schema in schema order. The last column is the
first-seen time, named `seen_at` or its first free numbered suffix when a key field already uses it.
For inspections while partitions change, also read [Relay → Changing the partition count](../../../docs/src/relay.md#changing-the-partition-count)
before interpreting a key's partition or retrying a raced inspection.
For carried inference state, read [Runtime Nodes → Inspect Carried Inference State](../../../docs/src/processors.md#inspect-carried-inference-state)
before selecting branches, paging `state` rows, interpreting checkpoint progress or deciding
whether a state field's values are visible. Use the shared typed inspection surface in native clients.

For sequence preparation, follow the
[Generators walkthrough](../../../docs/src/quickstart-generators.md#shape-a-sequence-for-a-matrix).
Choose a named list function with the right operands, including the two-list or scalar form
of arithmetic. Check shape, type, nulls and errors in
[Expression Functions](../../../docs/src/filter-map-functions.md#array-and-vector-functions).

For interactive authoring, the [CLI](https://docs.nervix.io/client-tools-cli.html) and
[web console](https://docs.nervix.io/client-tools-web-console.html) use the same server completion
contract. Refer users to those chapters for cursor edits, transaction-aware candidates, codec and
relay candidates narrowed to what the statement can accept, and completion status messages, and
completing multi-word creation heads. For connector expression
completion, including filters, ALTER constructions, metadata fields and
entity-specific header functions, and for the collection aggregates a window route's bound admits,
follow the CLI's Completion section.
For live subscription, clock and notice output while editing, and terminal omission notices,
follow the CLI's [Asynchronous Output](../../../docs/src/client-tools-cli.md#asynchronous-output)
section.
For native client deadlines, reconnect pacing and retention, read the CLI's
[Connection Capabilities](../../../docs/src/client-tools-cli.md#connection-capabilities).
For a command waiting on an election or on the serving leader's write lease, read
[Leader Discovery, Redirect, And Reconnect](../../../docs/src/client-session-protocol.md#leader-discovery-redirect-and-reconnect)
before tuning retry delays.
For VM admission/cache limits, WASM engine resources and connector-host cadences, read
[Engine And Connector Host Capabilities](../../../docs/src/node-settings.md#engine-and-connector-host-capabilities).
Keep external-system timing and pool choices in the connector's declared client configuration.
For secure CLI connections and console leader redirects, follow those chapters' connection
sections and [Native session TLS](../../../docs/src/installation-cargo.md#native-session-tls).
For topology notices while the browser reconnects, see
[Opening The Console](../../../docs/src/client-tools-web-console.md#opening-the-console).
For scripted CLI use, read [Modes](../../../docs/src/client-tools-cli.md#modes) and
[Exit Status](../../../docs/src/client-tools-cli.md#exit-status) for completion JSON, transaction
inspection JSON, event output and partial drain outcomes. For browser access and transaction
commits, read [Signing In](../../../docs/src/client-tools-web-console.md#signing-in) and
[Inspecting a transaction](../../../docs/src/client-tools-web-console.md#inspecting-a-transaction).
Read [Layout](../../../docs/src/client-tools-web-console.md#layout) before interpreting footer totals.
Listener certificates are node provisioning, configured outside Plexus statements.
For TLS algorithm choices, read [Cryptography](../../../docs/src/cryptography.md#outward-tls-policy):
use ordered string lists with `ALTER CLUSTER SET OUTWARD_TLS_CIPHER_SUITES = ('fips'),
OUTWARD_TLS_KEY_EXCHANGE_GROUPS = ('fips');`. Read that chapter before choosing exact names or aliases,
changing both lists, or promising which connector handshakes are governed. The interconnect keeps
its fixed provider; existing connections retain their negotiation and connector trust/identity
remain with their declared client keys.
For backend validation claims, follow the chapter's backend-status guidance. For licensing
document signatures, read [ML-DSA-65 Signing And Licensing Keys](../../../docs/src/cryptography.md#ml-dsa-65-signing-and-licensing-keys).
For cluster continuity and public identity inspection, read
[Node Settings → Permanent Cluster Identity](../../../docs/src/node-settings.md#permanent-cluster-identity).
For node tags and detected properties, read [Selecting Nodes](../../../docs/src/placement.md#selecting-nodes)
and [Node Selectors](../../../docs/src/filter-map-functions.md#node-selectors). Use `SHOW NODES WHERE ...`
to preview the selector against the committed node records and `FORMAT JSON` for scripts.
To keep work on chosen cluster nodes, read [Node Rules](../../../docs/src/placement.md#node-rules):
`CREATE PLACEMENT <name> FOR <runtime_node> [, ...] | DOMAIN WIDE` with `REQUIRE NODES WHERE`,
`PREFER NODES WHERE` or `ANY NODE`. Preview the selector with `SHOW NODES WHERE` first. A running
domain refuses a rule an executing unit would break, and a stopped domain's `START` waits while a
unit has no admitted node, so tell the user which node must carry the tag.
For what licensing grants, what a cluster without a license may do and how to obtain a license,
read [Licensing](../../../docs/src/licensing.md); licensing never limits nodes or domains.
For activation, refresh, `ROTATE LICENSE CLUSTER KEY`, `RELEASE LICENSE`, `DESCRIBE LICENSE`,
effective policy, capabilities and credential handling, read
[Node Settings → Cluster Licensing](../../../docs/src/node-settings.md#cluster-licensing) and
[Licensing Metrics](../../../docs/src/metrics-and-observability.md#licensing-metrics).
Use `DESCRIBE LICENSE` on the node you want to inspect and read reported policy, capabilities
and transitions together.
For grace periods, also read
[Licensing Transition Warnings](../../../docs/src/errors-and-diagnostics.md#licensing-transition-warnings).
A removed capability such as `storage.encryption` stays permitted until its removal grace ends,
which `DESCRIBE LICENSE` shows on every node; a lost connection to the service never removes one.
The external key providers `storage.encryption.vault`, `storage.encryption.aws_kms`,
`storage.encryption.google_kms` and `storage.encryption.azure_key_vault` are separate add-ons to
`storage.encryption`, each with its own row, grant and grace.
Audit logging likewise uses `audit.log` (collection and direct administrative reads of retained
audit history) and `audit.log.streaming` (external delivery, requiring both grants), each with its
own row, grant and grace in `DESCRIBE LICENSE`.
For notification freshness, reconnects and polling fallback, use that chapter’s event-stream contract.
Treat notification hints as requests to obtain a verified decision, never as permissions.
Keep licensing commands cluster-scoped and obtain credentials and trust provisioning externally;
Plexus supplies no service-address or trust-anchor override. With the ephemeral stop gate closed,
use `RESTORE` without `RESUME` to restore stopped domains. After a new `ACTIVATE LICENSE`, use
an explicit `START` for each domain that should run.
For source UUID inspection and restore behavior, read
[Backup And Restore](../../../docs/src/backup-and-restore.md#what-a-restore-recreates).
For authentication refusals and retry behavior, follow
[Authentication](../../../docs/src/client-session-protocol.md#authentication); a response delay
does not establish that a user exists.
Read the Ingestors and Emitters chapters for `SHOW INGESTORS`, `SHOW EMITTERS`, and `DESCRIBE`;
their inspection contracts distinguish effective options from canonical `SHOW CREATE` configuration.
For ingestor inspection, follow [Ingestor Source Interactions](../../../docs/src/metrics-and-observability.md#ingestor-source-interactions) before interpreting raw counts, filtered graph traffic, poll duration or endpoint request outcomes.
Before reading an acknowledgement failure, a reconnect loop or a stuck ingestor from `DESCRIBE INGESTOR`, follow [Ingestor Acknowledgement And Lifecycle](../../../docs/src/metrics-and-observability.md#ingestor-acknowledgement-and-lifecycle): an expired `ACK TIMEOUT` is counted as `timed_out`, not as a failed tree.
For batching inspection, read [Emitter payload preparation](../../../docs/src/metrics-and-observability.md#emitter-payload-preparation)
alongside Emitters: check the effective container and distinguish encoded payload measurements,
retained work, retries and confirmed source records before interpreting a throughput figure.
For packing, exact byte boundaries, native containers, retry membership and the scope of measured
tuning evidence, read [Emitter Batching](../../../docs/src/emitter-batching.md). Choose the policy
from the entity's current declaration before applying its tuning guidance.
For emitter recovery and shutdown inspection, read
[Emitter outcomes and lifecycle](../../../docs/src/metrics-and-observability.md#emitter-outcomes-and-lifecycle)
for record outcomes, retry causes and waits, acquisition, pool waits, finish outcomes and the
current failure gauge in `/metrics` and `DESCRIBE EMITTER`.
The web console's visual Create forms also cover internal schemas, declared JSON/CBOR/AVRO wire
schemas, parametrizers, relays, codecs, signaling protocols, clients, VHOSTs, endpoints, hash maps,
Roto UDFs, ingestors and emitters for every connector and entity pair, junctions, deduplicators,
reorderers, window processors, correlators, reingestors, generators, inferencers, WASM processors,
domain-wide, corridor and node placement rules, and session subscriptions; use the same web-console
chapter for their typed fields, resource versions, tensor shapes, guest limits, program editors,
reference lookup, placement members, contextual create actions, and transaction behavior, and its
Creation Coverage section for which form creates each statement.

For materialized relay inspection, read [Relay → Inspect Materialized State](../../../docs/src/relay.md#inspect-materialized-state)
for required table name (`record`), `WHERE` filtering over `partition` (`U32`), `branch.<field>`,
and `state.<column>`, `LIMIT/AFTER` and `FORMAT` clause order, typed flat-table rows and their
order, sensitivity and continuations. Use `DESCRIBE RELAY <relay>` for per-unit branch, row, byte
and resident memory counts.
Before explaining a refusal (including `unknown_table`, `unknown_column`, `invalid_condition`), a
count or a continuation of any `SHOW ... STATE` read, read
[State Tables](../../../docs/src/state-inspection.md) for how the read is answered. A
continuation is sealed: pass it back verbatim, never decode or build one. To read a whole table, go
on with `AFTER` until a reply carries no continuation, also after a reply with few rows or none. A
change of the state does not end a read; a change of the schema or of the partition count and
`ROTATE CONTINUATION SECRET;` do, with `stale_continuation`, as [State Tables →
Continuations](../../../docs/src/state-inspection.md#continuations) describes. For a cheap question
about part of a branch key, fix the key's first fields, as [Filtering with WHERE and
seeks](../../../docs/src/state-inspection.md#filtering-with-where-and-seeks) explains.
For stateful processor tables (`keys`, `pending`, `left`/`right`, `rows`/`header`/`accumulators`,
`header`/`state`, and `header`/guest-declared WASM tables), read
[Processors → Inspect Held Rows](../../../docs/src/processors.md#inspect-held-rows) and sibling
inspection sections; every `SHOW`, `DELETE`, and `UPDATE` state statement uses
`STATE <table> [WHERE <condition>]` and rejects `FOR` clauses. A
reorderer's `pending` table carries each row's key as `ordering_key.<field>` columns, and a
correlator's `left` and `right` tables carry the key each record waits under as
`correlation_key.<field>` columns, under the key schema's exact field names, beside the row's own
`state.<column>` columns even when the names coincide, and `WHERE` reads them the same way. Read
the CLI chapter for one-shot JSON output; programs consume `CommandOutcome.state` directly.

To remove wrong rows from a running graph, use `DELETE DEDUPLICATOR <name> STATE keys [WHERE
<condition>] [CANCEL AFTER <duration>];`, `DELETE RELAY <name> MATERIALIZED STATE record ...;`,
`DELETE INFERENCER <name> STATE state ...;` (which clears each selected branch's carried record so
its next accepted message starts from `INITIALIZE`), or `DELETE WASM PROCESSOR <name> STATE <table>
[WHERE <condition>] [CANCEL AFTER <duration>];` (on a guest-declared table with `allows_delete`).
To correct a materialized relay's record, a stateful inferencer's carried record, or a guest-declared
WASM state table (with `allows_update`) in place, use `UPDATE RELAY <name> MATERIALIZED STATE record
SET <field> = <expression>[, ...] [WHERE <condition>] [CANCEL AFTER <duration>];`, `UPDATE
INFERENCER <name> STATE state SET <field> = <expression>[, ...] [WHERE <condition>] [CANCEL AFTER
<duration>];`, or `UPDATE WASM PROCESSOR <name> STATE <table> SET <field> = <expression>[, ...]
[WHERE <condition>] [CANCEL AFTER <duration>];`. Run the `SHOW` with the same condition first,
because without `WHERE` the statement changes every row of every branch. No other state table accepts
a change (`header` stays read-only, stateless inferencers have no `state` table, and WASM tables are
read-only by default unless declared with `allows_delete` or `allows_update`). Send the statement
outside a transaction. Read
[Processors → Delete Remembered Keys](../../../docs/src/processors.md#delete-remembered-keys),
[Processors → Delete And Update Carried Inference State](../../../docs/src/processors.md#delete-and-update-carried-inference-state),
[Relay → Delete Materialized Records](../../../docs/src/relay.md#delete-materialized-records),
[Relay → Correct A Materialized Record](../../../docs/src/relay.md#correct-a-materialized-record)
and [State Tables → Changing State](../../../docs/src/state-inspection.md#changing-state) for
what a `SET` list reads and sets, partial results, lost owners, alterations during the statement
and what consumers do without a record. Programs read `CommandOutcome.state_change`, which is present
on a failed command too.

For Model, domain, logical resource and user metadata, read [Entity Labels](../../../docs/src/entity-labels.md)
for supported targets, limits, staged resource and Model reads, and administrative admission.
One `SET LABELS` sets keys and removes them with `'key' DROP` entries in a single atomic edit;
there is no separate removal statement. For labels in the console's forms and its label editor,
read [Web Console → Entity Labels](../../../docs/src/client-tools-web-console.md#entity-labels).
Physical node tags and authorization have their own contracts.

## Gather the configuration contract

Establish these inputs before finalizing Plexus. Ask only for missing details that materially change
the graph; otherwise use conspicuous placeholders and state the assumptions.

- Domain: paced or unpaced, clock period/skew and start behavior.
- Payload: sample input, wire format, exact internal field types, optional fields, and sensitive
  fields.
- Ingestor and emitter: connector kinds, externally provisioned entity names, whether an operator
  provisions a Pulsar subscription or its ingestor owns it, the owned subscription's EARLIEST or
  LATEST creation position, the subscription's TYPE, endpoints, delivery/ACK expectations,
  emitter publishing mode, confirmation window and timeout where applicable, retry pacing,
  ordering, and offsets.
- Isolation: decide which routes are unparametrized and which use a parametrizer. For each
  parametrizer, use the Parametrization chapter to choose the key fields, TTL, branch limit and
  partition policy. A branch's `TTL` counts from the moment nothing of it is in motion any more, so
  a destination that is down, a `REQUIRED WAIT` or an open correlation keeps a branch and its state
  beyond it, while generator output and unread subscriptions do not; read
  [TTL](../../../docs/src/relay.md#ttl) and allow for such branches in `MAX BRANCHES`.
  `MAX BRANCHES` is the total its partitions share, at least the partition count,
  and `ALTER PARAMETRIZER ... SET MAX BRANCHES <n>` changes it. Read
  [Partitioned Branches](../../../docs/src/partitioned-branches.md) for the partition model: the
  three declarations, the execution units each graph node runs as, which hops keep a record on one
  node, and how keys move when a count changes. For transport partition inheritance and producer
  eligibility, read its
  [Inherited Partitions](../../../docs/src/partitioned-branches.md#inherited-partitions) section.
  A scheduled parametrizer partition counts and removes branches once for its entry points,
  processors and generators. Its owner is internal and has no public placement line.
  Check `DESCRIBE PARAMETRIZER` before another recount. During a repartition, it shows each owner's
  progress as it answers and finishes with the totals. Ctrl-C stops the read. Decide an ingestor's
  `INSTANCES` too: a count of competing readers (above one, a Pulsar subscription needs
  `TYPE SHARED` or `KEY_SHARED`), or, on Kafka `OFFSET BY DOMAIN` and Pulsar only,
  `PER TRANSPORT PARTITION`, which deals the topic's partitions among one reader per parametrizer
  partition. NATS, RabbitMQ, SQS, MQTT and Redis have no transport partitions: `NATS SUBJECT`,
  `RABBITMQ QUEUE`, `SQS QUEUE` and `MQTT TOPIC` take a count, while `REDIS PUBSUB` and
  `NATS STREAM` run one instance; read [Ingestors → Instancing](../../../docs/src/ingestors.md#instancing). When one emitter would
  funnel a partitioned parametrizer back into one node, decide its `INSTANCES` (a count or
  `PER PARTITION`); read
  [Emitters → Emitter instances](../../../docs/src/emitters.md#emitter-instances) for the per-key
  ordering it keeps, the entities that run one instance, and placement. Where a Kafka emitter under
  `MODE NO ACK` or `MODE ACK PARALLEL MAX <n>` must keep each key's order, check that its client's
  `CONFIG` sets `enable.idempotence=true` or `max.in.flight.requests.per.connection=1`; read
  [Emitters → Kafka](../../../docs/src/emitters.md#kafka).
- Memory: Nervix multiplies the sizes the graph declares by the branches each execution unit serves
  and shows the most every graph node can hold. Choose `MAX BRANCHES` for the keys that can live at
  once and `MAX BATCH SIZE` for the rows a flush really gathers, because both count in full. When the
  user knows what one branch of a processor, or one instance of an emitter, normally uses, write it as
  `MEMORY REQUEST <bytes>`, the last clause of the graph node before its own error arms and its first
  `TO`, and on a relay the last one before `LABELS`. Ask for the figure and never invent one to silence
  a warning. Inferencers and hash maps take none. Read
  [Planning Memory For A Graph](../../../docs/src/memory-planning.md).
- Processing: filtering, construction, Roto UDFs, deduplication, ordering, windows, inference,
  WASM fuel and linear-memory budgets, correlation, materialized state, lookup, generation, or
  repartitioning.
- For any inferencer, read `Runtime Nodes` → `Inferencer` → `Execution` before choosing tensor
  shapes or routes: the model runs once per admitted batch before any route, a `BATCH` model's batch
  is the input batch, so size it with `COLLECT FOR ... MAX BATCH SIZE` rather than a route's
  `FLUSH`, and one message at a time a refused row fails alone through the routes' error arms.
- Every `CREATE INFERENCER` needs `WORKING MEMORY RELEASED` or `WORKING MEMORY RETAINED` right after
  `FILE`; there is no default. Read `Runtime Nodes` → `Inferencer` → `Working memory` before
  choosing: prefer `RELEASED`, and choose `RETAINED` only for a measured model of many small
  operations, since it keeps working memory that no budget limits. A node loads each model once, in
  one session every branch on it runs: `DESCRIBE INFERENCER <name>;` reports `sessions`,
  `session bytes` and `run bytes`, and `Capacity Planning` → `What A Model Session Holds` says what
  they cover.
- For inference with model-carried state, read `Runtime Nodes` → `Inferencer` → `Carried state`
  and `Shutdown And Recovery` → `What Survives` before choosing the state schema, `INITIALIZE`
  values, `state.<field>` input bindings, `SAVE` outputs, branch isolation or recovery guarantees.
  Name the state with an internal schema of required `F32` or fixed-size `ARRAY` of `F32` fields;
  `INITIALIZE` and `SAVE` each set every field exactly once, a `state.<field>` binding is a whole
  `INPUTS` value, and a `SAVE` output is a quoted model port with its tensor type, never an
  expression, never listed in `OUTPUT SCHEMA` and never readable by routes. Change the state schema
  and its inferencer together in one transaction. Read `Inferencer State And Recovery` →
  `Guarantees And Limits` before promising what a restart, an owner loss or a handoff keeps. Check the
  snapshot-section bound and branch retention; distinguish a completed graceful stop from recovery
  of the last periodic snapshot.
  Use `DESCRIBE INFERENCER <name>;` to check the pinned model, tensor declarations, each state
  field's initialization, reading input and saved output, static bytes per branch and per-unit
  state progress. Read `Metrics And Observability` → `Inferencer state`
  before interpreting state bytes, initialization counters or branch-local revision summaries.
- Placement: latency-critical or heavy corridors, colocation enforcement, rule precedence,
  whether ordinary scheduler heuristics should remain neutral, and the cluster nodes, by tag or
  detected property, that runtime nodes must or should run on.
- Operations: batching/flush, error routes, credentials/TLS resources, observability, session
  subscriptions, each ingestor's declared quiesce behavior, and whether an existing schema
  must be evolved atomically with its dependents.

Read [references/configuring-nervix.md](references/configuring-nervix.md), then use its routing
guidance to select the relevant Markdown entries from the public index.
For endpoint declarations, read `Ingestors` → `HTTP ENDPOINT And WEBSOCKETS ENDPOINT` for both
delivery modes, their quiesce sets, request/frame metadata and upgrade-header reads. Require an
explicit response window and reject-only quiesce with `MODE ACK`; its absolute response deadline
does not restart on progress. The configuring reference routes the status, signaling and retry
contracts. A hostname belongs to one domain: a VHOST that names a hostname another domain's
VHOST serves is refused, so give each domain its own hostnames. A dropped VHOST's hostname is free
for another domain once the statement or transaction that dropped it has finished.
For Kafka domain offsets, retain the documented native checkpoint quorum budget and at-least-once
retry boundary when explaining ingestor recovery.
For intake parallelism, read [Ingestors → Instancing](../../../docs/src/ingestors.md#instancing).
Check the entity's instancing capability, Pulsar subscription type, Kafka offset mode and constructing
routes before setting a count or following parametrizer partitions. Use `DESCRIBE INGESTOR` to
verify the planned instance placement.
To cap how fast an ingestor takes from its source, read [Ingestors → Rate
Limits](../../../docs/src/ingestors.md#rate-limits) first: write `RATE LIMIT <count> [OF <measure>]
PER <duration> BURST <count> PAUSE | SKIP` clauses between `MODE` and `ON QUIESCE` with the word the
entity and delivery mode allow (`PAUSE` leaves excess at the source, or keeps excess rows with a
`CLIENT PRODUCER` application while suspending admission; `SKIP` consumes excess as `THROTTLED`
errors and reports throttled rows with their wait on `CLIENT PRODUCER`), remember that each instance
keeps its own allowance, and give an `OF` measure an exact, required `U64` over payload facts,
metadata and headers (measured clauses on broker entities currently require `SKIP`; on `CLIENT
PRODUCER`, clauses judge each row individually and refuse `OF payload.rows` and `OF payload.bytes`
because those describe the whole batch).
For payload sizes, client batch row counts or peer-address keys, read [Ingestors → Payload
Facts](../../../docs/src/ingestors.md#payload-facts) and the entity's declaration in `Connector
Capabilities`. Every ingestor exposes required `payload.bytes: U64`; only `CLIENT PRODUCER` exposes
required `payload.rows: U64`. Keep these original transport/batch facts when filtering or
constructing rows. On HTTP, WebSocket and Syslog listeners, use `metadata.remote_ip` for an IP
without a port, including IPv6.

## Assemble the graph

Run the control plane with `nervix-server` and submit configuration through the separate
`nervix-cli` client. Format saved `.plexus` files with `nervix-plexus-format`.
A script driving `nervix-cli --command` branches on its exit status, never on printed text: `0`
completed, `1` failed, `3` outcome not known, `130` cancelled before admission. After `3`, send the
same command again with the `--execution-reference` or `--upload-identity` the CLI printed, which
recovers the outcome; a fresh submission could apply it twice. The CLI guide's Exit Status section
defines each status.
For `RESTORE`, retain the same archive bytes as well as the statement and execution reference after
status `3`, including an invalid reply after upload. Follow the Rust client guide's
[Restoring](https://docs.nervix.io/client-library.html#restoring) contract when recovering it.
For browser restore recovery, read [the web console's Backing Up And Restoring section](../../../docs/src/client-tools-web-console.md#backing-up-and-restoring)
before interpreting a later request failure as the result of an earlier possibly admitted restore.
For a native CLI or Rust-client session addressed by hostname, Hickory resolves the selected
server, seeds, and redirects on connection. Keep the hostname in the `http://` or `https://` server
URL so HTTPS verifies that name. The CLI normally reads the system resolver and hosts files; use
its `--dns-resolver-config`, `--dns-hosts-file`, and repeatable `--dns-name-server` options only
when the session needs an explicitly configured resolver. Browser sessions use browser DNS.

Use the CLI's `subscribe` and `domain-clock` subcommands for shell streams of relay records and
the selected domain's clock. See [Command Line Client](https://docs.nervix.io/client-tools-cli.html)
for their line formats, recovery notices, stream endings and exit statuses before scripting either
observer.
For a subscription refused while a live node applies a graph revision, read
[Refused Opens And Their Announcements](../../../docs/src/client-session-protocol.md#refused-opens-and-their-announcements)
to explain when Nervix tells the client to reopen it.

For diagnostic-node lock findings, follow the local report inspection and triage guidance in
[references/configuring-nervix.md](references/configuring-nervix.md#verification-and-troubleshooting).
Retain each potential cycle's source evidence and regression-backed review before qualification.

Build configuration in dependency order:

1. Create the domain, then select it with `USE <domain>;` as a separate client command. `BEGIN`
   is rejected until a selected domain exists.
2. Register and upload resources before statements that reference their versions or mounted files.
   Resources are domain-owned, so declare and upload them in the domain that references them.
   For pending replica diagnosis and upload completion, follow the resource lifecycle guidance.
   Classify upload refusals by their typed failure; follow the Client Session Protocol's Resource
   Uploads contract for identity conflicts and recovery.
   VHOST TLS, protobuf codec, protobuf signaling protocol, inferencer, WASM processor, hash map, and
   client mount bindings require `VERSION <n>` or `VERSION LATEST`. `LATEST` resolves to the highest
   completed version when the statement is applied (at `COMMIT` for queued statements) and the
   model stores that number; a later upload never moves a binding.
   Use `REBIND RESOURCE <name> TO VERSION <n>|LATEST` to move every existing usage atomically, or
   add `FOR <kind> <name>, ...` to select exact kind-qualified usages. Every selected member must
   already bind the resource. The target and all replacements validate together; `LATEST` is
   provisional at queue admission and resolved again at `COMMIT`. Rotating a VHOST certificate
   this way is dynamic: every node's HTTPS listener presents the new bundle and ingestion does not
   pause. A TLS binding error identifies the failing file kind without exposing its path or
   certificate material. Changing VHOST hostnames, adding or removing `WITH TLS`, or binding
   another TLS resource pauses the domain. Moving a WASM processor usage also discards the saved
   guest state of each branch, because a new module cannot restore what the module it replaces
   wrote; an uncompilable candidate module rejects the whole rebinding with every binding and its
   saved state still in place.
3. Define internal schemas, branch-key schemas, branches, wire schemas, and codecs.
4. Define clients with a `<CONNECTOR> CLIENT` head, such as `CREATE KAFKA CLIENT`. Define signaling
   protocols, virtual hosts/endpoints, lookup models, and trusted Roto UDFs as needed.
   Read the generated client CONFIG key tables in Connector Capabilities. Nervix-owned Plexus-word
   keys are written without quotes in exact lower case (`endpoint = '...'`, `timeout_ms = 5000`);
   driver-owned keys, delegated driver namespaces (all `KAFKA` keys; `s3.*`, `client.*`, `gcs.*`,
   `adls.*`, `header.*`), `HTTP` `'secret.<name>'` keys, and non-word keys (`'oauth2-server-uri'`)
   stay quoted. Unknown, wrong-case, misplaced-block, repeated unquoted, and disallowed quoted keys
   are syntax errors at the key. Declare required keys exactly once, follow their value types and
   pair TLS certificate/key files. Pass other property names only in an explicitly delegated driver
   namespace. CREATE also runs network-free Kafka/connection-URL checks before storing a client;
   credentials and connectivity still validate at initialization. Public SHOW CREATE and previews
   redact declared secrets and address credentials/query options; backups retain secret-bearing
   complete configuration under the archive contract.

5. Define relays before nodes that read or write them.
6. Define ingestors, processors, generators, and emitters in graph order.
7. Define placement rules after every referenced runtime node, including each relay, exists.
8. Commit the graph, inspect it, and start the active domain only when prerequisites exist.

For backup recovery, `RESTORE ... FROM '<file>' RESUME` (CLI `--resume`) installs compatible
materialized relay rows, deduplicator keys, windows and inferencer state on owners and replicas,
then makes the domain running at its archived start generation and latest start point. Paced recovery retains the
wall/logical mapping and time rate verbatim and projects downtime under a newly selected clock
authority. The default restore leaves the domain stopped; a normal `START` advances the generation
and clears materialized state while preserving compatible WASM state, source offsets, branch
lifecycle, deduplicator keys, windows and inferencer state. For model-carried state and either
`WITHOUT STATE` option, read `Backup And Restore` → `Archive Format` and `Runtime Nodes` →
`Inferencer` → `Carried state` before promising recovery. `RESUME` precedes the user policy and
`DRY RUN`; the dry run reports the planned status and generation. Read
[Backup And Restore](https://docs.nervix.io/backup-and-restore.html) for format and memory limits.

Keep an uncertain restore's original execution reference, statement and archive across attempts;
a later local read failure or stream refusal does not settle it. Follow the native-client recovery
contract in [Restoring](https://docs.nervix.io/client-library.html#restoring).

`BACKUP ... TIMEOUT` bounds each running domain's cut independently, including the wait for another
command to finish changing that domain. For a cut timeout, inspect its active phase and completed
phase durations before choosing a new budget. The backup architecture's Observability section
explains owner-side attribution. Native clients use a separate
bounded overall backup wait (CLI `--backup-wait-timeout`, default `10m`). If that wait is uncertain,
retain its execution reference and recover with CLI `backup --execution-reference` and the same
selected domain, scope, resources and capture options; the output file or stdout may change.
Waiting again does not extend server retry validity or archive retention. A `WRITE_FAILED` from
`--output -` that names `error.archive` follows a complete download that released the server's
copy: deliver that verified archive instead of recovering by reference. One without a reference
took no backup, as when stdout is `/dev/null` or closed: fix stdout and run the backup again.

Use `BEGIN; ... COMMIT;` when sending multiple queueable configuration statements. A transaction
belongs to one already-existing domain: `BEGIN` binds it to the selected domain and every queued
statement must select that same domain. Transactions and commit progress are replicated and
resumable, but their content is deliberately limited to that domain's model mutations, domain
configuration/lifecycle, and `CREATE RESOURCE`. Keep
`CREATE DOMAIN`, `CREATE USER`, `ALTER USER … SET PASSWORD`, `ALTER USER … DISABLE | ENABLE`, `DELETE USER`, other read-only statements, subscriptions, `USE`,
`ATTACH DOMAIN CLOCK`/`DETACH DOMAIN CLOCK`, `DELETE ... STATE`, `UPDATE ... STATE`, resource uploads,
backups, restores, and node administration outside the transaction. Plan restore capacity for independently admitted archive
metadata and streamed checkpoint I/O, following the backup guidance in `references/configuring-nervix.md`.
Size node memory for every execution pool, including active snapshots and optional retained materialized-source reads;
the default startup requirement is 2,787 MiB, including both database caches but not their memtables, which need
headroom of their own ([Capacity Planning](https://docs.nervix.io/capacity-planning.html)). Read [Node Settings](https://docs.nervix.io/node-settings.html)
for the complete prerequisite checks.
For Nervix transport, DNS, database or consensus sizing, read
[Node Settings → Transport, Resolver And Database Capacities](../../../docs/src/node-settings.md#transport-resolver-and-database-capacities).
These are server provisioning options. Change liveness through committed
`ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = <duration>;` and verify each node's running
projection with `DESCRIBE CLUSTER`; changing a local flag does not replace committed cluster policy.
For detected CPU/memory claims, capability rolls, peer receive bounds and placement weighting, read
[Node Settings](../../../docs/src/node-settings.md#committed-node-capabilities) and
[Placement](../../../docs/src/placement.md#capacity-at-the-load-tier). Verify the committed
incarnation with `DESCRIBE CLUSTER` before attributing a distribution to an override.
For control-plane cadence, retries of resource copies or skipped restore staging rounds,
session-bound or client-link changes, read
[Node Settings → Control-Plane And Session Capabilities](../../../docs/src/node-settings.md#control-plane-and-session-capabilities)
and [Client Session Protocol → Session Limits](../../../docs/src/client-session-protocol.md#session-limits).
Check each incarnation's committed values and reconnect clients to adopt the contacted node's
announcement; evaluate link silence against the sender's announced heartbeat.
Use `SHOW TRANSACTIONS;` when transaction state or a retained outcome needs
verification. Use `DESCRIBE TRANSACTION [ '<id>' ] [ OPERATION <n> ] [ FORMAT TEXT | JSON ];` to
explain what an open, committing, or retained transaction requires and changes before or after
`COMMIT`. These two reads are allowed while a transaction is open, are sent on their own, and neither
queues content nor shifts operation numbers. Read `Plexus Overview` for its forms and
[Transaction Quiescence And Impact Inspection](https://docs.nervix.io/transaction-quiescence.html)
for report scopes, execution outcomes, and retained inspection. Treat a successful inspection
as one complete result: selecting an operation changes presentation focus without narrowing the
transaction, and neither text, JSON, the Rust result, nor the browser graph paginates or truncates a
large report. Queue admission preflights each statement against the replicated prefix without
applying effects. Consecutive model mutations form one atomic run and report the run's effective
base-to-final quiesce level at the current prefix; a lifecycle, domain, resource-catalog, or WASM
state-reset statement ends that run, and a later run cannot repair it. `COMMIT` reports only the
maximum level actually executed and does not repeat statement outputs. Correct a rejected statement
and continue the same transaction. A `COMMIT` refused because the preview it expected no longer
describes the transaction applies nothing and leaves the transaction open; inspect the attached
transaction again before retrying the commit against its reviewed basis. Do not imply that one
undivided request can mix
those phases.

A committed cluster parameter revision invalidates an identified transaction preview even when
the queued Models still fit its caps or the parameter values later return to their earlier values.
Inspect the transaction again before committing; a parameter notice does not review a new preview.
If a `COMMIT` attempt ends while the transaction still commits, keep its execution reference and
repeat it to recover the outcome. `SHOW TRANSACTIONS` and an attached transaction's status explain
progress but do not replace the result under that reference. See
[Client Session Protocol → Transactions Over The Protocol](../../../docs/src/client-session-protocol.md#transactions-over-the-protocol).

Treat a successful administrative command as a completed effect. After `UPLOAD RESOURCE`, model or
lookup creation, `START`, `STOP`, placement changes, or `COMMIT` returns `OK`, issue the dependent
operation immediately. Do not add a readiness request, `DESCRIBE` polling loop, arbitrary delay, or
retry before that dependent operation. Transaction statement success means durable validation and
staging only; `COMMIT` supplies the full usable-effect boundary. CLI, Rust-client, and browser
flows retain command execution references, upload identities, transaction append positions, and
commit identity through redirects or reconnects. Do not manufacture a new identity for an
uncertain admitted operation.

If a session's COMMIT, REVERT, or attach reports that its transaction is unknown after the retained
tombstone is removed, that session can begin another transaction. Keep the original execution
reference for any earlier command whose outcome is uncertain; the new failure does not identify
that earlier outcome. Follow [Exact Recovery](https://docs.nervix.io/client-session-protocol.html#exact-recovery)
for its recovery window and expiry.

For storage failures or uncertain administrative outcomes, consult `Control Plane` → `Durability
and recovery` before suggesting a retry, and
[Exact Recovery](https://docs.nervix.io/client-session-protocol.html#exact-recovery) for how a retry
under the same execution reference recovers the recorded outcome instead of repeating the effect.
An unreadable restore reply leaves its original execution uncertain, even after the server
completed it. Keep the same statement, archive and execution reference for recovery; CLI status 3
names that uncertainty. Follow `Client Library` → `Restoring` for the native-client contract.

For model evolution, read the `Altering Schemas` section of `Schemas And Codecs` and the transaction
and quiesce semantics in `Control Plane`. Put every interdependent `CREATE`, supported `ALTER`, and
`DROP` for one domain in the same transaction, including schema, wire-schema, relay, junction,
deduplicator, reorderer, emitter, ingestor, reingestor, generator, and placement changes;
Nervix classifies the complete model diff and no user-facing pause command exists. Capacity and
expression-only junction changes and emitter flush changes are dynamic; relay schema or parametrization
changes pause the domain; structural junction, emitter/client/codec/collect/publishing-mode,
instance or attachment changes, ingestor,
emitter source-predicate, and relay materialized-state changes gate and drain only affected
entities. Changing emitter `FROM` membership pauses the domain because it changes topology.
Deduplicator key and reorderer key changes also use entity pause; a reorderer releases the rows it
holds in the old key's order first, and an edit of its key schema's fields, a domain pause,
releases them during the pause's drain. Their `MAX TIME` changes are dynamic. `DROP <kind> <name>`
names the kind phrase of the entity's `CREATE` head without its connector (`WINDOW PROCESSOR`,
`WASM PROCESSOR`, `HASH MAP`, `SIGNALING PROTOCOL`, `EMITTER`, …).
A drop is immediate and dynamic: it waits for nothing the entity holds, discards it, counts the
entity's share of each held message as done and reports what was discarded; warn that it is not a
graceful stop. Write an ingestor's `ALTER` under the stored ingestor's own head, such as
`ALTER KAFKA TOPIC INGESTOR`; an alteration never changes its connector or entity, so reading
another one takes `DROP INGESTOR` and a new `CREATE`. Use that head's complete body after
`SET FROM`, or change one part in place: `SET CLIENT`, `SET <locator>`, `SET|DROP <option>`,
`SET MODE` and `SET QUIESCE` with a mode the entity declares, and
`ALTER ROUTE TO <relay> <construction change>`; see `Ingestors` → `Altering Ingestors`. A client
ingestor takes the complete `SET FROM SCHEMA ...` body under `ALTER CLIENT PRODUCER INGESTOR`, and a
change to its endpoint contract ends its attached producers.
Buffered client routes force-flush and settle their admitted acknowledgements before an alteration
publishes a replacement contract. Keep reading admitted outcomes while admission is suspended;
reopen a producer after a committed contract change, and retain its attachment when an alteration
fails. Unresolved submissions keep their unknown-outcome boundary and must never be replayed
automatically.
Every reingestor and generator ALTER uses entity pause; reingestor route bodies retain their
per-route parametrization, while generator route bodies remain set-only.
Read `Placement Policies` before choosing domain-wide or corridor placement, ranks or exact-unit
relocation. Validate each hop's unit correspondence after rank resolution; a new effective hard
requirement can relocate the corresponding unit groups.

During node startup, `SHOW CLUSTER STATUS;` and `DESCRIBE CLUSTER;` remain available while live cluster policy is discovered. Status reports `node.initialization=initializing` until initialization finishes; wait for `ready` before policy-dependent commands or transfers.

Use `ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 250ms;`
for committed Nervix cluster policy changes. Keep it outside domain transactions; it needs no
selected domain. Read `Domains And Time` → `Duration Literals` for duration spelling, and
`Node Settings` for the complete parameter set, one assignment per parameter, positive duration
bounds, existing-model cap refusals, live installation and committed-versus-running inspection.
A resource byte quota above any admitted node's committed `database-volume-bytes` (shown by
`DESCRIBE CLUSTER`) is refused, naming the node; grow that volume and restart the node first.
`NODE_UNAVAILABILITY_TIMEOUT` must exceed every admitted node's
`control-plane-health-probe-interval` plus a tenth of itself, or it is refused, naming the node;
raise the timeout before lengthening a node's interval.
Seed flags belong only to the first bootstrap, including when their value equals the default.
Later starts, including the returning bootstrap node, omit them.
`CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS` ranges from 1 to 16,384, leaving capacity for client and transport headers. Committed header byte and field caps also protect
literal HTTP polling headers, at model creation and when a later cap is lowered.

## Preserve Plexus semantics

- For paced domains, use a positive `PERIOD` no larger than `18446744073709551615ns`; `SKEW` may
  be zero but must fit the same nanosecond duration range. `START AT <timestamp>` is limited to the
  inclusive signed Unix-nanosecond range `1677-09-21T00:12:43.145224192Z` through
  `2262-04-11T23:47:16.854775807Z`. `TIME RATE` must be a positive finite `f64`; scientific notation
  is valid. Tick notifications report progress and never redefine the committed start mapping.
  The mapping is installed on every live node before domain execution and remains bound to its
  `START` generation across joins and automatic ALTER pauses. One replicated authority revision
  identifies the producing node incarnation; owner changes preserve the mapping, and progress is
  accepted only from the matching committed incarnation and authenticated peer after every live
  node installs that revision. `STOP` revokes the authority, while automatic ALTER quiescing leaves
  it running. Never describe a missing, stopped, uninstalled, or stale paced clock as falling back
  to wall time. Unpaced domains receive actual UTC through the same domain-time capability.
  Require synchronized and monitored UTC on every cluster host. Reads are nondecreasing per node
  and generation, but the mapping does not promise identical simultaneous reads or a total order
  across hosts. Host offset affects `START AT NOW`, unpaced observations, and paced projection;
  `TIME RATE` multiplies projection error. `SKEW` is event-admission tolerance, not a host-sync
  allowance.
- For ingestion, read `Domains And Time` → `Ingestion Timestamps`: `TIMESTAMP NOW` uses domain
  time at delivery, including after quiescing; explicit input times remain unchanged.
  `TIMESTAMP AT metadata.<field>` takes a `DATETIME` metadata field the ingestor's entity declares,
  such as an HTTP poll's `metadata.polled_at`; check the entity's Metadata row in `Ingestors`
  before writing any `metadata.<field>`, because an undeclared field is refused at `CREATE`. Check
  admission against the newest 256 reached logical centers with inclusive `SKEW`, independently
  of tick notification delivery. Never scale input timestamps by `TIME RATE` or admit against
  an unreached future center. Rejected or missing timestamps follow the route's message-error
  policy per row with class `validation` and operation `admit`.
- Treat HTTP `EVERY`, Prometheus `EVERY`, and generator `EACH` as domain-clock cadence. HTTP and
  generators have an immediate first occurrence; Prometheus first becomes due after one interval.
  Later occurrences stay anchored, coalesce missed periods into one newest-due execution, and
  advance directly to the first future boundary. Prometheus queries at the due instant and
  evaluates returned data with a fresh execution snapshot. The declared quiesce mode still decides
  whether polling is suspended or buffered; withholding work does not pause or re-anchor the
  cadence. Connector timeouts, retries, backoff, and cancellation remain physical.
- For HTTP REQUEST polling, `metadata.polled_at` is the scheduled instant and `metadata.status`
  is the successful HTTP status. A `204 No Content` response emits no row, and any other status
  outside `2xx`, a redirect the client does not follow included, fails the poll; a failed instant
  is not polled again. `read_header` retains non-ASCII UTF-8 values; invalid UTF-8 header values
  are omitted and counted in `nervix_ingestor_header_values_dropped_total`. A `gzip`, `deflate` or
  `br` response arrives decompressed, without its `content-encoding` and `content-length`
  headers, and `MAX BODY SIZE` counts the decompressed body. With a `JAQ JSON` or `JAQ CBOR` codec
  that has an `ON INGESTION` program, an answer is decoded value by value as it arrives, its
  messages move on before it ends, `MAX BODY SIZE` limits each value rather than the answer, and a
  larger or malformed value is a decode rejection at its position. Such an ingestor's client must
  set `idle_timeout_ms` in `CONFIG`, which bounds each silence of the answer while `timeout_ms` ends
  at its head, and its programs cannot read `payload.bytes`. An ingestor whose `ON RESPONSE` arms test
  the body with `WHERE JAQ` reads every answer whole instead, with any codec. Read the
  [HTTP REQUEST ingestor contract](../../../docs/src/ingestors.md#http-request) for its
  declaration, header model and failures.
- For RABBITMQ QUEUE, `metadata.timestamp` reads the AMQP timestamp as whole seconds. A publisher
  that writes milliseconds there sends an instant no `DATETIME` holds, so every message is refused
  wherever a route or `TIMESTAMP AT` reads the field; check the producer's unit before choosing
  `TIMESTAMP AT metadata.timestamp`. `metadata.exchange` is `''` for the default exchange. Read the
  [RabbitMQ ingestor contract](../../../docs/src/ingestors.md#rabbitmq) for every field.
- For KAFKA TOPIC, `metadata.timestamp` reads the record timestamp as milliseconds. A producer that
  writes microseconds there sends an instant no `DATETIME` holds, so each such record is refused
  wherever a route or `TIMESTAMP AT` reads the field and is ingested everywhere else; under an
  acknowledged mode, give that route an `ON VALIDATION ERROR` arm that sends it to a relay or drops
  it, because a record no arm handles is negatively acknowledged and the ingestor reads it again
  before any later record. Read the [Kafka ingestor contract](../../../docs/src/ingestors.md#kafka).
- Treat domain execution time as one snapshot per accepted unit of work. Every expression in that
  unit uses the same instant, including filters, construction, keys, correlation and window
  programs, inferencer mappings, emitter `VALUES` and SQS FIFO groups, and subscription filters.
  Buffered emitter batches and retries retain their assigned snapshot; work resumed after
  `REQUIRED WAIT` starts with a fresh one. Error occurrence and error-route `SET` share the failing
  snapshot. Generator output and tokenless WASM output use it for generated watermarks, while
  source-token WASM output preserves source metadata. Omitted Sentry timestamps use domain time;
  explicit Sentry timestamps are preserved; OTEL `observed_time_unix_nano` and HTTP-date
  `Retry-After` interpretation use actual UTC, and a retried OTEL Export request keeps the observed
  time it was prepared with.
- Treat a session subscription `WHERE` clause as a predicate over the subscribed relay record.
  Bare fields, `message.<field>`, and `input.<field>` are equivalent there. Do not use `output`,
  `branch`, materialized `relay_state`, construction clauses, or side effects; subscription
  creation rejects them, and a selected record is delivered unchanged before sampling.
- Roto `now()` and the WASM domain-time import receive the owning execution snapshot explicitly.
  There is no context-free engine clock. Guest initialization, input, timeout, flush, and state
  lifecycle operations each use the snapshot selected for that operation; guest timeout delays are
  logical, while Wasmtime fuel and epoch yielding are physical safety controls.
- Do not simulate a targeted WASM guest-state change with `ALTER`, resource rebinding, or a
  stop/start cycle, and never emit `RESET WASM PROCESSOR ... STATE` (that statement was removed).
  Operators remove or update guest rows with `DELETE` or `UPDATE WASM PROCESSOR <processor> STATE
  <table> [SET ...] [WHERE ...] [CANCEL AFTER ...]`, which runs through the guest's own change
  exports between callbacks without refusing input or discarding `REQUIRED WAIT` work. Coordinated
  single-branch resets exist only for internal triggers: `ON REJECTED STATE RESET` for one refused
  branch lifetime, and guest code calling `request_state_reset` / `nervix_request_state_reset`,
  which discards that callback's uncommitted output and input and never re-enters the guest.
  `REBIND RESOURCE` starts a fresh lifetime for every branch of each WASM processor it moves, but
  only as the consequence of changing the module, and it cannot select a branch.
- Declare exact schema types and nullability. Use explicit conversions; never invent implicit
  casts between wire, internal, branch, processor, lookup, state, and emitter values.
- Before mapping database or Iceberg `VALUES`, read `Emitters` → `Values a store does not hold`:
  a value its store does not hold exactly refuses its row (for example a top-level `DATETIME`
  finer than a MySQL microsecond or a `DATETIME` finer than a MongoDB millisecond), so write the
  conversion, such as
  `date_trunc('microsecond', input.at)` for MySQL, and route the store's `validation` errors with
  the emitter's error arms.
- Declare a length of time as a `DURATION`, never as a number whose unit only its name says. Read
  `Schemas And Codecs` → `Durations` for what one holds and calculates, the form it takes in each
  codec, client, guest and UDF, and the edges that refuse it: database, Iceberg and OTEL `VALUES`,
  header writes, envelope expressions and properties, and inferencer tensors. A clause duration such
  as `FLUSH EACH 100ms` is not a `DURATION` value and reads more spellings.
- Declare an exact amount such as a price or rate as `DECIMAL<p, s>`, with `p` total digits from 1
  to 76 and `s` fractional digits. Each pair is its own type. A client ingestor can supply it in an
  Arrow decimal column. Use JSON `number` for a decimal field and `array` for a list of decimals.
  `JSON_VALUE` and `TRY_JSON_VALUE` can read a decimal from the original JSON digits. AVRO and CBOR
  wire codecs carry decimals in their native forms.
  Use `PARSE::<DECIMAL<10, 2>>('19.99')` for an exact constant in a filter or an `IN` set.
  For ClickHouse, MongoDB, Snowflake and Iceberg `VALUES`, check the destination's precision and
  scale for each decimal field and each decimal list element.
  [Decimal comparisons and supported boundaries](../../../docs/src/schemas-and-codecs.md#decimals) ·
  [Decimal column rules](../../../docs/src/emitters.md#decimal-columns)
- For every expression, read `Expression Functions`: `Where Expressions Run` for the functions each
  context allows, `Function Properties` and `Errors` for optional results, sensitivity, and where a
  failure goes, then the section of each operator and function the expression uses. Check that:
  - a number literal takes the type of the field it fills or of the value beside it
    (`input.count > 5`), so cast one only where [nothing supplies a
    type](../../../docs/src/filter-map-functions.md#types-of-number-literals), such as on its own in
    an emitter's `VALUES`. An integer literal is never a float (`input.ratio > 1.0`, not `1`), a
    float is one word (`2.5`, never `2 .5`), and there is no exponent, `DATETIME`, `BYTES`, or
    `DECIMAL` literal; a decimal compares and calculates only with another decimal, of any digits,
    so convert an integer beside one (`CAST::<DECIMAL<19, 0>>(input.quantity)`);
  - `+`, `-`, `*`, `/` and `%` over decimals give a decimal of [other
    digits](../../../docs/src/filter-map-functions.md#decimal-arithmetic), so write `CAST` where the
    result fills a field, and `round` or `round_half_even` inside it where digits are lost:
    `SET tax = CAST(round(input.price * input.tax_rate, 2))`. A `*` whose digits after the point
    exceed 38, or 76 when an operand has more than 38 digits, is refused. Window aggregates and
    list functions accept decimals: `SUM`/`sum` return any decimal with at least the argument's
    scale, `AVG`/`mean` of a decimal or integer return any decimal (truncated toward zero) or
    `F32`/`F64`, `list_add`/`sub`/`mul`/`div` (and `_scalar`) and `dot` use the decimal arithmetic
    result types, `list_abs` and ordering/collection/distinct/top-k aggregates keep the decimal
    type, and statistical aggregates/list statistics read decimals as closest `F64`;
  - a `DURATION` literal is one or more parts, each a number with its unit `ns`, `us`, `ms`, `s`,
    `m`, `h` or `d` written right after it (`30s`, `1h 30m`); months, years, weeks and spellings
    such as `min` are refused, and a cast converts a duration to and from no other type;
  - durations take only `+`, `-` and unary `-`, a `DATETIME` moves by a duration
    (`input.sent_at + 30s`) and two `DATETIME` values subtract to a `DURATION`; a duration becomes
    a whole number only through `duration_floor`, `duration_ceil` or `duration_round` and a number
    a duration only through `to_duration`, each with a full unit name (`'second'`), and a result
    outside its type fails the message;
  - write `NOT (a > b)` to negate a comparison;
  - `CAST` changes the type of a value, `PARSE` reads text, and `JSON_VALUE` reads one value of a
    JSON document. Their `TRY_` forms yield null on failure. Leave out `::<TYPE>` on them, and on
    `SUM`, `AVG`, `sum`, and `mean`, only where the call is the full value or a conditional result
    of a declared assignment, and write it everywhere else (`SUM::<I64>(input.small) > 1000`);
  - choose the whole number with `floor`, `ceil`, `trunc`, `round` or `round_half_even` before casting
    a float with a fraction to an integer, and trim text before `PARSE`. Casts from floats to decimals round to
    the field's scale, with halves away from zero. Decimal `PARSE` and decimal-to-decimal casts
    require an exact fit.
    Read [Conversions](../../../docs/src/filter-map-functions.md#conversions) for every
    pair, what fails and what an error shows, [JSON
    Documents](../../../docs/src/filter-map-functions.md#json-documents) for the reads and [Result
    Types Of Totals](../../../docs/src/filter-map-functions.md#result-types-of-totals) for the types
    a total can return;
  - a field, call, or `SET`/`INHERIT` target named like a reserved word (`end`, `in`, `all`,
    `null`, ...) is written between backticks where it stands bare (`` `end` = input.end ``), while
    `input.end` and `udf::case(...)` need none; `is`, `distinct`, and statement keywords such as
    `from`, `to`, `on`, or `by` are ordinary names;
  - `AND`, `OR`, and `coalesce` evaluate every operand, so only an `IF` or `CASE` arm shields an
    operand that can fail, such as a division by a field that can be zero;
  - an optional result (`TRY_CAST`, `TRY_PARSE`, JSON extraction, `nullif`, `LOOKUP_HASH_MAP`,
    `regexp_substr`, `regexp_extract`, URL components, list
    `first`/`last`/`nth`/`sum`/`min`/`max`/`mean`, the `list_` statistics, sample window statistics,
    `CASE` without `ELSE`) reaches a required field only through `coalesce`;
  - every route whose functions can fail has an `ON EVALUATION ERROR` arm, or one that covers it,
    which also receives a failed ingestor `PARAMETRIZED BY ... SET`, and expressions that can fail
    stay out of deduplication, reorderer and correlator keys, inferencer `INPUTS`, and a
    reingestor's `PARAMETRIZED BY ... SET`, which have no error route;
  - equality and membership return required `BOOL`. Two `NULL` values compare equal, a simple
    `CASE` can match `WHEN NULL`, and `IN` sets can contain `NULL` alongside constants of the
    operand's exact type. See [Comparison And Equality](../../../docs/src/filter-map-functions.md#comparison-and-equality);
  - string positions count from 1 while `nth`, `list_range`, and JSON path indexes count from 0;
  - check the full target list type and its nesting depth against the operand. Use
    [Lists](../../../docs/src/filter-map-functions.md#lists) for accepted conversions and failure
    handling;
  - before shaping an inferencer input or reading a nested list, read `Expression Functions` →
    `Array And Vector Functions` and `Processors` → `Inferencer`; check the fixed shape and literal
    dimensions rather than treating a change of axes as an element-type conversion;
  - datetime units, parts, `date_bin` widths, zones, formats, and disambiguations, and the
    `list_quantile` percentile, are literals, a local calendar names its zone, `now()` supplies
    domain time, and foreign timestamps are read with a strict `parse_datetime` format;
  - IP text is parsed once into a `BYTES` field, IPv4-mapped addresses are unmapped before IPv4
    network tests, URL inputs are absolute, and many JSON fields are read from one document field;
  - every sensitive value stored in a field that is not sensitive goes through `leak_sensitive(...)`;
    hashing, counting, or testing a sensitive value keeps the result sensitive.
- In window routes, read `Expression Functions` → `Window Aggregates`. Aggregates appear only in
  window route `SET`, `input` only inside their arguments, and `COUNT`, `SUM`, `FIRST`, `LAST`,
  `MIN`, and `MAX` are aggregates there, never list functions, while the `list_` statistics stay
  list functions an aggregate's argument may call. Compute window output from aggregates
  and constants, and prefer the dedicated aggregates (`AVG`, `COUNT_IF`, `ARG_MIN`, `ARG_MAX`, the
  `*_POP` and `*_SAMP` statistics, `CORR`) over hand-built formulas. Before using `COLLECT_VEC` or
  `COLLECT_ARRAY`, check that the collected argument is required. Use `COLLECT_ARRAY` only with
  a message-count-only `WIDTH`. Check retention and the exact result type against the
  [collection contract](../../../docs/src/filter-map-functions.md#window-aggregates).
  For `APPROX_COUNT_DISTINCT`,
  `APPROX_QUANTILE`, and `APPROX_TOP_K`, read `Approximate Sketches`: the window needs
  `MAX STATE SIZE` after duration `WIDTH` and `STEP`, a parametrized window a branch with
  `MAX BRANCHES <n> EVICT LRU`, and the precision or capacity sets both accuracy and memory.
- Use a separate wire schema and codec when transport shape differs from the internal runtime
  schema. Read `Schemas And Codecs` → `Wire Schemas` for each format's vocabulary and exact
  binding matrix, and `Codecs` for the family and format heads. Select the complete head before
  writing the body; a WIRE codec and a JAQ codec of the same format have different contracts.
  Declare text interchange explicitly: `ENCODE <field> AS RFC3339` for a
  datetime in a JSON or AVRO `string` or a CBOR `text`, and `ENCODE <field> AS BASE64` for bytes
  in a JSON or AVRO `string`. A `DURATION` always names its rule: `ISO8601` in a text field, or
  `NANOS`, `MICROS`, `MILLIS` or `SECONDS` in an integer or float field (AVRO `long` or `double`),
  the coarse three with `ROUND`, `CEIL` or `FLOOR` only when a value may be rounded; read
  `Codecs` → `Duration Rules`.
  An AVRO array names its item type (`array<long>`, `array<array<double>>`); a JSON or CBOR
  `array` is bare. A list field's `ENCODE` rule governs its innermost elements: read `List Fields`.
  An AVRO wire decimal names the same digits as its internal field, for example `decimal<10, 2>`
  or `array<decimal<10, 2>>`. A CBOR wire `decimal` names a native decimal fraction in a scalar
  field. Both bindings are direct and refuse `FIXED POINT`. When a wire payload carries a decimal
  as a scaled integer (for example `2307` for `230.7` volts), declare
  `ENCODE <field> AS FIXED POINT <n>` (`0 <= n <= 76`) on a JSON `integer`/`array`, CBOR
  `integer`/`array` (native major types 0/1 only), or AVRO `int`/`long`/`array<int|long>` field.
  Schemaful codecs support kinded in-place alteration via
  `ALTER WIRE JSON|CBOR|AVRO CODEC <name>` with comma-separated `SET WIRE SCHEMA`, `SET SCHEMA`,
  `SET ENCODE <field> AS <rule>` and `DROP ENCODE <field>`. Read
  [Decimal Wire Fields](../../../docs/src/schemas-and-codecs.md#decimal-wire-fields) and
  [Fixed-Point Decimal Rules](../../../docs/src/schemas-and-codecs.md#fixed-point-decimal-rules).
  Read `Value Fidelity` before relying on non-finite floats.
- For every JAQ-backed codec, use `WITH JAQ TRANSFORMATIONS` and declare `ON INGESTION`,
  `ON EMITTING`, or both in that order. At least one direction is required.
- An `ON INGESTION` program runs once per value a payload holds, and every object it yields becomes
  one message: `.[]` unfolds an array, and a program that yields nothing acknowledges the payload
  without a message. A `JAQ JSON` or `JAQ CBOR` payload is read value by value: its messages move
  on in ingest groups while the rest of it is read, it unfolds into any number of messages, and a
  failure ends it there, keeping the messages before it. A payload stays the unit of ingestor
  acknowledgement. `ON EMITTING` must yield exactly one value per record.
- A payload its codec refuses is consumed, never redelivered, whatever the ingestor's own error arms
  do: they keep only what they send, and an acknowledged ingestor commits past it once that is
  accepted. To keep the bytes, write an ingestor arm before the first `TO`, such as
  `ON CODEC ERROR SEND TO undecodable SET body = error.payload`, into an optional `SENSITIVE`
  `BYTES` field; never read `input` in an arm whose class covers `CODEC`, nor, on a polling
  `HTTP REQUEST` ingestor, in one whose class covers `REFUSED` or `DESTINATION LIMIT` while an
  `ON RESPONSE` arm refuses an answer as that, or `LIMIT` while the arms test a body. Read `Ingestors` →
  `Errors Before The Routes` before relying on a broker's redelivery or dead-lettering for malformed
  payloads.
- Unfolding runs behind the node's data-path semaphore, shared with UDF calls and model runs, and
  charges relay memory for what it holds, waiting when there is no room.
  Before relying on a `MODE NO ACK` ingestor to keep its payloads while every permit is held, read
  `Ingestors` → `When Every Data-Path Permit Is Held`: what each transport keeps or drops while a
  payload waits is the transport's own.
- Give every signaling protocol an explicit `FORMAT` and express the handshake as JAQ:
  `SEND JAQ` programs must each yield exactly one value, and `WAIT JAQ` matchers accept any output
  that is neither null nor false. Match only the fields that matter so acknowledgements carrying
  connection ids or timestamps still match.
- Write signaling steps in the order they must happen; each completes before the next starts, so a
  send that depends on an earlier reply goes after the wait for it. A `WAIT` step may list several
  matchers when their frames may arrive in any order. Use `CAPTURE` on a single-matcher step to
  record values, and read them in later programs through `$state`.
- Use `ACCEPT DATA` on `ON CONNECT` or on the `WAIT` step that must finish before accepting payload.
  Frames arriving before acceptance are dropped. For an outbound client's bounded handshake
  handoff and delivery after readiness, read `Ingestors` → `WEBSOCKETS CONNECTION`.
- Scope rejection to where it applies: `FAIL JAQ` on a `WAIT` step aborts during that step, and a
  `FAIL JAQ` written before `ON CONNECT` applies throughout the handshake.
- Preserve written operation order in schema, relay, junction, deduplicator, reorderer, emitter,
  ingestor, reingestor, generator, and placement ALTER statements.
  Keep dependent wire, internal, codec, and graph-node edits in one model run. A model run is a
  group of consecutive model changes. Nervix applies them in written order and checks the graph
  the entire run leaves. If a resource or reset step separates model runs, check the resulting
  graph of each run on its own. See [Accepted Operations To Execution Steps](../../../docs/src/transaction-quiescence.md#from-accepted-operations-to-execution-steps).
- Declare a deduplicator key with `DEDUPLICATE ON SCHEMA <schema>` followed by `INHERIT`, ordered
  `SET` assignments, or both. Use the schema's field names and exact types. Use a field list or
  `INHERIT ALL EXCEPT` when the key includes only part of the input. Bare right-hand names and
  `input.field` read the original record. `output.field` reads a key field initialized earlier.
  A change to the key definition, including a field rename, clears its history after the pause.
  Use `SET LABELS` for changes to the schema's descriptive labels.
- Choose a reorderer's `MAX TIME` and `FLUSH` knowing what happens to the rows it holds. When its
  node is lost, they continue from the newest copy on a replica, about one publication interval old.
  A planned `STOP`, move, repartition or replacement cuts them instead, and a `MODE NO ACK` source
  does not send them again. Read `Runtime Nodes` → `Reorderer` → `Held Rows When A Node Is Lost`
  before promising recovery.
- Declare a reorderer key with `BY SCHEMA <schema>` followed by `INHERIT`, ordered `SET`
  assignments, or both, under the same construction rules. Rows sort by the schema's field order,
  whatever order the construction writes them in; nulls first, lists element by element with a
  proper prefix first, and equal keys in arrival order. A change to the key, including an edit of the
  key schema's fields, releases the held rows under the old key before the new one applies.
- Pair correlator records by a key: `CORRELATE BY SCHEMA <schema> LEFT <construction> RIGHT
  <construction>`, where each side writes `INHERIT`, ordered `SET` assignments, or both, from its
  own record only. A left `SET` reads `left.field` and a right `SET` reads `right.field`; either
  may read `output.field` it set earlier, and neither reads a bare name, `input` or the other side.
  Put every rule that must hold between a pair, such as an equal amount, into the key as a field
  both sides write; normalize references with functions on each side, such as `lower`. Two records
  pair only when every key field is equal: two nulls are equal, lists compare element by element in
  order. A key that cannot be computed fails only the arriving record. See [Processors →
  Correlator](../../../docs/src/processors.md#correlator).
- Treat JSON, CBOR, and AVRO wire schemas as distinct entity kinds. Their names may coincide, so
  creation, alteration and addressing must select the exact format. For codec reference syntax,
  follow `Schemas And Codecs` → `Codecs`; its head supplies the wire format.
- Use `BYTES` for arbitrary octets, including `ARRAY` and `VEC` elements. Keep branch key schemas
  free of `BYTES`. Check the wire representation and required encoding rule in `Schemas And
  Codecs` → `Codecs`; CBOR and AVRO `bytes` fields need no rule. A cast never converts `BYTES`; use
  the functions of `Expression Functions` → `Bytes, Encodings And Hashes`.
- Declare wire-schema mode after the entity name with `CREATE WIRE <format> SCHEMA <name> MODE
  STRICT|LOOSE`. Change it with `ALTER WIRE <format> SCHEMA <wire_schema> MODE STRICT|LOOSE`;
  the same format-qualified ALTER form owns field evolution.
- Call UDFs only through `udf::<name>(...)`, keep arguments exact-typed, and use `VOLATILE` only
  when the body needs the domain clock or randomness. Roto UDFs are trusted native code; keep
  untrusted custom processing in WASM.
- A `DURATION` UDF argument or result is a `DurationColumn` (`VecDurationColumn` for a list) in the
  Roto signature. Compute with its own operations and write a constant with a unit function such as
  `seconds(30)`; see `User-Defined Functions` → `Roto column operations`.
- A `DECIMAL<p, s>` UDF argument or result is a `DecimalColumn` in Roto. Use
  `VecDecimalColumn` for a flat list. To return different digits, call `rescale` with the
  declared precision, scale and rounding mode. [Decimal Columns](../../../docs/src/udfs.md#decimal-columns)
- A WASM guest receives exact Arrow decimal columns and lists. An oversized decimal the guest
  emits goes to the validation error arms of that output route. [WASM Processor Guests](../../../docs/src/wasm-processor-guests.md#batch-envelope)
- Include Roto `test` blocks with every agent-generated UDF. Creation runs those tests and rejects
  the UDF without persisting it when any test rejects.
- Select `PARAMETRIZED BY <parametrizer>` or `UNPARAMETRIZED` explicitly. Normal processors preserve
  the input's parametrization and branch key. Use a reingestor to enter a parametrization distinct
  from every input relay's or to send records without a branch key. See
  [Runtime Nodes](../../../docs/src/processors.md#reingestor).
- Never design a loop: no route, `SEND TO` error route, correlation timeout or `USING MATERIALIZED
  STATE` read may lead data back to a relay it already passed, so a node never writes into a relay
  it reads, and a retry or feedback path goes through an outside system. Nervix refuses such a
  graph; see [Runtime
  Nodes](../../../docs/src/processors.md#shared-input-and-parametrization-contracts).
- Treat placement rules as path-gated overlays, not connectivity-independent groups. Use
  `REQUIRE COLOCATION` only for a hard same-cluster-node constraint; `PREFER COLOCATION` and
  `SUGGEST SEPARATION` are soft, `NEUTRAL` leaves scheduler heuristics active, and no hard
  separation policy exists. Lower `RANK` values are stronger, unranked rules are the weakest rule
  tier, and equal-rank different-policy claims conflict. A route from error arms to an error relay
  is no placement hop: no rule covers it, a domain-wide rule included, and no corridor runs through
  it. A hop's class follows from the declarations alone, so `PARTITIONS INHERITED` counts as
  several partitions before and after its count is observed.
- For partitioned processors and generators, read [Processors → Partitioned processing](../../../docs/src/processors.md#partitioned-processing)
  and [Placement Policies](../../../docs/src/placement.md). Verify the owner and replicas of every
  unit with `SHOW CLUSTER STATUS` or the node's `DESCRIBE`; size branch retention and buffering for
  all declared partitions. The chapters own locality, materialized reads and whole-node relocation.
- Treat every relay unit as scheduled work with one owner. A direct parametrizer's `PARTITIONS n`
  gives its relay one unit per partition. `CAPACITY` is how many batches each branch can hold in the
  relay, one when it is left out, whatever the partition count. A branch with a slow reader fills
  its own places and holds back its own producers. Each other node that runs a reader of the relay
  has as many places for the branch again. Read [Relay →
  Capacity](../../../docs/src/relay.md#capacity) before raising it. Materialized state adds state
  replicas to that relay; it does not add a separate runtime-node kind. All relays are valid
  placement members and corridor hops. On native 64-bit targets, `CAPACITY` accepts positive
  integers through `18446744073709551615`; creation and alteration preserve the exact capacity
  through storage, replay, and restart.
- Treat `HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT`, and `SYSLOG LISTENER` ingestors as cluster-wide
  listeners and exclude them from placement members. Every other ingestor, a `WEBSOCKETS CONNECTION`
  included, keeps its existing live unit assignments across ordinary schedule recomputation.
  Instance-capable ingestors can have several independent owners. Read the Placement Policies
  relocation section before moving a node with several units; automatic drain and failover preserve
  unit identity.
- Use `RELOCATE <selection> ONTO NODE <node_id> FOLLOW PREFERENCES | IGNORE PREFERENCES;` to move
  chosen work onto a named cluster node. The selection is a kind-qualified list or a
  `FROM ... TO ...` corridor, hard colocation groups always move whole, and the whole unit moves in
  one gated handoff or not at all. It is a one-time move, not pinning.
- An emitter may list multiple `FROM <relay> [WHERE <expr>]` inputs when every relay declares the
  same payload schema. Unlike ordinary processors, those inputs may use differently named
  branches. Collection is per source relay, every branch of it together, so `MAX BATCH SIZE`
  bounds what the emitter holds for the whole relay; remember also that one
  node-wide materialized dependency or message-error relay must be exact-branch compatible with
  every source. An emitter is not a part of any branch: a branch's removal, by TTL or by the limit,
  never discards rows it holds, so a long flush interval costs latency, not rows. Rows of accepted
  input that an attached emitter still holds keep their branch from expiring. Check
  [branch semantics](../../../docs/src/emitters.md#branch-semantics) when combining inputs, long
  flush intervals or required materialized-state waits.
- Give every emitter an explicit transport-supported `MODE` as the final emitter subclause before
  `ENCODE USING`. Include every required variable: all modes declare `RETRY POLICY BACKOFF <d> MAX
  <d>`; asynchronous confirming modes also declare `ACK SEQUENTIAL` or `ACK PARALLEL MAX <n>` and
  `ACK TIMEOUT <d>`. Do not invent a default mode, window, timeout, or retry cadence.
- An emitter retries an outage without limit unless its `RETRY POLICY` ends with `GIVE UP AFTER
  <d>`; then rows still unsent that long after their first failed attempt fail as `unavailable` /
  `publish` through the emitter's error arms, and `GIVE UP AFTER 0s` never retries. Suggest it only
  when the user would rather handle the rows than wait. Never write it on an ingestor's retry
  policy, where it is a parse error. When an external setup prevents an operation, `DESCRIBE
  EMITTER` and `DESCRIBE INGESTOR` show the cause as `misconfigured:`. The host retries from
  `BACKOFF`, growing the delay up to the configured `MAX`. Read [Giving
  up](../../../docs/src/emitters.md#giving-up).
- Check every emitter against its entity's `ON LOST IN FLIGHT` row in Connector Capabilities and
  the table in [Lost in flight](../../../docs/src/emitters.md#lost-in-flight). Where a transfer of
  several messages can break after part of it was written, in the statement's mode and over its
  client's transport, the mode must end with `ON LOST IN FLIGHT RESEND|ASSUME DELIVERED|FAIL`, after
  the retry policy and its `GIVE UP AFTER`; every other emitter refuses the clause, such as a
  `SYSLOG COLLECTOR` over `udp` while one over `tcp` or `tls` requires it. Ask the user which
  outcome hurts less: `RESEND` writes what may already have arrived again (duplicates), `ASSUME
  DELIVERED` counts it as delivered (it may be missing), and `FAIL` hands each message to the error
  arms as `unavailable` / `publish` with its outcome unknown. A change that makes the clause
  required or refused, such as moving a collector between `udp` and `tcp` or a RabbitMQ emitter to
  `MODE NO ACK`, writes the clause change in the same `ALTER`, such as `SET CLIENT stream, SET ON
  LOST IN FLIGHT RESEND`.
- When an application receives constructed graph output, use `CREATE CLIENT CONSUMER EMITTER <name> FROM <relays> TO SCHEMA <output_schema>
  MODE ACK SEQUENTIAL|ACK PARALLEL MAX <n> ACK TIMEOUT <d> RETRY POLICY BACKOFF <d> MAX <d>`.
  Follow route construction with required `BATCH MAX MESSAGES <1..65536> MAX SIZE <bytes>` and an
  explicit `FLUSH` policy. The output schema is exact, and every sensitive value copied into a
  non-sensitive output field needs `leak_sensitive(...)`. Do not create a `CLIENT` model, codec,
  header operation, or direct `VALUES` body for this emitter. An application opens a competing
  consumer with the Rust client's `subscribe_emitter` or the session protocol, receives native
  Arrow, then explicitly ACKs, retries, or rejects each attempt. `ATTACHED` holds ingestor ACKs
  until the application ACKs; `DETACHED` releases them earlier. Retries preserve the bytes
  and delivery identity but use a fresh reference. Consumers are volatile across owner and
  session loss; the Rust client may restore the same handle with a fresh attachment only when the
  domain `START` generation and endpoint contract still match. `ACK TIMEOUT` runs from the moment
  the emitter hands an attempt to the consumer, read or not, and the first attempt left unanswered
  past it ends the consumer, so ask for a window the application answers within it. The first read
  after a session gap, endpoint relocation or such an end reports interruption, and an old delivery
  reference cannot ACK a replacement attempt. Design
  application effects for duplicates and uncertain ACK confirmation. Read `Emitters` → `Client emitters`,
  `Sessions` → `Emitter Consumers`, and the Client Implementation Manual for limits and recovery.
- Use `MAX REQUESTS <positive count>` after an HTTP or ClickHouse client name to limit simultaneous
  requests through that named client on each node. Local emitters share the places, and waiting for
  a place uses none of the request deadline or `GIVE UP AFTER`. A BigQuery, Elasticsearch or
  Snowflake client always needs the clause. Use `ALTER HTTP CLIENT <name> SET MAX REQUESTS <count>`,
  with the client's own connector in place of `HTTP`, to change the limit and `DESCRIBE CLIENT` to
  inspect the answering node's use. See [Limiting active
  requests](../../../docs/src/database-client-pools.md#limiting-active-requests).
- A `BIGQUERY` client requires `MAX REQUESTS <positive count>`, an `EMITTER` block with
  `write_endpoint` and `timeout_ms`, the common `CONFIG` keys `endpoint`, `project`, `dataset` and
  `connect_timeout_ms`, and exactly one way to sign in. Both endpoints must be HTTPS origins with no
  path, query, fragment, or userinfo.
  - On nodes that run on Google Cloud, prefer `workload_service_account = '<account address>'`. It
    needs no `MOUNT`, and each node renews the access by itself. Both endpoints must then be
    Google's own addresses, and the client can't name a `tls_ca_file`. Tell the operator that every
    node that can run the emitter needs a Google identity that may act as that account.
  - Anywhere else, name a confidential mounted `token_file` (plus optional `tls_ca_file`), and renew
    the token with `UPLOAD RESOURCE` and `REBIND RESOURCE` before it expires, usually every hour.
  - `ALTER` can change the account but can't switch a client between the two ways. Create a second
    client and emitter for that.

  A `BIGQUERY TABLE` emitter appends mapped `VALUES` through the Storage Write API `_default` stream
  with required `BATCH` and `MODE ACK RETRY POLICY ...` (no `ON LOST IN FLIGHT`, no `ON CONFLICT`).
  Map optional top-level lists and nested lists to `STRUCT<items ARRAY<...>>` columns. See [BigQuery
  emitters](../../../docs/src/emitters.md#bigquery) and [Signing in to
  BigQuery](../../../docs/src/emitters.md#signing-in-to-bigquery).
- Request/response emitters do not take `ACK TIMEOUT`. ClickHouse, OTEL and Sentry clients require a
  positive `timeout_ms`; SQS or Iceberg object-store clients use it when a request
  needs an explicit bound, which for SQS bounds every request of both directions. A ClickHouse HTTPS address also requires `tls_ca_file` from a mounted
  resource, while HTTP refuses TLS file keys. Its table locator has one or two case-preserving
  dot-separated parts, each quoted by the connector when sent. The emitter's declared retry
  policy owns pacing after that request fails. A ZeroMQ client's `timeout_ms` bounds each send,
  which otherwise waits for as long as the peer reads nothing. Prefer a bound ZeroMQ PULL
  ingestor and a connecting ZeroMQ emitter: the driver never reconnects a connecting PULL socket
  after its peer goes away, and a
  bound emitter can keep failing after one failed publish; read `Ingestors` → `ZeroMQ` and
  `Emitters` → `ZeroMQ`. OTEL clients
  must also select `grpc` or `http/protobuf` explicitly with the required `protocol` key. An OTEL
  endpoint may use a DNS hostname on either protocol: the emitter opens without contacting it, the
  node's resolver answers when an export needs a connection, and the configured hostname remains
  the HTTPS certificate name. An endpoint that does not resolve or answer is a publish failure
  retried on the emitter's declared retry policy, never an initialization error.
- For a ZeroMQ PULL/PUSH pair, use `MODE NO ACK` on both sides and the typed `ZEROMQ CLIENT`
  `addr`, `bind` and required `max_message_size` keys. A PULL ingestor reads frame 0 only and skips messages with no frames;
  PUSH sends one payload frame without a receiver receipt. TCP hostnames use the ZeroMQ driver's
  system resolver. Read [Ingestors](../../../docs/src/ingestors.md#zeromq) and
  [Emitters](../../../docs/src/emitters.md#zeromq) before setting bind direction and deadlines.
- Set the required `max_message_size` in every `NATS CLIENT` before creating its ingestors or
  emitters, to at least the `max_payload` of every server it reaches, 1048576 for the NATS
  default: a server announcing more stops the ingestor or emitter using the client. Read [NATS
  client configuration](../../../docs/src/ingestors.md#nats) for what counts towards this limit
  and how to recover a client that stops.
- Set the required `max_message_size` in every `PULSAR CLIENT` to at least the `maxMessageSize`
  of every broker it reaches, 5242880 for Pulsar's default: a broker announcing more stops the
  ingestor or emitter using the client. Read [Pulsar client
  configuration](../../../docs/src/ingestors.md#pulsar) before choosing it and to recover a client
  that stops.
- Client deadline keys mean the same thing everywhere: `timeout_ms` bounds a whole request,
  name resolution, connection and TLS included, `connect_timeout_ms` bounds establishing a
  connection, the protocol handshake included, and `idle_timeout_ms` bounds how long a connection
  may carry nothing while its connector waits to read. RabbitMQ, Redis, Syslog emitter, ZeroMQ
  emitter and WebSocket clients take `connect_timeout_ms` and allow 30 seconds without it, while a
  ZeroMQ PULL ingestor reads none of these keys; a RabbitMQ client's deadline also covers the AMQP
  handshake and opening the entity's channel, and its `timeout_ms` bounds the round trip that ends
  a `NO ACK` write. A NATS client's `timeout_ms` bounds a Core NATS write through socket flush
  and the full release of a JetStream pull during suspension or close. Set it only on a client that
  `NATS SUBJECT` emitters or `NATS STREAM` ingestors use, because `NATS SUBJECT` ingestors and
  `NATS STREAM` emitters refuse a client that sets it. A Syslog emitter's client
  bounds each frame write by `timeout_ms`. A TLS Syslog listener's client bounds each accepted
  handshake by `connect_timeout_ms`, 30 seconds without it. A TCP or TLS listener's client may close
  idle connections with `idle_timeout_ms`. An `HTTP` client needs `idle_timeout_ms`, written in its
  `CONFIG`, exactly when an `HTTP REQUEST` ingestor reads its answers value by value; for every other
  poll, and for an emitter whose arms test the body, it is optional and ends a silent body before
  `timeout_ms` does. Put each key only on a client whose direction performs the wait it bounds. Read `Ingestors` or
  `Emitters` → `Client Deadlines`, and `Connector Capabilities` for each entity's waits and what
  bounds them.
- An `HTTP REQUEST` emitter or polling ingestor always says what each answer means with ordered
  `ON RESPONSE` arms, written after `HEADERS` (after `MAX BODY SIZE` on the ingestor) and ending
  with `ON RESPONSE ANY <outcome>`; there is no built-in status table. An arm names exact statuses
  or whole hundreds (`409`, `4xx`, comma-separated) and one outcome: `OK`, `RETRY`,
  `MISCONFIGURED`, `REFUSED` or `REFUSED AS DESTINATION LIMIT`. The first arm naming a status
  decides, so put an exact status before its hundred; an arm an earlier one already covers is
  refused. For example `ON RESPONSE 2xx, 409 OK ON RESPONSE 404 MISCONFIGURED ON RESPONSE 408,
  429, 5xx RETRY ON RESPONSE ANY REFUSED`. A refused emitter record or refused poll is a `refused`
  (or `destination_limit`) error with the status as `error.external_code`; a poll's refusal reaches
  the ingestor's own error arms with operation `poll` and the body as `error.payload`. A connection
  or TLS failure never reaches the arms and stays transient. `ALTER … SET ON RESPONSE …` restates
  the whole list; see [Emitters](../../../docs/src/emitters.md#http-response-arms) and
  [HTTP Poll Responses](../../../docs/src/ingestors.md#http-poll-responses).
- For a service that answers `200` and reports a failure in the body, write `RESPONSE FORMAT JSON`
  (or `YAML`, `TOML`, `XML`, `CBOR`, `RAW`) before the arms, followed by `MAX RESPONSE SIZE <bytes>` on an
  emitter, never on an ingestor, whose `MAX BODY SIZE` already bounds the body. Then give an arm a
  condition: `ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'`. The first arm that
  names the status and whose matcher yields neither `null` nor `false` decides; a matcher that fails
  does not match. Put the arm with the condition before the plain arm for the same status, such as
  `ON RESPONSE 2xx OK`, which takes what the condition leaves. `ANY` takes no condition. `CODE JAQ`
  replaces the status in `error.external_code` with a string or number of at most 128 bytes; it needs
  a condition and is refused on `OK`. Have it select the service's code, never a value of the record.
  A body above the bound is a `limit` error and one not in the format a `codec` error, with operation
  `publish` on an emitter and `poll` on an ingestor. `SET RESPONSE FORMAT … ON RESPONSE …` restates the
  clauses and the arms together; see
  [HTTP response bodies](../../../docs/src/emitters.md#http-response-bodies) and
  [HTTP Poll Response Bodies](../../../docs/src/ingestors.md#http-poll-response-bodies).
- For HTTP polling, keep a credential out of the statement: `SHOW CREATE` prints a `HEADERS` literal.
  Declare a `secret.<name>` key on the `HTTP` client and write
  `'authorization' = CLIENT SECRET 'secret.<name>'`; see
  [HTTP REQUEST](../../../docs/src/ingestors.md#http-polling-requests). Change `METHOD`, `HEADERS` or
  `MAX BODY SIZE` in place with `ALTER HTTP REQUEST INGESTOR … SET METHOD …`, `SET|DROP HEADERS`
  or `SET|DROP MAX BODY SIZE`. A poll goes to the client's `endpoint` exactly as written, path and
  query included, so declare one client for each polled resource; a client an `HTTP REQUEST`
  emitter also uses must name an origin, and
  [`HTTP CLIENT`](../../../docs/src/ingestors.md#http-client) lists the keys both directions share.
- A driver's byte bound is a client key that defaults to the driver's own value, which Nervix
  writes explicitly: `http2_stream_window_bytes` (2 MiB) and `http2_connection_window_bytes`
  (5 MiB) on `HTTP`, `PROMETHEUS`, `SENTRY` and `OTEL` clients, and on a `KAFKA` client the
  consumer's `max.partition.fetch.bytes`, `queued.max.messages.kbytes` and `queued.min.messages`
  and the producer's `queue.buffering.max.kbytes`. Lower them on a node that runs many such
  entities; each entity's manual lists its buffers and the key that bounds each one.
- For an HTTP emitter, write `CREATE HTTP REQUEST EMITTER <name> FROM <relay> TO <client> METHOD
  '<method>' PATH '<path>' [HEADERS { … }] [RESPONSE FORMAT <format> MAX RESPONSE SIZE <bytes>]
  ON RESPONSE <statuses> [WHERE JAQ '<matcher>'] <outcome> [CODE JAQ '<program>'] … ON RESPONSE ANY
  <outcome> MODE ACK RETRY POLICY BACKOFF <duration> MAX <duration>` followed by exactly one of
  `ENCODE USING <codec>` or `WITHOUT BODY`. `METHOD` and `PATH` are
  string literals and `HEADERS` has the polling ingestor's form, so the statement fixes the head of
  every request and a record supplies only the body: send different paths through separate emitters
  with their own `WHERE`. Do not add an ACK window, `ACK TIMEOUT`, `NO ACK`, `BATCH` or
  `write_header`; see [Emitters](../../../docs/src/emitters.md#http-request-configuration) for client
  origin and timeout requirements, the method, path and header rules `CREATE` and `ALTER` check,
  bodyless construction, and ALTER rules, which change the head with `SET METHOD`, `SET PATH` and
  `SET|DROP HEADERS`. Declare `Content-Type` in `HEADERS`, and keep a credential out of the
  statement: `SHOW CREATE` prints a literal, so write `'authorization' = CLIENT SECRET
  'secret.<name>'` against a `secret.<name>` key of the client. Each record is one request: route
  `WHERE` filters before any request is prepared, a body the codec cannot encode rejects the record
  through the emitter's error arms before any part of its request is sent, and a retry resends the
  prepared body unchanged with the same head; see
  [HTTP requests](../../../docs/src/emitters.md#http-requests). Complete valid `2xx` response
  headers deliver the record without waiting for the response body. `401`, `403`, `407`, `408`,
  `425`, `429`, and `5xx` retain it for retry; other `3xx`/`4xx` statuses and `101` reject that
  record through the emitter's error arms. An HTTP client follows a redirect, on both sides, only
  with `follow_redirects = true` and only to its own origin, and uses only its declared
  `proxy`, never one from the environment; see [HTTP client
  transport](../../../docs/src/emitters.md#http-client-transport). A retained request holds later
  records behind it, and an `ATTACHED` emitter keeps every unresolved record's upstream
  acknowledgement open. One valid `Retry-After`, in whole seconds or as an HTTP date, can lengthen
  the physical wait up to `MAX`. A lost response can repeat a request the endpoint applied, so give
  the endpoint a stable key in the body, such as an `event_id` field the codec writes; see
  [HTTP retries](../../../docs/src/emitters.md#http-retries-and-acknowledgements). While a request
  is pending after a failed attempt, `DESCRIBE EMITTER` shows that failure's status or transport
  cause as its transient error until the request is delivered. Sent counters count each delivered
  record once and never a refused one, and a `WITHOUT BODY` emitter sends zero payload bytes; see
  [HTTP inspection](../../../docs/src/emitters.md#http-inspection-and-metrics).
- Append to an existing ordinary Elasticsearch index with `CREATE ELASTICSEARCH INDEX EMITTER`.
  Use `TO <client> INDEX '<literal index name>' PROVISIONED`, then optional `DOCUMENT ID <required
  STRING expression>`, `MODE ACK RETRY POLICY` with a loss action, and literal field names in
  `VALUES`. Keep `_id` out of `VALUES`. Each emitter needs `BATCH` and `FLUSH`.
  A named `ELASTICSEARCH CLIENT` requires `MAX REQUESTS`, a pinned `MOUNT`, a verified HTTPS
  `endpoint`, `connect_timeout_ms`, and `EMITTER { timeout_ms = ... }`. In `CONFIG`, choose
  either mounted `api_key_file`, `username` with mounted `password_file`, or
  mounted `bearer_token_file` for a token issued outside Nervix. Upload a new resource version
  and use `REBIND RESOURCE ... FOR CLIENT ...` to rotate it.
  See [Elasticsearch emission](../../../docs/src/emitters.md#elasticsearch) for field types and
  delivery behavior.
- Append to a standard Elasticsearch data stream with `CREATE ELASTICSEARCH DATA STREAM EMITTER`
  and `TO <client> DATA STREAM '<literal stream name>' PROVISIONED`. Include one `'@timestamp'`
  mapping to a required DATETIME in `VALUES`. Supply the event's timestamp at the exact precision
  supported by the stream. Elasticsearch chooses the write index during rollover. `DOCUMENT ID`
  can prevent a repeated create in one backing index, and the same ID can exist in other backing
  indices. See [Elasticsearch data streams](../../../docs/src/emitters.md#elasticsearch-data-streams).
- Append rows to an existing Snowflake table with `CREATE SNOWFLAKE TABLE EMITTER`. Use `TO
  <client> TABLE '<table>'`, `MODE ACK RETRY POLICY`, `VALUES { '<column>' = <expression> }`, `BATCH`
  and `FLUSH`. Write the table and every column exactly as Snowflake stores them: upper case, unless
  the name was created in double quotes. There is no conflict action and no loss action.
  A named `SNOWFLAKE CLIENT` requires `MAX REQUESTS`, a `MOUNT`, an HTTPS `endpoint`, `database`,
  `schema`, `warehouse`, `role`, `connect_timeout_ms`, `status_interval_ms`, `EMITTER { timeout_ms = ... }`,
  and **exactly one** complete mounted credential choice: either `token_file` (programmatic access
  token) or `account`, `user`, and `private_key_file` together (unencrypted PKCS#8 PEM RSA key
  >= 2048 bits for on-demand `RS256` `KEYPAIR_JWT` sign-in; `account` is explicit and independent of
  `endpoint`). Never mix both credential choices on `CREATE` or `ALTER`. The client's user needs
  Snowflake's default `AUTOCOMMIT = TRUE`. Rotate a signing key or expiring token with a new
  resource version and `REBIND RESOURCE`. A lost answer is asked about again under the same request
  ID, but a crash or a stop can still add a row twice, so map a key of your own where that matters.
  See [Snowflake emission](../../../docs/src/emitters.md#snowflake) for column types, grants and
  outcomes.
- Write a supported emitter's optional `BATCH MAX MESSAGES <1..65536> MAX SIZE <bytes>` after the complete
  emitter clause and route construction, before `FLUSH`; it is required for CLIENT, ClickHouse,
  BigQuery, Postgres, MySQL, MongoDB, Elasticsearch and Snowflake emitters and limited to `1MiB`
  for SQS. A batching Sentry emitter needs a codec with `ON EMITTING BATCH`, and a batching
  protobuf codec needs `BATCH MESSAGE`. Compatible rows from successive Arrow carriers in one flush
  may share a payload, but rows from different source relays or branches cannot. For the database
  emitters, the clause bounds each insert or bulk write by row count and the exact size of what it
  carries; for OTEL, it bounds each protobuf export request by successful source-record count and
  uncompressed encoded size, and an OTEL request never combines records of two Arrow carriers; see
  [Emitters](../../../docs/src/emitters.md#batching).
  For Kafka/Pulsar record keys, destination partitions and SQS FIFO group expressions, read
  [Emitters → Envelope Clauses](../../../docs/src/emitters.md#envelope-clauses) and the connector's
  section before choosing the expression and externally provisioned topic or queue.
- Give every client resource mount an explicit `MOUNT <resource> VERSION <u64>|LATEST` clause. Put
  database pool bounds before the mount, and keep a WebSocket client's `WITH SIGNALING PROTOCOL`
  clause before the mount. `LATEST` is resolved when the statement is applied; the stored client
  and `SHOW CREATE CLIENT` contain the resulting number, so later uploads and restarts do not move
  the mount.
- Give every hash map an explicit `FROM RESOURCE <resource> VERSION <u64>|LATEST` clause. `LATEST`
  is resolved when the statement is applied, and the stored hash map and `SHOW CREATE HASH MAP`
  contain the resulting number.
- Pick a hash map's codec by how its file is written: a `JAQ JSON` or `JAQ CBOR` codec reads the
  file value by value (pretty-printed JSON, values over several lines, CBOR sequences), every other
  codec one non-blank line per payload. See
  [Lookups](../../../docs/src/lookups.md).
- Declare connection-pool bounds on every `POSTGRES`, `MYSQL`, `MONGODB`, and `REDIS` client, after
  the client name and before an optional `MOUNT`: `POOL SIZE MIN <u32> MAX <positive_u32>`, in that order,
  with the minimum no greater than the maximum. The clause is required even when only ingestors
  reference the client, and no other client type accepts it. Never put pool sizing in connector
  `CONFIG` or an address query parameter. One pool serves every local user of a named client on one
  node, so size it for the node's whole workload rather than per emitter, and expect one pool per
  node the client is placed on. Read the dedicated `Common` → `Database Client Connection Pools`
  documentation entry before choosing values.
- For a `MYSQL` client's checkout budget, connection lifetimes and minimum-maintenance interval,
  read `Connection lifetimes` in `Database Client Connection Pools`. Keep the checkout budget
  separate from the insert's operation bound, and expect maximum age to allow an active insert to finish.
- A `REDIS` client's command pool and a `POSTGRES` client's pool take `pool_idle_timeout_ms` and
  `pool_max_lifetime_ms`, 10 and 30 minutes by default; Redis never applies them to a Pub/Sub
  ingestor's subscription connection. A `POSTGRES` client also takes `pool_acquire_timeout_ms`, 30
  seconds by default, and `pool_test_before_acquire`, `true` by default. Read `Connection lifetimes`
  in that same pools entry before choosing values; `DESCRIBE CLIENT <name>` shows them, marking an
  omitted one `(default)`. In a `REDIS` client's `EMITTER` block, `timeout_ms` bounds Redis's answer
  to each `PING` and `PUBLISH` of the command pool, with a default of 500 ms. See `Emitters` →
  `Redis Pub/Sub`.
- Give a `POSTGRES` client an absolute `postgres://` or `postgresql://` `addr` URL that sets
  `sslmode` once, to either `disable` or `verify-full`; no other mode is accepted and there is no
  opportunistic fallback. Mounted `tls_ca_file`, `tls_cert_file`, and `tls_key_file` are the
  TLS-file interface, certificate and key must be supplied together, and TLS files require
  `verify-full`. A `POSTGRES TABLE` names `'Orders'` or `'sales.Orders'`, each part sent with its
  case kept; `ON CONFLICT (...) DO UPDATE` needs a target and a mapped column outside it, and
  `MAX SIZE` is at most `1073741822B`. Keep its optional statement `timeout_ms` separate from
  `pool_acquire_timeout_ms`. Read their bounds, native array column requirements and SQLSTATE
  diagnostics in [Emitters → Postgres](../../../docs/src/emitters.md#postgres). Write every connection part in
  `addr`: the driver fills a missing port, user, password or database from the node's `PG*`
  environment and password file, and ignores a query option it does not know. `verify-full` trusts
  the driver's bundled Mozilla roots as well as `tls_ca_file`. Only SQLSTATE classes 21, 22 and
  23 reject a row; a missing table or column, an unmatched conflict target or a missing privilege
  retries on `RETRY POLICY` until it is fixed.
- Give a `RABBITMQ` client an `amqp://` or `amqps://` `addr` that names a host and no port 0; Nervix
  refuses any other address before commit. Mounted `tls_ca_file`, `tls_cert_file` and
  `tls_key_file` require `amqps`; `CREATE` refuses these keys with `amqp`. Certificate and key must
  be supplied together, and the connection presents them to a broker that requires a client
  certificate. Read
  [Ingestors → RabbitMQ](../../../docs/src/ingestors.md#rabbitmq).
- For `RABBITMQ QUEUE` and `RABBITMQ EXCHANGE` emitters in `MODE NO ACK`, ask what to do when the
  broker's answer is lost and write the chosen `ON LOST IN FLIGHT` action after the retry policy.
  When changing an emitter to `NO ACK`, include the choice in that `ALTER` statement. Follow the
  [RabbitMQ publishing contract](../../../docs/src/emitters.md#unroutable-messages-and-publishing-outcomes).
- Treat every route as a newly constructed output. Add `INHERIT` only where that node permits it,
  and initialize every required output field on set-only routes.
- Write the route's error arms for the failures the user wants handled, most specific first, and the
  node's own arms, before its first `TO`, for failures before any route.
- Add `COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]` after a relay input list only when the node
  should assemble input batches before execution. Omission means no additional input collection.
  The policy is per source relay: a processor applies it in each branch, while a reingestor or
  emitter collects all branches of the relay together under one timer and one size boundary;
  correlators configure each side independently. Its duration uses the domain clock and starts when an empty collector receives
  data. Never add it to an ingestor.
- Add `FLUSH EACH <duration> MAX BATCH SIZE <bytes>` or `FLUSH IMMEDIATE` to every flush-based
  route. `FLUSH EACH` is domain-logical and branch-local, in emitters and the Iceberg `COMMIT EACH`
  exactly as elsewhere, while emitter retry backoff, acknowledgement keepalive, emitter
  acknowledgement timeouts, and an HTTP `Retry-After` stay physical. Treat `FLUSH IMMEDIATE` as the
  physical, system-owned 100 µs minimum batching window, not a one-message batch guarantee; domain
  pacing never scales it. Both timers start when an empty route buffer receives data. `MAX BATCH SIZE`
  counts logical Arrow value, offset, and validity bytes, not unused buffer capacity or object
  overhead. Windows use `WIDTH` and `STEP`; WASM output cadence is controlled by the guest. Choose
  `FLUSH` values as latency and boundary-cost controls, not as a throughput lever: `MAX BATCH SIZE`
  only clamps a batch, and the flush tuning guidance in the docs records which emitters benefit from
  larger batches. A flush deadline bounds the hold from above and is never a minimum delay: a
  failover, forced recovery, move, alteration, drain, stop or backup sends held rows early.
- Use delivery-mode `MAX <n>` with `ACK PARALLEL` or an endpoint's `ACK`; an ingestor's `NO ACK`
  and an emitter's `NO ACK` have no in-flight ACK window and never accept `MAX`.
- `STOP` is graceful and has no time limit: it stops intake and waits for the work in motion, the
  acknowledgements on their way back to their sources included, cutting and reporting only held
  work, such as the rows a reorderer holds back. Add `ENFORCE AFTER <duration>` when a stop must end
  by a time, or `CANCEL AFTER <duration>` to call the request off; never both. A `STOP` on a
  stopping domain joins its stop. `Domains And Time` → `Stopping A Domain` has the contract.
- `SYNC <level>` has everything a running domain keeps saved now and answers when it is that safe:
  `DURABLE TO OWNER`, `DURABLE TO <n> REPLICAS`, `DURABLE TO ALL REPLICAS`, or `IN MEMORY TO` one of
  the replica counts. Write both parts of the level; neither has a default. A level with replicas
  needs `RUNTIME_STATE_REPLICA_COUNT` of at least that many, and the default is 1. It pauses
  nothing, has no time limit unless you add `CANCEL AFTER <duration>`, and never runs inside a
  transaction. It is no backup, and its answer names the states that have no saved form. `Domains
  And Time` → `Saving A Domain On Request` has the statement.
- To answer whether state is safe, name the loss first: a crash, a power failure or a server that
  never returns. [Saving State](../../../docs/src/shutdown.md#saving-state) says when each kind of
  state is saved and copied and what each level of a `SYNC` protects against. Check that the replica
  count is not 0 where a server may be lost, that the level is `DURABLE` where every server can lose
  power at once, and that the user counts on no state without a saved form. Suggest a `SYNC` after a
  `DELETE ... STATE` or `UPDATE ... STATE` that a crash must not undo.
- End a wait by hand with its id: `CANCEL '<id>';` calls a `STOP` or a `SYNC` off and cuts nothing,
  `ENFORCE '<id>';` forces a `STOP` through and cuts unfinished work; it refuses a `SYNC`. Both work
  from any session and never inside a transaction. The id is the statement's execution reference: it
  is printed when the statement begins to wait, and `SHOW OPERATIONS;` lists every waiting one with
  what it waits for. Closing a client or a protocol `CancelRequest` ends only that client's wait for
  a `STOP`, never the operation, but a `SYNC` ends with it.
- Do not promise that an emitter's `NO ACK` survives a stop on every emitter. A `STOP`, a replacement
  or a node shutdown sends what a Kafka producer still queues, awaits the receipts of what a Pulsar
  producer accepted and waits for an MQTT QoS 0 client to send what it holds, all within its
  deadline, reporting what is outstanding when it passes. Choose an `ACK` mode where a stop must not
  lose emitted records; `Emitters` → `ACK Semantics And Effective Delivery` has the rule.
- Name the connector and entity in every emitter head, such as `CREATE KAFKA TOPIC EMITTER`,
  `CREATE HTTP REQUEST EMITTER`, `CREATE OTEL METRICS EMITTER`, `CREATE ICEBERG TABLE EMITTER`, or
  `CREATE PROMETHEUS EXPOSITION EMITTER`.
  After `TO`, write its reference, quoted external locator and entity options, then `MODE`, then
  its codec, `VALUES` mapping or `WITHOUT BODY`. Client consumers use `TO SCHEMA <schema> MODE ACK`.
  `PROMETHEUS EXPOSITION EMITTER` targets a domain `PROMETHEUS ENDPOINT` (`TO <endpoint>`), takes
  no `MODE` and no `INSTANCES`, writes
  `METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE | HISTOGRAM BUCKETS (<bound>, ...))` (buckets
  are required for `HISTOGRAM`, refused for `COUNTER`/`GAUGE`, non-empty, finite, strictly
  increasing, with no explicit `+Inf`), `MAX SERIES <n>` (documented histogram memory bound:
  `MAX SERIES × (buckets + 3)` samples), closed `VALUES { value = <expr> }`, and optional
  `LABELS { '<name>' = <expr>, ... }` (STRING only; `__`-prefixed, `domain`, and `emitter` are
  reserved, and `le` is additionally reserved on `HISTOGRAM`; emitters in one domain sharing a
  metric family must agree on kind, `HELP`, label names, and histogram buckets).
  Iceberg resolves its storage backend from its client; put required `NAMESPACE`, then `LOCATION`,
  `CATALOG` and `COMMIT EACH` before `MODE`. Put OTEL attributes, resource and scope with `VALUES`
  after `MODE`, then the required `BATCH MAX MESSAGES <n> MAX SIZE <bytes>`. Write closed `VALUES`
  keys (OTEL signal fields and Prometheus exposition `value`) without quotes in exact lower case;
  keep `ATTRIBUTES`, `RESOURCE`, `LABELS`, and database column `VALUES` keys quoted.
  Use the stored kind in every emitter ALTER head. `SET TO` requires that entity's complete body,
  including its payload selection; changing the connector or entity requires drop and create. Change
  one part in place with `SET <locator>`, `SET|DROP <option>`, `SET MODE`, `SET|DROP <envelope
  clause>`, the construction operations and the error arm changes; see `Emitters` → `Altering
  emitters`.
  External table and collection names retain case. Keep client/schema/codec references as identifiers.
- Put an explicit processor or emitter `ATTACHED | DETACHED` mode after the complete inputs and
  optional `COLLECT FOR`; on a correlator use the position after `RIGHT FROM`. Read `Processors`
  → `Shared input and parametrization contracts` and `Emitters` → `Statement heads and external
  names` for clause order and defaults.
- Name the connector and entity in every ingestor head, such as `CREATE KAFKA TOPIC INGESTOR`,
  `CREATE HTTP ENDPOINT INGESTOR`, or `CREATE SYSLOG LISTENER INGESTOR`, and write the body after
  `FROM` without a connector keyword. Reference a client of the head's connector, and pair
  `HTTP ENDPOINT` with an `HTTP ENDPOINT` declaration and `WEBSOCKETS ENDPOINT` with a
  `WEBSOCKETS ENDPOINT` declaration. The endpoint head selects its fields; see `Ingestors` →
  `HTTP ENDPOINT And WEBSOCKETS ENDPOINT` for the declarations and optional signaling clause.
  Write every ingestor's `MODE`, using `MODE NO ACK` where nothing waits on an
  acknowledgement and only the modes `Ingestors` → `Delivery Modes` lists for that entity.
  For a sender deciding whether to retry an interrupted HTTP request, read the endpoint response
  contract in the same `Ingestors` chapter. An unknown outcome can include records that reached
  the graph.
- Write external names as string literals spelled exactly as the external system names them:
  topics, consumer groups, subscriptions, queues, channels, subjects, queue groups, and MQTT topic
  filters, within the rules in `Ingestors` → `External Names`. Keep Nervix references such as
  clients, endpoints, schemas, codecs, and relays bare identifiers.
- When an application publishes typed batches itself, use a client ingestor:
  `CREATE CLIENT PRODUCER INGESTOR <name> FROM SCHEMA <schema> MODE ACK SEQUENTIAL|ACK PARALLEL MAX
  <n> ACK TIMEOUT <d> RETRY POLICY BACKOFF <d> MAX <d> ON QUIESCE SUSPEND`, with no client, codec,
  `DECODE USING`, headers, or `NO ACK`. Producers are opened through the client library or session
  protocol, not with a statement. Read `Ingestors` → `Client Ingestors` before explaining
  outcomes, limits, or what ends a producer. Use the row outcomes to decide what to retry.
  A failed or unknown row may already have had effects. The Rust client restores a desired
  producer across a session gap or relocation only while the domain `START` generation and
  endpoint contract still match. It never resends a batch merely because its outcome is missing.
- End every transport ingestor body with an explicit declared `ON QUIESCE` body
  immediately before `DECODE USING`. Write a positive `MAX SIZE` with `BUFFER`. An `HTTP ENDPOINT`
  in `MODE NO ACK` can use `RESPOND IMMEDIATE` or `RESPOND AFTER RESUME`. A
  `WEBSOCKETS ENDPOINT` in `MODE NO ACK` uses `RESPOND IMMEDIATE`. A buffered endpoint in `MODE ACK`
  uses `RESPOND AFTER RESUME`. Either endpoint can use `REJECT RETRY AFTER <duration>` in
  either mode. Connected sources write `ON OVERFLOW DROP OLDEST|DROP NEWEST` after the buffer size.
  Use the same bodies in `SET QUIESCE`. Write every `MQTT TOPIC` ingestor's `SESSION CLEAN` or
  `SESSION PERSISTENT` and its `QOS 0`, `QOS 1` or `QOS 2` before `MODE`, and use its `ACK` modes
  and `SUSPEND` only with `SESSION PERSISTENT` at `QOS 1` or `QOS 2`. Write every `MQTT TOPIC`
  emitter's `QOS 0`, `QOS 1` or `QOS 2` before `MODE`, with `NO ACK` only at `QOS 0` and `ACK` only
  at `QOS 1` or `QOS 2`. Do not invent a default or use a mode offered by another entity.
- A server endpoint WebSocket keeps its route and signaling protocol for the connection. After
  its ingestor stops or is replaced, reconnect to use the new ingestor; after signaling, the next
  refused payload on the preceding connection closes with 1013. Configured routes without a live
  intake reject with HTTP 503, while withdrawn routes return 404. A node that has not installed a
  revision since it started answers 503 for every unpublished route, never 404. Another domain
  sharing the host and path retains its own intake when a domain is stopped.
- Declare all three required WASM limits immediately after `FILE`, in order: `MAX FUEL
  <positive_u64> MAX MEMORY <positive_byte_size> MAX TABLE ELEMENTS <u64>`. Fuel is reset per
  logical guest operation; memory caps each branch guest's Wasmtime linear memory, and table
  elements cap its table's slots. Every live guest's memory and table also count against its
  node's state-read memory, where a guest waits for room; see
  [Guest Memory On A Node](../../../docs/src/wasm-processor-guests.md#guest-memory-on-a-node).
  If you are checking a guest module for upload, use the required exports listed in
  [WASM Processor Guests](../../../docs/src/wasm-processor-guests.md#contract-summary).
- Write the optional `ON REJECTED STATE PRESERVE|RESET` after the last `TO` clause. It answers only
  a guest's own verdict on the snapshot it was handed, and it defaults to `PRESERVE`. Offer `RESET`
  only when the user accepts losing that branch's computation state, and say that it replaces the
  lifetime once rather than retrying. Never present it as a recovery for a compile, initialization,
  fuel, memory, storage, replication, or authority failure; the policy discards state for none of
  those under either value. Only an owner loss whose forced recovery cannot prepare the new owner
  recreates guest state without the guest's verdict.
- To remove or update rows of a WASM processor's guest-declared state table without refusing or
  losing messages, use
  `DELETE WASM PROCESSOR <processor> STATE <table> [WHERE <condition>] [CANCEL AFTER <duration>];`
  or
  `UPDATE WASM PROCESSOR <processor> STATE <table> SET <field> = <expression>[, ...] [WHERE <condition>] [CANCEL AFTER <duration>];`
  outside a transaction. The table must be declared with `allows_delete` or `allows_update`; a
  read-only table refuses the statement with every guest table's allowed changes before anything
  runs. Do not emit `RESET WASM PROCESSOR ... STATE` (removed).
- To inspect WASM guest-state progress or guest-declared tables, use
  `SHOW WASM PROCESSOR <processor> STATE <table> [WHERE <condition>] [LIMIT <n> [AFTER '<continuation>']] [FORMAT TEXT|JSON];`
  (`<table>` is `header` or any table declared by `nervix_state_tables`).
  For `header`, read each branch's generation, published/persisted/replicated revisions, save
  status, and recovery fields; for guest-declared tables, read the typed rows and any per-branch
  `branch_failures`; follow a returned continuation with `AFTER` to page the rest. Copies that trail
  the published revision hold no message up. `DESCRIBE WASM PROCESSOR <processor>;` prints only the
  binding and each unit's summary of those counts and revisions. See `Runtime Nodes` and
  `WASM Processor Guests` for the meaning of each revision.
- Write error arms as `ON <class> ERROR [WHERE <condition>] <action> ... [RETHROW]` after a route's
  `FLUSH`, or an emitter's, or once before a node's first `TO` for the node's own failures before
  any route (codec, `RATE LIMIT`, admission, `FILTER WHERE`, keys, `CORRELATE BY` keys, window
  admission, WASM guest failures); a generator has no list of its own. The two lists are
  independent: what a route's arms rethrow or miss never reaches the node's arms. Always write the
  class: `ANY`, `REJECTED`, `FAILED` or one error
  class. The first arm whose class covers the error and whose `WHERE` holds runs, so put a narrower
  arm above a wider one; an arm that can never run is refused. A route needs no arm: what none
  handles is reported and not acknowledged. `DROP` and a completed `SEND TO` acknowledge the row,
  `RETHROW` returns it to its source without an event or a warning, and only `LOG` reports. Set
  every required field of the error relay's schema in each `SEND TO ... SET`, because an arm that
  leaves one unset is refused; an optional field left unset is null. Change
  single arms by the number `DESCRIBE` shows, with `ALTER ROUTE TO <relay> ADD <arm> AT <n>`, `DROP
  ON ERROR <n>` or `REPLACE ON ERROR <n> <arm>` for a route, and the same operations written
  directly for the node's own list; window processors, correlators, inferencers and WASM processors
  accept only these in their `ALTER`. See [Message
  errors](../../../docs/src/processors.md#message-errors).
- On a flush-based route, treat an error arm's `SEND TO` as a separately buffered error output
  governed by that route's same interval and maximum batch-size boundaries. What a node's own arms
  send is delivered at once, under no route's `FLUSH`. A failure that names no row reaches no arm
  and is always reported.
- Declare the error relay with the input route's exact parametrizer, or unparametrized for an
  unparametrized input. See `Runtime Nodes` for the branch and error-record contract.
- Write an emitter's error arms against the emitter's input: every row error, a destination's or
  application's refusal, a failed publish and a give-up included, reads the source row as `input`.
  An emitter whose route builds its record, with `ENCODE USING` or a client consumer's `TO SCHEMA`,
  also offers that record as the all-optional `partial_output`, so assign its fields only to
  `OPTIONAL` error-relay fields. See [Error arms](../../../docs/src/emitters.md#error-arms).
- Require explicit sensitive-value leakage for external emission. Never place real credentials in
  an example unless the user explicitly supplied and requested them; prefer obvious placeholders.
- Preserve connector configuration as the documented string key/value surface. Do not translate
  options between different client libraries.
- Use only connector kinds listed in the current Ingestors and Emitters documentation. Treat
  connector syntax retained in older examples or configurations as invalid.
- For syslog, read the dedicated `Common` → `Syslog` documentation entry. Reference the predefined
  singleton wire schema with a `SYSLOG CODEC` head, keep the format independent of the UDP/TCP/TLS
  client transport, and use only the documented `SYSLOG LISTENER INGESTOR ... MODE NO ACK` ingestor
  and `SYSLOG COLLECTOR EMITTER ... MODE NO ACK` forms. Read its `Client`, `Quiesce` and `Emitter`
  sections before choosing direction-specific keys, promising retention across a suspension, or
  sizing a frame; a successful collector write confirms local socket acceptance and flush. A
  `tcp` or `tls` client a listener reads must write `max_connections`, the most connections the
  listener holds on each node; it has no default, and a collector refuses the key.
- For a Sentry emitter, reference a `SENTRY CLIENT` containing the project DSN and a positive
  `timeout_ms`, and use a codec that emits one Sentry event JSON object per record. Do not add header
  writes to the Sentry route.
- List topics, queues, streams, tables, buckets, catalogs, namespaces, collections, and other
  external prerequisites separately. Nervix does not create them as a side effect of starting a
  node.

## Deliver usable configuration

When authoring a graph, provide:

1. Assumptions and external prerequisites.
2. Ordered command phases, separating client-local commands from transactional server statements.
3. Complete Plexus with consistent names and no unexplained ellipses. Use placeholders only for
   genuinely deployment-specific values such as endpoints, credentials, file paths, and external
   entity names.
4. A short verification sequence using the relevant `SHOW`, `DESCRIBE`, lookup, or subscription
   commands.

Use `DESCRIBE RELAY <relay>;` to verify its owner and optional state replicas; an ordinary relay
reports no replicas. Use `DESCRIBE JUNCTION <junction>;` when the verification should include a junction's stored
routing contract, scheduled placement, and local edge metrics.

Use `SHOW PLACEMENTS;`, `DESCRIBE PLACEMENT <placement>;`, and `DESCRIBE DOMAIN;` to verify rule
coverage, hop classes, effective policies, exact unit groups, and domain-wide scope. For a node
rule they also show the matching nodes, each unit's satisfaction and the units violating or waiting,
and `SHOW CLUSTER STATUS;` marks them `violates=` or `waiting_for=`. Use
`DESCRIBE RELOCATION ...;` with the clauses of a planned `RELOCATE` to inspect the unit it would
move, its quiesce level, the relays its hold would gate, and the preferences it would leave
unsatisfied.

Before returning the configuration, trace every reference to its declaration and check schema,
branch, construction, flush, error, sensitivity, transaction, and external-provisioning contracts.
Check every resulting graph for loops. Follow ordinary routes, materialized state reads,
correlation timeouts, and `SEND TO` from both a route's error arm and a graph node's own error arm.
For example, sending a junction's failed row to the relay that feeds it would create a loop.
See [Processors](../../../docs/src/processors.md#shared-input-and-parametrization-contracts).
Check that every streaming or batching emitter whose entity can break a transfer partway, in its
mode and over its client's transport, states `ON LOST IN FLIGHT`, and that no other emitter does.
If the public docs do not establish a requested capability, say it is not documented as supported
instead of inventing syntax.

For cluster user workflows, directory authority, immutable account identity, session cutoff, and
bootstrap retirement, read [Cluster Users](../../../docs/src/cluster-users.md) and
[Cluster User Management](../../../docs/src/cluster-user-management.md).
For password creation policy, read [Node Settings → Password Creation Policy](../../../docs/src/node-settings.md#password-creation-policy)
and [Cryptography → Password Credentials](../../../docs/src/cryptography.md#password-credentials).
Use the committed cluster setting for creation cost; preserve the documented startup, replay and restore rules.
Give `CREATE USER`, `ALTER USER … SET PASSWORD` and `--initial-user-password` a password of at least 15 characters and at most 128
bytes, the [password profile](../../../docs/src/cryptography.md#the-password-profile); Nervix refuses any other.
Prefer interactive entry over TLS rather than shell arguments, source files, or `?auth=` browser URLs;
`nervix-cli` and the web console omit password-bearing commands from REPL history and redact passwords in
diagnostics, previews, and autocomplete.
Inspect committed cluster accounts without selecting a domain using `SHOW USERS [LIMIT <n> [AFTER <name>]]`,
`SHOW CURRENT USER`, `DESCRIBE USER <name>`, and `SHOW CREATE USER <name>` (all accepting optional
`FORMAT TEXT | JSON`, defaulting to `TEXT`; see [Plexus Overview](../../../docs/src/plexus-overview.md)).
`SHOW CREATE USER` prints an unquoted `<redacted>` password marker that must be replaced with a valid
password before executing.

For node CPU semaphore permits, memory ceilings, native runtime threads and derived
watermarks, read [Node Settings → Execution Capabilities](../../../docs/src/node-settings.md#execution-capabilities)
before suggesting local overrides or interpreting DESCRIBE CLUSTER capacity lines.

For domain drain, entity gates, remote acknowledgement timing, local branch expiration and replica
cadences, when a stop still under way is reported, payload unfolding or local ingest and snapshot
capacity, read
[Node Settings → Data-Plane Runtime Policy And Capacity](../../../docs/src/node-settings.md#data-plane-runtime-policy-and-capacity).
Use its class and live-change rules before suggesting server options or an `ALTER CLUSTER SET`
statement. Related remote acknowledgement timings must form one valid committed group.
Preserve the distinction between omitted disk-quota defaults and explicit capacity requests.

For Nervix listener addresses and bounds, distinguish graph endpoint input limits from the controls
shared by public listeners. Before suggesting server flags for HTTP bodies or headers, WebSocket
input or writes, TLS or idle deadlines, or native gRPC, read
[Node Settings → Listener Bounds](../../../docs/src/node-settings.md#listener-bounds)
and the endpoint sections of Ingestors. Graph WebSocket frame and message limits are committed
cluster parameters. Use first-bootstrap flags for the initial values and `ALTER CLUSTER SET`
for a live cluster. Check each node's Data capacity before increasing them. Consult committed
node capabilities when tuning local listener limits or diagnosing an HTTP refusal.
