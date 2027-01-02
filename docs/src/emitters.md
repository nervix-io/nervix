# Emitters

*Plexus, the Nervix graph definition language.*

Emitters publish relay records to external systems or to application consumers through a client
session.

The host exposes each emitter's [failure gauge, retry counters and outcome
observations](metrics-and-observability.md#emitter-outcomes-and-lifecycle) through `/metrics` and
the owner-routed `destination:` section of `DESCRIBE EMITTER`. The gauge follows the current host
and connector failures; retry counters retain the scheduled causes and delays. Record outcomes,
transport acquisition, pool waits, confirmation timeouts and finishes retain their process-local
totals across task restarts.

A typical emitter:

```plexus
CREATE IF NOT EXISTS KAFKA TOPIC EMITTER kafka_notifications
  FROM notifications
  COLLECT FOR 10ms MAX BATCH SIZE 1MiB
  ATTACHED
  TO kafka_main TOPIC 'notifications_out'
    MODE ACK PARALLEL MAX 1000 ACK TIMEOUT 30s
      RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING notification_codec
  INHERIT ALL
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

An emitter defines:

- one or more source relays that declare the same payload schema
- an optional input collection policy
- optionally, the [instances](#emitter-instances) it runs, each serving its own input partitions
- the codec used for encoding
- the transport-specific emitter
- the emitter's explicit publishing mode, confirmation window and bound where applicable, and retry
  pacing
- an optional batching clause bounding how many records one external write carries and its encoded
  size, required for database emitters
- the flush policy used to collect a batch before publishing
- whether the branch is `ATTACHED` or `DETACHED`
- route-local codec construction or a direct `VALUES` mapping
- optional ordered header invocations on supported codec emitters
- optional [envelope clauses](#envelope-clauses) and properties its entity declares, which set what
  its transport carries beside each payload
- optional ordered materialized-state dependencies

## Statement heads and external names

Every Plexus emitter names its connector and entity before `EMITTER`:

```plexus,ignore
CREATE [IF NOT EXISTS] <CONNECTOR> <ENTITY> EMITTER <name>
  FROM <relays> [COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]]
  [INSTANCES <count> | INSTANCES PER PARTITION]
  [ATTACHED | DETACHED]
  [USING MATERIALIZED STATE <relay> <policy> [, ...]]
  [MEMORY REQUEST <bytes>]
  TO <reference> [<LOCATOR> '<external name>'] [<entity options>]
    MODE <entity publishing policy>
    <ENCODE USING codec | VALUES {...} | WITHOUT BODY>
  [<construction>]
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH <policy>
  [<error arm> ...];
```

The declared pairs are `CLIENT CONSUMER`, `HTTP REQUEST`, `KAFKA TOPIC`, `PULSAR TOPIC`,
`RABBITMQ QUEUE`, `RABBITMQ EXCHANGE`, `REDIS PUBSUB`, `MQTT TOPIC`, `NATS SUBJECT`, `NATS STREAM`, `ZEROMQ PUSH`, `SQS QUEUE`,
`SENTRY EVENT`, `SYSLOG COLLECTOR`, `OTEL LOGS`, `OTEL TRACES`, `OTEL METRICS`,
`PROMETHEUS EXPOSITION`, `CLICKHOUSE TABLE`, `BIGQUERY TABLE`, `ELASTICSEARCH INDEX`, `ELASTICSEARCH DATA STREAM`,
`POSTGRES TABLE`, `MYSQL TABLE`,
`MONGODB COLLECTION`, `SNOWFLAKE TABLE` and `ICEBERG TABLE`.
A client consumer uses `TO SCHEMA <schema> MODE ACK ...`, with native output in place of a codec.
All other destinations name a configured client. An Iceberg destination names its storage client;
Nervix resolves S3, GCS or Azure Blob from that client's kind. Its `NAMESPACE`, `LOCATION`, `CATALOG` and
`COMMIT EACH` options precede `MODE`. OTEL metrics retain `METRIC '<name>' UNIT ...` before
`MODE`; `VALUES`, `ATTRIBUTES`, `RESOURCE` and `SCOPE` form their payload section after it.
Database conflict clauses follow `VALUES`.

The optional `INSTANCES` clause follows the complete `FROM` list and its collection policy, and the
optional input acknowledgement clause follows it, before materialized-state dependencies and `TO`.
Omitting the acknowledgement clause selects `ATTACHED`. `MEMORY REQUEST` stands right before `TO`. It
says how much memory one instance normally uses, which Nervix
[plans with](memory-planning.md#write-down-what-you-expect) and never enforces.
Canonical Plexus and `SHOW CREATE EMITTER` always write the mode explicitly in that position.
`ALTER <CONNECTOR> <ENTITY> EMITTER ... SET ATTACHED | SET DETACHED` changes the same input contract.
The head keeps the emitter's connector and entity while that operation changes its body property;
see the [statement-head contract](architecture.md#statement-heads-and-body-properties).

External locators are string literals and retain their exact spelling, including case. Each
entity validates its own name: Kafka and Pulsar topics, RabbitMQ and SQS queues, RabbitMQ
exchanges, Redis channels,
MQTT publication topics and NATS publication subjects. Publication names contain no MQTT or NATS
subscription wildcards. Table names contain 1–128 ASCII letters, digits, `_`, `-`,
`~` or `.`, with uppercase letters preserved. MongoDB collection names follow their own
[namespace rule](#mongodb), including spaces and Unicode: `TABLE 'public.Orders'` and `COLLECTION 'Orders'`
refer to those exact external names. Snowflake tables follow [Snowflake's own
rule](#snowflake-client-settings): the name is one part, and a dot in it separates nothing.
Nervix references such as clients, schemas and codecs remain
bare identifiers. The [capability reference](connector-capabilities.md) gives each locator's rule.

`DESCRIBE EMITTER` exposes the kind and reference on its `to:` line. Dataflow transport labels use
the same connector/entity phrase. `SHOW EMITTERS;` lists the domain's emitters with that phrase
as `to=<CONNECTOR> <ENTITY>`, the codec or `none`, and attachment mode. `SHOW CREATE EMITTER` renders
the complete current statement. The shared [inspection block](connector-contract.md#shared-entity-presentation)
shows options, mode, quiesce, envelope, batch and flush in that order, followed by every error arm
numbered, as `error arm <n>: <arm>`. Emitter quiesce and envelope are `none` for the current Models.

## Branch Semantics

An emitter is the terminal consumer for its source relays. The `FROM` list uses the same
source-local predicate form as other relay-consuming nodes:

```plexus
CREATE KAFKA TOPIC EMITTER combined_notifications
  FROM primary_notifications WHERE input.source = 'primary',
       replayed_notifications WHERE input.source = 'replay'
  TO kafka_main TOPIC 'notifications_out'
    MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING notification_codec
  INHERIT ALL
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

Every listed relay must declare the exact same schema name. Unlike ordinary multi-input
processors, emitter inputs may be unparametrized or use different parametrizers. Each source keeps
its own branch identity until its records cross the successful external boundary.

That means:

- the emitter consumes from all branches of every source relay
- each optional source `WHERE` is evaluated only for that relay
- the current branch remains available internally for compatible materialized-state lookup
- connector envelope and ordering expressions can read `branch.<field>` where the connector
  declares that scope, such as [Kafka keys](#kafka) and [SQS FIFO groups](#sqs)
- branch identity collapses only after successful external publication

A node-wide materialized-state dependency and a relay the error arms send to must be
exact-branch compatible with every source. Consequently, an emitter whose inputs use different
parametrizers cannot configure one branch-bound dependency or error relay across those inputs.

An emitter is not a part of any branch. A row that reaches an emitter has left its branch: the
branch's path ends at the exit from the parametrization subgraph, before the emitter. So the
emitter keeps no branch lifetime of its own. It keeps no list of its sources' branches, applies no
branch TTL or `MAX BRANCHES`, and follows no decision of the parametrizer partition. See
[TTL](relay.md#ttl).

A branch's removal, by its TTL or by the limit, never discards work this emitter holds. Its
unresolved host-buffered rows, its prepared output and a batch it is processing, such as one
waiting for materialized state, stay with the emitter and are delivered on the emitter's own flush.
None of them is left unacknowledged because its branch was removed. A destination that is slow or
unavailable therefore costs those rows latency, however long it holds them back, and never a
negative acknowledgement. Seen from the branch, an attached emitter's answer is one the branch waits
for: while the emitter holds a row undelivered, no branch the row went through on the attached path
[expires](relay.md#ttl). A detached emitter answers when it takes the rows over, and the branch
counts them no further. Rows already transferred to a staging connector keep its commit and
acknowledgement lifecycle. These rules apply with and without `BATCH`, and the emitter retains no
history of completed work.

All emitters declare `FLUSH EACH <duration> MAX BATCH SIZE <bytes>` or `FLUSH IMMEDIATE`, and
`DESCRIBE EMITTER` reports the declared policy on its `flush:` line. `FLUSH`
means Nervix collects an in-memory Arrow batch before handing it to the external emitter. `FLUSH EACH`
is a domain-logical duration, so a paced domain's `TIME RATE` accelerates or slows it; retry
backoff, acknowledgement keepalive, and emitter acknowledgement timeouts stay on the physical clock.

You can change the flush settings with `ALTER ... SET FLUSH` while the emitter waits for its
destination. Buffered records use the new settings. A publish already underway continues with the
records it took and the retry schedule it was following.

While a partial buffer or staging connector holds acknowledged work, the host keeps its source
alive every committed `REMOTE_ACK_ALIVE_INTERVAL` of physical time, 100 milliseconds by default,
including while another input waits for materialized state. A committed change reaches the next beat.
New input does not postpone this beat. The beat acknowledges no records and stops when no work
remains; an active retry supplies its own keepalive instead.
See [Domains And Time](domains-and-time.md) for the full clock split. The
[Plexus Overview](plexus-overview.md) defines the `FLUSH IMMEDIATE` 100 µs minimum batching window.
For most emitters the collected batch is encoded and published on the flush boundary. Iceberg
additionally requires `COMMIT EACH <duration> MAX SIZE <bytes>` as part of its emitter clause: flush
appends the batch's rows to a local Arrow IPC staging file, and commit writes their rows into
Parquet data files and appends those files to the table in one catalog commit. The `SEND TO` of an
error arm buffers failed-message error records separately and delivers them using the emitter's same
`FLUSH` interval or maximum batch-size boundary. Which emitters gain from larger flush batches, and
which publish per record regardless of batch size, is covered by the [flush tuning
guidance](plexus-overview.md).

An emitter may place `COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]` immediately after the
complete `FROM <relay> [WHERE ...] [, ...]` list. This input policy runs before emitter filtering,
construction, encoding, and the required output `FLUSH` policy. Omission means no additional input
collection: each incoming relay batch enters emitter execution directly. When configured, the
emitter collects each source relay on its own, all of that relay's branches together under one timer
and one size boundary, and releases on the timer or the optional size boundary; each branch's rows
then enter execution as a batch of their own. The emitter keeps nothing per branch, so the maximum
size bounds what it holds for the whole relay, and a relay with many active branches releases
smaller, more frequent batches than one with few. Equal keys from branches of different
parametrizers are never collected together, because those branches arrive on different relays.
Branch identity still collapses only after successful publication.

Emitter filtering, construction, headers, direct `VALUES`, encoding, and generated integration
timestamps use the batch's accepted domain execution snapshot. A failed publish keeps that
snapshot with the pending batch across physical retry backoff; retry does not reevaluate
expressions at a later domain time. Explicit source event timestamps remain unchanged. Fields
whose public contract is observation time, such as OTEL `observed_time_unix_nano`, read actual UTC
only at the external export boundary.

## Error arms

An emitter handles the errors of its rows with the [error arms](processors.md#message-errors) it
writes after `FLUSH`, which match, act and resolve a row as a route's arms do. This chapter says
that a record *follows the error arms* when its error is offered to them. An emitter that writes
none has every such error reported and its row refused. These arms are the emitter's only error
handling. A failure that belongs to no single row, such as a connector's failure of a whole batch,
a commit the emitter gave up or a route's buffered output that cannot be assembled, has no policy:
it is always reported, as `emitter '<name>' batch failure in domain '<domain>': <cause>`, and every
row the failed work held is refused.

An arm is written against the emitter's input, whichever row error it handles. Its `WHERE` and the
`SET` of each `SEND TO` read the failed row's original source record as `input`, the materialized
state its batch was read with as `relay_state.<relay>`, and the structured `error`. When the
emitter's route builds the record it publishes, a codec record or a client consumer emitter's `TO
SCHEMA` record, the arm also reads that record as `partial_output`. Its fields are those of the
codec's or the `TO SCHEMA` schema, every one optional: a field the route had not built when the row
failed reads as null, so the error relay field it is written to is `OPTIONAL`. An emitter whose
route builds no record offers no `partial_output`.

```plexus
CREATE CLIENT CONSUMER EMITTER app_output FROM orders
  TO SCHEMA outgoing
    MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
  INHERIT id
  SET cents = input.amount * 100
  BATCH MAX MESSAGES 16 MAX SIZE 1MiB
  FLUSH IMMEDIATE
  ON REJECTED ERROR SEND TO failed_orders
    SET id = input.id,
        amount = input.amount,
        cents = partial_output.cents,
        code = error.class
  ON UNAVAILABLE ERROR RETHROW;
```

The arms read the same scopes for every row error the emitter raises: a failure of its own route, a
record its codec cannot encode, a destination or an application that refuses a record, a publish
that fails for good, and a row given up under [`GIVE UP AFTER`](#giving-up). An error record stays
in the source row's branch. To offer a row that fails after its route ran to arms that read it, the
emitter keeps, with every batch it holds, the source rows its route built the batch's records from,
sharing the source batch rather than copying it, and the batch's materialized state. Arms that read
the error alone, as `LOG`, `DROP`, `RETHROW` and a `WHERE` over `error` do, need neither, so an
emitter whose arms are all such keeps nothing more than the records it publishes. What the emitter
keeps for its error arms is bounded by its `FLUSH` policy, as [Emitter
Batching](./emitter-batching.md#from-a-validated-policy-to-a-payload) describes.

## Emitter instances

An emitter runs one instance unless its statement writes `INSTANCES`:

```plexus
CREATE KAFKA TOPIC EMITTER orders_out
  FROM orders
  INSTANCES PER PARTITION
  TO kafka_main TOPIC 'orders_out'
    MODE ACK SEQUENTIAL ACK TIMEOUT 30s
      RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING order_codec
    PARTITION FROM BRANCH
  INHERIT ALL
  FLUSH IMMEDIATE;
```

`INSTANCES <count>` runs that many instances, and `INSTANCES PER PARTITION` one instance for each
partition of the parametrizer its input relays share. [Partitioned
Branches](partitioned-branches.md#instances) places emitter instances in the partition model,
beside ingestor instances and destination partitions. Instance `i` of `n` serves the input
partitions `p` with `p mod n = i`; with `PER PARTITION`, instance `p` serves partition `p`. One key
lives in one partition, so one instance publishes all of a key's records, in the order its relay
delivered them. A destination with partitions of its own keeps that order only when it keeps a
key's records in one of them: a Kafka or Pulsar topic does when the emitter writes
`PARTITION FROM BRANCH`, as above, or a `KEY` that is the same for all of a branch's records, and
otherwise spreads the records across its partitions (see [Envelope clauses](#envelope-clauses)).
The order of each key then holds end to end, with two exceptions: under `ACK
PARALLEL` a record retried after a failure follows the records the destination already confirmed, as
[Publishing modes](#publishing-modes) describes, and a driver that sends a request again by itself
can reorder records where its entity's driver limits say so, as a [Kafka](#kafka) producer does
with librdkafka's defaults under `NO ACK` and `ACK PARALLEL`. Records of different keys published
by different instances have no order between them.

Every instance is its own placement unit and task, with its own buffer, `FLUSH` cadence, retry
schedule and backoff, open destination, confirmation window and acknowledgement keepalive. A relay
partition delivers its records only to the instance that serves it, on that instance's node,
whether the partition's owner is the same node or another one. `COLLECT FOR` collects each source
relay partition the instance reads on its own, every branch of it together. A pooled destination
leases from the pool of the node its instance runs on.

The input relays of an emitter with more than one instance share one parametrizer, as the inputs of
a multi-input processor do, or are all unparametrized; `INSTANCES PER PARTITION` requires a
parametrizer. An input that does not share the parametrization is refused when the emitter is
created or altered. A `PER PARTITION` emitter whose parametrizer has one partition runs one
instance.

Each instance is placed independently:

- A `PER PARTITION` instance is placed with its partition, as one placement unit with the
  corresponding partition of every input relay.
- An instance of `INSTANCES <count>` prefers the node that owns most of the partitions it serves.
  A [`REQUIRE COLOCATION`](placement.md) rule between an input relay and the emitter keeps every
  instance with all of the partitions it serves.
- An instance beyond the partition count serves no partition. It is placed and reported as idle,
  and runs no task and opens no destination.

Draining or losing a node moves only the instances it ran. The other instances keep their tasks,
buffers and open destinations. A replaced instance starts from its partitions' undelivered records
as any restarted emitter does.

[Changing the partition count](relay.md#changing-the-partition-count) of the parametrizer the inputs
share gates and drains the emitter together with the parametrizer's relays, so every record placed
by the previous count is published first. Then a `PER PARTITION` emitter runs one instance per
partition of the new count, and instance `i` of `INSTANCES n` serves the new partitions `p` with `p
mod n = i`.

Whether an entity can run several instances is declared by the entity, and the
[capability reference](connector-capabilities.md) lists it. `CLIENT CONSUMER`, `ICEBERG TABLE`,
`MQTT TOPIC` and `PROMETHEUS EXPOSITION` emitters run one instance and refuse the clause with
their reason, such as `ICEBERG TABLE emitters commit through one table writer, so they refuse INSTANCES`:

- a client consumer delivers its rows to application sessions through one consumer stream;
- an Iceberg emitter stages its rows and commits each snapshot of the table through one writer;
- an MQTT broker keeps one session per client identifier, so a second connection with the emitter's
  identifier would take the first one's session over;
- a Prometheus exposition emitter exposes one metric family under its emitter label, so multiple
  instances would duplicate its series identity.

`SHOW CREATE EMITTER` writes `INSTANCES` after the input list and leaves the single default
instance unwritten. `SHOW CLUSTER STATUS` lists each instance as `unit=instance:<i>` with its owner.
`DESCRIBE EMITTER` of an emitter with several instances adds an `instances:` line and one line per
instance:

```text
instances: PER PARTITION
instance 0: node=node-1 status=running partitions=0
instance 1: node=node-2 status=running partitions=1
```

`status` is `running` when the instance's task runs on its scheduled node, `stopped` when that node
reports that it does not, `unknown` when that node does not answer, and `idle` for an instance that
serves no partition, whose `partitions` is `none`. When the inputs are not divided into partitions,
instance 0 reads each of them whole and lists `partitions=all`. Every emitter metric series carries
an `instance` label: the instance index, or `-` for an emitter that runs one instance. A drain that
waits for emitters still publishing names each instance as `<emitter> instance <i>`.

`DESCRIBE EMITTER` reports each instance's publish and commit attempts, preparation, retry and
lifecycle observations under `destination:`. Use `incoming_edges` for traffic from each relay and
`messages_total sent` for records delivered at that emitter's declared boundary. The
[Connector Interaction Metrics](metrics-and-observability.md#connector-interaction-metrics)
inventory defines the matching Prometheus families and their counting points.

Before publishing, a connector checks a destination that must already exist where the external
service offers a read-only lookup. A confirmed missing destination appears by kind and name under
`misconfigured:` in `DESCRIBE EMITTER`. The per-entity
[verification table](connector-contract.md#verification-of-provisioned-entities) lists the checks,
their permissions and when a service can provision the destination as part of its own behavior.

## Publishing modes

Every emitter entity requires `MODE <body>` before its body selection, immediately before
`ENCODE USING` when the emitter uses a codec. There is no implicit mode, confirmation window, ACK
timeout, or retry cadence. `SHOW CREATE EMITTER` and `DESCRIBE EMITTER` render the complete mode.

The shared variables are:

- `ACK SEQUENTIAL` publishes and confirms one record before sending the next.
- `ACK PARALLEL MAX <n>` permits at most `n` records to await confirmation, where `n` is at least
  one. Nervix fills the window, waits for the oldest confirmation when it is full, and completes a
  flush only after every record in that flush has been confirmed. A record retried after a failure
  is published after the records of its window that the destination already confirmed, so a
  failure can reorder the window's records; `ACK SEQUENTIAL` never has a later record confirmed
  before an earlier one.
- `ACK TIMEOUT <duration>` bounds one asynchronous broker confirmation. Expiry is ambiguous, not a
  record rejection: Nervix retries the still-unconfirmed records as an infrastructure failure.
  The broker may have accepted a timed-out record, so confirming modes are at least once and can
  duplicate on this path.
- `RETRY POLICY BACKOFF <duration> MAX <duration> [GIVE UP AFTER <duration>] [ON LOST IN FLIGHT
  RESEND | ASSUME DELIVERED | FAIL]` is required by every mode, `ON LOST IN FLIGHT` where
  [a transfer can break partway](#lost-in-flight) and nowhere else. Retry delays for pending work
  start at `BACKOFF`, double on further attempts by default and cap at `MAX`.

### Failed writes

The per-entity `External outcomes` rows come from each connector's declaration. A definitive
record rejection goes to the emitter's [error arms](#error-arms). Other records keep their own
outcomes. An attempt that fails transiently leaves its unanswered records pending. A setup problem,
such as an HTTP answer an emitter's `ON RESPONSE` arms call `MISCONFIGURED`, also keeps those records
pending and appears under
`misconfigured:` in `DESCRIBE EMITTER` and in connector-interaction metrics. See the
[shared outcome rules](connector-contract.md#failure-and-observation).

A [server back-off hint](connector-contract.md#back-off-hints) can extend a transient wait up to
`MAX`. `DESCRIBE EMITTER` shows what the server asked for and the source on its `server back-off:`
line, for example `server back-off: Retry-After 1h`. The `reconnect backoff:` line shows the
scheduled delay. A setup problem uses the configured delay without a hint. Pending work applies
backpressure while the emitter retries. [Giving up](#giving-up) explains how to bound that wait.

### Giving up

`GIVE UP AFTER <duration>` limits how long an emitter retries one unit of work, measured on the
node's physical clock from the unit's first failed attempt, across reconnects. Until the limit
passes, a retried unit is not an error: it waits and holds back its sources as it would without the
clause. Once it passes, the emitter stops retrying the unit, and every row the unit still holds
fails with an `unavailable` error of the `publish` operation, which the error arms handle like any
row error. The error's message names the limit and the latest failure, such as
`gave up after 10m of retries: HTTP request returned status 503 Service Unavailable`, and its
`error.external_code` carries [the outside system's code](#the-outside-systems-code) of that
failure, such as `503`, where the outside system answered with one. `GIVE UP AFTER 0s` never
retries: the first failed attempt fails its unit's rows.

```text
MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 30s GIVE UP AFTER 10m
```

- A unit of work is a batch of rows the emitter received together. Its clock starts at the first
  attempt that held it and failed to reach or use the destination, including an attempt that found
  no open connection. A batch that only waits for a retry already scheduled has not been attempted
  and has no clock yet. An encoding the node's bounded execution could not take yet judged nothing
  about the destination, so it neither starts nor ends a clock.
- Waiting for a place in a client pool or under `MAX REQUESTS` pauses the clocks of the batches
  held by the attempt. Work after admission and the retry backoff still count.
- A payload the emitter already wrote once, with its exact bytes and members, is retried as one
  unit, so every batch whose rows that payload carries gives up together with the batch whose limit
  passed first.
- A `CLIENT CONSUMER` emitter retries each delivery by itself, so it measures the limit per delivery:
  a failed attempt is a consumer answering that it wants the delivery again, an attempt its
  consumer leaves unanswered for `ACK TIMEOUT`, or an attempt its consumer still holds when the
  consumer ends, because it detached or because the emitter ended it for leaving another attempt
  unanswered. A
  delivery that waits for a consumer to attach has not been attempted. Once the limit has passed,
  the delivery is offered no more and its rows fail as above, the message naming how its latest
  attempt ended.
- Rows the destination already confirmed are never failed, even when the limit passed while the
  attempt that confirmed them was in flight: the emitter decides only between attempts. An attempt
  in flight therefore holds its unit until it ends, which the client's deadline, such as its
  `timeout_ms`, bounds where the entity declares one.
- An attempt that succeeds resolves what it carried, so its rows never give up. Work the emitter
  holds after giving up keeps its own clocks, and once the emitter holds nothing it publishes the
  next rows at once.
- What an Iceberg emitter staged for a catalog commit has its own clock, started at the first
  failed commit attempt. When the limit passes, the emitter drops the staged rows and their staging
  files. The emitter no longer holds those rows, so the failure names none of them: the emitter
  reports it as a batch failure with the class `unavailable` and refuses the rows'
  acknowledgements. Giving up undoes nothing the catalog applied, such as a commit it applied
  without its answer reaching the emitter.
- `GIVE UP AFTER` belongs to emitters only. An ingestor's retry policy paces how soon a payload is
  presented again, and writing `GIVE UP AFTER` on it is a parse error, as
  [Delivery Modes](ingestors.md#delivery-modes) explains.

`DESCRIBE EMITTER` writes the clause on its `mode:` line and shows `give up in:` with how long
remains before the emitter gives up the oldest unit it retries, or `-` while no unit's clock runs.
`nervix_emitter_give_ups_total` counts the units given up, and every failed row also counts in
`nervix_message_errors_total` under the class `unavailable`.

Request/response emitters—SQS, Sentry, OTEL, HTTP, the databases, and Iceberg—do not take
`ACK TIMEOUT`. Except for Iceberg, their client request timeout bounds the response. SQS clients
expose that bound as the optional `timeout_ms` CONFIG key; Sentry, OTEL, ClickHouse, Elasticsearch,
Snowflake and HTTP emitter clients require it. An Iceberg emitter's object-store client bounds each
storage call with its own optional `timeout_ms`, while Nervix sets no deadline on its REST catalog
requests, as [Iceberg retries](#iceberg-retries) describes. For every emitter, Nervix accounts for
records individually wherever the transport exposes individual results: delivered records acknowledge
upstream, definitively invalid records follow the error arms, and a retry resends only records
that are neither delivered nor rejected. An ambiguous or infrastructure-wide failure never
discards a record by itself. Only a transfer that broke after part of it was written leaves records
whose outcome nobody knows, and the statement's [`ON LOST IN FLIGHT`](#lost-in-flight) decides
whether they are sent again, counted as delivered or failed.

| Emitter | Mode forms | Publish success boundary |
| --- | --- | --- |
| Kafka | `NO ACK`; `ACK SEQUENTIAL`; `ACK PARALLEL MAX <n>` | Local producer-queue acceptance for `NO ACK`; one delivery report per record for `ACK` |
| Pulsar | `NO ACK`; `ACK SEQUENTIAL`; `ACK PARALLEL MAX <n>` | Producer acceptance for `NO ACK`; one broker receipt per record for `ACK` |
| RabbitMQ | `NO ACK`; `ACK SEQUENTIAL`; `ACK PARALLEL MAX <n>` | The channel's answer to one round trip after each write for `NO ACK`; publisher confirm for `ACK` |
| MQTT | `NO ACK` at `QOS 0`; `ACK SEQUENTIAL` or `ACK PARALLEL MAX <n>` at `QOS 1` or `QOS 2` | Client acceptance at `QOS 0`, `PUBACK` at `QOS 1`, or `PUBCOMP`, which completes the QoS 2 handshake, at `QOS 2` |
| NATS SUBJECT | `NO ACK` with a required `ON LOST IN FLIGHT` action | The Core NATS write's queued bytes drained and flushed on the same connection, without a server round trip; a broken write settles its handed-over records by the declared action |
| NATS STREAM | `ACK SEQUENTIAL`; `ACK PARALLEL MAX <n>` | JetStream `PubAck` for each record |
| Redis Pub/Sub | `NO ACK` | Server acceptance of `PUBLISH`; the subscriber count is not a delivery guarantee |
| ZeroMQ | `NO ACK` | Socket acceptance |
| Syslog COLLECTOR | `NO ACK` | The local socket accepts and flushes the complete frame; no remote delivery acknowledgment. Over TCP or TLS, the frames a write had put on a connection that broke are settled by `ON LOST IN FLIGHT` |
| SQS | `ACK` | Successful per-record or per-entry service response |
| Sentry | `ACK` | A `2xx` answer to the event's one-event envelope |
| OTEL | `ACK` | Successful OTLP Export response; `partial_success` is acknowledged with a warning |
| Elasticsearch INDEX, DATA STREAM | `ACK` with a required `ON LOST IN FLIGHT` action | One checked Elasticsearch Bulk create result for each document. |
| ClickHouse TABLE | `ACK` with a required `ON LOST IN FLIGHT` action | A successful insert result. If an upload starts and the result is lost, the declared action settles that insert's rows. |
| Postgres, MySQL | `ACK` | Successful insert/write result |
| MongoDB | `ACK` | The server's answer that it applied the document, from a successful write or from a failed one, such as a write whose write concern the deployment could not satisfy |
| Snowflake TABLE | `ACK` | Snowflake's answer that the insert added exactly the rows it was sent. After a lost answer the emitter asks about the same insert again, as [Lost Snowflake answers](#lost-snowflake-answers) describes |
| Iceberg | `ACK` | Successful catalog commit |
| HTTP | `ACK` | Complete successful response headers |
| Client | `ACK SEQUENTIAL`; `ACK PARALLEL MAX <n>` | A current consumer attempt's explicit application ACK |
| Prometheus Exposition | None (no `MODE` clause) | The emitter applies each valid row in memory to its exposition series and republishes the snapshot for scraping |

### Lost in flight

A transfer that carries several messages over one connection can break after part of it was
written: the connection closes, resets or stops answering while the emitter is still writing. The
messages written before the break may or may not have reached the destination, and nothing the
transport answers can tell. An entity whose transfers can break this way declares it, with the
modes and client transports where it holds, and its statements must say what happens to those
messages with `ON LOST IN FLIGHT`, written after the retry policy:

```text
MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT ASSUME DELIVERED
```

- `RESEND` writes them again with the messages the transfer never wrote, so a destination that
  kept them receives them twice.
- `ASSUME DELIVERED` counts them as delivered and acknowledges them upstream, so a destination that
  did not keep them never receives them.
- `FAIL` gives each of them an `unavailable` error of the `publish` operation saying its outcome is
  unknown, with no `error.external_code`, which the emitter's error arms handle like any row error.

The messages the transfer never wrote stay pending under every action and are written again under
the retry policy, and `GIVE UP AFTER` limits how long they, and the messages `RESEND` keeps, are
retried. Nervix never guesses what the destination kept: the connector reports which messages were
written, and the statement's action alone decides what happens to them.

The clause is required where the entity's declaration says a transfer can break partway, in the
mode the statement writes and over its client's transport, and refused everywhere else, by name: an
entity whose transfers cannot break partway refuses it as `<entity> emitters take no ON LOST IN
FLIGHT`, and a client whose transport cannot break partway refuses it with the transport named. The
registry checks the rule on the complete result of every change: a `CREATE`, a `SET MODE`, a
`SET CLIENT`, or a client replaced in the same transaction. A change that moves an emitter between
a transport that requires the clause and one that refuses it writes its clause change in the same
statement, such as `SET CLIENT stream, SET ON LOST IN FLIGHT RESEND`, or a `SET MODE` that writes or
leaves out the clause. `SET ON LOST IN FLIGHT <action>` changes the action of the emitter's current
mode and keeps the rest of it.

| Emitter | Where a transfer can break partway | Transfer |
| --- | --- | --- |
| RabbitMQ QUEUE and EXCHANGE | `MODE NO ACK` | The messages written before the channel was lost or the round-trip answer missed its deadline, including a message whose write had started |
| Syslog COLLECTOR | `MODE NO ACK` over a `tcp` or `tls` client | The frames of one write on one connection, a partly written frame included |
| NATS SUBJECT | `MODE NO ACK` over Core NATS | The records one write handed to the client before it lost its connection or timed out without completing its flush |
| Elasticsearch INDEX, DATA STREAM | `MODE ACK` over HTTPS | Documents handed to the HTTP upload whose corresponding create result is unknown |
| ClickHouse TABLE | `MODE ACK` over HTTP or HTTPS | The rows of one insert that started uploading before its connection broke or its reply timed out |

Every other emitter takes no `ON LOST IN FLIGHT`.

`DESCRIBE EMITTER` writes the clause on its `mode:` line. Its `destination:` section counts the
messages each action settled in `nervix_emitter_records_lost_in_flight_total` by `action`, and its
`lost_in_flight_last` line shows the latest occurrence: the action, how many messages it settled
and the execution time of the batch the first of them came from, or `-` before the first. Each
occurrence is also logged at `debug`.

### The outside system's code

When an outside system refuses a row, or answers a failed attempt, with a code of its own, the
row's error carries that code as `error.external_code`, spelled exactly as that system spells it:
`23505` from Postgres, `1062 (23000)` from MySQL, `422` from an HTTP server, `MSG_SIZE_TOO_LARGE`
from a Kafka broker. Each entity's reference below states under **External code** which code space
it fills and the form a code takes there; an entity whose destination answers with no code of its
own says so, and its field is null. A row the emitter or its client refuses before the outside
system answers, such as a record over `MAX SIZE` or over a limit the client checks itself, carries
no code either, nor does a failed attempt that got no answer, such as a connection that never
opened. A code never quotes a row's values, so a route can copy it into a field of its error
record:

```text
ON ANY ERROR SEND TO rejected SET seq = input.seq, external_code = error.external_code
```

### Client emitters

<!-- connector-matrix:emit-client-consumer:start -->
```plexus,ignore
CREATE CLIENT CONSUMER EMITTER <name>
  FROM <relay>
  TO SCHEMA <schema>
    MODE <mode>
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | SCHEMA &lt;schema&gt; |
| Locator and validation rule | Not offered: The body references the native schema; there is no external topic, queue or table to locate. |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: Native Arrow batches cross an application session; producers submit batches and consumers explicitly acknowledge delivery attempts, with no broker envelope. |
| Connector events | None declared. |
| Instancing | single: deliver through one consumer stream |
| Body | native Arrow output; no codec |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Not offered: A consumer refuses a delivery with a reason of its own text, which carries no code. |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| Buffers | `retained_batches` (counted with the rest its ingestor or emitter holds, owned by client session): unacknowledged batches retained by one consumer session, until acknowledged or the session ends: set by cluster parameter `CLIENT_CONSUMER_SESSION_BYTES`; when full, holds back what fills it |
| Network waits | a delivery attempt: `ACK TIMEOUT` |
| Driver limits | None declared. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [CLIENT CONSUMER capability and mirror reference](connector-capabilities.md#client-consumer-emit).
<!-- connector-matrix:emit-client-consumer:end -->

The [Client Ingestors And Emitters](./client-io-architecture.md) architecture chapter connects
construction, competing consumers, application ACK, buffering and lifecycle in a complete graph.

`CLIENT CONSUMER EMITTER ... TO SCHEMA <output_schema>` constructs native Arrow output for applications. It has no
connector `CLIENT` object, codec, header operations, or direct `VALUES` form. The emitter still
uses its ordinary `FROM` predicates, optional collection, materialized dependencies, ordered
`INHERIT` and `SET`, route `WHERE`, error arms, placement, and `ATTACHED` or
`DETACHED` boundary. A client emitter requires `MODE ACK SEQUENTIAL` or `MODE ACK PARALLEL MAX <n>`,
an explicit `ACK TIMEOUT` and `RETRY POLICY`, `BATCH MAX MESSAGES <n> MAX SIZE <bytes>`, and its
ordinary required `FLUSH` policy. `SHOW CREATE EMITTER` preserves this full contract.

The declared output schema is exact. Construction starts empty; only explicitly inherited or set
fields are exported. A sensitive input cannot be copied into output without explicit
`leak_sensitive(...)`. Branch fields do not become expression values. Every prepared Arrow IPC
stream contains rows from one source relay and one branch, within both declared row and
encoded byte limits. One row larger than the limit follows the error arms; it does not weaken
the batch bound. A delivery carries an opaque branch fingerprint, not the branch key's values.

Consumers of one emitter compete for its output. `ACK SEQUENTIAL` permits one outstanding batch
per source relay and branch; `ACK PARALLEL MAX <n>` permits at most `n` across all
workers of that source and branch. The emitter hands a consumer attempts up to its window as soon
as they are ready, and an attempt's `ACK TIMEOUT` runs from that hand-out, including the time it
waits on the server for the application's read, so an application asks for a window it answers
within `ACK TIMEOUT`. The application may `ack`, `retry`, or `reject` a live attempt.
Only `ack` confirms the batch. A retry keeps the original IPC bytes, member positions, identity,
and execution snapshot and waits on physical backoff before a fresh attempt. The first attempt a
consumer leaves unanswered for `ACK TIMEOUT` ends that consumer, however the application was
written: the emitter takes back every attempt the consumer holds, drops what waits for it on every
node, and offers those batches again after the retry backoff. The application's next read reports
the end; its session, other consumers and producers keep working; and the client libraries reopen
the consumer on a later read. A consumer that closes or loses its session gives back its attempts
the same way. A later ACK for a taken-back reference is stale, or answers that its consumer ended;
repeating a confirmed ACK is idempotent while its bounded result is retained. `reject` applies the
emitter's error arms to every batch member with a bounded, non-sensitive reason. With [`GIVE UP
AFTER`](#giving-up), a batch whose attempts keep ending in a retry, a timeout or a lost consumer
stops being offered once the limit has passed since its first such attempt, and its members fail as
`unavailable`. An error arm reads each failed member's source row as `input` and the row the emitter
constructed in the `TO SCHEMA` schema as `partial_output`, as [Error arms](#error-arms) describes.
An `ATTACHED` emitter keeps its source acknowledgement waiting for the application ACK; a `DETACHED`
emitter keeps its existing earlier source boundary. There is no durable consumer cursor or
delivery history: an owner loss can require upstream replay, and a lost ACK can duplicate an
application effect.

`DESCRIBE EMITTER` reports active consumers, forwarded consumers, retained batches and IPC bytes,
the forwarded subset of that retained work, assigned batches still awaiting application processing,
retries, application ACKs, and application rejections. Retained work and forwarding counts describe
the executing node's current owner generation; outcome counters remain on that node across emitter
restarts.

### HTTP request configuration

The [HTTP Emitter Architecture](./http-emitter-architecture.md) chapter follows the validated
request through host preparation, the connector, retry, lifecycle and qualification evidence.

An HTTP emitter uses an existing `HTTP CLIENT` and declares the request method, path, optional
headers and body selection in this order:

<!-- connector-matrix:emit-http-request:start -->
```plexus,ignore
CREATE HTTP REQUEST EMITTER <name>
  FROM <relay>
  TO <client>
  (METHOD 'POST')
  (PATH '/events')
  [HEADERS { 'content-type' = 'application/json' }]
  (ON RESPONSE 2xx OK ON RESPONSE ANY RETRY | RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY)
    MODE <mode>
    ENCODE USING <codec> | WITHOUT BODY
  <construction>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | HTTP client |
| Locator and validation rule | Not offered: The client's endpoint names the origin, and the statement's PATH names the target of every request beneath it; PATH is a request option rather than an external-name locator. |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `METHOD 'POST'` (string literal); required<br>`PATH '/events'` (string literal); required<br>`HEADERS { 'content-type' = 'application/json' }` (named string literals or client secrets); optional; omitted when unset<br>`ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (ordered status arms ending with ANY); `RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (how a body is read, then ordered arms ending with ANY, some testing the body); required |
| Headers | Not offered: The statement's HEADERS, literals or client secrets, are the fields of every request the emitter sends, so no record writes a header with write_header. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; \| WITHOUT BODY |
| BATCH | unavailable: send one request per record |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads and declared headers; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | the HTTP status, or the service's own code where an arm takes it from the body: three decimal digits, or the service's own text of at most 128 bytes; for example `422` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | statement: the statement's arms name the outcome of every answer, in written order, the last arm every answer the others do not name; the entity declares no outcome of its own |
| Buffers | `request_body` (not measured, owned by operation): the request of one record, held whole while it is sent: at most 1 record's request per attempt; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`response_body` (measured by itself, owned by operation): the body of one answer the ON RESPONSE arms test with WHERE JAQ, held whole until they judge it, per instance: set by MAX RESPONSE SIZE; when exceeded, refuses the record or the poll it answers with a limit error |
| Network waits | room to run a request when the client sets MAX REQUESTS: unbounded<br>a request and the redirects it follows: for each, name resolution within half of what is left, each address's connection within an equal share of what is left after it, the proxy's TLS and tunnel, TLS, writing it, its final response headers, and the body of an answer the ON RESPONSE arms test: `timeout_ms`; required<br>each next bytes of the body of an answer the ON RESPONSE arms test: `idle_timeout_ms`; when omitted, what is left of timeout_ms bounds it |
| Driver limits | HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of 16,384 bytes or more as HTTP/2 counts them, are refused.<br>Redirects and proxies require the client's explicit opt-in. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER idle_timeout_ms` |

See the [HTTP REQUEST capability and mirror reference](connector-capabilities.md#http-request-emit).
<!-- connector-matrix:emit-http-request:end -->

The statement fixes the request head: `METHOD` and `PATH` are string literals, and the optional
`HEADERS { … }` follows `PATH` in the form the
[HTTP polling ingestor's `HEADERS`](ingestors.md#http-polling-requests) has. Every request the
emitter sends has that head, and a record supplies only its body. `MODE ACK` has no
acknowledgement window or `ACK TIMEOUT`, and `NO ACK` is not available. The ordinary route-local
`FLUSH` clause is required.

The referenced client must be an `HTTP CLIENT` in the same domain, and
[`HTTP CLIENT`](ingestors.md#http-client) describes every key it declares for polling and emitting
alike. An emitter's client names an origin as its `endpoint`: an `http://` or `https://` URL with a
host and optional port, and no credentials, path beyond `/`, query or fragment. It requires a
positive, schedulable `timeout_ms`. HTTPS retains certificate and hostname verification.
The optional `tls_cert_file` and `tls_key_file` settings must be supplied together, and mounted TLS
files use the client's pinned resource version. The optional `follow_redirects` and `proxy`
settings mean for the emitter what they mean for HTTP polling, as
[HTTP client transport](#http-client-transport) describes. A header sends one of the client's
`secret.<name>` keys only through `CLIENT SECRET '<key>'`. Validation does not probe the
destination.

`CREATE` and `ALTER` check the whole head and refuse an invalid part, naming the emitter, so no
record can carry one. Methods are ASCII HTTP tokens of at most 64 bytes. `CONNECT` and `TRACE` are
unavailable, and `GET` and `HEAD` require `WITHOUT BODY`; both rules apply to every ASCII case
variant, while any other method is sent with exactly the spelling it is written in. `PATH` begins
with exactly one `/` and is parsed against the client origin. It cannot include a fragment,
backslash, invalid percent escape, whitespace or control character; normalization must keep it on
that origin and must not produce a leading `//`. The normalized target is limited to 8 KiB, and
every request goes to it.

A header name is an HTTP field name, compared without ASCII case; a name written twice and the
names the transport owns, `host`, `content-length`, `transfer-encoding`, `connection`,
`keep-alive`, `proxy-connection`, `te`, `trailer`, `upgrade` and `expect`, are refused. A value is
a string literal or `CLIENT SECRET '<key>'`, and what it sends is UTF-8 text with no control
character but a tab and no space or tab at either end, carried as its exact bytes, non-ASCII
characters included; an empty value is sent empty. The declared headers use the committed
`CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS` and `CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES` caps, 128 fields and 32 KiB by default, which
`CREATE`, `ALTER` and `ALTER CLUSTER SET` hold them to. A refusal names the emitter and the header
and never quotes a value, such as
`emitter 'deliver_event' in domain 'shop' cannot use its HEADERS: header 'X-Event' is set more than once`.
A literal is part of the statement, so `SHOW CREATE EMITTER` and `DESCRIBE EMITTER` print it, and a
credential belongs in a client secret, which they print as its reference. `CREATE` and `ALTER`
refuse a reference to a key the client does not hold, to a key that is not a secret and to a value
that cannot be a header. A secret whose value keeps a `{{ … }}` template is rendered and checked
where the emitter opens, against the cluster's header caps at that moment: one that cannot be a
header refuses the emitter's configuration, which `DESCRIBE EMITTER` shows, and Nervix does not open
the emitter again until it is replaced.

`ENCODE USING` permits the ordinary transforming construction clauses. `WITHOUT BODY` selects an
absent request body and permits `WHERE` but no `INHERIT`, `SET` or `VALUES`. An HTTP emitter's
records write no header of their own, so `write_header` is refused with
`HTTP REQUEST emitters do not support write_header`. HTTP emitters publish one request per eligible
source record, so they do not accept the optional `BATCH` clause. `SHOW CREATE EMITTER` preserves
the request head and the explicit body selection.

For example, the first emitter below sends every record of `outgoing` as the same `POST` with two
declared headers and a JSON body of two of its fields, and counts a `409`, which this service
answers for an event it already has, as delivered. The second sends a bodyless `POST` for each
record of one tenant and retries every answer but a success or a refused login. `api.example.com` stands for an endpoint the operator has already
provisioned.

```plexus
CREATE HTTP CLIENT api CONFIG {
  endpoint = 'https://api.example.com',
  timeout_ms = 5000,
  'secret.api_token' = 'Bearer example-token'
};

CREATE HTTP REQUEST EMITTER deliver_event
  FROM outgoing
  ATTACHED
  TO api
    METHOD 'POST'
    PATH '/v1/events?source=nervix'
    HEADERS {
      'content-type' = 'application/json',
      'authorization' = CLIENT SECRET 'secret.api_token'
    }
    ON RESPONSE 2xx OK
    ON RESPONSE 409 OK
    ON RESPONSE 401, 403 MISCONFIGURED
    ON RESPONSE 408, 429, 5xx RETRY
    ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
    ON RESPONSE ANY REFUSED
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING event_body_codec
  INHERIT event_id, payload
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

CREATE HTTP REQUEST EMITTER notify_north
  FROM outgoing WHERE input.tenant = 'north'
  TO api
    METHOD 'POST'
    PATH '/v1/tenants/north/notifications'
    HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' }
    ON RESPONSE 2xx OK
    ON RESPONSE 401, 403 MISCONFIGURED
    ON RESPONSE ANY RETRY
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    WITHOUT BODY
  FLUSH IMMEDIATE;
```

Which request a record causes depends on the emitters whose filters keep it, never on a value of
the record: requests to another path come from another emitter with its own `WHERE` and `PATH`.

#### HTTP requests

An HTTP emitter sends one request for each eligible record. For each batch it admits, it resolves
its materialized dependencies once and uses one execution snapshot, and every expression below
reads that snapshot. Each record then passes, in order: its source `WHERE`; construction and
finalization of its codec record; and route `WHERE`. A record that route `WHERE` filters sends
nothing.

A record whose body the codec cannot encode when a flush releases it is rejected through the error
arms with the operation `encode`, before any part of its request is sent. The error handler of
that rejection, and of any later rejection, failed publish or give-up of an admitted request, reads
the original input and the materialized state its batch was admitted with; with a codec it also
reads the attempted record as `partial_output`.

The request goes to exactly the normalized target: encoded separators such as `%2F`, repeated
query parameters, a literal `+`, and the empty query of a trailing `?` stay as they are. It carries
each declared header once; header-name casing and order on the wire are not guaranteed. The body
is exactly the bytes
the codec produced, with no wrapper, array, newline, form encoding or compression added; Nervix
adds no `Content-Type`, and a declared `Content-Encoding` does not transform the bytes.
`WITHOUT BODY` sends zero content bytes.

A prepared request is kept until the endpoint answers for it, so every retry resends its body byte
for byte with the emitter's head: the codec does not run again, and a volatile call the
construction makes, such as `uuid_v4()`, keeps its value. Retained bodies occupy node memory,
which memory pressure accounts for, until their requests complete.

One active emitter execution has at most one request awaiting its answer, across all
source relays and branches it serves. It sends the requests a flush releases in publication order.
Independent executions have no total order, and an endpoint can apply a request after Nervix loses
its response, so this order does not settle ambiguous remote effects.

The HTTP emitter sends each request through hyper, which speaks HTTP/2 when the endpoint's TLS
negotiates it and HTTP/1.1 otherwise. It creates a connection for each request and closes it after
final headers, or after the body where the statement's arms test it, so an unread or stalled body
cannot be reused as the next response. DNS resolution, connection acquisition, TLS negotiation, the
complete request send, interim responses, complete final headers and the body of an answer the arms
test share the client's physical `timeout_ms`, and so do the requests of every redirect the client
follows within one attempt; queueing behind an earlier request and host retry backoff do not consume
the next attempt's timeout. Resolving the endpoint's host takes at most half
of what is left of `timeout_ms` when a request starts, whatever the name servers do, and each
address it resolves to is tried in turn within an equal share of what is left, so an address that
never answers leaves the next one time to connect and the request time to be sent and answered. HTTPS validates trust and
the destination hostname and uses the client's pinned CA and optional client certificate mounts.
Starting the emitter reads local configuration and sends no probe.

Over HTTP/1.1 the transport writes `Host` and `Connection: close`, and over HTTP/2 hyper sends the
authority as `:authority`. The request declares `Content-Length`: the body's length when a body
exists, and `0` for a `POST`, `PUT` or `PATCH` declared `WITHOUT BODY`, as servers that require
a length expect; any other method declared `WITHOUT BODY` carries no `Content-Length`. It adds
`Accept: */*` only when the statement declares no `Accept`. It adds no `Accept-Encoding` or
`Content-Type`. The statement may declare `Accept`, `Content-Type`, `Authorization`, and `Cookie`
in `HEADERS`. Response cookies are
not retained; an authentication challenge sends no additional request. There is no library retry:
every repeat is a separate emitter attempt under its declared policy, and a redirect is followed
only as [HTTP client transport](#http-client-transport) describes.

An HTTP/1.1 response head may carry at most 100 fields in 417,792 bytes, and an HTTP/2 header
list stays under 16,384 bytes as HTTP/2 counts it, 32 bytes for each field beside its name and
value; each interim and final head is held to them. Malformed headers or
final framing, a status above `599` and any exceeded bound fail the attempt, even when the final
status line says `200`. Complete valid final headers are judged by the statement's `ON RESPONSE`
arms, as [HTTP response arms](#http-response-arms) describes, every `2xx` included: a status the
arms call `OK`, such as `202` or `204` under `ON RESPONSE 2xx OK`, delivers the record, and a
stalled or failed body after those headers does not reverse delivery. The emitter waits for a body
only where an arm [tests it](#http-response-bodies), and uses no body or trailer as graph data. DNS,
connection, TLS, send, timeout, malformed response and loss before complete final headers, or before
the whole body of an answer the arms test, are infrastructure failures, retried like an answer the
arms call `RETRY`, and so are a declared proxy that cannot be reached and a tunnel the proxy refuses.
A redirect the client does not follow is judged like any other answer. Diagnostics include the
numeric status, and the code an arm takes from the body, but no target, header value, request body or
other part of the response body.

#### HTTP response arms

Services use HTTP statuses differently: one answers `409` for an event it already has, another for
a real conflict. So the statement, not Nervix, says what each final status means. Its
`ON RESPONSE` arms, written after `HEADERS` and before `MODE`, are required:

```plexus,ignore
ON RESPONSE <status>[, <status>…] <outcome>
…
ON RESPONSE ANY <outcome>
```

A status is three digits from `100` to `599`, such as `409`, or a whole hundred, such as `5xx`. The
arms are tried in written order and the first one that names the final status decides; the last
arm names `ANY`, every status the arms above it leave, and no other arm can. `CREATE` and `ALTER`
refuse a status outside that range and a status an earlier arm already names, which could never
decide, naming the arm: write `409` before `4xx`, never after it. `SHOW CREATE` and
`DESCRIBE EMITTER` print the arms as written. An arm can also
[test the answer's body](#http-response-bodies).

| Outcome | What the emitter does with the record |
| --- | --- |
| `OK` | Delivers it. Its acknowledgement completes and the next request is sent. |
| `RETRY` | Keeps it and every later record, and sends it again under the `RETRY POLICY`, waiting at least one valid `Retry-After` the answer states, up to `MAX`. It becomes an `unavailable` error only when [`GIVE UP AFTER`](#giving-up) passes. |
| `MISCONFIGURED` | Keeps it and every later record, shows the emitter on the `misconfigured:` line of `DESCRIBE EMITTER`, and sends it again on the retry policy, from `BACKOFF` up to `MAX`, whatever `Retry-After` asks, until the endpoint accepts it or `GIVE UP AFTER` passes. |
| `REFUSED` | Refuses it at once with a `refused` error, of the operation `publish`, for the emitter's error arms; the next record is sent. |
| `REFUSED AS DESTINATION LIMIT` | Refuses it at once as larger than the endpoint takes, with a `destination_limit` error, such as for `413 Content Too Large`. |

Every error and every misconfiguration an answer causes carries its status as
`error.external_code`, such as `422`, so the error arms can tell answers apart:

```plexus,ignore
ON REFUSED ERROR WHERE error.external_code = '410' DROP
ON REFUSED ERROR SEND TO rejected_events SET status = error.external_code
```

Arms that read HTTP's own meaning of its statuses, retrying a busy or failing server, waiting for a
fixed login and refusing everything else, are a starting point to adjust for each service:

```plexus,ignore
ON RESPONSE 2xx OK
ON RESPONSE 401, 403, 407 MISCONFIGURED
ON RESPONSE 408, 425, 429, 5xx RETRY
ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
ON RESPONSE ANY REFUSED
```

A `304`, a `101` and a redirect the client does not follow mean nothing special: they take whatever
outcome the arms give them, and `409` implies an earlier delivery only where an arm says so.

#### HTTP response bodies

Some services answer `200` to every request and say in the body whether it worked: one answers
`200 {"ok": false, "error": "channel_not_found"}` when it cannot post a message. An arm can test the
body with a JAQ program, and take the service's own error code from it:

```plexus
CREATE SCHEMA chat_message ( channel STRING, text STRING );
CREATE RELAY chat_messages SCHEMA chat_message UNPARAMETRIZED;
CREATE WIRE JSON SCHEMA chat_message_wire MODE STRICT ( channel string, text string );
CREATE WIRE JSON CODEC chat_message_codec
  FROM WIRE SCHEMA chat_message_wire TO SCHEMA chat_message;

CREATE HTTP CLIENT chat CONFIG {
  endpoint = 'https://chat.example.com',
  timeout_ms = 5000,
  'secret.bot_token' = 'Bearer example-token'
};

CREATE HTTP REQUEST EMITTER post_messages
  FROM chat_messages
  TO chat
    METHOD 'POST'
    PATH '/api/chat.postMessage'
    HEADERS {
      'authorization' = CLIENT SECRET 'secret.bot_token',
      'content-type' = 'application/json'
    }
    RESPONSE FORMAT JSON
    MAX RESPONSE SIZE 64KiB
    ON RESPONSE 502, 503 RETRY
    ON RESPONSE 200 WHERE JAQ '.ok == false and .error == "ratelimited"' RETRY
    ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
    ON RESPONSE 2xx OK
    ON RESPONSE ANY REFUSED
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING chat_message_codec INHERIT ALL
  FLUSH IMMEDIATE
  ON REFUSED ERROR WHERE error.external_code = 'channel_not_found' DROP;
```

- `RESPONSE FORMAT JSON`, `YAML`, `TOML`, `XML`, `CBOR` or `RAW` is written once, before the arms, and
  says how every arm that tests a body reads it. `RAW` gives the programs the whole body as one
  string. The clause is required when an arm has a condition and refused when none has.
- `MAX RESPONSE SIZE <bytes>` follows the format and is the most of a body the arms read: a whole
  number greater than zero and its unit, as `MAX SIZE` writes it. It has no default.
- `WHERE JAQ '<matcher>'` follows an arm's statuses. The arm decides an answer when its statuses name
  the answer's and the first value the matcher yields is neither `null` nor `false`, the rule a
  signaling protocol's matchers follow. A matcher that yields nothing, or that fails on a body it was
  not written for, does not match. An answer the matcher does not accept goes on to the arms below,
  which may name the same status again. The `ANY` arm takes every answer that is left and has no
  condition.
- `CODE JAQ '<program>'` ends an arm that has a condition and whose outcome is not `OK`. The first
  value the program yields from the same body, a string or a number of at most 128 bytes, becomes
  `error.external_code` in place of the status. A program that yields anything else, nothing, or an
  error leaves the status. For `RETRY` and `MISCONFIGURED`, the code is shown with the status in
  `DESCRIBE EMITTER`, such as `HTTP endpoint answered with misconfigured status 200 and code
  'invalid_auth'`, and the error of a record the emitter [gives up on](#giving-up) carries it.

`CREATE` and `ALTER` compile every program and refuse one that does not compile, naming the arm.
`ALTER HTTP REQUEST EMITTER … SET RESPONSE FORMAT … MAX RESPONSE SIZE … ON RESPONSE …` restates the
format, the size and the whole list of arms together.

The emitter reads a body only when the first arm that names the final status has a condition; every
other answer is final with its headers. It then reads the whole body, exactly as the endpoint sent it
and without undoing a compression, before any arm decides, within the attempt's `timeout_ms`. The
client's `idle_timeout_ms`, where it sets one, also bounds how long the body may send nothing. Each
active emitter execution holds at most one such body, which counts as emitter memory, and runs the
programs behind the node's [data-path semaphore](execution-primitives.md#where-cpu-work-runs), as it
runs a codec's.

| The answer carries | What the emitter does |
| --- | --- |
| A body larger than `MAX RESPONSE SIZE` | Refuses the record with a `limit` error. |
| A body that is not one value of `RESPONSE FORMAT`, such as an HTML page where JSON is declared | Refuses the record with a `codec` error that names the format and never quotes the body. `RAW` reads every body. |
| No body at all, as a `204` does | Gives the programs `null`, or with `RAW` an empty string. |
| A body that breaks off, or outlasts `timeout_ms` or `idle_timeout_ms` | Keeps the record and sends it again, like any failed attempt. |

Both errors have the operation `publish` and the status as `error.external_code`. The endpoint did
answer, but nothing says whether it took the record, and sending it again could deliver it twice. So
the emitter refuses the record instead of retrying it, and an error arm decides what becomes of it:

```plexus,ignore
ON LIMIT ERROR SEND TO unanswered_messages SET status = error.external_code
ON CODEC ERROR SEND TO unanswered_messages SET status = error.external_code
```

The emitter's error arms cannot read the body itself, and `error.message` quotes none of it.
`error.external_code` is not sensitive, so a `CODE JAQ` program must take the service's code and
never a value of the record that the service sends back.

#### HTTP client transport

With `MAX REQUESTS` on the client, every local emitter waits for a place before sending a request.
`timeout_ms` starts when the request gets its place and runs through redirects. See
[Limiting active requests](database-client-pools.md#limiting-active-requests).

An `HTTP CLIENT` means the same transport for HTTP polling and for the HTTP emitter. Both speak
HTTP through maintained implementations, Reqwest for polling and hyper for the emitter, over
HTTP/2 when the endpoint's TLS negotiates it and HTTP/1.1 otherwise, and:

- Both directions trust the Mozilla roots Nervix ships plus the host's native roots. Every PEM
  certificate in `tls_ca_file` adds to that set, and `tls_cert_file` with `tls_key_file` supplies
  the client identity. An empty or unreadable native store leaves the bundled roots available.
- `timeout_ms` is the one deadline of a request and every redirect it follows. A poll's request
  runs within it until the whole response body has been read, and an emitted request until its
  final response headers are complete, or the body of an answer its arms test, as
  [HTTP requests](#http-requests) describes. `idle_timeout_ms` bounds how long a response body may
  send nothing while either side waits for it.
- Without `follow_redirects`, or with `follow_redirects = false`, a redirect answer is the
  response: an emitted record is rejected with its status, and a poll fails with it.
- With `follow_redirects = true`, a `301`, `302`, `307` or `308` answer, and a `303` answer to a
  `GET` or `HEAD`, whose one `Location` names the client's own origin, the same scheme, host and
  port, sends the same request there again: the same method, headers and body, never turning a
  `POST` into a `GET`. A relative `Location` is resolved against the request it answers, and its
  fragment is dropped. One request follows at most 10 redirects. A `Location` on another origin or
  carrying credentials, an answer with no `Location` or with several, a `303` to any other method,
  which was handled where it was sent, and the answer to the tenth repeat are the response.
- `proxy` names an `http` or `https` proxy that every request of the client goes through. The node
  resolves only the proxy's host; an `http` target is sent to the proxy in absolute form, and an
  `https` target tunnels through it with `CONNECT`, after which TLS still verifies the configured
  host. An `https` proxy is verified with the client's trust. User information in the URL, such as
  `http://user:secret@proxy.internal:3128`, is sent as `Basic` proxy credentials, and
  `SHOW CREATE CLIENT` redacts a proxy URL that carries it. For the emitter, a proxy it cannot reach
  and a tunnel the proxy refuses, `407` included, keep the request pending for the next attempt.
- No proxy environment variable, `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` or their
  lowercase forms, has any effect on either side.
- Neither side sends a request again by itself. An HTTP/2 endpoint's refusal of a request,
  `REFUSED_STREAM` or a graceful `GOAWAY`, fails that poll or that emitted attempt, and the
  ingestor or the emitter's `RETRY POLICY` decides when to send it again. Polling still writes a
  request on a new connection when the pooled connection it picked closed before any of the
  request was sent, which no endpoint sees.

```plexus
CREATE HTTP CLIENT partner MAX REQUESTS 4 CONFIG {
  endpoint = 'https://partner.example.com',
  timeout_ms = 5000,
  follow_redirects = true,
  proxy = 'http://egress.internal:3128'
};
```

#### HTTP retries and acknowledgements

A flush sends its requests in order and stops at the first one whose outcome is unresolved. That
request and every request prepared after it stay retained, and records admitted while they wait
queue behind them. A delivered request completes exactly its own record, and a rejected one resolves
its record through the error arms, each as its response arrives and before the next request is sent;
neither is sent again, even when its flush held other records that are retried or a stop cuts the
rest of it. The retry resends the unresolved requests exactly as they were first sent, ahead of any
request prepared later.

Retries start at `BACKOFF` and grow up to `MAX`, after a transient failure and after an answer the
arms call `MISCONFIGURED` alike. A completed flush resets the backoff. The emitter retains unresolved
work until it resolves, the emitter stops or `GIVE UP AFTER` applies. An answer the arms call
`RETRY` whose final headers carry exactly one valid `Retry-After` field asks for a delay of its
own: whole seconds, or an HTTP date in
IMF-fixdate, RFC 850 or asctime form, compared with actual UTC when the response arrives. A date
already past asks for no delay. The next attempt waits for the longer of that delay and the
backoff, up to `MAX` and no further, and the backoff sequence itself continues unchanged. A
`Retry-After`
that is missing, repeated in more than one field, malformed, such as fractional seconds, or
unrepresentable, such as a delay ending after the year 2262, asks for nothing. `Retry-After` never
turns a delivery or a rejection into a retry.

The request timeout, the backoff and a `Retry-After` delay are physical. `TIME RATE` scales the
emitter's `COLLECT FOR` and `FLUSH EACH` cadences and the domain time its expressions read, but
never these waits, and `FLUSH IMMEDIATE` keeps its physical batching window.

An `ATTACHED` emitter keeps the upstream acknowledgement of every unresolved request alive until
the request resolves: a delivery acknowledges it, and a rejection leaves it to the emitter's
error arms. A `DETACHED` emitter acknowledges upstream at relay fan-out, yet still
retries, keeps later work waiting behind an unresolved request, and routes rejections. Prepared
requests and retry state live in memory only.

An endpoint can apply a request whose outcome Nervix never learns: the response is lost, the
connection fails, or the attempt times out after the endpoint acted. The retry then sends the same
request again, so the endpoint can receive it twice. Nervix generates no idempotency key and does
not interpret an endpoint's deduplication protocol. An endpoint that must recognize duplicates
should receive a stable key taken from the record in the body, such as an `event_id` field the
codec writes. A value generated during evaluation, such as `uuid_v4()`, stays the same across these
retries but not across an upstream redelivery.

`ALTER HTTP REQUEST EMITTER ... SET TO` restates the complete method, path, headers, response
arms, mode and body selection. `SET CLIENT` changes the referenced client, `SET METHOD`, `SET PATH`, `SET HEADERS` and
`DROP HEADERS` change the head of every request, `SET ON RESPONSE … ON RESPONSE ANY …` restates
the whole list of arms, with `RESPONSE FORMAT` and `MAX RESPONSE SIZE` before it where an arm tests
the body, `SET MODE` changes the retry policy, and
`SET ENCODE USING` selects a codec body. `ALTER` checks each change as `CREATE` checks the head.
`DROP ENCODE` is invalid for HTTP; use a complete `SET TO <client> METHOD ... WITHOUT BODY`
replacement. The retained construction and error scopes must be valid for the new selection.

Changing the HTTP emitter, method, path, headers, response arms, client reference, body selection,
or publishing mode uses `ENTITY_PAUSE`. The emitter drains every admitted request with the client and request
head that prepared it before the replacement starts. If that drain fails, the change fails and the old
definition remains active; an unanswered request is never sent to the proposed destination.
Changing only `FLUSH` is `DYNAMIC`, while adding or removing a source relay uses `DOMAIN_PAUSE`.
Changing the `CLIENT` definition itself follows the domain-pause configuration lifecycle.

`ALTER` retains construction and error clauses when a replacement omits construction, so a body-mode
change must remain valid with them. A complete `SET TO` body may replace construction along with the
destination. The complete candidate is validated before the transaction commits and has the same
effective drain obligation as an `ALTER` replacement. A destination that remains unavailable can
prevent that drain. The operator can repair it, or `STOP` the domain, change the emitter while
stopped, and `START` again. A graceful `STOP` does not wait for a destination that stays
unavailable or for missing `REQUIRED WAIT` state: records the emitter holds for a retry or on
`REQUIRED WAIT`, together with those that waited behind them, are cut and listed in the stop's
answer, while a publish attempt already on the wire runs to its outcome, so a destination that
accepts a request and never answers needs `STOP ENFORCE AFTER <duration>`. Stopping discards
prepared requests, retry state and parked `REQUIRED WAIT` batches; attached work depends on its
ingestor's redelivery contract, and an endpoint that applied a request before losing its response
may see a duplicate.

While confirmations or infrastructure retries are pending, the emitter stops consuming from its
relays and keeps upstream ACK leases alive. `FLUSH` still controls when and how much work enters a
flush; `MODE` controls when each record in that flush counts as published. `ATTACHED` and
`DETACHED` are orthogonal: a detached emitter acknowledges upstream immediately but still performs
its declared confirmations and retries for error visibility and backpressure.

A stopping domain changes that. Once its domain [stops](domains-and-time.md#stopping-a-domain), an
emitter holding a retry or a `REQUIRED WAIT` batch takes the rest of its queued input too, in
arrival order, so nothing waits behind an unavailable destination or missing required state. It
does the same when its node shuts down and no other node goes on running the domain. While one does,
it leaves that input to [its next owner](shutdown.md#saving-what-the-node-holds). If a stop is
called off (`STOP CANCEL AFTER` or `CANCEL`), backpressure returns and parked batches resume in
arrival order once their state arrives.

#### HTTP inspection and metrics

`SHOW CREATE EMITTER` and canonical formatting render the method, the path, the declared headers and
the construction in canonical Plexus, with the explicit body selection; a client secret appears as
its `CLIENT SECRET` reference and never as its value. A configured expression is rendered as Plexus
under the ordinary sensitivity rules, so an explicitly leaked field appears as its
`leak_sensitive(...)` call and never as a value. `DESCRIBE EMITTER` reports the request contract of
the `deliver_event` example above in these lines:

```text
to: HTTP REQUEST api
options: METHOD 'POST' PATH '/v1/events?source=nervix' HEADERS { 'content-type' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' } ON RESPONSE 2xx OK ON RESPONSE 409 OK ON RESPONSE 401, 403 MISCONFIGURED ON RESPONSE 408, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
mode: ACK RETRY POLICY BACKOFF 250ms MAX 30s
quiesce: none
envelope: none
batch: none
flush: FLUSH EACH 100ms MAX BATCH SIZE 1MiB
error arms: none
from: outgoing
codec: event_body_codec
body: codec
```

`body` reads `codec` for `ENCODE USING`, and `without body`, with `codec: none`, for `WITHOUT BODY`.

While a request is pending after a failed attempt — waiting out its backoff or `Retry-After`,
or sent again and not yet answered — `DESCRIBE EMITTER` reports that failure on its
[`transient error:` or `misconfigured:` line](metrics-and-observability.md#emitter-outcomes-and-lifecycle),
with the `reconnect backoff` the retry waited and the `reconnect wait` still
left, and the `server back-off` its `Retry-After` asked for, and the node reports it as a runtime
event. It clears once the pending request is delivered.
The failure names its cause and, for a response, its status, such as
`HTTP endpoint answered with retryable status 503` for an answer the arms call `RETRY`,
`HTTP endpoint answered with misconfigured status 401` for one they call `MISCONFIGURED`,
`HTTP request timed out before complete final response headers`, or
`HTTP TLS handshake failed: invalid peer certificate: UnknownIssuer`. A DNS, connection, TLS, send
or response-header failure keeps the cause beneath it, such as the resolver's
`resolving 'api.example.com' failed: the name does not exist`. A retryable failure stays pending and
keeps attached acknowledgements alive, and a refusal follows the error arms.

A record's message error names the operation that rejected it: `encode` for a body the codec cannot
produce, and, for a refused request, the operation `publish` and a message carrying the numeric
status, such as `HTTP endpoint answered with status 404`, with the class `destination_limit` for
a status the arms refuse `AS DESTINATION LIMIT` and `refused` for one they refuse otherwise. Message errors, emitter status, runtime events, logs and metric labels never
carry the target, a header value, a credential, a request body or a response body.

The emitter's `sent` counters count each record once, when its request is delivered, however many
attempts that took, and never a record the endpoint refused. `messages_total` counts delivered
records, not attempts. `bytes_total` counts a codec body's record with the ordinary emitter payload
accounting, the logical Arrow data of the finalized record, while a request without a body adds
no payload bytes. The request head and the response add nothing to either counter, and the
counters carry only the ordinary graph labels, never a request value.

The `destination:` section of `DESCRIBE EMITTER` separately reports host publish and commit
attempts and their elapsed wall durations. Retried host attempts each count once, while the
`sent` counters above continue to count each delivered record once. All operation/outcome
children exist at zero when the task starts. See
[Connector Interaction Metrics](metrics-and-observability.md#connector-interaction-metrics) for the families,
bounded outcomes, labels and process-local lifetime.

## Batching

An emitter may declare two hard limits for every batch it publishes, written after the complete emitter
clause and its route construction, and before the flush policy:

```plexus,ignore
BATCH MAX MESSAGES <n> MAX SIZE <bytes>
```

`MAX MESSAGES` is the most source records one batch carries, from 1 through the committed
`EMITTER_BATCH_MAX_MESSAGES` cap (65,536 by default), within the unsigned 32-bit representation. `MAX SIZE` is the
most bytes its encoded payload may occupy: a positive whole number followed by `B`, `KB`, `KiB`,
`MB`, `MiB`, `GB`, `GiB`, `TB` or `TiB`. Neither limit has a default, neither may be omitted, and
neither is derived from the other or from `FLUSH ... MAX BATCH SIZE`, which measures Arrow memory
rather than encoded bytes.

```plexus,ignore
CREATE KAFKA TOPIC EMITTER kafka_notifications
  FROM notifications
  TO kafka_main TOPIC 'notifications_out'
    MODE ACK PARALLEL MAX 100 ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING notification_codec
  INHERIT ALL
  BATCH MAX MESSAGES 500 MAX SIZE 1MiB
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

| Emitters | Clause |
| --- | --- |
| Kafka, Pulsar, RabbitMQ, Redis, MQTT, NATS, ZeroMQ, SQS, Sentry, Syslog, OTEL, Iceberg | Optional |
| ClickHouse, Elasticsearch, Postgres, MySQL, MongoDB, Snowflake | Required: bounds each native insert or bulk write, including a singleton |
| Client consumers | Required: bounds each native Arrow IPC delivery |
| HTTP | Unavailable: each request contains one source record |

A statement is rejected, naming the offending value, when:

- `MAX MESSAGES` is zero, exceeds its representation, or exceeds the committed batch-count cap;
- `MAX SIZE` is zero, fractional, written without a unit, or past the 64-bit byte range;
- `MAX SIZE` is above 1 MiB on an SQS emitter, the largest SQS message Nervix sends;
- the clause is absent on a ClickHouse, Elasticsearch, Postgres, MySQL, MongoDB, Snowflake or
  client consumer emitter;
- the clause is present on a Sentry emitter whose codec declares no `ON EMITTING BATCH`
  transformation, because one Sentry envelope carries at most one event and only that
  transformation can say where the members go;
- the clause is present on an emitter whose protobuf codec declares no `BATCH MESSAGE`, because
  protobuf has no self-delimiting sequence. Without an `ON EMITTING BATCH` transformation, the batch
  message must declare exactly one field, `repeated <MESSAGE>`, which the domain build checks
  against the compiled descriptors.

The codec forms are described in [Schemas and codecs](schemas-and-codecs.md#batch-transformations).
These checks cover the whole candidate graph, so replacing a codec that a batching emitter uses
is validated against that emitter too.

`SHOW CREATE EMITTER` renders the clause between the entity clause and `FLUSH`, with the size in the
unit it was written in. `DESCRIBE EMITTER` reports it on its `batch:` line, as
`batch: MAX MESSAGES 500 MAX SIZE 1MiB` or `batch: none`.

Its `batch container:` line identifies the effective format and container, including a codec's
`ON EMITTING BATCH` transformation, a protobuf batch message, a native database write, an OTEL export
or an Iceberg Parquet file. The default JAQ batches appear as `JSON value sequence` or
`CBOR value sequence`. A protobuf batch retains its declared message type when a transformation
constructs its value. The shared typed presentation and canonical configuration read the same
validated policy; CLI and native-client commands use the existing inspection interface.
The destination section separates source records, encoded payload preparations and retained work;
see [Emitter payload preparation](metrics-and-observability.md#emitter-payload-preparation) for
the exact units and retry counting. `FLUSH` memory bytes and sent Arrow bytes remain separate from
encoded payload bytes.

The [Emitter Batching](./emitter-batching.md) architecture chapter connects packing, containers,
exact size measurement, retained membership, failure attribution and lifecycle for every entity.
Its [measured observations](./emitter-batching.md#measured-observations) explain tuning evidence
and its throughput, latency, CPU and memory scopes.
The database emitters bound every insert or bulk write by both limits, as
[Database writes](#database-writes) describes. An OTEL emitter requires the clause, which bounds each
export request; a request never combines records of two pending Arrow batches. Iceberg keeps its data-file and commit
boundaries.

### Batch payloads

A Kafka, Pulsar, RabbitMQ, Redis, MQTT, NATS, ZeroMQ, SQS, Sentry or Syslog emitter that declares
the clause publishes each batch as one message, event or frame. The codec chooses its
[batch container](schemas-and-codecs.md#batch-containers). JAQ JSON puts one value on each line, and
JAQ CBOR writes consecutive values. WIRE JSON, WIRE CBOR, YAML and Avro use arrays. TOML uses a
single `batch` key, XML uses a single `batch` root element, protobuf uses its `BATCH MESSAGE` and
`SYSLOG` uses one RFC 5424 frame. An `ON EMITTING BATCH` transformation produces one value in the
codec's format.

The emitter walks the Arrow carriers released by one flush in arrival order, and each carrier's
eligible rows in source order. A payload can span carriers only while their source relay, exact
parametrizer and branch, key, ordered written headers, ordering group, envelope and, with a
`SYSLOG` codec,
syslog header other than the timestamp agree. A different value seals the open payload before the
next row is considered; no row is skipped over or reordered. A carrier retains its own execution
snapshot and row membership for errors and acknowledgements. A payload with one member keeps the
container shape, such as a one-element array, and a carrier with no eligible row publishes nothing.
Batching adds no timer: `FLUSH` alone decides when records leave, and a partial payload is published
exactly like a full one.

Arrival order is established at the emitter. Each input queue keeps its own order, and ready
inputs can interleave. Sequential `MODE NO ACK` HTTP responses from different ingestors do
not establish a common receive order at the emitter. Compatible rows separated by another source
stay in separate payloads even when their requests were accepted consecutively.

`MAX SIZE` is the exact length of the payload: escaping, UTF-8, base64, field names, separators,
length prefixes and the container's own brackets all count, and a batch transformation is measured
by the bytes of its output. Nervix never estimates the size. It encodes the candidate into a buffer
that refuses to grow past the limit and abandons the encoding at the first byte that would not fit,
so an oversize payload is never built in full and never reaches the destination. A payload of
exactly `MAX SIZE` bytes is published. A candidate whose encoding reached the limit is halved: its
first half is re-encoded under the same limit and the rest returns to the front of the queue. Each
halving is encoded again, because a batch transformation may write more bytes for fewer members, so
a candidate of `n` members takes at most `⌈log2(n)⌉ + 1` encodings. The bound covers the payload
only: keys, headers and the framing a transport adds around the payload are outside it.

Schemaful JSON rows use the same bounded writer as other codecs. Their columnar encoder stops at
the first write over the limit; its string classifier and direct column writes do not change exact
byte measurement, halving, or which rows follow the error arms.

A record is rejected alone, through the error arms with operation `encode`, when its member value
cannot be produced — its `ON EMITTING` transformation fails, or, without a batch transformation, its
value is not one the format can write — and when a payload of it alone still exceeds `MAX SIZE`.
The second case has class `limit` and a message naming the codec, its encoding and the limit,
such as `emitter 'bounded_events' codec 'event_codec' JSON payload exceeds MAX SIZE 32B`. The records
around it are packed as usual.

A batch transformation that yields no output, more than one output, fails to evaluate, or yields a
value the format cannot write fails the whole candidate. Every member follows the error arms
with operation `encode`, the same error reference and a message naming the emitter, the codec, the
cause and the member count, such as
`emitter 'kafka_notifications' codec 'notification_envelope' ON EMITTING BATCH produced no output
for a batch of 3 messages`. The code is `evaluation`, or `validation` for a value the format cannot
write. The message never quotes a payload value, so it does not repeat the program's own error text,
and Nervix does not subdivide such a batch to look for a member to blame; use a smaller
`MAX MESSAGES`, or no batching, where per-record attribution matters.

One payload is one publish. Its confirmation delivers every member, and a destination's rejection
of it rejects every member with one shared error reference, unless the emitter divides it, as an
OTEL emitter divides an Export request of several records its receiver refused as a whole.
`ACK PARALLEL MAX <n>` therefore counts payloads, not records. `nervix_messages_total` keeps counting source records.

A payload whose outcome the emitter did not learn — the destination failed, stopped answering, or
its confirmation timed out — is retained exactly as it was written. The retry, or a force flush or
drain before it, writes the same bytes with the same members again, so a duplicate a retry produces
is the payload the destination may already hold, never a regrouped one. Payloads the destination
confirmed or rejected in the failed attempt are not written again, and records that arrive while a
payload is retained go into later payloads. The members of a retained payload keep their upstream
acknowledgements alive until it resolves; a `DETACHED` emitter still acknowledges upstream at relay
fan-out and still retries the payload. Where the destination answers for every record itself, as a
MongoDB bulk write does per document, a retry carries only the records it left unresolved.

Member values and containers are working values that exist only while the released carriers are
encoded; the records themselves stay in Arrow batches. The packer holds at most `MAX MESSAGES`
prepared members in one candidate, even when the members come from successive carriers. For a
codec with jaq transformations, member preparation, batch transformations and every re-encoding
run in the same job behind the node's data-path semaphore that already runs `ON EMITTING`, so a
slow program never stalls the emitter task. While every data-path permit is held the job waits for
one with the rows the emitter already accepted, which holds the emitter back; only a node that is
stopping refuses it, and the emitter keeps its rows. Candidate work is bounded by `MAX MESSAGES` and the
encodings above; `MAX SIZE` bounds what is written.

### Broker and message emitters

Kafka, Pulsar, RabbitMQ, Redis Pub/Sub, MQTT, NATS, ZeroMQ and SQS publish each batch payload as
one message through the connector's own driver: one Kafka record value, one Pulsar message
payload, one AMQP message body, one `PUBLISH` to a Redis channel, one MQTT `PUBLISH` packet, one
NATS message on the subject, one single-frame ZeroMQ message or one SQS message body. The message
carries once what its members share. The Kafka record key and the Pulsar partition key are the
bytes their `KEY` expression produced, or absent when no `KEY` is declared; the written headers become Kafka and NATS headers, Pulsar
properties, AMQP headers or SQS message attributes; and an SQS FIFO message carries the members'
message group. Without the clause every record stays its own message, carried the same way.

Batching keeps every publishing mode's completion point. `NO ACK` completes when the producer,
channel, client or socket accepts the batch message; the confirming modes wait for one
delivery report, broker receipt, publisher confirm, `PUBACK`, completed QoS 2 handshake or
JetStream `PubAck` for it. `ACK TIMEOUT` bounds that one wait, and a batch message whose outcome
stays unknown is retained for the retry described above.

SQS `SEND BATCH` remains a request shape and is independent of the clause. One `SendMessageBatch`
request carries up to ten batch messages as separate entries within the 1 MiB request limit, and
never two messages of one FIFO message group. The service answers for each entry, and an entry's
answer applies to every member of the batch message it carries. Entries are never merged into one
message, and one entry never carries more than one batch message.

`MAX SIZE` bounds the payload, while the destination bounds the whole message it receives. Where
the connector learns the destination's limit, it checks every message against it before writing,
counting what it writes around the payload:

| Emitter | Limit checked before a message is written | Counted around the payload |
| --- | --- | --- |
| Kafka | The producer's `message.max.bytes` client setting | The record key, headers and record overhead |
| MQTT | The Maximum Packet Size the broker declared in its latest `CONNACK`, and the largest packet the protocol can express | The fixed header, topic, packet identifier, every property and both variable-length prefixes |
| NATS | The `max_payload` the server announced | The message headers |
| Pulsar | The `maxMessageSize` the broker announced when the producer's connection opened | The message metadata: the properties, the partition key and the producer's own fields |
| SQS | 1 MiB | Message attribute names, types and values, and the FIFO message group |
| Syslog COLLECTOR | UDP: at most 65,507 payload bytes; octet-counted TCP/TLS: at most 9,999,999,999 payload bytes; non-transparent TCP: no LF in the payload | UDP adds no transport framing; octet counting adds the decimal payload length and one space (at most 11 bytes); non-transparent framing appends one LF |

A batch message that does not fit is never written. Every member follows the error arms with
class `destination_limit`, which refines `limit`, operation `publish` and one shared reference,
and the message names the size and the limit, such as `MQTT PUBLISH packet of 1200090 bytes
exceeds the broker's maximum packet size of 1048576 bytes`. No outside system answered it, so it
carries no `error.external_code`. The messages around it are still written. Declare a `MAX SIZE`
that leaves room for the metadata to keep batches from reaching the limit.

The Syslog limits apply to the complete encoded payload, including a codec's batch container.
Transport framing is added afterwards and does not count toward `MAX SIZE`. A payload containing LF
under non-transparent framing follows the error arms as a `validation` error,
since it is a value the frame cannot hold rather than one too large, with a reason naming the LF
refusal. The generated [SYSLOG COLLECTOR reference](#syslog) states the shared frame limits.

A Pulsar broker announces its `maxMessageSize` on every connection, so a producer that reconnects to
another broker checks against the new one's. A Pulsar topic can also set a smaller `maxMessageSize`
policy of its own. Only the broker applies it, measuring the metadata and payload with ten bytes of
framing, so such a message is written and refused afterwards. In `MODE ACK` the refusal rejects
every member the same way, as `destination_limit` with the broker's reason and its server error
`NotAllowedError` as `error.external_code`, such as `the PULSAR broker does not allow the message:
Exceed maximum message size`. The protocol gives that refusal no code of its own, so the connector
tells it from the broker's other `NotAllowedError` refusals by the reason Pulsar's broker gives it.
A delivery delay beyond what the namespace or topic allows rejects its record as `refused`. A
`NotAllowedError` with a reason the emitter's outcomes do not name, such as a shadow topic's refusal
of every message sent to it, says nothing about the record: the emitter keeps it, shows the refusal
as its transient error and sends it again on its `RETRY POLICY`. In `MODE NO ACK`
the message was already delivered when the producer accepted it, so the refusal is reported at
finish through the emitter's typed failure, after that earlier completion.

The remaining limits are not visible to the client. RabbitMQ's `max_message_size` is a broker
setting that AMQP never tells a client, and the broker compares it with the message body alone. A
batch message whose body is larger reaches the broker, which refuses it by closing the channel it
arrived on and names the limit, and Nervix rejects the message on that answer, in every publishing
mode: every member follows the error arms with class `destination_limit`, operation `publish`,
one shared reference and the reply code the broker closed the channel with as
`error.external_code`, and the message names the size and the limit, such as `message body of
1200090 bytes exceeds the broker's max_message_size of 1048576 bytes`. The broker
discards the messages written after the refused one with the channel, and Nervix writes them again
on a new channel. A message written ahead of it that the broker had not confirmed yet may have
reached its queue, as it can on a quorum queue, so the write then fails as an infrastructure
failure, and its retry carries every message but the rejected one and those already confirmed.
Headers do not count, so a `MAX SIZE` no larger than `max_message_size` keeps every batch message
within it.

Redis tells a client no limit either. It refuses a message above its `proto-max-bulk-len` with an
`ERR` reply, which only its text tells from any other `ERR`, and every member follows the error arms
like the ones above, as `destination_limit` with `ERR` as `error.external_code`; see
[Redis answers and outcomes](#redis-answers-and-outcomes). ZeroMQ fixes no limit; a receiving socket
configured with a maximum message size drops a larger message after the sending socket has accepted
it.

### Database writes

ClickHouse, Postgres, MySQL, MongoDB and Snowflake write native rows rather than codec containers,
so their emitters require the clause, including for a singleton write. A flush hands the emitter
every run of rows from successive Arrow carriers of one source relay and branch, in the order the
emitter would have published them, and the emitter
writes the run as inserts or bulk writes of at most `MAX MESSAGES` rows. Every source record stays
one row or one document: an array or `VEC` value is one column value, never a set of rows, and no
destination schema changes.

| Emitter | One write | `MAX SIZE` measures |
| --- | --- | --- |
| Elasticsearch | One scoped Bulk request with one `create` action and one document per record | All UTF-8 JSON lines, including escapes and both newlines per document |
| ClickHouse | One `INSERT INTO <table> (<columns>) FORMAT RowBinaryWithNamesAndTypes` request | The column names and types followed by the binary rows, before the driver compresses the body with LZ4 |
| Postgres | One `INSERT ... SELECT ... FROM unnest(...)` statement with native typed arrays and the table's column-type check | The statement text and the encoded parameters. These include the table name, mapped column names and types, values, and the slice bounds and strides used to reconstruct list values. Each parameter array includes its 20-byte header and a four-byte length per element |
| MySQL | One multi-row `INSERT ... VALUES (...), (...)` statement | The statement text and every bound value as the binary protocol encodes it |
| MongoDB | One unordered `insert_many`, or one unordered bulk write of upserts under `ON CONFLICT` | Each inserted document as the driver writes it, with the `_id` it adds to a document that has none, or each upsert's filter and update documents |
| Snowflake | One `INSERT ... SELECT` statement of the SQL API with bound values and the condition that the table is still the one that was checked | The request's complete JSON body as UTF-8 text: the statement, its condition and every bound value |

Everything around the measured payload is framing outside `MAX SIZE`: HTTP headers and the
statement in the ClickHouse URL, the HTTP headers of a Snowflake request, each Postgres parameter's
own length word and the protocol messages, the MySQL packet headers and the parameter types and null
bitmap of its execute packet, and the command and operation fields around MongoDB documents, the
fields the driver adds to every command, and the wire-protocol header. The measured size is exact,
and a write of exactly `MAX SIZE` bytes is sent. A candidate that measures more is halved, and its
first half is measured again while the rest returns to the front of the next candidate. A row whose
own write still measures more follows the error arms with class `limit`, operation `encode`, and a
message naming the limit, such as
`POSTGRES TABLE insert of one row measures 1219 bytes, above MAX SIZE 600B`. The rows around it are
written.

The destination's own limits bound every write too. A MySQL statement binds at most 65,535
placeholders, so an insert carries at most as many rows as fit them: 13,107 rows of five mapped
columns, whatever `MAX MESSAGES` allows. Postgres reads no protocol message above 1,073,741,822
bytes, so a Postgres emitter accepts `MAX SIZE` up to `1073741822B` and is refused above it at
`CREATE`; a write's measured size is never smaller than the message that carries its parameters,
so every Postgres insert stays within the message the server reads. A MongoDB document holds at most 16
MiB, so a row whose document exceeds it follows the error arms as a `destination_limit`
`publish` error naming 16777216 bytes before any write, and the rows around it are written. MongoDB
takes 100,000 writes in one command, more than `MAX MESSAGES` allows, and its driver divides a write
larger than the `maxMessageSizeBytes` the server reports into several commands whose documents it
still answers for one by one. A Snowflake insert holds at most 200,000 elements of one list column,
and a row that has more by itself follows the error arms as a `destination_limit` `publish` error.

A write that fails for a reason specific to its rows — a constraint, a value its column cannot
hold, a packet the server refuses as too large — is written again one row at a time, so the rows
the destination accepts land and only the rows it refuses follow the error arms, each with the
destination's own reason. This includes a Postgres `ON CONFLICT DO UPDATE` whose insert carries one
key twice, which Postgres refuses for the whole statement: row by row, the later row updates the
one before it, exactly as the rows would one insert at a time. MySQL applies the rows of one insert
in order,
so a key repeated in one write is updated by its later row under `DO UPDATE` and keeps its first
row under `DO NOTHING`. A MongoDB write is unordered: one server applies its upserts in the order
the write lists them, with the same result, while a sharded deployment may apply them in parallel.
MongoDB names every document it rejects, so its healthy documents are delivered by the write itself
without a row-by-row pass. A Snowflake insert that fails for such a reason is divided in halves
instead, and each refused half again, so one bad row among 1,000 costs about 20 more inserts and
not 1,000.

A connection failure before a write starts leaves its rows pending for retry. When ClickHouse
loses the result after an insert starts uploading, [its declared action](#clickhouse) settles only
that insert's rows. Earlier inserts with answers keep them, and later inserts stay pending. If
a one-row insert during isolation loses its result, only that row follows the action.

Postgres and MySQL retry a write whose outcome is unknown with its rows unresolved. The rows
before it stay delivered, so a retry can repeat a write that the destination already took. Use a
conflict policy where duplicates matter. Where MongoDB answered for some documents of a write, the
retry carries only the documents it left unresolved. That includes a write whose write concern the
deployment could not satisfy. The documents the server applied stay applied and are delivered, as
[MongoDB](#mongodb) describes. A Snowflake emitter keeps an insert without a clear answer whole and
asks about that same insert again before it writes any other row, as [Lost Snowflake
answers](#lost-snowflake-answers) describes.

Each emitter writes a `BYTES` value in its native binary form. ClickHouse sends the octets in a
`String`, Postgres binds a `bytea` parameter, MySQL binds the octets to a binary or blob column,
and MongoDB sends generic BSON binary data. Snowflake's API takes octets only as hexadecimal text,
which the insert turns back into a `BINARY` value. An `ARRAY` or `VEC` value is a native array in
[ClickHouse](#clickhouse), [Postgres](#postgres), MongoDB and [Snowflake](#snowflake-values). MySQL
binds it as a JSON array.
A `BYTES` element keeps its original octets in a ClickHouse array or a PostgreSQL `bytea[]`. Inside
the JSON text MySQL binds, a `BYTES` element is padded base64 text.

## Dropping emitters

`DROP EMITTER <emitter>` removes the emitter at once and waits for nothing it holds, a destination
that is down or a retry included. Every node that runs it first takes it out of the relays it
reads, so the relays' other consumers keep their pace, then ends it wherever it is, a publish on
the wire included, and closes its transport without a finish. The records it had not delivered are
discarded, wherever they are: held for a `REQUIRED WAIT`, waiting for the emitter's filter, route,
ordering group or envelope to run or for one of its error arms, buffered, waiting for a retry, cut
off in an attempt, given up or staged for a commit. The emitter's share of each is counted as done:
a source whose record the relay's other consumers delivered hears it acknowledged. The answer
reports them as undelivered records. A record the emitter already knows its destination took is
delivered, not discarded, even when the drop arrives while the emitter is still cleaning up after
it, as when an Iceberg emitter removes the staging files of a commit its catalog applied: its
source hears it acknowledged and the answer does not count it. The
[connector contract](connector-contract.md) describes what the host does with each emitter's client.

## Altering emitters

`ALTER <CONNECTOR> <ENTITY> EMITTER` applies one or more comma-separated operations in written order:

```plexus,ignore
ALTER <CONNECTOR> <ENTITY> EMITTER <emitter>
    ADD FROM <relay> [WHERE <expr>]
  | DROP FROM <relay>
  | ALTER FROM <relay> SET WHERE <expr>
  | ALTER FROM <relay> DROP WHERE
  | SET TO <complete destination body>
  | SET CLIENT <client>
  | SET <locator>
  | SET <option>
  | DROP <option>
  | SET MODE <publishing mode>
  | SET ENCODE USING <codec>
  | DROP ENCODE
  | SET <envelope clause>
  | DROP <envelope clause keywords>
  | SET PROPERTIES { <key> = <expression>, ... }
  | DROP PROPERTIES
  | SET INHERIT <inheritance>
  | DROP INHERIT
  | ADD SET <field> = <expression>
  | DROP SET <field>
  | ADD INVOKE <call>
  | DROP INVOKE <n>
  | SET WHERE <expression>
  | DROP WHERE
  | SET COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]
  | DROP COLLECT
  | SET ATTACHED
  | SET DETACHED
  | SET INSTANCES <count>
  | SET INSTANCES PER PARTITION
  | SET MEMORY REQUEST <bytes>
  | DROP MEMORY REQUEST
  | SET ON LOST IN FLIGHT RESEND | ASSUME DELIVERED | FAIL
  | SET BATCH MAX MESSAGES <n> MAX SIZE <bytes>
  | DROP BATCH
  | SET FLUSH EACH <duration> MAX BATCH SIZE <bytes>
  | SET FLUSH IMMEDIATE
  | <error arm change>
  [, ...];
```

The ALTER head must name the stored emitter's connector and entity. A mismatched head is refused
with both phrases in the diagnostic. Changing that kind requires dropping the emitter and creating
one of the new kind.

`SET TO` accepts that entity's complete body after `TO`: reference, quoted locator and entity
options, required `MODE`, its codec, direct `VALUES` mapping or explicit `WITHOUT BODY`, and its
[envelope clauses](#envelope-clauses). It replaces the payload selection and the envelope. An
explicitly written construction replaces the construction; omitting construction keeps the existing
one. Batching and flush policies remain in place.

The other operations change one part of the stored emitter and keep the rest of it as it was:

- `SET CLIENT` changes the client reference of an entity that writes through a client.
- `SET <locator>` writes the locator the entity declares, such as `SET TOPIC 'orders'`,
  `SET QUEUE 'orders'` or `SET TABLE 'public.orders'`.
- `SET <option>` writes one option the entity declares, in a form its body accepts, such as
  `SET FIFO GROUP tenant`, `SET SEND BATCH`, `SET METHOD 'PUT'`, `SET ROUTING KEY input.region`,
  `SET ON CONFLICT ('id') DO UPDATE`, `SET NAMESPACE 'Analytics.Events'`, `SET COMMIT EACH 1m MAX
  SIZE 512MiB`, `SET ATTRIBUTES { … }` or `SET METRIC '…' UNIT '…' GAUGE`. `DROP <option>` removes
  an optional option, such as `DROP FIFO GROUP`, `DROP PLATFORM`, `DROP HEADERS`,
  `DROP ON CONFLICT` or `DROP SCOPE`. Dropping an option the stored body does not write is refused, for example with
  `the stored SQS QUEUE emitter writes no FIFO GROUP, so there is no FIFO GROUP to drop`, and a
  required option has no `DROP`. An `ON CONFLICT` clause is checked against the stored `VALUES`
  mapping as the body that writes both would be.
- `SET MODE` writes one of the publishing modes the entity declares, with its complete policy.
  Completion offers exactly those modes, and any other is refused where it is written.
- `SET ENCODE USING` and `DROP ENCODE` are available only for encoded destinations; dropping an
  absent codec fails, and HTTP requires an explicit body selection.
- `SET <envelope clause>` writes one [envelope clause](#envelope-clauses) the entity declares, such
  as `SET TIMESTAMP input.occurred_at`, `SET DELAY 5s` or the flag `SET MANDATORY`, in place of what
  the envelope wrote for it. `DROP` followed by the clause's keywords removes it, such as
  `DROP DELAY` or `DROP MANDATORY`. `SET PROPERTIES` replaces the properties the envelope sets and
  `DROP PROPERTIES` removes them, under an entity that declares properties. A clause or a property
  set the entity does not declare is refused where it is written, and dropping one the envelope
  does not write is refused.
- `SET INHERIT`, `DROP INHERIT`, `ADD SET`, `DROP SET <field>`, `ADD INVOKE`, `DROP INVOKE <n>`,
  `SET WHERE` and `DROP WHERE` change the emitter's construction where it stands, as
  [Codec-emitter construction](#codec-emitter-construction) describes it: `ADD SET` and
  `ADD INVOKE` append after what the construction writes, `DROP SET` removes the one assignment to
  the field, and `DROP INVOKE` removes the `n`th call counted from one in written order. A direct
  `VALUES` emitter writes its values itself, so it offers `SET WHERE` and `DROP WHERE` alone. A
  `DROP` of a part the construction does not write is refused.
- `SET BATCH` adds or replaces a clause, while `DROP BATCH` fails if it is absent or required by
  the entity.
- `SET INSTANCES <count>` and `SET INSTANCES PER PARTITION` replace the emitter's
  [instances](#emitter-instances), revalidating its inputs' shared parametrizer and every placement
  rule that names it. An entity that runs one instance does not offer the operation and refuses it
  with its reason.
- `SET ON LOST IN FLIGHT <action>` replaces the action of the emitter's current mode and keeps the
  rest of it, and only an entity that declares a transfer can break partway offers it; the others
  refuse it with their reason. Whether the mode and the client the result names take the clause is
  checked once every operation of the statement has applied, as [Lost in flight](#lost-in-flight)
  describes.
- `ADD <arm> [AT <n>]`, `DROP ON ERROR [<n>]`, `REPLACE ON ERROR <n> <arm>` and `SET <arm> …` change
  the emitter's error arms, as [Altering Error Arms](processors.md#altering-error-arms) describes
  them, without `ALTER ROUTE TO`, since an emitter writes one list.

An operation whose result the entity does not keep is refused once every operation of the
statement has applied, by the registry checks every `CREATE` result also passes. These operations
validate atomically against the complete candidate graph.

`ADD FROM` rejects an already configured relay. `DROP FROM` cannot remove the final input.
`ALTER FROM ... SET WHERE` adds or replaces that source's predicate; `ALTER FROM ... DROP WHERE`
fails when the source has no predicate.

Changing only the `MEMORY REQUEST` touches nothing that runs. Changing only `FLUSH` is a `DYNAMIC`
update. The live emitter keeps its pending Arrow batches,
installs the new cadence, and receives a force-flush kick, so buffered output is neither discarded
nor re-encoded. Source-predicate, destination, option, publishing-mode, client, codec, envelope,
construction, collection, batching, attachment, instance and error arm changes use `ENTITY_PAUSE`:
Nervix gates all of the emitter's source relays, drains collected input and pending emitter output,
replaces that emitter's tasks, one per instance, and releases the gates. Changing source membership
uses `DOMAIN_PAUSE` because it changes graph topology. Other relays continue flowing during an
entity pause; sibling consumers of a gated source may see bounded backpressure until the gate is
released. The complete candidate graph is validated before any change is committed.

## Codec-emitter construction

Codec emitters are transforming routes. They begin with an empty codec-schema payload and use
explicit inheritance and ordered assignment:

```plexus
CREATE IF NOT EXISTS KAFKA TOPIC EMITTER kafka_notifications
  FROM notifications
  TO kafka_main TOPIC 'notifications_out'
    MODE ACK PARALLEL MAX 1000 ACK TIMEOUT 30s
      RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING notification_codec
  INHERIT ALL EXCEPT raw, secret
  SET secret = leak_sensitive(input.secret),
      normalized = lower(input.raw)
  WHERE output.active
  INVOKE write_header("tenant", input.tenant),
         write_header("route", output.normalized)
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

`message.field` reads the [working message](working-message.md), `input.field` always reads the
source relay row, and `output.field` requires prior initialization. Relay-qualified fields are
invalid. There is no implicit identity transformation and no `UNSET`; use `INHERIT ALL EXCEPT`.

External sensitivity is strict. Every sensitive payload value requires `leak_sensitive(...)` or an
explicit `INHERIT field LEAK SENSITIVE`, even when the codec target field is also sensitive.

## Direct-emitter values

Database, object-store, and OTEL direct emitters construct external name-keyed mappings:

```plexus,ignore
VALUES {
  "tenant" = input.tenant,
  "normalized" = lower(input.action),
  "secret" = leak_sensitive(input.secret)
}
WHERE input.active
```

Entries are independent and do not create variables. Order does not affect evaluation, duplicate
external keys are invalid, `output` is unavailable, and sensitive values require explicit leakage.
Bare fields, `message.field`, and `input.field` read the source row. Direct emitters reject
`INHERIT` and all current direct emitters reject `INVOKE`.

Nervix checks these mappings against the source schema during `CREATE` and `ALTER`, before opening
the destination. Row-store emitters accept the scalar, array and vector types their stores declare.
Each row store refuses `DURATION`. Iceberg also refuses `U64`, Elasticsearch `DECIMAL` and Snowflake
`F32`. The error names the mapped field and the reason. The [decimal column rules](#decimal-columns)
cover both scalar fields and list elements.

OTEL fields require their documented exact types. For example, an I32 source field can supply
`severity_number`, while the integer literal `9` is inferred as I64 and is refused for that field.
OTEL attributes accept supported scalar values and arrays or vectors of those values. OTEL refuses
`DURATION` and `DECIMAL` in both fields and attributes.
`RESOURCE` entries
must be literal expressions. Mapping types are never implicitly coerced. A refused alteration
preserves the emitter's accepted configuration.

### Values a store does not hold

Each database and Iceberg emitter follows the [row-store encoding rule](connector-contract.md#row-store-encodings).
The generated `VALUES held at the top level` and `VALUES held in a list` rows in its capability
table give the exact types and values it can write. A value outside that range follows the
emitter's error arms before the write. The `validation` error of operation `values` names the
affected field as `<connector>.<column>` and the constraint it failed, for example `MONGODB VALUES key 'at' holds a
DATETIME finer than whole milliseconds, which the store does not hold`. The rejected value
stays out of the message. Other rows keep their own outcomes. A null is stored as null.

To store a value a store would refuse, write the conversion in `VALUES`, such as
`date_trunc('microsecond', input.at)` for MySQL or `date_trunc('millisecond', input.at)` for MongoDB;
the converted value is then stored exactly.

### Decimal columns

Map a `DECIMAL<p, s>` field directly, for example `VALUES { 'price' = input.price }`. The
destination column determines which numbers it can hold. A nullable destination holds the
field's null.

- **PostgreSQL.** Use `numeric` for a scalar and `numeric[]` for a list. An unconstrained
  `numeric` holds any Plexus decimal. With `numeric(10,2)`, `2.340` is stored as `2.34`.
  A value such as `2.349` would round, so Nervix sends its row to the emitter's validation
  error arms and names the column. A value with too many whole digits also refuses its row.
  The same precision and scale checks apply to each element of a numeric array.
- **MySQL and MariaDB.** Use `DECIMAL` or `NUMERIC` for a scalar. The emitter checks the
  actual column's precision, scale and sign. For a list, use a text column such as `LONGTEXT`
  or MariaDB's text-backed `JSON` alias. Nervix writes JSON numbers with every digit and
  preserves nested lists and null elements. Native MySQL `JSON` cannot accept this mapping.
  The emitter reports the incompatible column when it opens.

- **ClickHouse.** The destination's `Decimal(P, S)` determines the precision, scale and 32-, 64-,
  128- or 256-bit storage width. A column with scale 2 holds `19.900` as `19.90`. A value such as
  `19.901` loses a digit at that scale, so Nervix refuses its row. A value whose resulting integer
  needs more than `P` digits also refuses its row. Both errors name the column and leave the other
  rows eligible to be written.
- **MongoDB.** BSON `Decimal128` holds types of up to 34 digits. It keeps the field's exponent, so
  a value of scale 2 retains both places in `19.90`. A field declared with more than 34 digits is
  refused at `CREATE` or `ALTER`.
- **Snowflake.** A type of up to 38 digits, at most 37 of them after the point, can be mapped. The
  column's `NUMBER(P, S)` decides which values fit. With `NUMBER(4, 1)`, `20.50` is stored as
  `20.5`. A value such as `20.25` would round, and `1234.5` has too many whole digits. Nervix
  refuses such a row before it writes and names the column. The same check applies to each element
  of a list.
- **Iceberg.** A type of up to 38 digits can be mapped. When the emitter opens the table, its
  decimal column must have the exact mapped precision and scale. A `DECIMAL<10, 2>` mapping needs
  a `decimal(10, 2)` column. The emitter reports a mismatch by column as a misconfiguration.

## Header invocations

`write_header` is a side-effect function. It accepts a statically non-null `STRING` name and a
statically non-null value of a type the emitter's header model declares, `STRING` on every emitter
but `SQS QUEUE`, and is valid only as a top-level `INVOKE` call. Sensitive values require
`leak_sensitive`. Calls execute left to right after payload finalization and route filtering. Header
mutations are staged in a temporary route-local envelope; invocation failure prevents payload and
partial-envelope publication.

Each emitter that writes transport headers declares a
[header model](./connector-contract.md#header-models), which `DESCRIBE EMITTER` shows as its
`headers:` line:

<!-- connector-matrix:emit-headers:start -->
| Emitter | Header model | What a record's `write_header` calls become |
| --- | --- | --- |
| `KAFKA TOPIC` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `PULSAR TOPIC` | `last_wins`, exact names | one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |
| `RABBITMQ QUEUE` | `sorted_by_name`, exact names | one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
| `RABBITMQ EXCHANGE` | `sorted_by_name`, exact names | one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
| `MQTT TOPIC` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `NATS SUBJECT` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `NATS STREAM` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `SQS QUEUE` | `last_wins`, exact names; STRING as String; U8, I8, U16, I16, U32, I32, U64, I64 as Number; BYTES as Binary | one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included; a value's exact type decides the type it travels as |

`CLIENT CONSUMER`, `HTTP REQUEST`, `REDIS PUBSUB`, `ZEROMQ PUSH`, `SENTRY EVENT`, `SYSLOG COLLECTOR`, `PROMETHEUS EXPOSITION`, `OTEL LOGS`, `OTEL TRACES`, `OTEL METRICS`, `CLICKHOUSE TABLE`, `BIGQUERY TABLE`, `POSTGRES TABLE`, `MYSQL TABLE`, `MONGODB COLLECTION`, `SNOWFLAKE TABLE`, `ICEBERG TABLE`, `ELASTICSEARCH INDEX`, `ELASTICSEARCH DATA STREAM` refuse `write_header`: their records write no headers of their own.
<!-- connector-matrix:emit-headers:end -->

Where an emitter keeps one value per name, a second `write_header` whose name is a string literal equal,
as the emitter compares names, to an earlier literal one is refused when the statement is validated,
with a message such as `emitter 'out' in domain 'shop' writes header 'route' at INVOKE #1 and again
at #3, but PULSAR TOPIC emitters keep one value per header name, so the later write would replace
the earlier one on every record`. A name an expression computes is not compared then: at run time a
later write of the name replaces the earlier value, as the model states.

Emitter expressions use the same typed surface as other runtime nodes:

- arithmetic: `+`, `-`, `*`, `/`, `%`
- comparisons and boolean logic: `=`, `!=`, `>`, `<`, `>=`, `<=`, `AND`, `OR`, `NOT`
- `CAST` converts a typed value and `PARSE` reads a value from text. Their `TRY_` forms yield
  a typed null on conversion failure.
- JSON extraction: `JSON_VALUE::<TYPE>(doc, '$.path')`, `TRY_JSON_VALUE::<TYPE>(doc, '$.path')`,
  and `JSON_EXISTS(doc, '$.path')`
- built-ins: string, null-handling, numeric, regex, and contextual functions such as `lower`, `coalesce`, `abs`, `regexp_substr`, `now`, and `uuid_v4`

Nothing [supplies the result type](filter-map-functions.md#where-the-type-comes-from) of a
conversion or a JSON read in `VALUES` and envelope expressions, so write it after the name, as in
`PARSE::<I64>(input.amount_text)`. A number on its own takes the type its envelope property
declares, as in `priority = 5`. In `VALUES` it is an `I64` or an `F64`; write `CAST::<I32>(5)`
for another type.

See [Expression Functions](filter-map-functions.md) for the full function reference.

That expression surface applies to the full Nervix internal schema type set:

- `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`
- `F32`, `F64`
- `BOOL`, `STRING`, `DATETIME`, `DURATION`, `BYTES`
- `DECIMAL<p, s>`, which expressions compare and AVRO and CBOR wire codecs encode in their native
  decimal forms. See [Decimal Wire Fields](schemas-and-codecs.md#decimal-wire-fields).

Nested conditions and chained calls such as `contains(lower(trim(input.raw)), 'warn')` are supported
before encoding.

Client-backed emitters can use resource-mounted client config values for TLS material and other file-based settings. See [Resources](resources.md#client-config-mounts).

## Envelope clauses

An emitter sets what its transport carries beside each payload with envelope clauses. They follow
the payload — `ENCODE USING <codec>`, `VALUES { … }` with its `ON CONFLICT`, `WITHOUT BODY`, or a
client emitter's `MODE` — and come before the construction:

```plexus,ignore
TO <client> [<locator>] [<entity options>]
  MODE <mode>
  (ENCODE USING <codec> | VALUES { … } [ON CONFLICT …] | WITHOUT BODY)
  [PERSISTENT] [MANDATORY] [RETAIN]
  [TIMESTAMP <expression>]
  [DELIVER AFTER <duration>] [DELAY <duration>]
  [REPLY TO <expression>] [MESSAGE ID <expression>] [DEDUPLICATION ID <expression>]
  [PROPERTIES { <key> = <expression>, … }]
[INHERIT …] [SET …] [WHERE …] [INVOKE …]
```

A statement writes each clause at most once, in this order, and only where the emitter's entity
declares it; completion offers exactly the clauses the entity declares. `PROPERTIES` sets keys of
the entity's closed property set, written without quotes in lower case (exact declared spelling),
each at most once and in any order; a quoted name, another letter case, or a clause or key the
entity does not declare is refused as a syntax error where it is written, and
the registry refuses an undeclared clause or key again in a Model that reaches it another way. The
[capability matrix](connector-capabilities.md) lists the clauses and properties each entity
declares, and each entity's section below says what its transport does with them. `KAFKA TOPIC`
declares `KEY`, `PARTITION FROM BRANCH` and `TIMESTAMP`, which [Kafka](#kafka) writes as each record's key, destination partition and create time, `PULSAR TOPIC`
declares `KEY`, `PARTITION FROM BRANCH`, `TIMESTAMP` and `DELIVER AFTER`, which [Pulsar](#pulsar) writes as each message's key, destination partition, event
time and delivery time, `SQS QUEUE`
declares `DELAY` and `DEDUPLICATION ID`, which [SQS](#sqs) sends with each message, and the two
[RabbitMQ](#rabbitmq) entities declare `PERSISTENT`, `MANDATORY`, `TIMESTAMP` and their AMQP
`PROPERTIES` below. Every emitter refuses clauses and keys its entity does not declare.

For each clause its entity declares, `ALTER` offers `SET` with the clause written in full and
`DROP` with its keywords, such as `SET PERSISTENT`, `SET TIMESTAMP <expression>` or `DROP DELAY`,
and `SET PROPERTIES { … }` and `DROP PROPERTIES` where it declares properties; see
[Altering emitters](#altering-emitters). `SET PROPERTIES` replaces the complete nonempty property
set. Each operation preserves the envelope fields it does not name, and a `DROP` of a clause or of
properties the envelope does not write is refused. Inside a property set, completion offers the
declared keys that have not yet been written.

| Clause | Written with | Value every record carries |
| --- | --- | --- |
| `PERSISTENT`, `MANDATORY`, `RETAIN`, `PARTITION FROM BRANCH` | nothing | the declared flag or destination-partition rule |
| `KEY` | an expression | its non-null `STRING` encoded as UTF-8, or its exact `BYTES` |
| `TIMESTAMP` | an expression | its non-null `DATETIME` |
| `DELIVER AFTER`, `DELAY` | a duration literal | the duration, greater than zero |
| `REPLY TO`, `MESSAGE ID`, `DEDUPLICATION ID` | an expression | its non-null `STRING` |
| `PROPERTIES` key | an expression | its non-null value of the key's declared type: an unsigned or signed integer of a declared width, `BOOL`, `STRING`, `DATETIME` or `BYTES` |

An envelope expression reads what a header write reads: the source record as `input`, the record
the emitter publishes as `message`, and the output its route constructs as `output` where it
constructs one — a codec or client emitter that writes a construction, or an HTTP emitter with an
encoded body — together with the materialized state, lookups and UDFs the emitter may reach. An
emitter without a construction publishes its source records, so its `message` is the source record
and it has no `output`. Every value has the clause's or key's exact type and is statically non-null,
and a sensitive value requires `leak_sensitive`, as `CREATE` and `ALTER` check with a message such
as `envelope TIMESTAMP requires an exact, non-null, non-sensitive DATETIME value`.

`KEY <expression>` on `KAFKA TOPIC` and `PULSAR TOPIC` writes the external message key. It also
reads `branch.*` in the source's exact parametrizer, before external delivery collapses that
identity. For example, `KEY branch.tenant` writes the tenant string's UTF-8 bytes, while
`KEY hex_decode('00ff10')` writes those three bytes. No other type is converted: a numeric key
needs an explicit conversion to `STRING` or `BYTES`. Nullability and sensitivity are checked
at `CREATE` and `ALTER`, including the sensitivity of branch fields. An empty value is a present,
empty key; an omitted `KEY` is a null key. Change it with `SET KEY <expression>` or `DROP KEY`.

`PARTITION FROM BRANCH`, written after `KEY` and before `TIMESTAMP`, sends source parametrizer
partition `p` to destination partition `p mod P`, where `P` is the broker topic's partition count.
A parametrizer with one partition supplies `p = 0`. The source must declare a parametrizer. Kafka
writes an explicit record partition and Pulsar writes to the selected partition topic; the key
bytes remain exactly the declared key and do not select another partition. Provision the external
topic and its partitions before starting the domain. Without this clause, Kafka and Pulsar use
their producers' key routing and distribute messages without a key across partitions. The
evaluated key and source partition remain with the retained payload through retries and batching;
records with different keys or destination-partition selections never share a batch payload.

Nervix evaluates the envelope once for every batch it admits, after the route kept and finalized
its rows, with the execution time and materialized-state snapshot the route used. A record whose
envelope expression fails or produces no value is not sent. It follows the error arms as an
`evaluation` error of the `publish` operation whose message begins `envelope` and names the clause
or key, such as `envelope MESSAGE ID expression failed with division_by_zero at …`, and the
emitter's other records are still sent. A record the route's `WHERE` drops is never evaluated.

Each record reaches its connector with its evaluated envelope. Records whose envelopes differ never
share a [batch payload](#batch-payloads). A payload is retained with its envelope until the
connector answers for it, so every attempt, including the one after an unknown outcome, sends the
envelope the first attempt sent. `DESCRIBE EMITTER` prints the envelope on its `envelope:` line as
the statement writes it, or `envelope: none`, and `SHOW CREATE` writes it in the destination's
section. `ALTER … SET TO` replaces the envelope with the rest of the destination body, so a body
that writes no envelope clause removes them, while `SET <envelope clause>`, `DROP` with a clause's
keywords and `SET|DROP PROPERTIES` change one part and keep the rest. A changed envelope is a
destination change, applied with `ENTITY_PAUSE`.

## TLS Client Configuration

Emitter TLS is configured on the referenced `CLIENT` exactly the same way as [ingestor
TLS](./ingestors.md#tls-client-configuration). `DESCRIBE EMITTER` names a damaged TLS file, and what
is wrong with it, in the same words.

Common pattern:

```plexus,ignore
CREATE [IF NOT EXISTS] <kind> CLIENT <name>
  MOUNT <tls_resource> VERSION <n>|LATEST
  CONFIG {
    ...
    tls_ca_file = '{{ tls_resource }}/ca.pem'
  };
```

Transport-specific expectations:

- `KAFKA`: requires `bootstrap.servers` and accepts one name per librdkafka property, with the
  Nervix-owned keys refused at `CREATE`; see [Kafka client configuration](ingestors.md#kafka).
  Other keys pass through after offline name and value validation. Provision output topics before
  starting the emitter, which verifies its topic before sending. Typically set
  `'security.protocol' = 'ssl'`, `'ssl.ca.location' = '{{ tls_resource }}/ca.pem'`, and optional
  `'ssl.certificate.location'` plus `'ssl.key.location'`.
- `RABBITMQ`: use `amqps://...` in `addr`; Nervix honors `tls_ca_file` and presents `tls_cert_file` with `tls_key_file` as its client certificate; see [RabbitMQ](./ingestors.md#rabbitmq).
- `REDIS`: use `rediss://...` or `valkeys://...` in `addr`; Nervix trusts the host's trust store, or
  only `tls_ca_file` when it is set, and presents `tls_cert_file` with `tls_key_file` as its client
  certificate. A plaintext `redis://` or `valkey://` address reads none of the three files; see
  [Redis Pub/Sub](#redis-pubsub).
- `MQTT`: use `mqtts://...` in `addr`; Nervix requires `tls_ca_file` and supports `tls_cert_file` plus `tls_key_file`. A plaintext `mqtt://` address reads no TLS file, so `CREATE MQTT CLIENT` refuses all three with it.
- `NATS`: use `tls://...` in `addr`; Nervix trusts the platform's native roots, or only `tls_ca_file` when it is set, and presents `tls_cert_file` with `tls_key_file` as its client certificate; a `nats://` address uses TLS only when the server requires it. See [NATS](./ingestors.md#nats).
- `PULSAR`: use `pulsar+ssl://...` in `addr`; Nervix honors `tls_ca_file`, presents `tls_cert_file` with `tls_key_file` as its client certificate, and honors optional `tls_allow_insecure_connection` plus `tls_hostname_verification_enabled`, all of which `CREATE PULSAR CLIENT` refuses with a plaintext `pulsar://...` address; see [Pulsar](./ingestors.md#pulsar).
- `SQS`: use an `https://...` `endpoint`; Nervix trusts the platform's native roots, or only
  `tls_ca_file` when it is set, and honors optional `timeout_ms`. `CREATE SQS CLIENT` refuses a
  `tls_ca_file` that holds no certificate it could trust. An SQS connection presents no client
  certificate, so `CREATE SQS CLIENT` refuses `tls_cert_file` and `tls_key_file`.
- `SENTRY`: the referenced `SENTRY CLIENT` carries an `https://...` `dsn`; its `tls_ca_file` adds
  trust roots beside Nervix's bundled Mozilla roots and the host's native roots, and
  `tls_cert_file` with `tls_key_file` presents
  a client certificate.
- `OTEL`: use an `https://...` `endpoint`; Nervix honors `tls_ca_file`, `tls_cert_file`, and
  `tls_key_file` for both OTLP/gRPC and OTLP/HTTP-protobuf. `tls_ca_file` adds a server trust root,
  and TLS file keys with an `http://` endpoint are refused; see [OTEL](#otel).
- `CLICKHOUSE`: use an `https://...` `addr` with mounted `tls_ca_file` and required positive
  `timeout_ms`; HTTP addresses refuse TLS file keys.
- `SNOWFLAKE`: `endpoint` is always an `https://...` address. An optional `tls_ca_file` from the
  client's own `MOUNT` adds a server trust root; see [Snowflake](#snowflake-client-settings).
- `BIGQUERY`: `endpoint` and `write_endpoint` are always `https://...` addresses. Nervix trusts its
  bundled Mozilla roots and the host's trust store for both. With `token_file`, an optional
  `tls_ca_file` adds a trust root. With `workload_service_account`, the client takes none; see
  [BigQuery](#signing-in-to-bigquery).
- `POSTGRES`: use `sslmode=verify-full` in the `addr` URL. It trusts the Mozilla roots its driver
  bundles, not the host's trust store, together with the certificates in `tls_ca_file`, and
  presents `tls_cert_file` with `tls_key_file` as its client certificate. `sslmode=disable` is the
  only other accepted policy; see [Postgres](#postgres).
- `MYSQL`: enable TLS with `require_ssl=true` in `addr` or with mounted TLS files. Nervix honors `tls_ca_file` and paired `tls_cert_file`/`tls_key_file` client identity files; see [MySQL](#mysql) for the URL verification policy.
- `MONGODB`: Nervix honors `tls_ca_file`, and `tls_cert_file` with `tls_key_file` as its client
  certificate; any of them enables TLS without `tls=true` in `addr`, and an `addr` with `tls=false`
  refuses them. See [MongoDB](#mongodb).
- `SYSLOG`: select `protocol = 'tls'`. Optional `tls_ca_file` adds a server trust root;
  optional `tls_cert_file` and `tls_key_file` configure client authentication and must appear
  together.
- `S3`, `GCS`, `AZURE_BLOB` and `ICEBERG_REST`: the object-store and catalog clients of an Iceberg
  emitter use TLS for every HTTPS request: the default AWS and Google endpoints, an `https://`
  `endpoint`, `service_path` or `uri`, and a `wasbs://` or `abfss://` location. Each verifies the
  server against the bundled WebPKI roots, the platform's native roots and its own `tls_ca_file`,
  and `tls_cert_file` with `tls_key_file` presents a client certificate. The catalog client's files
  apply to catalog requests and the object-store client's to data files and credential calls; see
  [Iceberg](#iceberg).

Example Kafka TLS emitter client:

```plexus
CREATE IF NOT EXISTS KAFKA CLIENT kafka_tls
  MOUNT dev_tls VERSION 1
  CONFIG {
    'bootstrap.servers' = '127.0.0.1:9094',
    'security.protocol' = 'ssl',
    'ssl.ca.location' = '{{ dev_tls }}/ca.pem'
  };
```

## Client Deadlines

A client's `timeout_ms`, `connect_timeout_ms` and `handshake_timeout_ms` mean the same thing for
every connector that reads them. `timeout_ms` bounds the whole of one request or operation: name
resolution, connection setup, TLS and the answer. `connect_timeout_ms` bounds establishing a
connection the emitter opens itself: name resolution, the address attempts, TLS and the protocol's
own handshake. `handshake_timeout_ms` bounds the handshake of a connection a listening emitter
accepted, after which that connection is closed. Each value is a positive whole number of
milliseconds.

`HTTP`, `SENTRY`, `OTEL`, `SQS`, `CLICKHOUSE`, `ELASTICSEARCH`, `SNOWFLAKE`, `NATS`, `ZEROMQ`,
`SYSLOG` and the Iceberg emitter's object-store clients read `timeout_ms`; an `HTTP` request
emitter's client requires it, and a `SYSLOG` emitter's client bounds writing and flushing each frame
by it. A `NATS` client's `timeout_ms` bounds a Core NATS write: its hand-over to the client and the
client's flush to its socket. A `NATS STREAM` emitter refuses a client that sets `timeout_ms`,
because `ACK TIMEOUT` ends its stream lookup and its wait for each acknowledgement. A `RABBITMQ`
client's `timeout_ms` bounds the round trip that ends a `NO ACK` write. A `SNOWFLAKE` client's
`timeout_ms` bounds one statement: its submission, the wait until it has ended and its answer.
`ELASTICSEARCH` and `SNOWFLAKE` clients require `connect_timeout_ms`.
`RABBITMQ`, `REDIS`, `SYSLOG` and `ZEROMQ` clients read `connect_timeout_ms`, and allow 30 seconds
when it is left out; a `REDIS` command pool also waits no longer than that to check out a
connection. A `RABBITMQ` client's `connect_timeout_ms` covers resolving the broker, the address
attempts, TLS, the AMQP handshake, opening the emitter's channel, selecting publisher confirms under
`ACK` and checking its queue. A `ZEROMQ` client's `connect_timeout_ms` covers a connect-mode
socket's connection and its ZMTP handshake, a listening `ZEROMQ` client requires
`handshake_timeout_ms` for the ZMTP handshake of each peer that connects to it, and its
`timeout_ms` bounds each send. A request, send,
write, connection or round trip that runs out of its deadline becomes the emitter's transient
status, and the emitter retries on its policy; a deadline that runs out is reported naming the key
and its bound. [Connector Capabilities](connector-capabilities.md) lists each entity's network waits
and what bounds each one, including the waits nothing bounds yet.

## Supported Emitter Emitters

### Kafka

<!-- connector-matrix:emit-kafka-topic:start -->
```plexus,ignore
CREATE KAFKA TOPIC EMITTER <name>
  FROM <relay>
  TO <client> TOPIC 'orders'
    MODE <mode>
    ENCODE USING <codec>
    [KEY 'record-key']
    [PARTITION FROM BRANCH]
    [TIMESTAMP occurred_at]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | KAFKA client |
| Locator and validation rule | TOPIC 'orders' (kafka_topic) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | KEY 'record-key'<br>PARTITION FROM BRANCH<br>TIMESTAMP occurred_at |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Kafka broker error, by librdkafka's name: upper-case words joined by underscores, as rd_kafka_err2name names the code the broker answered with; for example `MSG_SIZE_TOO_LARGE` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `INVALID_MSG`: record rejection<br>`INVALID_MSG_SIZE`: record rejection<br>`MSG_SIZE_TOO_LARGE`: record rejection<br>`INVALID_TIMESTAMP`: record rejection<br>`INVALID_RECORD`: record rejection<br>`SASL_AUTHENTICATION_FAILED`: misconfigured<br>`_AUTHENTICATION`: misconfigured<br>`UNSUPPORTED_SASL_MECHANISM`: misconfigured<br>`ILLEGAL_SASL_STATE`: misconfigured<br>`TOPIC_AUTHORIZATION_FAILED`: misconfigured<br>`GROUP_AUTHORIZATION_FAILED`: misconfigured<br>`CLUSTER_AUTHORIZATION_FAILED`: misconfigured<br>`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`: misconfigured<br>`DELEGATION_TOKEN_AUTHORIZATION_FAILED`: misconfigured<br>`UNKNOWN_TOPIC_OR_PART`: misconfigured<br>`UNKNOWN_TOPIC_ID`: misconfigured<br>`_UNKNOWN_TOPIC`: misconfigured<br>`_UNKNOWN_PARTITION`: misconfigured |
| Buffers | `metadata_response` (not measured, owned by operation): native topic metadata response for verification or PARTITION FROM BRANCH, at most receive.message.max.bytes (default 100000000): set by receive.message.max.bytes; when full, fails the publish for the host to retry<br>`send_queue` (not measured, owned by connector instance): records the producer queues under ACK: set by queue.buffering.max.kbytes, 1048576 kibibytes when omitted, within the limit set by queue.buffering.max.messages, driver default 100000 records; when full, holds back what fills it<br>`send_queue` (not measured, owned by connector instance): records the producer queues under NO ACK: set by queue.buffering.max.kbytes, 1048576 kibibytes when omitted, within the limit set by queue.buffering.max.messages, driver default 100000 records; when full, fails the publish for the host to retry<br>`unconfirmed_records` (holds no data in memory, owned by connector instance): records awaiting confirmation under ACK: set by ACK PARALLEL MAX; when full, holds back what fills it |
| Network waits | connector admission and local TLS file reads during client creation: unbounded<br>librdkafka threads initializing during client creation: driver default, 60 s for the driver's threads to start<br>commands memory and a connector worker before topic verification or PARTITION FROM BRANCH metadata (node backpressure): unbounded<br>the Kafka metadata call for topic verification or PARTITION FROM BRANCH: driver default, socket.timeout.ms (60 s by default, maximum 300 s)<br>a produce request: driver default, request.timeout.ms, 30 s<br>delivery under NO ACK: driver default, delivery.timeout.ms, 300 s<br>delivery under ACK: `ACK TIMEOUT`<br>a failed publish under ACK, for the reports of the records its purge gave up: `ACK TIMEOUT`<br>destroying a producer, for its polling thread and the reports of the records its purge failed: driver default, 100 ms poll, then a 500 ms flush |
| Driver limits | Kafka clients accept one name per property and refuse Nervix-owned keys. The emitter checks the topic with the producer's allow.auto.create.topics setting before publishing; librdkafka defaults it to true. MODE ACK sets delivery.timeout.ms from ACK TIMEOUT.<br>librdkafka uses reconnect.backoff.ms (100 ms) and reconnect.backoff.max.ms (10 s) to schedule its own broker reconnects. The host's retry policy paces its next call.<br>librdkafka can resend a failed produce request up to retries times, until the record's delivery.timeout.ms passes. Under ACK the emitter's RETRY POLICY can then retry unresolved records. Under NO ACK a record librdkafka gives up is lost. With idempotence off, a resend after a lost answer can store the same record twice. With more than one request in flight, a resend can also put one key's records out of order under NO ACK and ACK PARALLEL. enable.idempotence=true lets the broker discard resent copies from the same producer and preserves their order. max.in.flight.requests.per.connection=1 preserves order alone.<br>librdkafka ends an idempotent producer for good once it can no longer keep its promise, such as when the broker lost records it had confirmed or does not let the client write idempotently. The emitter opens another producer at its next attempt. Idempotence holds within one producer: under ACK a record the ended one sent without an answer can be stored twice; under NO ACK the records it queued are lost, and the first record through the next one waits for the broker's answer.<br>message.max.bytes 1000000<br>A record whose payload exceeds the whole queue.buffering.max.kbytes is rejected through the emitter's error arms.<br>A producer whose last handle is gone is destroyed by one connector control job, which waits for a place rather than being refused; no Nervix key changes rust-rdkafka's 100 ms poll or 500 ms flush, and librdkafka then joins its threads, a broker thread still resolving a name included. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [KAFKA TOPIC capability and mirror reference](connector-capabilities.md#kafka-topic-emit).
<!-- connector-matrix:emit-kafka-topic:end -->

`TOPIC` uses the same rule as [Kafka ingestion](ingestors.md#kafka): 1 to 249 ASCII letters,
digits, `.`, `_` and `-`, other than `.` and `..`, produced to exactly as written. The emitter
declares the `KEY`, `PARTITION FROM BRANCH` and `TIMESTAMP` envelope clauses and no `PROPERTIES`
block. The `KAFKA CLIENT` it names requires `bootstrap.servers` and refuses the Nervix-owned keys the
[Kafka ingestion section](ingestors.md#kafka) lists.

[`write_header`](filter-map-functions.md#header-functions) appends each header in call order. Each
call with the same name adds another entry, and the emitter preserves the name's spelling and
case. An ingestor can read those repeated values back in the same order.

Nervix checks the topic's metadata before marking the emitter ready, both when it starts and when
it resumes. The check uses the producer's `allow.auto.create.topics` setting: librdkafka defaults
it to `true` when the client omits it. A broker that allows implicit creation may create the
missing topic during that check. Nervix itself sends no topic-creation request. If the broker or
client does not allow implicit creation, provision the topic before starting the emitter. See
[Kafka publish outcomes](#kafka-publish-outcomes) for what the emitter reports while it waits for
the topic to become available.

Both this check and `PARTITION FROM BRANCH` look up Kafka topic metadata. When the node has too
little commands memory or all its connector workers are busy, the lookup waits for room with no
separate timeout. Once the worker starts the lookup, `socket.timeout.ms` bounds the Kafka call.
The default is 60 seconds and the maximum is 300 seconds.

`TIMESTAMP <expression>` sets the time each record carries as its Kafka `CreateTime`. The
expression's `DATETIME` counts nanoseconds and a Kafka record time counts whole milliseconds, so
Nervix writes the millisecond that contains the value: `2001-02-03T04:05:06.789999999Z` becomes
`2001-02-03T04:05:06.789Z`. A record keeps that time on every attempt, so a retry after a refused
or unanswered publish writes the time the first attempt wrote. librdkafka reads a zero timestamp as
the time it takes the record, and a Kafka record carries no time before the Unix epoch, so a record
whose millisecond is not after the epoch, any time before `1970-01-01T00:00:00.001Z`, is rejected
through the error arms before the producer takes it, as a `validation` error of the `publish`
operation whose message names its timestamp, and the emitter's other records are still sent. Without
`TIMESTAMP`, librdkafka gives each record the time the producer takes it. A topic whose
`message.timestamp.type` is `LogAppendTime` replaces either time with the time the broker appends
the record. A broker whose `log.message.timestamp.before.max.ms` or
`log.message.timestamp.after.max.ms` refuses a record's time answers `INVALID_TIMESTAMP`; under
`ACK` that answer rejects the record through the error arms. Under `NO ACK` the record counts
as delivered once the producer takes it, so it is lost, like any other record its broker refuses
after that.

`ACK` waits for every record's delivery report through the shared confirmation window. If a publish
attempt fails, the emitter first makes its producer give up every record it still holds: it purges
the records the producer queues or has in flight, and waits, for at most `ACK TIMEOUT`, for the
report librdkafka then gives each of them. The window settles every report received by then and
returns only unresolved members for retry, so a record the broker confirmed, even just before the
purge, is not sent again by that attempt's retry. The producer holds no copy of an unresolved
record by then, so it cannot deliver one beside the copy the retry sends. A record already on its
way to the broker when the purge ran stays ambiguous, like any unanswered report: the broker may
have accepted it, so a retry can duplicate it.

Kafka's `acks`, idempotence, batching, linger, and compression remain pass-through client
configuration. `ACK TIMEOUT` bounds the report wait and is also the producer's own delivery bound:
the emitter sets the producer's `delivery.timeout.ms` to its `ACK TIMEOUT`, rounded up to the
millisecond, replacing the client's own `delivery.timeout.ms`, the one name a Kafka client accepts
for that librdkafka property, so librdkafka stops retrying a record when the publish stops waiting
for it. librdkafka checks that bound only about once a second, though, and still sends a record
whose bound has passed until it does, which is why a failed attempt purges what the producer holds
instead of leaving the records to that check. An `ACK TIMEOUT` longer than the 2147483647
milliseconds librdkafka holds refuses the emitter when it starts. `NO ACK` is fire-and-forget after
local admission: Nervix acknowledges the emitter's `ATTACHED` ACK share when librdkafka accepts the
record into its producer queue and does not wait for a delivery report. A later broker error,
producer timeout, crash, or process exit can therefore lose an accepted record. In `ACK`, a full
local queue applies backpressure: Nervix waits for the oldest outstanding delivery report, settles
it, and tries to enqueue the same refused record again. The effective confirmation window is
limited by both `MAX` and the producer queue's record and byte capacities. If no outstanding report
remains, Nervix waits for the native delivery callback to release its queue place, bounded by
`ACK TIMEOUT`. An unanswered or failed delivery report still ends the attempt, once the producer
gave up the records it held and every answer given by then was settled, and only unresolved records
are retried. In `NO ACK`, a temporarily full
queue is an infrastructure condition paced by the declared retry policy. In either mode, a record
whose payload exceeds the entire `queue.buffering.max.kbytes` capacity is rejected through
the error arms, with its payload size and the capacity in bytes. This queue capacity counts
the payload alone; `message.max.bytes` separately bounds the encoded Kafka record.

librdkafka also sends a failed produce request again by itself, up to `retries`
times, until the record's `delivery.timeout.ms` passes: `ACK TIMEOUT` under `ACK`, and the client's
own value, 300 seconds by default, under `NO ACK`. These resends happen beneath the emitter's
`RETRY POLICY`, which under `ACK` retries only what is still unresolved once the producer gave up,
and under `NO ACK` never sees a record the producer already took. With librdkafka's defaults,
idempotence off and up to 1,000,000 requests in flight on each broker connection, a resend can land
after a batch sent later, so one key's records can arrive out of order under `NO ACK` and
`ACK PARALLEL`, and a resend after a lost broker answer can store a record twice.
`enable.idempotence=true` in the client's `CONFIG` keeps the order and lets the broker drop a
resent copy it already stored; librdkafka then requires `acks=all` and at most 5 requests in
flight, and a producer whose configuration disagrees fails to start.
`max.in.flight.requests.per.connection=1` keeps the order without idempotence, with one request at
a time on each broker connection. `ACK SEQUENTIAL` has one record in flight per instance, so no
resend reorders it. Which of these to use is the client's choice, and Nervix changes none of them.

An emitter instance has one producer at a time and keeps it. librdkafka schedules reconnections
using `reconnect.backoff.ms` and `reconnect.backoff.max.ms`. After a broker restart or a lost
connection, the emitter goes on with the same producer, and an idempotent one keeps the producer
id its broker gave it. While no broker answers, the emitter keeps its unresolved records under
`ACK` and tries its next call on its `RETRY POLICY`. Under `NO ACK`, records already accepted by
the producer wait there for up to `delivery.timeout.ms`.

librdkafka can end an idempotent producer for good, once it can no longer promise that the broker
stores each record once and in order. That is so when the broker answers a record out of sequence or
no longer knows the producer's id, as after it lost records it had confirmed, and when it does not
let the client write idempotently at all. Only a client whose `CONFIG` sets
`enable.idempotence=true`, or a key that implies it, has such a producer. An ended producer takes no
record any more, so the emitter destroys it and opens another one at its next attempt. It recovers
by itself once the broker does, without `STOP` and `START`. Until an attempt succeeds,
`DESCRIBE EMITTER` shows librdkafka's reason, as the transient error or, while the broker refuses
the client (`CLUSTER_AUTHORIZATION_FAILED`), as `misconfigured`. The emitter follows the
[shared retry rule for setup failures](#failed-writes). A record the emitter gives up meanwhile
names the broker's code, such as `OUT_OF_ORDER_SEQUENCE_NUMBER`, as `error.external_code`.

The broker gives the new producer an id of its own, so it takes the new producer's records whatever
it holds against the ended one, and it cannot tell that one of them is a record the ended producer
sent before. What idempotence promises therefore holds within one producer:

- Under `ACK`, the records the ended producer got no confirmation for stay unresolved, and the
  emitter sends them again through the new one, in order and before later records. A record that the
  broker had stored although its answer did not arrive is then stored twice, as after any attempt
  that ends without that answer, and its second copy can follow records stored after the first.
- Under `NO ACK`, the emitter keeps no copy of a record the producer took. The records the ended
  producer still queued, and any it had sent that the broker then refuses, are lost, as every record
  librdkafka gives up is. The emitter keeps the ended producer until the broker answered the ones it
  had sent, so destroying it cuts none off, and meanwhile reports how many it waits for. The first
  record through the new producer is published as under `ACK SEQUENTIAL`: the emitter keeps it until
  the broker answers, whatever `linger.ms` says, and hands over the rest only then. A broker that
  refuses every new producer therefore costs no record the emitter publishes meanwhile.

When the emitter stops, it flushes what the producer still queues, in both modes and
regardless of `linger.ms`: a `STOP`, an alteration or ownership move that replaces the emitter, and
the node's graceful shutdown each give that flush their deadline. Records still awaiting their
delivery report when the deadline passes are lost; `DESCRIBE EMITTER` reports how many as its
[transient error](metrics-and-observability.md#emitter-outcomes-and-lifecycle), counting records alone and never the errors or statistics waiting in librdkafka's
queue beside them, and a replacement that cannot flush fails and keeps the running emitter. Because
a record counts until its delivery report arrives, the producer always reports every record.
`delivery.report.only.error` is reserved for Nervix and refused in the client's `CONFIG` at CREATE.
The producer flushes on its own thread, so an emitter whose server does not answer holds up no
other emitter's last records, and no ingestor. Once the emitter is done with the producer, the node
destroys it in a blocking call behind its connector semaphore, never on the task that served the emitter. The
destruction purges what the producer still holds and waits up to half a
second for librdkafka to report it, so a record the flush could not send by its deadline is lost
then. A node that cannot reserve the job that will destroy the producer when the emitter starts
reports the emitter's transient error and starts the emitter again after its retry delay; see
[Kafka client retirement](./connector-contract.md#kafka-client-retirement).

#### Kafka publish outcomes

Kafka can refuse one record, report a problem with the emitter's setup, or report a failure that
can be retried. The [Kafka emitter capability reference](connector-capabilities.md#kafka-topic-emit)
lists the exact driver codes for each declared outcome.

| What happened | What Nervix does |
| --- | --- |
| Kafka rejected one record, for example with `MSG_SIZE_TOO_LARGE` or `INVALID_TIMESTAMP` | When the emitter receives that rejection, only that record follows its error arms. The broker's code name appears in `error.external_code`. Other records keep their own delivery outcomes. |
| The topic or partition is missing, the login is refused, or Kafka denies access | `DESCRIBE EMITTER` reports `misconfigured` and names a confirmed missing topic, also one deleted while the emitter writes to it. The emitter can send its waiting records after the operator provisions the topic or corrects the client or its permissions. Use [`ALTER KAFKA CLIENT`](plexus-overview.md#altering-client-settings) to change individual client settings. |
| Another driver failure occurred, for example the broker disconnected | The failure is transient. The host uses the emitter's `RETRY POLICY` for its next attempt at unresolved work. |

In `MODE ACK`, the emitter waits for Kafka's delivery report and can act on a broker rejection of
an individual record. In `MODE NO ACK`, a broker refusal after the producer has accepted and
Nervix has acknowledged the record can still lose that record. The topic check takes place before
publishing in either mode.


### Pulsar

<!-- connector-matrix:emit-pulsar-topic:start -->
```plexus,ignore
CREATE PULSAR TOPIC EMITTER <name>
  FROM <relay>
  TO <client> TOPIC 'orders'
    MODE <mode>
    ENCODE USING <codec>
    [KEY 'record-key']
    [PARTITION FROM BRANCH]
    [TIMESTAMP occurred_at]
    [DELIVER AFTER 5s]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | PULSAR client |
| Locator and validation rule | TOPIC 'orders' (pulsar_topic) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | `write_header`; `last_wins`, exact names: one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | KEY 'record-key'<br>PARTITION FROM BRANCH<br>TIMESTAMP occurred_at<br>DELIVER AFTER 5s |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Pulsar protocol ServerError: the name of the ServerError value the broker answered with; for example `NotAllowedError` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `AuthenticationError`: misconfigured<br>`AuthorizationError`: misconfigured<br>`TopicNotFound`: misconfigured<br>`NotAllowedError with text containing Exceed maximum message size`: record rejection<br>`NotAllowedError with text containing Exceeds max allowed delivery delay`: record rejection<br>`maxMessageSize exceeded`: record rejection |
| Buffers | `receive_frame` (not measured, owned by connection): the frame the broker is sending, held whole once its length is read: a message of up to max_message_size and 10 KiB of room for the frame's command and metadata: set by max_message_size plus 10240 bytes per frame; when exceeded, stops the instance using the client with a client error<br>`receipts` (holds no data in memory, owned by connector instance): receipts held under NO ACK: at most 100 receipts; when full, holds back what fills it<br>`send_queue` (not measured, owned by connection): messages the driver queues for its broker connection, shared by the producers on that connection: at most 100 messages per broker connection; when full, fails the publish for the host to retry<br>`unconfirmed_records` (holds no data in memory, owned by connector instance): records awaiting confirmation under ACK: set by ACK PARALLEL MAX; when full, holds back what fills it |
| Network waits | name resolution: unbounded<br>connection: driver default, 10 s per address<br>topic lookup, producer creation and receipts: driver default, the operation timeout: ACK TIMEOUT under ACK, 30 s under NO ACK |
| Driver limits | Messages above the broker's announced maximum are rejected.<br>A broker that announces a larger maximum message size than the client's max_message_size, 5 MiB when it announces none, is refused whenever a connection opens, and the instance using the client stops with a client error naming both sizes. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [PULSAR TOPIC capability and mirror reference](connector-capabilities.md#pulsar-topic-emit).
<!-- connector-matrix:emit-pulsar-topic:end -->

The emitter uses the same [Pulsar topic names](ingestors.md#pulsar-topic-names) as the ingestor:
short names use the client's namespace and fully qualified persistent or non-persistent names are
sent as written. The broker can create the output topic when the producer registers, if the
namespace allows automatic topic creation. If the broker answers `TopicNotFound`, `DESCRIBE
EMITTER` shows `misconfigured: topic 'persistent://public/orders/events' does not exist`. The
emitter keeps its records and tries to register again from `BACKOFF`, growing to the `MAX` of its
`RETRY POLICY` until the topic exists. `SUBSCRIPTION` and `TYPE` are ingestor options. A Pulsar
emitter's `INSTANCES` clause follows its input list. See [emitter instances](#emitter-instances).

`ACK` waits for each broker receipt, for up to `ACK TIMEOUT` after that record's hand-over. The
driver uses the same timeout, including values longer than thirty seconds. If a later enqueue
fails, receipts already given are settled before retry, so confirmed records are not sent again.
`NO ACK` acknowledges producer acceptance and does not expose later broker errors as per-record
outcomes; its throughput advantage may be smaller than Kafka's because Pulsar already pipelines
producer work. On stop, Nervix waits for the accepted messages' outstanding receipts until the
stop's deadline. A driver failure or receipts still unanswered then fail the finish and are
reported by the host. This final wait does not change the earlier `NO ACK` completion point.
Receipt bookkeeping is bounded to 100 accepted messages, matching the driver's outbound channel
capacity. At that bound, another hand-over waits for a receipt to free a place; the accepted
records keep their earlier completion point.

A record whose message is larger than the `maxMessageSize` the broker announced for the producer's
connection follows the error arms in either mode. The check counts the payload, metadata and
properties before the producer writes. Sending an oversized message would cause the broker to
close the connection and fail the messages already in flight. The `maxMessageSize exceeded`
outcome in the capability table describes this local refusal. `error.external_code` is null
because the broker never received the message.

The emitter's client keeps its own required `max_message_size`, the largest message its
connections take from a broker; see the [Pulsar client reference](ingestors.md#pulsar). A broker
that announces a larger `maxMessageSize` when a connection opens, as after a restart with a larger
limit, is refused as soon as it answers, and the emitter using the client stops at once, wherever
it is, waiting for a receipt included: it reports a client error naming both sizes, opens no
further connection and publishes nothing more. A record it was waiting on gets no outcome from the
refusal, which is the client's error, never a record's; to resume, bring the client's
`max_message_size` and the broker's limit into line, then restart the emitter.

In `ACK`, a broker's `NotAllowedError` rejects the record only when the reason begins with
`Exceed maximum message size` or `Exceeds max allowed delivery delay`. These reasons identify the
topic's own size limit and the maximum delivery delay, respectively. The error arms receive
`NotAllowedError` as `error.external_code`. Other `NotAllowedError` reasons are transient and
follow the retry policy. In `NO ACK`, the per-record outcome is decided when the producer accepts
the message. Later broker refusals reach the emitter's finish reporting as described above.

The emitter declares the `KEY`, `PARTITION FROM BRANCH`, `TIMESTAMP` and `DELIVER AFTER` envelope clauses
and no `PROPERTIES` block. The statement's `KEY` clause sets the partition key. Pulsar's separate
ordering key has no emitter clause.

`write_header` sets a Pulsar message property. The header model is `last_wins` with exact names.
If two writes compute the same name, the message carries only the last value for it. Names such
as `Trace` and `trace` remain distinct, and the broker message has no promised order for the
properties. `CREATE` and `ALTER` refuse repeated literal names.

`TIMESTAMP <expression>` sets the `event_time` each message carries. The expression's `DATETIME`
counts nanoseconds and a Pulsar message counts whole milliseconds, so Nervix writes the millisecond
that contains the value: `2001-02-03T04:05:06.789999999Z` becomes `2001-02-03T04:05:06.789Z`. Pulsar
reads a zero event time as none, and a message carries no time before the Unix epoch, so a record
whose millisecond is not after the epoch, any time before `1970-01-01T00:00:00.001Z`, is rejected
through the error arms before the producer takes it, as a `validation` error of the `publish`
operation whose message names its timestamp, and the emitter's other records are still sent. Without
`TIMESTAMP`, a message carries no event time and its `publish_time` is the only time it has.

`DELIVER AFTER <duration>` sets the `deliver_at_time` each message carries to the execution time of
its batch plus the duration, in the millisecond that contains it. The delay is measured from that
execution time and not from the send, so time a record spends waiting for its flush or for a retry
counts toward it, and a message sent after its delivery time is delivered at once. A batch payload
is one message, which takes its delivery time from the batch of its first record. The broker stores
a delayed message when it receives it, so `ACK` confirms the message then and neither `ACK` nor
`ACK TIMEOUT` waits for the delay. A delivery time past `2262-04-11T23:47:16.854775807Z`, the last
Nervix timestamp, is one only a paced domain's logical time reaches, and rejects its record as a
`TIMESTAMP` before the epoch does.

Each record keeps these times on every attempt, so a retry after a refused or unanswered publish
writes the times the first attempt wrote.

The broker holds a delayed message back, and what it holds depends on the broker and on who reads
the topic:

- Only a `SHARED` or `KEY_SHARED` subscription is held back, so the `TYPE` a `PULSAR TOPIC`
  ingestor declares decides whether it waits for a delayed message. A message reaches a `FAILOVER`
  or `EXCLUSIVE` subscription as soon as it is stored, and every subscription of a broker with
  `delayedDeliveryEnabled=false`.
- A broker may hand a message over up to `delayedDeliveryTickTimeMillis` before its delivery time,
  one second by default, unless `isDelayedDeliveryDeliverAtTimeStrict` is set, so a delay no longer
  than that tick may not hold a message back at all.
- A broker reads its own clock. On an unpaced domain the execution time is actual UTC, so the delay
  is off by however far the node's clock and the broker's differ. On a paced domain the execution
  time is the domain's logical time, so the delay holds only while logical time keeps to the
  broker's clock: a message whose logical delivery time has passed by the broker's clock is delivered
  at once, and one ahead of it waits for that time.
- A broker's `delayedDeliveryMaxDelayInMillis` or a topic's delayed delivery policy may bound the
  delay. For a message past that bound, the broker can answer `NotAllowedError` with the
  `Exceeds max allowed delivery delay` reason described above.

Pulsar emitters use the same client config surface as Pulsar ingestors:

- `'addr'`: broker address such as `'pulsar://127.0.0.1:6650'`
- optional `'namespace'`: the tenant and namespace, written `'tenant/namespace'`, that a short
  topic name is placed in, so `TOPIC 'orders'` writes `persistent://<namespace>/orders`; defaults
  to `public/default`. Fully qualified topic names are sent as written.
- optional `'auth_token'`: the token the client authenticates with; `DESCRIBE CLIENT` and
  `SHOW CREATE CLIENT` show it redacted
- optional `'tls_ca_file'`: PEM-encoded CA bundle a `pulsar+ssl://...` connection trusts beside the
  bundled public roots and the host's trust store
- optional `'tls_cert_file'` and `'tls_key_file'`: the PEM-encoded client certificate the client
  presents and its private key, written together
- optional `'tls_allow_insecure_connection'`: `true` accepts any certificate a broker presents;
  defaults to `false`
- optional `'tls_hostname_verification_enabled'`: `false` accepts a certificate from a trusted
  authority whatever address it names; defaults to `true`

The [Pulsar client reference](ingestors.md#pulsar-client) states what each credential authenticates
as and what each TLS key relaxes, and `CREATE PULSAR CLIENT` refuses the five TLS keys with a plaintext
`pulsar://...` address and a `namespace` that is not exactly a tenant and a namespace.

The Pulsar driver makes one attempt at a connection or an operation, and the host owns every retry
on the emitter's `RETRY POLICY`. `DESCRIBE EMITTER` shows `misconfigured:` for `AuthenticationError`
(a refused credential), `AuthorizationError` (a role without permission) and `TopicNotFound`. It
shows the refused credential or role with the broker's answer and names a missing topic. The first
failure in any of these cases waits `BACKOFF`, and subsequent attempts grow toward the policy's
`MAX` until the setup is repaired. Other connection or registration failures are transient and use
the normal backoff. See the [generated Pulsar outcomes](connector-capabilities.md#pulsar-topic-emit) for the
declared classifications.

An emitter instance opens one producer and keeps it. After a broker restart, a lost connection, or a
broker that closed the producer to unload or move its topic, the emitter registers the same producer
again before it sends the next record, so the broker sees the producer name it gave at the start, and
message sequences that go on from the last one. While a broker refuses the producer, such as on a
topic at its `maxProducers`, the emitter keeps its records in either mode, shows the refusal as its
transient error and tries again on its `RETRY POLICY`. A record on its way when the connection or the
producer ended has an unknown outcome: `ACK` sends it again, and `NO ACK` acknowledged it when the
producer took it.

A connection can also stall without ending, so that a record's receipt misses its `ACK TIMEOUT`,
or its operation timeout under `NO ACK`. The driver then stops using that connection and ends it
when the producer next registers, instead of asking it to close the producer and waiting there for
an answer that does not come. The broker lets go of a producer once it sees its connection end.
Until then it refuses the producer on a new connection, which the emitter shows as its transient
error and tries again on its `RETRY POLICY`.

### RabbitMQ

Choose `RABBITMQ QUEUE` to address a queue through the default exchange, or `RABBITMQ EXCHANGE`
to let a named exchange route each message by its record's computed key. Provision the queue,
exchange and bindings outside Nervix. Both entities share the client, publishing modes and envelope
below; the [queue ingestor](ingestors.md#rabbitmq) consumes a bound queue and has its own
consumer acknowledgement policy.

<!-- connector-matrix:emit-rabbitmq-queue:start -->
```plexus,ignore
CREATE RABBITMQ QUEUE EMITTER <name>
  FROM <relay>
  TO <client> QUEUE 'orders'
    MODE <mode>
    [ON LOST IN FLIGHT <action>]
    ENCODE USING <codec>
    [PERSISTENT]
    [MANDATORY]
    [TIMESTAMP occurred_at]
    [PROPERTIES { <key> = <expression>, ... }]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | RABBITMQ client |
| Locator and validation rule | QUEUE 'orders' (rabbitmq_queue) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | `write_header`; `sorted_by_name`, exact names: one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | PERSISTENT<br>MANDATORY<br>TIMESTAMP occurred_at |
| PROPERTIES keys and exact types | content_type: STRING<br>content_encoding: STRING<br>message_id: STRING<br>correlation_id: STRING<br>reply_to: STRING<br>expiration: STRING<br>priority: U8<br>type: STRING<br>app_id: STRING<br>user_id: STRING |
| External code (`error.external_code`) | AMQP reply code: a decimal number, the reply code of the broker's basic.return, or of the channel or connection close; for example `312` |
| ON LOST IN FLIGHT | Required in `MODE NO ACK`, refused elsewhere; the transfer unit is the messages of one write whose channel was lost or whose round-trip answer missed its deadline, including a partly written message; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | `311`: record rejection<br>`312`: record rejection<br>`403`: misconfigured<br>`404`: misconfigured<br>`text containing PRECONDITION_FAILED - message size`: record rejection |
| Buffers | `frame_buffers` (not measured, owned by connection): Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one frame, up to the negotiated frame_max; frame_max is the smaller of the URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at most 16 MiB where the URI leaves it out: set by one frame_max each way, at least 64 KiB; when full, holds back what fills it<br>`send_queue` (not measured, owned by connection): the frames of each publish Lapin queues for the connection, its whole payload: set by the publishes awaiting confirmation; when full, holds back what fills it<br>`unconfirmed_publishes` (not measured, owned by connection): publishes awaiting confirmation: set by ACK PARALLEL MAX, 1 under ACK SEQUENTIAL; when full, holds back what fills it<br>`returned_messages` (not measured, owned by operation): messages the broker returns unrouted under MANDATORY, until the write that published them reads them: set by the messages of one write; when full, holds back what fills it |
| Network waits | connection: name resolution, address attempts, TLS, the AMQP handshake, channel open, confirm select and the queue check: `connect_timeout_ms`; 30s when omitted<br>a publish: unbounded<br>a confirmation under ACK: `ACK TIMEOUT`<br>the round trip that ends a publish under NO ACK: `timeout_ms`; unbounded when omitted |
| Driver limits | A frame above the negotiated frame_max ends the connection. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |

See the [RABBITMQ QUEUE capability and mirror reference](connector-capabilities.md#rabbitmq-queue-emit).
<!-- connector-matrix:emit-rabbitmq-queue:end -->

<!-- connector-matrix:emit-rabbitmq-exchange:start -->
```plexus,ignore
CREATE RABBITMQ EXCHANGE EMITTER <name>
  FROM <relay>
  TO <client> EXCHANGE 'events'
  (ROUTING KEY input.category)
    MODE <mode>
    [ON LOST IN FLIGHT <action>]
    ENCODE USING <codec>
    [PERSISTENT]
    [MANDATORY]
    [TIMESTAMP occurred_at]
    [PROPERTIES { <key> = <expression>, ... }]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | RABBITMQ client |
| Locator and validation rule | EXCHANGE 'events' (rabbitmq_exchange) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `ROUTING KEY input.category` (expression); required |
| Headers | `write_header`; `sorted_by_name`, exact names: one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | PERSISTENT<br>MANDATORY<br>TIMESTAMP occurred_at |
| PROPERTIES keys and exact types | content_type: STRING<br>content_encoding: STRING<br>message_id: STRING<br>correlation_id: STRING<br>reply_to: STRING<br>expiration: STRING<br>priority: U8<br>type: STRING<br>app_id: STRING<br>user_id: STRING |
| External code (`error.external_code`) | AMQP reply code: a decimal number, the reply code of the broker's basic.return, or of the channel or connection close; for example `312` |
| ON LOST IN FLIGHT | Required in `MODE NO ACK`, refused elsewhere; the transfer unit is the messages of one write whose channel was lost or whose round-trip answer missed its deadline, including a partly written message; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | `311`: record rejection<br>`312`: record rejection<br>`403`: misconfigured<br>`404`: misconfigured<br>`text containing PRECONDITION_FAILED - message size`: record rejection |
| Buffers | `frame_buffers` (not measured, owned by connection): Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one frame, up to the negotiated frame_max; frame_max is the smaller of the URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at most 16 MiB where the URI leaves it out: set by one frame_max each way, at least 64 KiB; when full, holds back what fills it<br>`send_queue` (not measured, owned by connection): the frames of each publish Lapin queues for the connection, its whole payload: set by the publishes awaiting confirmation; when full, holds back what fills it<br>`unconfirmed_publishes` (not measured, owned by connection): publishes awaiting confirmation: set by ACK PARALLEL MAX, 1 under ACK SEQUENTIAL; when full, holds back what fills it<br>`returned_messages` (not measured, owned by operation): messages the broker returns unrouted under MANDATORY, until the write that published them reads them: set by the messages of one write; when full, holds back what fills it |
| Network waits | connection: name resolution, address attempts, TLS, the AMQP handshake, channel open, confirm select and the exchange check: `connect_timeout_ms`; 30s when omitted<br>a publish: unbounded<br>a confirmation under ACK: `ACK TIMEOUT`<br>the round trip that ends a publish under NO ACK: `timeout_ms`; unbounded when omitted |
| Driver limits | A frame above the negotiated frame_max ends the connection.<br>A routing key longer than the 255 bytes an AMQP short string carries is not sent; its record is rejected. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |

See the [RABBITMQ EXCHANGE capability and mirror reference](connector-capabilities.md#rabbitmq-exchange-emit).
<!-- connector-matrix:emit-rabbitmq-exchange:end -->

#### Destinations and routing

`RABBITMQ QUEUE` is the default-exchange shorthand: `QUEUE` names an existing queue, and the
emitter publishes each message to the broker's default exchange with the queue's name as its
routing key, which routes it to that queue. The same case-preserving queue-name type is used for
ingestion and emission: 1 to 255 UTF-8 bytes, including every byte of a multibyte character.
`SHOW CREATE EMITTER` retains the external name and the complete publishing and optional batching
policy.

`RABBITMQ EXCHANGE` publishes to an exchange the operator declared. `EXCHANGE` names it, 1 to 255
UTF-8 bytes kept as written, and `ROUTING KEY` computes the key the exchange routes each record by.
The expression reads what an [envelope expression](#envelope-clauses) reads and must compute an
exact, non-null, non-sensitive `STRING`, as `CREATE` and `ALTER` check with the message
`ROUTING KEY requires an exact, non-null, non-sensitive STRING value`; `leak_sensitive` admits a
sensitive key. Nervix evaluates it once for every batch it admits, together with the envelope,
after the route kept and finalized its rows. A record whose routing key fails or produces no value
is not sent: it follows the error arms as an `evaluation` error of the `publish` operation whose
message begins `ROUTING KEY`, such as `ROUTING KEY expression produced NULL`. A key longer than the
255 bytes an AMQP short string carries is not sent either: its record is rejected as a `refused`
error of the `publish` operation that names the key's length. The exchange's type decides where the
key leads: a direct exchange routes to the queues bound under exactly that key, a topic exchange to
the queues whose binding pattern matches it, and a fanout exchange to every bound queue, whatever
the key. Records whose keys differ never share a [batch payload](#batch-payloads), so a batch
message carries the one key its members share. `SHOW CREATE EMITTER` retains the exchange's name
and the routing key's expression.

#### Persistence, timestamp, properties and headers

Both RabbitMQ entities accept `PERSISTENT`, then `MANDATORY`, then `TIMESTAMP <expression>`
and `PROPERTIES { … }`, after `ENCODE USING` and before construction. `PERSISTENT` writes AMQP
`delivery_mode = 2`; without it the message is transient. Persistence requires an externally
provisioned durable queue and publisher confirms to establish broker acceptance. It does not
create a queue or make a transient queue durable, and it does not remove the duplicate window after
a lost confirmation.

`TIMESTAMP` computes a non-null `DATETIME`, encoded as a whole unsigned Unix second. A timestamp
before the Unix epoch or with a fractional second rejects its record without sending it, as a
`validation` error of the `publish` operation; Nervix never truncates or clamps it. The Unix epoch
itself is a valid timestamp, distinct from an omitted property. RabbitMQ preserves this
application-provided time rather than generating one.

| `PROPERTIES` key | Exact non-null type | AMQP property |
| --- | --- | --- |
| `content_type`, `content_encoding` | `STRING` | MIME type and encoding |
| `message_id`, `correlation_id` | `STRING` | Application message and correlation identifiers |
| `reply_to` | `STRING` | Reply address |
| `expiration` | `STRING` | Broker message TTL, written as decimal milliseconds |
| `priority` | `U8` | Message priority; the provisioned queue determines priority scheduling |
| `type`, `app_id` | `STRING` | Application message type and application identifier |
| `user_id` | `STRING` | Creating user, which the broker validates against the authenticated user |

Every string property must fit AMQP's 255-byte short string, including every UTF-8 byte; an
oversized property rejects only its record and names the property and its byte count without
printing its value. The registry checks exact types, nullability and sensitivity at `CREATE` and
`ALTER`. Property expressions follow the [envelope scope](#envelope-clauses), and every retry
carries the original evaluated properties and timestamp. `write_header` remains separate: writing
a header named `content_type` sets an AMQP table entry, not the basic `content_type` property.

Both emitters use `sorted_by_name` with exact names, the same model the queue ingestor reads.
RabbitMQ's header table carries one value per name and orders names by their bytes. For example,
`tenant` comes before `zone` even if `write_header` wrote `zone` first, and `Tenant` is a distinct
name. `CREATE` and `ALTER` refuse repeated literal names. If two writes compute the same name at
run time, the later value wins. Set every header or property the emitter should send explicitly.

```plexus,ignore
CREATE RABBITMQ QUEUE EMITTER notifications FROM events
  TO broker QUEUE 'notifications'
  MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 30s
  ENCODE USING event_codec
  PERSISTENT
  MANDATORY
  TIMESTAMP input.occurred_at
  PROPERTIES { content_type = 'application/json', message_id = input.id,
               priority = 5 }
  INHERIT ALL
  FLUSH IMMEDIATE;
```

`ALTER RABBITMQ QUEUE EMITTER notifications SET PERSISTENT` and `DROP PERSISTENT` change the flag;
`SET TIMESTAMP <expression>` and `DROP TIMESTAMP` change the timestamp; `SET PROPERTIES { … }`
replaces the whole property set and `DROP PROPERTIES` clears it. Each operation preserves the other
envelope fields. The same operations apply to an `EXCHANGE` emitter. `SHOW CREATE EMITTER` and
`DESCRIBE EMITTER` show the configured envelope.

#### Unroutable messages and publishing outcomes

Before publishing on a newly opened connection, the emitter checks that its configured queue or
exchange exists. It uses a passive declaration, an AMQP request that looks up an existing name.
Provision the destination and any bindings outside Nervix. The emitter checks the destination again
after reconnecting. See [verification of provisioned entities](connector-contract.md#verification-of-provisioned-entities).

The broker's reply tells Nervix what can be retried and what can be settled.

- **Misconfigured.** `403 ACCESS_REFUSED` means the broker refused the login, lookup or write.
  `404 NOT_FOUND` during verification means the destination is missing. A publish that finds its
  named exchange has disappeared also gets `404`. `DESCRIBE EMITTER` shows the refusal or
  `RABBITMQ QUEUE '<name>' does not exist` or `RABBITMQ EXCHANGE '<name>' does not exist` on its
  `misconfigured:` line. The emitter keeps the unresolved records unacknowledged and waits its
  `RETRY POLICY`'s growing delay from `BACKOFF` to `MAX`. `GIVE UP AFTER` still applies. When the emitter
  gives up after a broker reply, the error carries its decimal code, such as `403`, as
  `error.external_code`. See [emitter outcomes and lifecycle](metrics-and-observability.md#emitter-outcomes-and-lifecycle).
- **Transient.** The ordinary retry schedule applies to unresolved records. In `NO ACK`, a lost
  channel or a missed round-trip deadline first settles the messages already written according to
  the emitter's `ON LOST IN FLIGHT` action. A broker reply that does not identify a record remains
  part of the write's diagnostic.
- **Record rejection.** When the broker returns a message with `311 CONTENT_TOO_LARGE` or
  `312 NO_ROUTE`, or reports a size refusal the emitter can tie to a message, the emitter sends
  that message's records through its error arms. Other messages keep their own outcomes.

A message no binding routes, such as one whose key no binding of a direct exchange names or one for
a queue deleted under a `RABBITMQ QUEUE` emitter, is the broker's to drop unless the emitter writes
`MANDATORY`. Without it the broker drops the message and answers it as taken, so the emitter reports
its record delivered and the record is lost. With `MANDATORY`, on either entity, the broker returns
the message, and the emitter rejects its record through the error arms as a `refused` error of
the `publish` operation naming the broker's reply, such as `RABBITMQ returned the message unrouted
with reply code 312: NO_ROUTE`, in every mode, and keeps publishing the write's other records.
Under `ACK` the broker returns the message ahead of its confirmation, but the driver can attach
that return to another message's confirm. Nervix publishes up to `MAX` messages concurrently,
collects that window's answers, and attributes every return before refilling the window or
reporting a mandatory record delivered. Each message retains its original `ACK TIMEOUT`.
Under `NO ACK` the return precedes the answer to the round trip that ends the write. The emitter
also keeps the returns it already received if the channel or round-trip answer is lost. A return
identifies the message by exchange, routing key, complete AMQP properties and body. It rejects
the first matching mandatory message in publication order, within the current confirmation
window under `ACK` or the current write under `NO ACK`. Identical mandatory messages take returns
in that order.

If a confirmation window is interrupted by a timeout or channel loss, a mandatory record's
positive confirm alone may not establish delivery: another unresolved confirm can carry its
return. Such records stay unresolved for retry, which can duplicate a message the broker accepted.
Definitively attributed returns remain rejected, and positive nonmandatory answers remain delivered.
An unmatched return fails the write instead of guessing which record to reject.

Both entities publish the same way. `ACK` enables publisher confirms and waits for each message's
confirmation. A broker nack is an infrastructure failure and is retried with backpressure. In
`NO ACK`, the emitter makes one round trip after a write. The broker answers once it has taken the
messages written before that request. The answer acknowledges them in one step, however many
messages the write carries.

In `MODE NO ACK`, both entities require `ON LOST IN FLIGHT RESEND`, `ON LOST IN FLIGHT ASSUME
DELIVERED` or `ON LOST IN FLIGHT FAIL` after the retry policy. The action applies when the channel
or connection breaks before the broker's answer, or when the round trip reaches the client's
`timeout_ms`. It covers every unresolved message whose write started, including one cut partway
through. Messages whose write never started stay pending for retry, and attributed mandatory
returns stay rejected. The timeout report names `timeout_ms` and its bound. When the client omits
that key, the round trip waits as long as the connection lives.

`MODE ACK` uses the broker's confirmations as its completion rule and refuses the clause. When
altering from `ACK` to `NO ACK`, include `SET ON LOST IN FLIGHT <action>` in the same `ALTER` as
`SET MODE NO ACK`. Setting `MODE ACK` replaces the policy with one that takes its answers from
the broker. See [Lost in flight](#lost-in-flight) for each action's delivery outcome.

Publisher confirms establish the broker's acceptance, not that any consumer processed the
message. `MANDATORY` checks routing, and `PERSISTENT` requests persistence. Persistence across a
broker restart requires a persistent message and a durable destination. A retry after a lost
confirm or `ON LOST IN FLIGHT RESEND` can repeat a message the broker already accepted.

The broker's `max_message_size`, 16 MiB by default in RabbitMQ 4.x, applies to the message body
alone. A larger body prompts the broker to close the channel with `406 PRECONDITION_FAILED`. Nervix
looks for the exact text `PRECONDITION_FAILED - message size` at the start of the reply and reads
the size and limit, as in `PRECONDITION_FAILED - message size 2000 is larger than configured max size 1024`.
If that identifies an oversized message in the pending write, the emitter rejects its records in
either mode as `destination_limit` of operation `publish`, with `406` as `error.external_code`.
It can then keep publishing on a new channel of the same connection once the earlier messages
have known outcomes. Otherwise it leaves unanswered messages for retry. See
[Broker and message emitters](#broker-and-message-emitters).

#### Client connections and deadlines

See the shared [RabbitMQ client contract](ingestors.md#rabbitmq-client) and
[generated CONFIG key reference](connector-capabilities.md#rabbitmq-client) for address validation,
mounted certificate files and mTLS. Both emitter entities use those same keys.

The emitter resolves the host of the client's `addr` through the node's configured DNS resolver
when it opens and whenever it reopens after a failed publish, so a changed DNS answer takes effect
on the next connection, and tries the addresses it receives in order. A literal IPv4 address, or
an IPv6 address in brackets, is connected to as written. Resolution, the TCP connection, for
`amqps` the TLS handshake, the AMQP handshake, opening the channel, selecting publisher confirms
under `ACK` and checking the queue or the exchange share the client's `connect_timeout_ms`, 30 seconds when it is
left out; the broker certificate must name the host `addr` names. A connection that fails or runs
out of that deadline, including a name that does not resolve, leaves the emitter unavailable with
the failure as its transient error, unless the broker refused the login or the destination; it
confirms nothing, so its input stays unacknowledged, and it
reopens on its `RETRY POLICY` backoff. The emitter reads the client's `addr`, trusts its
`tls_ca_file` and presents its `tls_cert_file` and `tls_key_file` as a RabbitMQ ingestor does; see
[RabbitMQ](./ingestors.md#rabbitmq). A broker that refuses the TLS session leaves the emitter
unavailable with that refusal as its transient error. The client's `tls_ca_file`, `tls_cert_file`
and `tls_key_file` require an `amqps` address; combining them with `amqp` is refused before commit.

### Redis Pub/Sub

<!-- connector-matrix:emit-redis-pubsub:start -->
```plexus,ignore
CREATE REDIS PUBSUB EMITTER <name>
  FROM <relay>
  TO <client> CHANNEL 'orders'
    MODE <mode>
    ENCODE USING <codec>
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | REDIS client |
| Locator and validation rule | CHANNEL 'orders' (redis_channel) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: Redis Pub/Sub carries a channel and a payload, and for a pattern subscription the pattern that matched, but no headers. A subscription has no acknowledgement; PUBLISH answers with a subscriber count rather than a delivery receipt. An ingestor subscribes to a quoted channel or channel pattern and an emitter publishes to a quoted channel, each case-preserving. |
| Connector events | `published_without_subscribers` |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Redis error prefix: the upper-case word the server's error reply begins with; for example `ERR` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `NOAUTH`: misconfigured<br>`WRONGPASS`: misconfigured<br>`NOPERM`: misconfigured<br>`text containing called without any password configured for the default user`: misconfigured<br>`text containing client sent auth, but no password is set`: misconfigured<br>`text containing protocol error: invalid bulk length`: record rejection<br>`text containing string exceeds maximum allowed size`: record rejection |
| Buffers | `connection_pool` (not measured, owned by client pool): connections the command pool holds: set by POOL SIZE MAX; when full, holds back what fills it |
| Network waits | room in the command pool: unbounded<br>opening or testing a command connection after a pool place is granted: PING, name resolution, connection, TLS and Redis setup: `connect_timeout_ms`; 30s when omitted<br>the answer to the checkout's PING and to the PUBLISH: `timeout_ms`; 500ms when omitted |
| Driver limits | A payload above the server's proto-max-bulk-len is rejected, and Redis then closes the connection that sent it.<br>The pool tries again to open a connection that failed, after 400 ms and then twice as long each time, at most half of connect_timeout_ms, and stops at the first failure after connect_timeout_ms has passed since its first try. A publish whose checkout ends without a connection fails, and RETRY POLICY decides the next attempt. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |

See the [REDIS PUBSUB capability and mirror reference](connector-capabilities.md#redis-pubsub-emit).
<!-- connector-matrix:emit-redis-pubsub:end -->

`CHANNEL` uses the same rule as [Redis ingestion](ingestors.md#redis-pubsub): a nonempty literal
of at most 1,024 UTF-8 bytes, preserved exactly. A star in `CHANNEL 'Orders:EU/*'` is part of the
channel name. Pub/Sub has no transport headers or per-message envelope, so payload fields must
carry application attributes. `BATCH` is optional; the emitter learns no size limit from Redis,
which refuses a payload above its `proto-max-bulk-len` as
[Redis answers and outcomes](#redis-answers-and-outcomes) describes.

Redis Pub/Sub has no subscriber delivery acknowledgment. The awaited `PUBLISH` response confirms
server acceptance only.

A successful response naming zero receivers still delivers the record and increments the
declared `published_without_subscribers` event. `DESCRIBE EMITTER` shows that counter and its wall
rates under `destination:`; `/metrics` exports it as
`nervix_emitter_connector_events_total{event="published_without_subscribers",…}`. A response naming
one or more receivers leaves the counter unchanged. This observation changes no acknowledgement,
retry or subscriber-delivery guarantee. See [Connector-declared events](metrics-and-observability.md#connector-declared-events).

A `REDIS CLIENT` declares its connection-pool bounds; see
[Database Client Connection Pools](database-client-pools.md). Every publish checks a command
connection out of the client's pool and returns it once Redis answers. The pool first tests the
connection it hands over with a `PING`, so each publish takes two round trips; a connection that
fails the test is closed, and the checkout takes another one or opens a new one. Checking out,
that test and opening a new connection share the client's `connect_timeout_ms`, 30 seconds by
default. The deadline starts after the publish obtains a place in the pool. The pool tries again
by itself to open a connection that failed, after 400 ms and then
twice as long each time, at most half of `connect_timeout_ms`, and stops at the first failure
after `connect_timeout_ms` has passed since its first try. Those tries happen while a checkout
waits within the same deadline, so a short outage can end before the publish fails; a checkout
that ends without a connection fails the publish once, and the emitter's `RETRY POLICY` decides
when it tries again. Redis must answer each command on a command connection, the `PING` and the `PUBLISH`,
within `timeout_ms` in the client's `EMITTER` block, with a default of 500 ms. A client whose
publishes may wait on a busy or distant server sets it higher. A `PUBLISH` answered later fails the publish as transient,
reported as `Redis's answer to the PUBLISH did not finish within timeout_ms 500ms`, and is
retried, although Redis may already have delivered it, so its subscribers can receive it twice. A
`PING` answered later closes that connection, and the checkout takes another one or opens a new
one within its `connect_timeout_ms`. A Pub/Sub ingestor can share the same client. It uses the
connection settings in the shared `CONFIG`.

The client's `pool_idle_timeout_ms` and `pool_max_lifetime_ms`, 10 and 30 minutes by default,
retire a command connection that sat idle or grew old; see
[Connection lifetimes](database-client-pools.md#connection-lifetimes).
Each physical pooled command connection resolves the `addr` hostname through the node's
asynchronous DNS resolver when it opens. A replacement connection can use a changed DNS answer;
an established connection stays open until Redis or the network closes it or the pool retires it.
For `rediss://`, TLS still verifies the configured hostname. A command connection is secured as a
Pub/Sub subscription of the same client is: what it trusts, which client certificate it presents,
which algorithms it negotiates, what an unreadable part of the host's trust store leaves trusted, and
the refusal of an address with the driver's `#insecure` fragment are described once, in
[Redis Pub/Sub](ingestors.md#redis-pubsub) ingestion. While the pool cannot reach Redis for its
`POOL SIZE MIN` connections, or cannot secure one, `DESCRIBE EMITTER` shows the same reason
`DESCRIBE INGESTOR` does, such as a certificate that names another host; a publish that later waits
for such a connection shows the `connect_timeout_ms` its checkout ran out of.

#### Redis answers and outcomes

Redis refuses a command with an error reply: a prefix, such as `NOPERM`, then a text. The
`External outcomes` declared above say what a reply means. The prefix decides. Redis gives the
refusal of a payload that is too large, and a server without a password the refusal of one, no prefix
of their own, so a reply whose prefix is `ERR`, and no other, also has its text searched for the
declared fragments, in any letter case. A reply that matches neither way is transient.

| What the emitter met | Outcome | What the emitter does |
| --- | --- | --- |
| A reply with the prefix `NOAUTH`, `WRONGPASS` or `NOPERM` | Misconfigured | Keeps its records, shows the reply on its [`misconfigured:` line](metrics-and-observability.md#emitter-outcomes-and-lifecycle), such as `NoPerm: No permissions to access a channel`, and tries again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A reply with the prefix `ERR` to a password sent to a server that has none: `called without any password configured for the default user`, or `Client sent AUTH, but no password is set` before Redis 6 | Misconfigured | The same |
| A reply to a `PUBLISH` with the prefix `ERR` and `Protocol error: invalid bulk length` or `string exceeds maximum allowed size` in its text | Record rejection | Rejects the record through the error arms, as `destination_limit` of the `publish` operation with `ERR` as `error.external_code` and a message such as `ResponseError: Protocol error: invalid bulk length`, and publishes the write's other records. The refusal of a batch message rejects every member |
| Any other reply, such as `BUSY` while Redis runs a script; no answer within the client's `timeout_ms`; a connection that is lost or cannot be opened | Transient | Keeps its records and tries again on its `RETRY POLICY`'s backoff |

Redis sends the first of these two texts for a payload above its `proto-max-bulk-len`, 512 MiB unless
its configuration sets another, then closes the connection the payload arrived on. The pool opens
another for the next record.

A refused `PUBLISH` reaches the emitter at once. Redis can also refuse the connection a publish was to
use: its login, the `SELECT` it sends when `addr` names a database other than 0, or the `PING` that
tests it. The reply means what it means for a `PUBLISH`, over RESP2 and RESP3:

- While the pool opens its `POOL SIZE MIN` connections, a refusal keeps the emitter from opening,
  and the emitter tries again from `BACKOFF`, growing the delay up to `MAX` where it is a
  misconfiguration.
- Otherwise a checkout reports a misconfiguration once its `connect_timeout_ms` has passed without a
  connection, if that is what Redis last answered and the pool has no connection established. A
  connection becomes established only once Redis has answered its first `PING`, so the pool opens the
  next one after the pause it makes after any failed open. Any other refusal is transient, and the
  checkout reports the elapsed deadline.

The prefix of the reply is the `error.external_code` of the rows the emitter [gives up](#giving-up)
on, whichever of these Redis refused. `ERR` is the prefix of a server that has no password and is
sent one.

The user an emitter logs in as needs permission for `PING`, for `PUBLISH` to its channel, and for
`SELECT` when `addr` names a database other than 0.

### MQTT

The default client identity is `<domain>~<emitter>`. A `client_id` in the client configuration
replaces the whole identity, including its domain prefix. It is a template, and an emitter connects
as instance 0 of it, so a `client_id` that names `{{instance}}` for a multi-instance ingestor
renders the same identity for the emitter as for that ingestor's first instance. Choose an explicit
identity unique to this connection on the broker, including across domains and ingestors.

The emitter authenticates with the client's `username` and `password` where it declares them.
[MQTT broker refusals](#mqtt-broker-refusals) below says what a refused login and every other
refusal of the broker do. The [MQTT client keys](ingestors.md#mqtt) describe every key a client
declares.

Every `CONNECT` asks the broker for the client's `keep_alive_ms`, 60 seconds when omitted, unless
the broker supplies a Server Keep Alive in `CONNACK`; a broker-supplied zero disables it. The
connection pings its broker after one interval without traffic and ends when the following interval
passes without an answer. QoS 0 uses a clean session. QoS 1 and 2 request a persistent session with
the maximum Session Expiry Interval (`0xFFFFFFFF`); the broker's accepted expiry and retention
limits still apply. Plexus exposes no session-expiry setting, and `SESSION` is not an emitter
option: an emitter without acknowledgement needs no session, and an acknowledged one always keeps
it.

Every statement writes its quality of service as `QOS 0`, `QOS 1` or `QOS 2` before `MODE`. Neither
has a default. The legal pairings and their completion points are:

| QoS | Mode families | Record completes when | Session requested |
| --- | --- | --- | --- |
| `0` | `NO ACK` | The client accepts the publish | Clean |
| `1` | `ACK SEQUENTIAL`, `ACK PARALLEL` | The broker answers `PUBACK` | Persistent |
| `2` | `ACK SEQUENTIAL`, `ACK PARALLEL` | The broker answers `PUBCOMP` | Persistent |

Use the complete mode bodies from the declaration below: every mode has a retry policy, and
acknowledged modes also require `ACK TIMEOUT`.
`SESSION` is written only on an ingestor; the emitter derives it from QoS. The ingest-side
combination of `NO ACK` with QoS 1 or 2 is not an emitter pairing.

<!-- connector-matrix:emit-mqtt-topic:start -->
```plexus,ignore
CREATE MQTT TOPIC EMITTER <name>
  FROM <relay>
  TO <client> TOPIC 'devices/Orders'
  (QOS 0 | QOS 1 | QOS 2)
    MODE <mode>
    ENCODE USING <codec>
    [RETAIN]
    [PROPERTIES { <key> = <expression>, ... }]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | MQTT client |
| Locator and validation rule | TOPIC 'devices/Orders' (mqtt_topic) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s (requires QOS 0)<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s (requires QOS 1 or 2) |
| Options in statement order | `QOS 0` (keyword choice); `QOS 1` (keyword choice); `QOS 2` (keyword choice); required |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | single: publish through one client identifier |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | RETAIN |
| PROPERTIES keys and exact types | content_type: STRING<br>message_expiry: U32<br>response_topic: STRING<br>correlation_data: BYTES |
| External code (`error.external_code`) | MQTT 5 reason code: a decimal number, the reason code byte of the broker's PUBACK, PUBREC or PUBCOMP; for example `135` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `CONNACK ProtocolError`: misconfigured<br>`CONNACK UnsupportedProtocolVersion`: misconfigured<br>`CONNACK ClientIdentifierNotValid`: misconfigured<br>`CONNACK BadUserNamePassword`: misconfigured<br>`CONNACK NotAuthorized`: misconfigured<br>`CONNACK ServerUnavailable`: transient<br>`CONNACK ServerBusy`: transient<br>`CONNACK Banned`: misconfigured<br>`CONNACK BadAuthenticationMethod`: misconfigured<br>`CONNACK QuotaExceeded`: transient<br>`CONNACK ConnectionRateExceeded`: transient<br>`135`: misconfigured<br>`144`: record rejection<br>`151`: transient<br>`153`: record rejection<br>`SessionReset`: transient<br>`RequestChannelFull`: transient |
| Buffers | `publish_queue` (not measured, owned by connection): publishes queued for the driver: set by 1 under NO ACK and ACK SEQUENTIAL, ACK PARALLEL MAX under ACK PARALLEL; when full, fails the publish for the host to retry<br>`unanswered_publishes` (not measured, owned by connection): QOS 1 and 2 publishes the driver keeps, whole, until the broker answers them, also after ACK TIMEOUT ended the emitter's wait: driver default, the broker's Receive Maximum, at most 65,535 publishes; when full, holds back what fills it<br>`receive_packet` (not measured, owned by connection): each packet the broker sends the emitter, decoded whole: an acknowledgement, ping or disconnect, within the Maximum Packet Size its CONNECT advertises: at most 10240 bytes; when full, its peer, told this capacity, discards what does not fit instead of sending it |
| Network waits | connection: name resolution, TCP, TLS and CONNECT: driver default, 5 s<br>answers to QOS 1 and 2 publishes: `ACK TIMEOUT`<br>writes to the connection: unbounded<br>a silent connection: client key `keep_alive_ms`; two intervals of it, pinging after the first, or of the broker's Server Keep Alive; 60 s when omitted |
| Driver limits | Packets above the broker's maximum packet size are rejected.<br>QOS 0 connects a clean session; QOS 1 and 2 connect a persistent one with the maximum Session Expiry Interval, and SESSION is not an emitter option: a publisher without acknowledgement needs no session, and an acknowledged one always keeps it.<br>At QOS 1 and 2 the client sends again by itself, after each reconnect whose CONNACK resumes its session, every publish the broker has not acknowledged, and at QOS 2 the PUBREL of every publish the broker answered with PUBREC. A CONNACK that resumes no session makes it fail them instead, for RETRY POLICY to retry their records. At QOS 0 it sends nothing again.<br>The client keeps a QOS 1 or 2 publish until the broker answers it, also after ACK TIMEOUT has ended the emitter's wait, so the broker can receive that record twice: the kept publish, answered late or sent again, and the new publish RETRY POLICY sends. At QOS 1 the broker also delivers again a publish it acknowledged when the connection lost that PUBACK; at QOS 2 the broker delivers a publish sent again under its packet identifier once.<br>A new client is refused while the broker keeps a session under its identity, since it holds no state to resume it with. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [MQTT TOPIC capability and mirror reference](connector-capabilities.md#mqtt-topic-emit).
<!-- connector-matrix:emit-mqtt-topic:end -->

#### MQTT broker refusals

A broker answers every `CONNECT` with a `CONNACK`, a QoS 1 publish with a `PUBACK`, and a QoS 2
publish with a `PUBREC` and then a `PUBCOMP`. Each can refuse with an MQTT 5 reason code. The
emitter classifies the answers it declares, which also supply the **External outcomes** row above
and in the [MQTT TOPIC emit table](connector-capabilities.md#mqtt-topic-emit). That row writes a
publish answer as its reason code alone, so the table below gives each code with the name
`DESCRIBE EMITTER` shows. Any other refusal, and every failure without an answer from the broker,
is transient. The broker answers no QoS 0 publish, so only the rows of the connection and of the
client's request queue apply at `QOS 0`.

| What the emitter met | Outcome | What the emitter does |
| --- | --- | --- |
| A `CONNACK` that refuses the client's setup: `ProtocolError` (130), `UnsupportedProtocolVersion` (132), `ClientIdentifierNotValid` (133), `BadUserNamePassword` (134), `NotAuthorized` (135), `Banned` (138) or `BadAuthenticationMethod` (140) | Misconfigured | Keeps its records, shows the refusal on its [`misconfigured:` line](metrics-and-observability.md#emitter-outcomes-and-lifecycle), such as ``Connection refused, return code: `BadUserNamePassword` ``, and connects again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A `PUBACK` or `PUBREC` with `NotAuthorized` (135) | Misconfigured | Keeps the record pending, shows the answer on its `misconfigured:` line, such as `MQTT publish failed: v5 puback returned non-success reason: NotAuthorized`, and publishes it again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A `PUBACK` or `PUBREC` with `TopicNameInvalid` (144) or `PayloadFormatInvalid` (153) | Record rejection | Rejects that record through the error arms, as a `refused` error of the `publish` operation with the code as `error.external_code`, such as `144`, and keeps publishing the write's other records |
| A `CONNACK` that refuses for now: `ServerUnavailable` (136), `ServerBusy` (137), `QuotaExceeded` (151) or `ConnectionRateExceeded` (159) | Transient | Keeps its records, shows the refusal on its `transient error:` line and connects again on its `RETRY POLICY`'s backoff |
| A `PUBACK` or `PUBREC` with `QuotaExceeded` (151), or a publish the client fails because the broker resumed no session after a reconnect (`SessionReset`) | Transient | Keeps the record pending and publishes it again on its `RETRY POLICY`'s backoff |
| A record the client does not take because its request queue is full (`RequestChannelFull`), at any QoS | Transient | The same |
| Any other refusal, such as a `PUBACK` with `UnspecifiedError` (128) or a `PUBCOMP` with `PacketIdentifierNotFound` (146); an answer that misses `ACK TIMEOUT`; a connection that cannot be opened or is lost | Transient | The same |

When a configured `GIVE UP AFTER` ends the retry of a pending record, its error carries the reason
code of the broker's last answer as `error.external_code`, such as `135`, and none when that last
attempt ended without one.

#### MQTT topics, properties and user properties

`TOPIC` names one literal topic, published to exactly as written, letter case included. It follows
the [ingestion topic filter rule](ingestors.md#external-names) without the `+` and `#` wildcards,
so `TOPIC 'devices/+'` is refused when the emitter is created. The client's `addr` names the broker
by its scheme, host and port alone, as [MQTT ingestion](ingestors.md#mqtt) describes.

Write `RETAIN` after `ENCODE USING <codec>` to ask the broker to retain each publication for later
subscribers. Optional `PROPERTIES { <key> = <expression>, ... }` follows `RETAIN`, or the codec
when the flag is omitted. Write each key without quotes in lower case (exact declared spelling);
each key may occur once, and every value must have its exact, required,
non-sensitive type (use explicit sensitive-value leakage where intended):

| Property | Exact type | Meaning |
| --- | --- | --- |
| `content_type` | `STRING` | The content type of the encoded payload. |
| `message_expiry` | `U32` | Message lifetime in seconds, including zero; this is not a duration literal. |
| `response_topic` | `STRING` | A nonempty MQTT publication topic, without subscription wildcards or NUL. |
| `correlation_data` | `BYTES` | Opaque correlation bytes, including an empty value. |

`INVOKE write_header(name, value)` writes MQTT 5 user properties. Both arguments are strings; names
compare exactly, repeated names remain repeated and writes keep their order. MQTT string and binary
property fields are limited to 65,535 bytes, and strings contain no NUL. A record that violates a
field limit follows the error arms as `validation` before it reaches the client, and a record
whose packet is larger than the broker or the protocol takes as `destination_limit`. Packet
admission counts every property and both variable-length prefixes, in addition to the topic, payload
and packet identifier. A rejected record does not prevent its valid neighbours from being sent.

Nervix evaluates this envelope once with its payload. Every retry carries identical flags,
properties and user properties, including the original expiry interval. A broker may reduce
that interval while storing or forwarding the message. Retention is broker state; it does not
change the completion point of the emitter's QoS or make Nervix's in-memory attempts durable.

CREATE refuses an unsupported QoS number with its value and accepted levels, such as
`MQTT QOS must be 0, 1 or 2, found 3`, underlining the supplied number. Completion after `MODE`
offers only the modes the written quality of service pairs with, and a statement that writes
another is refused with the mode underlined and what it writes named, such as
`MQTT TOPIC emitters name MODE NO ACK only with QOS 0; the statement writes QOS 1`.

#### MQTT alterations and delivery recovery

`ALTER` holds every result to the same pairing, once every operation of the statement has applied.
`SET MODE` changes the mode within a quality of service, so `SET MODE ACK PARALLEL MAX 8 ...` is
accepted at `QOS 1` and `SET MODE NO ACK ...` is refused there. `SET QOS` changes the quality of
service: alone between `QOS 1` and `QOS 2`, and beside the mode it pairs with across `QOS 0`, such
as `SET QOS 2, SET MODE ACK SEQUENTIAL ...` on a `NO ACK` emitter, because no mode pairs with both.
`SET TO` moves them together through the complete destination body.

QoS 0 acknowledges client acceptance. When the emitter stops, it waits within the stop or shutdown
deadline for its client to send the publishes it still holds, which a client cut off from its
broker holds until it connects again; publishes still unsent at that deadline fail the stop and are
counted in the emitter's [transient error](metrics-and-observability.md#emitter-outcomes-and-lifecycle). Sending a QoS 0 publish to the connection does not
confirm that the broker received it.

QoS 1 waits for `PUBACK`; QoS 2 waits for the complete exactly-once handshake, which `PUBCOMP`
ends, so a record stays unacknowledged after the broker's `PUBREC` even though the broker already
holds it. Their persistent session and stable client identity let the same client resume in-flight
publishes across network reconnects while the broker retains the session: after each reconnect
whose `CONNACK` resumes the session, the client sends again by itself every publish the broker has
not acknowledged, and at QoS 2 the `PUBREL` of every publish the broker answered with `PUBREC`. A
`CONNACK` that resumes no session makes the client fail those publishes instead, and the emitter
retries their records on its retry policy. At QoS 1 the broker delivers again a publish it had
acknowledged when the lost connection carried that `PUBACK` away; at QoS 2 it recognizes a publish
sent again under its packet identifier and delivers it once. QoS 0 sends nothing again. Nervix keeps
local delivery attempts and acknowledgements in memory, so this is not a durable checkpoint of
emitter state.

A new client cannot take over such a session. The client that a node or emitter restart or an
ownership move creates holds no session state, and it refuses a broker's `CONNACK` with
`session_present` set, so a QoS 1 or 2 emitter reconnects on its retry policy and publishes nothing
while the broker keeps a session under its identity. `DESCRIBE EMITTER` shows the refusal as its
transient error, and an attached emitter holds its input for that time. The emitter recovers once
the broker discards that session, or under a new `client_id`.
Reconnect pacing follows the declared retry policy. When an answer misses its `ACK TIMEOUT`, or
the broker or client fails it for a reason that
is not the record's own, the emitter keeps every answer the broker already gave and retries only the
records without one; `DESCRIBE EMITTER` shows why, such as
`the broker did not answer within ACK TIMEOUT 10s`. A record the emitter stopped waiting for stays
with the client until the broker answers it, and the client sends it again after a reconnect that
resumes the session. The emitter's own retry sends the record as a new publish beside it, so the
broker can receive it twice. A definitive record rejection, such as an
invalid topic or payload-format rejection, follows the error arms. So does a record whose
`PUBLISH` packet would exceed the Maximum Packet Size the broker declared when the client connected,
or the largest packet MQTT can express: the emitter rejects it before handing it to the client,
which would otherwise lose its connection on a packet the broker refuses to receive. The client
resolves the host of its `addr` through the node's asynchronous DNS resolver every time it connects,
first and after every lost connection, and dials the answers in order within its five-second connect
timeout. For `mqtts`, TLS verifies the configured host name. While the name does not resolve, the
client reconnects on the declared retry policy, `DESCRIBE EMITTER` shows the lookup failure, and a
QoS 1 or 2 record stays unacknowledged until the broker acknowledges it.

### NATS

NATS has two emitter entities, one for each way a NATS server takes messages. Both publish through
a `NATS CLIENT` with the same optional token, user NKey or mounted credentials-file authentication
as ingestors, and the [NATS client authentication rules](ingestors.md#nats) define mutual
exclusion, confidential inspection and TLS configuration for both directions. `NATS SUBJECT`
publishes through Core NATS in `MODE NO ACK`: the server answers nothing and hands each message
only to the subscriptions it has when the message arrives, so a write completes once the client
has flushed it to its socket. `NATS STREAM` publishes to a subject a JetStream stream captures, in
`MODE ACK`: the stream answers each message with a `PubAck` once it stored it, and keeps it for as
long as its operator's retention policy and limits allow. A stream also stores what a
`NATS SUBJECT` emitter publishes to one of its subjects, although that emitter waits for no
answer, and a subscription receives what a `NATS STREAM` emitter publishes to its subject, so
either [NATS ingestor](ingestors.md#nats) reads what either emitter publishes to a subject it
reads.

Both emitters use the client's required [`max_message_size` receive limit](ingestors.md#nats).
It covers handshake frames, server notices and JetStream replies. A server that announces a
`max_payload` larger than that limit is refused when a connection opens or reopens, before the
client logs in, or when it announces the larger size on an open connection. If a server sends an
incoming frame above that limit, the client closes its connection. Either way the emitter stops at
once with a client error that reports the two sizes, opens no further connection and publishes
nothing more. A server announcing exactly the client's limit is accepted. The JetStream stream's
separate rules still govern a publish the broker refuses as a record.

Both emitters use `ordered_repeats` with exact names. If `write_header` writes `Trace=one`,
`Route=blue`, then `Trace=two`, those three headers travel in that order. A name such as `trace`
is distinct from `Trace`. The stream emitter also writes its JetStream headers as described below.

<!-- connector-matrix:emit-nats-subject:start -->
```plexus,ignore
CREATE NATS SUBJECT EMITTER <name>
  FROM <relay>
  TO <client> SUBJECT 'orders.Created'
    MODE <mode>
    ON LOST IN FLIGHT <action>
    ENCODE USING <codec>
    [REPLY TO reply_queue]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | NATS client |
| Locator and validation rule | SUBJECT 'orders.Created' (nats_publish_subject) |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |
| Options in statement order | No entity-specific options. |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | REPLY TO reply_queue |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Not offered: Core NATS answers no publish with a code: the server's notice that it refused a publish carries text only, and a record the client refuses itself carries no code. |
| ON LOST IN FLIGHT | Required in `MODE NO ACK`, refused elsewhere; the transfer unit is the records one Core NATS write handed to its client before its connection changed or its timeout_ms expired, with no completed flush; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Publish to`: misconfigured<br>`max_payload exceeded`: record rejection |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`command_queue` (not measured, owned by connection): commands queued for the connection: driver default, 2048 commands; when full, holds back what fills it |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>a core publish and its flush to the client's socket, not a server round trip: `timeout_ms`; unbounded when omitted |
| Driver limits | Messages above the server's max_payload are rejected.<br>A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |

See the [NATS SUBJECT capability and mirror reference](connector-capabilities.md#nats-subject-emit).
<!-- connector-matrix:emit-nats-subject:end -->

`SUBJECT` names one literal subject, published to exactly as written, letter case included. It
follows the [ingestion subject rule](ingestors.md#external-names) without the `*` and `>`
wildcards, so `SUBJECT 'orders.*'` is refused when the emitter is created. A message carries its
subject, the written headers and the payload. Optional `REPLY TO <expression>` evaluates a
`STRING` once for each outgoing record and sets its reply subject. It follows the publication
subject rule. A literal is validated when the emitter is created or altered; an invalid computed
name is rejected per record before any bytes are published.
A retry retains that evaluated reply subject. `BATCH` is optional. Each NATS server announces its
own `max_payload` limit. The client rejects a message above that limit before writing it, with
error class `destination_limit`. The other messages can still be written. The rejection carries
no `error.external_code` because the client rejects it before the server answers. See
[Broker and message emitters](#broker-and-message-emitters) for how the limit applies to batches.

`NO ACK` publishes through Core NATS. Every `NATS SUBJECT EMITTER` writes `ON LOST IN FLIGHT`
after its retry policy, choosing `RESEND`, `ASSUME DELIVERED` or `FAIL`. A write delivers its
records only after the client's queued bytes have drained and their connection has flushed. The
flush is local: the server answers
nothing, so a delivered record can still be lost if its connection fails before the server reads
it, or if the server refuses it. A server that refuses the client's login, or the subject to a user
who may not publish to it, makes the emitter misconfigured: `DESCRIBE EMITTER` shows
`misconfigured: NATS answered: Authorization Violation` or `misconfigured: NATS answered:
Permissions Violation for Publish to "<subject>"`, the records wait, and the emitter tries again
from `BACKOFF`, increasing the delay to its `RETRY POLICY`'s `MAX`. The server sends a refused
publish's notice only after it read the publish, so the records of a write flushed before the
notice arrived count as delivered, and the next write is the first the emitter holds. If the connection is replaced before a write's flush
completes, the records that write handed to the client have an unknown outcome. A replacement
connection's flush cannot certify bytes discarded with the failed connection. Nervix applies the
emitter's `ON LOST IN FLIGHT` action to precisely those records: `RESEND` writes them again and
may duplicate records the server received; `ASSUME DELIVERED` counts them as delivered without
writing them again and may lose records the server did not receive; `FAIL` gives each an
`unavailable` publish error whose outcome is unknown, which the emitter's error arms handle.
Records the write had not handed to the client remain unresolved and follow the normal retry
policy. Records queued while the client is already disconnected can complete on its next
connection; another replacement makes that write uncertain too.

The client's optional `timeout_ms` bounds each write, the hand-over and the flush included. A write
that runs out of it, because the client cannot write to a server that went down or stopped reading,
fails as the emitter's transient status, which names `timeout_ms` and its bound. The records it
handed to the client are lost in flight and follow the declared action. The client may still send
records from that attempt, while a failed connection may have discarded others. A write first
drains what an earlier attempt left with the client, within its own `timeout_ms`, before handing
over more records. If that pending flush used a replacement connection, the write reports the
uncertainty of the earlier attempt before it handles its own records. Without
`timeout_ms` a write waits for its flush however long that takes.

The client connects again on its own after it loses its server, on the emitter's `RETRY POLICY`: it
waits `BACKOFF` before its first attempt and doubles the wait for each further attempt up to `MAX`.
When the emitter stops, its finish flushes what the client still holds by the finish deadline; see
[Finishing an emitter](./connector-contract.md#finishing-an-emitter).

<!-- connector-matrix:emit-nats-stream:start -->
```plexus,ignore
CREATE NATS STREAM EMITTER <name>
  FROM <relay>
  TO <client> STREAM 'orders'
  (SUBJECT 'orders.created')
    MODE <mode>
    ENCODE USING <codec>
    [MESSAGE ID id]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | NATS client |
| Locator and validation rule | STREAM 'orders' (nats_stream) |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `SUBJECT 'orders.created'` (string literal checked by nats_publish_subject); required |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | MESSAGE ID id |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; its MESSAGE ID envelope and written headers travel with the payload. |
| External code (`error.external_code`) | JetStream API error code: a decimal number, the err_code of the server's JetStream error; for example `10060` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Publish to`: misconfigured<br>`text containing Permissions Violation for Subscription to`: misconfigured<br>`10059`: misconfigured<br>`no responders`: misconfigured<br>`10060`: misconfigured<br>`10054`: record rejection<br>`max_payload exceeded`: record rejection |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`command_queue` (not measured, owned by connection): commands queued for the connection: driver default, 2048 commands; when full, holds back what fills it<br>`unsettled_answers` (holds no data in memory, owned by connection): PubAck answers awaiting settlement: set by ACK PARALLEL MAX, 1 under ACK SEQUENTIAL; when full, holds back what fills it |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>the stream lookup: `ACK TIMEOUT`<br>a JetStream acknowledgement: `ACK TIMEOUT` |
| Driver limits | Messages above the server's max_payload are rejected.<br>A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [NATS STREAM capability and mirror reference](connector-capabilities.md#nats-stream-emit).
<!-- connector-matrix:emit-nats-stream:end -->

`STREAM` names a stream an operator provisioned. The emitter connects and looks it up within
`ACK TIMEOUT` before publishing. If JetStream says the stream is missing (code `10059`),
`DESCRIBE EMITTER` shows `misconfigured: NATS stream '<stream>' does not exist` with its reconnect
backoff. A denied lookup shows `misconfigured: access to NATS stream '<stream>' was refused` with
the server's notice. A refused login shows `misconfigured: NATS answered: Authorization
Violation`. The records wait while the host retries these setup failures from `BACKOFF`, increasing
the delay to its `RETRY POLICY`'s `MAX`. When the server gives no answer to the lookup, the emitter
stays unready and retries on its normal transient schedule. Nervix only reads the stream
configuration during this check.

`ACK TIMEOUT` ends this stream lookup and each wait for a `PubAck`. The client's `timeout_ms` would
limit nothing here, so `CREATE` and `ALTER` refuse to bind this emitter to a client that sets it;
see [NATS time limits](ingestors.md#nats-time-limits).

Once open, its client reconnects after it loses its server as a `NATS SUBJECT` emitter's client
does. A stopping emitter has nothing to finish because each publish ends with each record
answered or retained for retry. `SUBJECT` names one literal publication subject, under the rule of
a `NATS SUBJECT` emitter's subject. JetStream checks that subject when it receives each message.
The message carries `Nats-Expected-Stream` with the stream's name so JetStream stores it only in
that stream. All messages share the same stream and subject. If no stream captures the subject,
or a different stream captures it (JetStream code `10060`), the emitter is misconfigured and
holds every message. A publish denied by the server also makes the emitter misconfigured.
`DESCRIBE EMITTER` shows the server's answer. The emitter looks up its stream again on the
`RETRY POLICY`, starting at `BACKOFF` and increasing the delay to `MAX`. It delivers the waiting
records once an operator repairs the setup.
`GIVE UP AFTER` still ends the records it holds, with JetStream's code as `error.external_code`
where the answer carried one. A message larger than the stream's maximum message size (JetStream
error code 10054) or the server's `max_payload` is rejected alone through the error arms, with class
`destination_limit`.

`MESSAGE ID <expr>` writes `Nats-Msg-Id`. JetStream drops a message whose ID the stream already
stored within its duplicate window, an interval the stream's operator configures. The host
evaluates the ID once for the record, so a retry after a lost `PubAck` sends the same ID, and the
`PubAck` JetStream returns for the dropped copy delivers the record. A message carries the written
headers in their order, then the `Nats-Msg-Id` of `MESSAGE ID` where the emitter declares it, and
last `Nats-Expected-Stream`. A written header spelled exactly `Nats-Expected-Stream` gives way to
the emitter's own, and under `MESSAGE ID` so does one spelled exactly `Nats-Msg-Id`; without
`MESSAGE ID`, a written `Nats-Msg-Id` travels as written and JetStream deduplicates by it.

`ACK` hands records to the client one after another, with at most `MAX <n>` of them awaiting
their `PubAck` at once, or one under `ACK SEQUENTIAL`, each until `ACK TIMEOUT` after its
hand-over. A publish that fails, because a `PubAck` failed or did not arrive in time, or because the
client did not take a record within `ACK TIMEOUT` while its connection stopped draining, first
settles every `PubAck` JetStream already returned: a confirmed record is delivered and never sent
again. The retry sends the records whose `PubAck` never arrived, which JetStream may already hold,
so delivery is at least once; with `MESSAGE ID`, the stream drops such a copy within its duplicate
window. A `PubAck` that fails because the stream's limits refuse new messages is such a failure,
not a record rejection, so the emitter retries the record on its policy.

### ZeroMQ

<!-- connector-matrix:emit-zeromq-push:start -->
```plexus,ignore
CREATE ZEROMQ PUSH EMITTER <name>
  FROM <relay>
  TO <client>
    MODE <mode>
    ENCODE USING <codec>
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | ZEROMQ client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: The PULL listener receives payload frames and the PUSH socket sends them; neither has a broker acknowledgement or header map. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: The PUSH socket sends one payload frame. Multipart envelopes and additional per-record envelope clauses are not offered. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Not offered: A PUSH socket hands frames to its peer without any answer, so nothing refuses a record with a code. |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |
| Buffers | `outgoing_message` (not measured, owned by connection): the message being sent to a peer: the record's own payload, which the driver writes without copying, and its frame headers; each send waits until the driver has written it: at most 1 message; when full, holds back what fills it<br>`connections` (holds no data in memory, owned by connector instance): connections a listening socket holds from the peers that connect to it, each counted from its accept, handshake included, until it closes; one beyond the ceiling is accepted and closed at once, and one that has not completed its handshake within handshake_timeout_ms is closed then: set by max_connections; when full, immediately refuses the request for its sender to retry<br>`ready_command` (not measured, owned by connection): the READY command a peer sends in its handshake, per connection, across at most max_connections connections of a listening socket or the one connection of a connecting socket: set by max_message_size per frame; when exceeded, closes only that peer's session<br>`ping_command` (not measured, owned by connection): a PING command a peer sends for its heartbeats once its handshake is done, per connection, which the driver skips without answering; a frame that cannot be a PING closes that peer's connection from its first bytes: at most 32 bytes; when exceeded, closes only that peer's session |
| Network waits | connecting and the ZMTP handshake of a connecting socket: `connect_timeout_ms`; 30s when omitted<br>the ZMTP handshake of a peer a listening socket accepted: `handshake_timeout_ms`; required<br>accepting again after an accept failed for a reason of the listening socket's own, such as running out of file descriptors: node setting `--listener-accept-retry-delay`; at the bound, accepts again<br>a send: `timeout_ms`; unbounded when omitted |
| Driver limits | The driver sends no heartbeat and answers none: it skips the PING commands a peer sends, so a peer with heartbeats on closes its connection when no record reaches it within its heartbeat timeout after a PING.<br>Within `connect_timeout_ms` the driver retries a refused connection by itself, with no setting to turn it off: about 1.4 s after the first refusal, then at most about 5.4 s apart. Any other failure to connect ends the attempt. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms`<br>`STALLED PEER handshake_timeout_ms` |

See the [ZEROMQ PUSH capability and mirror reference](connector-capabilities.md#zeromq-push-emit).
<!-- connector-matrix:emit-zeromq-push:end -->

ZeroMQ has no delivery acknowledgment; success is socket acceptance. A ZeroMQ peer answers nothing,
and the emitter declares that as its **External outcomes** in the table above. No answer refuses a
record or reports a misconfiguration, so every failure to bind, connect or send is transient: the
records the emitter has not sent stay pending, its next attempt follows the declared retry policy,
and `DESCRIBE EMITTER` shows the failure as its transient error, never as misconfigured. No record
reaches an error route as rejected by the peer, and none carries an `error.external_code`. The
address locates a peer socket rather than a queue or topic, so the emitter looks nothing up before
it sends; see [Verification of provisioned
entities](connector-contract.md#verification-of-provisioned-entities).

The emitter is a PUSH socket on the client's `addr`, a `tcp://<host>:<port>` or `ipc://<path>`
endpoint. With `bind = 'true'` the socket binds that address and peers connect to it; otherwise
it connects to a peer bound there (`bind = 'false'` is also the default when omitted).
Only `true` and `false`, ignoring letter case, are accepted for `bind`; `CREATE CLIENT` refuses
other values. Every value of the client's `CONFIG` is rendered the way an
ingestor renders it, so it can name the client's `MOUNT`; see
[Client Config Mounts](resources.md#client-config-mounts).

`CREATE CLIENT` checks `addr` with the socket driver's TCP/IPC endpoint parser, including after
rendering an address template. This check opens no socket and performs no name lookup. A TCP
hostname on a connecting PUSH socket uses the ZeroMQ driver's system resolver, not the node's
configured resolver; see [Name Resolution](name-resolution.md#residual-resolution).

Each publish sends one payload frame, including when `BATCH` packs several records into one
encoded message. The PUSH socket offers no transport headers, multipart envelope or delivery
receipt from a PULL peer.

A listening client, one with `bind = 'true'`, also sets `max_connections`, the most connections
its socket holds from the peers that connect to it. The key has no default: `CREATE CLIENT` refuses
a listening client without it or with a value that is not a positive whole number, and refuses the
key on a connecting client, which opens its one connection itself. A connection counts from the
moment the socket accepts it, its handshake included, until it closes. One more is accepted and
closed at once, before the socket sends it anything, and the driver logs the peer's address and the
limit at debug level; the peers already connected keep receiving. A ZeroMQ peer connects again by
itself, libzmq every 100 ms by default, so a refused peer gets in once a place frees. The socket
watches each connection for its end, so a peer that closes its connection gives its place back at
once and is no longer sent to.

A listening client also sets `handshake_timeout_ms`, the time each peer has, from the moment the
socket accepts its connection, to complete its ZMTP handshake: its greeting and its `READY`
command. The key has no default: `CREATE CLIENT` refuses a listening client without it or with a
value that is not a positive whole number of milliseconds, and refuses the key on a connecting
client, which accepts no peer. A peer that has not completed its handshake by then, such as a port
scanner, a health check that only opens the port or a hung process, has its connection closed,
which gives its place back, and the driver logs the peer's address and the timeout at debug level.
The emitter keeps sending to its other peers meanwhile; a peer is sent to only once its handshake
is done. When an accept fails for a reason of the listening socket's own, such as the process
running out of file descriptors, the socket waits the node's `--listener-accept-retry-delay` before
it accepts again, and it retries at once an accept that failed because of the arriving connection
alone.

After a peer's ZMTP handshake, a PUSH socket reads from it only the PING commands of ZMTP 3.1
heartbeats, which a libzmq peer sends at every `ZMQ_HEARTBEAT_IVL` once that option is set. The
socket skips each PING without answering it and holds at most one, 32 bytes, per connection, so a
peer with heartbeats on keeps its connection while records flow. Since no PING is answered, such a
peer closes its connection when no record reaches it within its `ZMQ_HEARTBEAT_TIMEOUT` after a
PING, as with any closed connection below. A peer that sends anything else after its handshake,
such as a message or another command, loses its connection: the socket tells from a frame's first
bytes that it is not a PING, without waiting for the rest of it.

Every `ZEROMQ` client sets `max_message_size`, which has no default, and the emitter holds each
handshake frame a peer sends, its `READY` command included, to that many bytes, counting 32 bytes
for the frame's handle as [Ingestors](ingestors.md#zeromq) describes. A frame begins with its
length, and the socket checks that length before it reserves any room for the frame. A peer whose
handshake announces more loses its connection: a bound socket keeps serving its other peers, and in
connect mode the connect fails with the driver's refusal, which `DESCRIBE EMITTER` shows as the
transient error `failed to connect the ZEROMQ PUSH socket to '<addr>': Codec Error: a message of at
least <size> bytes exceeds the maximum message size of <limit> bytes` until a peer with an ordinary
handshake listens there. A `READY` command is normally well under a kilobyte, so any
`max_message_size` an ingestor of the same client needs also admits every ordinary peer.

A peer whose handshake carries something other than a well-formed `READY` command loses its
connection the same way. Examples are a command the socket cannot parse, such as an empty one or one
whose property claims more bytes than its frame holds, or a message, however many frames it has.
In connect mode the connect fails with the driver's refusal, such as `Codec Error: Missing command
length` or `Failed to confirm ready state`. `DESCRIBE EMITTER` shows it as the transient error
`failed to connect the ZEROMQ PUSH socket to '<addr>': <refusal>` until a peer with an ordinary
handshake listens there.

A client that connects rather than binds connects when the emitter starts. The driver retries a
refused connection on its own, about 1.4 s after the first refusal and then at most about 5.4 s
apart, as its driver limits declare, and waits for the peer's ZMTP handshake, so the client's
`connect_timeout_ms`, 30 seconds when it is left out, is what ends the attempt of a peer that never
accepts: the start fails naming the key and its bound, and the emitter opens the socket again on its
retry policy. Each send hands the record's own bytes to the driver, which writes them without
copying them, together with the frame's header, and waits until the connection has taken them, so
the socket holds one message at a time and a send to a peer that stops reading waits until the
connection's buffers drain. The client's `timeout_ms` bounds that wait for each send; a send that
runs out of it fails the publish, and the emitter opens a new socket and sends the message again,
since the one it left partly written on the old connection is never completed. Without `timeout_ms`
a send waits for as long as the peer reads nothing.

The driver sends no heartbeat, answers none and never reconnects on its own; the emitter's retry is
what replaces a socket. A send that finds its connection broken fails the publish, and the emitter
opens a new socket on its retry policy, which connects again in connect mode. A record whose send
completed is not sent again, even when its connection broke before the peer read it. A bound socket
sends only to peers that have connected to it and finished their handshake, and with none a send
fails at once, which `DESCRIBE EMITTER` shows as `no peer is connected to the ZEROMQ PUSH socket`.
The emitter then retries through a new socket, which must bind the address again. That bind fails
while the failed socket still holds the address; once a bind succeeds, the retried publish goes out
at once, usually before any peer has reconnected, and fails the same way. A bound emitter can
therefore keep failing after a single failed publish, such as one for a record that arrived before
its first peer connected. Where you can, let the emitter connect to a bound peer instead.

A bind or a connect the driver refuses, and a send it fails, shows the step, the address where the
step has one, and then the driver's cause, such as a bind of `tcp://127.0.0.1:5555` that the
operating system refused because another socket holds the address. [Errors And
Diagnostics](errors-and-diagnostics.md#connectors) describes the typed report beneath it.

### Syslog

<!-- connector-matrix:emit-syslog-collector:start -->
```plexus,ignore
CREATE SYSLOG COLLECTOR EMITTER <name>
  FROM <relay>
  TO <client>
    MODE <mode>
    [ON LOST IN FLIGHT <action>]
    ENCODE USING <codec>
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | SYSLOG client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: A listener admits UDP datagrams or framed TCP/TLS input and exposes its peer socket address, IP without its port, transport and optional verified TLS client subject; a collector writes encoded syslog records. Syslog fields belong to the wire schema rather than a transport header map. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | A batch is written as one frame within the frame limits below; general BATCH limits still apply. |
| Frame limits | udp: one datagram carries at most 65507 payload bytes<br>tcp and tls with octet-counting framing: an octet count has at most 10 digits, so a frame carries at most 9999999999 payload bytes<br>tcp with non-transparent framing: a payload cannot contain `\n`, which ends each frame |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Not offered: A syslog collector answers no record, so nothing refuses one with a code. |
| ON LOST IN FLIGHT | Required in `MODE NO ACK` over a client whose `protocol` is `tcp` or `tls`, refused elsewhere; the transfer unit is the frames of the current batch written on the broken connection, a partly written frame included; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |
| Buffers | The connector holds no buffer between its transport and the host. |
| Network waits | connection: name resolution, address attempts and TLS: `connect_timeout_ms`; 30s when omitted<br>writing and flushing a frame: `timeout_ms`; unbounded when omitted |
| Driver limits | None declared. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |

See the [SYSLOG COLLECTOR capability and mirror reference](connector-capabilities.md#syslog-collector-emit).
<!-- connector-matrix:emit-syslog-collector:end -->

The client sends UDP datagrams, persistent RFC 6587 TCP frames, or RFC 5425 TLS frames. TCP uses
octet-counting by default and may select non-transparent framing; TLS always uses octet counting.
Success is local socket acceptance and flush, not remote delivery confirmation. The emitter requires
a codec and rejects header writes. See [Syslog](syslog.md) for client configuration, framing,
message errors, retry behavior, and limits.
A collector reads the shared `CONFIG` and its client's `EMITTER` block. Put the collector's
write deadline, `timeout_ms`, in `EMITTER`. For the shared settings and TLS files, see the
[Syslog client key table](syslog.md#client).

With `BATCH`, a `SYSLOG` codec encodes one RFC 5424 frame whose `MSG` is a JSON array of the
members' complete RFC 5424 messages. Members must share every header field except timestamp; the
outer frame uses the first member's timestamp. The same frame travels as one UDP datagram, one
octet-counted TCP/TLS frame, or one non-transparent TCP frame when it contains no LF.

### SQS

<!-- connector-matrix:emit-sqs-queue:start -->
```plexus,ignore
CREATE SQS QUEUE EMITTER <name>
  FROM <relay>
  TO <client> QUEUE 'orders'
  [FIFO GROUP branch.tenant]
  (SEND SINGLE | SEND BATCH)
    MODE <mode>
    ENCODE USING <codec>
    [DELAY 5s]
    [DEDUPLICATION ID id]
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | SQS client |
| Locator and validation rule | QUEUE 'orders' (sqs_queue) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `FIFO GROUP branch.tenant` (expression); optional; omitted when unset<br>`SEND SINGLE` (keyword choice); `SEND BATCH` (keyword choice); required |
| Headers | `write_header`; `last_wins`, exact names; STRING as String; U8, I8, U16, I16, U32, I32, U64, I64 as Number; BYTES as Binary: one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included; a value's exact type decides the type it travels as |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | 1MiB |
| Batch transformation required | no |
| Envelope | DELAY 5s<br>DEDUPLICATION ID id |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | queue service error code: the error code the queue service names a refused entry or a failed request with; for example `InvalidMessageContents` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `InvalidParameterValue with text containing deduplication`: transient<br>`InvalidMessageContents`: record rejection<br>`MessageTooLong`: record rejection<br>`InvalidParameterValue with text containing message body`: record rejection<br>`InvalidParameterValue with text containing message attribute`: record rejection<br>`InvalidParameterValue with text containing messagegroupid`: record rejection<br>`InvalidParameterValue with text containing message group id`: record rejection<br>`AccessDenied`: misconfigured<br>`AccessDeniedException`: misconfigured<br>`AWS.SimpleQueueService.NonExistentQueue`: misconfigured<br>`QueueDoesNotExist`: misconfigured<br>`KMS.AccessDeniedException`: misconfigured<br>`KmsAccessDenied`: misconfigured<br>`KMS.DisabledException`: misconfigured<br>`KmsDisabled`: misconfigured<br>`KMS.InvalidKeyUsageException`: misconfigured<br>`KmsInvalidKeyUsage`: misconfigured<br>`KMS.NotFoundException`: misconfigured<br>`KmsNotFound`: misconfigured<br>`KMS.OptInRequired`: misconfigured<br>`KmsOptInRequired`: misconfigured<br>`InvalidSecurity`: misconfigured<br>`InvalidClientTokenId`: misconfigured<br>`SignatureDoesNotMatch`: misconfigured<br>`UnrecognizedClientException`: misconfigured<br>`MissingAuthenticationToken`: misconfigured<br>`IncompleteSignature`: misconfigured<br>`ExpiredToken`: misconfigured<br>`RequestThrottled`: transient<br>`KMS.ThrottlingException`: transient<br>`KmsThrottled`: transient<br>`KMS.InvalidStateException`: transient<br>`KmsInvalidState`: transient<br>`RequestExpired`: transient |
| Buffers | `send_request` (not measured, owned by operation): the request being sent: the SDK's copies of the records it carries, and the same records serialized: at most 10 records per request, within the limit at most 1048576 bytes; when full, holds back what fills it |
| Network waits | connection: name resolution, TCP and TLS: driver default, 3.1 s<br>the queue URL lookup at start and a send: `timeout_ms`; unbounded when omitted |
| Driver limits | A batch request holds at most 10 entries and 1 MiB; a record above 1 MiB is rejected. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |

See the [SQS QUEUE capability and mirror reference](connector-capabilities.md#sqs-queue-emit).
<!-- connector-matrix:emit-sqs-queue:end -->

`QUEUE` uses the same rule as [SQS ingestion](ingestors.md#sqs): 1 to 80 ASCII letters, digits,
`-` and `_`, a FIFO queue's `.fifo` suffix included, preserved exactly as written. The
`SQS CLIENT` it names declares the keys the [SQS ingestion section](ingestors.md#sqs) lists.

The emitter prepares its client when it opens. Before its first send it looks the queue up, which
verifies that the queue the operator provisioned exists; Nervix never creates it. A queue the
service does not have names it, such as `SQS queue 'orders' does not exist`, and a lookup the
service denies names the refusal, such as `access to SQS queue 'orders' was refused: SQS GetQueueUrl
failed: the queue service answered AccessDenied`. Both are misconfigurations: `DESCRIBE EMITTER`
shows them on its `misconfigured:` line, and the emitter keeps its records and retries at its retry
policy's growing delay from `BACKOFF` to `MAX`. If the service is unreachable during the lookup,
the emitter retries the
lookup on its retry policy. A send failure keeps the same client and queue URL for the retry, except
a send the service answers with a queue it does not have, after which the emitter looks the queue up
again before it sends anything more.

`SEND` is the request shape, and every statement writes it. It belongs to emission alone, as the
parallel receive belongs to ingestion, and it is independent of the [batching clause](#batching), as
[Broker and message emitters](#broker-and-message-emitters) describes. `SEND SINGLE` issues one
`SendMessage` request per message. `SEND BATCH` groups messages into `SendMessageBatch` requests
within SQS's fixed limit of ten entries and 1 MiB per request. Both shapes publish in `MODE ACK`,
the mode every request/response emitter uses: requests are issued sequentially, and a record is
acknowledged once the service accepts it.

One [SQS emitter outcome table](connector-capabilities.md#sqs-queue-emit) covers both send shapes.
Nervix uses the first matching row for a refused request or batch entry. It matches the service
code exactly and compares any required text fragments regardless of letter case. For
`InvalidParameterValue`, a mention of deduplication takes precedence over a mention of the body,
attributes or message group. It makes the answer transient.

A refusal of one message follows the error arms for that record. This applies to a `SendMessage`
refusal or a failed entry in a `SendMessageBatch` reply when the table classifies it as a record
rejection. The error operation is `publish` and `error.external_code` carries the SQS code.
`MessageTooLong` gives `error.code = 'destination_limit'`. The other record rejections in the table
give `error.code = 'refused'`.

A fault that SQS attributes to itself, an unlisted code or an unanswered request is transient.
Throttling and `KMS.InvalidStateException` are also transient. The latter can report a temporary
key state such as a replica key that AWS is still creating. A refusal of a whole
`SendMessageBatch` ends the write. A code the table lists as a record rejection is transient in
that case because the response identifies no individual record. A batch reply also ends the
write if it omits a result or returns an entry ID that is unknown or repeated.

A missing queue, denied access to a queue or its encryption key, and refusals of a key's
configuration or the client's credentials appear on the `misconfigured:` line of
`DESCRIBE EMITTER`. For example, `KMS.AccessDeniedException` means the configured AWS identity
lacks permission to use the queue's encryption key. A misconfiguration makes the emitter use
the retry policy's growing delay from `BACKOFF` to `MAX`, including when it occurs in just one unresolved batch entry.

The retry sends records still awaiting an outcome, including ones the write had yet to send. If
SQS accepts the first of three messages, refuses the second with `InvalidMessageContents` and
omits the third, Nervix acknowledges the first, sends the second through the error arms and
retries the third.

Before sending either request shape, Nervix checks each record locally. A message over 1 MiB,
counting its body, attributes and FIFO message group, or with more than ten distinct attributes is
rejected with `destination_limit`. An invalid UTF-8 body, forbidden body or attribute characters,
invalid attribute names or values, or an invalid FIFO group or deduplication ID are examples of
`validation` rejections. Both classes report the `publish` operation and leave `error.external_code`
empty. A later `write_header` of a name replaces the earlier value, so eleven writes of ten names
count as ten attributes. SQS accepts the characters of the XML 1.0 `Char` production, which
includes tab, line feed, carriage return, U+0020 to U+D7FF, U+E000 to U+FFFD and U+10000 to U+10FFFF.
Every other C0 control and the noncharacters U+FFFE and U+FFFF are forbidden, while the other
noncharacters fall inside those ranges and are sent.

`write_header` writes message attributes, and the value's exact type decides the attribute's data
type: a `STRING` is a `String` attribute, a `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64` or `I64`
is a `Number` attribute holding the integer's decimal digits, and `BYTES` is a `Binary` attribute
holding the bytes unchanged. Any other type has no exact SQS data type, so a statement that writes
one is refused when it is validated, with a message such as
`write_header value must be STRING, U8, I8, U16, I16, U32, I32, U64, I64 or BYTES, found Boolean`.
A `String` or `Binary` value must not be empty, because SQS refuses an empty attribute value.

The emitter declares two envelope clauses, written after `ENCODE USING`, and no `PROPERTIES` block.
`DELAY <duration>` sets every message's `DelaySeconds`: SQS keeps the message invisible to every
receive for that long after accepting it. The duration is whole seconds from `1s` to `900s`, fifteen
minutes, the longest delay SQS gives a message. Without `DELAY`, a message takes the queue's own
delivery delay. A FIFO queue takes no per-message delay, so a statement that writes `DELAY` for a
`.fifo` queue is refused when it is validated.

`DEDUPLICATION ID <expression>` sets every message's `MessageDeduplicationId` on a FIFO queue: SQS
accepts a message whose id it already accepted within its five-minute deduplication interval and
does not deliver it again. The expression has exact `STRING` type for every record and obeys the
normal external-sensitivity leakage rules. A value SQS does not accept, empty, longer than 128
characters or holding a character other than an ASCII letter, digit or punctuation mark, rejects its
record before anything is sent, and the record follows the error arms. A standard queue takes no
deduplication id, so a statement that writes `DEDUPLICATION ID` for a queue without the `.fifo`
suffix is refused when it is validated. Every attempt to send a record carries the delay,
deduplication id and attributes its first attempt carried.

Set the SQS client's optional `timeout_ms` CONFIG key to bound each request, the queue lookup at
start and every send, as both the complete service operation and its single SDK attempt. Nervix
disables the AWS SDK's internal retries in both directions, so a request that runs out of
`timeout_ms` returns to the emitter, which `DESCRIBE EMITTER` shows as
`an SQS send did not finish within timeout_ms 5s`, or under `SEND BATCH` as
`an SQS batch send did not finish within timeout_ms 5s`, and the mode's declared `RETRY POLICY`
owns all retry pacing.

The client resolves the host of its `endpoint` through the node's asynchronous resolver each time it
opens a connection, and tries the answers in order; a literal IPv4 or IPv6 address is dialled as
written. Every request is still signed for the configured host, and over HTTPS the service
certificate must name that host, whichever address accepted the connection. The lookup counts
against the SDK's 3.1-second connect timeout and against `timeout_ms`. Without `tls_ca_file` the
client trusts the platform's native roots; with it, the client trusts that CA alone. Either way it
connects directly and ignores the `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY`
environment variables of its node. A missing name, a silent name server or an unreachable answer fails the queue lookup or
the send, which the emitter retries on its `RETRY POLICY`; nothing is acknowledged until SQS
answers.

For FIFO queues, one batch request contains at most one record from each message group. A partial
batch failure therefore cannot deliver a later record from a group ahead of the failed record;
other groups may still make progress independently.

A queue name ending in `.fifo` requires `FIFO GROUP`, and `FIFO GROUP` is rejected for a queue
without that suffix. Its expression reads `input.*`, `message.*` and the source's exact `branch.*`
fields, and must produce a non-null `STRING` for every record while obeying normal
external-sensitivity leakage rules. For example, `FIFO GROUP branch.tenant` writes that tenant
string as the group. A FIFO queue deduplicates every message either by its
`DEDUPLICATION ID` or by the content-based deduplication the operator enables while provisioning the
queue. Sends to a FIFO queue with neither fail as publish errors; Nervix never creates or
reconfigures the queue.

`FIFO GROUP` is the emitter's ordering group. Nervix evaluates it against each record's input
row after any `FROM ... WHERE` filter, and every record the emitter sends carries the group its own
input row produced, whatever the emitter's `WHERE` and construction keep or build. A record whose
group expression fails for its row is not sent.
It follows the error arms as an `evaluation` error of the `publish` operation whose message begins
`ordering group`, and the emitter's other records are still sent under their own groups. A record
the emitter's `WHERE` drops is never sent, so a failure of its group is never reported.

### Sentry

<!-- connector-matrix:emit-sentry-event:start -->
```plexus,ignore
CREATE SENTRY EVENT EMITTER <name>
  FROM <relay>
  TO <client>
  [PLATFORM 'python']
    MODE <mode>
    ENCODE USING <codec>
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | SENTRY client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `PLATFORM 'python'` (string literal); optional; default other |
| Headers | Not offered: An event is encoded inside its Sentry envelope; arbitrary per-event HTTP header writes are not supported. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | ENCODE USING &lt;codec&gt; |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | yes |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | HTTP status code: three decimal digits; for example `400` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`422`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient |
| Buffers | `response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it |
| Network waits | a request: name resolution, connection, TLS and the response headers: `timeout_ms`; required |
| Driver limits | An event above 1,000,000 bytes is rejected. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |

See the [SENTRY EVENT capability and mirror reference](connector-capabilities.md#sentry-event-emit).
<!-- connector-matrix:emit-sentry-event:end -->

Sentry emission uses a `SENTRY CLIENT` whose required `dsn` names the project and whose required
`timeout_ms` bounds each envelope request:

```plexus
CREATE SENTRY CLIENT sentry_main
  CONFIG {
    dsn = 'https://<public-key>@sentry.example.com/<project-id>',
    timeout_ms = 5000
  };

CREATE SENTRY EVENT EMITTER sentry_errors
  FROM errors
  TO sentry_main
    PLATFORM 'python'
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING sentry_event_codec
  INHERIT ALL
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

#### Sentry client

Nervix owns every key of a `SENTRY CLIENT` and refuses a key it does not declare:

| Key | Required | Meaning |
| --- | --- | --- |
| `dsn` | Yes | The project DSN, `<scheme>://<public-key>[:<secret-key>]@<host>[:<port>]/[<path>/]<project-id>`, with an `http` or `https` scheme. It is confidential, and client inspection redacts it. |
| `timeout_ms` | Yes | A positive whole number of milliseconds that bounds each envelope request, as [Client Deadlines](#client-deadlines) defines. |
| `tls_ca_file` | No | PEM certificate authorities that HTTPS trusts in addition to the Mozilla roots Nervix ships and the host's native roots. |
| `tls_cert_file`, `tls_key_file` | No | The PEM certificate and private key HTTPS presents as the client's identity, supplied together. |

`CREATE CLIENT` checks the complete DSN with Sentry's own parser, including rendered template
values, before it commits the client and without connecting to the service. A DSN without a
public key or a project, or with another scheme, is refused naming `dsn` without exposing its
value. From the DSN, Nervix derives the envelope endpoint,
`<scheme>://<host>[:<port>]/[<path>/]api/<project-id>/envelope/`, and the `X-Sentry-Auth` header,
which carries the DSN's keys and names the client `nervix/<version>`.

The emitter sends through the HTTP client Nervix shares with Prometheus and OTEL over HTTP, and
inherits its transport contract:

- The DSN's host is resolved through the node's DNS resolver, and `timeout_ms` covers that lookup,
  connection setup, TLS, sending the envelope and the response headers. The response body is
  never read.
- No proxy is used. A `SENTRY CLIENT` declares no `proxy`, and the proxy environment variables
  `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` and their lowercase forms are never read,
  as [Connection Identity](name-resolution.md#connection-identity) describes.
- The envelope and its `X-Sentry-Auth` header go only to the DSN's host. The emitter treats a
  redirect (`3xx`) as a transient failure and retries the original request under the
  [Sentry retry rules](#sentry-outcomes-and-retries).

#### Sentry events

The codec produces one top-level JSON object per payload: per record, or per batch through
`ON EMITTING BATCH`. Its fields use the Sentry event protocol, such as `message`, `level`,
`environment`, `release`, `tags`, `extra`, `user` and `exception`. Nervix keeps every field the
codec wrote with its value, including fields the protocol does not define. A number is written
as the value it reads as: exactly within the 64-bit integer range, and otherwise as the nearest
64-bit float, so digits beyond a float's precision do not survive. Nervix adds only the fields
the codec left out:

| Field | Value when the codec leaves it out |
| --- | --- |
| `event_id` | A random UUID, generated once when the payload is prepared and written as 32 lowercase hexadecimal digits |
| `timestamp` | The batch's domain execution time, in RFC 3339 |
| `platform` | The `PLATFORM` clause's value, or `other` when the statement leaves the clause out |

A supplied `event_id` keeps its exact spelling, including hyphens and letter case. The optional
`PLATFORM '<value>'` clause is written before `MODE`. `DESCRIBE` shows the effective platform,
while `SHOW CREATE` retains whether the clause was written.

Each envelope carries exactly one `event` item: an envelope header with the event's `event_id`,
an item header with the event's byte length, and the event, each followed by a newline. Nervix
sends no other item; Sentry's transaction, attachment, session and check-in items are not
offered. The envelope is prepared once per payload, before the first publish attempt, and
retained: every retry sends the same bytes, the event id and the defaults included. A failed
request keeps the HTTP client the emitter opened with, which read its TLS files once.

An event is limited to 1,000,000 bytes, Sentry's decompressed event limit. The limit counts the
serialized event after the defaults are added; the envelope header, the item header and the
newline framing do not count.

With `BATCH`, the codec's `ON EMITTING BATCH` transformation builds the one event of a batch from
the candidate array, usually placing its members under `extra`; an emitter whose codec declares
no such transformation is refused, as [Batching](#batching) describes. The batch is then
delivered, rejected or retried as that one event. `MAX SIZE` measures the transformed event JSON,
before the defaults are added.

Use a JSON wire codec or a JAQ-native codec with JSON output; any other output fails preparation
as an invalid event. Sentry emitters require `ENCODE USING`, refuse `write_header`, and still
require explicit leakage for sensitive event fields.

#### Sentry outcomes and retries

If preparing an envelope fails, all records in its payload follow the error arms with the same
message error for the `publish` operation. The error class identifies the cause.

- `validation` covers invalid event JSON, including a payload that is not an object or a field
  Sentry cannot read. Examples include a numeric `level`, an `event_id` that is not a UUID, and a
  `timestamp` that is neither Unix seconds nor an RFC 3339 string.
- `destination_limit` means the prepared event exceeds 1,000,000 bytes.
- `codec` means Nervix could not write the event or its envelope framing.

A write sends its envelopes one at a time, in order, and the answer to each decides its event:

| Answer | Outcome |
| --- | --- |
| A `2xx` status | The event is delivered and its records are acknowledged. |
| `400`, `413` or `422` | Sentry rejected the event. Its records follow the error arms with a message error of the `publish` operation naming the status, `destination_limit` for `413`, which refuses an event larger than Sentry takes, and `refused` for the others, and the write continues with the next envelope. |
| `401`, `403` or `404` | Sentry refuses the project's key or cannot find the project. The write stops with this event and every later one held for retry. `DESCRIBE EMITTER` reports `misconfigured:`, and retries start at `BACKOFF` and grow up to the policy's `MAX`. |
| Any other non-success status, including `429`, `5xx` and redirects | The write stops with this event and every later one held for retry. `DESCRIBE EMITTER` reports `transient error:`. The retry policy and any valid back-off hint set the delay. |
| No answer within `timeout_ms`, or a failed lookup, connection or TLS handshake | The write stops with this event and every later one held for retry. `DESCRIBE EMITTER` reports `transient error:`. The retry policy sets the delay. |

Only held events are sent again. When Sentry replies, the error includes its status, for example
`misconfigured: Sentry envelope request returned HTTP status 401 Unauthorized`. A rejected or
given-up event carries the failing answer's three-digit status in `error.external_code`. A request
that fails without an HTTP answer leaves that field empty.

Nervix retries each held event byte for byte until Sentry accepts or rejects it, or the emitter
reaches its configured [`GIVE UP AFTER`](#giving-up) limit. If the project accepts a revoked key
again before that limit, the next retry can deliver the held event. To send future events to another
project, use `SET CLIENT` or replace the client the emitter names. Either change first tries to
drain held events through the current client. If Sentry is still refusing an event when the drain
deadline passes, the change fails and the emitter retains the event.

Nervix reads `Retry-After` and `X-Sentry-Rate-Limits` only on transient HTTP answers. `Retry-After`
can give whole seconds or an HTTP date in `GMT`, measured against actual UTC when the answer
arrives. `X-Sentry-Rate-Limits` can give several waits. Nervix uses the longest one across all quota
categories. The next retry waits for the longest valid delay from either header or the policy's
ordinary backoff, capped at `MAX`. See the [shared back-off hint rules](connector-contract.md#back-off-hints).

### OTEL

See [OTEL export outcomes](#otel-export-outcomes) for how the receiver's answer affects one record
or a request that contains several records.

#### OTEL LOGS

<!-- connector-matrix:emit-otel-logs:start -->
```plexus,ignore
CREATE OTEL LOGS EMITTER <name>
  FROM <relay>
  TO <client>
    MODE <mode>
    VALUES { <field> = <expression>, ... }
  [ATTRIBUTES {'tenant' = 'eu'}]
  [RESOURCE {'service.name' = 'nervix'}]
  [SCOPE 'nervix' VERSION '1.0']
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | OTEL client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `ATTRIBUTES {'tenant' = 'eu'}` (named expressions); optional; omitted when unset<br>`RESOURCE {'service.name' = 'nervix'}` (named expressions); optional; omitted when unset<br>`SCOPE 'nervix' VERSION '1.0'` (composed clause); optional; omitted when unset |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | OTLP transport status code: the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC status code under grpc; for example `400` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient<br>`3`: record rejection<br>`16`: misconfigured<br>`7`: misconfigured<br>`5`: misconfigured<br>`12`: misconfigured<br>`1`: transient<br>`4`: transient<br>`8`: transient<br>`10`: transient<br>`11`: transient<br>`14`: transient<br>`15`: transient |
| Buffers | `export_request` (measured by itself, owned by connector instance): encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE bounds each request before compression: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`export_response` (measured by itself, owned by operation): an OTLP/HTTP Export response, read as it arrives, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them<br>`grpc_response` (not measured, owned by operation): a decoded OTLP/gRPC Export response, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them |
| Network waits | an export: name resolution, connection, TLS and the response: `timeout_ms`; required |
| Driver limits | gRPC responses above 4 MiB fail the export without a collector status or automatic resend. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |
| VALUES fields, exact types and constraints | LOGS `time`: DATETIME; required; not before the Unix epoch<br>LOGS `severity_text`: STRING; optional; no additional value constraint<br>LOGS `severity_number`: I32; optional; 0..=24<br>LOGS `body`: STRING; required; no additional value constraint<br>LOGS `trace_id`: STRING; optional; 32 hexadecimal characters; not all zero<br>LOGS `span_id`: STRING; optional; 16 hexadecimal characters; not all zero |
| ATTRIBUTES values | a string, boolean, number, datetime or an ARRAY or VEC of those; DATETIME becomes RFC 3339 text; ARRAY and VEC may nest; NULL attributes are omitted; BYTES and maps are refused |
| RESOURCE values | a literal string, boolean, I64, F64, null or ARRAY; literal expressions only, including nested literal arrays; one resource for the emitter |
| Unsupported OTLP features and reasons | exponential histograms and summaries: METRIC declares only GAUGE, SUM and explicit HISTOGRAM<br>per-record resource and scope: RESOURCE is literal-only and SCOPE is fixed for the emitter<br>span events and links: the closed span VALUES table has no event or link mapping<br>trace_state: the closed span VALUES table does not map trace state<br>log event_name and flags: the closed log VALUES table maps neither field<br>exemplars: metric points expose values and attributes without exemplar mappings<br>non-string log bodies: the log body field requires STRING<br>bytes_value and map attributes: attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are unavailable<br>scope attributes: SCOPE declares only a name and optional version<br>OTLP/JSON: the client declares only grpc and http/protobuf |

See the [OTEL LOGS capability and mirror reference](connector-capabilities.md#otel-logs-emit).
<!-- connector-matrix:emit-otel-logs:end -->

#### OTEL TRACES

<!-- connector-matrix:emit-otel-traces:start -->
```plexus,ignore
CREATE OTEL TRACES EMITTER <name>
  FROM <relay>
  TO <client>
    MODE <mode>
    VALUES { <field> = <expression>, ... }
  [ATTRIBUTES {'tenant' = 'eu'}]
  [RESOURCE {'service.name' = 'nervix'}]
  [SCOPE 'nervix' VERSION '1.0']
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | OTEL client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `ATTRIBUTES {'tenant' = 'eu'}` (named expressions); optional; omitted when unset<br>`RESOURCE {'service.name' = 'nervix'}` (named expressions); optional; omitted when unset<br>`SCOPE 'nervix' VERSION '1.0'` (composed clause); optional; omitted when unset |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | OTLP transport status code: the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC status code under grpc; for example `400` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient<br>`3`: record rejection<br>`16`: misconfigured<br>`7`: misconfigured<br>`5`: misconfigured<br>`12`: misconfigured<br>`1`: transient<br>`4`: transient<br>`8`: transient<br>`10`: transient<br>`11`: transient<br>`14`: transient<br>`15`: transient |
| Buffers | `export_request` (measured by itself, owned by connector instance): encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE bounds each request before compression: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`export_response` (measured by itself, owned by operation): an OTLP/HTTP Export response, read as it arrives, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them<br>`grpc_response` (not measured, owned by operation): a decoded OTLP/gRPC Export response, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them |
| Network waits | an export: name resolution, connection, TLS and the response: `timeout_ms`; required |
| Driver limits | gRPC responses above 4 MiB fail the export without a collector status or automatic resend. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |
| VALUES fields, exact types and constraints | TRACES `trace_id`: STRING; required; 32 hexadecimal characters; not all zero<br>TRACES `span_id`: STRING; required; 16 hexadecimal characters; not all zero<br>TRACES `parent_span_id`: STRING; optional; 16 hexadecimal characters; not all zero<br>TRACES `name`: STRING; required; no additional value constraint<br>TRACES `kind`: STRING; optional; SERVER, CLIENT, INTERNAL, PRODUCER or CONSUMER; case-sensitive<br>TRACES `start_time`: DATETIME; required; not before the Unix epoch<br>TRACES `end_time`: DATETIME; required; not before the Unix epoch<br>TRACES `status_code`: STRING; optional; OK, ERROR or UNSET; case-sensitive<br>TRACES `status_message`: STRING; optional; no additional value constraint |
| ATTRIBUTES values | a string, boolean, number, datetime or an ARRAY or VEC of those; DATETIME becomes RFC 3339 text; ARRAY and VEC may nest; NULL attributes are omitted; BYTES and maps are refused |
| RESOURCE values | a literal string, boolean, I64, F64, null or ARRAY; literal expressions only, including nested literal arrays; one resource for the emitter |
| Unsupported OTLP features and reasons | exponential histograms and summaries: METRIC declares only GAUGE, SUM and explicit HISTOGRAM<br>per-record resource and scope: RESOURCE is literal-only and SCOPE is fixed for the emitter<br>span events and links: the closed span VALUES table has no event or link mapping<br>trace_state: the closed span VALUES table does not map trace state<br>log event_name and flags: the closed log VALUES table maps neither field<br>exemplars: metric points expose values and attributes without exemplar mappings<br>non-string log bodies: the log body field requires STRING<br>bytes_value and map attributes: attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are unavailable<br>scope attributes: SCOPE declares only a name and optional version<br>OTLP/JSON: the client declares only grpc and http/protobuf |

See the [OTEL TRACES capability and mirror reference](connector-capabilities.md#otel-traces-emit).
<!-- connector-matrix:emit-otel-traces:end -->

#### OTEL METRICS

<!-- connector-matrix:emit-otel-metrics:start -->
```plexus,ignore
CREATE OTEL METRICS EMITTER <name>
  FROM <relay>
  TO <client>
  (METRIC 'temperature' UNIT 'Cel' GAUGE | METRIC 'requests' UNIT '1' SUM MONOTONIC DELTA | METRIC 'latency' UNIT 'ms' HISTOGRAM CUMULATIVE)
    MODE <mode>
    VALUES { <field> = <expression>, ... }
  [ATTRIBUTES {'tenant' = 'eu'}]
  [RESOURCE {'service.name' = 'nervix'}]
  [SCOPE 'nervix' VERSION '1.0']
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | OTEL client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `METRIC 'temperature' UNIT 'Cel' GAUGE` (composed clause); `METRIC 'requests' UNIT '1' SUM MONOTONIC DELTA` (composed clause); `METRIC 'latency' UNIT 'ms' HISTOGRAM CUMULATIVE` (composed clause); required<br>`ATTRIBUTES {'tenant' = 'eu'}` (named expressions); optional; omitted when unset<br>`RESOURCE {'service.name' = 'nervix'}` (named expressions); optional; omitted when unset<br>`SCOPE 'nervix' VERSION '1.0'` (composed clause); optional; omitted when unset |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | OTLP transport status code: the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC status code under grpc; for example `400` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient<br>`3`: record rejection<br>`16`: misconfigured<br>`7`: misconfigured<br>`5`: misconfigured<br>`12`: misconfigured<br>`1`: transient<br>`4`: transient<br>`8`: transient<br>`10`: transient<br>`11`: transient<br>`14`: transient<br>`15`: transient |
| Buffers | `export_request` (measured by itself, owned by connector instance): encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE bounds each request before compression: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`export_response` (measured by itself, owned by operation): an OTLP/HTTP Export response, read as it arrives, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them<br>`grpc_response` (not measured, owned by operation): a decoded OTLP/gRPC Export response, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them |
| Network waits | an export: name resolution, connection, TLS and the response: `timeout_ms`; required |
| Driver limits | gRPC responses above 4 MiB fail the export without a collector status or automatic resend. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |
| VALUES fields, exact types and constraints | GAUGE / SUM `time`: DATETIME; required; not before the Unix epoch<br>GAUGE / SUM `start_time`: DATETIME; required for DELTA; optional otherwise; not before the Unix epoch<br>GAUGE / SUM `value`: an integer-family, F32, or F64 value; required; integer values must fit I64; floating-point values use OTLP as_double<br>HISTOGRAM `time`: DATETIME; required; not before the Unix epoch<br>HISTOGRAM `start_time`: DATETIME; required for DELTA; optional otherwise; not before the Unix epoch<br>HISTOGRAM `count`: U64; required; the complete U64 range<br>HISTOGRAM `sum`: F32 or F64; optional; no additional value constraint<br>HISTOGRAM `bucket_counts`: a U64 ARRAY or VEC; required; no NULL elements; length equals explicit_bounds length plus one<br>HISTOGRAM `explicit_bounds`: an F32 or F64 ARRAY or VEC; required; no NULL elements<br>HISTOGRAM `min`: F32 or F64; optional; no additional value constraint<br>HISTOGRAM `max`: F32 or F64; optional; no additional value constraint |
| ATTRIBUTES values | a string, boolean, number, datetime or an ARRAY or VEC of those; DATETIME becomes RFC 3339 text; ARRAY and VEC may nest; NULL attributes are omitted; BYTES and maps are refused |
| RESOURCE values | a literal string, boolean, I64, F64, null or ARRAY; literal expressions only, including nested literal arrays; one resource for the emitter |
| Unsupported OTLP features and reasons | exponential histograms and summaries: METRIC declares only GAUGE, SUM and explicit HISTOGRAM<br>per-record resource and scope: RESOURCE is literal-only and SCOPE is fixed for the emitter<br>span events and links: the closed span VALUES table has no event or link mapping<br>trace_state: the closed span VALUES table does not map trace state<br>log event_name and flags: the closed log VALUES table maps neither field<br>exemplars: metric points expose values and attributes without exemplar mappings<br>non-string log bodies: the log body field requires STRING<br>bytes_value and map attributes: attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are unavailable<br>scope attributes: SCOPE declares only a name and optional version<br>OTLP/JSON: the client declares only grpc and http/protobuf |

See the [OTEL METRICS capability and mirror reference](connector-capabilities.md#otel-metrics-emit).
<!-- connector-matrix:emit-otel-metrics:end -->

OTEL emission is a codec-free direct emitter for OTLP logs, traces and metric data points. Each
signal is its own entity, `OTEL LOGS`, `OTEL TRACES` or `OTEL METRICS`, and each one takes
`MODE ACK RETRY POLICY ...` as its only mode. The three generated tables above are the
declaration: a signal's closed `VALUES` keys with their exact types, requiredness and value
constraints, what `ATTRIBUTES` and `RESOURCE` accept, and the OTLP features Nervix does not
support, each with its reason. The [OTEL client](connector-capabilities.md#otel-client) reference
renders the client's `CONFIG` keys from the same declaration.

Every OTEL emitter exports through an `OTEL CLIENT`, which selects OTLP/gRPC or
OTLP/HTTP-protobuf explicitly; there is no default protocol:

```plexus
CREATE OTEL CLIENT otel_main
  CONFIG {
    endpoint = 'http://127.0.0.1:4317',
    protocol = 'grpc',
    headers = 'authorization=Bearer%20<token>',
    compression = 'gzip',
    timeout_ms = 5000
  };
```

`endpoint`, `protocol` and `timeout_ms` are required, and `protocol` is exactly `grpc` or
`http/protobuf`. `timeout_ms` bounds one export: name resolution, connection setup, TLS and the
answer. For `grpc` it is also the connection timeout. `compression` accepts only `gzip`; without
it, requests are sent uncompressed. For `http/protobuf`, Nervix posts each request to the
endpoint's path, without its trailing slash, followed by `/v1/logs`, `/v1/traces` or `/v1/metrics`.

`headers` holds comma-separated `name=value` pairs in the
[OTLP header format](https://opentelemetry.io/docs/specs/otel/protocol/exporter/#specifying-headers-via-environment-variables).
Nervix splits each pair at its first `=`, trims the whitespace around the name and the value,
lowercases the name and percent-decodes the value once. A literal `+` remains `+`; `%2B` also
decodes to `+`, and `%252C` decodes to the literal `%2C`. Encode a comma inside a value as `%2C`
and a space as `%20`; encoded leading and trailing spaces belong to the value. Empty input supplies
no headers, and a name given more than once sends only its last value. `CREATE OTEL CLIENT` and
`ALTER OTEL CLIENT` refuse a pair without `=` or with an empty name. When the emitter opens, it refuses
a name that is not a valid HTTP header name; for `grpc`, a name ending in `-bin`, which gRPC
reserves for binary metadata; and a decoded value that holds a control character other than tab.
Client inspection shows `headers` as `********`.

The TLS file keys need an `https` endpoint on either protocol, and `tls_cert_file` and
`tls_key_file` go together; `CREATE OTEL CLIENT` and `ALTER OTEL CLIENT` check both before reading a file or
opening a transport. Mount the files as resources. The certificate and key are the emitter's client
identity. `tls_ca_file` adds a trust root rather than replacing the built-in ones: `grpc` trusts the
bundled WebPKI roots and the file, and `http/protobuf` trusts Nervix's bundled Mozilla roots, the
host's native roots and the file.

Opening an emitter reads its TLS files and builds its transport, but contacts no endpoint: the
`grpc` channel connects when an export first needs a connection, and the `http/protobuf` client
connects when a request needs one. Both resolve the endpoint's host through the node's configured
DNS resolver for every new connection, and keep that host for the HTTP authority and the TLS server
name. An endpoint that does not resolve, refuses the connection or never answers is therefore never
an initialization error: the export fails, `DESCRIBE EMITTER` reports a [transient error](metrics-and-observability.md#emitter-outcomes-and-lifecycle), and the
emitter retries the export on its `RETRY POLICY`. A missing or invalid TLS file, or a header the
emitter refuses, fails its initialization instead. Nervix does not provision collectors, indexes,
tenants or vendor-side telemetry objects; the OTLP receiver must already exist.

One log record is mapped as follows:

```plexus
CREATE OTEL LOGS EMITTER audit_to_otel
  FROM audit_events
  TO otel_main
  MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    time = input.event_ts,
    severity_text = input.level,
    severity_number = input.level_num,
    body = input.message,
    trace_id = input.trace_id,
    span_id = input.span_id
  }
  ATTRIBUTES {
    'user.id' = input.user_id,
    'audit.action' = leak_sensitive(input.action)
  }
  RESOURCE {
    'service.name' = 'checkout-pipeline',
    'deployment.environment.name' = 'prod'
  }
  SCOPE 'nervix/audit' VERSION '1.0'
  BATCH MAX MESSAGES 1000 MAX SIZE 1MiB
  FLUSH EACH 2s MAX BATCH SIZE 1MiB;
```

The clause order is fixed: destination and metric options, `MODE`, required `VALUES`, optional
`ATTRIBUTES`, optional `RESOURCE`, then optional `SCOPE '<name>' [VERSION '<version>']`.
`VALUES` keys are unquoted lower-case Nervix-defined signal field names (unknown, wrong-case,
repeated, or quoted keys are syntax errors at the key). `ATTRIBUTES` and `RESOURCE` keys are
operator- or collector-defined and stay quoted.
`RESOURCE` is literal-only and `SCOPE` is fixed, so every request an emitter sends carries the
same resource and scope. Normal sensitivity rules apply to every expression, including
`ATTRIBUTES`.

`CREATE` and `ALTER` check the mappings against the signal's table above: every key must be
declared and have its exact type, and every required key must be mapped. Literal severities,
identifiers and enum names are also checked against the declared value domains before the
statement is accepted. For example, `CAST::<I32>(25)` is outside the severity range even though it has
the required type. Ranges that depend on a record's values, and a histogram's bucket cardinality,
are checked while that record is encoded.

Each metric emitter exports exactly one metric:

```plexus,ignore
CREATE OTEL METRICS EMITTER requests FROM windows
TO otel_main
METRIC 'http.server.request.count' UNIT '1'
DESCRIPTION 'Completed HTTP requests'
SUM MONOTONIC DELTA
MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
VALUES {
  time = input.window_end,
  start_time = input.window_start,
  value = input.request_count
}
ATTRIBUTES { 'http.route' = input.route }
RESOURCE { 'service.name' = 'checkout-pipeline' }
BATCH MAX MESSAGES 1000 MAX SIZE 1MiB
```

`METRIC` names the metric and its required `UNIT`, with an optional `DESCRIPTION`, followed by its
kind: `GAUGE`, `SUM [MONOTONIC] (DELTA | CUMULATIVE)` or `HISTOGRAM (DELTA | CUMULATIVE)`. A gauge or
sum maps the keys of the generated table's `GAUGE / SUM` rows, and a histogram those of its
`HISTOGRAM` rows. An integer `value` is sent as OTLP `as_int` and a floating-point one as
`as_double`.

`BATCH` is required: an Export request holds every record it carries while it is sent, so the
emitter's `MAX SIZE` bounds that memory. It has no learned protocol maximum. A Collector's common
4 MiB gRPC receive default is deployment advice: configure the receiver and the emitter's
`MAX SIZE` together.

Nervix builds Export requests from one pending Arrow batch at a time. Without `BATCH`, a batch
becomes one Export request carrying the emitter's resource and scope and every record the batch
converted successfully; a metrics request carries the emitter's one metric with a data point for
each such record. With `BATCH`, Nervix takes the batch's converted records in source order and
divides them by `MAX MESSAGES` and the exact protobuf size of each request, keeping the resource and
scope in every one. A request never combines records of two Arrow batches, even when one flush
hands over several batches of the same relay and branch that `MAX MESSAGES` and `MAX SIZE` would
hold together. When a candidate exceeds `MAX SIZE`, it is halved until each request fits, and a
record whose request alone exceeds it follows the error arms as a `validation` error of the
`encode` operation. The byte limit measures the uncompressed protobuf request before optional gzip;
HTTP and gRPC framing and headers are outside it. `FLUSH ... MAX BATCH SIZE` continues to measure
the Arrow batch.

Nervix prepares each Export request once. It stamps log `observed_time_unix_nano` from the node's
actual UTC clock when it prepares the request, and keeps the request's exact protobuf bytes, and
the records they carry, until the receiver answers for it or Nervix cannot read its response. A
request whose outcome Nervix did not learn because its connection closed, it timed out, or the
receiver asked for a retry is sent again with the same bytes: the same records in the same order, the same resource,
scope and observed timestamps, compressed the same way. The retry follows the requests the receiver
already answered, never sends them again, and never regroups the kept records with records that
arrived later. A receiver therefore sees a duplicate only as a repeat of a request it may already
hold.

#### OTEL export outcomes

The receiver's answer can affect one record or the whole request, depending on the status and how
many records the request contains.

| Receiver answer or connection result | What happens to the records |
| --- | --- |
| Connection failure, timeout, lost response, HTTP `429` or `5xx`, or gRPC `CANCELLED`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE` or `DATA_LOSS` | Nervix retries the request with backpressure. HTTP `Retry-After` and gRPC `RetryInfo` can extend the declared retry delay up to its `MAX`. |
| The collector accepted an Export request, over gRPC or HTTP, but its response exceeds Nervix's 4 MiB receive limit, including after decompression | Nervix cannot tell whether the collector saved the records. It stops reading the response, reports each record as `unavailable` from `publish`, without a collector status code, and does not send that request again. Later requests can still be sent. |
| HTTP `400` or gRPC `INVALID_ARGUMENT`, one record | The record follows the error arms as a `refused` error of the `publish` operation. `error.external_code` holds the status. |
| HTTP `400` or gRPC `INVALID_ARGUMENT`, several records | Nervix sends each record again on its own, immediately and ahead of later requests. Each request keeps the original resource, scope and observed timestamp. The receiver's answer to each separate request determines what happens to that record. |
| HTTP `413 Payload Too Large`, one record | Nervix rejects the record as `destination_limit` with `error.external_code` set to `413`. |
| HTTP `413 Payload Too Large`, several records | Nervix keeps the request for retry and reports a misconfiguration that names the emitter's `BATCH MAX SIZE`. Declare `BATCH` with a `MAX SIZE` the receiver accepts. |
| HTTP `401`, `403` or `404`, gRPC `UNAUTHENTICATED`, `PERMISSION_DENIED`, `NOT_FOUND` or `UNIMPLEMENTED`, or any other non-success status | Nervix keeps the request for retry and reports a misconfiguration. |

For a misconfiguration, `DESCRIBE EMITTER` reports `misconfigured:` with the status. Retries start
at `BACKOFF` and grow to the retry policy's `MAX` until the receiver accepts the request or
`GIVE UP AFTER` passes.
An oversized request reported by gRPC as `RESOURCE_EXHAUSTED` follows the retry rule in the first
row. A collector's `OUT_OF_RANGE` or `RESOURCE_EXHAUSTED` status remains a collector answer; the
local response-size failure is never treated as either status.

An OTLP `partial_success` response can include records the receiver already accepted. Nervix
acknowledges the whole request and logs a warning. Records the receiver rejected in that response
are lost.

Local conversion failures such as bad IDs, enum strings, severity values, numeric ranges or
histogram shapes reject only the affected record through the error arms. The failure identifies
its `otel.<key>` field and gives a bounded reason without quoting its value. The conversion cause
stays in the connector's internal report.

### ClickHouse

<!-- connector-matrix:emit-clickhouse-table:start -->
```plexus,ignore
CREATE CLICKHOUSE TABLE EMITTER <name>
  FROM <relay>
  TO <client> TABLE 'sales.Orders'
    MODE <mode>
    ON LOST IN FLIGHT <action>
    VALUES { '<field>' = <expression>, ... }
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | CLICKHOUSE client |
| Locator and validation rule | TABLE 'sales.Orders' (clickhouse_table) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | ClickHouse exception name: upper-case words joined by underscores, the exception ClickHouse refused a row or the write with; for example `VIOLATED_CONSTRAINT` |
| ON LOST IN FLIGHT | Required in `MODE ACK`, refused elsewhere; the transfer unit is the rows of one insert whose upload began before its connection broke or its timeout_ms expired without an answer; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | `text containing (CANNOT_PARSE_TEXT)`: record rejection<br>`text containing (CANNOT_PARSE_ESCAPE_SEQUENCE)`: record rejection<br>`text containing (CANNOT_PARSE_QUOTED_STRING)`: record rejection<br>`text containing (CANNOT_PARSE_INPUT_ASSERTION_FAILED)`: record rejection<br>`text containing (CANNOT_PARSE_DATE)`: record rejection<br>`text containing (CANNOT_PARSE_DATETIME)`: record rejection<br>`text containing (CANNOT_PARSE_NUMBER)`: record rejection<br>`text containing (CANNOT_PARSE_UUID)`: record rejection<br>`text containing (CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING)`: record rejection<br>`text containing (CANNOT_PARSE_BOOL)`: record rejection<br>`text containing (CANNOT_PARSE_IPV4)`: record rejection<br>`text containing (CANNOT_PARSE_IPV6)`: record rejection<br>`text containing (CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN)`: record rejection<br>`text containing (TOO_LARGE_STRING_SIZE)`: record rejection<br>`text containing (VIOLATED_CONSTRAINT)`: record rejection<br>`text containing 413 Payload Too Large`: record rejection<br>`text containing 413 Request Entity Too Large`: record rejection<br>`text containing (AUTHENTICATION_FAILED)`: misconfigured<br>`text containing (REQUIRED_PASSWORD)`: misconfigured<br>`text containing (ACCESS_DENIED)`: misconfigured<br>`text containing (READONLY)`: misconfigured<br>`text containing (UNKNOWN_DATABASE)`: misconfigured<br>`text containing (UNKNOWN_TABLE)`: misconfigured<br>`text containing (NO_SUCH_COLUMN_IN_TABLE)`: misconfigured<br>`text containing (INCORRECT_DATA)`: transient<br>`text containing (TYPE_MISMATCH)`: transient |
| Buffers | `encoded_rows` (not measured, owned by operation): the rows of one write, encoded whole in the insert's format before the first insert that carries them is sent: set by MAX BATCH SIZE of the emitter's FLUSH, which counts the rows before they are encoded; FLUSH IMMEDIATE sends a write of any size; when full, holds back what fills it |
| Network waits | room to run a request when the client sets MAX REQUESTS: unbounded<br>an insert: connection, TLS, upload and the response: `timeout_ms`; required<br>the table's column description, a DESCRIBE TABLE query: connection, TLS and the response: `timeout_ms`; required |
| Driver limits | None declared. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |
| VALUES held at the top level | `BOOL`: Bool; every value<br>`U8`: UInt8; every value<br>`I8`: Int8; every value<br>`U16`: UInt16; every value<br>`I16`: Int16; every value<br>`U32`: UInt32; every value<br>`I32`: Int32; every value<br>`U64`: UInt64; every value<br>`I64`: Int64; every value<br>`F32`: Float32, including NaN and infinities; every value<br>`F64`: Float64, including NaN and infinities; every value<br>`STRING`: UTF-8 bytes in String; every value<br>`BYTES`: raw octets in String; every value<br>`DATETIME`: DateTime64, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no ClickHouse column holds a DURATION losslessly<br>`DECIMAL`: Decimal(P, S); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |
| VALUES held in a list (ClickHouse Array) | `BOOL`: Bool; every value<br>`U8`: UInt8; every value<br>`I8`: Int8; every value<br>`U16`: UInt16; every value<br>`I16`: Int16; every value<br>`U32`: UInt32; every value<br>`I32`: Int32; every value<br>`U64`: UInt64; every value<br>`I64`: Int64; every value<br>`F32`: Float32, including NaN and infinities; every value<br>`F64`: Float64, including NaN and infinities; every value<br>`STRING`: UTF-8 bytes in String; every value<br>`BYTES`: raw octets in String; every value<br>`DATETIME`: DateTime64, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no ClickHouse column holds a DURATION losslessly<br>`DECIMAL`: Decimal(P, S); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |

See the [CLICKHOUSE TABLE capability and mirror reference](connector-capabilities.md#clickhouse-table-emit).
<!-- connector-matrix:emit-clickhouse-table:end -->

```plexus
CREATE CLICKHOUSE TABLE EMITTER to_ch
  FROM notifications
  TO clickhouse_client TABLE 'my_table'
  MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND VALUES {
    "clickhouse_user_id" = input.user_id,
    "clickhouse_now" = NOW(),
    "clickhouse_action" = LOWER(input.action)
  } BATCH MAX MESSAGES 500 MAX SIZE 8MiB
  FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

ClickHouse clients use the HTTP endpoint:

```plexus
CREATE CLICKHOUSE CLIENT ch MAX REQUESTS 4
  CONFIG {
    addr = 'http://127.0.0.1:8123',
    user = 'default',
    password = 'nervix',
    timeout_ms = 5000
  };
```

`'addr'` and a positive `'timeout_ms'` are required. Optional keys are `'user'`, `'password'`,
`'database'`, `'tls_ca_file'`, `'tls_cert_file'`, `'tls_key_file'`, `'tcp_keepalive_ms'`, and
`'pool_idle_timeout_ms'`; unknown keys are refused.
The timeout bounds both sending an insert body and waiting for ClickHouse to finish the insert and
return its result. When `MAX REQUESTS` is set, the timeout starts after the insert gets one of the
named client's [request places](database-client-pools.md#limiting-active-requests) on its node.

`'addr'` is the `http` or `https` URL of ClickHouse's HTTP interface. Every insert goes to its host,
port and path with a query string the client composes itself: the `INSERT` statement, `'database'`
when it is set, and `decompress=1`. A query string written in `'addr'` is not sent. ClickHouse
authenticates each insert by `'user'` and `'password'`, which the client sends as the
`X-ClickHouse-User` and `X-ClickHouse-Key` request headers; without `'user'`, ClickHouse applies its
`default` user. `'database'` names the database of a one-part `TABLE`; a two-part `TABLE` names its
own.

An `https` address requires `'tls_ca_file'` pointing to mounted trust material. An `http` address
refuses all three TLS file keys. The certificates in `'tls_ca_file'` are added to the bundled public
roots and the node's own trust store; they do not replace them. A client certificate and key must be
supplied together, as PEM files in `'tls_cert_file'` and `'tls_key_file'`. The client presents that
certificate whenever the server's TLS handshake asks for one, for a server that verifies client
certificates. The certificate identifies the connection, not the user: the client never sends
ClickHouse's `X-ClickHouse-SSL-Certificate-Auth` header, so ClickHouse does not authenticate the user
by the certificate, and a ClickHouse user identified with `ssl_certificate` cannot insert through a
ClickHouse client.

`tcp_keepalive_ms` sets the TCP idle interval before keep-alive probes begin; its declared default
is 60000 milliseconds. `pool_idle_timeout_ms` limits how long an unused HTTP connection may be
reused; its declared default is 2000 milliseconds. The pool idle timeout requires positive,
schedulable whole milliseconds. TCP keep-alive requires whole seconds from 1 through 32767,
expressed in milliseconds, matching the socket's precision and supported range. Set the pool idle
timeout below the server's `keep_alive_timeout`, and set TCP keep-alive below an intervening NAT or
load balancer's idle limit. These settings apply to HTTP
and HTTPS. They govern connection reuse and probing; `timeout_ms` bounds each insert.

A ClickHouse client takes no `POOL SIZE` clause, and no declared bound limits its connections. Each
running ClickHouse emitter builds its own HTTP client from the client's configuration, so separate
emitters of one client never share a connection. An emitter sends one insert at a time and uses one
connection while the insert waits for its answer. The connection then stays open for the emitter's
next insert until it has been idle for `pool_idle_timeout_ms`, and closes after that; the client
keeps idle connections without a count limit. The database clients that declare a bounded pool are
described in [Database client pools](./database-client-pools.md).

`DESCRIBE CLIENT ch` reports the configured keys and effective declared defaults, marking an
omitted default with `(default)` and redacting confidential values. `SHOW CREATE CLIENT ch`
preserves authored configuration, with secrets redacted.

The client resolves the host in `addr` through the node's asynchronous resolver for each new
connection and tries the answers in order; a literal IPv4 or IPv6 address is dialled as written.
Every request keeps `addr` as its authority, and over HTTPS the server certificate must name that
host, whichever address accepted the connection. The connection, lookup included, is made while the
insert waits for its result, so `timeout_ms` bounds it too. A missing name, a silent name server or
an unreachable answer fails before any rows can be sent. The emitter keeps them pending and
retries on its `RETRY POLICY`. A pooled connection stays in use when its host's answer changes, and
the next connection resolves again.

ClickHouse requires the [batching clause](#batching). Nervix writes each insert as
`INSERT INTO <table> (<columns>) FORMAT RowBinaryWithNamesAndTypes`. The body starts with the names
and ClickHouse types of the mapped columns in `VALUES` order, followed by one binary row per record.
ClickHouse checks the header against the table. Each insert carries at most `MAX MESSAGES` rows,
and `MAX SIZE` counts the complete body, including the header. Each successful insert acknowledges
its rows.
[Database writes](#database-writes) describes how the emitter divides a flush. If an insert with
just one row still exceeds `MAX SIZE`, Nervix rejects that row before sending it. The diagnostic
names the measured size, for example `CLICKHOUSE TABLE RowBinaryWithNamesAndTypes body of one row
measures 1219 bytes, above MAX SIZE 600B`.
The ClickHouse driver compresses each insert body with its fixed LZ4 default, in ClickHouse's
compressed-block format. `decompress=1` tells the server to decompress it. `MAX SIZE` measures the
body before compression.

Every ClickHouse table emitter must write [`ON LOST IN FLIGHT`](#lost-in-flight) after its retry
policy. If the HTTP client starts uploading an insert and then the connection breaks or
`timeout_ms` expires without a result, ClickHouse may have saved some or all of the rows. The
action applies to every row in that insert, because Nervix cannot tell which ones ClickHouse kept.

- `RESEND` retries the rows. Any rows already stored may appear twice.
- `ASSUME DELIVERED` acknowledges the rows. Any rows ClickHouse missed are lost.
- `FAIL` sends each row to the emitter's error arms as `unavailable` during `publish`, with no
  external code.

The action leaves earlier answered inserts and later unsent rows alone. Change it with
`ALTER CLICKHOUSE TABLE EMITTER <name> SET ON LOST IN FLIGHT <action>`.

`TABLE` names preserve their case and contain one part (`'Orders'`) or two nonempty dot-separated
parts (`'sales.Orders'`). Nervix quotes each part separately when sending the insert. The emitter
refuses a third part or an empty part when it validates the statement.

The [ClickHouse capability reference](connector-capabilities.md#clickhouse-table-emit) lists the
native encodings under **VALUES held at the top level** and **VALUES held in a list**. For example,
`U64` can use the full `UInt64` range, and `BYTES` can store a zero byte in a ClickHouse `String`
column. `ARRAY<T>` and `VEC<T>` use native ClickHouse arrays and apply the element rules at every
depth. The emitter checks [decimal values](#decimal-columns) against the destination column's
precision and scale. It refuses `DURATION` mappings at `CREATE` and `ALTER`.

Use a ClickHouse `Nullable` type where the destination should store nulls, including
`Array(Nullable(String))` for an array with optional strings. The emitter checks that each value
fits its destination. For example, a negative number cannot be written into an unsigned integer
column, and a timestamp with nanosecond digits must fit the destination's declared precision.
The row follows the emitter's validation error arms, with the affected field identified.

To write text such as `"41"` into a `UInt32` column, convert the value in the Plexus mapping with
an expression such as `PARSE::<U32>(input.code)`. Sending the text directly raises a validation error
such as `CLICKHOUSE TABLE VALUES column 'code': requires an explicit conversion from Utf8 to
UInt32`, whose affected field is `clickhouse.code`; the message never quotes the value.
The emitter refuses inferred Arrow types outside the supported domain before it starts. Those
include null-only, decimal, structured and dictionary values, large strings and binaries,
timestamps of other units, and lists of refused element types. Each `VALUES` target column name
appears once. ClickHouse declares only `MODE ACK`; `ON CONFLICT`, per-record header writes, and an
envelope are unavailable.

For a failed insert, the emitter searches the response for entries in the **External outcomes** row
of the [ClickHouse capability reference](connector-capabilities.md#clickhouse-table-emit). The
match that appears last in the response decides the outcome. ClickHouse puts its exception name
in parentheses after the message, which can quote a row containing text that matches another entry.

| Response | What the emitter does |
| --- | --- |
| A declared record refusal such as `(VIOLATED_CONSTRAINT)` | Retries a multi-row insert one row at a time. A row refused with an exception on its own follows the error arms as `refused`, with the exception name in `error.external_code` and a message such as `CLICKHOUSE rejected record with VIOLATED_CONSTRAINT`. |
| `413 Payload Too Large` or `413 Request Entity Too Large` | Uses the same one-row isolation. A row whose separate insert is still too large follows the error arms as `destination_limit`. Its message is `CLICKHOUSE rejected record with PAYLOAD_TOO_LARGE` and `error.external_code` is null. |
| A declared misconfiguration such as `(ACCESS_DENIED)` | Keeps the rows pending and shows the exception in `DESCRIBE EMITTER`, for example `misconfigured: CLICKHOUSE insert request failed with ACCESS_DENIED`. Retries start at `BACKOFF` and grow to the retry policy's `MAX`. |
| A declared transient exception such as `(TYPE_MISMATCH)`, or a response that matches no entry | Keeps the rows pending and retries them according to `RETRY POLICY`. |

ClickHouse can answer `REQUIRED_PASSWORD` for a wrong password on its `default` user. If the
connection breaks or times out after upload begins and before an answer arrives, the emitter
applies [`ON LOST IN FLIGHT`](#lost-in-flight).

The insert names every mapped column, so ClickHouse refuses a missing `VALUES` column with
`NO_SUCH_COLUMN_IN_TABLE`. Before its first insert, the emitter reads the table's column types with
`DESCRIBE TABLE`. It refreshes those types after a schema-related refusal. The read stays within
`timeout_ms` and takes a place under the client's `MAX REQUESTS` like an insert. The account's
`INSERT` grant on the table lets it read the description. A missing table shows as
`misconfigured: table '<name>' does not exist`, and the emitter writes once the operator creates it.

### BigQuery

<!-- connector-matrix:emit-bigquery-table:start -->
```plexus,ignore
CREATE BIGQUERY TABLE EMITTER <name>
  FROM <relay>
  TO <client> TABLE 'Readings'
    MODE <mode>
    VALUES { '<field>' = <expression>, ... }
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | BIGQUERY client |
| Locator and validation rule | TABLE 'Readings' (bigquery_table) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | BigQuery gRPC status, Google REST error reason or Storage Write row error code: canonical Google reason, gRPC status name or Storage Write row error code; for example `FIELDS_ERROR` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `text containing FIELDS_ERROR`: record rejection<br>`text containing ROW_ERROR_CODE_UNSPECIFIED`: record rejection<br>`text containing INVALID_VALUE`: record rejection<br>`text containing PAYLOAD_TOO_LARGE`: record rejection<br>`text containing UNAUTHENTICATED`: misconfigured<br>`text containing PERMISSION_DENIED`: misconfigured<br>`text containing NOT_FOUND`: misconfigured<br>`text containing FAILED_PRECONDITION`: misconfigured<br>`text containing SCHEMA_MISMATCH`: misconfigured<br>`text containing authError`: misconfigured<br>`text containing accessDenied`: misconfigured<br>`text containing forbidden`: misconfigured<br>`text containing billingNotEnabled`: misconfigured<br>`text containing notFound`: misconfigured<br>`text containing RESOURCE_EXHAUSTED`: transient<br>`text containing UNAVAILABLE`: transient<br>`text containing DEADLINE_EXCEEDED`: transient<br>`text containing ABORTED`: transient<br>`text containing INTERNAL`: transient<br>`text containing rateLimitExceeded`: transient<br>`text containing userRateLimitExceeded`: transient<br>`text containing quotaExceeded`: transient<br>`text containing backendError`: transient<br>`text containing internalError`: transient |
| Buffers | `append_request` (measured by itself, owned by operation): serialized proto2 row allocations while sizing, packing and sending an AppendRows request, including the rows held in the outbound stream channel: set by BATCH MAX SIZE for one request, up to 19999999 bytes, within the limit at most 2 requests queued for AppendRows; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): BigQuery response bytes admitted by HTTP/2 flow control before the gRPC or REST client consumes them: at most 262144 bytes, within the limit at most 524288 bytes; when full, holds back what fills it<br>`grpc_response` (not measured, owned by operation): a decoded Storage Write API AppendRowsResponse, bounded by the gRPC client's max decoding message size: at most 4194304 bytes; when full, fails the publish for the host to retry<br>`table_metadata` (not measured, owned by operation): a REST tables.get metadata response read while verifying the destination table: at most 4194304 bytes; when full, fails the publish for the host to retry<br>`sign_in_reply` (holds no data in memory, owned by operation): a reply of Google's metadata server or IAM service, read while a client that names workload_service_account signs in; the token of the machine's own identity is forgotten when the sign-in ends: at most 16384 bytes; when full, fails the publish for the host to retry<br>`sign_in_token` (holds no data in memory, owned by client pool): the access token of the client's workload_service_account, no longer than the reply it came in, which the client's emitters on a node share until it is renewed: at most 16384 bytes; when full, fails the publish for the host to retry |
| Network waits | a client place under the required MAX REQUESTS ceiling: unbounded<br>DNS resolution, TCP connect and TLS handshake for REST and gRPC endpoints, and for each Google service a client that names workload_service_account signs in at: `connect_timeout_ms`; required<br>one sign-in as the client's workload_service_account, its own or the one another emitter of the client is carrying out: the answers of Google's metadata server and IAM service together: `timeout_ms`; required<br>one Storage Write API AppendRows attempt or tables.get metadata verification: `timeout_ms`; required |
| Driver limits | None declared. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |
| VALUES held at the top level | `BOOL`: BOOL; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`: INT64; every value<br>`U64`: NUMERIC (scale-zero decimal digits, no floating-point step); every value<br>`I64`: INT64; every value<br>`F32`: refused when the statement is created: BigQuery has no 32-bit float column; cast explicitly to F64<br>`F64`: FLOAT64; exact finite values, subnormals and infinities; negative zero and NaN are refused<br>`STRING`: STRING; every value<br>`BYTES`: BYTES; every value<br>`DATETIME`: TIMESTAMP; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BigQuery column holds a DURATION losslessly<br>`DECIMAL`: NUMERIC or BIGNUMERIC (checked against column precision and scale); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |
| VALUES held in a list (BigQuery REPEATED field (or STRUCT&lt;items ARRAY&lt;...&gt;&gt; for optional and nested lists)) | `BOOL`: BOOL; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`: INT64; every value<br>`U64`: NUMERIC (scale-zero decimal digits, no floating-point step); every value<br>`I64`: INT64; every value<br>`F32`: refused when the statement is created: BigQuery has no 32-bit float column; cast explicitly to F64<br>`F64`: FLOAT64; exact finite values, subnormals and infinities; negative zero and NaN are refused<br>`STRING`: STRING; every value<br>`BYTES`: BYTES; every value<br>`DATETIME`: TIMESTAMP; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BigQuery column holds a DURATION losslessly<br>`DECIMAL`: NUMERIC or BIGNUMERIC (checked against column precision and scale); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |

See the [BIGQUERY TABLE capability and mirror reference](connector-capabilities.md#bigquery-table-emit).
<!-- connector-matrix:emit-bigquery-table:end -->

Use a BigQuery table emitter to add one row for each record to an existing BigQuery table. It only
appends: it never creates, alters, updates or deletes anything.

```plexus
CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
  CONFIG {
    endpoint = 'https://bigquery.googleapis.com',
    project = 'nervix-test',
    dataset = 'lab',
    workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com',
    connect_timeout_ms = 5000
  }
  EMITTER {
    write_endpoint = 'https://bigquerystorage.googleapis.com',
    timeout_ms = 30000
  };

CREATE BIGQUERY TABLE EMITTER archive_readings
  FROM readings
  ATTACHED
  TO readings_writer TABLE 'Readings'
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    VALUES {
      'device_id' = input.device_id,
      'temperature' = input.temperature
    }
  BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
  FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

These nodes run on Google Cloud, so the client needs no secret: Nervix signs in as the named service
account and renews its access by itself. [Signing in to BigQuery](#signing-in-to-bigquery) describes
this and the other way, a token from a file.

BigQuery clients always require `MAX REQUESTS <positive count>` and an `EMITTER` block with
`write_endpoint` and `timeout_ms`. Common `CONFIG` keys are `endpoint` (HTTPS origin of the
BigQuery REST API), `project`, `dataset`, `connect_timeout_ms` and exactly one of
`workload_service_account` and `token_file`. A client with `token_file` may also name an optional
mounted `tls_ca_file` for a private trust root. Both `endpoint` and `write_endpoint` must be HTTPS
origins with no userinfo, path, query or fragment; Nervix never follows redirects or `selfLink` URLs
with credentials.

The emitter writes only through the Storage Write API `_default` stream
(`projects/{project}/datasets/{dataset}/tables/{table}/streams/_default`) using direct Arrow-to-proto2
encoding with a self-contained `DescriptorProto`, regional `x-goog-request-params` routing
metadata, node DNS resolution, and verified HTTP/2 TLS under the node's outward TLS policy. On
resume, reconnect, schema mismatch, or after a confirmed response carrying `updated_schema`, the
emitter performs a read-only `tables.get` check (`bigquery.tables.get`) verifying the table kind,
case-insensitive column names, modes, lengths, decimal precision/scale, nested `RECORD`/`STRUCT`
depth (at most 15 levels), and omission rules for unmapped columns. Appends require
`bigquery.tables.updateData` on the target table.

Every append respects both `BATCH` limits and the Storage Write API's strict less-than-20-MB
(`19,999,999` byte) protobuf bound, counting the complete first `AppendRowsRequest` (including
`write_stream`, `writer_schema`, tags, nested lengths and row envelopes) so any reconnect can repeat
it intact. A singleton exceeding `MAX SIZE` is rejected as an `encode` `limit` error before send; a
singleton within `MAX SIZE` exceeding `19,999,999` bytes is rejected as a `publish`
`destination_limit` error before send.

Mapped `VALUES` follow BigQuery's exact type and list contract:

- `BOOL`, `STRING`, `BYTES`, and `F64` map to `BOOL`, `STRING`, `BYTES`, and `FLOAT64`. `F32` and
  `DURATION` are refused at `CREATE` and `ALTER`. On `F64`, `-0.0` and `NaN` are refused per row;
  exact finite values, subnormals, `+0.0`, and `±inf` are preserved.
- `DATETIME` maps to microsecond `TIMESTAMP` (sub-microsecond values are refused per row; civil
  BigQuery `DATETIME` is rejected as incompatible).
- Signed integers and unsigned integers through `U32` map to `INT64`. `U64` maps to scale-zero
  `NUMERIC` via exact base-ten protobuf string encoding with no floating-point step. `DECIMAL`
  maps to `NUMERIC` or `BIGNUMERIC` with zero rounding or truncation.
- A required `VEC<T>` or `ARRAY<T, n>` maps to a `REPEATED` column (with exact fixed length `n`
  checked per row). Because GoogleSQL cannot directly nest arrays or distinguish a null array from
  an empty one, an optional top-level list and every list nested inside another list map to a
  `STRUCT<items ARRAY<...>>` (`NULL` record means absent; present record with zero items means
  present and empty). Every list element is required at every depth.

The domain memory report counts the serialized row allocations while the emitter sizes, packs and
sends each `AppendRows` request. Each request uses the smaller of `BATCH MAX SIZE` and 19,999,999
bytes. The outbound channel holds at most two requests per stream. The HTTP/2 receive windows are
256 KiB per stream and 512 KiB per connection, and the gRPC reply and REST table metadata each have
a 4 MiB limit per response. The report shows those receive limits with unknown resident byte counts.
A client that signs in as a service account also keeps one token on each node, and reads each answer
of Google's sign-in services into at most 16 KiB. The report names both as buffers that hold no
records.

BigQuery accepts or rejects each `AppendRows` request as a whole. On a structured rejection with
valid `row_errors` proving zero rows were accepted, Nervix rejects only the identified rows with
their Google error code in `error.external_code` and reoffers unaffected rows in order as a new
write. Malformed indices, service errors, or schema failures never manufacture rejected rows. When
no answer to an append arrives, because the connection breaks or `timeout_ms` passes, Nervix
preserves the exact write membership and evaluated Arrow columns, counts the unresolved rows in
`nervix_emitter_records_unanswered_total`, and retries that exact write unchanged before any newly
arriving row; because `_default` streams have no deduplication token, retrying an uncertain write
can store a duplicate copy. A sign-in that fails sends nothing to BigQuery, so it leaves no write
uncertain.

For ClickHouse, Postgres, and MySQL, a failed multi-row insert is classified first as record-specific
or infrastructure-wide. Failures that leave rows pending retry with backpressure. A record-specific
failure is isolated by re-executing the insert one record at a time so healthy rows land and only
poison rows follow the error arms. Postgres and MySQL re-execute them on the connection the failed insert
already holds, so isolation does not wait for the client's pool again, as [Database client
pools](./database-client-pools.md#borrowing-and-waiting) describes. Isolation can reapply rows from
the failed insert; use the emitter's idempotent write facilities where available. Dividing a flush
into inserts also means one flush is not an atomic database transaction. For a rejected row, the
error names a safe ClickHouse error name, Postgres SQLSTATE, or MySQL SQLSTATE and code, and carries
it as [`error.external_code`](#the-outside-systems-code): the ClickHouse exception name, such as
`VIOLATED_CONSTRAINT`, the SQLSTATE, such as `23514`, or the MySQL error number with its SQLSTATE,
such as `3819 (HY000)`. Destination response text can quote a bound value, so it is not included in
diagnostics. Connection and pool failures retain their causes for diagnosing a retry.

#### Signing in to BigQuery

A BigQuery client signs in in exactly one of two ways. `CREATE` and `ALTER` refuse a client with both
settings or with neither.

| Setting | Use it | Who renews the access |
| --- | --- | --- |
| `workload_service_account` | On nodes that run on Google Cloud | Nervix, by itself |
| `token_file` | Anywhere | You: upload a new token before the current one expires, usually every hour |

`ALTER` can't remove a setting, so a client can't change from one way to the other. Create a second
client and a second emitter instead.

##### As a service account on Google Cloud

Google gives each of its machines an identity of its own. Nervix uses it in two steps:

1. The node asks the metadata server, a Google service that answers only on that machine, for a token
   of the machine's own identity.
2. With that token, the node asks Google's IAM service for a token of the service account that
   `workload_service_account` names.

Only the second token goes to BigQuery. By default, Google lets it last one hour. The first token
goes to Google's IAM service and nowhere else.

Four things have to be in place:

- **Each node has an identity at Google.** On Compute Engine, attach a service account to the VM and
  give the VM the [access
  scope](https://cloud.google.com/compute/docs/access/service-accounts)
  `https://www.googleapis.com/auth/cloud-platform`. On Google Kubernetes Engine, turn on [Workload
  Identity Federation for
  GKE](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity). The identity is
  then the one of the Kubernetes service account that the Nervix pods use.
- **That identity may act as the service account.** Give it the role
  `roles/iam.serviceAccountTokenCreator` on the service account, or a role of your own with the
  permission `iam.serviceAccounts.getAccessToken`. Also [turn
  on](https://cloud.google.com/iam/docs/create-short-lived-credentials-direct) the IAM Service
  Account Credentials API, `iamcredentials.googleapis.com`.
- **The service account may use the table.** It needs the permissions `bigquery.tables.get` and
  `bigquery.tables.updateData` on it.
- **The node reaches Google's services.** These are `metadata.google.internal` over plain HTTP on
  port 80, `iamcredentials.googleapis.com` over HTTPS, and the two addresses the client names. The
  node looks these names up through [its own resolver](./name-resolution.md). On Google Kubernetes
  Engine, a network policy must [allow the way to the metadata
  server](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity).

**Every node that can run the emitter needs all four**, not only the one that runs it now. An emitter
can move at any time, for example because its node fails. If the new node's identity may not act as
the service account, the rows wait there.

`DESCRIBE EMITTER` says which step Google refused. For a missing permission to act as the service
account, its `misconfigured:` line begins with `access to service account
'writer@nervix-test.iam.gserviceaccount.com' was refused`. If the service account itself may not
write to the table, the line names the table or the append instead. Repair the permission, and the
emitter goes on by itself at its next retry. No row is lost meanwhile. If Google's services don't
answer, answer too late or ask for fewer requests, the line is `transient error:`, and the emitter
tries again on its retry policy.

**When Nervix asks for a token.** An emitter needs one when it checks its table and when it has rows
to write. All emitters of a client on a node share one token and one sign-in at a time. Google's own
libraries renew a token once less than 3 minutes and 45 seconds of it are left, and Nervix does the
same: the next write then waits for a new token. Nothing is renewed in the background, so a client
without work asks Google for nothing. If BigQuery refuses a token earlier, for example because
someone revoked it, the emitter asks for a new one before its next attempt. Nervix reads the expiry
with the node's clock, so keep that clock synchronized.

**Deadlines and places.** One sign-in, both steps together, may take `timeout_ms`, and the request
that follows it has its own `timeout_ms`. `connect_timeout_ms` bounds opening a connection to either
service. The emitter holds one of the client's `MAX REQUESTS` places while it signs in, so the limit
also covers sign-in requests. Waiting for a place counts in none of these deadlines.

**Where the tokens can go.** `endpoint` and `write_endpoint` must be Google's own addresses:
`https://bigquery.googleapis.com` and `https://bigquerystorage.googleapis.com`, or those of one
location, such as `https://bigquery.europe-west3.rep.googleapis.com` and
`https://bigquerystorage.europe-west3.rep.googleapis.com`. The client can't name a `tls_ca_file`.
Nervix reads neither `GOOGLE_APPLICATION_CREDENTIALS` nor the login of the `gcloud` tool, sends no
sign-in request through a proxy, follows no redirect, and never tries another identity after a
failure. It asks for the service account's token with two scopes only:
`https://www.googleapis.com/auth/bigquery.insertdata` and
`https://www.googleapis.com/auth/bigquery.readonly`. Tokens stay in the node's memory: no log, at any
level, and no error, metric, inspection or
[backup](backup-and-restore.md#protecting-secret-material-in-archives) holds one.

**Changing the service account.** Name the new one in an `ALTER`. It pauses the domain until the
writes under way have ended, and the next write signs in as the new account.

```plexus
ALTER BIGQUERY CLIENT readings_writer
  SET CONFIG { workload_service_account = 'archive@nervix-test.iam.gserviceaccount.com' };
```

A write that Google refuses doesn't end before the permission is repaired, so it holds up the
`ALTER`. After `DOMAIN_DRAIN_TIMEOUT`, 30 seconds by default, the `ALTER` fails with `timed out
draining domain`. Nothing has changed then: the client keeps its service account, and the rows keep
waiting. Repair the permission at Google first, then change the account. If the permission can't come
back, stop the domain, change the client and start the domain again. The stop cuts the waiting rows
and [says how many](./domains-and-time.md#stopping-a-domain) there were. A source that waits for
acknowledgements sends them again, and a source with `MODE NO ACK` doesn't.

[Sign-in attempts](./metrics-and-observability.md#sign-in-attempts) counts both steps and how long
they take. Nervix's own tests sign in to local stand-ins that follow Google's documentation, and not
to Google itself.

##### With a token from a file

`token_file` names a confidential file with an OAuth access token, in the resource the client mounts.
Use it where the nodes have no identity at Google, or for an address that isn't Google's.

```plexus
CREATE BIGQUERY CLIENT token_writer MAX REQUESTS 4
  MOUNT writer_identity VERSION 1
  CONFIG {
    endpoint = 'https://bigquery.googleapis.com',
    project = 'nervix-test',
    dataset = 'lab',
    token_file = '{{ writer_identity }}/access-token',
    connect_timeout_ms = 5000
  }
  EMITTER {
    write_endpoint = 'https://bigquerystorage.googleapis.com',
    timeout_ms = 30000
  };
```

Renew an access token by uploading a new resource version and running `REBIND RESOURCE`. Because
the client is emitter-only, rebinding its mounted version runs live (`DYNAMIC`): an in-flight or
ambiguous append finishes under its original identity without falling back to another identity,
while buffered appends that were unsent or definitely refused (such as after token expiry) stay
preserved with their acknowledgements and retry under the replacement version without stopping
the graph.

### Elasticsearch

<!-- connector-matrix:emit-elasticsearch-index:start -->
```plexus,ignore
CREATE ELASTICSEARCH INDEX EMITTER <name>
  FROM <relay>
  TO <client> INDEX 'device-readings' PROVISIONED
  [DOCUMENT ID input.event_id]
    MODE <mode>
    ON LOST IN FLIGHT <action>
    VALUES { '<field>' = <expression>, ... }
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | ELASTICSEARCH client |
| Locator and validation rule | INDEX 'device-readings' (elasticsearch_index) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |
| Options in statement order | `PROVISIONED` (required keyword); required<br>`DOCUMENT ID input.event_id` (required STRING expression); optional; omitted when unset |
| Headers | Not offered: The emitter uses the named client's mounted credential. Field mappings contain document data. |
| Connector events | `elasticsearch_create_with_shard_shortfall` |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: DOCUMENT ID supplies create metadata separately from document VALUES. |
| PROPERTIES keys and exact types | Not offered: Document fields belong in VALUES. |
| External code (`error.external_code`) | Elasticsearch error type: the structured error type identifier; for example `version_conflict_engine_exception` |
| ON LOST IN FLIGHT | Required in `MODE ACK`, refused elsewhere; the transfer unit is Elasticsearch documents the HTTP client took for upload and the bulk reply did not settle; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | `text containing version_conflict_engine_exception`: record rejection<br>`text containing content_too_long_exception`: record rejection<br>`text containing request_entity_too_large_exception`: record rejection<br>`text containing document_parsing_exception`: record rejection<br>`text containing mapper_parsing_exception`: record rejection<br>`text containing invalid_index_name_exception`: misconfigured<br>`text containing index_not_found_exception`: misconfigured<br>`text containing resource_not_found_exception`: misconfigured<br>`text containing security_exception`: misconfigured<br>`text containing cluster_block_exception`: misconfigured<br>`text containing strict_dynamic_mapping_exception`: misconfigured<br>`text containing es_rejected_execution_exception`: transient<br>`text containing too_many_requests_exception`: transient<br>`text containing circuit_breaking_exception`: transient<br>`text containing unavailable_shards_exception`: transient |
| Buffers | `bulk_request` (counted with the rest its ingestor or emitter holds, owned by operation): one encoded bulk request and its document positions: set by BATCH MAX SIZE for one request, within the limit set by BATCH MAX MESSAGES for one request; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`bulk_reply` (counted with the rest its ingestor or emitter holds, owned by operation): one bulk reply and its checked item results: at most 16777216 bytes; when full, fails the publish for the host to retry<br>`index_metadata` (counted with the rest its ingestor or emitter holds, owned by operation): one index metadata reply: at most 4194304 bytes; when full, fails the publish for the host to retry |
| Network waits | a place on the named client: unbounded<br>name resolution, connection and TLS negotiation: `connect_timeout_ms`; required<br>the entire metadata or bulk request through the last response byte: `timeout_ms`; required |
| Driver limits | A request holds only as many documents as can fit their verified answers into the 16 MiB reply limit. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |
| VALUES held in a list (Elasticsearch stored JSON arrays) | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |

See the [ELASTICSEARCH INDEX capability and mirror reference](connector-capabilities.md#elasticsearch-index-emit).
<!-- connector-matrix:emit-elasticsearch-index:end -->

Use an Elasticsearch index emitter to save relay records as new documents in an existing index.
Elasticsearch can confirm one document and refuse the next in the same reply. Nervix tracks each
answer independently so a refusal does not repeat a create that already succeeded.

```plexus
CREATE ELASTICSEARCH CLIENT readings_writer MAX REQUESTS 4
  MOUNT writer_identity VERSION 1
  CONFIG {
    endpoint = 'https://search.example.com',
    api_key_file = '{{ writer_identity }}/encoded-api-key',
    connect_timeout_ms = 5000
  }
  EMITTER { timeout_ms = 30000 };

CREATE ELASTICSEARCH INDEX EMITTER save_readings
  FROM readings
  TO readings_writer INDEX 'readings' PROVISIONED
    DOCUMENT ID input.event_id
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND
    VALUES { 'device' = input.device, 'value' = input.value, 'tags' = input.tags }
  BATCH MAX MESSAGES 500 MAX SIZE 512KiB
  FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

Create and map one open, ordinary index before starting the emitter. Give the writer only
`create_doc` and `view_index_metadata` on its destination. Use a dedicated identity and named
client for each use. The same settings work for an index or a [data stream](#elasticsearch-data-streams).
The client sends its credential only to the verified HTTPS origin in `endpoint`. For a private
service, mount the trust anchor and add `tls_ca_file` to `CONFIG`. The CA bundle can hold up to 1 MiB.

Choose one way to sign in. Each credential file comes from the pinned resource declared in
`MOUNT`, can hold up to 4 KiB including its line ending, and may end in one LF or CRLF.

| Sign-in method | CONFIG settings | Credential file |
| --- | --- | --- |
| Scoped Elasticsearch API key | `api_key_file` | Standard Base64 of the key ID, a colon, and the key secret |
| Dedicated Elasticsearch user | `username` and `password_file` | One nonempty UTF-8 password without control characters. Spaces and colons are preserved. |
| Externally issued bearer token | `bearer_token_file` | The token alone, as one nonempty line of visible ASCII without spaces |

Write a Basic authentication username as a nonempty UTF-8 value of at most 4 KiB with no colon
or control characters. The file holds the password itself. For bearer authentication, issue and
renew tokens outside Nervix. A denied grant or expired token appears as destination
misconfiguration on the emitter. Nervix backs off while the destination refuses writes.

```plexus
CREATE ELASTICSEARCH CLIENT readings_user MAX REQUESTS 4
  MOUNT writer_identity VERSION 1
  CONFIG {
    endpoint = 'https://search.example.com',
    username = 'readings_writer',
    password_file = '{{ writer_identity }}/password',
    connect_timeout_ms = 5000
  }
  EMITTER { timeout_ms = 30000 };

CREATE ELASTICSEARCH CLIENT readings_token MAX REQUESTS 4
  MOUNT writer_token VERSION 2
  CONFIG {
    endpoint = 'https://search.example.com',
    bearer_token_file = '{{ writer_token }}/access-token',
    connect_timeout_ms = 5000
  }
  EMITTER { timeout_ms = 30000 };
```

To rotate a mounted credential, upload the replacement as a new version and rebind the client.
Nervix validates the replacement file before switching. A malformed file leaves the previous
binding and pending writes intact. The emitter switches credentials while the graph runs
(`DYNAMIC`). A request in progress settles under the credential it started with, using the
configured `ON LOST IN FLIGHT` action if its reply is lost. Unsent writes and writes the server
definitely refused, including HTTP 401 or 403, remain buffered with their acknowledgements and
retry under the new credential. Rotation never resends a confirmed create.

```plexus
REBIND RESOURCE writer_token TO VERSION 3 FOR CLIENT readings_token;
```

Client inspection redacts credential file settings. [Resource-inclusive backups](./backup-and-restore.md)
contain the credential files, including old versions that are still in the archive. Restrict
access to the resource and archive, store the archive encrypted, and restore it only into a trusted
cluster. Check the restored binding and replace any expired credential before starting the graph.
Revoke obsolete credentials at their issuer when every client has switched, and retire archive
copies that held them under your retention policy.

`MAX REQUESTS` limits concurrent requests from this named client on each Nervix node.
`connect_timeout_ms` covers DNS, connecting and TLS. `timeout_ms` covers sending the request and
receiving its complete answer, after admission. A missing index, denied grant or incompatible
mapping is visible on the emitter. Repair the destination so the emitter can retry pending work.

Use a required `STRING` for an explicit `DOCUMENT ID`. It must be 1 to 512 UTF-8 bytes, and a
sensitive expression needs explicit `leak_sensitive`. Elasticsearch chooses an ID for each
create when the clause is omitted. A create with an existing ID refuses that document even after
a lost answer, since the conflict cannot prove who created it. Use `SET DOCUMENT ID <expression>`
or `DROP DOCUMENT ID` in a kinded `ALTER ELASTICSEARCH INDEX EMITTER` to change this choice.

`VALUES` names literal, provisioned fields and excludes the reserved `_id`. Keep original
`_source`, with its fields included, and avoid ingest pipelines and custom routing. The encoder
keeps lists as arrays and preserves order, repetitions, dimensions, nulls and empty lists.
`BOOL` uses `boolean`. Strings use `keyword` or `text`, and `BYTES` uses `binary` with
standard padded Base64. `I8` uses `byte`, `I16` and `U8` use `short`, `I32` and `U16` use
`integer`, `I64` and `U32` use `long`, and `U64` uses `unsigned_long`. Finite `F32` and
`F64` use `float` and `double` and preserve signed zero. A `DATETIME` uses `date_nanos` for
nonnegative nanoseconds or `date` for exact milliseconds. For exact decimal text, explicitly cast
to `STRING` and map it to `keyword`. Sort order then follows the text. `DURATION` and `DECIMAL`
have no native exact mapping through this emitter.

A Bulk request sends one `create` action and one document line per record to the configured
index. `BATCH MAX SIZE` counts the exact uncompressed bytes, including each final newline.
Nervix rejects a document that cannot fit alone. It also bounds the number of documents in each
request so their replies can fit its 16 MiB response budget. It retries only unapplied records
after a known transient refusal. A confirmed create settles even if replicas fall short. Search visibility
depends on Elasticsearch refresh. A real-time lookup by ID can see an accepted document sooner.

With `ATTACHED`, Nervix holds upstream acknowledgements until settlement. `DETACHED` answers
when the record fans out and applies the same delivery rules in the background. If the reply
breaks, verified results still settle and only offered documents with unknown results use the
configured loss action. `RESEND` can repeat an applied document with a server-generated ID.
`ASSUME DELIVERED` can leave an unapplied document missing. `FAIL` reports the uncertainty for
that record.

#### Elasticsearch data streams

Name an existing data stream to send readings to its current write index. Elasticsearch can roll
over to a new index while Nervix is writing. The emitter continues using the same stream name
and checks each document's answer against the stream's backing indices.

<!-- connector-matrix:emit-elasticsearch-data-stream:start -->
```plexus,ignore
CREATE ELASTICSEARCH DATA STREAM EMITTER <name>
  FROM <relay>
  TO <client> DATA STREAM 'device-events' PROVISIONED
  [DOCUMENT ID input.event_id]
    MODE <mode>
    ON LOST IN FLIGHT <action>
    VALUES { '<field>' = <expression>, ... }
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | ELASTICSEARCH client |
| Locator and validation rule | DATA STREAM 'device-events' (elasticsearch_data_stream) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |
| Options in statement order | `PROVISIONED` (required keyword); required<br>`DOCUMENT ID input.event_id` (required STRING expression); optional; omitted when unset |
| Headers | Not offered: The emitter uses the named client's mounted credential. Field mappings contain document data. |
| Connector events | `elasticsearch_create_with_shard_shortfall` |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: DOCUMENT ID supplies create metadata separately from document VALUES. |
| PROPERTIES keys and exact types | Not offered: Document fields belong in VALUES, including the required DATETIME @timestamp. |
| External code (`error.external_code`) | Elasticsearch error type: the structured error type identifier; for example `version_conflict_engine_exception` |
| ON LOST IN FLIGHT | Required in `MODE ACK`, refused elsewhere; the transfer unit is Elasticsearch documents the HTTP client took for upload and the bulk reply did not settle; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |
| External outcomes | `text containing version_conflict_engine_exception`: record rejection<br>`text containing content_too_long_exception`: record rejection<br>`text containing request_entity_too_large_exception`: record rejection<br>`text containing document_parsing_exception`: record rejection<br>`text containing mapper_parsing_exception`: record rejection<br>`text containing invalid_index_name_exception`: misconfigured<br>`text containing index_not_found_exception`: misconfigured<br>`text containing resource_not_found_exception`: misconfigured<br>`text containing security_exception`: misconfigured<br>`text containing cluster_block_exception`: misconfigured<br>`text containing strict_dynamic_mapping_exception`: misconfigured<br>`text containing es_rejected_execution_exception`: transient<br>`text containing too_many_requests_exception`: transient<br>`text containing circuit_breaking_exception`: transient<br>`text containing unavailable_shards_exception`: transient |
| Buffers | `bulk_request` (counted with the rest its ingestor or emitter holds, owned by operation): one encoded bulk request and its document positions: set by BATCH MAX SIZE for one request, within the limit set by BATCH MAX MESSAGES for one request; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`bulk_reply` (counted with the rest its ingestor or emitter holds, owned by operation): one bulk reply and its checked item results: at most 16777216 bytes; when full, fails the publish for the host to retry<br>`index_metadata` (counted with the rest its ingestor or emitter holds, owned by operation): one index metadata reply: at most 4194304 bytes; when full, fails the publish for the host to retry<br>`stream_metadata` (counted with the rest its ingestor or emitter holds, owned by operation): one data stream metadata reply, also while checking a bulk reply across rollover: at most 4194304 bytes; when full, fails the publish for the host to retry |
| Network waits | a place on the named client: unbounded<br>name resolution, connection and TLS negotiation: `connect_timeout_ms`; required<br>the entire metadata or bulk request through the last response byte: `timeout_ms`; required |
| Driver limits | A request holds only as many documents as can fit their verified answers into the 16 MiB reply limit. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |
| VALUES held in a list (Elasticsearch stored JSON arrays) | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |

See the [ELASTICSEARCH DATA STREAM capability and mirror reference](connector-capabilities.md#elasticsearch-data-stream-emit).
<!-- connector-matrix:emit-elasticsearch-data-stream:end -->

```plexus
CREATE ELASTICSEARCH DATA STREAM EMITTER save_events
  FROM readings
  TO readings_writer DATA STREAM 'device-events' PROVISIONED
    DOCUMENT ID input.event_id
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT FAIL
    VALUES { '@timestamp' = input.observed_at, 'value' = input.value }
  BATCH MAX MESSAGES 500 MAX SIZE 512KiB
  FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

Provision one standard data stream with a matching template and stored `_source`. Give the
writer only `view_index_metadata` and `create_doc` on that stream. Nervix checks the current
write index and the declared field mappings using that identity. The emitter requires one exact,
non-null `DATETIME` expression for `'@timestamp'` in `VALUES`. A `date` mapping holds whole
milliseconds. A `date_nanos` mapping holds nanoseconds from the Unix epoch within the Plexus
timestamp range. A reading outside its mapping's domain is rejected separately.
[Elasticsearch data streams](https://www.elastic.co/docs/manage-data/data-store/data-streams)

Nervix submits bulk creates to the stream name. When a reply names a backing index it has not
verified, it checks the stream metadata once for that reply. A change in the write index triggers
a check of its effective mappings before further writes. Keep the mapping contract stable while
the graph runs. Drain before making incompatible template or destination changes. Elasticsearch
can roll over between a metadata check and the write itself.

The memory report shows the configured byte and message limits per bulk request. Each bulk reply
has a 16 MiB limit. Each index or data stream metadata reply has a separate 4 MiB limit. Nervix
accounts for the request, reply, and metadata allocations with the emitter's measured bytes.

Within one backing index, reusing a supplied ID produces a document conflict. The same ID can
appear in two backing indices after rollover. With `ON LOST IN FLIGHT RESEND`, a write that
succeeded before rollover can be written again to the new index if its reply was lost. The option
applies only to transmitted writes that Nervix could not confirm. A confirmed write stays confirmed
across rollover and retention.

### Snowflake

<!-- connector-matrix:emit-snowflake-table:start -->
```plexus,ignore
CREATE SNOWFLAKE TABLE EMITTER <name>
  FROM <relay>
  TO <client> TABLE 'Measurements'
    MODE <mode>
    VALUES { '<field>' = <expression>, ... }
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | SNOWFLAKE client |
| Locator and validation rule | TABLE 'Measurements' (snowflake_table) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Snowflake error code and SQLSTATE, or the HTTP status of a refused request: Snowflake's six-digit code, then the SQLSTATE in parentheses, as Snowflake writes an error, or the three-digit HTTP status of a request it refused without a code; for example `100072 (22000)` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `100072`: record rejection<br>`100078`: record rejection<br>`22001`: record rejection<br>`22003`: record rejection<br>`22007`: record rejection<br>`22008`: record rejection<br>`22018`: record rejection<br>`413`: record rejection<br>`000606`: misconfigured<br>`002003`: misconfigured<br>`002043`: misconfigured<br>`090073`: misconfigured<br>`090105`: misconfigured<br>`090106`: misconfigured<br>`390186`: misconfigured<br>`390201`: misconfigured<br>`class 42`: misconfigured<br>`400`: misconfigured<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`405`: misconfigured<br>`415`: misconfigured<br>`class 57`: transient<br>`429`: transient<br>`500`: transient<br>`503`: transient<br>`504`: transient |
| Buffers | `statement_request` (counted with the rest its ingestor or emitter holds, owned by operation): one statement request while it is sent: the insert's SQL text, its bound values and the statement's context as one JSON document, at most BATCH MAX SIZE bytes: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`statement_answer` (counted with the rest its ingestor or emitter holds, owned by operation): an answer of the SQL API, read as it arrives, including after decompression: at most 8388608 bytes; when full, fails the publish for the host to retry |
| Network waits | room to run a statement within the client's MAX REQUESTS: unbounded<br>a new connection to the account: name resolution, TCP and TLS: `connect_timeout_ms`; required<br>an insert: connection, submission, the status reads of a statement that is still running, and the answer: `timeout_ms`; required<br>each lookup that checks the table: connection, submission, status reads and the answer: `timeout_ms`; required<br>the next status read of a statement that is still running: client key `status_interval_ms`; one interval of it before each status read, within the timeout_ms of the statement it asks about<br>the cancellation of a statement that outlived timeout_ms, and the status reads that learn how it ended: `timeout_ms`; required |
| Driver limits | One statement takes at most 200,000 elements of one list column, counted over all its rows. A batch with more is divided, and a row that alone holds more is refused. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |
| VALUES held at the top level | `BOOL`: BOOLEAN; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`: NUMBER with scale 0; every value<br>`F32`: refused when the statement is created: Snowflake holds every float as a 64-bit one; convert the value to F64 or DECIMAL in VALUES<br>`F64`: FLOAT, including NaN and infinities; every value<br>`STRING`: VARCHAR; every value<br>`BYTES`: BINARY; every value<br>`DATETIME`: TIMESTAMP_LTZ, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no Snowflake column holds a DURATION losslessly<br>`DECIMAL`: NUMBER(P, S); types of up to 38 digits with a scale of up to 37, and of them the values that fit the destination column's precision and scale exactly. CREATE and ALTER refuse wider types. A value that does not fit refuses its row |
| VALUES held in a list (native structured ARRAY, with at most 32 lists inside one another) | `BOOL`: BOOLEAN; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`: NUMBER with scale 0; every value<br>`F32`: refused when the statement is created: Snowflake holds every float as a 64-bit one; convert the value to F64 or DECIMAL in VALUES<br>`F64`: FLOAT, including NaN and infinities; every value<br>`STRING`: VARCHAR; every value<br>`BYTES`: BINARY; every value<br>`DATETIME`: TIMESTAMP_LTZ, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no Snowflake column holds a DURATION losslessly<br>`DECIMAL`: NUMBER(P, S); types of up to 38 digits with a scale of up to 37, and of them the values that fit the destination column's precision and scale exactly. CREATE and ALTER refuse wider types. A value that does not fit refuses its row |

See the [SNOWFLAKE TABLE capability and mirror reference](connector-capabilities.md#snowflake-table-emit).
<!-- connector-matrix:emit-snowflake-table:end -->

Use a Snowflake table emitter to add one row for each record to an existing Snowflake table. Nervix
sends its statements to the [Snowflake SQL
API](https://docs.snowflake.com/en/developer-guide/sql-api/index) over HTTPS. The emitter only
appends: it never creates, alters, updates or deletes anything.

```plexus
CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
  MOUNT writer_identity VERSION 1
  CONFIG {
    endpoint = 'https://example-test.snowflakecomputing.com',
    database = 'LAB', schema = 'PUBLIC', warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER',
    account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER',
    private_key_file = '{{ writer_identity }}/writer.p8',
    connect_timeout_ms = 5000, status_interval_ms = 250
  }
  EMITTER { timeout_ms = 30000 };

CREATE SNOWFLAKE TABLE EMITTER archive_readings
  FROM readings
  TO readings_writer TABLE 'Measurements'
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    VALUES { 'Device' = input.device_id, 'Value' = input.temperature }
  BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
  FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

If device 7 sends 20 °C and then 21 °C, `Measurements` gets two rows. If the connection breaks
before Snowflake answers, the emitter asks about that same insert again. It reports the rows as
delivered only after Snowflake has confirmed them.

#### Preparing Snowflake

Nervix never creates a table, so create it first. Give the role that the client names only what it
needs: `USAGE` on the database, the schema and the warehouse, `INSERT` on the table to add rows, and
`REFERENCES` on the table to read its definition, which lets the role read no data. An
administrator owns public-key registration, role grants, secondary roles and inherited rights;
Nervix never registers keys or changes grants.

```sql
CREATE TABLE LAB.PUBLIC."Measurements" ("Device" NUMBER(19, 0), "Value" NUMBER(6, 2));

GRANT USAGE ON DATABASE LAB TO ROLE READINGS_WRITER;
GRANT USAGE ON SCHEMA LAB.PUBLIC TO ROLE READINGS_WRITER;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE READINGS_WRITER;
GRANT INSERT, REFERENCES ON TABLE LAB.PUBLIC."Measurements" TO ROLE READINGS_WRITER;
```

A Snowflake client uses **exactly one** complete sign-in method — never both and never a partial
combination (including across `ALTER SNOWFLAKE CLIENT`):

1. **Key-pair JWT (`account`, `user`, `private_key_file`) — recommended for service rotation.**
   Register the user's RSA public key in Snowflake (`ALTER USER DEVICE_WRITER SET RSA_PUBLIC_KEY = '...'`)
   and mount the matching **unencrypted PKCS#8 PEM** (`-----BEGIN PRIVATE KEY-----`) RSA private key
   of at least **2048 bits** (at most 16 KiB) inside the resource named by `MOUNT`. Encrypted PEMs,
   PKCS#1 `RSA PRIVATE KEY` blocks, non-RSA keys and keys below 2048 bits are refused offline.
   `account` must be an explicit Snowflake account identifier independent of `endpoint` (so private
   and local origins work): `ORG-ACCOUNT`, `ORG.ACCOUNT` (normalized to uppercase `ORG-ACCOUNT`),
   or a bare account locator — URLs, hostnames, region suffixes and cloud suffixes are refused.
   `user` is normalized to uppercase ASCII without periods, spaces or quotes. Nervix signs a fresh
   short-lived `RS256` JWT on demand for every HTTP call (60-second validity, bounded by Snowflake's
   one-hour maximum) from the node UTC clock, sending `Authorization: Bearer <jwt>` and
   `X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT`. No background timer runs, generated tokens
   are never persisted, and key material is cleared on drop. On failure, Nervix never falls back to
   another authentication method.
2. **Programmatic access token (`token_file`).**
   Issue a [programmatic access
   token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens) restricted to the
   emitter's role (`ALTER USER READINGS_SERVICE ADD PROGRAMMATIC ACCESS TOKEN NERVIX_WRITER
   ROLE_RESTRICTION = 'READINGS_WRITER' DAYS_TO_EXPIRY = 90;`), save the token alone as one line of
   visible ASCII characters (at most 8 KiB, with or without a trailing newline), and mount it via
   `token_file = '{{ writer_identity }}/pat'`. By default Snowflake accepts a service user's token
   only if a network policy admits the addresses your Nervix nodes connect from.

Keep `AUTOCOMMIT` at its default, `TRUE`, for the client's user. [The SQL API needs
it](https://docs.snowflake.com/en/developer-guide/sql-api/intro): with `FALSE`, Snowflake keeps the
rows of an insert only once they are committed, and the emitter sends no `COMMIT`. If your account
turns the setting off, turn it on for this user with
`ALTER USER DEVICE_WRITER SET AUTOCOMMIT = TRUE;`.

Both `private_key_file` and `token_file` must name a file in the resource the client itself mounts
with `MOUNT`, so credentials always come from the resource version the client is pinned to. A
statement never embeds inline private key bytes or token text.

Rotate a signing key (or an expiring token) without interrupting a pending write:

1. Register the next public key in Snowflake alongside the current one (`ALTER USER DEVICE_WRITER SET RSA_PUBLIC_KEY_2 = '...'`), or rotate the access token while both secrets remain valid.
2. Upload the new credential file as a new version of the resource.
3. Rebind the client: `REBIND RESOURCE writer_identity TO VERSION 2 FOR CLIENT readings_writer;`
4. Once `REBIND RESOURCE` returns, retire the previous public key (`UNSET RSA_PUBLIC_KEY` / swap to `RSA_PUBLIC_KEY`) or revoke the old token in Snowflake.

Nervix checks the new files offline before it switches, and leaves the prior client and buffered
writes untouched if they cannot be used. Because the client is emitter-only, rebinding its mounted
version runs live (`DYNAMIC`) without pausing the domain: any in-flight or unsettled insert
finishes under its original identity without changing its request ID, statement body, or
destination before the emitter adopts the new generation. If Snowflake already refuses the old
credential while rows are waiting (and no insert is unsettled in flight), the emitter exposes the
safe typed refusal cause, keeps the buffered rows and their acknowledgements, and delivers them
under the replacement credential as soon as `REBIND RESOURCE` applies, without stopping the graph
or resubmitting from the source. If a grant is missing or the node clock is skewed, repairing the
grant or clock likewise lets the emitter recover on retry.

The client sends credentials only to its own `endpoint` and follows no redirect. Inspection shows
`private_key_file` and `token_file` as `********`, and no log, error, metric or console response
holds the private key, token or generated JWT. A [backup](backup-and-restore.md#protecting-secret-material-in-archives)
that includes resources contains the uploaded credential files, so protect such archives like the
signing key itself.

#### Snowflake client settings

A Snowflake client needs `MAX REQUESTS`, `MOUNT`, `CONFIG` and an `EMITTER` block.

- `MAX REQUESTS` is how many statements the client runs at the same time on each node. An insert and
  a check of the table each take one place until their work with Snowflake has ended. Emitters that
  share the client get places in the order they asked for them.
- `endpoint` is the account's HTTPS address: a host and an optional port, without a path, a user or
  a query. If its certificate comes from an authority of your own, mount that authority's
  certificate and name it in `tls_ca_file`. Nervix trusts it beside the Mozilla roots it ships and
  the host's own trust store, and refuses a client whose file holds no certificate.
- `connect_timeout_ms` bounds opening a connection: name resolution, TCP and TLS.
- `timeout_ms` bounds one statement as a whole: opening a connection, sending the statement, waiting
  until it has ended and reading the answer.
- `status_interval_ms` is the pause before each question whether a statement has ended. Nervix has
  Snowflake name a statement at once and then asks for its outcome, because only a statement with a
  name can be cancelled. Every insert and every lookup therefore takes at least one such pause. A
  shorter interval lets an emitter write more inserts a second, and each question is one more small
  request. These pauses count in `timeout_ms`.

Waiting for a place, or for memory on the node, counts in neither deadline. A statement that still
runs when `timeout_ms` ends is cancelled. Asking for a cancellation does not prove one, so the
emitter then asks how the statement ended, for at most another `timeout_ms`. These deadlines change
nothing in Snowflake, whose own statement timeouts still apply.

`database`, `schema`, `warehouse` and `role`, the `TABLE` name and each key of `VALUES` name one
object **exactly as Snowflake stores it**, upper and lower case included. Snowflake stores a name in
upper case when it was created without double quotes: after `CREATE TABLE measurements`, write
`TABLE 'MEASUREMENTS'`. Add no double quotes of your own. A dot is part of the name and separates
nothing, because the client already names the database and the schema.

A name has 1 to 255 characters. Nervix refuses a name with a control character, with two double
quotes in a row or with a backslash right before a double quote, because it could not write such a
name into a statement unchanged. Keep `QUOTED_IDENTIFIERS_IGNORE_CASE` at its default, `FALSE`, for
the token's user. With `TRUE`, [Snowflake reads every name in upper
case](https://docs.snowflake.com/en/sql-reference/identifiers-syntax) and cannot find a table or
column whose name has lower-case letters.

#### Checking the Snowflake table

The emitter checks the table before its first insert, and again whenever an answer shows that the
table or the setup has changed. It writes only if

- `AUTOCOMMIT` is `TRUE` for the client's user;
- the table is an ordinary table, and no view or external table;
- each key of `VALUES` names a column that stores values and whose type takes the mapped one;
- Snowflake can fill every column that `VALUES` leaves out: the column takes `NULL`, has a default
  or is an identity column.

Otherwise it writes nothing and names the first fault on the `misconfigured:` line of
`DESCRIBE EMITTER`, such as
`table 'Measurements' cannot be used as configured: it has no column 'Value'`. The rows wait, and
their sources are held back. Once the fault is repaired, the emitter goes on by itself at its next
retry.

Snowflake hides a table from a role without any privilege on it, so a missing grant can read as
`table 'Measurements' does not exist`. A role that may see the table but not add rows to it passes
the check. Its missing `INSERT` privilege shows when Snowflake refuses the first insert.

The table can change between the check and an insert. Each insert therefore carries a condition that
compares the table with what the check found: when its definition last changed, and the name, type
and size of every column the insert writes. If anything differs, the insert adds no row, and the
emitter checks the table and tries again. So when a column has become narrower in the meantime, a
value that no longer fits is refused and never rounded. Two gaps remain. Snowflake [does not
promise](https://docs.snowflake.com/en/sql-reference/info-schema) that the condition sees a change
that runs at the very moment of the insert. And the condition says nothing about `AUTOCOMMIT`: if
someone turns it off after the check, the emitter notices only when it checks the table again.

#### Snowflake values

| Plexus type | Snowflake column | What fits |
| --- | --- | --- |
| `BOOL` | `BOOLEAN` | Every value |
| `I8` to `I64`, `U8` to `U64` | `NUMBER(p, 0)` | Integers of at most `p` digits. `U64` needs `NUMBER(20, 0)` for its whole range |
| `DECIMAL< p, s >` | `NUMBER(p, s)` | Types of at most 38 digits, at most 37 of them after the point; see [Decimal columns](#decimal-columns) |
| `F64` | `FLOAT` | Every value, including `NaN`, both infinities and `-0.0` |
| `STRING` | `VARCHAR(n)` | At most `n` characters |
| `BYTES` | `BINARY(n)` | At most `n` bytes |
| `DATETIME` | `TIMESTAMP_LTZ(n)` | The same instant, with at most `n` digits after the second |
| `VEC< T >`, `ARRAY< T, n >` | structured `ARRAY(T)` | At most 32 lists inside one another, with elements by the rules above |

`F32` and `DURATION` are refused when the statement is created, in a list too. Convert such a value
in `VALUES`, for example an `F32` with `CAST::< F64 >(input.ratio)`. A `TIMESTAMP_NTZ` or
`TIMESTAMP_TZ` column is not supported, because a `DATETIME` has neither a local time nor an offset
to store there.

Nervix checks every value against its column before it sends anything. A value that does not fit is
never rounded or cut. Its row alone gets a `validation` error of the `values` operation, such as
`SNOWFLAKE TABLE VALUES column 'Note': the column takes at most 8 characters`, and the rows around
it are written. The emitter reads the definition once more before it refuses a row, so a column you
have just widened takes the value.

A missing value becomes `NULL`. An empty text, an empty list and the text `null` stay what they are.

An `ARRAY` or `VEC` field becomes a native structured array with one level for each of its own, and
never text. The column must declare the type of its elements, as `ARRAY(NUMBER(19, 0))` and
`ARRAY(ARRAY(FLOAT))` do, with or without `NOT NULL`. A plain `ARRAY` column does not say what it
holds, so the emitter reports it as a misconfiguration. Snowflake does not document whether a
structured array keeps `NaN`, an infinity or all nine digits of an instant. Nervix sends these
values unchanged, but its tests have only seen a local service store them, not Snowflake.

#### Snowflake batches

One write is one `INSERT … SELECT` statement, which adds all of its rows or none. `BATCH MAX SIZE`
measures the exact bytes of the request's JSON body: the statement with its condition, and every
bound value.

Two rules of Snowflake matter here:

- It takes at most 200,000 rows in one `VALUES` list, and Nervix writes each element of a list as
  such a row. An insert therefore holds at most 200,000 elements of one list column. A row that has
  more by itself gets a `destination_limit` error.
- It [recommends](https://docs.snowflake.com/en/user-guide/query-size-limits) at most 1 MB of text
  for one statement, bound values included. A larger statement still runs, but Snowflake keeps only
  the first 1 MB of its text. Nervix does not enforce this advice. A `MAX SIZE` of at most `1MB`
  follows it.

When Snowflake refuses an insert because of its data, it does not say which row it means. The
emitter divides the insert in halves, and each refused half again, until only the rows that
Snowflake really refuses are left. One such row among 1,000 costs about 20 more inserts. The refused
rows follow the error arms, and all others are stored.

#### Lost Snowflake answers

A connection can break after Snowflake has received an insert and before its answer arrives. The
emitter then cannot know whether the rows were stored. It keeps exactly these rows, and it asks
about this same insert before it writes anything else:

- If Snowflake had already named the statement, the emitter asks for the status of that statement.
- Otherwise it sends the identical request again with the same request ID. Snowflake [does not
  run](https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests) a statement again
  that has already succeeded under this ID.

It goes on until an answer settles the insert or until `GIVE UP AFTER` passes. Rows given up this
way may be in the table. Only an answer that states how many rows were added confirms them, and that
number must be the number of rows sent. `nervix_emitter_records_unanswered_total` counts the rows of
attempts without a clear answer.

An `ALTER`, a live `REBIND RESOURCE` and a move to another node wait until the unsettled insert is
settled under its original identity before swapping or moving the emitter, so none of them repeats
a row. `ALTER` and moves wait for at most 30 seconds by default (`ENTITY_GATE_DEADLINE` and
`DOMAIN_DRAIN_TIMEOUT`); a live `REBIND RESOURCE` waits until the unsettled insert settles or is
given up before switching the emitter to the replacement credential.

A refused question settles nothing. If the role loses its grant in the meantime, for example,
Snowflake refuses the repeated request, but the first one may have stored the rows. The emitter
shows the refusal and keeps asking about the same insert. For the same reason it never divides such
an insert, not even when the repeated request is refused as too large.

A record can still be stored twice when

- the node stops or crashes, or the domain is stopped, while an insert has no clear answer, and the
  source sends the record again;
- Snowflake no longer knows the request ID. It does not document how long it remembers one;
- the repeated request arrives while Snowflake still runs the first one. It does not document what
  happens then;
- an attached sibling emitter fails, or the acknowledgement to the source is lost, and the source
  sends the record again.

Where a second copy matters, give each record a key of its own at the ingestor, for example with
`uuid_v7()`, and leave out repeated keys when you query the table. This emitter has no
`ON CONFLICT`.

#### Snowflake answers and outcomes

The emitter looks up Snowflake's own code first and the SQLSTATE beside it second. For a request that
Snowflake refused without naming a statement, it looks up the HTTP status last.

| What the emitter met | Outcome | What the emitter does |
| --- | --- | --- |
| A table that does not exist, that the role may not see, or that cannot take the mapped values, or `AUTOCOMMIT` turned off for the client's user | Misconfigured | Keeps its rows, names the fault on its [`misconfigured:` line](metrics-and-observability.md#emitter-outcomes-and-lifecycle), and checks the table again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| An insert that a value makes fail: `100072` (a `NULL` for a column that takes none), `100078` (a text longer than its column), or SQLSTATE `22001`, `22003`, `22007`, `22008` or `22018` | Record rejection | Divides the insert as described above. A row refused alone gets a `refused` error of the `publish` operation, such as `SNOWFLAKE rejected record with 100072 (22000)` |
| A request refused as too large, with HTTP status 413 | Record rejection | Divides the insert in the same way, unless an earlier answer to it was lost. A row refused alone gets a `destination_limit` error of the `publish` operation |
| A refused sign-in or request, with HTTP status 400, 401, 403, 404, 405 or 415, such as for an expired or revoked token | Misconfigured | Keeps its rows, shows the refusal on its `misconfigured:` line, and tries again in the same way |
| No active warehouse (`000606`), an object that does not exist or that the role may not use (`002003`, `002043` and every SQLSTATE of class `42`), a resource monitor that used up its quota (`090073`), no current database or schema (`090105`, `090106`), or a role or warehouse the user was not granted (`390186`, `390201`) | Misconfigured | The same |
| A cancelled statement, a time limit of the account (every SQLSTATE of class `57`), or HTTP status 429, 500, 503 or 504 | Transient | Keeps its rows, shows the failure on its `transient error:` line, and tries again on its `RETRY POLICY`'s backoff. A `Retry-After` from Snowflake can extend the wait, up to `MAX` |
| Any other answer, or none | Transient | The same. If Snowflake may have taken the insert, the emitter asks about that insert first |

`error.external_code` is Snowflake's own code with the SQLSTATE in parentheses, such as
`100072 (22000)`, or the HTTP status where the answer names no code. The text Snowflake adds to an
error can quote values, so Nervix neither shows nor logs it.

### Postgres

```plexus
CREATE POSTGRES TABLE EMITTER to_pg
  FROM notifications
  TO postgres_client TABLE 'my_table'
  MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    "postgres_user_id" = input.user_id,
    "postgres_now" = CAST::<STRING>(NOW()),
    "postgres_action" = LOWER(input.action)
  } BATCH MAX MESSAGES 500 MAX SIZE 8MiB
  FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

Postgres emitters use `VALUES` expressions and insert batches with `INSERT ... SELECT ... FROM
unnest(...)`. The [batching clause](#batching) is required: each insert carries at most
`MAX MESSAGES` records, and its statement text and bound parameters measure at most `MAX SIZE` bytes, as
[Database writes](#database-writes) describes. The insert result acknowledges those records. An
insert names only the mapped columns, so every other column of the row takes its table default.

When it opens, the emitter checks that the table and every mapped column exist and reads each
mapped column's declared type. A missing table or column appears in `DESCRIBE EMITTER` as
misconfigured with its name, for example `misconfigured: column 'events.action' does not exist`.
Create the table and columns in Postgres. The emitter checks again on its
[configured retry schedule for setup failures](#failed-writes) until they exist.

The emitter keeps the types it read. Each insert checks those types within its own statement and
writes its rows only if they still match. If the check finds a type has changed, the statement
stores no rows. The emitter tries those rows again immediately using the types the statement
returned. If PostgreSQL reports that the schema, table, a mapped column or a type named by the
insert is gone, or reports a datatype mismatch (`42804`), the emitter verifies the table again
before writing more.

An insert is one statement, so an insert Postgres refuses stores none of its rows. When Postgres
refuses one for its rows, the emitter writes them again one at a time on the same connection: each
row Postgres accepts is stored once, and only the rows it refuses follow the error arms. A
duplicate needs an insert whose answer never arrived, which the emitter retries as
[Database writes](#database-writes) describes; use an `ON CONFLICT` policy against a stable key
where duplicates matter.

`TABLE` names a table, or a schema and its table, as one or two nonempty parts separated by `.`:
`TABLE 'Orders'` or `TABLE 'sales.Orders'`. The complete name uses 1–128 ASCII bytes from letters,
digits, `_`, `-`, `~` and the separating dot. Nervix sends each part as its own quoted identifier
with its case kept, so `'sales.Orders'` is the relation `"sales"."Orders"`, and the insert and the
table's lookup name that same relation. A one-part name resolves through the connection's
`search_path`. An empty part or a third part is refused at `CREATE`. Each `VALUES` key names one
column and is sent as one quoted identifier with its case kept: the key `createdAt` writes the
column `"createdAt"`, and a dot in a key belongs to the column's name.

An insert binds scalar values and list elements with their native types.

| Plexus type | PostgreSQL parameter type |
| --- | --- |
| `BOOL` | `boolean` |
| `I8`, `U8`, `I16` | `smallint` |
| `U16`, `I32` | `integer` |
| `U32`, `I64`, `U64` | `bigint`. A `U64` above the signed 64-bit maximum rejects its row |
| `F32`, `F64` | `real` and `double precision` respectively, including NaN and infinities |
| `STRING` | `text` |
| `BYTES` | `bytea` |
| `DATETIME` | `timestamptz`. An instant finer than a whole microsecond rejects its row |
| `DURATION` | Refused at `CREATE` or `ALTER`, including as a list element |
| `DECIMAL<p, s>` | Native `numeric` for scalars and list elements. A value that does not fit the column exactly refuses its row |

Give every `ARRAY` or `VEC` mapping a PostgreSQL array column. For example, a `VEC<BYTES>` maps
to `bytea[]` and each element preserves its original octets. A nested list can have up to six
dimensions. Its sublists must have equal lengths at each level. A null list, an empty outer list
and a null scalar element each keep their own meaning. Null or empty *inner* lists cannot be
represented. An unrepresentable value follows the error arms for its row, with the mapped column
named, and other rows can still be written. Mapping a list to a JSON or text column rejects the
rows using that mapping and names the column. The same integer and timestamp limits apply at
every depth.

The insert casts its bound values using the column types reported by PostgreSQL. The database then
applies the column's constraints and modifiers. For example, `varchar(n)` can reject longer text.
For decimal values, Nervix checks precision and scale before sending the row. The insert compares
both against the current column and retries with current metadata if the definition changed.
A scalar `timestamp without time zone` column receives
a `DATETIME` as its UTC wall-clock time. A mapping needs a concrete supported Plexus type at
`CREATE` and `ALTER`. An untyped `NULL` cannot infer one.

Postgres emitters may include an insert conflict policy after `VALUES`:

<!-- connector-matrix:emit-postgres-table:start -->
```plexus,ignore
CREATE POSTGRES TABLE EMITTER <name>
  FROM <relay>
  TO <client> TABLE 'sales.Orders'
    MODE <mode>
    VALUES { '<field>' = <expression>, ... }
  [ON CONFLICT DO NOTHING | ON CONFLICT ('id') DO UPDATE]
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | POSTGRES client |
| Locator and validation rule | TABLE 'sales.Orders' (postgres_table) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `ON CONFLICT DO NOTHING` (keyword choice); `ON CONFLICT ('id') DO UPDATE` (composed clause); optional; omitted when unset |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | 1073741822B |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | SQLSTATE: five characters, as PostgreSQL documents them; for example `23505` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `3D000`: misconfigured<br>`3F000`: misconfigured<br>`42501`: misconfigured<br>`42P01`: misconfigured<br>`42703`: misconfigured<br>`class 21`: record rejection<br>`class 22`: record rejection<br>`class 23`: record rejection<br>`class 28`: misconfigured<br>`class 08`: transient<br>`class 40`: transient<br>`class 53`: transient<br>`class 57`: transient |
| Buffers | `connection_pool` (not measured, owned by client pool): connections the pool holds: set by POOL SIZE MAX; when full, holds back what fills it |
| Network waits | room in the client pool: unbounded<br>name resolution, connection, TLS, authentication and the borrow test after a pool place is granted: `pool_acquire_timeout_ms`; 30s when omitted<br>each catalog query and each insert: `timeout_ms`; unbounded when omitted<br>closing an interrupted query connection: driver default, SQLx close-on-drop timeout, 5 s<br>testing a connection returned to the pool, which keeps its place until the server answers: unbounded |
| Driver limits | timeout_ms accepts at most 2147483647 milliseconds, PostgreSQL's statement_timeout maximum.<br>Without timeout_ms, catalog queries and inserts have no Nervix response deadline.<br>The pool tries again to open a connection the server refuses, by refusing the TCP connection or answering SQLSTATE 53300 (too_many_connections) or 57P03 (cannot_connect_now), after 10 ms and then twice as long each time, at most a fifth of what remained of pool_acquire_timeout_ms at its first try, and stops when pool_acquire_timeout_ms has passed since the checkout or the pool's opening began. Any other failure to connect ends that checkout or opening at once. A publish whose checkout ends without a connection fails, and RETRY POLICY decides the next attempt. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER pool_acquire_timeout_ms` |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`, `I8`: smallint; every value<br>`U16`: integer; every value<br>`I16`: smallint; every value<br>`U32`: bigint; every value<br>`I32`: integer; every value<br>`U64`: bigint; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: bigint; every value<br>`F32`: real, including NaN and infinities; every value<br>`F64`: double precision, including NaN and infinities; every value<br>`STRING`: UTF-8 text; every value<br>`BYTES`: bytea; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no PostgreSQL column holds a DURATION losslessly<br>`DECIMAL`: numeric; values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |
| VALUES held in a list (native PostgreSQL array) | `BOOL`: boolean; every value<br>`U8`, `I8`: smallint; every value<br>`U16`: integer; every value<br>`I16`: smallint; every value<br>`U32`: bigint; every value<br>`I32`: integer; every value<br>`U64`: bigint; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: bigint; every value<br>`F32`: real, including NaN and infinities; every value<br>`F64`: double precision, including NaN and infinities; every value<br>`STRING`: UTF-8 text; every value<br>`BYTES`: bytea; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no PostgreSQL column holds a DURATION losslessly<br>`DECIMAL`: numeric; values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |

See the [POSTGRES TABLE capability and mirror reference](connector-capabilities.md#postgres-table-emit).
<!-- connector-matrix:emit-postgres-table:end -->

`DO UPDATE` updates every mapped `VALUES` column except the conflict target columns, so it requires
a conflict target and at least one mapped column outside it. `DO NOTHING` may be used with or
without a target; without one, it skips a row that conflicts on any unique constraint. A skipped
row is acknowledged like a stored one. Target columns are nonempty column names, sent with their
case kept, and need not be mapped. A clause that breaks these rules is refused at `CREATE`.
Postgres matches the target, in any column order, to a unique index the table already has, such as
the one behind its primary key or a unique constraint. A partial unique index matches no target,
because the clause writes no `WHERE`. Postgres refuses a `DO UPDATE` insert that carries one
conflict key twice, so such an insert is written again one record at a time, and the later record
updates the earlier one.

PostgreSQL reports a refused statement with a five-character code called a SQLSTATE. Its first two
characters give the error class. The
[generated capability table](connector-capabilities.md#postgres-table-emit) lists the declared
codes and classes under **External outcomes**. The emitter treats an insert as refused for its
rows when the SQLSTATE's class is `21` (cardinality violation), `22` (data exception, such as
a value its column cannot read) or `23` (integrity constraint violation, such as a `NOT NULL`,
`CHECK`, unique or foreign-key violation), and writes its rows again one at a time. A row Postgres
still refuses on its own follows the error arms, named by its SQLSTATE only, such as
`POSTGRES rejected record with SQLSTATE 23505`, because the server's message can quote a value; its
`error.external_code` is that SQLSTATE.
A setup Postgres refuses is a misconfiguration: a refused login (class `28`), a database, schema,
table or column that does not exist (`3D000`, `3F000`, `42P01`, `42703`) and a missing privilege
(`42501`). The emitter keeps the rows, `DESCRIBE EMITTER` shows it as misconfigured, such as
`misconfigured: POSTGRES request failed with SQLSTATE 42501` or
`misconfigured: table 'events' does not exist`, and it retries from `RETRY POLICY` `BACKOFF` up to `MAX`
until the operator repairs the setup; its `GIVE UP AFTER` still applies.
Every other answer leaves the insert's rows unresolved for `RETRY POLICY` as a transient publish
failure: a lost connection (class `08`), a rolled-back transaction (`40`), a server short of
resources (`53`), an operator's intervention or an expired `timeout_ms` (`57`), and any other
SQLSTATE, such as `POSTGRES request failed with SQLSTATE 42P10`. A failure no retry cures until the
table or the statement changes is retried the same way, such as a conflict target no unique index
matches (`42P10`) or a value mapped to a generated column (`428C9`).

If a transient failure interrupts row-by-row isolation, the rows already acknowledged or rejected
keep their outcomes. The interrupted row and every later unanswered row remain unresolved. The
next attempt packs those unresolved rows into bounded inserts; it does not retain the interrupted
pass's single-row request boundaries. An interrupted INSERT may already
have stored its row, so that row can be written again in a multi-row insert. A flush and its
isolation pass are not one database transaction; use a stable conflict key where retries must be
idempotent.

Postgres clients declare their connection-pool bounds and connect with a `postgres://` or
`postgresql://` URL. Nervix owns the URL's scheme and its TLS policy: the URL sets `sslmode`
exactly once, under that name or the driver's `ssl-mode`, to one of two policies: `sslmode=disable`
for an unencrypted connection, or `sslmode=verify-full` for TLS with certificate-chain and hostname
verification. There is no opportunistic fallback and no encrypted connection without peer
verification. `CREATE CLIENT` refuses another scheme, a missing, repeated or other `sslmode`, and
TLS files without `sslmode=verify-full`, each naming the key and the rule rather than the URL. See
[Database Client Connection Pools](database-client-pools.md) for the accepted pool counts:

```plexus
CREATE POSTGRES CLIENT pg
  POOL SIZE MIN 2 MAX 8
  CONFIG {
    addr = 'postgresql://postgres:nervix@127.0.0.1:5432/postgres?sslmode=disable'
  };
```

The driver reads the rest of the URL: its user, password, host, port and database, and the query
options `host`, where a path that starts with `/` names a Unix-domain socket, `hostaddr`, `port`,
`dbname`, `user`, `password`, `application_name`, `options` with startup options such as
`-c search_path=sales`, `options[<name>]`, `statement-cache-capacity`, and the TLS files
`sslrootcert`, `sslcert` and `sslkey`, which it also reads as `ssl-root-cert` or `ssl-ca`,
`ssl-cert` and `ssl-key`. `CREATE CLIENT` refuses a value the driver cannot read for one of these
options. The driver ignores any other query option, logging a warning that names the option and its
value wherever it reads the URL, so a misspelled option changes nothing and is not refused.

Where the URL leaves a part out, the driver takes it from the node it runs on: the port from
`PGPORT`, else `5432`; the user from `PGUSER`, else the operating-system user Nervix runs as; the
password from `PGPASSWORD`, else the node's password file, `PGPASSFILE` or `~/.pgpass`; and the
database from `PGDATABASE`, else the server's default, the user's name. The node's `PGAPPNAME`,
`PGOPTIONS`, `PGSSLROOTCERT`, `PGSSLCERT` and `PGSSLKEY` apply too: the URL's `application_name`
and TLS file options replace them, and its `options` follow `PGOPTIONS`. Write every part in `addr`,
so that every node the client is used on connects in the same way.

The optional client key `timeout_ms` bounds each catalog query and each INSERT separately. It is a
positive whole number of milliseconds from `1` through `2147483647`, the maximum PostgreSQL accepts
for `statement_timeout`; `CREATE CLIENT` refuses a value outside that range. Nervix sets that server
option on every connection and also bounds the local wait for each query's response, so a peer
that stops answering still ends the attempt. The key takes precedence over a `statement_timeout`
among the startup options of the URL or of `PGOPTIONS`, preserving their other options. Omitting
the key sets no Nervix statement or response deadline.

The independent `pool_acquire_timeout_ms` bounds checkout before a query starts. Each isolated
row's INSERT gets its own statement bound; `timeout_ms` is not a deadline for the entire flush or
its retries. A query timeout is a transient publish failure naming the key and its bound, and
unresolved rows follow `RETRY POLICY`. After a local timeout the borrowed connection closes rather
than returning a pending response to the idle pool; SQLx retains its pool permit through a graceful
close of at most five seconds. A lost response does not prove an INSERT was not applied, so use a
suitable idempotent conflict policy when retries must not duplicate rows.

`sslmode=verify-full` trusts the Mozilla root certificates its driver bundles, not the host's trust
store, together with every certificate in `tls_ca_file`: the file adds trust roots and does not
replace them. For a server whose certificate a private certificate authority signs, mount a TLS
resource and set `'tls_ca_file'` to the mounted CA path. `'tls_cert_file'` and `'tls_key_file'`
supply a client identity and must be given together. TLS files require `sslmode=verify-full`. The
three keys take precedence over the URL's `sslrootcert`, `sslcert` and `sslkey` and over the node's
`PGSSLROOTCERT`, `PGSSLCERT` and `PGSSLKEY`, which set the same files where a client leaves its keys
out.

Four more Nervix-owned keys set how the client's pool treats a connection.
`pool_acquire_timeout_ms`, 30 seconds by default, bounds each checkout after the pool grants a
place. The accepted query has its own deadline. `pool_idle_timeout_ms` and `pool_max_lifetime_ms`, 10 and 30 minutes by
default, retire a connection, and `pool_test_before_acquire`, `true` by default, has each checkout
test an idle connection before handing it over. `DESCRIBE CLIENT` reports all four, and
[Connection lifetimes](database-client-pools.md#connection-lifetimes) states what each one does.

### MySQL

```plexus
CREATE MYSQL TABLE EMITTER to_mysql
  FROM notifications
  TO mysql_client TABLE 'my_table'
  MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    "mysql_user_id" = input.user_id,
    "mysql_now" = CAST::<STRING>(NOW()),
    "mysql_action" = LOWER(input.action)
  } BATCH MAX MESSAGES 500 MAX SIZE 8MiB
  FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

MySQL emitters use `VALUES` expressions and insert batches with a multi-row `INSERT ... VALUES (?,
...), ...` command. The [batching clause](#batching) is required: each insert carries at most
`MAX MESSAGES` records and no more than fit the 65,535 placeholders one statement binds, and its
statement text and bound values measure at most `MAX SIZE` bytes, as
[Database writes](#database-writes) describes. The insert result acknowledges those records.
An insert and its row-by-row isolation use one borrowed connection, returned before the next
insert. Isolation obtains each row's outcome without a second acquisition from the client's pool,
even when other emitters are waiting. The host handles those outcomes when the write completes.
Conflict clauses are the user's tool for bounding duplicates when poison isolation re-executes a
failed insert. For `c` mapped columns, the placeholder limit allows at most `floor(65535 / c)`
rows per insert, even when `MAX MESSAGES` is larger. `MAX SIZE` measures the SQL text and binary
bound values; it excludes packet headers, parameter types and the execute packet's null bitmap.
Nervix does not learn the server's `max_allowed_packet` to narrow these inserts. Set `MAX SIZE`
below the server's configured packet limit with room for that framing, and keep individual
values within the server's limit. Equal byte limits do not guarantee that every packet fits.
A packet or bound value the driver or server refuses can still fail a write: written again alone,
a row whose packet the server still refuses as larger than `max_allowed_packet` (error 1153) is
`destination_limit` with the code `1153 (08S01)`. Automatic sizing against that server setting is
outside the current contract.

When it opens, before it sends any row, the emitter checks its table: it prepares its own insert
for one row, with its `ON CONFLICT` clause, which MySQL answers as it would the insert itself while
it stores nothing. A missing table or mapped column shows the emitter as misconfigured, naming it,
such as `misconfigured: table 'orders' does not exist` or
`misconfigured: column 'orders.action' does not exist`; to name a missing column, the emitter reads
the table's columns from `information_schema.COLUMNS`. A privilege the insert needs, `INSERT` on
the table or on its mapped columns and `UPDATE` under `ON CONFLICT`, shows as
`misconfigured: access to table 'orders' was refused`, and a target that cannot take the insert,
such as a view or a mapped generated column, as `misconfigured: table 'orders' cannot be used as
configured`. The emitter, which creates nothing, checks again from `BACKOFF` up to its `RETRY POLICY` `MAX`
until the setup is repaired, and again after any insert MySQL refuses because the setup is wrong,
such as a table dropped while the emitter writes. Any other failure of the check, such as a lost
connection or a query that runs out of `timeout_ms`, leaves the emitter unready, and it retries on
its normal transient schedule. A check that passed holds until an insert's answer says the setup
is wrong, so a lost connection does not repeat it.

MySQL emitters may include an insert conflict policy after `VALUES`:

<!-- connector-matrix:emit-mysql-table:start -->
```plexus,ignore
CREATE MYSQL TABLE EMITTER <name>
  FROM <relay>
  TO <client> TABLE 'Orders'
    MODE <mode>
    VALUES { '<field>' = <expression>, ... }
  [ON CONFLICT DO NOTHING | ON CONFLICT DO UPDATE]
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | MYSQL client |
| Locator and validation rule | TABLE 'Orders' (mysql_table) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `ON CONFLICT DO NOTHING` (keyword choice); `ON CONFLICT DO UPDATE` (keyword choice); optional; omitted when unset |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | MySQL server error number and SQLSTATE: the error number, then the SQLSTATE in parentheses, as MySQL writes an error; for example `1062 (23000)` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `1153`: record rejection<br>`1265`: record rejection<br>`1366`: record rejection<br>`3819`: record rejection<br>`1044`: misconfigured<br>`1045`: misconfigured<br>`1049`: misconfigured<br>`1054`: misconfigured<br>`1142`: misconfigured<br>`1143`: misconfigured<br>`1146`: misconfigured<br>`1364`: misconfigured<br>`1471`: misconfigured<br>`1862`: misconfigured<br>`3105`: misconfigured<br>`3118`: misconfigured<br>`1205`: transient<br>`1213`: transient<br>`class 22`: record rejection<br>`class 23`: record rejection<br>`class 08`: transient |
| Buffers | `connection_pool` (not measured, owned by client pool): connections the pool holds: set by POOL SIZE MAX; when full, holds back what fills it |
| Network waits | room in the client pool: unbounded<br>opening or testing a connection after a pool place is granted, including authentication; timeout_ms also applies when shorter: `pool_acquire_timeout_ms`; when omitted, the client's declared pool_acquire_timeout_ms default<br>initial validation, preparing the insert, reading the table's columns, each insert and each command that holds decimal column definitions through a write; also bounds opening or testing a connection when shorter: `timeout_ms`; unbounded when omitted |
| Driver limits | Without timeout_ms, initial validation after checkout, the table check and commands of an insert have no operation deadline.<br>Maximum connection age is checked on reuse, return and the driver's idle scan; active inserts are not interrupted.<br>TLS identity keys use the driver's RSA PKCS#1 private-key format.<br>A prepared insert binds at most 65,535 placeholders; mapped column count narrows its row limit. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER pool_acquire_timeout_ms` |
| VALUES held at the top level | `BOOL`: integer 0 or 1; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`: signed 64-bit integer; every value<br>`U64`: signed integer through i64::MAX, unsigned integer above it; every value<br>`I64`: signed 64-bit integer; every value<br>`F32`: double, widened from F32; finite values; NaN and infinities are refused<br>`F64`: double; finite values; NaN and infinities are refused<br>`STRING`: UTF-8 bytes; every value<br>`BYTES`: original octets; every value<br>`DATETIME`: MySQL datetime in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no MySQL column holds a DURATION losslessly<br>`DECIMAL`: decimal; values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |
| VALUES held in a list (recursive JSON text) | `BOOL`: JSON boolean; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`: JSON integer number, through the full U64 range; every value<br>`F32`: JSON number, widened to F64 first; finite values; NaN and infinities are refused<br>`F64`: JSON number; finite values; NaN and infinities are refused<br>`STRING`: JSON string; every value<br>`BYTES`: padded base64 JSON string; every value<br>`DATETIME`: RFC 3339 JSON string with every nanosecond digit; every value<br>`DURATION`: refused when the statement is created: no JSON value holds a DURATION losslessly<br>`DECIMAL`: exact JSON number in a text column; every value |

See the [MYSQL TABLE capability and mirror reference](connector-capabilities.md#mysql-table-emit).
<!-- connector-matrix:emit-mysql-table:end -->

`TABLE` names one nonempty table part or two nonempty database/table parts, for example
`'Orders'` or `'shop.Orders'`. The complete name uses 1–128 ASCII bytes from letters, digits,
`_`, `-`, `~` and the separating dot. Nervix preserves case and quotes each part separately:
`'shop.Orders'` becomes `` `shop`.`Orders` ``. Column keys are quoted as single identifiers,
including any dot in a column key. Empty parts and more than two parts are refused when parsed
or decoded.

MySQL and MariaDB resolve conflicts through primary and unique keys already defined on the table,
so the Plexus conflict policy takes no target list. `DO UPDATE` executes
`ON DUPLICATE KEY UPDATE col = VALUES(col)` for every mapped `VALUES` column, including mapped
key columns. `DO NOTHING` executes `ON DUPLICATE KEY UPDATE first = first`, where `first` is
the first mapped column. This is a duplicate-key update and can run update triggers; it is not
an insert-ignore operation. Without `ON CONFLICT`, the connector sends an ordinary insert;
a duplicate-key rejection follows the error arms. `INSERT IGNORE`, `REPLACE` and `LOAD DATA`
are not offered by this entity.

MySQL answers a refused statement with an error number and a SQLSTATE, which a row's
`error.external_code` holds together, such as `1062 (23000)`. The emitter's declared table, its
External outcomes above, says what each answer means, by its error number first and by its
SQLSTATE's class after. A row MySQL will never store is refused for its rows: a data exception
(class `22`) or an integrity constraint violation (`23`), such as a value too long for its column,
a duplicate key or a `NULL` in a `NOT NULL` column, a packet above `max_allowed_packet` (1153), an
`ENUM` or `SET` value the column does not allow (1265), a value its column cannot hold (1366) and a
violated `CHECK` constraint (3819). The emitter writes the rows of such an insert again one at a
time, and a row MySQL still refuses on its own follows the error arms, named by its error number
and SQLSTATE only, such as `MYSQL rejected record with SQLSTATE 23000 and code 1062`, because the
server's message can quote a value.
A setup MySQL refuses is a misconfiguration: a refused login (1045), a locked account (3118), an
expired password (1862), a database the user may not use (1044) or that does not exist (1049), a
missing table (1146) or column (1054), a missing privilege on the table or a column (1142, 1143), a
`NOT NULL` column without a default that `VALUES` leaves out (1364), a generated column `VALUES`
writes (3105) and a target that cannot take inserts (1471). A login the client cannot complete is a
misconfiguration too, although MySQL answers nothing: MySQL asks the client to log in with an
authentication method it does not implement, such as `sha256_password`, or with
`mysql_clear_password` or `mysql_old_password` while the client's address does not enable them
through `enable_cleartext_plugin` or `secure_auth`. MySQL also asks for such a method instead of
refusing an account that does not exist: it picks one of its own methods for each account name, so
that a login does not reveal which accounts exist. The emitter keeps the rows, `DESCRIBE EMITTER`
shows it as misconfigured, such as
`misconfigured: MYSQL refused the connection with error 1045 (28000)`,
`misconfigured: MYSQL asked the client to log in with 'sha256_password', which it cannot use` or
`misconfigured: table 'orders' does not exist`, and it retries from `BACKOFF` up to its `RETRY POLICY` `MAX`
until the operator repairs the setup; its `GIVE UP AFTER` still applies. A login the client could
not complete carries no `error.external_code`. A lost or refused
connection (class `08`), a lock wait that timed out (1205), a deadlock (1213) and every other
answer leave the insert's rows unresolved for `RETRY POLICY` as a transient publish failure, such
as a read-only server (1290).

The connector binds the following exact Plexus types through MySQL's binary protocol. Nullable
values bind as SQL `NULL`. The target table must already exist and provide compatible columns.
For a MySQL `DATETIME(6)` column, the native datetime parameter holds the UTC calendar fields of
the Plexus instant; MySQL `DATETIME` itself has no time zone. Map a Plexus `DATETIME` to a
`DATETIME(6)` column to store it exactly. A column with fewer fractional digits keeps only as many
as it has, and a `TIMESTAMP` column reads the calendar fields in the connection's time zone, which
Nervix leaves at the server's default, so it stores the intended instant only when that time zone
is UTC.

| Plexus type | Bound representation |
| --- | --- |
| `BOOL` | Integer `0` or `1` |
| `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `I64` | Signed 64-bit integer |
| `U64` | Signed integer through `i64::MAX`; unsigned integer above it |
| `F32`, `F64` | Double; MySQL holds no NaN or infinite double, so such a value refuses its row |
| `STRING` | UTF-8 bytes |
| `BYTES` | The original octets |
| `DATETIME` | Native MySQL datetime at whole-microsecond precision; a finer value refuses its row |
| `DURATION`, alone or as a list element | Refused when the emitter is created or altered |
| `DECIMAL<p, s>` | Exact decimal text for a `DECIMAL` column that can hold the value |
| `ARRAY`, `VEC` | JSON text, recursively. Decimal elements use exact JSON numbers in a text column. Byte elements use padded base64 and datetime elements use RFC 3339 strings. Null elements become JSON `null`. A NaN or infinite element refuses its row. |

Nervix reads decimal column definitions again for a decimal insert. It holds those definitions
through the insert so a concurrent table change cannot make the database round a value after
the check. A decimal list whose JSON text exceeds the column's character limit refuses its row.
See [Decimal columns](#decimal-columns) for the supported destinations.

Other Arrow representations are outside the declared direct-value contract. Mapped expressions
are checked at `CREATE` and `ALTER`; duplicate `VALUES` keys are refused before execution.

MySQL clients declare their connection-pool bounds and use a mysql_async connection URL. See
[Database Client Connection Pools](database-client-pools.md) for the accepted counts:

```plexus
CREATE MYSQL CLIENT mysql
  POOL SIZE MIN 2 MAX 8
  CONFIG {
    addr = 'mysql://nervix:nervix@127.0.0.1:3306/nervix'
  };
```

Enable TLS with `require_ssl=true` in `addr`, or by supplying TLS files from a mounted resource.
`tls_ca_file` supplies the server CA path. With `require_ssl=true`, the URL's `verify_ca`,
`verify_identity` and `built_in_roots` choices are preserved when files are added. With files
alone, Nervix enables TLS using the driver's default verification policy: certificate and hostname
verification enabled, with built-in roots trusted. Include `require_ssl=true` to apply custom URL
verification choices. For mutual TLS, set `tls_cert_file` and `tls_key_file` together. The
driver reads a PEM certificate chain and an RSA PKCS#1 private key; for a PEM key this is the
`RSA PRIVATE KEY` form, which OpenSSL can produce with `openssl rsa -traditional`.

The client requires `addr` and declares the pool acquire, idle lifetime, maximum-age and minimum
maintenance keys documented in [Database Client Connection Pools](database-client-pools.md#connection-lifetimes).
Its optional operation bound is `timeout_ms`; TLS files are `tls_ca_file`, `tls_cert_file` and
`tls_key_file`. The address must be a `mysql://` URL accepted by the driver's offline parser.
Declare capacity with `POOL SIZE MIN ... MAX ...`. Pool-size query parameters such as `pool_min`
and `pool_max` are refused before commit, including percent-encoded spellings and ASCII case
variants. Unknown standalone CONFIG keys are refused. The generated
[MYSQL client key reference](connector-capabilities.md#mysql-client) lists every key's presence,
type and confidentiality. `DESCRIBE CLIENT` shows effective defaults; `SHOW CREATE CLIENT`
preserves authored configuration.

`pool_acquire_timeout_ms` bounds each checkout after the pool grants a place, including connection establishment and
authentication, and defaults to 30 seconds. `timeout_ms`, when configured, also bounds checkout,
initial validation, preparing the insert and reading the table's columns in the table check, and
each insert as separate operations. Checkout uses the shorter applicable bound, including in the
minimum keeper. An insert's operation bound starts after checkout, and an isolated row's insert
gets its own bound. Omitting `timeout_ms` leaves validation after checkout, the table check and
inserts without an operation deadline; it never removes the acquire deadline.
An elapsed bound is an infrastructure failure naming its key and duration, and the emitter
retries pending rows on its declared policy. The driver discards a connection whose in-flight
command was cancelled. A timeout does not establish whether the server committed an insert;
use a stable key and an appropriate `ON CONFLICT` action where retries must converge.

### MongoDB

```plexus
CREATE MONGODB COLLECTION EMITTER to_mongodb
  FROM notifications
  TO mongodb_client COLLECTION 'my_collection'
  MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    "mongodb_user_id" = input.user_id,
    "mongodb_now" = CAST::<STRING>(NOW()),
    "mongodb_action" = LOWER(input.action)
  } BATCH MAX MESSAGES 500 MAX SIZE 8MiB
  FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

MongoDB emitters use `VALUES` expressions and bulk writes. The [batching clause](#batching) is
required: each write carries at most `MAX MESSAGES` documents, which measure at most `MAX SIZE`
bytes, as [Database writes](#database-writes) describes. A document larger than MongoDB's 16 MiB
document limit is rejected before the write that would carry it.

MongoDB creates a missing collection when it accepts the emitter's first insert or upsert. The
emitter sends that write without checking whether the collection exists first. A collection
dropped later can be created again by a later write. Provision any validator or indexes the
collection needs before writing if the destination depends on them. A write MongoDB answers with
`NamespaceNotFound` (26) remains a misconfiguration: Nervix keeps its unresolved records and
retries the write on the growing `RETRY POLICY` delay, without a separate collection lookup.
[MongoDB answers and outcomes](#mongodb-answers-and-outcomes) says what `DESCRIBE EMITTER` shows.

If an emitter must wait for a connection during a write, `DESCRIBE EMITTER`
shows `WAITING` and names the shared client. When the driver hands over a connection, the wait
clears even if the command is still running. See
[Database Client Connection Pools](database-client-pools.md#borrowing-and-waiting).

Every write is unordered, and MongoDB's answer to a write says what became of each of its documents
even when the write fails, so no separate isolation pass is needed. A document the server applied
is delivered. A document the server refuses for good — one the collection's validator refuses
(code 121), one too large to store (code 10334) or one that repeats a unique key (code 11000) —
follows the error arms as a `publish` error naming the code, such as `MongoDB rejected document with
code 11000`: `destination_limit` for a document too large to store, and `refused` for the others.
Every other document stays unresolved and is written again under the emitter's `RETRY POLICY`, so a
retry never carries a document the server applied or refused for good. A write the server never
answered, such as one whose connection failed and whose resend by the driver, described below,
failed too, leaves every document it carried unresolved, so its retry can store a document twice, as
[Database writes](#database-writes) describes.

Before a write fails, the MongoDB driver may already have sent it again by itself. On a replica
set or a sharded cluster it sends a write again once after a network error or a retryable server
error, such as a primary stepping down, with the same transaction number, so the server applies
each document once whatever the first attempt did. After an error the server labels as overload,
it sends the write again up to twice, with a backoff of its own. Only what the driver leaves unresolved reaches the
emitter's `RETRY POLICY`, whose retries are new writes the server cannot tell from the first. These
are the driver's defaults, and the client's `addr` URL changes them with `retryWrites`,
`retryReads` and `maxAdaptiveRetries`: `retryWrites=false`, for example, leaves every resend of a
write to `RETRY POLICY`.

A write concern the deployment cannot satisfy, such as `w=2` on a single-member replica set or a
`w=majority` write whose `wtimeoutMS` ran out, does not undo the documents the server applied. The
server reports the write concern failure beside its answer for each document, so the write's
documents are delivered, rejected or left unresolved exactly as above, and the documents it applied
complete their acknowledgements although the write failed. The write still fails as an
infrastructure failure: `DESCRIBE EMITTER` shows it as the emitter's `transient error`, naming the
request and the server's code, such as
`MongoDB insert_many write concern failed with code 100 (UnsatisfiableWriteConcern)`, with
`bulk_write` in place of `insert_many` for an `ON CONFLICT` write. The attempt ends with that
write, and the retry carries only the documents it left unresolved together with the rows the
attempt had not written yet. While the write concern keeps failing, each attempt therefore writes
one insert or bulk write and then waits out the backoff, so a lasting failure slows the emitter
instead of writing any document twice.

The write concern is the one the client's `addr` URL asks for, such as `w=majority`, or otherwise
the deployment's default. A document the server applied under a failed write concern is delivered
on that server's answer alone: if the deployment later rolls the write back, for example because
the primary that applied it stepped down before a majority of the replica set held it, the
document is lost, and the emitter can neither see nor repair that.

MongoDB maps values to these native BSON types. Nullability is preserved, including null elements
inside arrays, and BSON field order follows `VALUES` order.

| Nervix value | BSON value |
| --- | --- |
| `BOOL` | Boolean |
| `I8`, `I16`, `I32`, `U8`, `U16` | Int32 |
| `I64`, `U32` | Int64 |
| `U64` | Int64 when at most `i64::MAX`; a larger value refuses its row |
| `F32`, `F64` | Double, including non-finite values |
| `STRING` | String |
| `BYTES` | Binary with the Generic subtype |
| `DATETIME` | Date in whole Unix milliseconds; an instant with finer digits refuses its row |
| `DURATION`, alone or as a list element | Refused when the emitter is created or altered |
| `DECIMAL<p, s>`, alone or as a list element | Decimal128 with the declared scale, up to 34 digits of precision |
| `ARRAY`, `VEC` | Array, with each element mapped by this table |

These integer widths and native dates are the current encoding contract. Recreate collections
whose validators, indexes or queries require another stored representation; Nervix provides no
conversion of existing documents. Unsupported mapped types, repeated `VALUES` keys and keys
containing a NUL byte are refused at `CREATE` and `ALTER`, before a graph starts. BSON keys retain
their spelling, including dots, dollar signs and Unicode; Nervix does not rewrite them.

A `U64` value above the signed 64-bit range has no BSON integer, and a BSON Date holds no digit
finer than a millisecond. Such a record is refused before its document is written, at the top level
or anywhere in a list, as [every row store refuses a value it does not hold](#values-a-store-does-not-hold):
it follows the error arms with a `validation` error whose affected field is `mongodb.<column>`, it
is never inserted, and its value is never used as an `ON CONFLICT` target. Write
`date_trunc('millisecond', <instant>)` in `VALUES` to store an instant at a whole millisecond. The rejection is permanent, so the
record does not retry. Every other record in the same write is unaffected, and a mapped value that
is genuinely NULL is still written as BSON null.

MongoDB emitters may include an insert conflict policy after `VALUES`:

<!-- connector-matrix:emit-mongodb-collection:start -->
```plexus,ignore
CREATE MONGODB COLLECTION EMITTER <name>
  FROM <relay>
  TO <client> COLLECTION 'Orders'
    MODE <mode>
    VALUES { '<field>' = <expression>, ... }
  [ON CONFLICT ('id') DO NOTHING | ON CONFLICT ('id') DO UPDATE]
  <construction>
  BATCH MAX MESSAGES <count> MAX SIZE <bytes>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | MONGODB client |
| Locator and validation rule | COLLECTION 'Orders' (mongodb_collection) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `ON CONFLICT ('id') DO NOTHING` (keyword choice); `ON CONFLICT ('id') DO UPDATE` (keyword choice); optional; omitted when unset |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | required |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | MongoDB error code: a decimal number; for example `11000` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `13`: misconfigured<br>`18`: misconfigured<br>`26`: misconfigured<br>`121`: record rejection<br>`10334`: record rejection<br>`11000`: record rejection |
| Buffers | `connection_pool` (not measured, owned by client pool): connections held in a separate pool for each database server known to the driver: set by POOL SIZE MAX per database server; when full, holds back what fills it |
| Network waits | connection: name resolution, TCP and TLS: driver default, connectTimeoutMS, 10 s<br>server selection: driver default, 30 s<br>the handshake, a pool wait, and a write: unbounded |
| Driver limits | A document above the declared BSON document limit is rejected.<br>The driver sends a write again by itself: once after a network error or a retryable server error on a replica set or sharded cluster, and up to twice with its own backoff after an error the server labels as overload. A resent write carries the same transaction number, so the server applies each document once. The connection string's retryWrites, retryReads and maxAdaptiveRetries change this, and RETRY POLICY retries what the driver leaves unresolved. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |
| VALUES held at the top level | `BOOL`: Boolean; every value<br>`U8`, `I8`, `U16`, `I16`: Int32; every value<br>`U32`: Int64; every value<br>`I32`: Int32; every value<br>`U64`: Int64; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: Int64; every value<br>`F32`: Double, widened from F32, including NaN and infinities; every value<br>`F64`: Double, including NaN and infinities; every value<br>`STRING`: String; every value<br>`BYTES`: Binary with the Generic subtype; every value<br>`DATETIME`: Date, in Unix milliseconds; whole milliseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BSON type holds a DURATION losslessly<br>`DECIMAL`: Decimal128; types of up to 34 digits. CREATE and ALTER refuse wider types |
| VALUES held in a list (Array) | `BOOL`: Boolean; every value<br>`U8`, `I8`, `U16`, `I16`: Int32; every value<br>`U32`: Int64; every value<br>`I32`: Int32; every value<br>`U64`: Int64; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: Int64; every value<br>`F32`: Double, widened from F32, including NaN and infinities; every value<br>`F64`: Double, including NaN and infinities; every value<br>`STRING`: String; every value<br>`BYTES`: Binary with the Generic subtype; every value<br>`DATETIME`: Date, in Unix milliseconds; whole milliseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BSON type holds a DURATION losslessly<br>`DECIMAL`: Decimal128; types of up to 34 digits. CREATE and ALTER refuse wider types |

See the [MONGODB COLLECTION capability and mirror reference](connector-capabilities.md#mongodb-collection-emit).
<!-- connector-matrix:emit-mongodb-collection:end -->

A conflict policy names at least one target field as a quoted `VALUES` key, such as
`ON CONFLICT ('tenant', 'order_id') DO UPDATE`, and every target field must be mapped in `VALUES`.
`DO UPDATE` must also map at least one field outside its target, because those are the fields it
updates. `CREATE` and `ALTER` refuse a policy without a target, a target field that `VALUES` does
not map, and a `DO UPDATE` whose `VALUES` maps only target fields.

Either policy writes every row as an upsert: it updates one document whose target fields equal the
row's mapped values, or inserts the row's complete mapped document when no document matches.
Matching follows MongoDB's equality queries, so a null target value also matches a document that
lacks the field, and a row updates at most one document even when several match. On a match,
`DO NOTHING` leaves the document as it is, and `DO UPDATE` sets every mapped field outside the
target and keeps the fields `VALUES` does not map. Neither policy has an update-only or a replacing
form: a row that matches no document is always inserted, and a matched document is never replaced
or deleted. The rules need no index, but upserts of the same target that run at the same time, such
as from two emitters, can each insert a document. Create a unique index on exactly the target fields
to keep one document per target.

`COLLECTION` preserves its literal text, including case, spaces and Unicode. A collection name
must be nonempty, contain neither NUL nor `$`, not start with `system.`, and not contain
`.system.`. The database, one separating dot and the collection must fit Nervix's declared 120-byte
namespace budget. The locator reserves at least two bytes for the database and separator; the
complete namespace is checked against the resolved database before the emitter opens. Database
and collection lengths are UTF-8 byte lengths.

Emitters using either MongoDB `ON CONFLICT` form require MongoDB 8.0 or newer because those modes
execute each write as one client bulk write.

MongoDB clients declare their connection-pool bounds and a MongoDB connection URL, and resolve the
database their emitters write into. See [Database Client Connection Pools](database-client-pools.md)
for the accepted counts and how the driver waits for a connection:

```plexus
CREATE MONGODB CLIENT mongodb
  POOL SIZE MIN 2 MAX 8
  CONFIG {
    addr = 'mongodb://root:nervix@127.0.0.1:27017/nervix?authSource=admin',
    database = 'nervix'
  };
```

The client requires an `addr` that is a `mongodb://` URL naming its hosts; a `mongodb+srv://`
address, which needs a DNS lookup to find them, is refused. The URL's query options are delegated to
the MongoDB driver and checked by its parser at `CREATE` without resolving a hostname or connecting.
`minPoolSize` and `maxPoolSize` are refused with a `POOL SIZE` diagnostic, because the clause owns
both bounds. Every other option keeps the driver's meaning, such as `w` and `wtimeoutMS` for the
write concern, or `connectTimeoutMS` and `serverSelectionTimeoutMS` for the driver's deadlines.

The database comes from the optional `database` key, or else from the URL's path, such as `nervix`
in `mongodb://127.0.0.1:27017/nervix`; an explicit `database` overrides the path, and a client with
neither is refused at `CREATE`. A database name holds 1 to 63 bytes and none of `/`, `\`, `.`, `"`,
`$`, a space or NUL. Unknown CONFIG keys are refused. Public inspection shows an `addr` that carries
credentials or query options as `********`.

For a private certificate authority, mount a TLS resource and set `'tls_ca_file'` to the mounted CA
path. For mutual TLS, also set `'tls_cert_file'` to the PEM certificate chain and `'tls_key_file'`
to its PEM private key, and supply both identity keys together. Any of these files enables TLS by
itself, so the URL needs no `tls=true`, while a URL with `tls=false` refuses them at `CREATE`. Each
file replaces only its counterpart among the URL's TLS options, `tlsCAFile` for the CA and
`tlsCertificateKeyFile` for the identity, and keeps the driver's other TLS options, such as
`tlsAllowInvalidCertificates`. Without these keys, the URL's own TLS options apply unchanged.

The MongoDB driver reads a combined certificate/key PEM. Nervix prepares that file privately when
the client opens and retains it until the last handle to the shared client is released. The node
prepares and removes the file on its blocking threads, where the driver also parses the certificates.
The mounted source files remain separate. The connector's offline configuration check
performs no filesystem or network I/O; resource binding keeps its own validation boundary.

#### MongoDB answers and outcomes

MongoDB refuses a command, or one document of a write, with a numeric error code. The emitter
classifies the codes it declares, which also supply the **External outcomes** row above and in the
[MONGODB COLLECTION emit table](connector-capabilities.md#mongodb-collection-emit). That row writes
each code as its number alone, so the table below gives each with the name MongoDB documents it by.
Every other code, and every failure without an answer from MongoDB, is transient.

| What the emitter met | Outcome | What the emitter does |
| --- | --- | --- |
| A write MongoDB answers with `NamespaceNotFound` (26) | Misconfigured | Keeps the records the write did not settle, shows `collection 'orders' does not exist` on its [`misconfigured:` line](metrics-and-observability.md#emitter-outcomes-and-lifecycle), and writes them again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX`; it makes no collection lookup |
| A login MongoDB refuses while the client opens, such as for a wrong password | Misconfigured | Keeps its records, shows `failed to open client 'mongodb'` on its `misconfigured:` line, and opens the client again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A write MongoDB refuses with `Unauthorized` (13) or `AuthenticationFailed` (18), such as for a user that may read the collection but not write it | Misconfigured | Keeps its records, shows the refusal on its `misconfigured:` line, such as `MongoDB insert_many request failed: server code 13`, with `bulk_write` in place of `insert_many` for an `ON CONFLICT` write, and writes them again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A document MongoDB refuses with `DocumentValidationFailure` (121), because the collection's validator refuses it, or with `DuplicateKey` (11000) | Record rejection | Rejects that record through the error arms, as a `refused` error of the `publish` operation, such as `MongoDB rejected document with code 11000`, with the code as `error.external_code`, and keeps the outcomes of the write's other documents |
| A document MongoDB refuses with `BSONObjectTooLarge` (10334) | Record rejection | Rejects that record as a `destination_limit` error of the `publish` operation, with `10334` as `error.external_code`, and keeps the outcomes of the write's other documents |
| A write concern the deployment cannot satisfy | Transient | Delivers the documents the server applied, shows the failure on its `transient error:` line, such as `MongoDB insert_many write concern failed with code 100 (UnsatisfiableWriteConcern)`, and writes the others again on its `RETRY POLICY`'s backoff, as described above |
| A command or a document MongoDB refuses with any other code | Transient | Keeps the records MongoDB neither applied nor refused for good, shows the failure on its `transient error:` line, such as `MongoDB insert_many request failed`, and tries again on its `RETRY POLICY`'s backoff |
| A client open or write that gets no answer, such as after a failed server selection or a connection that cannot be opened or is lost, once any resend by the driver failed too | Transient | Keeps its records, shows the failure on its `transient error:` line, such as `MongoDB insert_many request failed: server selection failed`, and tries again on its `RETRY POLICY`'s backoff |

When a configured [`GIVE UP AFTER`](#giving-up) ends the retry of a record, its error carries the
code of MongoDB's last answer as `error.external_code`: the code of a refused command, of a write
concern the deployment could not satisfy, such as `100`, or of a document MongoDB refused without
refusing it for good, and none when that last attempt got no answer.

The user the client logs in as needs permission to insert into the collection and, under
`ON CONFLICT`, permission to update it as well. MongoDB's authorization rules determine whether
those permissions also allow the first write to create the collection.

### Iceberg

<!-- connector-matrix:emit-iceberg-table:start -->
```plexus,ignore
CREATE ICEBERG TABLE EMITTER <name>
  FROM <relay>
  TO <storage_client> TABLE 'Orders'
  (NAMESPACE 'Analytics.Events')
  (LOCATION 's3://warehouse/orders')
  (CATALOG catalog)
  (COMMIT EACH 10s MAX SIZE 64MiB)
    MODE <mode>
    VALUES { '<field>' = <expression>, ... }
  <construction>
  [BATCH MAX MESSAGES <count> MAX SIZE <bytes>]
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table.

| Capability | Declaration |
| --- | --- |
| Reference | S3 \| GCS \| AZURE_BLOB store and catalog clients |
| Locator and validation rule | TABLE 'Orders' (iceberg_table) |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `NAMESPACE 'Analytics.Events'` (string literal); required<br>`LOCATION 's3://warehouse/orders'` (string literal); required<br>`CATALOG catalog` (ICEBERG_REST client); required<br>`COMMIT EACH 10s MAX SIZE 64MiB` (composed clause); required |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |
| Connector events | None declared. |
| Instancing | single: commit through one table writer |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |
| BATCH | optional |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |
| External code (`error.external_code`) | Iceberg REST, OAuth and object storage: HTTP status or named failure; for example `403` |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | `401`: misconfigured<br>`403`: misconfigured<br>`503`: transient<br>`invalid_client`: misconfigured<br>`unauthorized_client`: misconfigured<br>`NamespaceNotFound`: misconfigured<br>`TableNotFound`: misconfigured<br>`CredentialInvalid`: misconfigured<br>`PermissionDenied`: misconfigured<br>`ConfigInvalid`: misconfigured<br>`CatalogCommitConflicts`: transient<br>`RateLimited`: transient<br>whole_operation: every answer judges a whole operation, never a single record: no answer rejects a record, and an answer no declared outcome names is transient |
| Buffers | `staged_records` (holds no data in memory, owned by connector instance): records staged on disk until a commit: set by COMMIT EACH ... MAX SIZE; when full, holds back what fills it<br>`data_file_writer` (not measured, owned by operation): rows a commit has read back from disk, laid out as the table's columns and encoded into the row group of the data file being written: driver default, a Parquet row group of 1048576 rows; when full, holds back what fills it |
| Network waits | catalog requests: unbounded<br>object-store metadata operations: stat, directory creation, rename and presign: `timeout_ms`; 1m when omitted<br>object-store reads, writes, lists, copies and deletes: `timeout_ms`; 10s when omitted |
| Driver limits | None declared. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`, `I8`, `U16`, `I16`: int; every value<br>`U32`: long; every value<br>`I32`: int; every value<br>`U64`: refused when the statement is created: Iceberg has no unsigned 64-bit type<br>`I64`: long; every value<br>`F32`: float, including NaN and infinities; every value<br>`F64`: double, including NaN and infinities; every value<br>`STRING`: string; every value<br>`BYTES`: binary; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no Iceberg type holds a DURATION losslessly<br>`DECIMAL`: decimal(P, S); types of up to 38 digits. CREATE and ALTER refuse wider types |
| VALUES held in a list (list) | `BOOL`: boolean; every value<br>`U8`, `I8`, `U16`, `I16`: int; every value<br>`U32`: long; every value<br>`I32`: int; every value<br>`U64`: refused when the statement is created: Iceberg has no unsigned 64-bit type<br>`I64`: long; every value<br>`F32`: float, including NaN and infinities; every value<br>`F64`: double, including NaN and infinities; every value<br>`STRING`: string; every value<br>`BYTES`: binary; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no Iceberg type holds a DURATION losslessly<br>`DECIMAL`: decimal(P, S); types of up to 38 digits. CREATE and ALTER refuse wider types |

See the [ICEBERG TABLE capability and mirror reference](connector-capabilities.md#iceberg-table-emit).
<!-- connector-matrix:emit-iceberg-table:end -->

```plexus
CREATE S3 CLIENT s3_main
  CONFIG {
    endpoint = 'http://127.0.0.1:9900',
    region = 'us-east-1',
    access_key_id = 'rustfsadmin',
    secret_access_key = 'rustfsadmin',
    path_style_access = true
  };

CREATE ICEBERG_REST CLIENT iceberg_catalog
  CONFIG {
    uri = 'http://127.0.0.1:8181',
    warehouse = 's3://nervix-iceberg/warehouse'
  };

CREATE ICEBERG TABLE EMITTER iceberg_notifications
  FROM notifications
  TO s3_main TABLE 'notifications'
  NAMESPACE 'analytics'
  LOCATION 's3://nervix-iceberg/tables/notifications'
  CATALOG iceberg_catalog COMMIT EACH 1m MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    'user_id' = input.user_id,
    'action' = input.action
  } FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

Iceberg emitters use explicit `VALUES` expressions and do not declare `ENCODE USING`. The referenced storage client selects the S3, GCS or Azure Blob implementation and supplies the object-store connection for table files. The `CATALOG <client>` clause references a separate `ICEBERG_REST CLIENT` that supplies the REST catalog URI and warehouse. The referenced REST catalog namespace and table must already exist; Nervix loads that table and appends data, but does not create catalog namespaces or tables implicitly. The emitter owns the Iceberg table name, catalog namespace, mapped output columns, table location, catalog client reference, and flush policy. It appends Parquet data files to an unpartitioned table and changes nothing else about it; [Iceberg data files](#iceberg-data-files) describes the files it writes and what it leaves to other tools.

`NAMESPACE '<namespace>'` is required immediately after the table name. Its dot-separated levels
preserve case: `NAMESPACE 'Analytics.Events'` selects the two catalog levels `Analytics` and
`Events`. The namespace is independent of the Nervix domain. Its literal follows the same
1–128-byte identifier alphabet as the table, with no empty level. `SHOW CREATE EMITTER` retains
the declared namespace.

`LOCATION` must be an absolute object-store URL whose scheme matches the storage client: `s3`
for `S3`, `gs` for `GCS`, and `wasb`, `wasbs`, `abfs` or `abfss` for `AZURE_BLOB`. Nervix refuses
a mismatched scheme or a URL without a bucket or container authority at `CREATE` or `ALTER`,
naming `LOCATION`, before opening either client. An Azure location also names its container
before `@` and its account's storage service in its host:
`wasb://<container>@<account>.blob.<suffix>/...` and `wasbs://...` name the Blob service, while
`abfs://<container>@<account>.dfs.<suffix>/...` and `abfss://...` name the Data Lake service. The
emitter checks the container and the service when it opens. A location that lacks either refuses
the emitter's configuration, which no later attempt can change: `DESCRIBE EMITTER` shows the
refusal, naming the location, as the emitter's [transient error](metrics-and-observability.md#emitter-outcomes-and-lifecycle),
and Nervix does not open the emitter again until it is replaced, such as by an
`ALTER ICEBERG TABLE EMITTER` that corrects `LOCATION`. `COMMIT EACH ... MAX SIZE` uses the same
positive whole-byte size syntax as `BATCH MAX SIZE`.

The four Iceberg client schemas distinguish Nervix-owned options from driver properties.
Nervix validates declared addresses, booleans and deadlines at `CREATE CLIENT`; for example,
`path_style_access = 'yes'` and `no_auth = 'yes'` are refused. A Boolean option means the value
it states: `no_auth = false` keeps the GCS client's authentication, and only `true` makes it send
unsigned requests without loading credentials. Unknown unprefixed keys are
refused rather than treated as driver settings. The generated
[client key tables](./connector-capabilities.md#s3-client) list the current keys and file roles.
S3 delegates `s3.*` and `client.*`, GCS delegates `gcs.*`, and Azure delegates `adls.*`.
The REST catalog delegates `header.*` and those storage-property namespaces. Delegated names
and values keep the driver's interpretation; a declaration is not a connectivity or credential
check, and a property the offline check cannot inspect is checked when its driver opens.
`CREATE CLIENT` also runs the object store's own property reader without opening a connection, so
it refuses an `s3.sse.type` other than `none`, `s3`, `kms` or `custom`, and any
`adls.connection-string`, whether the storage client or the catalog client sets it. The Azure
table's `LOCATION` selects its endpoint; its client supplies account and authentication options.
GCS inline credentials use the driver's Base64-encoded JSON form in `credentials_json`.

Both Iceberg clients verify an HTTPS server's certificate against the bundled WebPKI roots, the
platform's native roots and the client's own `tls_ca_file`. A client that also names `tls_cert_file`
and `tls_key_file` presents that certificate chain and private key as its identity. Each client
uses only its own files: the `ICEBERG_REST` client's for catalog requests, and the `S3`, `GCS` or
`AZURE_BLOB` client's for data-file reads and writes and for the HTTP calls of its credential
provider. Mount the resource that holds the files on each client that names them, as
[Resources](./resources.md) describes. Nervix reads the files when the emitter opens. A file it
cannot read or parse refuses the emitter's configuration, naming whether the catalog or the
object-store client's TLS failed: `DESCRIBE EMITTER` shows the refusal as the emitter's transient
error, and, as for an Azure location above, Nervix does not open the emitter again until it is
replaced. A client whose address is plain HTTP never uses its TLS files, though Nervix still reads
them when the emitter opens.

The table's file I/O receives the storage client's properties and the catalog client's
storage-namespace properties. Each Nervix-owned storage option supplies one Iceberg property:
`endpoint` supplies `s3.endpoint`, `no_auth` supplies `gcs.no-auth`, `account_name` supplies
`adls.account-name`, and so on. A delegated property supplies itself, as written. The deadline and
TLS-file options configure the clients' own HTTP transport and supply no property. The two clients
must not set the same property. Nervix refuses `CREATE` or `ALTER` of an emitter whose catalog client
sets a property that its storage client supplies, and the refusal names the property, the
storage option that supplies it and both clients. Within a storage client, the last entry for a
property is its value. The REST catalog can supply file I/O properties as well: the configuration
it answers with when the emitter first reaches it, and the configuration it returns with the table,
such as storage credentials it vends, apply wherever neither client sets the same property. For
the catalog's own requests, its configuration answer follows the Iceberg REST protocol: its
`defaults` fill catalog properties the client leaves unset, and its `overrides`, `uri` included,
replace the client's values.

The catalog and object-store HTTP clients resolve endpoint names through the node's configured
DNS resolver. Name resolution changes no URL: catalog requests keep their host names and
authentication, while OpenDAL uses the resolver for object operations and credential HTTP calls.
DNS failures enter the existing emitter initialization or commit retry path; they do not advance
the commit or ACK boundary.

GCS uses the same emitter shape with a `GCS CLIENT` and `gs://` locations:

```plexus
CREATE GCS CLIENT gcs_main
  CONFIG {
    service_path = 'https://storage.googleapis.com',
    token = '<oauth2-token>'
  };

CREATE ICEBERG_REST CLIENT iceberg_catalog
  CONFIG {
    uri = 'https://iceberg-rest.example.com',
    warehouse = 'gs://nervix-iceberg/warehouse'
  };

CREATE ICEBERG TABLE EMITTER iceberg_notifications
  FROM notifications
  TO gcs_main TABLE 'notifications'
  NAMESPACE 'analytics'
  LOCATION 'gs://nervix-iceberg/tables/notifications'
  CATALOG iceberg_catalog COMMIT EACH 1m MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    'user_id' = input.user_id,
    'action' = input.action
  } FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

Azure uses an `AZURE_BLOB CLIENT` with a `wasbs://` or `abfss://` location, or `wasb://` or
`abfs://` for plain HTTP; [Iceberg object storage](#iceberg-object-storage) describes the endpoint
Nervix reaches for each:

```plexus
CREATE AZURE_BLOB CLIENT azure_main
  CONFIG {
    account_name = 'myaccount',
    account_key = '<account-key>'
  };

CREATE ICEBERG_REST CLIENT iceberg_catalog
  CONFIG {
    uri = 'https://iceberg-rest.example.com',
    warehouse = 'wasbs://nervix-iceberg@myaccount.blob.core.windows.net/warehouse'
  };

CREATE ICEBERG TABLE EMITTER iceberg_notifications
  FROM notifications
  TO azure_main TABLE 'notifications'
  NAMESPACE 'analytics'
  LOCATION 'wasbs://nervix-iceberg@myaccount.blob.core.windows.net/tables/notifications'
  CATALOG iceberg_catalog COMMIT EACH 1m MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES {
    'user_id' = input.user_id,
    'action' = input.action
  } FLUSH EACH 10s MAX BATCH SIZE 1MiB;
```

The REST catalog is the authority for namespace and table metadata. Nervix does not write a separate object-store catalog pointer file and does not provision catalog entries from the emitter runtime path.

#### Iceberg catalog namespace and table

Before it starts writing, the emitter checks the table in the REST catalog. The operator
provisions the namespace and table. If the REST catalog says the table is missing, the emitter
checks the namespace to tell which one is absent. `DESCRIBE EMITTER` shows whether it found a
setup problem or a temporary failure. Rows delivered while the emitter is unready wait for a
successful check.

| Catalog answer | What `DESCRIBE EMITTER` shows |
| --- | --- |
| The namespace is missing | `misconfigured: namespace 'Analytics.Events' does not exist` |
| The namespace exists and the table is missing | `misconfigured: table 'Analytics.Events.orders' does not exist` |
| The catalog rejects the credentials or refuses access | `misconfigured: access to table 'Analytics.Events.orders' was refused`, with the cause |
| The lookup cannot reach a verdict during an outage | `transient error: could not verify table 'Analytics.Events.orders'`, with the cause |

A failed namespace lookup names the namespace in place of the table. The emitter uses the retry
policy's growing backoff for both misconfigurations and temporary failures;
[Iceberg answers and outcomes](#iceberg-answers-and-outcomes) gives the outcome of every answer.
The emitter checks the table again before its next write attempt when a failed commit finds the
table or its namespace gone, or another table under the same name in the catalog, as after the
table was dropped and created again, and it keeps the staged work meanwhile. A table created again
is new to the emitter: once the check accepts it, the commit writes the staged rows into new data
files for it, because the files it wrote for the old table may have gone with that table.

To move an emitter to a table in another namespace, `ALTER ICEBERG TABLE EMITTER` writes the new
`NAMESPACE` and that table's `LOCATION` in one statement, such as
`SET NAMESPACE 'Analytics.Archive', SET LOCATION 's3://warehouse/archive/orders'`, or restates the
complete destination with `SET TO`, as [Altering emitters](#altering-emitters) describes for every
entity. The replaced emitter opens the table in the new namespace, which must already exist, and
`SHOW CREATE EMITTER` and `DESCRIBE EMITTER` show the new namespace.

#### Iceberg table schema

The table check requires the registered location to equal `LOCATION`. It then matches the mapped columns to the table's current schema by
name, so `VALUES` may list them in any order:

- Every mapped column must exist in the table, and its Iceberg type must equal the table column's
  at every depth: the same primitive type, and for a `VEC` or `ARRAY` value an Iceberg list of the
  same element type.
- A table column `VALUES` leaves out must be optional, and every row writes a null into it.
- A required table column must be mapped from an expression that never produces a null. A field
  declared `OPTIONAL`, `nullif(...)`, `TRY_CAST(...)`, and `TRY_PARSE(...)` can produce one, so they are refused for a
  required column even when no row carries a null; `coalesce(...)` with an argument that is never
  null maps a nullable value into a required column.
- A table column whose nested values are required, such as a list whose elements are required, must
  be mapped from an expression whose nested values cannot be null either.

A table registered at another location, or one that breaks one of these rules, fails verification
before any row is staged. `DESCRIBE EMITTER` shows
`misconfigured: table 'Analytics.Events.orders' cannot be used as configured`, followed by the
cause, and the emitter checks the table again from `BACKOFF`, growing to its policy's `MAX`.

| Failure | Cause |
| --- | --- |
| A table the catalog registers at another location | `the catalog registers the table at 's3://warehouse/orders_v1', but the emitter uses 's3://warehouse/orders'` |
| A mapped column the table lacks | `mapped column 'user_id' does not exist in the Iceberg table` |
| A mapped column of another type | `mapped column 'user_id' has Iceberg type string, but the table requires long` |
| A required column `VALUES` leaves out | `table column 'user_id' is required, but VALUES does not map it` |
| A required column mapped from an expression that can produce a null | `table column 'user_id' is required, but the VALUES expression mapped into it can produce a null` |
| A column with required nested values mapped from an expression whose nested values can be null | `table column 'tags' requires every value nested in it, but the VALUES expression mapped into it can produce a null one` |

The comparison uses the types the emitter writes. An Iceberg `timestamptz` column stores
microseconds, so a `DATETIME` maps to a `timestamptz` column, at the top level or as a list element,
and a `timestamptz_ns` column is refused at open. An instant that falls on a whole microsecond is
written exactly, at every depth of a mapped `VEC` or `ARRAY` value such as `VEC<VEC<DATETIME>>`,
including before the Unix epoch; one with finer digits refuses its row, as [every row store refuses
a value it does not hold](#values-a-store-does-not-hold). Write `date_trunc('microsecond', <instant>)`
in `VALUES` to store it at a whole microsecond. An integer that Iceberg holds in a wider integer keeps
its value: `I8`, `U8`, `I16` and `U16` write an `int` column and `U32` writes a `long` column. Iceberg
refuses `U64` and `DURATION` mappings at `CREATE` and `ALTER`, including list elements.
A [decimal mapping](#decimal-columns) needs an Iceberg `decimal(P, S)` column with the same
precision and scale. An `ARRAY` value writes an Iceberg list of its elements, and `BYTES` writes
a `binary` column.

Every commit matches the mapped columns against the table's schema as that commit finds it, by the
same rules, and writes each mapped column into the table column of its name. An optional column
added to the table after open is written as null. A change after open that breaks one of the rules,
such as dropping, renaming or retyping a mapped column or adding a required column `VALUES` does not
map, makes the commit report the misconfiguration and name the column.
That commit enters the retry path that [Iceberg retries](#iceberg-retries) describes and keeps its
staged rows and their acknowledgements until the table can take them again or the emitter is
altered.

#### Iceberg staging and commits

Iceberg uses two explicit boundaries. `FLUSH` collects typed in-memory batches and appends each
batch's mapped rows to a local Arrow IPC staging file under the runtime temporary-file root.
Every flush appends to the same staging file until a commit begins, so the root holds one staging
file for each commit, however many batches, source relays and branches its flushes carried; rows
staged while a commit is in progress, such as during its retry backoff, start a staging file of
their own, which the commit after it publishes. `COMMIT EACH <duration> MAX SIZE <bytes>` reads the
staged rows back, writes them into Parquet data files, and appends every one of those data files
to the Iceberg table in one catalog commit. The commit
duration starts when a flush stages rows while none are staged, and rows later flushes stage join
that commit without moving it, so a row waits at most `FLUSH EACH` in memory and then at most
`COMMIT EACH` after it is staged. Staged rows that reach `MAX SIZE` are committed at once. Both
durations are domain-logical, so a paced domain's `TIME RATE` moves the flush and commit boundaries
together; the maximum batch and commit sizes, the commit retry backoff, and a drain remain
independent of domain pace. The temporary-file root defaults to `/tmp` and can be changed with
`--node-temp-directory` or `NERVIX_NODE_TEMP_DIRECTORY`.

With `BATCH MAX MESSAGES <n> MAX SIZE <bytes>`, the emitter measures the complete Parquet encoding
of each candidate file, including its footer, against the table schema it has loaded. It stages
accepted rows in segments of at most `n` rows and the declared encoded file bytes, then writes
each segment as one data file. A single row whose own Parquet file exceeds `MAX SIZE` is rejected
with a `limit` error of the `encode` operation through the error arms; rows around it
continue to staging. The file's actual size and row count are checked before the catalog append.
If the table schema changes between staging and commit so that a staged segment no longer fits,
the commit fails and retains its staged rows for retry rather than appending an over-limit file.
Without `BATCH`, the Parquet writer uses its 512 MiB rollover target; `DESCRIBE EMITTER` prints
`data file target: 512MiB` alongside `batch: none`. The commit's `MAX SIZE` counts the Arrow IPC
bytes of the staged batches, independently of each Parquet file's bound.

The emitter completion point for `MODE ACK` is the successful catalog commit. Local staging is not an
ACK boundary. Record-level expression and construction errors, and a row too large for its own
Parquet file, are attributed through the error arms before staging. See [ACK Semantics And Effective
Delivery](#ack-semantics-and-effective-delivery) for attachment and fan-out behavior.

A commit holds the rows it reads back until they are in data files. It takes consecutive staged
batches that fit Data and the Emitting Extra, admits their exact stored size before each read
and gives back the charge before reading the next group. One catalog commit appends all groups'
data files. While a group waits, `DESCRIBE EMITTER` reports `Iceberg commit waits for emitting
memory for <bytes> staged bytes`. If a single batch cannot fit, the commit reports its requested
size and the node's capacity. The staged batch and its acknowledgements remain available for
a retry.

#### Iceberg data files

Every commit writes Parquet data files, whatever the table's `write.format.default` property says,
with the Parquet library's default writer properties: uncompressed pages, dictionary encoding,
page-level statistics and row groups of at most 1,048,576 rows. The table's `write.parquet.*`
properties do not apply. Without `BATCH`, a commit writes each group of staged batches it reads back
together into data files of their own, rolling to a new file once the current one reaches 512 MiB
whatever the table's `write.target-file-size-bytes` property says. With `BATCH`, each staged
segment becomes one data file, as [Iceberg staging and commits](#iceberg-staging-and-commits)
describes.

Data files go to the table's `write.data.path` property, to its `write.folder-storage.path`
property when that is unset, and to `<table location>/data` when neither is set. Each is named
`<emitter>-<table>-<opened>-<random>-<writer>-<count>.parquet`: the emitter's and the table's
names, the Unix time in nanoseconds at which the emitter opened, a random 64-bit number drawn at
that open, the sequence number of the data-file writer that produced the file, which grows from 1
with every writer the emitter starts, and the five-digit count of the files that writer rolled,
from `00000`. Each opening of the emitter therefore names its files apart from every other's. A
commit appends its data files in one fast-append snapshot whose summary carries
`nervix.emitter.append-id`, the identity a retry looks for, as
[Iceberg retries](#iceberg-retries) describes. The snapshot's manifest and manifest list go to the
table's `write.metadata.path` property, and to `<table location>/metadata` when it is unset.

The emitter writes nothing else:

- **Partitions.** Data files carry no partition values and name the table's first partition spec,
  so the emitter appends only to a table whose current spec is that first spec, without a field.
  A table whose current spec has a field opens and stages rows, but every commit fails with
  `failed to commit Iceberg staged batches: DataInvalid => Partition value is not compatible with
  partition type` and is retried on the declared retry policy, keeping its staged rows and their
  acknowledgements. A table whose spec was later changed back to an unpartitioned one fails every
  commit too.
- **Schema changes.** The emitter never changes the table's schema; provision every column it
  maps, as [Iceberg table schema](#iceberg-table-schema) describes.
- **Encryption.** The emitter writes no encrypted data files or manifests. A table whose
  properties declare `encryption.key-id` opens and stages rows, but every commit fails before it
  writes a data file, with `the Iceberg table declares an encryption key, and the emitter writes
  no encrypted files`, and is retried on the declared retry policy, keeping its staged rows and
  their acknowledgements. A format-version 3 table that declares one fails table verification.
  Its catalog cannot load the table because Nervix gives the catalog library no key management
  client.
- **Deletes and upserts.** A commit only appends data files. The emitter writes no equality or
  position deletes, replaces no rows and overwrites no files.
- **Other catalogs.** The emitter commits through an Iceberg REST catalog, its `ICEBERG_REST`
  client, and through no other catalog implementation.

A commit writes its data files to object storage before it appends them, and a retry reuses the
files an earlier attempt finished writing for a whole group of staged batches. Files no snapshot comes
to reference stay in object storage until an orphan-file cleanup of the table removes them: those
of a group whose writing failed partway, which the retry writes again, and those of a commit that
never succeeds because the emitter ends before a retry does.

#### Iceberg object storage

The storage client's object store reads and writes the table's files in the bucket or container
that `LOCATION` names. Nervix builds it when a commit first writes a data file and keeps it for as
long as the emitter stays open, so a setting only the object store judges fails each commit rather
than the open: a missing S3 region as the store's `ConfigInvalid`, a misconfiguration, and an Azure
account the location does not name as a transient failure, as
[Iceberg answers and outcomes](#iceberg-answers-and-outcomes) describes.

- **S3.** Requests address the bucket as a virtual host, a host name under the `endpoint`, unless
  `path_style_access` is `true`, which puts the bucket in the request path instead; an
  S3-compatible store that serves buckets only as paths needs it, as the example above shows, and
  so does a bucket whose name contains a dot, which no virtual host can name. Without `endpoint`,
  requests go to the AWS endpoint of the region. `client_region` takes precedence over `region`
  when both are set; without either, the node's `AWS_REGION` or `AWS_DEFAULT_REGION` environment
  variable supplies the region, and a commit fails without one. Without `access_key_id` and
  `secret_access_key`, the driver's default credential chain applies: `disable_config_load` stops
  it reading the environment and AWS configuration files, `disable_ec2_metadata` stops it asking
  the EC2 instance metadata service, and `allow_anonymous` set to `true` sends unsigned requests.
  Of the delegated properties, the object store reads `client.assume-role.arn`,
  `client.assume-role.external-id` and `client.assume-role.session-name`, which assume that role
  for its requests, and `s3.sse.type`: `s3` selects SSE-S3, `kms` selects SSE-KMS with
  `s3.sse.key` as its key, and `custom` selects SSE-C with `s3.sse.key` and `s3.sse.md5`.
- **GCS.** `credentials_json` or `token` authenticates the requests; without either, the driver's
  default credentials apply, which `disable_config_load` and `disable_vm_metadata` narrow.
  `no_auth` set to `true` sends unsigned requests and loads no credentials, and `allow_anonymous`
  set to `true` sends unsigned requests. `service_path` replaces the default endpoint.
- **Azure.** Every Azure location is reached through its account's Data Lake endpoint, with its
  container as the file system: `https://<account>.dfs.<suffix>` for `wasbs` and `abfss`, and
  `http://<account>.dfs.<suffix>` for `wasb` and `abfs`. When the client sets `account_name`, the
  location must name that account. `account_key`, `sas_token`, or `tenant_id` with `client_id` and
  `client_secret` authenticate the requests, and `authority_host` replaces the default sign-in
  authority.

Any other delegated property reaches the REST catalog's property map as written, and the object
store ignores it.

#### Iceberg retries

The emitter's declared `RETRY POLICY` is the only retry of a failed table check, staging write or
commit, and of an open that failed for another reason than a refused configuration, which Nervix
does not try again. The emitter waits from the policy's `BACKOFF`, increasing to `MAX` after further
failures, and keeps the acknowledgements of its staged rows alive meanwhile. The catalog library's
own commit retries are disabled, and the REST catalog's HTTP client sends each catalog request
once. An object-store call makes one attempt too: OpenDAL has no retry layer, and the object-store
HTTP client resends no request.

Set `timeout_ms` in the `S3`, `GCS` or `AZURE_BLOB` client's `CONFIG` to bound each object-store
operation, including DNS, connection, TLS and credential requests. It also bounds each read or
write call of a streaming object. If omitted, metadata operations (stat, directory creation, rename
and presign) allow 60 seconds, and reads, writes, lists, copies and deletes allow 10 seconds. A call that runs out of its deadline fails the attempt it
belongs to, and with `timeout_ms` set the failure names the key and its bound. Nervix sets no
deadline on REST catalog requests: a request the catalog accepts and never answers waits until its
connection fails or a stop ends the wait. The operator and the initial table's effective storage
settings are retained across table metadata refreshes; changing those settings requires reopening
the emitter.

Commit conflicts and outages in the catalog or object store follow the ordinary retry schedule.
A dropped table, an incompatible schema and refused storage or catalog credentials use the
policy's growing delay from `BACKOFF` to `MAX`; [Iceberg answers and outcomes](#iceberg-answers-and-outcomes) gives the
outcome of every answer. Nervix reports these causes in runtime and drain status, retaining the
affected staged rows and acknowledgements. A commit rejects no row: its outcome applies to every
row it covers.
While a failed commit waits for its retry, the emitter takes no new input from its relays. A row
that reaches a relay during the backoff waits upstream unless a stop drains the relays. The rows a flush stages
before the retry are therefore input the emitter's `COLLECT FOR` policy held, which comes due
during the backoff, and the relay input a stop drains. A commit publishes the rows staged when it
began, so those rows are not in its data files: they start a staging file of their own, and the
retry first appends what the commit began with and then commits the newer rows in a commit of
their own. A retry still publishes
everything staged, and acknowledges only rows a catalog commit holds.

Under `GIVE UP AFTER`, the staged rows give up once the limit has passed since the first failed
commit attempt: the emitter drops them with their staging files and reports them as a batch
failure, as [Giving up](#giving-up) describes, and takes new input again.

Each commit names its append with an identity it records in the snapshot it adds. A commit whose
catalog answer fails or is lost reloads the table, and the commit and every retry of it look for
that identity in the current snapshot's history before appending, so a retry never appends the
same staged rows twice. Rows are still appended again when their ingestor redelivers them: after a
lost upstream ACK, after an attached sibling emitter fails, or after the emitter ends before a
retry learns whether the catalog applied its commit, because it ended without acknowledging the
rows it still held staged. Iceberg appends are not idempotent.

#### Iceberg answers and outcomes

Two outside systems answer an Iceberg emitter: the REST catalog, which answers its table checks and
its commits, and the object store, which answers the reads and writes of the table's files. The
emitter classifies the answers it declares, which also supply the **External outcomes** row above
and in the [ICEBERG TABLE emit table](connector-capabilities.md#iceberg-table-emit). That row writes
an answer as the catalog's HTTP status, as an OAuth error code of the catalog's token endpoint, or
as the name the Iceberg library, the object store or its request signer gives the answer, which
the table below explains. It ends with what the emitter declares about every answer: each one
judges a whole operation, and an answer the row does not name is transient.

No answer rejects a record. A table check or a commit judges the destination, not a row, so its
outcome applies alike to every row it covers, and the emitter keeps those rows, staged with their
acknowledgements, until a commit holds them or the emitter gives them up. The emitter rejects a row
only before it stages it, as [Iceberg staging and commits](#iceberg-staging-and-commits) describes.

A failure that got no answer has no code of an outside system to carry: a request whose connection
is refused or lost, whose host name does not resolve or that runs past its deadline, and a
storage configuration that OpenDAL refuses before it sends any request, such as an `S3` client
without a region. A server error (`5xx`) other than the catalog's `503` carries no code either. The
row does not name it, and the Iceberg library and OpenDAL keep no status the emitter could read
for the catalog's `500`, `502` or `504` to a commit or for any server error of the object store.
The emitter's own findings about a table it checked, a location other than `LOCATION` or columns
the mapped values cannot be written into, are not answers either, and carry no code.

| What the emitter met | Outcome | What the emitter does |
| --- | --- | --- |
| A table check that finds no namespace of the configured name, or the namespace without the table | Misconfigured | Stays unready, shows the missing namespace or table on its [`misconfigured:` line](metrics-and-observability.md#emitter-outcomes-and-lifecycle), such as `table 'Analytics.Events.orders' does not exist`, and checks again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A table check that finds the table registered at another location than `LOCATION`, or a table the mapped columns cannot be written into | Misconfigured | Stays unready, shows `table 'Analytics.Events.orders' cannot be used as configured` on its `misconfigured:` line, followed by the cause [Iceberg table schema](#iceberg-table-schema) lists, and checks again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A table check the catalog refuses with `401` or `403`, or its token endpoint with `invalid_client` or `unauthorized_client` | Misconfigured | Stays unready, shows `access to table 'Analytics.Events.orders' was refused` on its `misconfigured:` line, followed by the answer, such as `403 Forbidden`, and checks again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A table check the catalog answers with `503` or with an answer the row does not name, or that gets no answer, such as after a lost connection or a failed name lookup | Transient | Stays unready, shows `could not verify table 'Analytics.Events.orders'` on its `transient error:` line, followed by the cause, and checks again on its `RETRY POLICY`'s backoff |
| A commit the catalog answers that the table does not exist (`TableNotFound`), because the table or its namespace is gone | Misconfigured | Keeps its staged rows and their acknowledgements, shows `failed to commit Iceberg staged batches` on its `misconfigured:` line, and checks the table again, as in the rows above, before it tries the commit again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A commit the catalog refuses with `401` or `403`, or its token endpoint with `invalid_client` or `unauthorized_client`; an object-store request refused for its credentials or permissions (`PermissionDenied`, `CredentialInvalid`); an object store that answers that the storage client's bucket does not exist (`ConfigInvalid`); or a storage configuration OpenDAL refuses before it sends any request, such as an `S3` client without a region | Misconfigured | Keeps its staged rows and their acknowledgements, shows `failed to commit Iceberg staged batches` on its `misconfigured:` line, followed by the answer or the refused configuration, and tries the commit again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX` |
| A commit whose table no longer takes the mapped columns, after a change since the check | Misconfigured | Keeps its staged rows and their acknowledgements, shows the column and its cause on its `misconfigured:` line, and tries the commit again from `BACKOFF`, increasing the delay up to its `RETRY POLICY`'s `MAX`, as [Iceberg table schema](#iceberg-table-schema) describes |
| A commit conflict (`CatalogCommitConflicts`); a request over its rate limit (`RateLimited`); a catalog `503`; a catalog `500`, `502` or `504`, after which the fate of the commit is unknown; a server error of the object store; or a request that gets no answer, such as after a refused or lost connection, a failed name lookup or an object-store call past its `timeout_ms` | Transient | Keeps its staged rows and their acknowledgements, shows `failed to commit Iceberg staged batches` on its `transient error:` line, and tries the commit again on its `RETRY POLICY`'s backoff, first looking for its append in the table's history, as [Iceberg retries](#iceberg-retries) describes |
| A commit that fails for another reason, such as a table with a partition field or one that declares an encryption key, as [Iceberg data files](#iceberg-data-files) describes, or an Azure account the location does not name | Transient | Keeps its staged rows and their acknowledgements, shows the failure on its `transient error:` line, and tries the commit again on its `RETRY POLICY`'s backoff |

When a configured [`GIVE UP AFTER`](#giving-up) ends the retry of rows the emitter holds before it
stages them, such as while its table check fails, their error carries the last failure's answer as
`error.external_code` where the **External outcomes** row names it: `403` or `503` from the
catalog, for example. It carries none after a failure that got no answer, such as a catalog Nervix
could not reach, a server error other than the catalog's `503`, a missing namespace or table, a
table that cannot be used as configured, a failure to open the emitter, or an answer the row does
not name. Rows the emitter staged give up together, as a batch failure whose report names no row,
as [Giving up](#giving-up) describes.

### Prometheus

<!-- connector-matrix:emit-prometheus-exposition:start -->
```plexus,ignore
CREATE PROMETHEUS EXPOSITION EMITTER <name>
  FROM <relay>
  TO <endpoint>
  (METRIC 'orders_total' HELP 'Completed orders' COUNTER | METRIC 'queue_depth' HELP 'Queue depth' GAUGE | METRIC 'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
  (MAX SERIES 10000)
    VALUES { <field> = <expression>, ... }
  [LABELS {'region' = region}]
  <construction>
  FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. This entity takes no MODE clause.

| Capability | Declaration |
| --- | --- |
| Reference | PROMETHEUS endpoint |
| Locator and validation rule | Not offered: The referenced PROMETHEUS ENDPOINT owns the host and path scraped by Prometheus, and METRIC names the exposed metric family; this body has no separate external-name locator. |
| Modes (complete bodies after MODE) | None (no MODE clause) |
| Options in statement order | `METRIC 'orders_total' HELP 'Completed orders' COUNTER` (composed clause); `METRIC 'queue_depth' HELP 'Queue depth' GAUGE` (composed clause); `METRIC 'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)` (composed clause); required<br>`MAX SERIES 10000` (positive count); required<br>`LABELS {'region' = region}` (named expressions); optional; omitted when unset |
| Headers | Not offered: Exposition metrics carry labeled numeric samples in Prometheus text format on a domain PROMETHEUS ENDPOINT; transport headers are not a per-record mapping. |
| Connector events | None declared. |
| Instancing | single: expose one metric family per emitter |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |
| BATCH | unavailable: update in-memory exposition series directly |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |
| Batch transformation required | no |
| Envelope | Not offered: This implementation updates in-memory Prometheus series directly from VALUES and LABELS; it declares no per-record envelope clauses. |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; metric values and labels are declared in VALUES and LABELS. |
| External code (`error.external_code`) | Not offered: Rows are validated and applied in memory to the endpoint's Prometheus registry; no external service answers with a code. |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |
| Buffers | `exposed_series` (not measured, owned by connector instance): the series held for exposition (for histograms, MAX SERIES × (buckets + 3) samples): set by MAX SERIES; when full, rejects a row that would create a new series under the emitter's message-error policy; existing series keep updating |
| Network waits | The connector waits on no network peer of its own. |
| Driver limits | None declared. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [PROMETHEUS EXPOSITION capability and mirror reference](connector-capabilities.md#prometheus-exposition-emit).
<!-- connector-matrix:emit-prometheus-exposition:end -->

```plexus
CREATE VHOST telemetry telemetry.example.com;
CREATE PROMETHEUS ENDPOINT orders_metrics ON telemetry PATH '/metrics';

CREATE PROMETHEUS EXPOSITION EMITTER orders_total
  FROM orders
  TO orders_metrics
  METRIC 'orders_total' HELP 'Completed orders' COUNTER
  MAX SERIES 10000
  VALUES { value = 1 }
  LABELS { 'region' = input.region, 'status' = input.status }
  FLUSH IMMEDIATE
  ON REJECTED ERROR LOG;

CREATE PROMETHEUS EXPOSITION EMITTER latency_seconds
  FROM orders
  TO orders_metrics
  METRIC 'latency_seconds' HELP 'Request latency in seconds' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
  MAX SERIES 10000
  VALUES { value = input.elapsed_seconds }
  LABELS { 'region' = input.region }
  FLUSH IMMEDIATE
  ON REJECTED ERROR LOG;
```

A `PROMETHEUS EXPOSITION EMITTER` exposes `COUNTER`, `GAUGE`, or `HISTOGRAM` series on a domain
`PROMETHEUS ENDPOINT` so Prometheus can scrape them in text exposition format. It names an
endpoint (`TO <endpoint>`), takes no client, no codec, no `MODE`, no `BATCH`, and no `INSTANCES`.

- `METRIC '<name>' [HELP '<text>'] (COUNTER | GAUGE | HISTOGRAM BUCKETS (<bound>, ...))` declares
  the metric family name (validated against `[a-zA-Z_:][a-zA-Z0-9_:]*`), optional non-empty `HELP`
  text, and metric kind. When `HELP` is omitted, no `# HELP` line is emitted.
  - `BUCKETS (...)` is required for `HISTOGRAM` and refused for `COUNTER` and `GAUGE`. The list
    must contain at least one finite bound in strictly increasing order and must not include
    explicit `+Inf` (Prometheus appends the `+Inf` bucket automatically).
  - Multiple exposition emitters in the same domain may share a metric family name only when their
    kind, `HELP`, label names, and (for histograms) bucket upper bounds agree.
- `MAX SERIES <n>` bounds the number of distinct label sets the emitter holds in memory. A
  histogram series holds `buckets + 3` samples (one cumulative `_bucket` per finite bound,
  `le="+Inf"`, `_sum`, and `_count`), so its documented memory bound is
  `MAX SERIES × (buckets + 3)` samples. A row that would introduce a new label set beyond
  `MAX SERIES` is rejected as a `LIMIT` message error under the emitter's error arms rather than
  failing the emitter.
- `VALUES { value = <expression> }` takes the unquoted lower-case key `value` (unknown,
  wrong-case, repeated, or quoted keys are syntax errors at the key) and accepts an integer-family
  or `F64` expression. Counters add
  each non-negative value (`inc_by`); gauges replace the series value (`set`, last row wins within
  a write); histograms observe each finite value (`observe`), exposing cumulative `_bucket` lines
  (including `le="+Inf"`), `_sum`, and `_count`. Null values, non-finite floats (`NaN`, infinities),
  and negative counter increments are rejected as `VALIDATION` message errors.
- `LABELS { '<name>' = <expression>, ... }` is optional and accepts `STRING` expressions only,
  with no implicit stringification. Every label name must match `[a-zA-Z_][a-zA-Z0-9_]*`;
  `__`-prefixed names as well as `domain` and `emitter` are refused at `CREATE` and `ALTER`, and
  `le` is additionally refused on `HISTOGRAM` emitters because Prometheus reserves it for bucket
  upper bounds. Nervix attaches `domain` and `emitter` automatically to every exposed series. A
  row with a null label value is rejected as a `VALIDATION` message error. Because the endpoint is
  unauthenticated external emission, sensitive expressions in `VALUES` or `LABELS` require explicit
  leakage.
- Series are held only on the node that owns the emitter unit; scraping the endpoint on another
  live node in the domain returns an empty exposition for that emitter. Closing or dropping the
  emitter unregisters its collector from the endpoint's exposition registry so no stale family
  remains.
- **Lifecycle guarantees and non-guarantees:**
  - **Owner failover:** when the owning node stops or is killed, the family disappears from its
    exposition and appears on the new owner starting from empty (counters reset to zero). No node
    ever exposes two copies of a family; rows acknowledged before the move are counted once on the
    old owner, and rows replayed after the move are counted on the new owner only.
  - **Drain and stop:** a node drain finishes the emitter with `NothingHeld` and unregisters its
    collector from the endpoint's exposition registry before the route answers subsequent scrapes,
    so a scrape never observes a family of an emitter that ended.
  - **`ALTER` and `DROP`:** an `ALTER` changing the metric name, kind, `HELP`, labels, histogram
    buckets, or `MAX SERIES` stops and unregisters the old collector and replaces the series set
    from empty, while sibling emitters sharing the endpoint keep serving uninterrupted.
    `DROP EMITTER` removes the dropped emitter's family immediately without interrupting sibling
    emitters.
  - **Domain `STOP` and `START`:** `STOP` withdraws the endpoint (`404`); `START` republishes the
    route and all families start from empty.
  - **Node restart:** a restarted non-owner answers `503` before its routes install and an empty
    `200` exposition once routes install, never exposing stale series.
  - **Host metrics and `DESCRIBE EMITTER`:** the host counts delivered
    (`nervix_messages_total` with `target_kind="EMITTER"`, `direction="sent"`) and rejected
    (`nervix_emitter_records_rejected_total`, such as `code="limit"` for `MAX SERIES` and
    `code="validation"` for invalid values or null labels) rows as for every emitter.
    `DESCRIBE EMITTER` reports the live series count against `MAX SERIES` as
    `exposition_series: <active>/<max_series>`.

## Codec Behavior On Emission

`ENCODE USING <codec>` follows the emitter it encodes for, because whether a codec applies is a
property of the emitter. Kafka, Pulsar, RabbitMQ, Redis, MQTT, NATS, ZeroMQ, SQS and Sentry publish an
encoded payload and require it. ClickHouse, Elasticsearch, Postgres, MySQL, MongoDB and Snowflake
map columns or fields with `VALUES`
and do not take a codec. OTEL maps signal fields and attributes with `VALUES` and takes no codec.
Iceberg writes typed records and takes none. Prometheus exposition maps `VALUES` and `LABELS`
directly and takes no codec.

JAQ-native codecs can reshape outbound payloads with `ON EMITTING` before writing the selected
format:

```plexus
CREATE IF NOT EXISTS JAQ JSON CODEC notification_codec
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS ON EMITTING '{payload: .}';
```

That lets the emitter publish a different JSON envelope for each outbound row without changing the declared relay schema.

## ACK Semantics And Effective Delivery

Nervix composes per-hop ACKs. The effective delivery semantics of an ingestor-to-emitter path are the
observable duplicate and loss behavior produced by the ingestor delivery mode, the emitter's
publishing `MODE`, its attachment, and the external service. They are not the ACK mechanics of any
one hop.

Publishing `MODE` selects the emitter completion point at which the emitter considers a record
delivered. Attachment determines whether that outcome participates in the upstream ACK chain:

- `ATTACHED`: emitter success or failure at the selected emitter completion point stays part of the
  upstream ACK chain.
- `DETACHED`: relay fan-out acknowledges upstream immediately. The emitter still waits for its
  declared confirmations, applies its retry policy, error-routes record failures, and exerts local
  backpressure, but that outcome cannot delay, retry, or fail the ingestor ACK.

Confirming broker modes and request/response `ACK` modes are at least once. A confirmation timeout
or lost response is not proof that the service rejected a record, so retry can duplicate it. The
parallel window limits how many records are exposed to that ambiguity at one time, and Nervix
resends only records not yet confirmed or definitively rejected. With the
[batching clause](#batching) the unit is the batch payload: a retry resends exactly the payloads not
yet confirmed or rejected, with the bytes and members they were first written with. `NO ACK`, MQTT QoS 0, Core NATS,
Redis Pub/Sub, and ZeroMQ expose earlier acceptance boundaries and can lose acknowledged records
after a crash or downstream failure. A stop sends what a Kafka producer still queues, waits for
accepted Pulsar messages' receipts, flushes what a Core NATS client still holds after a write ran
out of `timeout_ms`, and waits for an MQTT QoS 0 client to send the publishes it still holds, within
the stop's deadline; see [Finishing an emitter](./connector-contract.md#finishing-an-emitter). External
broker durability and
idempotence settings remain the user's client and service configuration.

When one source record reaches multiple emitters or multiple attached routes, the upstream ACK
completes only after every attached emitter reaches its emitter completion point. A failure on any
attached path reopens ingestor retry for the record on all paths. An emitter that already published
successfully may therefore receive the record again because a sibling emitter failed. This applies to
every emitter without idempotent writes. Iceberg is the canonical case: rows can be appended to the
table again after a sibling emitter fails.

This sibling-retry case assumes an ingestor mode that retries when an attached ACK fails or is lost. A
no-ACK ingestor cannot create that retry duplicate, but it can lose the record instead.

A WASM processor on the path adds one more retry of the same kind. It dispatches a guest callback's
output before the checkpoint of the guest's state completes and holds back only the ingestor ACK, so
a checkpoint that fails negatively acknowledges records whose output an emitter may already have
published, and the ingestor redelivers them. See
[Recovery, Replay And Duplicates](wasm-processor-guests.md#recovery-replay-and-duplicates).

A terminal node on the path ends the upstream ACK chain; [Pass-through and terminal
nodes](data-plane-concurrency.md#pass-through-and-terminal-nodes) lists which node kinds are
terminal. A window processor is one. It confirms each input row as it admits the row into its
state, and each result it emits starts an acknowledgement of its own, so an
`ATTACHED` emitter of a window's results never holds back, fails or retries the source's ACK, and a
failed result sends no input record again. A crash can lose the rows a window confirmed after its
newest saved copy; see
[Window Acknowledgements And Recovery](processors.md#window-acknowledgements-and-recovery).

Every `DETACHED` path has a common loss window: a process can fail after relay fan-out acknowledges
upstream but before the emitter reaches its declared emitter completion point. The table below calls
out the additional mode- and transport-specific duplicate and loss conditions.

| Emitter | Duplicate conditions (`ATTACHED`) | Additional loss conditions | Idempotency available in Nervix |
| --- | --- | --- | --- |
| Kafka | `ACK` retry after an ambiguous delivery report or timeout; librdkafka's own resend after a lost broker answer unless the client enables idempotence; either mode after a lost upstream ACK or attached sibling failure | `NO ACK` can lose a record after local producer-queue admission; broker durability follows Kafka client and topic configuration | None; Kafka producer idempotence is pass-through client configuration, which keeps librdkafka's own resends from storing a record twice but not a retry the emitter sends after `ACK TIMEOUT` |
| Pulsar | `ACK` retry after an ambiguous broker receipt; either mode after a lost upstream ACK or attached sibling failure | `NO ACK` does not expose broker failures after producer acceptance; retention and durability remain broker policy | None |
| NATS | JetStream retry after an ambiguous `PubAck`; Core `NO ACK` retry of a write that timed out or lost its connection only with `ON LOST IN FLIGHT RESEND`, including records the server may already have received; either mode after a lost upstream ACK or attached sibling failure | Core NATS `NO ACK` confirms only a local drain and flush on the write's connection, so a later connection failure can lose what the server has not read. `ON LOST IN FLIGHT ASSUME DELIVERED` can count an uncertain record as delivered when the server missed it; `FAIL` sends its unknown outcome to the emitter's error arms | On a `NATS STREAM` emitter, `MESSAGE ID`: JetStream does not store again a message whose `Nats-Msg-Id` its stream stored within the stream's duplicate window, which the stream's operator configures. A retry carries the ID its first attempt carried, and an ID computed from the record's own fields also covers its redelivery within that window. Core `NO ACK` offers none |
| RabbitMQ | `ACK` retry after a nack, timeout or lost confirm. `NO ACK` with `ON LOST IN FLIGHT RESEND` can repeat a written message after a lost round-trip answer. Either mode can repeat a message after a lost upstream ACK or attached sibling failure. | Without `MANDATORY`, the broker drops a message no binding routes and Nervix reports it delivered. `ON LOST IN FLIGHT ASSUME DELIVERED` can acknowledge a message the broker missed. `FAIL` reports each uncertain message to the error arms. Persistence requires `PERSISTENT` and a provisioned durable queue. | None |
| SQS | Retry after an ambiguous `SendMessage` or `SendMessageBatch` result, lost ACK, or attached sibling failure | Any failure after detached relay acceptance; SQS retains its own at-least-once behavior | On a FIFO queue, `DEDUPLICATION ID` or the queue's content-based deduplication: SQS does not deliver again a message whose id, or body, it accepted within the previous five minutes. A retry carries the id and body its first attempt carried, and an id computed from the record's own fields also covers its redelivery within that interval |
| MQTT | QoS 1 or 2 retry after an ambiguous handshake or a missed `ACK TIMEOUT`, as a new publish beside the client's own publish of the record, answered late or sent again after a reconnect that resumes the session; at QoS 1, the client's own resend after a reconnect of a publish whose `PUBACK` the lost connection carried away; any mode after a lost upstream ACK or attached sibling failure | QoS 0 can lose a record after client acceptance; later delivery follows the configured broker and session guarantees | None |
| Redis Pub/Sub | Retry after a `PUBLISH` whose answer missed the client's `timeout_ms` or was lost with its connection, which Redis may already have delivered; retry after Redis accepts `PUBLISH` but the Nervix ACK is lost, or after attached sibling failure | Any failure after detached relay acceptance; subscribers that are absent or disconnected miss the message | None |
| ZeroMQ | Retry after socket send acceptance followed by lost ACK or attached sibling failure | Any failure after detached relay acceptance; socket send does not establish durable receiver storage | None |
| Syslog COLLECTOR | Retry after a connection or write failure, including a partial frame write or timeout; lost upstream ACK or attached sibling failure can repeat an accepted frame | Local socket acceptance and flush do not establish remote receipt or durable storage; UDP can lose datagrams | None |
| Sentry | Retry after an ambiguous HTTP result, which sends the same envelope and `event_id` again; lost ACK; or attached sibling failure | Any failure after detached relay acceptance; an accepted event can still be subject to Sentry service policy | None |
| OTEL | Retry after an ambiguous Export result, which resends the same request bytes; lost ACK; or attached sibling failure | Any failure after detached relay acceptance; `partial_success` acknowledges the whole request, so receiver-rejected records in that response are lost | None |
| HTTP | Retry after a lost response, failed connection, or timeout following an endpoint that applied the request; a lost ACK or attached sibling failure | Any failure after detached relay acceptance; a status its `ON RESPONSE` arms call `OK` delivers on its headers, so an endpoint that later fails its own processing loses the record | None; the endpoint can deduplicate by a stable key the codec writes into the body |
| ClickHouse | `ON LOST IN FLIGHT RESEND` can repeat rows after an insert starts uploading and loses its result. A lost upstream ACK or attached sibling failure can also lead to a retry. | `ASSUME DELIVERED` acknowledges rows ClickHouse may have missed. `FAIL` sends uncertain rows to the error arms. Detached relay acceptance can precede a later delivery failure. | None |
| Postgres | Retry after an ambiguous transaction result, lost ACK, or attached sibling failure | Any failure after detached relay acceptance; a committed insert can survive a crash before Nervix observes success | `ON CONFLICT` |
| MySQL | Retry after an ambiguous transaction result, lost ACK, or attached sibling failure | Any failure after detached relay acceptance; a committed insert can survive a crash before Nervix observes success | `ON CONFLICT` |
| MongoDB | Retry after a write the server never answered, lost ACK, or attached sibling failure; a failed write concern adds none, since its retry carries only the documents the write left unresolved | Any failure after detached relay acceptance; a committed write can survive a crash before Nervix observes success; a document the server applied under a write concern it could not satisfy is delivered, and lost if the deployment later rolls the write back | `ON CONFLICT` |
| Snowflake | Redelivery after a lost ACK or attached sibling failure. After a lost answer the emitter asks about the same insert again, which can add its rows a second time only where Snowflake no longer knows the request ID or still runs the first request; see [Lost Snowflake answers](#lost-snowflake-answers) | Any failure after detached relay acceptance; an insert can be in the table although the node crashed before it saw the answer | None; inserts append rows |
| Iceberg | Redelivery after a lost ACK, an attached sibling failure, or an emitter that ended before a retry learned whether the catalog applied its commit; appends repeat rows | Crash before catalog commit loses staged work unless the attached ingestor redelivers; detached mode accepts that loss | None; appends are not idempotent |
| Prometheus Exposition | Redelivery after a lost upstream ACK or attached sibling failure increments a counter again (gauges overwrite with the latest value); rows replayed after owner failover are counted on the new owner only | In-memory series are cleared on owner failover, node drain, `ALTER`, `DROP`, and domain `STOP`/`START` (counters reset to zero); detached mode does not hold upstream ACKs | Gauges overwrite the series value; counters are additive |

The [publishing-mode table](#publishing-modes) names each transport's exact completion point.
`ATTACHED` waits only for that declared point and cannot make an earlier `NO ACK` boundary durable.
Kafka and Pulsar `NO ACK`, MQTT QoS 0, Core NATS, Redis Pub/Sub, and ZeroMQ can still lose a
message after Nervix observes client-side acceptance, and RabbitMQ `NO ACK` after the broker's
channel has taken it. `DETACHED` cannot turn a confirming mode into fire-and-forget inside the
emitter; it changes only whether the result participates upstream.

Emit a stable idempotency key at ingestion, for example with `uuid_v7()`, and carry it through the
graph. Downstream consumers and queries can use that key to suppress retries within that admitted
record's fan-out. An identifier provided by the external system is stronger because it also survives
a fresh ingestor redelivery. Generate the key once; regenerating it on a downstream route defeats the
purpose.

For Postgres, MySQL, and MongoDB, use `ON CONFLICT` against a stable key. This preserves
at-least-once delivery attempts while making the resulting table or collection state
effectively-once for that conflict contract.

Iceberg and Snowflake appends are not idempotent. Deduplicate by the stable key at query time or in
downstream compaction or `MERGE` work. Nervix does not isolate sibling-emitter retries by changing
ACK mechanics. That is an [accepted tradeoff](#accepted-tradeoff-shared-retry).

### Accepted Tradeoff: Shared Retry

One input ACK represents all attached descendants. This keeps ACK composition small and preserves
backpressure across the graph. It also means one attached failure retries successful siblings.
Nervix accepts that coupling instead of maintaining a transactional per-emitter commit ledger.

### Graph Design

When the same records feed a non-idempotent emitter and other emitters, consider `DETACHED` mode for a
non-critical path or separate relays with separate ACK boundaries per emitter so one emitter's failure
does not drive duplicates into another. `DETACHED` makes that path at-most-once relative to the
upstream ACK: the emitter still confirms and retries according to `MODE`, but a crash after the
detached ACK can lose its in-memory work without causing ingestor redelivery.

See [Data Plane](data-plane.md#ack-composition) for the relay fan-out mechanics and
[What It Is Not](what-it-is-not.md) for the persistence boundary.
