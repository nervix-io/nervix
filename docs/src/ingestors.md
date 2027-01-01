# Ingestors

*Plexus, the Nervix graph definition language.*

Ingestors are the entry points into the runtime graph.

A typical ingestor:

```plexus
CREATE PARAMETRIZER by_user
  SCHEMA user_branch TTL 5m MAX BRANCHES 100 EVICT LRU;

CREATE IF NOT EXISTS KAFKA TOPIC INGESTOR kafka_notifications
  FROM kafka_main
  TOPIC 'notifications'
  OFFSET BY CONSUMER GROUP 'nervix_consumer' START AT LATEST
  INSTANCES 1
  MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
  ON QUIESCE SUSPEND DECODE USING notification_codec
  TIMESTAMP NOW
  TO notifications
    INHERIT ALL
    PARAMETRIZED BY by_user
    SET user_id = message.user_id
    FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

An ingestor statement names the connector and the entity it reads in its head, as one phrase
before `INGESTOR`: `KAFKA TOPIC` consumes a Kafka topic, `HTTP ENDPOINT` serves a Nervix HTTP
endpoint, and `CLIENT PRODUCER` admits batches that applications submit. The body after `FROM`
names no connector and holds only that pair's clauses; see
[Supported Ingestor Types](#supported-ingestor-types). Completion offers each head as one item,
such as `KAFKA TOPIC INGESTOR`. `ALTER` repeats the stored ingestor's connector and entity, so an
alteration never changes what an ingestor reads; to read another connector or entity, drop the
ingestor and create it again. `DROP INGESTOR`, `DESCRIBE INGESTOR`, `SHOW CREATE INGESTOR`,
`SHOW INGESTORS`, and relocation address an ingestor by its name alone.

```plexus,ignore
CREATE [IF NOT EXISTS] <CONNECTOR> <ENTITY> INGESTOR <name>
  FROM <body>
  [DECODE USING <codec>]
  [TIMESTAMP NOW | TIMESTAMP AT <field> | TIMESTAMP AT metadata.<field>]
  [FILTER WHERE <expression>]
  [MEMORY REQUEST <bytes>]
  [ON <class> ERROR [WHERE <condition>] <actions> [RETHROW] ...]
  TO <relay> <route body>
  [TO <relay> <route body> ...];
```

`DECODE USING` is required under every head except `CLIENT PRODUCER`, which decodes nothing and
does not accept it. A client the body names must be a client of the head's connector, and an
endpoint must have the kind selected by the head; completion after `FROM` offers only those.
Any other reference is refused when the statement is applied, naming both kinds, such as
`requires a KAFKA client, but client 'cache' is a REDIS client`. `SHOW CREATE INGESTOR` renders the
complete statement under its head. `DESCRIBE INGESTOR` prints the pair, reference and locator on
its `from:` line, such as `from: KAFKA TOPIC kafka_main TOPIC 'Orders'`. The following rows show
`options: OFFSET BY CONSUMER GROUP 'Readers' START AT LATEST INSTANCES 1`, `mode: NO ACK`, and
`quiesce: SUSPEND`.
The shared [inspection block](connector-contract.md#shared-entity-presentation) then reports its
envelope, batching, output flush policies, the ingestor's own numbered error arms and every
route's numbered error arms. `SHOW INGESTORS` prints the pair alone, such as `from=KAFKA TOPIC`.

Before reading, a connector checks an input that must already exist where the external service
offers a read-only lookup. A confirmed missing input appears by kind and name under
`misconfigured:` in `DESCRIBE INGESTOR`. The per-entity
[verification table](connector-contract.md#verification-of-provisioned-entities) lists the checks,
their permissions and when a service can provision the input as part of its own behavior.

Every ingestor defines:

- the destination relay or relays
- the codec used for decoding, or for a [client ingestor](#client-ingestors) the schema its
  batches carry
- a route-local outgoing parametrization
- a flush policy for every destination relay
- the error arms of every destination relay, when it handles errors of its rows
- the ingestor's own error arms, when it handles the failures that come before its routes
- the timestamp source
- the connector and entity it reads, and the ingestor body that follows `FROM`
- the delivery mode
- the ingestor-specific quiesce mode and every variable it requires
- optional node-level `FILTER WHERE` and route-local `INHERIT` / `SET` / `WHERE`
- optionally the memory one branch normally uses, `MEMORY REQUEST`, which Nervix
  [plans with](memory-planning.md#write-down-what-you-expect) and never enforces

`FLUSH EACH <duration> MAX BATCH SIZE <bytes>` or `FLUSH IMMEDIATE` is required after every `TO
<relay>`. The [Plexus Overview](plexus-overview.md) defines the system-owned 100 µs minimum batching
window for `FLUSH IMMEDIATE`. It has no size boundary. Every route handles the errors of its rows
with its own [error arms](processors.md#message-errors), and a route that writes none has every
error reported and its row refused. Each route buffers and handles message-specific construction
failures independently. A failed key assignment in `PARAMETRIZED BY ... SET` has operation
`parametrization` and the arm reads the finalized route output as `partial_output`. The `SEND TO`
of an arm uses that same route's interval and maximum batch size for error-record delivery. The
ingestor's own arms, written once before its first `TO`, handle the failures that come before any
route; see [Errors Before The Routes](#errors-before-the-routes).

`MAX BATCH SIZE` counts logical Arrow value, offset, and validity bytes. It excludes unused Arrow
buffer capacity and object overhead. In delivery modes, `MAX <n>` bounds the in-flight window of
`ACK PARALLEL` or endpoint `ACK`; `MODE NO ACK` never accepts it.

At runtime, the ingestor:

- decodes inbound payloads into runtime records; a JAQ-backed codec may
  [unfold](schemas-and-codecs.md#unfolding-payloads) one payload into zero or more records
- collects decoded records into a bounded ingest group that closes once it holds 1,024 or
  more messages, or earlier when the ingestor goes quiet for 5 ms, is quiesced, or waits to try a
  failed transport again. With a `JAQ JSON` or `JAQ CBOR` codec, a payload whose records fill the
  group closes it at once, and the rest of the payload goes
  on into the next group; only one value's records always stay together, so a value that unfolds
  past the remaining room closes its group above 1,024. With every other codec the records of one
  payload always join one group together, so a payload that unfolds past the remaining room closes
  its group above 1,024. This bound is independent of every route `FLUSH` policy and caps the first
  Arrow batch built from external input at 1,023 messages plus one value's or payload's records
- executes `FILTER WHERE` once against that whole group
- executes each route's ordered construction and `WHERE` program once against the surviving group
- resolves the branch group from the referenced parametrizer
- accumulates decoded rows independently for every matching destination and branch group
- writes each route's buffered rows when its configured interval or size boundary fires, when the
  documented [`FLUSH IMMEDIATE` system timeout](plexus-overview.md) expires, or when the domain is
  force-flushed by a model alteration, a domain pause, or a planned ownership handoff

Branch execution receives these completed Arrow batches and does not buffer them behind another
flush policy.

Ingestor acknowledgement is per payload. An acknowledged delivery mode acknowledges a payload once
it was read to its end and every record decoded from it has been acknowledged on every route it
reached, and a negative acknowledgement of any of those records negatively acknowledges the
payload.
`ACK PARALLEL MAX <n>` windows count payloads. A client ingestor's payload is one submitted batch.

Timestamp selection and admission use one domain execution snapshot when the ingest group is
delivered. `TIMESTAMP NOW` records that snapshot. `TIMESTAMP AT <field>` reads a decoded payload
field and `TIMESTAMP AT metadata.<field>` a metadata field the ingestor's entity declares; the field
must be `DATETIME`, and `CREATE` and `ALTER` refuse an undeclared metadata field or one of another
type, naming the fields the entity declares. A message that carries no value for the field is
rejected as a null payload timestamp is, and one whose connector hands over a value no `DATETIME`
holds is refused before selection (see the metadata rules under
[Value Construction and Filters](#value-construction-and-filters)). These and connector-owned event
timestamps preserve the
external instant exactly; `TIME RATE` never scales them. The internal low
and high watermarks initially equal the selected event time, so source event time remains distinct
from delivery and observation time throughout the graph. The 5 ms idle close and the
`FLUSH IMMEDIATE` 100 µs minimum are physical monotonic waits. `FLUSH EACH` and paced admission use
domain-logical time. See [Domains And Time](domains-and-time.md#ingestion-timestamps).
For a decoded group, timestamp selection and paced admission operate on Arrow columns. The group
keeps admitted rows together; each rejected or missing event timestamp is offered to the ingestor
route's error arms with class `validation` and operation `admit`, preserving that row's ACK
and ingestor metadata. A batch containing both kinds can therefore deliver its accepted rows while
its rejected rows reach the configured error route.

## Delivery Modes

Every ingestor body declares its delivery mode with `MODE`, polled and listener ingestors included:

- `NO ACK` is one composed phrase. Nothing waits on an acknowledgement, and it takes no variables.
- `ACK SEQUENTIAL ACK TIMEOUT <duration> RETRY POLICY BACKOFF <duration> MAX <duration>` lets one
  payload at a time await its acknowledgement.
- `ACK PARALLEL MAX <n> BATCH TIMEOUT <duration> ACK TIMEOUT <duration> RETRY POLICY BACKOFF
  <duration> MAX <duration>` lets at most `n` payloads await their acknowledgement; `BATCH TIMEOUT`
  is the longest wait for a partial batch. A `CLIENT PRODUCER` ingestor writes `ACK PARALLEL MAX
  <n> ACK TIMEOUT ...` without `BATCH TIMEOUT`.
- `ACK MAX <n> ACK TIMEOUT <duration>` is the endpoint response mode. It holds at most `n`
  outstanding payloads per ingestor on each node. During a pause it can refuse requests with
  `REJECT RETRY AFTER <duration>` or hold them with `BUFFER MAX SIZE <bytes> RESPOND AFTER RESUME`.
  The sender owns retry.

An ingestor's `RETRY POLICY` only paces its next attempt after a failure, on the
[retry cadence](#retry-cadence) below: reading again after a failed or timed-out acknowledgement,
recovering from a transport failure, or, for a `CLIENT PRODUCER`, the producer sending again a batch
that was refused only temporarily. Its source
keeps what the ingestor has not acknowledged, so an ingestor has nothing to give up: `GIVE UP AFTER`
belongs only to an [emitter's retry policy](emitters.md#giving-up), and writing it on an
ingestor's is a parse error that completion never offers.

For `ACK SEQUENTIAL` and `ACK PARALLEL`, `ACK TIMEOUT` bounds how long a payload may make no
acknowledgement progress, not how long its processing takes. Work under way on its records reports
them alive on the physical clock: a node that received a record from another node does for as long
as it holds it, the node delivering a record to another node does until that node has admitted it, and
an emitter whose publish waits for a retry does for the records it holds. A payload whose records
report nothing for its `ACK TIMEOUT` is delivered again, and its earlier delivery is not cancelled and
may still complete. The ingestor
reports that as a timeout, not as a failed acknowledgement: its error event names the expired
`ACK TIMEOUT`, and `nervix_ingestor_ack_outcomes_total` counts it as `timed_out` beside the
`acknowledged`, `failed` and `shutdown` waits, while a tree the graph failed keeps the reason its
failing branch gave. See [Ingestor Acknowledgement And
Lifecycle](metrics-and-observability.md#ingestor-acknowledgement-and-lifecycle).

Endpoint `ACK TIMEOUT` bounds the complete response wait on the physical clock, including any time
in a pause buffer. Progress never restarts it. An expired payload still in the pause buffer is
removed and answered `not_admitted` with cause `suspended`. Once a payload enters the graph,
expiry reports `processing_failed` with cause `ack_timeout` and admitted effects may complete.
See [endpoint ingestion](#http-endpoint-and-websockets-endpoint).

Each entity accepts only the modes it can honor, and completion offers only those:

`CREATE` and `ALTER` validate the complete delivery policy before accepting it. Durations must be
readable and fit the schedulable deadline bound of 9,223,372,036,854,775,807 nanoseconds. ACK timeouts
and both retry durations must be positive, and `RETRY POLICY MAX` must be at least `BACKOFF`.
`BATCH TIMEOUT 0s` is allowed and gathers available messages without waiting. A refused alteration
keeps the ingestor's accepted policy.

| Entity | `MODE` forms |
| --- | --- |
| `KAFKA TOPIC`, `PULSAR TOPIC`, `MQTT TOPIC`, `RABBITMQ QUEUE` | `NO ACK`, `ACK SEQUENTIAL ...`, `ACK PARALLEL ...` |
| `SQS QUEUE` | `ACK SEQUENTIAL ...`, `ACK PARALLEL ...` with `MAX` at most 10 |
| `NATS STREAM` | `ACK SEQUENTIAL ...`, `ACK PARALLEL ...` |
| `CLIENT PRODUCER` | `ACK SEQUENTIAL ...`, `ACK PARALLEL ...` without `BATCH TIMEOUT` |
| `HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT` | `NO ACK`, `ACK MAX <n> ACK TIMEOUT <duration>` |
| `HTTP REQUEST`, `WEBSOCKETS CONNECTION`, `REDIS PUBSUB`, `NATS SUBJECT`, `ZEROMQ PULL`, `SYSLOG LISTENER`, `PROMETHEUS QUERY` | `NO ACK` |

In an `ACK` mode an ingestor acknowledges a message on its transport only once every route and error
delivery the message unfolded into has completed, and it reports that progress only once the
transport confirmed the acknowledgement as far as the entity can: an `SQS QUEUE` waits for the
broker's answer to its deletion, a `KAFKA TOPIC` for the answer to its consumer-group commit, or
under `OFFSET BY DOMAIN` for its offsets' state replicas, a `PULSAR TOPIC` for the broker's answer
to its acknowledgement, a `NATS STREAM` for the server's answer to its acknowledgement, and a
`RABBITMQ QUEUE` and an `MQTT TOPIC` for their acknowledgements to be written to the connection,
which neither broker answers. If the transport fails to confirm an acknowledgement or take back
a rejection, the messages are delivered again. `DESCRIBE INGESTOR` reports the failure until a
later acknowledgement is confirmed. `DESCRIBE INGESTOR`'s `source:` section and the matching Prometheus families count each
transport acknowledgement and rejection with its duration, each resume and suspension of the
connector, the positions an ingestor stopped before its transport confirmed them, and whether the
ingestor currently has a failure. A node that stops gracefully waits for its ingestors' outstanding confirmations before it
closes them; see [Shutdown And Recovery](shutdown.md#connector-contracts).

### Retry Cadence

An ingestor whose transport fails waits and tries again, for as long as it runs. One cadence paces
it, whatever failed: connecting or subscribing, reading, confirming a message or handing one back,
or keeping a connection alive while the ingestor holds a payload back.

- The cadence is the mode's declared `RETRY POLICY`. `MODE NO ACK` declares none, so an ingestor in
  that mode follows its node's reconnect policy, `--connector-reconnect-initial-delay` (250 ms) and
  `--connector-reconnect-max-delay` (30 s); see
  [Node Settings](node-settings.md#data-plane-runtime-policy-and-capacity).
- The first failure waits `BACKOFF`. Each further one waits longer, twice as long by default, until
  the wait reaches `MAX`; a node's `--connector-retry-multiplier` and
  `--connector-retry-jitter-percent` decide how it grows. Nothing makes a wait shorter than `BACKOFF`
  or longer than `MAX`, however short the policy is.
- A batch the ingestor took in and confirmed returns the wait to `BACKOFF`. Connecting again does
  not, so a peer that accepts a connection and closes it at once is not tried at the shortest wait
  over and over.
- A failure that only a change of the external setup repairs, shown as `misconfigured:`, also
  starts at `BACKOFF` and grows to `MAX` after further failures.
- Stopping the ingestor ends a wait, and so does a change of its quiesce state.

`DESCRIBE INGESTOR` shows the failure on its `transient error:` or `misconfigured:` line, the wait
as `reconnect backoff:` and what is left of it before the next attempt as `reconnect wait:`, until
the ingestor takes in and confirms a batch again. A setup refused while the ingestor connects clears
once it connects. A batch the graph failed, or one whose `ACK TIMEOUT` passed, is read again after a
wait of the same cadence, but it is no failure of the transport: its event and
`nervix_ingestor_ack_outcomes_total` report it, and those lines do not.

An `HTTP REQUEST` or `PROMETHEUS QUERY` ingestor reads on its `EVERY` schedule, so a failed poll is
followed by the next due one, or by the instant a server's
[back-off hint](connector-contract.md#back-off-hints) named. Its cadence, the node's reconnect
policy, paces what happens between polls: taking its transport up again, and polling again after a
misconfiguration. Its shown failure clears once its transport is up again or a poll succeeds, and a
poll that succeeds returns the wait to its start.

The cadence paces the ingestor's own attempts. Nervix disables independent driver retries or
configures them from the same policy where the driver allows it. The per-entity driver limits
describe any retries the driver still owns. See the
[shared retry cadence](connector-contract.md#retry-cadence).

## Rate Limits

An ingestor whose entity accepts rate limits can cap how fast it admits payloads. Each
`RATE LIMIT` clause declares one allowance, written after the `MODE` body and before `ON QUIESCE`;
a body may write
several, and a payload is admitted only once every clause can pay for it:

```plexus
CREATE KAFKA TOPIC INGESTOR orders FROM broker TOPIC 'orders' OFFSET BY DOMAIN
    MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 1s MAX 30s
    RATE LIMIT 100 PER 1s BURST 20 PAUSE
    RATE LIMIT 16MiB OF payload.bytes PER 1s BURST 64MiB SKIP
    ON QUIESCE SUSPEND
    DECODE USING orders_codec
    TO order_events UNPARAMETRIZED FLUSH IMMEDIATE;
```

`RATE LIMIT <count> [OF <measure>] PER <duration> BURST <count> PAUSE | SKIP` refills `count` units
every `PER` period, evenly spread over it, and holds at most `BURST` units, which is also the most a
quiet ingestor takes at once. The trailing word is required and has no default:

- `PAUSE` leaves excess messages at the source and continues later once the allowance refills.
- `SKIP` consumes excess messages as `THROTTLED` errors and continues reading.

When an ingestor writes several clauses, each message is judged in read order against the clauses in
written order, and the first clause that cannot pay decides with its own word. An unaccepted message
charges no clause. Both counts are positive whole numbers or byte sizes such as `16MiB`, a size
being that many units. The count may not exceed the period in nanoseconds, the refill interval is
rounded up to a whole nanosecond so the allowance never admits faster than written, the burst is at
most 4,294,967,295 units, and the time the burst takes to refill must stay below 2^63 nanoseconds.
`CREATE` and `ALTER` refuse a clause outside these bounds. Without `OF`, every payload costs one
unit. With
`OF`, a payload costs the value its measure computes, which must be an exact, required `U64`:

- `OF payload.bytes` charges the payload's size before it is decoded, read directly. On
  `CLIENT PRODUCER`, `payload.rows` and `payload.bytes` describe the whole submitted batch rather
  than one row, so both are refused as `RATE LIMIT` measures while remaining readable in filters
  and routes; a `CLIENT PRODUCER` rate-limit clause counts rows without `OF`.
- Any other measure is an expression over what a payload carries before its codec decodes it: its
  [payload facts](#payload-facts), its `metadata` fields and its headers where the entity has them.
  It calls only deterministic functions, uses no aggregate, and reads no decoded field, so it runs
  once for each read, over all of its payloads, before any of them is decoded.

A payload that costs more than a clause's `BURST` can never be admitted, and one whose measure
fails, through an arithmetic error, a missing value or a metadata field without a value of its
declared type, cannot be costed. Either is consumed rather than presented again, which would only
meet the same refusal. It becomes a message error with operation `rate_limit`, of class `LIMIT`
for a payload over the burst and `EVALUATION` for a failed measure, which the ingestor's own
[error arms](#errors-before-the-routes) handle. Its message begins `rate limit rejection` and names
the clause, the payload's transport position where it has one and, for a failed measure, why it
failed, and it is counted in `nervix_ingestor_rate_limit_rejected_total` or
`nervix_ingestor_rate_limit_program_rejections_total`. A payload that costs nothing in a clause,
such as an empty one under `OF payload.bytes`, passes that clause without waiting.

Every execution unit keeps its own allowance on the node that runs it: each instance of an
ingestor that declares `INSTANCES`, and the one execution of a `CLIENT PRODUCER` ingestor, whose
producers all share it. An allowance starts full when its unit starts, after an alteration restarts
the unit or when the unit moves to another node, and nothing of it is stored. Its waits are on the
node's physical clock, not the domain clock, so a paced or stopped domain clock changes nothing.

Entities that declare `PAUSE` handle it in one of three ways:

- **Stop and return (`KAFKA TOPIC`, `NATS STREAM`, `PULSAR TOPIC`, `SQS QUEUE`):** The ingestor
  reads its delivery mode's full window without a pre-read budget, judges each payload in read
  order against the clauses in written order, accepts or skips leading payloads, and stops at the
  first payload a `PAUSE` clause refuses. That payload and every payload read after it return to
  the transport unconsumed, their held bytes are released immediately, and the ingestor waits for
  the refusing clause's allowance before reading again. Both counting and measured (`OF …`) `PAUSE`
  clauses work in every declared delivery mode (`NO ACK`, `ACK SEQUENTIAL`, and `ACK PARALLEL` on
  `KAFKA TOPIC` under both `OFFSET BY DOMAIN` and `OFFSET BY CONSUMER GROUP` and on `PULSAR TOPIC`;
  `ACK SEQUENTIAL` and `ACK PARALLEL` on `NATS STREAM`, `RABBITMQ QUEUE`, and `SQS QUEUE`). Under
  `ACK PARALLEL MAX n`, returning the suffix behind an accepted prefix sends back at most `n - 1`
  messages (or all `n` when the first delivery of the batch is refused). On Kafka, returning costs
  only repeated fetches when the pause ends. On `NATS STREAM`, each returned delivery is negatively
  acknowledged and counts toward the consumer's `MaxDeliver` when its operator set one (see
  [NATS](#nats)). On `PULSAR TOPIC`, the consumer pauses flow permits while waiting and asks the
  broker to redeliver the unacknowledged suffix (after acknowledging any accepted or skipped
  prefix, including in `MODE NO ACK`), and each return is a redelivery the broker counts; see
  [Pulsar acknowledgements and recovery](#acknowledgements-and-recovery) for the cost under each
  subscription `TYPE`. On `RABBITMQ QUEUE` in `ACK SEQUENTIAL` and `ACK PARALLEL`, the ingestor
  cancels its consumer before waiting so the broker does not push requeued messages straight back,
  negatively acknowledges every returned delivery and any unread buffered delivery with requeue
  while keeping the channel open for accepted deliveries and heartbeats, and starts consuming again
  when the pause ends; see [RabbitMQ](#rabbitmq) for the redelivery and quorum-queue delivery-limit
  cost. On `SQS QUEUE`, returning makes those messages visible again immediately via
  `ChangeMessageVisibilityBatch`, which counts as one receive toward any dead-letter rule on the
  queue.
- **Per-row judgement and "not taken" return (`CLIENT PRODUCER`):** Rows are the messages and are
  judged in submission order against the clauses in written order:
  - Under `SKIP`, each row a clause refuses is consumed as a `THROTTLED` error (offered to the
    ingestor's `ON THROTTLED ERROR` arms and counted in `nervix_ingestor_rate_limit_throttled_total`)
    and reported in the batch outcome as `Throttled` with the clause's wait `DURATION`. Accepted rows
    continue into the graph.
  - Under `PAUSE`, judgement stops at the first row a clause refuses. Earlier accepted rows enter the
    graph, the refusing row and every row after it are answered `NotTaken` (counted in
    `nervix_ingestor_rate_limit_returned_total`) with their credit released immediately, and admission
    for every producer of that ingestor suspends via `ProducerAdmissionChanged` until the limiter's
    refill instant for the first unaccepted row. The client library keeps the `NotTaken` rows, waits
    until admission opens, asks for fresh credit, and sends them as the continuation of the same
    submission ahead of any later batch of that producer. `send` and `rejoin` resolve once every row
    of the original batch has a result against its original zero-based index. If a domain `STOP` or
    contract change ends the producer while rows are still held, `send`/`rejoin` resolves with
    `ProducerOutcome::Rows` reporting the accepted rows as completed and the held suffix as
    `NotTaken`.
  - A row over a clause's `BURST` or whose measure fails keeps its `LIMIT` or `EVALUATION` error and
    receives the `Rejected` row result.

In broker paths, the transport keeps unread or returned records under its own rules while the host
flushes its open ingest group on cadence, and a quiesce change, `STOP`, move, or `ALTER` ends the
wait immediately.

A `SKIP` clause never sizes or delays a read. Once the ingestor reads a payload, the host judges its
charge at intake in written clause order. When a `SKIP` clause has too little room, the ingestor
consumes the payload as a `THROTTLED` error before decoding without charging any clause. The rate
limiter stores no payloads. An acknowledged batch settles the skipped positions along with the
admitted positions once its work finishes. `ACK TIMEOUT` begins when the admitted work is
dispatched. A payload retained under `ON QUIESCE BUFFER` pays once on arrival and replays at no
further cost.

An ingestor's `ON THROTTLED ERROR` arm is accepted only when at least one `RATE LIMIT` clause says
`SKIP`. Those arms may read the message's metadata, headers, sensitive `error.payload` bytes and
optional `error.retry_after` duration from the refusing clause. No clause is charged for a throttled
payload. Nervix counts and reports an unhandled rejection and drops that payload. On a `CLIENT
PRODUCER` ingestor, throttled rows receive the `Throttled` row result (with the wait duration),
while rows rejected for `LIMIT` or `EVALUATION` errors receive the `Rejected` row result. Ordinary
producer credit and quiesce admission continue to govern its submissions.

A paused transport keeps what it holds within its own bounds, as under any other pause of the loop;
see [When Every Data-Path Permit Is Held](#when-every-data-path-permit-is-held). A Kafka ingestor
that returns excess read records on `PAUSE` pauses fetching on the returned partitions immediately
and seeks each assigned partition back to its earliest returned offset, discarding any prefetched
copies past the stop; consumer-group ingestors also disable automatic offset storage
(`enable.auto.offset.store = false`) and store offsets only for accepted or skipped records, so
neither `MODE NO ACK` nor a rebalance ever stores or commits past the stop. Under
`OFFSET BY CONSUMER GROUP`, the ingestor stays in its group through a rate-limit pause: once half
of the client's `max.poll.interval.ms` has passed since the consumer last took a record, Nervix
services group updates while waiting for the allowance. With librdkafka's default interval of five
minutes, that is two and a half minutes after that record. An actual membership change, such as
another consumer joining, can still move partitions. The ingestor hands them over during the pause,
takes them back when the group returns them (with consumer-group return floors preserving the
rewound offset across reassignments until a commit passes it), and does both while the client's
`debug` key makes the driver log as well. Fetching resumes at the next unread offset when the
allowance returns. Kafka's retention governs records the ingestor has yet to read.

Every ingestor type that accepts `RATE LIMIT` accepts `SKIP`. Types that cannot leave an unread
message at their source refuse `PAUSE` when the statement is created or altered, naming why:
`RABBITMQ QUEUE` in `MODE NO ACK`, `MQTT TOPIC`, `ZEROMQ PULL`, `SYSLOG LISTENER`, `NATS SUBJECT`,
`REDIS PUBSUB`, and `WEBSOCKETS CONNECTION`. `CLIENT PRODUCER` accepts both `PAUSE` and `SKIP` in
`ACK SEQUENTIAL` and `ACK PARALLEL`, returning excess rows as `NotTaken` under `PAUSE`.

The `HTTP ENDPOINT` and `WEBSOCKETS ENDPOINT` entities do not accept `RATE LIMIT`. A polling entity
whose `EVERY` cadence already decides how often it reads also refuses the clause, naming why:

<!-- connector-matrix:rate-limit:start -->
| Entity | `PAUSE` in | `SKIP` in | Refuses `RATE LIMIT` in | Why / refusal reason |
| --- | --- | --- | --- | --- |
| `CLIENT PRODUCER` | `ACK SEQUENTIAL`, `ACK PARALLEL` | `ACK SEQUENTIAL`, `ACK PARALLEL` | None | Reads the delivery mode's batch and returns excess messages unconsumed on `PAUSE` (supports both counting and measured `PAUSE`). `SKIP` clauses consume excess messages as `THROTTLED` errors. |
| `HTTP REQUEST` | Refused | None | `NO ACK` | The entity reads on its `EVERY` cadence, which already decides how often it reads. |
| `HTTP ENDPOINT` | Refused | None | `NO ACK`, `ACK` | This endpoint does not yet admit a rate-limit clause. |
| `KAFKA TOPIC` | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | None | Reads the delivery mode's batch and returns excess messages unconsumed on `PAUSE` (supports both counting and measured `PAUSE`). `SKIP` clauses consume excess messages as `THROTTLED` errors. |
| `PULSAR TOPIC` | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | None | Reads the delivery mode's batch and returns excess messages unconsumed on `PAUSE` (supports both counting and measured `PAUSE`). `SKIP` clauses consume excess messages as `THROTTLED` errors. |
| `MQTT TOPIC` | Refused | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | None | A message that was read cannot go back to its sender |
| `NATS SUBJECT` | Refused | `NO ACK` | None | The server pushes every message and keeps none |
| `NATS STREAM` | `ACK SEQUENTIAL`, `ACK PARALLEL` | `ACK SEQUENTIAL`, `ACK PARALLEL` | None | Reads the delivery mode's batch and returns excess messages unconsumed on `PAUSE` (supports both counting and measured `PAUSE`). `SKIP` clauses consume excess messages as `THROTTLED` errors. |
| `RABBITMQ QUEUE` | `ACK SEQUENTIAL`, `ACK PARALLEL` | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | None | In NO ACK the broker deletes a delivery when it sends it, so it cannot take one back |
| `REDIS PUBSUB` | Refused | `NO ACK` | None | The server pushes every message and keeps none |
| `PROMETHEUS QUERY` | Refused | None | `NO ACK` | The entity reads on its `EVERY` cadence, which already decides how often it reads. |
| `ZEROMQ PULL` | Refused | `NO ACK` | None | A message that was read cannot go back to its sender |
| `SQS QUEUE` | `ACK SEQUENTIAL`, `ACK PARALLEL` | `ACK SEQUENTIAL`, `ACK PARALLEL` | None | Reads the delivery mode's batch and returns excess messages unconsumed on `PAUSE` (supports both counting and measured `PAUSE`). `SKIP` clauses consume excess messages as `THROTTLED` errors. |
| `WEBSOCKETS CONNECTION` | Refused | `NO ACK` | None | The server pushes every message and keeps none |
| `WEBSOCKETS ENDPOINT` | Refused | None | `NO ACK`, `ACK` | This endpoint does not yet admit a rate-limit clause. |
| `SYSLOG LISTENER` | Refused | `NO ACK` | None | A message that was read cannot go back to its sender |
<!-- connector-matrix:rate-limit:end -->

`DESCRIBE INGESTOR` lists each clause as a `rate limit:` line in written order with its `PAUSE` or
`SKIP` word (for example `rate limit: 100 PER 1s BURST 20 PAUSE`). `SHOW CREATE` writes the clauses
after the mode. For a unit whose ingestor writes `RATE LIMIT`, its `source:` section counts the
times the unit paused its source, how long it paused it, the messages returned or answered not taken
on `PAUSE`, its throttled payloads, rejections and program rejections, as the
`nervix_ingestor_rate_limit_*` families do; see
[Ingestor Rate Limits](metrics-and-observability.md#ingestor-rate-limits).

## Altering Ingestors

`ALTER` names the connector and entity of the stored ingestor in its head and applies one or more
comma-separated operations in written order:

```plexus,ignore
ALTER <CONNECTOR> <ENTITY> INGESTOR <ingestor>
    SET FROM <complete body of the head's connector and entity>
  | SET CLIENT <client>
  | SET <locator>
  | SET <option>
  | DROP <option>
  | SET MODE <delivery mode>
  | SET RATE LIMIT <clause> [RATE LIMIT <clause> ...]
  | DROP RATE LIMIT
  | SET START AT EARLIEST | LATEST
  | SET QUIESCE <quiesce body>
  | SET DECODE USING <codec>
  | SET TIMESTAMP NOW
  | SET TIMESTAMP AT <field>
  | SET TIMESTAMP AT metadata.<field>
  | DROP TIMESTAMP
  | SET FILTER WHERE <expression>
  | DROP FILTER WHERE
  | SET MEMORY REQUEST <bytes>
  | DROP MEMORY REQUEST
  | ADD ROUTE TO <relay> <full ingestor route body>
  | DROP ROUTE TO <relay>
  | REPLACE ROUTE TO <relay> <full ingestor route body>
  | ALTER ROUTE TO <relay> <construction change>
  | ALTER ROUTE TO <relay> <error arm change>
  | <error arm change>
  [, ...];

<construction change> ::=
    SET INHERIT <inheritance>
  | DROP INHERIT
  | ADD SET <field> = <expression>
  | DROP SET <field>
  | ADD INVOKE <call>
  | DROP INVOKE <n>
  | SET WHERE <expression>
  | DROP WHERE

<error arm change> ::=
    ADD <arm> [AT <n>]
  | DROP ON ERROR <n>
  | REPLACE ON ERROR <n> <arm>
  | SET <arm> [<arm> ...]
  | DROP ON ERROR
```

A head whose connector and entity differ from those the stored ingestor reads is refused, for
example with `the stored ingestor reads HTTP ENDPOINT, so ALTER KAFKA TOPIC INGESTOR cannot alter
it`. An alteration therefore never changes what an ingestor reads; drop the ingestor and create it
again under the other head instead.

`SET FROM` accepts the complete body that follows `FROM` in a `CREATE` statement with the same
head, and only that pair's body, including its required `ON QUIESCE` clause. The other operations
change one part of the stored body and keep the rest of it as it was:

- `SET CLIENT` names the client the ingestor reads through. It exists under every head whose entity
  reads through a client, and the client must configure the head's connector.
- `SET <locator>` writes the locator the entity declares, as its body writes it, such as
  `SET TOPIC 'orders'` or `SET SUBJECT 'orders.created'`. A `REDIS PUBSUB` ingestor takes both
  `SET CHANNEL '<channel>'` and `SET PATTERN '<pattern>'`, and either replaces the subscription,
  because a body holds exactly one.
- `SET <option>` writes one option the entity declares, in a form its body accepts, such as
  `SET OFFSET BY CONSUMER GROUP 'readers' START AT LATEST`, `SET SUBSCRIPTION …`, `SET SESSION
  PERSISTENT`, `SET QOS 1`, `SET QUEUE GROUP 'workers'`, `SET METHOD 'POST'`, `SET HEADERS { … }`,
  `SET MAX BODY SIZE 1MiB`, `SET QUERY '…'` or `SET EVERY 30s`. `DROP <option>` removes an optional
  option, so its default or absence applies again: `DROP HEADERS` or `DROP MAX BODY SIZE`. Dropping
  an option the stored body does not write is refused, for example with `the stored HTTP REQUEST
  ingestor writes no HEADERS, so there is no HEADERS to drop`, and a required option has no
  `DROP`. `INSTANCES` changes only through `SET FROM`.
- `SET MODE` writes one of the delivery modes the entity declares, with its complete policy.
  Completion offers exactly those modes, and any other is refused where it is written.
- `SET RATE LIMIT` replaces every [`RATE LIMIT`](#rate-limits) clause with the complete sequence
  it writes, in order, and `DROP RATE LIMIT` removes them all. Both are available for entities that
  support rate limits. Once all operations have applied, Nervix checks the resulting clauses
  against the resulting delivery mode.
- `SET START AT` changes where a `KAFKA TOPIC` consumer group or an owned `PULSAR TOPIC`
  subscription starts a partition it holds no position for; see [Kafka](#kafka) and
  [Pulsar](#pulsar).
- `SET QUIESCE` changes only the quiesce mode and its variables, and offers and accepts exactly the
  quiesce modes the entity declares; there is no `DROP QUIESCE` operation.
- `ALTER ROUTE TO <relay>` changes the construction of the one route to `relay` where it stands,
  as [Value Construction and Filters](#value-construction-and-filters) describes it: `SET INHERIT`
  replaces what the route inherits, `ADD SET` appends an assignment after those it writes,
  `DROP SET <field>` removes the one assignment to `field`, `ADD INVOKE` appends a call,
  `DROP INVOKE <n>` removes the `n`th call counted from one in written order, and `SET WHERE` and
  `DROP WHERE` replace and remove the route's filter. A route the ingestor does not write, or
  writes more than once, is refused, and so is a `DROP` of a part the route does not write, such
  as ``the construction writes no assignment to `note` ``.
- `ALTER ROUTE TO <relay>` also changes the route's error arms by position, with the changes
  [Altering Error Arms](processors.md#altering-error-arms) defines. The same changes written
  directly change the ingestor's own arms, those it writes before its first `TO`; see
  [Errors Before The Routes](#errors-before-the-routes).

An option, mode or quiesce mode whose pairing with the rest of the body the entity does not keep
is refused once every operation of the statement has applied, by the registry check every
`CREATE` result also passes. An `MQTT TOPIC` ingestor that moves from `NO ACK` to an acknowledged
mode therefore writes the session, the quality of service and the mode in one statement:
`SET SESSION PERSISTENT, SET QOS 1, SET MODE ACK SEQUENTIAL …`. A declared quiesce mode the
stored delivery mode cannot honor is refused the same way. For an acknowledged endpoint, setting
`SET QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE` is refused because the endpoint owes each
request its actual outcome.

`SET DECODE USING` exists under every head except `CLIENT PRODUCER`, which decodes nothing.
`ADD ROUTE` appends a route, while `REPLACE ROUTE` preserves the matched route's position.
Duplicate routes to the same relay remain legal, so `DROP ROUTE`, `REPLACE ROUTE` and `ALTER ROUTE`
reject an ambiguous target. An ingestor must retain at least one route. The altered ingestor is
validated against the candidate graph exactly as the `CREATE` that writes it would be.

Every ingestor alteration uses `ENTITY_PAUSE`, except one that changes only the `MEMORY REQUEST`,
which touches nothing that runs. Nervix quiesces only the affected ingestor instances
on all live nodes and waits for their already accepted in-flight work to drain before commit. That
work includes route output still held behind a `FLUSH EACH` interval: the hold force-flushes those
branch buffers, so a slow or stopped domain clock cannot keep accepted rows out of the drain.
Schedule application starts the desired ingestor configuration on its assigned nodes; unrelated graph
paths keep flowing. The quiesce mode in effect when the hold begins governs that hold; a mode changed
by the alteration applies to later pauses. A drain or cutover failure leaves the candidate unapplied
and releases the old ingestor. The transient hold also expires automatically, so loss of the
coordinating leader cannot leave an ingestor quiesced indefinitely.

## Quiesce Modes

Every ingestor body ends with a required `ON QUIESCE <body>`, which `DECODE USING` follows under every
transport head. The quiesce *level* says which runtime work pauses for an alteration; an
ingestor's quiesce *mode* says what its external system experiences while that ingestor is paused.
There is no default.

The shared mode vocabulary is:

- `SUSPEND` stops taking payloads. Data waits in the external system where that system retains it;
  the external system's retention, queue, or session limits continue to run. ZeroMQ instead keeps its socket
  open and stops reading, leaving transport flow control and the peer's high-water marks to govern
  the backlog. Polling ingestors skip polls. `SUSPEND` has no variables.
- `BUFFER MAX SIZE <bytes> ON OVERFLOW DROP OLDEST|DROP NEWEST` keeps a push connection active and
  retains raw payloads plus their ingest context in a per-instance volatile buffer. `MAX SIZE` must
  be positive. A payload larger than the bound is dropped, and a full buffer applies the declared
  side of the overflow policy. Every discard is counted.
- `DROP` keeps the ingestor connection and protocol maintenance active but discards and counts every
  payload received during the quiesce.
- `REJECT RETRY AFTER <duration>` is available only to `HTTP ENDPOINT` and `WEBSOCKETS ENDPOINT`.
  HTTP requests and new WebSocket upgrades receive 503 with `Retry-After`, rounded up to whole
  seconds. An established WebSocket in `MODE NO ACK` closes with code 1013 (Try Again Later) when it
  sends its next payload. In `MODE ACK` it stays open, and the payload is answered `not_admitted`
  with cause `suspended`. One that sends nothing meanwhile stays open in both modes.
- `BUFFER MAX SIZE <bytes> RESPOND IMMEDIATE` retains what fits and sends HTTP 202 as soon as the
  body is buffered. An unacknowledged WebSocket buffers each frame that fits and sends no
  per-frame reply.
- `BUFFER MAX SIZE <bytes> RESPOND AFTER RESUME` holds the client's reply while the body waits.
  An unacknowledged HTTP request receives 202 once its payload proceeds. An acknowledged HTTP
  request or WebSocket frame gets the outcome of its graph acknowledgement. When a client
  disconnects, each ingestor that still keeps its waiting body removes it and never sends it into
  the graph. Another ingestor of the same endpoint can have delivered it by then.
- Both endpoint buffer forms refuse overflow, with HTTP 503 or WebSocket close code 1013. Each
  serving ingestor keeps its buffered bodies in arrival order ahead of new live input. A `STOP`, a
  `DROP INGESTOR` or the node's shutdown discards the pause buffer with its session and refuses the
  requests still waiting to enter the graph. While a statement stops the ingestor and starts it
  again, the buffer goes on taking what arrives, and the ingestor's WebSocket connections stay open.
  See [While A Statement Restarts The Ingestor](#while-a-statement-restarts-the-ingestor).

A pause buffer belongs to the ingestor, not to one run of it. A statement that changes the ingestor
stops its run and starts the next one with the new definition. What the buffer holds waits for that
next run, which delivers it before anything it reads itself, in the order it arrived. That holds
when the pause ends before the next run starts, as it does when an `ALTER` takes longer than the
cluster parameter `ENTITY_GATE_DEADLINE`, and when a run stops before it has delivered everything an
earlier pause kept. Only a `STOP` of the domain, a `DROP INGESTOR`, the node's shutdown and the node
no longer running that instance end a buffer and discard what it still holds. The answers of `STOP`
and `DROP INGESTOR` name the number of payloads, a shutdown reports it among what it cut, and a node
that gives the instance up logs it.

When the next copy uses the same source and transport settings on the same node, a push listener
with `BUFFER` or `DROP` can keep reading while the graph copy is replaced if the original copy has
no `RATE LIMIT` clauses. This applies to `NATS SUBJECT`,
`REDIS PUBSUB`, `WEBSOCKETS CONNECTION`, `SYSLOG LISTENER`, `ZEROMQ PULL`, and `MQTT TOPIC`
with `SESSION CLEAN` or `QOS 0`. The original pause mode handles these reads, even if the pause
ends before the next copy starts. The next copy takes over the same transport and delivers the
retained input before it reads from the transport again.

A change that needs a new subscription or socket closes the original before starting the next
one. A listener with a rate limit follows the same stop and start order to preserve the original
copy's admission rules. A source without a backlog, such as a NATS subject, can lose what it
produces between those subscriptions. An endpoint goes on taking requests and frames under its
own intake rules.

A read already in progress when an ingestor quiesces ends without losing what it took from
the transport: under `SUSPEND` those payloads still dispatch before the ingestor suspends, and under
`BUFFER` and `DROP` the mode decides on them like any payload received during the quiesce.

A pause holds intake through each ingestor's quiesce, never through the domain's clock. A payload an
ingestor took in before its quiesce engaged runs on into the graph and takes its ingestion time as it
gets there, from the logical time the paused domain keeps running, and the pause's drain waits for
it. That covers an endpoint request whose body was still being decoded when a statement paused the
domain, which is delivered as its answer promised, and a broker batch on its way to the graph, which
is neither refused nor sent back for redelivery.

An ingestor accepts only the modes it can honor, and completion of its body offers only those.
`SET QUIESCE` parses every body and refuses one the stored ingestor does not honor:

| Entity | Allowed `ON QUIESCE` bodies |
|---|---|
| `KAFKA TOPIC`, `PULSAR TOPIC`, `RABBITMQ QUEUE`, `SQS QUEUE` | `SUSPEND` |
| `MQTT TOPIC` | `SUSPEND`, `BUFFER ... ON OVERFLOW ...`, `DROP`; `SUSPEND` requires `SESSION PERSISTENT` at `QOS 1` or `QOS 2` |
| `NATS SUBJECT`, `REDIS PUBSUB`, `WEBSOCKETS CONNECTION` | `BUFFER ... ON OVERFLOW ...`, `DROP` |
| `ZEROMQ PULL`, `SYSLOG LISTENER`, `NATS STREAM` | `SUSPEND`, `BUFFER ... ON OVERFLOW ...`, `DROP` |
| `HTTP REQUEST`, `PROMETHEUS QUERY` | `SUSPEND`, `BUFFER ... ON OVERFLOW ...` |
| `HTTP ENDPOINT` | `REJECT RETRY AFTER ...` and `BUFFER MAX SIZE ... RESPOND AFTER RESUME` in either mode, plus `BUFFER MAX SIZE ... RESPOND IMMEDIATE` in `MODE NO ACK` |
| `WEBSOCKETS ENDPOINT` | `REJECT RETRY AFTER ...` in either mode, `BUFFER MAX SIZE ... RESPOND IMMEDIATE` in `MODE NO ACK`, and `BUFFER MAX SIZE ... RESPOND AFTER RESUME` in `MODE ACK` |
| `CLIENT PRODUCER` | `SUSPEND` |

For `SYSLOG LISTENER`, suspension retains frames already held by the listener, while UDP arrivals
remain subject to the kernel receive buffer. Resuming the same listener and replacing or stopping
it have different retention outcomes; see [Syslog quiesce](syslog.md#quiesce) before relying on them.

The mode is consulted for resumable model-alteration `ENTITY_PAUSE` holds, `DOMAIN_PAUSE` batches,
and memory-pressure shedding. A domain's `STOP` is not a pause: it stops the ingestor's intake
whatever its mode, while the work the ingestor already admitted finishes, and payloads a `BUFFER`
mode retained and no run has delivered yet are discarded with the session and listed in the stop's
answer as `discarded with the ingestor session`. The stopping domain's endpoints are withdrawn, so a
request that arrives later is answered `404`; one that reached an endpoint without being admitted is
answered `503`, and a request admitted before the stop gets its real answer once its message
finishes. A stop that is called off publishes again the endpoints that the domain still declares.
`STOP` and `DROP INGESTOR` terminate the ingestor session. A `DROP INGESTOR` ends it at once and
discards what the ingestor retained without admitting it, such as the payloads a `BUFFER` mode kept
during a pause, which the drop's answer reports as retained payloads; what it already admitted
travels on, and the acknowledgements it still owes its transport are left to the transport as its
connector declares. When the same transaction creates an ingestor of another connector or entity
under the dropped one's name, the created ingestor starts with a pause buffer of its own and takes
over nothing the dropped one kept. Unexpected owner loss also terminates it immediately; volatile
quiesce buffers and in-memory ACK state do not survive, so recovery depends on the external system's
retention and redelivery contract.

Node drain, graceful-shutdown drain, placement relocation, and explicit relocation with `RELOCATE`
use a planned ownership handoff. That hold deliberately ignores `ON QUIESCE`: polling and new
endpoint admission stop, an already admitted payload continues through its routes, and
connected-ingestor policy does not buffer or drop new work on behalf of the move. Nervix waits for
the moved ingestor's admitted ACK roots to resolve before it commits the new owner. Kafka offsets,
broker acknowledgements, queue deletes, and the corresponding downstream attached work therefore
complete on the former owner before its ingestor session stops. The destination starts only after
the schedule revision commits. A pause buffer does not move with the ingestor: what an earlier pause
kept and the former owner has not delivered when it gives the ingestor up is discarded there, and
that node logs how many payloads it was.

Only moved ingestors take this hold. Every other ingestor keeps its session open and continues
ingesting, including ingestors on the former and destination cluster nodes. A failed fence or drain
releases the former ingestor and leaves the schedule unchanged.

An `ALTER` that changes `INSTANCES` on an ingestor follows a different rule from a node-to-node
move. Surviving instances that stay on their current node keep honoring their declared `ON QUIESCE`
mode (`BUFFER`, `DROP`, or `SUSPEND`) from the start of the alteration until the next layout runs,
and preserve their broker listener across the layout swap (including an overlap handover when a
clean-session or QoS 0 `MQTT TOPIC` transitions default client identity between one instance and
multiple instances on the same shared subscription). Before surviving instances pause, Nervix
disables quiesce buffering on departing instances that the alteration removes or moves off their
node (`quiesce state: departing unit`): each departing instance replays any earlier retained
records, cleanly unsubscribes from the broker (`UNSUB` and drain for `NATS SUBJECT`; `UNSUBSCRIBE`,
`UNSUBACK`, and drain for `MQTT TOPIC`), and delivers all already-pushed messages into the
still-running graph while surviving instances remain subscribed and receive new arrivals. If the
alteration fails or rolls back, the departing-unit hold is released and those instances resume and
re-subscribe.

When any other suspension (`ownership handoff`, `shutdown`, `domain stop`, or `ON QUIESCE SUSPEND`)
begins while an earlier pause still retains records, input already in hand never jumps ahead of the
retained records: under a buffering mode it joins the pause buffer behind them so a cancelled
operation replays in arrival order and a retiring unit counts and reports all retained records
together.

Graceful shutdown then stops intake the same way on every ingestor of the terminating node,
including endpoint ingestors, which serve on every node, and ingestors whose scheduled owner did not
move. It also ignores `ON QUIESCE`. Already admitted payloads continue through their routes, route
buffers are force-flushed whatever their `FLUSH EACH` cadence, and Nervix waits for their ACK roots
to resolve before the ingestor session stops, so offsets, acknowledgements, and deletes complete for
work that reached its emitters. The save waits for those roots with no limit of its own; a root that
waits on held work is cut with that work and negatively acknowledged, and the ingestor's redelivery
contract applies. A raw quiesce buffer is outside runtime graph work, so a shutdown discards what it
retained instead of replaying it. See [Planned Ownership Handoffs And
Failover](control-plane.md#planned-ownership-handoffs-and-failover) and [Shutdown And
Recovery](shutdown.md#connector-contracts) for the per-ingestor acknowledgement and redelivery
contract at shutdown.

Ordinary model-alteration quiesce still does not wait for downstream ACK chains. Already admitted
route batches continue downstream, and an ingestor item not yet acknowledged, committed, or deleted is
eligible for redelivery on resume. A connected mode's raw quiesce buffer is outside runtime graph
work. Ordinary relay backpressure is also independent of `ON QUIESCE`.

Buffered payloads drain in arrival order per instance before that instance admits new live intake.
Input the instance had already read when the pause ended goes behind them too. There is no total
order across instances. Decode, timestamp selection, filters, construction, routing, and domain
pacing use the configuration in effect at delivery, so a codec installed by an alteration decodes
payloads buffered during its hold. `TIMESTAMP NOW` therefore records delivery time. Bounds are per
instance, and an endpoint has an independent buffer on every serving node.

A payload stays in its buffer, counted in the buffered records and bytes and within `MAX SIZE`,
until its messages enter their ingest group, and overflow never discards it while it drains. With a
`JAQ JSON` or `JAQ CBOR` codec, that is as soon as its first messages are decoded. Its sender was
already answered or its ingestor has moved past it, so when its codec's `ON INGESTION`
transformation finds every data-path permit held, or no room in Data, the payload waits
for them. It stays ahead of work that asks later and keeps its place at the front of the buffer. A
new quiesce, or the end of the ingestor's run, before its first messages enter their group ends the
wait and leaves the payload there. From then on the payload has left the buffer and finishes as work
in motion, which a graceful stop, a shutdown drain and an ownership handoff wait for. Nothing else
holds the payload then, so an ingestor that stops delivers the rest of it first, however many pieces
its codec decodes it in. Only a stop that is enforced cuts it. A payload its codec refuses leaves
the buffer as a decode rejection, after the messages before the failure. See [When The Codec Refuses
A Payload](#when-the-codec-refuses-a-payload).

Memory pressure never adds buffered bytes. During memory-pressure quiesce, a `BUFFER` push ingestor
drops and counts new payloads, polling ingestors skip polls, and endpoints reject. Payloads already
buffered by an overlapping alteration remain retained. `DROP` continues to discard and `SUSPEND`
continues to hold at the ingestor.

`DESCRIBE INGESTOR` renders `quiesce:`, `quiesce state: none|entity hold|ownership handoff|departing
unit|domain pause|domain stop|memory pressure|shutdown`, `status: quiesced` for every active hold,
and the four quiesce counters.
It also renders `nervix_ingestor_transport_redeliveries_total`, the acknowledgements and rejections
the node discarded after a RabbitMQ, SQS or MQTT ingestor reconnected, because the broker redelivers
what the lost connection did not acknowledge; see
[Connector Crates And The Connector Contract](connector-contract.md). It renders
`nervix_ingestor_decode_rejections_total` and `last decode rejection:` as well; see
[When The Codec Refuses A Payload](#when-the-codec-refuses-a-payload). It renders
`nervix_ingestor_oversized_payloads_total`, the payloads the node's ingestor dropped because they
exceed their client's message size bound, such as a Syslog UDP datagram larger than
`max_message_size`; see [Oversized payloads](connector-contract.md#oversized-payloads).
`SHOW CREATE` round-trips the full clause.

## Errors Before The Routes

An ingestor may write its own ordered list of [error arms](processors.md#message-errors), once,
after `DECODE USING`, `TIMESTAMP` and `FILTER WHERE` and before its first `TO`. An arm written after
a route's clauses belongs to that route instead. The ingestor's own arms receive exactly the
failures that happen before any route, each once:

- a payload its codec refuses, class `CODEC` and operation `decode`; see
  [When The Codec Refuses A Payload](#when-the-codec-refuses-a-payload)
- a payload its [`RATE LIMIT`](#rate-limits) refuses, class `LIMIT` for a payload that costs more
  than a clause's `BURST`, `EVALUATION` for a measure that fails, and `THROTTLED` for a
  payload the current allowance cannot admit, all with operation `rate_limit`
- an answer to an `HTTP REQUEST` poll that its `ON RESPONSE` arms [refuse](#http-poll-responses),
  class `REFUSED` or `DESTINATION LIMIT`, or whose body they [cannot
  read](#http-poll-response-bodies), class `LIMIT` or `CODEC`, operation `poll`
- a message the ingestor cannot admit: an event timestamp it cannot use, or a metadata value its
  connector hands over that no field of its declared type can hold, class `VALIDATION` and
  operation `admit`
- a failure of `FILTER WHERE`, class `EVALUATION` and operation `filter_where`

A route's arms receive only the failures inside that route. The two lists are not a hierarchy: an
error that a route's arms rethrow, or that none of them handles, is reported and its row is not
acknowledged, and it never reaches the ingestor's own arms. An error the ingestor's own arms
rethrow, or that none of them handles, is reported the same way and its row is not acknowledged.
`RETHROW` alone reports nothing; `LOG`, an error no arm handles and an arm that fails report the
error as an event and a warning, such as `ingestor 'orders_source' message error in domain 'shop':
decode rejection 0199f1c2-… at 2026-10-17T12:00:00Z: codec 'order_codec' refused the payload from
Kafka topic 'orders' partition 0 offset 7: codec 'order_codec' failed to parse field 'total': …`.

A codec or `RATE LIMIT` refusal consumes the payload before it becomes rows. The arms keep only
what they send. In an acknowledged mode the payload's acknowledgement waits until every record the
arms send is accepted by its relay, then settles its transport position. An endpoint request
whose body the codec refuses receives the codec's refusal. When a `CLIENT PRODUCER` rate limit
consumes a batch, it marks every row `rejected`. Its error arms run beside that answer.

The ingestor's own arms read the `error` scope, the refused payload's `metadata.<field>` values
and, where the entity has headers, `read_header` and the other header functions. `error.payload`
holds the bytes its codec refused (the failing value of a payload read value by value, as [When
The Codec Refuses A Payload](#when-the-codec-refuses-a-payload) describes), those of a payload its
`RATE LIMIT` refused, or the body of an HTTP poll's answer its `ON RESPONSE` arms
[refuse](#http-poll-responses) or [cannot read](#http-poll-response-bodies), and is null for every other
error, for a `CLIENT PRODUCER` batch and for a message a paced poll's connector could not decode.
It is an optional, `SENSITIVE` `BYTES` value, so an arm stores it into an optional `SENSITIVE`
field, or leaks it explicitly with `leak_sensitive(...)`; the registry refuses any other
assignment. Nervix copies a refused payload's bytes only while one of the ingestor's own arms reads
`error.payload`. An arm may read `input` only when its class covers no error that arrives without a
row: `CREATE` and `ALTER` refuse an arm that reads `input` when its class covers `CODEC`, `LIMIT`
while the ingestor writes a `RATE LIMIT` or its `ON RESPONSE` arms test a body, `EVALUATION` while
one of its clauses has an `OF <measure>`, or `REFUSED` or `DESTINATION LIMIT` while an `ON RESPONSE`
arm refuses an answer as that. What the arms send goes to an unparametrized relay, at once, since the list belongs
to no route and to no route's `FLUSH`.

```plexus
CREATE SCHEMA undecodable_order (
  body BYTES OPTIONAL SENSITIVE,
  reference STRING,
  reason STRING,
  topic_partition I32 OPTIONAL
);

CREATE RELAY undecodable SCHEMA undecodable_order UNPARAMETRIZED;

CREATE KAFKA TOPIC INGESTOR orders_source FROM broker TOPIC 'orders' OFFSET BY DOMAIN
    MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 1s MAX 30s
    ON QUIESCE SUSPEND
    DECODE USING order_codec
    ON CODEC ERROR SEND TO undecodable
      SET body = error.payload,
          reference = error.reference,
          reason = error.message,
          topic_partition = metadata.partition
    TO order_events UNPARAMETRIZED FLUSH IMMEDIATE;
```

Here a payload `order_codec` refuses is stored with its bytes in `undecodable`, and Kafka commits
past it once the record is accepted there. Any other failure before the routes matches no arm, so
it is reported and its row is not acknowledged.

`DESCRIBE INGESTOR` lists the ingestor's own arms as `error arm <n>: <arm>` lines, or
`error arms: none`, before its outputs, and each route's as `output <i> error arm <n>: <arm>`. An
`ALTER` changes the ingestor's own list with the operations of
[Altering Error Arms](processors.md#altering-error-arms) written directly, such as
`ALTER KAFKA TOPIC INGESTOR orders_source ADD ON VALIDATION ERROR DROP`, and a route's list
inside `ALTER ROUTE TO <relay>`. Either change pauses the ingestor, as every ingestor alteration
does.

## When The Codec Refuses A Payload

A payload its codec refuses, because it is not in the wire format the codec reads or does not fit
the codec's schema, would be refused again however often its ingestor presented it. The ingestor
therefore consumes it, and a decode rejection takes its place: a message error of class `CODEC`
that the ingestor's own [error arms](#errors-before-the-routes) handle. Its message begins
`decode rejection`.

Whatever the arms do, the ingestor never presents the payload again, and the other payloads of its
batch continue through the ingestor's routes. An acknowledged delivery mode settles the refused
payload's position on its transport together with the rest of the batch, once what the arms sent
of it is accepted, so a Kafka consumer group commits past it and a RabbitMQ queue no longer holds
it. In `MODE NO ACK` the payload is dropped with its rejection, keeping only what the arms sent. A
`JAQ JSON` or `JAQ CBOR` codec that refuses one value or message of an unfolding payload ends the
payload there: the messages before it stay and move on, and nothing after it is read; so does an
unfolding that panics. A codec that needs a payload's whole text, such as `JAQ YAML` or a protobuf
`ON INGESTION`, refuses the whole payload. `error.payload` holds the bytes of what the codec
refused: for a `JAQ JSON` or `JAQ CBOR` payload, the value that failed, without the space before
it, or, when the reader could not read that value and so cannot tell where it ends, everything
from its start to the end of the payload (to the end of what arrived, for an answer read as it
arrives); for any other codec, the whole payload.

A paced poll's message its connector cannot decode into a payload before any codec sees it, such
as a [Prometheus sample](#prometheus-samples) whose value is no number, takes the same path: the
rejection names the connector instead of a codec, such as `connector PROMETHEUS refused the
payload`, and no position or field.

A decode rejection carries a stable UUIDv7 reference, the class `codec`, the operation `decode`, the
codec or connector that refused the payload, the fields the codec named at fault, the instant the
ingestor took the payload in, and the codec's diagnostic as its message. When the ingestor's
metadata names where on its transport the payload was read, the rejection names it too: a Kafka
record's topic, partition and offset, or the peer a syslog frame came from. An ingestor whose
metadata holds only headers names no position, because a header value is what its sender wrote. The
rejection never holds the payload, and the codec's diagnostic names the codec and the field at
fault, never a payload value. The payload's bytes reach the arms only as `error.payload`.

The node counts the payloads its ingestor consumed this way in
`nervix_ingestor_decode_rejections_total`. `DESCRIBE INGESTOR` renders that count and
`last decode rejection:`, the latest rejection on the node that runs the ingestor, or `-` before
the first.

A payload waiting for a data-path permit has yet to be decoded. The wait leaves the decode
rejection count unchanged. See [When Every Data-Path Permit Is Held](#when-every-data-path-permit-is-held).
An endpoint ingestor in `MODE NO ACK` accepts a body its codec refuses and reports it the same way, including a body
its quiesce buffer retained.

## When Every Data-Path Permit Is Held

A codec with an `ON INGESTION` transformation takes a data-path permit to
[unfold](schemas-and-codecs.md#unfolding-payloads) each payload, and reserves in Data, as a source's
new work, the part of the payload it reads and what it holds. The node makes one permit available per CPU
by default and shares those permits with UDF calls, model runs and WASM state renders. When every
permit is held, or Data has no room, the ingestor keeps the payload it has accepted and
waits its turn, holding nothing, before decoding it. The payload is never refused: a busy node
delivers late. With a `JAQ JSON` or `JAQ CBOR` codec, a payload's first messages move on before the
rest of it is read, so a large payload waits between the parts it reads, and each wait follows the
rules below.

- An ingestor's payload, acknowledged or not, waits in its host before it is decoded. The ingestor
  takes nothing further from its source while it waits, so the wait reaches the transport as
  backpressure, and the payloads behind it stay with the transport, in order. An acknowledged batch
  is not rejected and presented again, and its `ACK TIMEOUT` starts only once it is dispatched.
- A payload that `BUFFER` retained waits for a permit when its buffer drains. See
  [Quiesce Modes](#quiesce-modes).
- A paced ingestor's poll waits the same way. Waiting delays the next poll, and the domain cadence
  coalesces the occurrences it missed into one poll at the newest due instant.
- An [endpoint ingestor](#http-endpoint-and-websockets-endpoint)'s HTTP body waits for a permit
  while its request lasts. The sender still holds the body and waits for an answer. A sender
  that gives up the request gives up its place in line. Only a node that is stopping is answered
  503 without `Retry-After`, counted in `nervix_ingestor_unfolding_refused_total` and left for the
  sender to send again. A body with a value larger than the whole of Data is a decode
  rejection: `MODE ACK` answers 400 once the messages before that value were acknowledged. A
  WebSocket frame in `MODE NO ACK` has no answer its sender waits for, so it waits for a permit
  like an ingestor's payload, and its connection reads nothing further meanwhile. The frame counts
  as work its ingestor admitted, so a drain, an ownership handoff and a graceful stop wait for it,
  and it ends unprocessed only when its ingestor's intake ends.

While a payload waits, its ingestor keeps its transport within the transport's own bounds:

| Entity | While a payload waits for a permit |
| --- | --- |
| `HTTP REQUEST`, `PROMETHEUS QUERY` | Nothing is read. The next poll is delayed. |
| `NATS SUBJECT` | The client keeps its connection and reads the subscription, holding up to 65,536 messages before it drops the newest as a slow consumer. |
| `NATS STREAM`, `SQS QUEUE` | Every delivery mode is acknowledged, and the transport keeps what the ingestor has not read yet. |
| `ZEROMQ PULL` | Unread messages stay in the socket's kernel buffers, and then the pushing peers wait. Nothing is dropped. |
| `SYSLOG LISTENER` | The listener stays bound. The kernel drops UDP datagrams beyond the socket's receive buffer, and TCP and TLS senders wait once the listener's 64-frame queue is full. |
| `KAFKA TOPIC` | A consumer group's member stays in its group: from half of `max.poll.interval.ms` after the consumer last took a record, Nervix pauses fetching and services the group for as long as the payload waits, and fetching resumes at the next unread offset. A domain-offset reader keeps its assignment. Kafka's retention keeps what the ingestor has not read. |
| `PULSAR TOPIC` | The consumer keeps its connection, and the broker stops sending once the receiver queue's flow permits are spent. |
| `RABBITMQ QUEUE` | The connection keeps its heartbeats. In an acknowledged mode the prefetch bounds what the broker sends; in `MODE NO ACK` the client stops reading the connection once it holds `no_ack_buffer_messages` deliveries the ingestor has not taken, 8 by default, so TCP holds the broker back and what the broker has not sent stays in the queue. |
| `MQTT TOPIC` | The connection waits for a host read before taking the next publish. Keep-alive pings and requested acknowledgements still go out. The broker and TCP govern unread publishes. |
| `REDIS PUBSUB` | Nothing is read and no idle probe is sent, so unread messages wait in the connection. Redis closes a subscriber whose output buffer passes its `client-output-buffer-limit`, and the ingestor subscribes again once its next read finds the connection closed. |
| `WEBSOCKETS CONNECTION` | The connection keeps reading, so the client answers the server's pings and writes its own on their cadence, and it parks the first data frame it reads. Once a frame is parked it reads nothing further, so a server that pings with a deadline shorter than the rest of the wait closes the connection until the ingestor reconnects. |

An ingestor keeps its transport the same way while the rows it took wait for a relay whose readers
are behind, and while a pause, a retry or a stop hands on the last rows it took. In a mode that
acknowledges, an ingestor waits for the acknowledgements of each batch before it reads on, and that
wait is not one of these: a Kafka consumer group's member whose batch is not answered within
`max.poll.interval.ms` leaves its group, and the group hands its partitions to another member.

A wait never delays a stop or a new quiesce beyond their own limits. A graceful stop, a shutdown
drain and an ownership handoff wait for a payload that waits for a permit, as for any other work in
motion, because the payload counts as work its ingestor admitted. In `MODE NO ACK` they also wait
until the records decoded from it have left the ingestor for their routes, because its transport
presents none of them again. When the ingestor stops while the payload waits, it is not delivered
and its positions stay unconfirmed, so a transport that keeps positions presents it again: a Kafka
offset is not committed, and a Pulsar or RabbitMQ acknowledgement is not sent. A transport that
keeps no positions never presents it again, and an MQTT broker counts a message as delivered once a
`MODE NO ACK` ingestor has read it. When a statement replaces the run of an ingestor whose mode is
`BUFFER ... ON OVERFLOW ...`, such a payload therefore joins the pause buffer, within `MAX SIZE` and
by its `ON OVERFLOW`, and the next run delivers it. Under any other mode it is lost with the rest of
the ingestor's in-flight input; see [Shutdown And Recovery](shutdown.md#connector-contracts). A new
quiesce decides on the payload again, as on input that arrives while quiesced: `BUFFER` retains it,
`DROP` drops it and counts it in `nervix_ingestor_quiesce_dropped_total`, and a suspension, under
which a payload the ingestor already handed over still dispatches, lets it wait until a permit and
room in Data are available.

With a `JAQ JSON` or `JAQ CBOR` codec all of that holds only until the batch's first messages are
decoded. From then on they move on, and the batch is work in motion, which a new quiesce lets
finish. In `MODE NO ACK` a stop waits for the rest of it as well, however many pieces its codec
decodes it in, and only a stop that is enforced cuts it. In a mode that acknowledges, a stop ends
the batch there and leaves all of it unconfirmed, so its transport presents it again, the messages
that had moved on included.

## Branch Semantics

Ingestors are where external mixed flows enter branch-isolated processing. Every route independently
parametrizes its rows or becomes unparametrized. The parametrizer owns the key schema, TTL and
maximum branch count.

- `CREATE PARAMETRIZER <parametrizer> SCHEMA <schema> TTL <duration> MAX BRANCHES <n> EVICT LRU`
  declares the key schema, lifetime and positive limit across all partitions. Each partition holds
  its share of the limit, and a full partition evicts its own least recently used branch, never a
  branch of another partition; see [The Branch Maximum](relay.md#the-branch-maximum).
- `PARAMETRIZED BY <parametrizer> SET field = expression, ...` constructs the route's key after output
  finalization and route filtering
- `UNPARAMETRIZED` produces an absent branch key; it is not encoded as an empty string or synthetic
  root identifier
- the parametrizer defines both the branch identity and its key shape; downstream relays and parametrization-preserving processors must reference that same parametrizer
- decoded rows are appended to matching destination relays inside that group's branch
- while a batch of one branch waits for its place in the destination relay, its route takes nothing
  further, whatever the branch of the next row, and the ingestor reads nothing further from its
  source; see [Capacity](relay.md#capacity)
- downstream normal processors keep the same group until a `REINGESTOR` or `EMITTER` boundary

Per-group behavior such as downstream deduplication, reordering, and window aggregation stays scoped to that branch.

Batching follows that same rule:

- an ingestor buffers independently per branch group
- `UNPARAMETRIZED` produces one root branch and one batcher

Client-backed ingestors can use resource-mounted client config values for TLS material and other file-based settings. See [Resources](resources.md#client-config-mounts).

## Value Construction and Filters

Ingestors may declare an optional arrival filter and per-route construction clauses:

```plexus
CREATE PARAMETRIZER by_tenant
  SCHEMA tenant_branch TTL 5m MAX BRANCHES 100 EVICT LRU;

CREATE IF NOT EXISTS HTTP ENDPOINT INGESTOR notifications_in
  FROM ingress MODE NO ACK
  ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
  FILTER WHERE input.active
  TO notifications
    INHERIT ALL EXCEPT raw
    SET amount = message.amount + 1,
        normalized = lower(input.raw)
    WHERE output.tenant = 'acme'
    PARAMETRIZED BY by_tenant SET tenant = message.tenant
    FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

`FILTER WHERE` runs after codec decoding and before route processing. Each `TO` route starts with an
empty output, applies `INHERIT` and ordered `SET`, finalizes the output, evaluates its `WHERE`, and
then constructs its own branch key.

Supported blocks:

- `INHERIT ALL`, `INHERIT ALL EXCEPT ...`, or explicit `INHERIT field, ...` copies compatible
  same-named decoded fields
- `SET <field> = <expr>, ...` initializes route output fields in order
- `WHERE <expr>`: drops rows whose predicate is false or null

General notes:

- `SET` is a single clause with comma-separated assignments
- assignments execute left to right; repeated destination fields are allowed and later expressions read the latest preceding value
- later assignments may read earlier output values; repeated targets are valid
- `message.field` reads the [working message](working-message.md);
  `input.field` always reads the original decoded row and `output.field` requires prior initialization
- route `WHERE` sees finalized output through bare fields, `message`, or `output`, without fallback
- relay-qualified fields and `UNSET` are invalid
- all node expressions use explicit typing; there is no implicit cast insertion
- nested predicates and nested/chained builtin calls are supported
- leader-side validation requires every required output and branch field to be initialized
- public Models store structured expressions; the runtime never reparses Plexus
- each ingestor entity declares the typed transport metadata its messages expose as
  `metadata.<field>`, listed under Metadata in its reference below: `KAFKA TOPIC` declares
  `metadata.topic`, `metadata.partition`, `metadata.offset`, `metadata.key`, `metadata.timestamp`,
  `metadata.timestamp_type`, and `metadata.tombstone`, `MQTT TOPIC` declares the delivered packet's
  topic, flags, quality of service and MQTT 5 properties, `RABBITMQ QUEUE` declares the delivery's
  envelope and its AMQP basic properties, `SQS QUEUE` declares the message identity and its system
  attributes, `PULSAR TOPIC` declares the [message identity, times, keys and delivery fields](#pulsar),
  `SYSLOG LISTENER` declares `metadata.peer_addr`, `metadata.transport`, `metadata.tls_peer`, and
  `metadata.remote_ip`,
  `HTTP REQUEST` declares `metadata.status` and `metadata.polled_at`,
  `HTTP ENDPOINT` declares `metadata.method`, `metadata.path`, `metadata.query`,
  `metadata.remote_addr`, `metadata.host`, and `metadata.remote_ip`, `PROMETHEUS QUERY` declares `metadata.query` and
  `metadata.evaluated_at`, `WEBSOCKETS CONNECTION` declares `metadata.frame_type`,
  `WEBSOCKETS ENDPOINT` declares `metadata.frame_type`, `metadata.remote_addr`, and
  `metadata.path` and `metadata.remote_ip`, and `REDIS PUBSUB` declares `metadata.channel` and `metadata.pattern`; every
  field is optional and none is sensitive
- a route expression may read any declared field; `CREATE` and `ALTER` refuse a route that reads a
  field its entity does not declare, naming the ingestor, the route's relay and the fields the
  entity does declare. `FILTER WHERE` reads the same declared metadata fields and, when the
  entity offers headers, its headers
- an ingestor builds a metadata column only for the fields its arrival filter, route expressions or
  `TIMESTAMP AT metadata.<field>` read; an ingestor that reads none visits no metadata values and
  builds no metadata columns
- a message whose connector hands over a value its field's declared type cannot hold, such as a
  `RABBITMQ QUEUE` AMQP timestamp after 2262-04-11 or a `KAFKA TOPIC` record timestamp before
  1677-09-21 or after 2262-04-11, is refused once `FILTER WHERE` keeps it, wherever a route or
  `TIMESTAMP AT` reads that field: the ingestor's own error arms receive one message error
  with class `validation` and operation `admit` that names `metadata.<field>` and describes the
  value. The field never reads as null for it, and a field no program reads refuses nothing. An
  `SQS QUEUE` system attribute out of range fails the read instead, as its reference states
- supported ingestors expose transport headers through `read_header(name)` and `read_headers(name)`;
  header names may be any `STRING` expression, and these functions may be used in both top-level
  `FILTER WHERE` and per-route expressions

Useful built-ins include string, null-handling, numeric, regex, and contextual functions such as `lower`, `coalesce`, `abs`, `regexp_like`, `now`, and `uuid_v7`.

See [Expression Functions](filter-map-functions.md) for the full function reference.

Common expression patterns include:

- nested conditions such as `(active AND amount > 5) OR NOT flagged`
- chained calls such as `lower(trim(raw))`
- arithmetic expressions such as `(amount + fee) / divisor`
- explicit conversions such as `PARSE(raw)` in an assignment to an `I64` field.
  `TRY_PARSE(raw)` yields a typed null when the text cannot be read as an integer.
- typed reads of JSON text held in a `STRING` field, such as `JSON_VALUE(raw, '$.order.id')` in
  an assignment to an `I64` field, or `JSON_VALUE::<INT64>(raw, '$.order.id')` elsewhere; see
  [JSON Documents](filter-map-functions.md#json-documents)

The expression type surface matches the full Nervix internal schema type set:

- `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`
- `F32`, `F64`
- `BOOL`, `STRING`, `BYTES`, `DATETIME`, `DURATION`, `DECIMAL<p, s>`
- `ARRAY<...>` and `VEC<...>`

`DATETIME` is the internal logical timestamp type. JSON or AVRO `string` and CBOR `text` wire values
require `ENCODE <field> AS RFC3339` before they can decode into the named `DATETIME` field.
`DURATION` is a signed length of time. A codec reads it as ISO 8601 text or as a number in a unit
set by its `ENCODE` rule. See [Durations](schemas-and-codecs.md#durations).

An exact `DECIMAL<p, s>` enters through a [client ingestor](#client-ingestors) as an Arrow decimal
column or through an AVRO or CBOR codec in the format's native decimal form. See
[Decimal Wire Fields](schemas-and-codecs.md#decimal-wire-fields).

### Payload Facts

Every ingestor entity declares `payload.bytes: U64`, required and not sensitive. It counts the
original bytes supplied by its transport: a Kafka record's value without its key or headers; a
Pulsar, MQTT, NATS, RabbitMQ, Redis or SQS message body; the first frame of a ZeroMQ message; a Syslog frame; a WebSocket data
message; an HTTP request body; or an HTTP or Prometheus poll's response body. Decompressed HTTP
bodies count after decompression. A Prometheus poll's samples share the size of its original
response body. A `CLIENT PRODUCER` counts the exact submitted Arrow IPC batch body and alone
also declares `payload.rows: U64`, the original batch's row count.

An `HTTP REQUEST` ingestor whose codec reads each answer value by value as it arrives, `JAQ JSON`
or `JAQ CBOR` with an `ON INGESTION` program, sends an answer's messages on before the answer has
ended, so its size is not known while they flow. `CREATE` and `ALTER` refuse `payload.bytes` in
such an ingestor's `FILTER WHERE` and routes, naming the site and the codec, as in
`ingestor 'feed_reader' in domain 'shop' reads payload.bytes in its route to 'sized_events', but
codec 'tenant_event_codec' reads each payload value by value as it arrives, so its size is not
known while its messages flow`. A codec change that would leave such a read behind is refused the
same way.

These facts are available in `FILTER WHERE`, route construction and route `WHERE`. A payload that
decodes into several rows repeats its byte count on every row; filtering and construction do not
change the count, and client rows retain their whole batch's row count. The host builds only the
fact columns a program reads, shares them across selected views and routes, and never copies a
body to measure it. For example:

```plexus,ignore
FILTER WHERE payload.bytes > 1024
TO measured INHERIT ALL SET size = payload.bytes
  UNPARAMETRIZED FLUSH IMMEDIATE
```

`CREATE` and `ALTER` refuse an undeclared payload field, naming the entity and its declared fields.
In particular, `payload.rows` is available only on `CLIENT PRODUCER`.

`HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT` and `SYSLOG LISTENER` also expose
`metadata.remote_ip: STRING OPTIONAL`. It is the actual peer's IP without its port: `127.0.0.1`
for an IPv4 loopback peer and `::1` for an IPv6 loopback peer. Their existing address fields retain
the port. These peer facts describe the accepted connection or datagram and do not read forwarded
HTTP headers.

### Header Context

Some ingestors receive transport metadata alongside the decoded payload body. They expose it through two functions:

- `read_header(name)` returns the first value as an optional `STRING`, or `NULL` when the header is absent
- `read_headers(name)` returns a required `LIST<STRING>` in the order the connector's header model
  keeps the values, or an empty list when the header is absent

The `name` argument can be any expression that returns `STRING`. The ingestors in the generated
table support both functions in top-level `FILTER WHERE` and in per-route `SET` and `WHERE`
expressions. Each entity's declared [header model](./connector-contract.md#header-models) decides
name matching, order and repeated values. `DESCRIBE INGESTOR` shows the model on its `headers:` line.

`HTTP ENDPOINT` and `WEBSOCKETS ENDPOINT` expose UTF-8 request headers, from the opening HTTP
upgrade in the WebSocket case. They count dropped non-UTF-8 values in
`nervix_ingestor_header_values_dropped_total`. `HTTP REQUEST` exposes UTF-8 response headers.
`WEBSOCKETS CONNECTION` exposes printable ASCII headers from its upgrade response.
`RABBITMQ QUEUE` converts typed AMQP headers to strings. `SQS QUEUE` reads `String` and `Number`
attributes as the service sends them and decodes `Binary` attributes as UTF-8, replacing invalid
sequences with U+FFFD.

<!-- connector-matrix:ingest-headers:start -->
| Ingestor | Header model | What `read_header` and `read_headers` find |
| --- | --- | --- |
| `HTTP REQUEST` | `repeats_by_name`, lowercase names | every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| `HTTP ENDPOINT` | `repeats_by_name`, lowercase names | every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| `KAFKA TOPIC` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included. Nervix reads values as UTF-8, replacing each invalid sequence with U+FFFD. A null value reads as an empty string. Both keep the header in its original position. |
| `PULSAR TOPIC` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `MQTT TOPIC` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `NATS SUBJECT` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `NATS STREAM` | `ordered_repeats`, exact names | every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| `RABBITMQ QUEUE` | `sorted_by_name`, exact names | one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
| `SQS QUEUE` | `last_wins`, exact names | one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |
| `WEBSOCKETS CONNECTION` | `repeats_by_name`, lowercase names | every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| `WEBSOCKETS ENDPOINT` | `repeats_by_name`, lowercase names | every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |

`CLIENT PRODUCER`, `REDIS PUBSUB`, `PROMETHEUS QUERY`, `ZEROMQ PULL`, `SYSLOG LISTENER` carry no transport headers and refuse `read_header` and `read_headers`.
<!-- connector-matrix:ingest-headers:end -->

`read_headers` returns a name's values in the order its model keeps them, at most one of them where
the model keeps one value per name. An ingestor whose model records names in lowercase is read in
lowercase: `read_header("x-tenant")` finds the field an HTTP peer sent as `X-Tenant`, while
`read_header("X-Tenant")` finds nothing. Every other ingestor matches a name exactly, letter case
included.

The same captured ingestor envelope remains available to the error arms of a supported ingestor, so
an arm's `WHERE` and the `SET` of its `SEND TO` may also call `read_header` and
`read_headers`.

Header values are non-sensitive strings and do not propagate through relays unless explicitly
assigned to schema-backed fields:

```plexus,ignore
SET route = read_header(lower(input.route_header))
WHERE read_header("tenant") = output.tenant
```

Leader-side validation rejects these functions for an ingestor that carries no transport headers, the
ingestors the table above lists after it, with a message that names the ingestor's phrase, such as
`REDIS PUBSUB ingestors do not support read_header or read_headers`.

## TLS Client Configuration

For outbound ingestor clients, TLS is configured on the `CLIENT`, not on the `INGESTOR`.

General pattern:

```plexus,ignore
CREATE [IF NOT EXISTS] <kind> CLIENT <name>
  MOUNT <tls_resource> VERSION <n>|LATEST
  CONFIG {
    ...
    tls_ca_file = '{{ tls_resource }}/ca.pem'
  };
```

Transport-specific schemes and keys:

- `KAFKA`: librdkafka properties with the [reserved keys and consumer settings](#kafka) described below. Typically set `'security.protocol' = 'ssl'`, `'ssl.ca.location' = '{{ tls_resource }}/ca.pem'`, and if needed `'ssl.certificate.location'` plus `'ssl.key.location'`.
- `HTTP`: use an `https://...` endpoint. Nervix honors `tls_ca_file`, `tls_cert_file`, `tls_key_file`, and optional `timeout_ms`.
- `PROMETHEUS`: use an `https://...` `addr`. Nervix honors `tls_ca_file`, `tls_cert_file` and `tls_key_file`, and the client requires `timeout_ms`; see [Prometheus](#prometheus) for every key it declares.
- `WEBSOCKETS`: use a `wss://...` endpoint. Nervix trusts `tls_ca_file` beside the bundled WebPKI
  roots and the platform's native roots, and presents `tls_cert_file` with `tls_key_file` as its
  client certificate. A plaintext `ws://...` endpoint reads no TLS file, so `CREATE WEBSOCKETS
  CLIENT` refuses all three with it; see [`WEBSOCKETS CONNECTION`](#websockets-connection).
- `MQTT`: use `mqtts://...` in `addr`. Nervix requires `tls_ca_file` for server trust and also supports `tls_cert_file` plus `tls_key_file` for mTLS. A plaintext `mqtt://` address reads no TLS file, so `CREATE MQTT CLIENT` refuses all three with it.
- `NATS`: use `tls://...` in `addr`. Nervix trusts the platform's native roots, or only `tls_ca_file` when it is set, and presents `tls_cert_file` with `tls_key_file` as its client certificate; a `nats://` address uses TLS only when the server requires it. See [NATS](#nats).
- `PULSAR`: use `pulsar+ssl://...` in `addr`. Nervix honors `tls_ca_file`, presents `tls_cert_file` with `tls_key_file` as its client certificate, and honors optional `tls_allow_insecure_connection` plus `tls_hostname_verification_enabled`, all of which `CREATE PULSAR CLIENT` refuses with a plaintext `pulsar://...` address; see [Pulsar](#pulsar).
- `RABBITMQ`: use `amqps://...` in `addr`. Nervix honors `tls_ca_file` and presents `tls_cert_file` with `tls_key_file` as its client certificate; see [RabbitMQ](#rabbitmq).
- `REDIS`: use `rediss://...` or `valkeys://...` in `addr`. Nervix trusts the host's trust store, or
  only `tls_ca_file` when it is set, and presents `tls_cert_file` with `tls_key_file` as its client
  certificate. A plaintext `redis://` or `valkey://` address reads none of the three files; see
  [Redis Pub/Sub](#redis-pubsub).
- `SQS`: use an `https://...` `endpoint`. Nervix trusts the platform's native roots, or only
  `tls_ca_file` when it is set, so a CA file written for an SQS-compatible local or test endpoint
  does not also trust AWS's certificates. `CREATE SQS CLIENT` refuses a file that holds no
  certificate it could trust. An SQS connection presents no client certificate, so
  `CREATE SQS CLIENT` refuses `tls_cert_file` and `tls_key_file`; see [SQS](#sqs).
- `SYSLOG`: select `protocol = 'tls'`. An ingestor requires `tls_cert_file` and
  `tls_key_file`; optional `tls_client_ca_file` enables required client-certificate verification.

A damaged TLS file keeps the ingestor from starting or from connecting. The answer of the statement
that starts it, or `DESCRIBE INGESTOR`, then names the file and what is wrong with it, such as
`TLS private key '/etc/nervix/client-key.pem' has a PEM section without an end` for a key that lost
its line breaks. Kafka's driver names its property instead, such as `ssl.key.location`. No answer,
status or log line shows what such a file holds. [TLS Files](./errors-and-diagnostics.md#tls-files)
lists the kinds of damage.

`HTTP REQUEST` and `PROMETHEUS QUERY` ingestors resolve endpoint names through the node's
configured DNS resolver.
A client `timeout_ms` covers name resolution, connection establishment, TLS, and the response.
The endpoint name remains the HTTP authority and HTTPS certificate name after resolution.
RabbitMQ resolves the host of its `addr` the same way and verifies an `amqps` broker certificate
against that host; see [RabbitMQ](#rabbitmq).
Redis Pub/Sub also resolves its `addr` hostname through the node resolver for each dedicated
subscription connection; see [Redis Pub/Sub](#redis-pubsub).
MQTT resolves the host of its `addr` through the node resolver for every connection and verifies
an `mqtts` broker certificate against that host; see [MQTT](#mqtt).
A `WEBSOCKETS CONNECTION` resolves the host of its client's `endpoint` the same way for every
connection and resume, and verifies a `wss` server certificate against that host; see
[`WEBSOCKETS CONNECTION`](#websockets-connection).

Example Kafka TLS client:

```plexus
CREATE IF NOT EXISTS KAFKA CLIENT kafka_tls
  MOUNT dev_tls VERSION 1
  CONFIG {
    'bootstrap.servers' = '127.0.0.1:9094',
    'security.protocol' = 'ssl',
    'ssl.ca.location' = '{{ dev_tls }}/ca.pem'
  };
```

Example HTTP TLS client:

```plexus
CREATE IF NOT EXISTS HTTP CLIENT http_tls
  MOUNT dev_tls VERSION 1
  CONFIG {
    endpoint = 'https://127.0.0.1:18443/http/notifications',
    timeout_ms = 5000,
    tls_ca_file = '{{ dev_tls }}/ca.pem'
  };
```

## Client Deadlines

A client's `timeout_ms`, `connect_timeout_ms` and `idle_timeout_ms` mean the same thing for every
connector that reads them. `timeout_ms` bounds the whole of one request or operation: name
resolution, connection setup, TLS and the answer. `connect_timeout_ms` bounds establishing a
connection: name resolution, the address attempts, TLS and the protocol's own handshake.
`idle_timeout_ms` bounds how long a connection may carry nothing while its connector waits to read
from it. Each value is a positive whole number of milliseconds.

`HTTP` and `PROMETHEUS` clients read `timeout_ms`. A `NATS STREAM` ingestor bounds the release of
its pull by it, and a `NATS SUBJECT` ingestor refuses a client that sets it; see
[NATS time limits](#nats-time-limits). `RABBITMQ`, `REDIS` and `WEBSOCKETS` clients read
`connect_timeout_ms`, and allow 30 seconds when it is left out. A `WEBSOCKETS` client also reads
`idle_timeout_ms`: where it is left out, three `ping_interval_ms` intervals bound the silence, or 30
seconds without configured pings; see [`WEBSOCKETS CONNECTION`](#websockets-connection). An `HTTP`
client's `idle_timeout_ms` bounds each silence of a response body, and an `HTTP REQUEST` ingestor
that reads its answers value by value requires it; see [`HTTP CLIENT`](#http-client). A `ZEROMQ PULL`
ingestor reads
none of these keys, so nothing bounds its connection; see [ZeroMQ](#zeromq). A `RABBITMQ` client's
deadline covers resolving the broker, the address attempts, TLS, the AMQP handshake, opening the
ingestor's channel, setting its prefetch window and starting its consumer. A request or connection
that runs out of its deadline becomes the ingestor's transient status, and the ingestor tries again
on its [retry cadence](#retry-cadence); a connection that runs out of `connect_timeout_ms` is
reported naming the key and its bound.

A `SYSLOG LISTENER` serves many senders, so a sender that stalls is not the ingestor's status. A TLS
listener's client bounds the TLS handshake of each connection it accepts by `connect_timeout_ms`, 30
seconds when it is left out, and a TCP or TLS listener's client may set `idle_timeout_ms`. A
connection that runs out of either is closed, and the listener goes on reading the others; see
[Syslog](syslog.md). [Connector Capabilities](connector-capabilities.md) lists each entity's network
waits and what bounds each one, including the waits nothing bounds yet.

For a `KAFKA` client, `socket.timeout.ms` also bounds each admitted ingestor control job, including
executor queueing, metadata and partition inspection, offset lookups, watermarks and seeks. Its
native default is 60 seconds, and librdkafka accepts 10 through 300000 milliseconds. The job's
native waits share its remaining budget rather than restarting the timeout per partition.
Exhausted executor admission and an expired budget become transient ingestor failures and follow
its [retry cadence](#retry-cadence). Kafka control jobs take the node's connector semaphore, so a slow
broker cannot take the threads of ordinary file calls or the consensus lane. This does not bound a consumer-group
commit's native retry lifetime: the caller waits at most 30 seconds and retains that one commit
until its exact answer arrives before submitting another. Native subscribe, assign and unsubscribe
cannot be cancelled; their caller's budget limits waiting while an already-running call keeps its
worker.

Redis Pub/Sub requires `idle_timeout_ms` in its ingestor client's `CONFIG`. It bounds silence on an
established subscription while the ingestor reads, including its same-connection liveness probe;
while the ingestor does not read, nothing is read and no probe is sent. A failed probe reports the
key and its bound as a transient status and the host reconnects on the ingestor's
[retry cadence](#retry-cadence).

## Client Ingestors

The [Client Ingestors And Emitters](./client-io-architecture.md) architecture chapter follows a
complete native graph through admission, application ACK, credit, forwarding and recovery.

A client ingestor, declared under the `CLIENT PRODUCER` head, admits typed batches that applications
submit through a Nervix session instead of reading an external system. There is no
external connector client, codec, `DECODE USING`, transport header, or `NO ACK` mode: a submitted batch
already carries the ingestor's input schema, and every batch is acknowledged.

```plexus
CREATE SCHEMA order_in (
  region STRING, order_id STRING, amount I64, card STRING SENSITIVE
);
CREATE SCHEMA region_key (region STRING);
CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 100 EVICT LRU;

CREATE CLIENT PRODUCER INGESTOR orders_in
  FROM SCHEMA order_in
    MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
    ON QUIESCE SUSPEND
  TIMESTAMP NOW
  TO orders_by_region
    INHERIT region, order_id, card
    SET amount_cents = input.amount * 100
    PARAMETRIZED BY by_region SET region = message.region
    FLUSH IMMEDIATE;
```

<!-- connector-matrix:ingest-client-producer:start -->
```plexus,ignore
CREATE CLIENT PRODUCER INGESTOR <name>
  FROM SCHEMA <schema>
  MODE <mode>
  ON QUIESCE <quiesce>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | SCHEMA &lt;schema&gt; |
| Locator and validation rule | Not offered: The body references the native schema; there is no external topic, queue or table to locate. |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: Native Arrow batches cross an application session; producers submit batches and consumers explicitly acknowledge delivery attempts, with no broker envelope. |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: the server answers every unaccepted row as not taken and releases its credit immediately, leaving those rows with the client library to resend once admission opens. |
| Metadata | metadata.user: STRING OPTIONAL |
| Payload facts | payload.bytes: U64<br>payload.rows: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | application sessions submit batches to the node's client endpoint<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | none |
| Acknowledgement confirmation | none |
| Buffers | `submitted_batches` (counted with the rest its ingestor or emitter holds, owned by client session): batches one producer submits ahead of their outcomes: at most 1024 batches per producer grant, within the limit set by cluster parameter `CLIENT_PRODUCER_SESSION_BYTES`; when full, holds back what fills it |
| Network waits | the acknowledgement of an admitted batch: `ACK TIMEOUT` |
| Driver limits | None declared. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [CLIENT PRODUCER capability and mirror reference](connector-capabilities.md#client-producer-ingest).
<!-- connector-matrix:ingest-client-producer:end -->

Every clause is required and there are no defaults:

- `SCHEMA` names the input schema. A batch must carry exactly its fields, in order, with their
  types and optionality, and a producer must declare exactly those fields, including which are
  `SENSITIVE`, before it may submit anything.
- `ACK SEQUENTIAL` admits one batch at a time; `ACK PARALLEL MAX <n>` lets at most `n` admitted
  batches await their acknowledgement. The window belongs to the ingestor's one execution and every
  producer shares it, so opening more producers never widens it. Producers with queued batches take
  the window in turn.
- `ACK TIMEOUT` bounds how long an admitted batch may make no acknowledgement progress. When it
  passes, the batch is reported as failed with `ack_timeout`; its admitted work is not cancelled
  and may still complete. Downstream work that reports it is alive keeps the batch from timing
  out.
- `RETRY POLICY BACKOFF <duration> MAX <duration>` is the physical backoff a producer applies
  before sending again a batch that was refused only temporarily. It starts at `BACKOFF` and
  doubles up to `MAX`, which must not be shorter than `BACKOFF`. Producers are told it when they
  open.
- `ON QUIESCE SUSPEND` is the only quiesce mode. Admission stops for the hold: producers are told
  that admission is suspended, queued batches that were not admitted yet are refused as
  `suspended`, and the producer keeps them to send again once admission reopens.

Timestamp selection, `FILTER WHERE`, route construction, `WHERE`, parametrization, route
`FLUSH`, the ingestor's own and its routes' error arms behave as for every ingestor; `message` and
`input` read the submitted row. `metadata.user` is the opening session's authenticated user name,
shared by every row of every batch that producer submits. It is a `STRING` field with the metadata
namespace's optional type, and an authenticated producer always supplies it. The name is canonical
lowercase, including when the application signed in with uppercase letters. A submitted field
cannot replace this identity. `FILTER WHERE metadata.user = 'alice'` selects Alice's batches;
`SET who = metadata.user` copies the identity into an optional `STRING` output field.

Client batches carry no transport headers and refuse `read_header` and `read_headers`.
The ingestor executes on its one scheduled cluster node. A producer is opened on a session that
any live node may serve, and that
node forwards the producer's batches to the ingestor's node; a console session, like every console
session, is served only by the leader. Forwarding preserves each producer's authenticated identity
independently, including when producers of different users share the same node-to-node link.

`ALTER CLIENT PRODUCER INGESTOR ... SET FROM SCHEMA ...` replaces the complete ingestor body, and
`SET QUIESCE SUSPEND` restates the only quiesce mode. `SHOW CREATE INGESTOR` renders the
`CLIENT PRODUCER` head and the whole `FROM SCHEMA` body.

### Submitted Batches

A batch is one canonical Arrow IPC stream: the schema message, exactly one record batch, and the
end-of-stream marker. It is uncompressed and has no dictionary or extension encodings, and its
Arrow schema is exactly the input schema in Nervix's Arrow representation of each type, with no
field metadata. A batch carries at most the rows in its producer grant (65,536 by default) and at most the bytes one submission may carry,
which is the smaller of the producer's granted bytes and what one session frame holds. The node
that executes the ingestor validates the whole batch, its structure, bounds, and every column,
before any row is admitted; a batch that fails is refused whole and has no effect on the graph.
Nothing is coerced, cast, or partially admitted.

### Outcomes

Each row of an admitted batch has its own acknowledgement. The producer receives one terminal
outcome for the batch.

| Outcome | Meaning | Cause |
| --- | --- | --- |
| not admitted | No row entered the graph. | `invalid batch: <defect>`, `suspended`, `busy`, `draining`, `producer ended`, `credit exceeded` |
| completed | Every route and acknowledging emitter its rows reached confirmed them under the graph's rules. | — |
| row results | The result names each row that did not complete. Other rows completed. | `ack_timeout`, `rejected`, `interrupted` |
| unknown outcome | A connection or node loss prevented the producer from learning the batch's results. Some effects may have happened. | `owner_lost`; a client whose session ended adds `session_lost` |

Transport receipt is never an outcome. A batch completes under the normal acknowledgement rules: a
row a filter drops is resolved; a detached boundary resolves where it detaches; and an
acknowledging emitter resolves its rows at its own success boundary, such as an answer an HTTP
emitter's `ON RESPONSE` arms call `OK`. The defects of an invalid batch are `malformed`,
`unexpected message`, `compressed`, `schema mismatch`, `not one batch`, `too many rows`,
`too large`, and `invalid data`.

A row that fails on a route of an admitted batch is handled by that route's error arms exactly as
for any other ingestor: an arm that ends normally acknowledges it, once every record it sends is
published to its error relay. A row that is rethrown or that no arm handles is negatively
acknowledged and receives the `rejected` result.

`suspended`, `busy`, `draining` and `producer ended` refuse a batch for the producer's sake, not for
its own, so sending the same batch again can succeed and repeats nothing. The client libraries do it
themselves: on the declared backoff while the producer stays attached, and otherwise once it is
attached again, for which they reopen a lost session. An application sees `producer ended` only when
its producer itself ended. `invalid batch` and `credit exceeded` are final for the batch. Nervix never
replays rows that failed or whose outcome is unknown. The application can use the row indexes
to decide which records need attention. A failed or unresolved row may already have produced an
effect, so an application keeps its source data and reconciles those effects before replaying it.

### Producers

A producer is opened on a session with an explicit domain and ingestor, the fields it expects, and
the credit it asks for: how many batches and how many bytes it may have outstanding. The open is
answered with the input schema, the domain's START generation, the identity of the endpoint
contract, the attachment, the policy above, the granted credit, and whether admission is open now.
A later `USE` does not move a producer. An open is refused, with nothing left attached, when the
domain does not exist or is stopped, the ingestor does not exist, reads a transport, or is not
running on its scheduled node, the expected fields differ, the credit is larger than one producer
may ask for, the session or node has no room left, or the session holds a transaction.

| Limit | Value |
| --- | --- |
| Producers per session | 32 |
| Outstanding bytes per session | Committed producer cap, 32 MiB by default |
| Outstanding bytes per node, including batches retained for forwarded producers | No limit of its own: each batch's credit is reserved in the node's `intake` memory pool, and credit waits while the pool is full; see [Client Session Protocol](client-session-protocol.md#producers) |
| Batches one producer may ask to have outstanding | 1,024 |
| Rows per batch | Grant's committed client-row cap, 65,536 by default |

A batch holds its share of the credit from the moment it is sent until its outcome is observed. A
batch sent beyond the credit is refused as `credit exceeded` without reaching the graph, and the
producer is ended as a protocol violation; the batches it already submitted still receive their
outcomes.

A producer stays attached while the ingestor's endpoint contract holds. The contract is the
ingestor as producers see it — its input schema, mode, timestamp, filter, routes, its own and its
routes' error arms, and the parametrizations its routes construct — without the routes' `FLUSH`
cadence. The server ends a producer, as the last event about it, with one of these reasons:

| Reason | When |
| --- | --- |
| `endpoint changed` | An alteration changed the endpoint contract, or made the ingestor read a transport. |
| `endpoint removed` | The ingestor or its domain was dropped. |
| `domain stopped` | The domain stopped, or a new `START` replaced the generation the producer attached under. |
| `relocated` | A planned ownership handoff moved the ingestor to another node. |
| `shutting down` | The serving node, or the node that executes the ingestor, is shutting down. |
| `owner lost` | The node that executes the ingestor, or the connection to it, was lost. |
| `protocol violated` | The producer sent a batch beyond its credit. |

An ended producer's queued batches are refused as `producer ended`, and its admitted batches whose
acknowledgement is unresolved have an unknown outcome. That holds when the node that executes the
ingestor dies or stops answering, too: the node that forwards a producer's batches to it clears each
batch before it may be admitted, so after the loss it refuses every batch it never cleared as
`producer ended`, and only the cleared ones have an unknown outcome with cause `owner_lost`. A
producer can be attached again as soon as the ingestor runs again. An alteration that keeps the contract, such as one that changes only a route's
`FLUSH`, suspends admission for its hold and reopens it afterwards with every producer attached. A
planned ownership handoff stops intake for good on the former owner: batches that arrive are
refused as `draining`, admitted ones complete there, and its producers end as `relocated` once the
new owner is committed.

### Observing Client Ingestors

`SHOW INGESTORS` lists every ingestor of the domain with the connector and entity it reads, its
codec or schema, the node that executes it, and its state. A client ingestor adds whether it admits
batches, its attached producers, the batches and bytes they have outstanding, and the batches
holding a slot of its window:

```text
orders_in from=CLIENT PRODUCER schema=order_in owner=node-2 status=running admission=open producers=2 outstanding_batches=3 outstanding_bytes=2412 admitted_batches=2
```

`DESCRIBE INGESTOR` renders `from: CLIENT PRODUCER SCHEMA order_in`, then `options: none`, the
complete acknowledgement window on `mode:`, and `quiesce: SUSPEND`. Its runtime rows include
`schema:`, `owner:`, `admission:`, `producers:`, `forwarded producers:`, `outstanding batches:`,
`outstanding bytes:`, and `admitted batches:`. The
node that executes the ingestor also exports the same counts and every answered batch as metrics;
see [Metrics And Observability](metrics-and-observability.md#client-ingestors). An `HTTP ENDPOINT`
or `WEBSOCKETS ENDPOINT` ingestor answers an acknowledged request in this vocabulary too, and counts
every request and frame it answers in `nervix_ingestor_endpoint_requests_total` by outcome; see
[`HTTP ENDPOINT` And `WEBSOCKETS ENDPOINT`](#http-endpoint-and-websockets-endpoint).

## External Names

An ingestor names the external entity it reads with a string literal: a topic, consumer group,
subscription, queue, channel, channel pattern, subject, queue group, JetStream stream or consumer,
or MQTT topic filter. Nervix keeps the name exactly as written, letter case included, and sends it
to the external system as written. Each entity validates its names when `CREATE` or `ALTER`
applies, by the external system's own rule where it has one:

| Entity | Name | Rule |
| --- | --- | --- |
| `KAFKA TOPIC` | `TOPIC` | 1 to 249 ASCII letters, digits, `.`, `_`, and `-`, and neither `.` nor `..`: the broker's own rule |
| `KAFKA TOPIC` | `CONSUMER GROUP` | 1 to 255 bytes without control characters |
| `PULSAR TOPIC` | `TOPIC` | A local name without `/`, which the client places in its `namespace` (`public/default` unless the client configures one), or a fully qualified `persistent://tenant/namespace/topic` or `non-persistent://tenant/namespace/topic`. At most 1,024 bytes, without whitespace, control characters, or an empty level |
| `PULSAR TOPIC` | `SUBSCRIPTION` | 1 to 255 bytes without control characters |
| `RABBITMQ QUEUE` | `QUEUE` | 1 to 255 bytes: the AMQP 0-9-1 limit |
| `SQS QUEUE` | `QUEUE` | 1 to 80 ASCII letters, digits, `-`, and `_`, and a FIFO queue's name ends in `.fifo`: SQS's own rule |
| `REDIS PUBSUB` | `CHANNEL` | 1 to 1,024 bytes of any text; a `*` is the character itself |
| `REDIS PUBSUB` | `PATTERN` | 1 to 1,024 bytes of any text, which Redis matches against channel names as a glob; see [Redis Pub/Sub](#redis-pubsub) |
| `NATS SUBJECT` | `SUBJECT` | At most 1,024 UTF-8 bytes of `.`-separated tokens, none empty, without whitespace or control characters; `*` stands for one token and `>` for the rest, each only as a whole token, and `>` only last. The byte bound and embedded-wildcard refusal are Nervix restrictions, not NATS server limits |
| `NATS SUBJECT` | `QUEUE GROUP` | 1 to 255 bytes without whitespace or control characters |
| `NATS STREAM` | `STREAM` | 1 to 255 bytes without whitespace, control characters, `.`, `*`, `>`, `/` or `\`: the JetStream server's rule, stricter only in refusing every whitespace and control character |
| `NATS STREAM` | `CONSUMER` | The rule of a stream name |
| `MQTT TOPIC` | `TOPIC` | A topic filter of 1 to 65,535 bytes without NUL; `+` stands for one level and `#` for the rest, each only as a whole level, and `#` only last. Levels are joined by `/` and may be empty. The first level is not `$share`, since Nervix forms the shared subscription itself |

A reference to a Nervix model, such as a client, endpoint, schema, codec, or relay, stays a bare
identifier.

## Supported Ingestor Types

Each subsection shows a head and the body that follows its `FROM`; `SET FROM` takes the same body
under the same head. `DECODE USING <codec>`, the timestamp, the filter, the ingestor's own error
arms and the routes follow the body as in every ingestor statement.

| Head | Reads | Section |
| --- | --- | --- |
| `HTTP REQUEST` | Responses to the requests an `HTTP CLIENT` sends on a cadence | [`HTTP REQUEST`](#http-request) |
| `HTTP ENDPOINT` | Requests to an `HTTP ENDPOINT` | [Endpoints](#http-endpoint-and-websockets-endpoint) |
| `WEBSOCKETS ENDPOINT` | Frames on connections to a `WEBSOCKETS ENDPOINT` | [Endpoints](#http-endpoint-and-websockets-endpoint) |
| `WEBSOCKETS CONNECTION` | Frames on the outbound connection of a `WEBSOCKETS CLIENT` | [`WEBSOCKETS CONNECTION`](#websockets-connection) |
| `KAFKA TOPIC` | A topic, through a `KAFKA CLIENT` | [Kafka](#kafka) |
| `PULSAR TOPIC` | A topic, through a `PULSAR CLIENT` | [Pulsar](#pulsar) |
| `RABBITMQ QUEUE` | A queue, through a `RABBITMQ CLIENT` | [RabbitMQ](#rabbitmq) |
| `REDIS PUBSUB` | A channel, or every channel a pattern matches, through a `REDIS CLIENT` | [Redis Pub/Sub](#redis-pubsub) |
| `MQTT TOPIC` | A topic filter, through an `MQTT CLIENT` | [MQTT](#mqtt) |
| `NATS SUBJECT` | A subject, through a `NATS CLIENT` | [NATS](#nats) |
| `NATS STREAM` | A durable pull consumer of a JetStream stream, through a `NATS CLIENT` | [NATS](#nats) |
| `ZEROMQ PULL` | The PULL socket of a `ZEROMQ CLIENT` | [ZeroMQ](#zeromq) |
| `SYSLOG LISTENER` | The listener a `SYSLOG CLIENT` declares | [Syslog](#syslog) |
| `SQS QUEUE` | A queue, through an `SQS CLIENT` | [SQS](#sqs) |
| `PROMETHEUS QUERY` | A PromQL query, through a `PROMETHEUS CLIENT` | [Prometheus](#prometheus) |
| `CLIENT PRODUCER` | Batches applications submit through their sessions | [Client Ingestors](#client-ingestors) |

### `HTTP REQUEST`

<!-- connector-matrix:ingest-http-request:start -->
```plexus,ignore
CREATE HTTP REQUEST INGESTOR <name>
  FROM <client>
  (METHOD 'GET')
  [HEADERS { 'accept' = 'application/json' }]
  [MAX BODY SIZE 1MiB]
  (ON RESPONSE 2xx OK ON RESPONSE ANY RETRY | RESPONSE FORMAT JSON ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY)
  (EVERY 1s)
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | HTTP client |
| Locator and validation rule | Not offered: The client's endpoint URL names the polled resource, its path and query included, so this body has no separate external-name locator. |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | `METHOD 'GET'` (string literal); required<br>`HEADERS { 'accept' = 'application/json' }` (named string literals or client secrets); optional; omitted when unset<br>`MAX BODY SIZE 1MiB` (byte size); optional; default 16MiB<br>`ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (ordered status arms ending with ANY); `RESPONSE FORMAT JSON ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (how a body is read, then ordered arms ending with ANY, some testing the body); required<br>`EVERY 1s` (duration); required |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST |
| RATE LIMIT | Refused: the entity reads on its `EVERY` cadence. |
| Metadata | metadata.status: U16 OPTIONAL<br>metadata.polled_at: DATETIME OPTIONAL |
| Payload facts | payload.bytes: U64; refused with a codec that reads the payload value by value |
| Every live node | no; scheduled owner |
| How the host runs it | the host polls once for each occurrence of the domain cadence `EVERY` names<br>the first poll is due as soon as the cadence binds<br>a poll answers at most one message<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | statement: the statement's arms name the outcome of every answer, in written order, the last arm every answer the others do not name; the entity declares no outcome of its own |
| Buffers | `response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`response_body` (measured by itself, owned by operation): the response body, with a codec that reads it whole: set by MAX BODY SIZE; when exceeded, fails the poll; the next poll reads again<br>`response_body` (measured by itself, owned by operation): the response body, read whole for either codec where the ON RESPONSE arms test it with WHERE JAQ: set by MAX BODY SIZE; when exceeded, refuses the record or the poll it answers with a limit error<br>`response_body` (measured by itself, owned by operation): one value of the response body and the bytes the transport delivered after it, with a codec that reads it value by value: set by MAX BODY SIZE; when exceeded, ends the payload at that value as a decode rejection; the values before it stay sent and nothing after it is read<br>`response_body` (measured by itself, owned by operation): the body of an answer the ON RESPONSE arms refuse, read whole for its error's payload, with either codec: set by MAX BODY SIZE; when exceeded, the error reaches its arms without a payload<br>`pause_buffer` (counted with the rest its ingestor or emitter holds, owned by connector instance): response bodies retained during a BUFFER pause, per node and ingestor, a body read value by value read whole while it fits: set by ON QUIESCE BUFFER MAX SIZE; when full, drops and counts what does not fit |
| Network waits | a request and the redirects it follows: name resolution, connection, TLS and each response, up to the final response's head with a codec that reads the body value by value, and the whole body with one that reads it whole: `timeout_ms`; required<br>each next bytes of a body read value by value, not counting time Nervix is not reading: `idle_timeout_ms`; required<br>each next bytes of a body read whole: `idle_timeout_ms`; when omitted, what is left of timeout_ms bounds it |
| Driver limits | HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of 16,384 bytes or more as HTTP/2 counts them, are refused.<br>Redirects and proxies require the client's explicit opt-in. |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER idle_timeout_ms` |

See the [HTTP REQUEST capability and mirror reference](connector-capabilities.md#http-request-ingest).
<!-- connector-matrix:ingest-http-request:end -->

An `HTTP REQUEST` ingestor sends one request through an `HTTP CLIENT` on a cadence of domain time
and delivers the body of each successful response as one payload. A codec that reads its payloads
value by value, `JAQ JSON` or `JAQ CBOR` with an `ON INGESTION` program, decodes the body as it
arrives, so the messages of a long or endless answer, such as a JSON Lines feed, move on while the
rest of it is still on its way; every other codec decodes the body once all of it was read. One
scheduled node runs it. Every poll asks the endpoint again, so `NO ACK` is its only mode: nothing
acknowledges a response, and an instant whose poll failed or was skipped delivers nothing.

```plexus
CREATE SCHEMA order_status ( order_id I64, state STRING );
CREATE SCHEMA polled_order_status (
  order_id I64,
  state STRING,
  http_status U16 OPTIONAL,
  polled_at DATETIME OPTIONAL,
  request_id STRING OPTIONAL
);
CREATE WIRE JSON SCHEMA order_status_wire MODE STRICT ( order_id integer, state string );
CREATE WIRE JSON CODEC order_status_codec FROM WIRE SCHEMA order_status_wire TO SCHEMA order_status;
CREATE RELAY order_statuses SCHEMA polled_order_status UNPARAMETRIZED;

CREATE HTTP CLIENT orders_api CONFIG {
  endpoint = 'https://api.example.com/orders/latest',
  timeout_ms = 5000,
  'secret.api_token' = 'Bearer example-token'
};

CREATE HTTP REQUEST INGESTOR order_status_poll
  FROM orders_api
  METHOD 'GET'
  HEADERS { 'accept' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' }
  MAX BODY SIZE 1MiB
  ON RESPONSE 2xx OK
  ON RESPONSE 401, 403 MISCONFIGURED
  ON RESPONSE 404 REFUSED
  ON RESPONSE ANY RETRY
  EVERY 30s
  MODE NO ACK
  ON QUIESCE SUSPEND
  DECODE USING order_status_codec
  TIMESTAMP AT metadata.polled_at
  TO order_statuses INHERIT ALL
    SET http_status = metadata.status,
        polled_at = metadata.polled_at,
        request_id = read_header('x-request-id')
  UNPARAMETRIZED FLUSH IMMEDIATE;
```

#### HTTP Polling Requests

Each poll sends one request, which the statement's options and its client describe:

- `METHOD '<method>'` is required and sent with the spelling it is written in. It is an HTTP token
  of 1 to 64 ASCII bytes other than `CONNECT` and `TRACE` in any letter case, and `CREATE` and
  `ALTER` refuse any other method, naming the ingestor. A poll sends no body and no
  `content-length` field, whatever its method, so an endpoint that requires a length on a `POST`
  can refuse the poll.
- The request goes to the client's `endpoint` as written, its path and query included, so one client
  names one resource; see [`HTTP CLIENT`](#http-client).
- `HEADERS { '<name>' = <value>, … }` is optional and writes request fields. A name is an HTTP field
  name, compared without ASCII case; `CREATE` and `ALTER` refuse a name written twice and the names
  the transport owns: `host`, `content-length`, `transfer-encoding`, `connection`, `keep-alive`,
  `proxy-connection`, `te`, `trailer`, `upgrade` and `expect`. A value is a string literal or
  `CLIENT SECRET '<key>'`, and what it sends is UTF-8 text with no control character but a tab and
  no space or tab at either end; an empty value is sent empty. A statement writes at most 128 fields
  and 32 KiB of names and values together, the bounds an
  [HTTP emitter](emitters.md#http-request-configuration) holds its application headers to. A
  refusal names the ingestor and the header and never quotes a value, such as
  `ingestor 'order_status_poll' in domain 'shop' cannot use its HEADERS: header 'X-Event' is set more than once`.
- `MAX BODY SIZE <bytes>` bounds the response body; see
  [HTTP Polling Response Bound](#http-polling-response-bound).
- `ON RESPONSE <status>, … <outcome>` arms, ending with `ON RESPONSE ANY <outcome>`, are required
  and say what each answer means; see [HTTP Poll Responses](#http-poll-responses). With
  `RESPONSE FORMAT <format>` before them, an arm can test the answer's body; see
  [HTTP Poll Response Bodies](#http-poll-response-bodies).
- `EVERY <duration>` is required and sets the cadence; see
  [HTTP Polling Cadence](#http-polling-cadence).

Beside the fields `HEADERS` writes, a request carries the `host` field, or the HTTP/2 authority,
`accept: */*` unless `HEADERS` writes `accept`, and `accept-encoding: gzip,deflate,br` unless
`HEADERS` writes `accept-encoding`. It writes no `user-agent`.

A literal is part of the statement, so `SHOW CREATE` and `DESCRIBE INGESTOR` print it, and a
credential does not belong in one. `CLIENT SECRET` names a key of the ingestor's client and sends
that key's value, as `authorization` does in the example above. The operator names each
`secret.<name>` key of an `HTTP` client. Inspection prints the reference: `SHOW CREATE`,
`DESCRIBE INGESTOR` and the console show `CLIENT SECRET 'secret.api_token'`, and `SHOW CREATE CLIENT`
and `DESCRIBE CLIENT` mask the key as `********`. `CREATE` and `ALTER` refuse a reference to a key
the client does not hold, to a key that is not a secret, and to a value that cannot be a header,
naming the header and the key and never quoting the value. A value that keeps a `{{ … }}` template
is rendered and checked where the ingestor opens instead, and one that cannot be a header fails the
open. A poll sends the value only to the client's origin, because it follows a redirect nowhere
else. Complete serialization keeps the value, as it keeps every client secret, so a backup archive
holds it; see [Backup And Restore](backup-and-restore.md).

`ALTER HTTP REQUEST INGESTOR` changes the client, method, headers, response bound, response arms
or cadence alone with `SET CLIENT`, `SET METHOD`, `SET|DROP HEADERS`, `SET|DROP MAX BODY SIZE`,
`SET ON RESPONSE … ON RESPONSE ANY …` or `SET EVERY`, or all of them together with
`SET FROM <complete body>`, and the next poll sends the new request. `SET ON RESPONSE` restates the
whole list of arms, with `RESPONSE FORMAT` before it where an arm tests the body.

#### HTTP Poll Responses

Services use HTTP statuses differently, so the statement, not Nervix, says what each answer
means. Its `ON RESPONSE` arms, written between `MAX BODY SIZE` and `EVERY`, are required:

```plexus,ignore
ON RESPONSE <status>[, <status>…] <outcome>
…
ON RESPONSE ANY <outcome>
```

A status is three digits from `100` to `599`, such as `404`, or a whole hundred, such as `4xx`. The
arms are tried in written order and the first one that names the final status decides; the last
arm names `ANY`, every status the arms above it leave, and no other arm can. `CREATE` and `ALTER`
refuse a status outside that range and a status an earlier arm already names, which could never
decide: write `404` before `4xx`, never after it. `SHOW CREATE` and `DESCRIBE INGESTOR` print the
arms as written.

| Outcome | What the poll does |
| --- | --- |
| `OK` | Delivers the response body as one payload, which the ingestor's codec decodes, whatever the status: an answer the arms call `OK` is data. A `204 No Content` has no body and delivers nothing. The poll succeeded. |
| `RETRY` | Fails the poll as a transient failure; see [When An HTTP Poll Fails](#when-an-http-poll-fails). The next poll runs at the next due instant, sooner or later as one valid `Retry-After` asks. |
| `MISCONFIGURED` | Fails the poll as a wrong setup: `DESCRIBE INGESTOR` shows it on its `misconfigured:` line, and the ingestor waits on its [retry cadence](#retry-cadence), longer after each further failure, before it polls at the next due instant, whatever `Retry-After` asks. |
| `REFUSED` or `REFUSED AS DESTINATION LIMIT` | Raises an error of the class `refused` or `destination_limit` on the ingestor itself, for its own error arms, and takes in nothing; the next poll runs at the next due instant. |

The error of a refused poll has the operation `poll`, a message such as
`refused poll: the source of the HTTP ingestor refused its poll: HTTP ingestor returned status 404
Not Found`, and the status as `error.external_code`, such as `404`. Its `error.payload` is the
response body, read whole within `MAX BODY SIZE`, also with a codec that reads value by value, and
always sensitive; a body above the bound, or one that could not be read, leaves it null and the
error still reaches the arms. Its metadata fields and `read_header` read the refused response. An
arm writes it aside like any other error of the ingestor's own:

```plexus,ignore
ON REJECTED ERROR SEND TO refused_polls
  SET status = error.external_code, body = leak_sensitive(error.payload)
```

Such an error never comes with a row of the ingestor's schema, so `CREATE` and `ALTER` refuse an arm
of the ingestor's own that can receive it and reads `input`.

Only a final response reaches the arms. A request that could not be sent, its TLS handshake
included, a response head that did not arrive and a body that failed fail the poll as transient
failures. A redirect the client follows under its
`follow_redirects` is never judged, and the response it leads to is; a redirect it does not follow
is judged by its own status. With a codec that reads value by value, a value that is malformed or
larger than `MAX BODY SIZE` ends an `OK` answer there as a decode rejection naming its position: the
messages of the values before it stay sent, and nothing after it is read.

A route reads what answered its payload. `read_header` and `read_headers` read the response's
header fields under their lowercase names, every value of a repeated name together and in the
order the response carried them. A value is read as UTF-8 text, non-ASCII characters included. A
value that is not valid UTF-8 is left out without discarding the payload or the response's other
fields, and is counted in `nervix_ingestor_header_values_dropped_total`. `metadata.status` is the
response's status as a `U16`, and `metadata.polled_at` is the instant the poll was due, as a
`DATETIME`, rather than the instant its response arrived, so `TIMESTAMP AT metadata.polled_at` gives
each payload the instant of its poll.

A response whose `content-encoding` is exactly `gzip`, `deflate` or `br` is decompressed before
Nervix reads it, and its `content-encoding` and `content-length` fields are removed, so the payload
is the decompressed body and `read_header` reads neither field. A response in any other encoding,
or in several, arrives as it was sent, with those fields.

#### HTTP Poll Response Bodies

Some services answer `200` to every request and report a failure in the body. Without a rule for it,
such a report would be decoded as data. An arm can test the body with a JAQ program, and take the
service's own error code from it:

```plexus,ignore
RESPONSE FORMAT JSON
ON RESPONSE 200 WHERE JAQ '.status == "busy"' RETRY
ON RESPONSE 200 WHERE JAQ '.error' REFUSED CODE JAQ '.error.code'
ON RESPONSE 2xx OK
ON RESPONSE ANY RETRY
```

`RESPONSE FORMAT`, `WHERE JAQ` and `CODE JAQ` mean what they do for an HTTP emitter, whose
[HTTP response bodies](emitters.md#http-response-bodies) section describes them, the values a matcher
accepts and the codes a program can give. `RESPONSE FORMAT` is written between `MAX BODY SIZE` and the
arms, and is required exactly when an arm has a condition. A polling ingestor writes no
`MAX RESPONSE SIZE`: its `MAX BODY SIZE` bounds every body it reads.

With such an arm, the poll reads the whole body before any arm decides and before any of it is
decoded, and an answer the arms call `OK` is then decoded from the body already read. So a codec that
otherwise reads an answer value by value reads it whole here: `MAX BODY SIZE` bounds the whole answer,
the client needs no `idle_timeout_ms`, and a route can read `payload.bytes`.

| The answer carries | What the poll does |
| --- | --- |
| A body larger than `MAX BODY SIZE` | Raises a `limit` error on the ingestor's own arms, without a payload, whichever arm would have accepted the answer. |
| A body that is not one value of `RESPONSE FORMAT`, when an arm tests it | Raises a `codec` error on the ingestor's own arms, with the body as `error.payload`. |
| No body at all | Gives the programs `null`, or with `RAW` an empty string. |
| A body that breaks off, or outlasts `timeout_ms` or `idle_timeout_ms` | Fails the poll as a transient failure. |

Both errors have the operation `poll`, the status as `error.external_code` and a message such as
`refused poll: the HTTP ingestor cannot read the answer its arms judge: HTTP ingestor response exceeds
MAX BODY SIZE 1MiB`. The next poll runs at the next due instant. A code an arm takes from the body for
`RETRY` or `MISCONFIGURED` is shown with the status, such as `HTTP ingestor returned status 200 OK and
code 'maintenance'`.

#### HTTP Polling Cadence

The first poll is sent as soon as the ingestor starts, where a Prometheus query first becomes due
after one interval. Later polls stay on that anchored schedule of the domain clock, so a paced
domain polls at the instants its own clock reaches. A poll slower than `EVERY` coalesces the
occurrences it missed into one poll at the newest due instant.

#### When An HTTP Poll Fails

A poll that cannot deliver its response fails as a whole. `DESCRIBE INGESTOR` shows the failure as
the ingestor's transient error, in the form `transient error: failed to read from HTTP ingestor:
<failure>`, or, for an answer the arms call `MISCONFIGURED`, on its `misconfigured:` line, and every
attached session receives it as a server error. The next poll that succeeds, one answered with
`204` included, clears it. A failed poll is not sent again: the next poll runs at
the next due instant, so the failed instant delivers nothing.

An answer the arms call `RETRY` with one valid `Retry-After` in whole seconds or as an HTTP date,
such as a `429 Too Many Requests` or a `503 Service Unavailable` asking the ingestor to slow down,
defers the next poll to the instant it names, by at most one `EVERY` interval. A poll whose instant
passed before its due instant runs as usual. One whose instant falls before the due instant after
it runs at that instant, and its `metadata.polled_at` stays the instant it was due. One whose
instant falls at or after the due instant after it is dropped, and the poll due then runs. With
`EVERY 10s`, a poll at 12:00:00 answered `429` with `Retry-After: 15` moves the 12:00:10 poll to
12:00:15, and 12:00:20 polls as usual; with `Retry-After: 3600`, 12:00:10 is dropped and 12:00:20
polls. `DESCRIBE INGESTOR` shows the wait on its `server back-off:` line, such as
`server back-off: Retry-After 1h`, beside the failure whose answer stated it: the two clear
together, and a later failure replaces both. An answer the arms call `MISCONFIGURED`, and a
`Retry-After` read the one way [the connector contract](connector-contract.md#back-off-hints) states
that reads as none, defers nothing.

| What the poll met | `<failure>` |
| --- | --- |
| A status the arms call `RETRY` or `MISCONFIGURED`, a redirect the client does not follow included | `HTTP ingestor returned status 503 Service Unavailable` |
| A response above `MAX BODY SIZE`, with a codec that reads the body whole and no arm that [tests it](#http-poll-response-bodies) | `HTTP ingestor response exceeds MAX BODY SIZE 1MiB` |
| A request that could not be sent: a name that did not resolve, a connection or TLS session that failed, or a response head that did not arrive within `timeout_ms` | `failed to send HTTP ingestor request: error sending request`, then the transport's causes, such as `client error (Connect): dns error: error resolving DNS: resolving 'api.example.com' failed: the name does not exist`, `client error (Connect): tcp connect error: Connection refused (os error 111)` or `operation timed out` |
| With a codec that reads the body value by value, a final response head that did not arrive within `timeout_ms` | `failed to send HTTP ingestor request`, then `receiving the final response head did not finish within timeout_ms 5s` |
| A response body that ended early, or, read whole, outlasted `timeout_ms` | `failed to read HTTP ingestor response body`, then the transport's causes, such as `error decoding response body: request or response body error: operation timed out` |
| A response body that sent nothing for the client's `idle_timeout_ms` while Nervix waited for it | `failed to read HTTP ingestor response body`, then `waiting for the next bytes of the response body did not finish within idle_timeout_ms 1s` |

An answer read value by value that fails this way keeps what was decoded before the failure: those
messages were already sent on.

A lookup failure names the endpoint's host, as the node's resolver reports it; see
[Lookup Outcomes](name-resolution.md#lookup-outcomes). No failure names the request's URL, its path
or query, a header value or a client secret.

#### HTTP Polling Response Bound

`MAX BODY SIZE <bytes>`, written between `HEADERS` and `EVERY`, bounds what a poll reads of one
response body; a statement that leaves it out sets `16MiB`. The size is a whole number greater
than zero followed by `B`, `KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`, `TB` or `TiB`, and `SHOW CREATE`
renders it in the unit it was written in. The bound counts the body Nervix reads, after the
decompression above, so it limits the payload rather than the size of its transfer. What it bounds
depends on the codec and the arms:

- A codec that reads the body whole, or an arm that [tests it](#http-poll-response-bodies), bounds the
  whole response. A response whose `content-length` announces more than the bound fails before its
  body is read, and one whose body exceeds the bound fails when it does.
- A codec that reads the body value by value, with no arm that tests it, bounds each value: the bytes
  of one JSON value or CBOR data item, without the space between values. An answer may be far longer
  than the bound, or never end. A value larger than the bound ends the answer there as a decode
  rejection, such as
  `codec 'tenant_event_codec' read a value larger than MAX BODY SIZE 64KiB (input value 2)`, which
  the ingestor's own error arms handle, as they do any
  [payload its codec refuses](#when-the-codec-refuses-a-payload). Nervix holds no more of the
  answer than one value and the bytes that arrived with its last part.

`DESCRIBE INGESTOR` prints the bound in effect, whether the statement wrote it or not, among its
options, such as `options: METHOD 'GET' MAX BODY SIZE 16MiB ON RESPONSE 2xx OK ON RESPONSE ANY RETRY
EVERY 1s`, and says what it bounds on its `body:` line: `body: read whole, MAX BODY SIZE 16MiB for
the whole response` or `body: read value by value, MAX BODY SIZE 16MiB for each value`. `DROP MAX
BODY SIZE` restores that bound, and so does a `SET FROM` whose new body leaves `MAX BODY SIZE` out,
because it replaces the whole body.

#### HTTP Polling Intake And Quiesce

A poll delivers at most one payload, which enters the graph as an intake batch of its own. The next
poll waits until that payload has entered the graph or, while a `BUFFER` quiesce holds the ingestor,
has been handed to its buffer. If every data-path permit is held, the payload waits for a permit
before its `ON INGESTION` transformation can run. See
[When Every Data-Path Permit Is Held](#when-every-data-path-permit-is-held).

An answer read value by value enters the graph as it is decoded: its messages join ingest groups of
the normal size, and the group that holds them is sent on whenever its route's `FLUSH` is due while
Nervix waits for the answer's next bytes, so a quiet answer does not hold back what already
arrived. Nervix reads the body only as fast as the graph takes its messages, and the time it spends
not reading does not count toward `idle_timeout_ms`. The next poll waits until the answer has
ended.

`SUSPEND` skips polls and leaves a gap. `BUFFER` keeps polling on the declared cadence and delivers
retained payloads in order after resume. It retains each payload whole: `MAX SIZE` counts the bytes
of the response bodies it holds, and `ON OVERFLOW` drops whole payloads. An answer read value by
value that is polled while `BUFFER` holds the ingestor is read whole into the buffer, at most
`MAX SIZE` bytes and under the same `timeout_ms` and `idle_timeout_ms`; an answer larger than that
could never be retained, so it is dropped and counted in `nervix_ingestor_quiesce_dropped_total`
once that many bytes arrived, and the rest of it is not read. A retained answer is decoded value by
value after resume, and `MAX BODY SIZE` bounds each of its values. Memory-pressure quiesce skips
polls under either mode; see [Quiesce Modes](#quiesce-modes).

A quiesce change or a stop that meets a poll before its response arrived, or while a codec that
reads the body whole is reading it, abandons that poll and keeps nothing of its response. A hold
that begins or ends then leaves a gap of one occurrence, under `BUFFER` too. An answer read value by
value whose final response head arrived is work in motion instead: a quiesce, an alteration or a
stop that meets it waits for it to end, and its messages flow into the graph meanwhile. Only the
ingestor's own end, such as its node shutting down, cuts it short; the messages decoded and not
sent on yet are then dropped, and the next poll asks again. An answer that arrives as a `BUFFER`
pause ends is not read until everything the pause kept was delivered. If another such pause begins
meanwhile, the answer is read whole into the buffer, like one polled while the pause holds the
ingestor.

#### `HTTP CLIENT`

The optional `MAX REQUESTS` clause sets how many emitted requests can run through the named client
at once on each node. Polling ingestors keep their own cadence. See
[Limiting active requests](database-client-pools.md#limiting-active-requests).

Every key of an `HTTP CLIENT`'s `CONFIG` is Nervix's own. One client serves `HTTP REQUEST`
ingestors and `HTTP REQUEST` emitters, and each key means the same for both:

| Key | Required | Value |
| --- | --- | --- |
| `endpoint` | Yes | An `http` or `https` URL with a host. A poll is sent to it as written, its path and query included. An [HTTP emitter](emitters.md#http-request-configuration) requires an origin, a scheme, host and optional port with no user information, path beyond `/`, query or fragment, beneath which the emitter's `PATH` names the target of every request. |
| `timeout_ms` | Yes | A positive whole number of milliseconds that bounds one request and the redirects it follows, as [Client Deadlines](#client-deadlines) defines. For a poll that reads the body whole it covers name resolution, connection setup, TLS, the request and the whole response body; for one that reads it value by value, and for an emitted request, everything up to the complete final response headers. An emitted request whose answer's body the arms [test](emitters.md#http-response-bodies) ends with that body. |
| `idle_timeout_ms` | For value by value | A positive whole number of milliseconds that bounds each silence of a response body Nervix reads: how long it may send nothing while Nervix waits for its next bytes, as [Client Deadlines](#client-deadlines) defines. Time Nervix spends not reading, while its graph takes the answer's messages, does not count. An `HTTP REQUEST` ingestor that reads its answers value by value requires it, and `CREATE` and `ALTER` refuse one whose client leaves it out, naming the client and the codec, as in `client 'feed' does not set idle_timeout_ms`. Every other ingestor and emitter that reads a body is also bounded by `timeout_ms`, so for them it only ends a silent body sooner. |
| `follow_redirects` | No | `true` follows a redirect to the client's own origin; `false`, or leaving the key out, makes a redirect the response. See [HTTP client transport](emitters.md#http-client-transport). |
| `proxy` | No | An `http` or `https` URL with a host, naming the proxy that every request of the client goes through. User information in it is sent to the proxy alone, as `Basic` proxy credentials. |
| `http2_stream_window_bytes` | No, `2097152` | The HTTP/2 receive window of each response: how many bytes of one response the server may send before Nervix reads them. A whole number from 1 to 2147483647. HTTP/1.1 connections do not read it. |
| `http2_connection_window_bytes` | No, `5242880` | The HTTP/2 receive window of each connection, shared by every response on it, with the same range. `PROMETHEUS`, `SENTRY` and `OTEL` clients declare both window keys with the same meaning and defaults. |
| `tls_ca_file` | No | PEM certificate authorities that HTTPS trusts in addition to the Mozilla roots Nervix ships and the host's native roots, for polling and emitting alike. |
| `tls_cert_file`, `tls_key_file` | Together | The PEM certificate chain and private key the client presents to authenticate over HTTPS. |
| `secret.<name>` | No | A confidential string the operator names after the `secret.` prefix. A header of an `HTTP REQUEST` ingestor or emitter sends it through `CLIENT SECRET 'secret.<name>'`. |

`CREATE HTTP CLIENT` refuses a configuration that cannot configure the client, and names the key: a
key the client does not declare, a key written twice or not in lowercase, a missing `endpoint` or
`timeout_ms`, a URL of another scheme or without a host, a `follow_redirects` that is not a boolean,
a `timeout_ms` or `idle_timeout_ms` that is not a positive whole number of milliseconds, or one of
`tls_cert_file` and `tls_key_file` without the other. A client change that would leave an
`HTTP REQUEST` ingestor reading value by value without `idle_timeout_ms` is refused too. For example,
`client 'orders_api' configuration is invalid in domain 'shop': missing required client config key 'timeout_ms'`.
A value can name a file of the client's `MOUNT`, as in `tls_ca_file = '{{ api_tls }}/ca.pem'`.
The rendered configuration must satisfy these rules before commitment, and a poll checks it again
when its ingestor opens.

`SHOW CREATE CLIENT` and `DESCRIBE CLIENT` print every key but mask as `********` each
`secret.<name>` key and an `endpoint` or `proxy` that carries user information or a query string.
Complete serialization keeps every value, so a backup archive holds them; see
[Backup And Restore](backup-and-restore.md).

#### HTTP Polling Transport

A poll travels through the HTTP client Nervix shares with Prometheus, Sentry and OTEL over HTTP, and
speaks the [transport contract](emitters.md#http-client-transport) one `HTTP CLIENT` declares for
polling and emitting alike:

- The host of `endpoint` is resolved through the node's DNS resolver. It stays the HTTP authority
  and the name HTTPS verifies, as [Connection Identity](name-resolution.md#connection-identity)
  describes.
- A poll speaks HTTP/2 when the endpoint's TLS negotiates it, and HTTP/1.1 otherwise.
- A poll follows a redirect only when its client sets `follow_redirects = true`, only to the
  client's own origin and at most 10 times, sending the same method and fields again. It sends
  through the declared `proxy` alone, and no proxy environment variable has any effect.
- Basic credentials in the user information of `endpoint`, as in
  `https://reader:secret@api.example.com/orders/latest`, are sent in the `authorization` field of
  every poll and leave the URL the request names.

### Kafka

Kafka topic ingestors can parametrize rows by [inherited parametrizers](partitioned-branches.md#inherited-partitions). With
`OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION`, each reader takes its group's external
partitions and is placed with the matching parametrizer partition. Consumer-group readers using a
fixed instance count still inherit the native partition and route records to its owner.

<!-- connector-matrix:ingest-kafka-topic:start -->
```plexus,ignore
CREATE KAFKA TOPIC INGESTOR <name>
  FROM <client> TOPIC 'orders'
  (OFFSET BY DOMAIN | OFFSET BY CONSUMER GROUP 'readers' START AT EARLIEST | OFFSET BY CONSUMER GROUP 'readers' START AT LATEST)
  [INSTANCES 2 | INSTANCES PER TRANSPORT PARTITION]
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | KAFKA client |
| Locator and validation rule | TOPIC 'orders' (kafka_topic) |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `OFFSET BY DOMAIN` (keyword choice); `OFFSET BY CONSUMER GROUP 'readers' START AT EARLIEST` (string literal checked by kafka_consumer_group); `OFFSET BY CONSUMER GROUP 'readers' START AT LATEST` (string literal checked by kafka_consumer_group); required<br>`INSTANCES 2` (positive count); `INSTANCES PER TRANSPORT PARTITION` (keyword choice); optional; default 1 |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included. Nervix reads values as UTF-8, replacing each invalid sequence with U+FFFD. A null value reads as an empty string. Both keep the header in its original position. |
| Connector events | None declared. |
| Instancing | per_transport_partition (PER TRANSPORT PARTITION requires OFFSET BY DOMAIN) |
| External partitions | Enumerable; native coordinate from metadata.partition |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |
| RATE LIMIT | Accepts `PAUSE` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: each assigned returned partition has been paused and sought back to its earliest returned record, consumer-group return floors hold that position across reassignments until a commit passes it, and no offset at or past the stop is stored or committed. |
| Metadata | metadata.topic: STRING OPTIONAL<br>metadata.partition: I32 OPTIONAL<br>metadata.offset: I64 OPTIONAL<br>metadata.key: BYTES OPTIONAL<br>metadata.timestamp: DATETIME OPTIONAL<br>metadata.timestamp_type: STRING OPTIONAL<br>metadata.tombstone: BOOL OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |
| Node resolver | not used |
| Position class | replayable |
| Acknowledgement confirmation | answered |
| External outcomes | `SASL_AUTHENTICATION_FAILED`: misconfigured<br>`_AUTHENTICATION`: misconfigured<br>`UNSUPPORTED_SASL_MECHANISM`: misconfigured<br>`ILLEGAL_SASL_STATE`: misconfigured<br>`TOPIC_AUTHORIZATION_FAILED`: misconfigured<br>`GROUP_AUTHORIZATION_FAILED`: misconfigured<br>`CLUSTER_AUTHORIZATION_FAILED`: misconfigured<br>`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`: misconfigured<br>`DELEGATION_TOKEN_AUTHORIZATION_FAILED`: misconfigured<br>`UNKNOWN_TOPIC_OR_PART`: misconfigured<br>`UNKNOWN_TOPIC_ID`: misconfigured<br>`_UNKNOWN_TOPIC`: misconfigured<br>`_UNKNOWN_PARTITION`: misconfigured |
| Buffers | `unadmitted_position` (holds no data in memory, owned by connector instance): an inherited consumer group's unadmitted native partition position: at most 1 position per inherited group reader; when full, holds back what fills it<br>`read_failure` (holds no data in memory, owned by connector instance): a read failure report after a gathered prefix: at most 1 report per ingestor instance; when full, holds back what fills it<br>`prefetch_queue` (not measured, owned by consumer): messages librdkafka prefetches for one consumer across its partitions: queued.max.messages.kbytes (default 65536 kilobytes of 1000 bytes) and queued.min.messages per partition (default 100000); a fetch sent below the bound can overshoot it by one fetch response per broker, each at most fetch.max.bytes, which librdkafka derives as the queue bound capped at 52428800 and raised to message.max.bytes unless set: set by queued.max.messages.kbytes, 65536 kilobytes when omitted; when full, holds back what fills it<br>`rebalance` (holds no data in memory, owned by consumer): a consumer-group rebalance taken from the driver before its native reply: at most 1 partition list per Kafka consumer; when full, holds back what fills it<br>`control_jobs` (holds no data in memory, owned by connector instance): admitted synchronous control jobs waiting for or holding a connector worker: at most 2 jobs per Kafka client; when full, holds back what fills it |
| Network waits | connector admission and local TLS file reads during client creation: unbounded<br>librdkafka threads initializing during client creation: driver default, 60 s for the driver's threads to start<br>name resolution: unbounded<br>connection setup: TCP, TLS and SASL: driver default, socket.connection.setup.timeout.ms, 30 s<br>a fetch: driver default, socket.timeout.ms, 60 s<br>a consumer-group offset commit: fixed 30s<br>the driver giving up a commit whose deadline passed, or the last commit of a consumer it closes in MODE NO ACK: driver default, session.timeout.ms, 45 s, while it finds no coordinator, and socket.timeout.ms, 60 s, for each of at most 3 attempts to send the commit and have it answered<br>metadata, partition inspection, offset lookups, watermarks and seeks including executor admission: driver default, socket.timeout.ms, 60 s per control job<br>subscribe, assign, pause, resume fetches and unsubscribe: unbounded<br>taking up or giving up a consumer-group assignment, including connector admission: unbounded<br>destroying a consumer that joined its group, for its LeaveGroup answer: driver default, 5 s per LeaveGroup request |
| Driver limits | Kafka clients accept one name per property and refuse Nervix-owned keys. The ingestor supplies group.id, auto.offset.reset and enable.auto.commit, and disables enable.partition.eof. The client may set allow.auto.create.topics; otherwise librdkafka's consumer default is false.<br>librdkafka uses reconnect.backoff.ms (100 ms) and reconnect.backoff.max.ms (10 s) to schedule its own broker reconnects. The host's retry policy paces its next call.<br>An inherited consumer-group reader disables automatic offset storage and stores only positions in its committed external partition set. It pauses and rewinds an unadmitted partition through connector control execution, retaining its position until that work finishes. The broker confirms that exact unread starting offset before the reader can retire, so even a subsequent START AT LATEST join cannot skip it; replacing the reader after a topology commit admits the partition.<br>Connector control execution uses the node's connector semaphore. librdkafka sends a commit again by itself once the group has a reachable coordinator, and a commit still unanswered after its caller's 30 s deadline retains its worker and the ingestor's one in-flight commit until librdkafka ends it. Native subscribe, assign, pause, resume and unsubscribe from explicit control calls have no cancellable deadline; their caller waits socket.timeout.ms at most. A group rebalance yields its poll until the connector worker finishes the native assignment or revocation, with no separate timer and no new fetch in between.<br>While the host holds the loop, during a read allowance hold or while a payload waits for a data-path permit, a consumer-group ingestor services its group from half of max.poll.interval.ms after it last took a record, the cadence on which the driver's stream wakes a waiting reader. One job of the same control turn pauses fetching, and the ingestor then polls the stream as a read does. Each rebalance takes one more job, which also pauses what the group assigned. The driver can discard its own prefetched copies; the next admitted read resumes from its unread position. No record buffer is added.<br>A consumer whose last handle is gone is destroyed by one connector control job, which waits for a place rather than being refused; no Nervix key changes librdkafka's 5 s LeaveGroup timeout.<br>A fetch response is at most receive.message.max.bytes, which librdkafka derives as fetch.max.bytes + 512 and at least 100000000 unless set; a larger response fails the broker connection, which librdkafka reconnects. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [KAFKA TOPIC capability and mirror reference](connector-capabilities.md#kafka-topic-ingest).
<!-- connector-matrix:ingest-kafka-topic:end -->

`TOPIC` takes a string literal that Kafka accepts as a topic name: 1 to 249 ASCII letters, digits,
`.`, `_` and `-`, other than `.` and `..`. Nervix preserves its case in both directions, so
`TOPIC 'Orders.EU'` reads exactly that topic. `OFFSET BY CONSUMER GROUP` takes the group's name as
a string literal of 1 to 255 bytes without control characters, passed to Kafka as written, and
requires `START AT EARLIEST` or `START AT LATEST`. The ingestor names `ON QUIESCE SUSPEND`, the
only quiesce mode it declares: the topic keeps its records after they are read, so a suspended
ingestor resumes from its position, within the topic's retention.

Kafka keeps headers in the order the producer wrote them, including repeated names. Header names
match exactly, including letter case. [`read_header`](filter-map-functions.md#header-functions)
returns the first value for a name, and `read_headers` returns all values for that name in order.

A Kafka header name is read whole. Kafka allows a zero byte in a name, so `tenant` and a name
made of `tenant`, a zero byte and `id` are two names, and
`read_header(bytes_to_utf8(hex_decode('74656e616e74006964')))` reads only the second. Kafka does
not check that a header name is UTF-8 text. A header whose name is not is skipped, since no
`STRING` can name it, and the record and its other headers are read as usual.

For a header whose name is readable, Nervix reads the value as UTF-8 and replaces each invalid
sequence with the replacement character `�` (U+FFFD). A null value and an empty byte value both
read as an empty string. These entries keep their positions among repeated names. If the first
`route` header has an unreadable value and the second says `orders`, `read_header('route')`
returns the first value with replacements and `read_headers('route')` returns both.

If a Kafka fetch fails while the ingestor is collecting a batch, Nervix first hands over the
records it already read. The next read reports the Kafka error. `DESCRIBE INGESTOR` shows the reason
and the ingestor's retry status.

The record's metadata also exposes its key as `metadata.key` (`BYTES`), its broker timestamp as
`metadata.timestamp` (`DATETIME`), its timestamp kind as `metadata.timestamp_type` (`STRING`), and
whether its value is null as `metadata.tombstone` (`BOOL`). A missing key is null; an empty key is
an empty byte sequence. `hex_encode(metadata.key)` or `bytes_to_utf8(metadata.key)` explicitly
converts a key for a string field. Kafka timestamps count Unix milliseconds; Nervix preserves
that instant exactly. The timestamp kind is `create_time` or `log_append_time`; a record without
a timestamp has null timestamp and timestamp kind. `TIMESTAMP AT metadata.timestamp` uses that
instant as the record's event time, while `TIMESTAMP NOW` uses the domain's execution time. An
unavailable timestamp cannot satisfy `TIMESTAMP AT metadata.timestamp`; it never falls back to
`NOW`. A present timestamp whose milliseconds name an instant before 1677-09-21 or after
2262-04-11, which no `DATETIME` holds, such as microseconds a producer wrote where Kafka specifies
milliseconds, keeps its record. Wherever a route or `TIMESTAMP AT` reads `metadata.timestamp`, the
record is refused with a `validation` message error of operation `admit` that names the field and
those milliseconds. Under an acknowledged mode, handle it with an `ON VALIDATION ERROR` arm of each
such route, such as one that sends it to a relay: a record no arm handles is negatively
acknowledged, so the ingestor reads it again before any later record. `metadata.timestamp_type`
still reads its kind, and an ingestor that reads neither field ingests the record like any other. A
topic whose `message.timestamp.after.max.ms` is shorter than such a timestamp's distance from the
broker's clock refuses the record when it is produced, so it never reaches an ingestor; the
setting's default in Kafka 3.9 is 9223372036854775807, which accepts it.

A null Kafka value is a tombstone and reaches the codec as an empty payload with
`metadata.tombstone = true`. An empty non-null value has `metadata.tombstone = false`. The codec
still determines how many rows the payload produces: an empty JSON payload produces none, while
an empty TOML document can produce a row through its JAQ transformation. Metadata is available
to each resulting row's route. Kafka declares only `SUSPEND` on quiesce, so it never copies these
rows into a host quiesce buffer.

Offset modes:

- `CONSUMER GROUP '<group>' START AT EARLIEST|LATEST`: Kafka manages offsets, and the statement says where the group starts a partition it holds no offset for
- `DOMAIN`: Nervix stores the next offset in replicated runtime state and commits partition-to-instance assignment in the Raft-backed domain schedule

`START AT` applies only to a partition the group has no usable committed offset for: a new group,
a partition added to the topic, or an offset the topic's retention has passed. `EARLIEST` starts it
at the earliest retained record, and `LATEST` at the partition's end, so a new group declared
`LATEST` skips what the topic retains and reads what is produced after it takes the partition up.
A partition the group holds an offset for resumes there whichever position the statement declares.
`ALTER KAFKA TOPIC INGESTOR <name> SET START AT EARLIEST|LATEST` changes the position for the next
such partition without moving any committed offset, and `SHOW CREATE` and `DESCRIBE INGESTOR`
print the declared position, not a report of the group's current one. Writing `START AT` with
`OFFSET BY DOMAIN` is refused at CREATE and `SET START AT` on such an ingestor is refused at ALTER,
leaving its definition unchanged: the domain's start point places it.

`CREATE KAFKA CLIENT` requires `bootstrap.servers`, the brokers that each consumer and producer of
the client contacts first, and refuses a client without it, which could reach no broker. It also
refuses each of these Nervix-owned keys, even when its value agrees with the value Nervix sets:

| Reserved client key | What owns its value |
| --- | --- |
| `group.id` | The ingestor's `OFFSET BY` mode supplies the consumer group identity; partition inspectors use their own internal identity. |
| `auto.offset.reset` | The consumer group's `START AT` supplies the start position; domain-offset consumers use `earliest`. The refusal names `START AT`, the statement clause that sets it. |
| `enable.auto.commit` | Only `OFFSET BY CONSUMER GROUP` with `MODE NO ACK` enables automatic commits. An `ACK` mode commits after downstream acknowledgement. |
| `enable.partition.eof` | Every consumer disables partition EOF events. |
| `delivery.report.only.error` | Every producer requests success and failure reports so it can release each retained record, in both publishing modes. |

Other property names and values pass through after validation. The declared key types are checked
first; librdkafka then checks native property names and values offline before commitment, without
opening a consumer, producer or broker connection. An unknown property or invalid value refuses
`CREATE KAFKA CLIENT` and names its key. A Kafka ingestor accepts `'fetch.wait.max.ms' = '100'`
in its client's `INGESTOR` block. The client refuses `'message.max.bytes' = 'big'` in `CONFIG`.
The [Kafka client reference](connector-capabilities.md#kafka-client) lists the declared types, reserved
keys, accepted driver names and defaults. A successful offline check does not establish that a
broker is reachable, credentials work or the named topic exists.

Put Kafka's consumer settings in `INGESTOR` and producer settings in `EMITTER`. Keep
`receive.message.max.bytes` in shared `CONFIG` because it limits replies to both. A native
property in a use-specific block goes to that use's driver.

The bounds of what librdkafka holds in memory are declared keys an operator sets. A consumer
prefetches at most `queued.max.messages.kbytes` (default `65536`, in units of 1,000 bytes) across
its partitions and `queued.min.messages` (default `100000`) for each partition, fetching
`max.partition.fetch.bytes` (default `1048576`) per partition at a time. A producer queues at most
`queue.buffering.max.kbytes` (default `1048576` KiB). Nervix writes each of these with its
librdkafka 2.12.1 default when the client leaves it out, so a driver upgrade cannot move it.
`fetch.max.bytes` and `receive.message.max.bytes` stay librdkafka's derivation from the queue bound
unless the client writes them. One fetch response per broker can arrive after the consumer's
queue reached its bound, so a consumer can hold up to its queue bound plus one `fetch.max.bytes`
for each broker it reads from, and a node holds that for every Kafka consumer it runs: one for each
ingestor instance on each branch placed on it.

An accepted native property without an explicit key declaration remains confidential: for example,
`'statistics.interval.ms' = '100'` is accepted, but public inspection shows its value as `********`.
Invalid configuration reports name the client and key without quoting its value. The typed
librdkafka cause remains internal, because a driver's description can include configuration values;
see [Errors And Diagnostics](errors-and-diagnostics.md).

librdkafka reads some properties under two names and applies whichever it is handed last, and a
client's entries reach it in no fixed order. A Kafka client therefore accepts each such property
under one name, the one the Apache Kafka Java client uses, and refuses the other even when it is
written alone, naming both: write `bootstrap.servers`, not `metadata.broker.list`, and
`delivery.timeout.ms`, not `message.timeout.ms`. The
[Kafka client reference](./connector-capabilities.md#kafka-client) lists every refused name with
the name to write. librdkafka also reads a default-topic property written under a `topic.`
prefix, so the client refuses a key written that way, except librdkafka's own global properties
whose names begin with `topic.`, such as `topic.metadata.refresh.interval.ms`. Write a
default-topic property under its own name. The topic-level `auto.commit.interval.ms`,
`auto.commit.enable` and `offset.store.method` serve only librdkafka's legacy consumer, which
Nervix does not run, and the default topic takes `compression.type` from the client's global
setting. Each property a client sets therefore has one name and one value on every node.

The statement's offset mode supplies the consumer's `group.id`. Only `OFFSET BY CONSUMER GROUP`
with `MODE NO ACK` enables `enable.auto.commit`. Every consumer disables `enable.partition.eof`.
`allow.auto.create.topics` follows the client's setting, or librdkafka's consumer default of
`false` when omitted. `START AT` sets `auto.offset.reset` under
`OFFSET BY CONSUMER GROUP`, and every `OFFSET BY DOMAIN` consumer sets it to `earliest`, so a
position the topic's retention passed while the consumer read resumes at the next retained record.
These overrides also take precedence over the configurable driver defaults in the table above.

A Kafka ingestor makes no explicit topic-creation request. By default, librdkafka's consumers do
not ask the broker to create a missing topic. A client may set `allow.auto.create.topics=true` so
the broker can create one if its policy permits it. Otherwise, provision the topic before the
ingestor starts. Until it exists, `DESCRIBE INGESTOR` reports
`misconfigured: KAFKA topic '<topic>' does not exist`, and the ingestor starts reading once the
topic becomes available. A refused login, denied access to the topic or
consumer group, or an unknown partition also appears under `misconfigured`. Use
[`ALTER KAFKA CLIENT`](plexus-overview.md#altering-client-settings) to correct the client's credentials.
A client that signs in with an OIDC token (`sasl.mechanism = 'OAUTHBEARER'` with
`sasl.oauthbearer.method = 'oidc'`) treats a token request that its token endpoint refuses, or that
fails before an answer, as a refused login, even when the refusal gives no reason. librdkafka asks
for a token again ten seconds later, so the client also signs in by itself once the endpoint admits
it.
The [Kafka ingestor capability reference](connector-capabilities.md#kafka-topic-ingest) lists the
exact driver codes for these setup problems.

Other Kafka driver failures, such as an interrupted connection, are transient. librdkafka uses
`reconnect.backoff.ms` and `reconnect.backoff.max.ms` to schedule its own attempts to reconnect to
the broker. Nervix's retry policy paces its next call after a read failure.

Only `OFFSET BY CONSUMER GROUP '<group>'` joins a broker-managed group and commits offsets to it.
That group belongs to the operator: dropping the ingestor leaves its committed offsets on Kafka
for later consumers. `OFFSET BY DOMAIN` uses direct partition assignments, and the partition
inspectors only fetch metadata. Their internal `nervix_domain_...` and watch group identifiers
never become groups on the broker, so running or dropping those consumers creates or deletes no
broker group.

In an ACK mode, Nervix commits a Kafka position only after its downstream acknowledgement
completes. If downstream work rejects a record, the ingestor seeks back to it. If Kafka cannot
seek back on a partition the ingestor still holds, the ingestor stops polling, refreshes its
assignment, and retries that seek. It cannot commit a later offset while the rejected position
remains unresolved. Under `OFFSET BY CONSUMER GROUP` the group can take the partition away before
the rejected record is read again: a rebalance can move it to another member while its batch is
in flight, refreshing the assignment leaves and rejoins the group, and a broker outage that
outlasts the group session revokes it. Whenever the group assigns the partition to the ingestor
again, the ingestor starts it at its earliest rejected record, until a commit passes that record,
rather than at the group's committed offset or, for a group that committed nothing, where
`START AT` would start it. Another member that takes the partition resumes it from the
committed offset, which never passes a rejected record; where the group has committed nothing for
the partition, that member's `START AT` decides, and `LATEST` skips the rejected
records. Replays after a crash or assignment change may repeat records whose output was already
written.

Under `OFFSET BY CONSUMER GROUP` in an ACK mode, the ingestor commits each acknowledged batch's
positions and reports progress for the batch only once the group's coordinator answered the commit.
That costs one commit round trip per batch, which `ACK PARALLEL` spreads over every message of a
batch. When a commit fails, `DESCRIBE INGESTOR` shows the outcome. A setup refusal, such as denied
access to the consumer group, appears as `misconfigured`. A commit the broker has not answered
within thirty seconds appears as a transient error. After a failed commit the ingestor reads the
batch again, so its output can repeat. The status clears once a later commit is answered. A broker
restart does not by itself fail a commit that was on its way: the ingestor's client finds the
group's coordinator again and sends the commit once more. Only an outage that leaves it no time for
that within the thirty seconds does. A graceful stop's save and an ownership move wait for the
answer to every commit of the work they drain, the move within its entity gate deadline.

Under `OFFSET BY CONSUMER GROUP`, a consumer that stops heartbeating without leaving its group,
because its node was killed, paused or cut off from the broker, keeps its partitions until the group
coordinator expires its session, `session.timeout.ms` after its last heartbeat. librdkafka's default
is 45 seconds; the client's pass-through configuration can change it. When the ingestor moves to
another node, the new owner's consumer joins the group as soon as it starts, but receives those
partitions, and records flow again, only after that expiry. A graceful stop or an ownership move
leaves the group first, so its partitions move without that wait. `OFFSET BY DOMAIN` assigns
partitions through the domain schedule and waits for no group session.

Stopping or dropping a Kafka ingestor returns without waiting for its consumers to be destroyed. The
node destroys each one in a blocking call behind its connector semaphore, where a consumer that
joined its group waits up to five seconds for the coordinator to answer its LeaveGroup request,
under `OFFSET BY CONSUMER GROUP` in `MODE NO ACK` after it committed what it has read once more; see
[Kafka client retirement](./connector-contract.md#kafka-client-retirement).

Under `OFFSET BY CONSUMER GROUP`, `MODE NO ACK` is the consumer's auto-commit: the consumer
commits the positions it has read on its own schedule, `auto.commit.interval.ms`, without waiting
for downstream acknowledgement, so a failure can lose records whose positions were committed before
their downstream work completed. Suspending or stopping the ingestor commits the positions it has
read since the last of those commits, and waits for the broker's answer before the consumer leaves
its group.

A Kafka ingestor that fails to resume, to read or to commit tries again on its
[retry cadence](#retry-cadence), which in `MODE NO ACK` is the node's reconnect policy. Meanwhile
librdkafka reconnects to a broker it lost by itself, first after `reconnect.backoff.ms` (100 ms) and
then at most `reconnect.backoff.max.ms` (10 s) apart, which the client's `CONFIG` can set; the
cadence paces when the ingestor calls it again.

`OFFSET BY DOMAIN` is at-least-once. A commit records the partition's next offset in memory, and
Nervix saves the offsets [like every other state](shutdown.md#when-state-is-saved). When the
ingestor has state replicas, a commit completes only after every replica has acknowledged it. Crash
recovery may therefore restart from a slightly stale persisted offset snapshot. The leader watches
Kafka partition topology and commits any rebalance through the strongly consistent domain schedule,
which is persisted through the control-plane Raft/Fjall path. Executing ingestors consume only the
committed partition assignment.

A commit or start-point reset waits for its replica acknowledgements for as long as they take, and
the ingestor reads on once they are there. A slow replica costs time, never a failed commit. When
the ingestor's node and a replica lose each other before the replica could acknowledge a position,
it acknowledges once they can reach each other again. When the cluster took the ingestor from its
node meanwhile, that node reports the commit as failed once it is back and stops its copy of the
ingestor, and the node that runs the ingestor next reads the record again if its positions do not
cover it. Large native checkpoints use bounded disk staging and transfer chunks, so only the
chunks in flight need Transfer memory.

Offset recovery details:

- `START AT <timestamp>` and `START AT NOW` apply once per domain start generation across all instances. The first initialization persists the resolved partition positions and the applied generation together before reading. Quiescence, reconnects, rebalances, ownership changes and restarts in that generation resume acknowledged positions; they do not apply the timestamp again. A new partition without a recorded position starts at that generation's original timestamp. A later explicit `START AT` begins a new generation and replaces the positions again.
- A delayed instance receives the same explicit-start cut after reconnect, placement or a plain `START`; pending positions retain the explicit generation even when the domain's current generation advances. Its own positions become durable before its adoption is confirmed.
- persisted per-partition offsets are clamped to the partition's currently available Kafka watermark range on reassignment
- in a generation begun with plain `START`, a partition without a stored domain offset starts in a paced domain at its first record at or after the domain's current logical time, or at its end as it stood before that lookup when it has no such record yet; in an unpaced domain it starts at its earliest retained record, so a plain `START` reads what the topic retains and `START AT NOW` is how an unpaced domain skips it
- the instance that takes such a partition up records its start as the partition's domain offset before it reads, so a reconnect resumes the partition there instead of placing it again past records the instance has not acknowledged

Quiescing leaves a consumer group, or unassigns domain-owned partitions. Domain-owned partitions
resume from their recorded offsets, and consumer-group
partitions resume from the group's committed offsets or an outstanding rejection floor as described
above. Topic time and size retention continue during the pause. For consumer-group
offsets that age out, `START AT` decides whether resume uses the earliest retained record or skips
to new records. Domain
offsets clamp to the partition's current low and high watermarks; records retention has removed
cannot be recovered. Other members of a user-named group may consume and commit while Nervix is
absent. Quiescing does not change the auto-commit loss windows of `MODE NO ACK`.

### Pulsar

Pulsar topic ingestors can parametrize rows by [inherited parametrizers](partitioned-branches.md#inherited-partitions). With
`INSTANCES PER TRANSPORT PARTITION`, of any subscription type, each reader consumes only its group's
partition topics and is placed with the matching parametrizer partition. Readers using a fixed count
continue to route inherited keys to their branch owners.

<!-- connector-matrix:ingest-pulsar-topic:start -->
```plexus,ignore
CREATE PULSAR TOPIC INGESTOR <name>
  FROM <client> TOPIC 'orders'
  (SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT EARLIEST | SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT LATEST | SUBSCRIPTION 'readers' PROVISIONED)
  (TYPE SHARED | TYPE KEY_SHARED | TYPE FAILOVER | TYPE EXCLUSIVE)
  [INSTANCES 2 | INSTANCES PER TRANSPORT PARTITION]
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | PULSAR client |
| Locator and validation rule | TOPIC 'orders' (pulsar_topic) |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT EARLIEST` (string literal checked by pulsar_subscription); `SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT LATEST` (string literal checked by pulsar_subscription); `SUBSCRIPTION 'readers' PROVISIONED` (string literal checked by pulsar_subscription); required<br>`TYPE SHARED` (keyword choice); `TYPE KEY_SHARED` (keyword choice); `TYPE FAILOVER` (keyword choice); `TYPE EXCLUSIVE` (keyword choice); required<br>`INSTANCES 2` (positive count); `INSTANCES PER TRANSPORT PARTITION` (keyword choice); optional; default 1 |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | per_transport_partition (a count above one requires TYPE SHARED or KEY_SHARED) |
| External partitions | Enumerable; native coordinate from metadata.partition |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |
| RATE LIMIT | Accepts `PAUSE` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: the consumer pauses flow permits so the broker sends no more messages while waiting, asks the broker to redeliver the returned unacknowledged message ids in one request per topic, and on FAILOVER or EXCLUSIVE subscriptions advances the consumer epoch and discards stale prefetched deliveries so accepted messages acknowledged before the request are not repeated. |
| Metadata | metadata.topic: STRING OPTIONAL<br>metadata.message_id: STRING OPTIONAL<br>metadata.publish_time: DATETIME OPTIONAL<br>metadata.event_time: DATETIME OPTIONAL<br>metadata.key: STRING OPTIONAL<br>metadata.ordering_key: BYTES OPTIONAL<br>metadata.producer_name: STRING OPTIONAL<br>metadata.sequence_id: I64 OPTIONAL<br>metadata.redelivery_count: I64 OPTIONAL<br>metadata.partition: I32 OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |
| Node resolver | not used |
| Position class | replayable |
| Acknowledgement confirmation | answered |
| External outcomes | `AuthenticationError`: misconfigured<br>`AuthorizationError`: misconfigured<br>`TopicNotFound`: misconfigured<br>`SubscriptionNotFound`: misconfigured |
| Buffers | `receive_frame` (not measured, owned by connection): the frame the broker is sending, held whole once its length is read: a message of up to max_message_size and 10 KiB of room for the frame's command and metadata: set by max_message_size plus 10240 bytes per frame; when exceeded, stops the instance using the client with a client error<br>`flow_permit_window` (not measured, owned by topic-partition consumer): messages the broker sends each partition consumer under its flow-permit window, in the driver's channels before the receiver queue; the driver asks for more once fewer than half its permits remain, stops sending flow permits while paused for a rate limit (leaving at most permits already granted before the pause in flight), and one batch entry can exceed the window: driver default, a flow-permit window of 1000 permits; when full, holds back what fills it<br>`receive_queue` (not measured, owned by topic-partition consumer): messages each partition consumer receives ahead of the host: driver default, a receiver queue of 1000 messages; when full, holds back what fills it |
| Network waits | name resolution: unbounded<br>connection: TCP, TLS and CONNECT: driver default, 10 s per address, one attempt<br>topic lookup and subscribe: driver default, 30 s, one attempt<br>partition topology observation, including resolution and connection: driver default, one operation timeout per connection or metadata lookup<br>the read of an instance dealt no partition topic: the host's cancellation of the read<br>an acknowledgement under ACK: driver default, 30 s operation timeout<br>close: unbounded |
| Driver limits | A broker that announces a larger maximum message size than the client's max_message_size, 5 MiB when it announces none, is refused whenever a connection opens, and the instance using the client stops with a client error naming both sizes. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [PULSAR TOPIC capability and mirror reference](connector-capabilities.md#pulsar-topic-ingest).
<!-- connector-matrix:ingest-pulsar-topic:end -->

#### Pulsar topic names

Both ingestion and emission write a quoted, case-preserving `TOPIC` name. A local name such as
`TOPIC 'orders'` selects `persistent://<namespace>/orders`, using the client's `namespace`,
`public/default` when omitted. A fully qualified name such as
`TOPIC 'persistent://tenant-a/events/Orders'` or
`TOPIC 'non-persistent://tenant-a/events/Orders'` is sent as written and does not use that default.

A topic name is 1 to 1,024 UTF-8 bytes, without whitespace or control characters. A local name has
no slash; a qualified name has exactly three nonempty levels after `persistent://` or
`non-persistent://`: tenant, namespace and topic. `CREATE` and `ALTER` refuse other shapes.

Nervix leaves topic creation to the broker. If the namespace allows automatic topic creation, the
broker can create the topic when a producer or consumer first uses it. If the broker answers
`TopicNotFound`, `DESCRIBE INGESTOR` names the missing topic, for example `misconfigured: PULSAR
topic 'persistent://public/orders/events' does not exist`. The ingestor tries again using its
[retry cadence](#retry-cadence), starting at the initial delay and growing to its maximum, and can
begin reading once the topic exists. Topic creation and subscription ownership are separate
decisions.

#### Received message metadata

A Pulsar message exposes these nullable metadata fields to routing expressions:

| Field | Type | Value |
| --- | --- | --- |
| `topic` | `STRING` | The qualified topic the consumer received from |
| `message_id` | `STRING` | `ledger:entry:partition`, with `:batch_index` for a batched message |
| `publish_time` | `DATETIME` | The broker message's publish time, in milliseconds |
| `event_time` | `DATETIME` | The producer's optional event time, in milliseconds |
| `key` | `STRING` | The partition key text stored in the message metadata |
| `ordering_key` | `BYTES` | The optional binary ordering key |
| `producer_name` | `STRING` | The producer name carried by the message |
| `sequence_id` | `I64` | The producer sequence id |
| `redelivery_count` | `I64` | The broker's count of prior redeliveries |
| `partition` | `I32` | The native partition index, or `-1` for an unpartitioned topic |

Combine `topic` and `message_id` when identifying messages across topics. An absent partition
renders as Pulsar's `-1`. The acknowledgement retains the complete broker id independently of
this display. The key is the stored text, including base64 text when the producer marks it encoded;
`ordering_key` preserves its bytes. Missing keys read as null, while present empty keys stay empty.
The [header model](#header-context) is `ordered_repeats` with exact names. Pulsar carries headers
as message properties. The ingestor keeps every property in the order it received it, including
repeated names. For example, `read_headers("trace")` returns both values of a repeated `trace`
property in their original order. `Trace` is a different name.

For batched messages, a member's sequence id and event time take precedence when present,
including zero. An omitted member field uses the corresponding batch value. Event time is null
when both the member and batch omit it.

`TIMESTAMP AT metadata.publish_time` or `TIMESTAMP AT metadata.event_time` uses that message time
for admission and windows. An absent event time is null; a present zero is the Unix epoch. Nervix
does not substitute publish time for an absent event time. Times outside the signed Unix-nanosecond
range and sequence ids above `I64::MAX` produce a typed read error identifying the topic, message
and field. A valid prefix already gathered is delivered before that error. Pulsar's protocol defines
an omitted redelivery count as zero, so the first delivery reports zero and a broker redelivery can
report one. Every protocol `u32` count fits the declared `I64`.

#### Subscriptions and consumers

Pulsar ingestors read through a durable subscription. Every statement declares who owns the
subscription, because the broker cannot say later who created one, and the type the ingestor reads
it as:

- `OWNED BY INGESTOR START AT EARLIEST` or `OWNED BY INGESTOR START AT LATEST`: the ingestor owns
  the subscription and declares where a newly created cursor begins. `EARLIEST` reads the topic's
  retained backlog; `LATEST` starts after the messages present when the subscription is created.
  If a new `LATEST` subscription must see the first messages you send, wait for its consumer to
  join on Pulsar before publishing them. Dropping the ingestor or its domain removes its owned
  subscription. The broker creates the subscription when the ingestor first joins it, where its
  namespace lets it, which is Pulsar's default. A broker whose namespace creates no subscriptions
  answers that join with `SubscriptionNotFound`, which the ingestor names as its setup, as in
  `misconfigured: PULSAR subscription 'readers' of topic 'persistent://public/default/orders' does
  not exist`, until an operator creates the subscription.
- `PROVISIONED`: an operator provisioned the subscription, and Nervix never creates or removes it.
  The statement says the subscription must already exist, so before an instance joins it, the
  instance checks that it does, without creating it. A missing subscription is the ingestor's
  setup: `DESCRIBE INGESTOR` shows `misconfigured: PULSAR subscription 'readers' of topic
  'persistent://public/default/orders' does not exist`, and the instance checks again at its retry
policy's growing delay from `BACKOFF` to `MAX` until the operator provisions it. A missing subscription does not keep
  the ingestor or its domain from starting.

`START` and `CREATE INGESTOR` in a running domain can complete before Pulsar creates the
subscription. `START AT` is required for an owned subscription and is unavailable for a provisioned
subscription.
An existing subscription keeps its cursor regardless of the declared start position. `ALTER PULSAR
TOPIC INGESTOR <name> SET START AT EARLIEST|LATEST` changes the policy for the next creation without
seeking the existing cursor or discarding its backlog. The alteration is refused for a provisioned
subscription and leaves its definition unchanged. `SHOW CREATE` and `DESCRIBE INGESTOR` expose the
declared position; it is a creation policy, not a report of the current broker position.

`TYPE` decides how the broker shares the topic among the consumers of the subscription. It is
required, and a statement writes it after the subscription's owner:

| `TYPE` | What the broker delivers | Instances |
| --- | --- | --- |
| `SHARED` | Every consumer takes messages, with no order across them. | Any number |
| `KEY_SHARED` | Every consumer takes messages, and one consumer takes all of a key's, so a key keeps its publication order. Messages without a key all reach one consumer. | Any number |
| `FAILOVER` | One consumer takes messages while the others stand by. When it leaves, a standby continues from what it has not acknowledged. | One, or `PER TRANSPORT PARTITION` |
| `EXCLUSIVE` | The broker admits one consumer and refuses any other. | One, or `PER TRANSPORT PARTITION` |

`FAILOVER` and `EXCLUSIVE` permit one fixed instance: the `PULSAR TOPIC` declaration states that a
fixed count above one requires `TYPE SHARED` or `KEY_SHARED`. After `TYPE FAILOVER` or
`TYPE EXCLUSIVE`, completion offers `INSTANCES PER TRANSPORT PARTITION` alone, and the console's
ingestor form refuses a count above one. The statement grammar refuses such a count where it is
written, naming the count, the types it needs and the type the statement writes, as in
`PULSAR TOPIC ingestors write INSTANCES 2 only with TYPE SHARED or KEY_SHARED; the statement writes
TYPE EXCLUSIVE`. An alteration that would leave the two together, such as `SET TYPE EXCLUSIVE` on an
ingestor that runs `INSTANCES 3`, is refused with the same message and leaves the stored definition
unchanged.
`INSTANCES PER TRANSPORT PARTITION` deals the topic's partition topics among the readers instead,
for every type and whatever branch the ingestor builds: each reader subscribes only to the
partition topics dealt to it, so each partition topic still has one consumer of the ingestor. See
[Instancing](#instancing).
A `FAILOVER` standby is another ingestor or application that
joins the same subscription.

The broker holds one type per subscription while any consumer is connected. It refuses a consumer
of another type, and a second consumer of an `EXCLUSIVE` subscription. The refusal is the ingestor's
transient error, as in `the PULSAR broker refused a consumer of subscription 'readers' of topic
'persistent://public/default/orders' with ConsumerBusy: Exclusive consumer is already connected`,
and the instance joins again on its [retry cadence](#retry-cadence) until the broker admits it. A
refusal for a subscription another consumer holds,
or for a topic the broker has not yet loaded, does not keep the ingestor or its domain from starting.
A role the broker does not authorize for the topic is the ingestor's setup instead: its join or the
lookup before it shows `misconfigured: the PULSAR broker refused a consumer of subscription 'readers'
of topic 'persistent://public/default/orders' with AuthorizationError: ...`, and the instance joins
again on its retry policy's growing delay from `BACKOFF` to `MAX` until an operator grants the role.

Every `PULSAR CLIENT` requires a positive `max_message_size` in its `CONFIG` block, at most
4294967295: the largest message, in bytes, its connections take from a broker. Each broker
announces its own `maxMessageSize` when a connection opens, Pulsar's 5 MiB default when it
announces none, and no announcement changes the client's limit. Set it to at least the
`maxMessageSize` of every broker the client reaches, such as
`CREATE PULSAR CLIENT orders CONFIG { addr = 'pulsar://pulsar.example.net:6650', max_message_size = 5242880 }`
for brokers that keep Pulsar's default.

A broker that announces more than the client's `max_message_size`, on the first connection or on
one that replaces a lost connection, as after the broker restarts with a larger limit, is refused as
soon as it answers. The ingestor using the client stops at once and reports a client error naming
both sizes: `client receive limit exceeded: the peer announced a maximum message size of 10485760
bytes, configured maximum is 5242880 bytes`. It opens no further connection and does not try again,
and the refusal is no record's error: the messages the ingestor did not acknowledge stay in its
subscription. To resume, bring the client's `max_message_size` and the broker's limit into line,
then restart the ingestor.

A connection reads a frame of at most `max_message_size` and 10 KiB of room for the frame's command
and metadata, as Pulsar's Java client allows a frame beyond its message, whatever its broker
announced. A broker that sends a larger frame than its announcement allows cannot make the client
hold more: the connection refuses the frame from its length, before reading it, and the ingestor
stops the same way. Its client error names the frame's size and the client's frame limit, such as
`configured maximum is 75776 bytes` for a `max_message_size` of 65536.

`ALTER PULSAR TOPIC INGESTOR <name> SET TYPE SHARED|KEY_SHARED|FAILOVER|EXCLUSIVE` changes the type
the ingestor's next join reads as. The subscription keeps its cursor and its backlog, and the
instance rule above applies to the alteration, which leaves the definition unchanged when refused.
On a running ingestor the consumers leave and join again as the new type, and any other consumer
of the subscription still connected under the old type is refused the same way.

The check subscribes once with a non-durable cursor of the same name: the broker refuses that while
the durable subscription exists, and otherwise opens a cursor that the check closes again. The
driver logs the expected refusal at `ERROR`. Like a subscribe, the check of a topic the broker does
not have creates the topic when the broker allows automatic topic creation, which is Pulsar's
default. While a check holds its cursor, the broker refuses to create a subscription of that name
as a conflict, so an operator's request that arrives in that moment fails with HTTP 409 and
succeeds when repeated. A subscription that disappears between the check and the join is created
by the join. A broker that refuses the check for the ingestor's setup, for a topic it does not have
and creates none of or for a role it does not authorize, says so as it would to a join.

Each instance's consumer registers under `<domain>~<ingestor>-<instance>`, with zero-based instance
indices, so ingestors of the same name in different domains are told apart in the broker's
statistics. A consumer name does not separate what ingestors read: ingestors that name the same
subscription of the same topic share it as its type allows, and each message reaches one of them.

`DROP INGESTOR` of an ingestor that owns its subscription removes the subscription, including after
`STOP`, and so does dropping its domain. Once the ingestor's consumers have closed, the node that
ran it joins the subscription with a durable consumer and unsubscribes, and the broker removes the
subscription with its backlog. Removal is best-effort and ends within the driver's ten-second
connection timeout: a broker that cannot be reached, or one that refuses because another consumer
is still connected to the subscription, is reported as a runtime error that attached sessions
observe, and does not prevent the drop. A node removes owned subscriptions one at a time and
applies the drop once its removals have ended, so a drop whose broker cannot be reached completes
only after that timeout for each owned subscription it removes. A change that rebuilds the domain,
such as a transaction that also creates a processor, removes all the subscriptions it replaces at
once, so a broker that does not answer delays it by that timeout once. The subscription then remains
until the operator removes it or the broker expires it. `STOP`, a node restart, a relocation and a restore
keep the subscription. Replacing the ingestor with `ALTER PULSAR TOPIC INGESTOR`, by
`SET FROM ...` or by an operation such as `SET TOPIC` or `SET SUBSCRIPTION`, removes the preceding
owned subscription after its consumers stop and before the replacement starts, unless the
replacement reads the same subscription of the same qualified topic at the same resolved broker
address. The node removes it only once the change can no longer be undone there: an alteration that
fails on a node keeps the preceding ingestor reading the subscription, with its backlog. Client
names, route, codec, delivery-mode, subscription type and instance-count changes do not change that
identity. Short topics use their client's namespace, so a short name and its
fully qualified spelling identify the same topic. Broker addresses compare their URL scheme,
host and effective port; an omitted port means 6650 for `pulsar` and 6651 for `pulsar+ssl`.
Different configured host names are distinct addresses even if DNS resolves them alike.
Declaring the retained subscription `PROVISIONED` hands its ownership to the operator and keeps
its backlog. Removal on replacement has the same timeout and best-effort reporting as removal
on drop; a failure does not prevent starting the replacement. `DESCRIBE INGESTOR`
shows the subscription name, its ownership and declared start position, `TYPE` and `INSTANCES`
together in the declared `options:` row.

#### Pulsar client

The same `PULSAR CLIENT` keys configure ingestion and emission:

- `'addr'`: broker address such as `'pulsar://127.0.0.1:6650'`
- optional `'auth_token'`: the token the client authenticates with. `DESCRIBE CLIENT` and
  `SHOW CREATE CLIENT` show it redacted.
- optional `'namespace'`: the tenant and namespace, written `'tenant/namespace'`, that a short
  topic name is placed in, so `TOPIC 'orders'` reads `persistent://<namespace>/orders`; defaults to
  `public/default`, which `DESCRIBE CLIENT` shows as a default. Fully qualified topic names are sent
  as written.
- optional `'tls_ca_file'`: PEM-encoded CA bundle a `pulsar+ssl://...` connection trusts beside the
  bundled public roots and the host's trust store
- optional `'tls_cert_file'` and `'tls_key_file'`: the PEM-encoded client certificate the client
  presents and its private key. `CREATE PULSAR CLIENT` refuses one without the other.
- optional `'tls_allow_insecure_connection'`: `true` accepts any certificate a broker presents,
  whoever signed it and whatever it names, so the connection is encrypted but says nothing about
  who holds it; defaults to `false`
- optional `'tls_hostname_verification_enabled'`: `false` accepts a certificate from a trusted
  authority whatever address it names; defaults to `true`

The five TLS keys apply only to a `pulsar+ssl://...` address. A plaintext `pulsar://...`
connection uses none of them, so `CREATE PULSAR CLIENT` refuses them there. It also refuses a
`namespace` that is not exactly a tenant and a namespace, each nonempty and without whitespace or
control characters, such as `'tenant-a'` or `'tenant-a/orders/eu'`, because no topic qualified
with it is a valid Pulsar topic.

A client authenticates with what its keys hold, and both directions connect the same way. With
`'auth_token'` the broker takes the client's role from the token. With `'tls_cert_file'` and
`'tls_key_file'` alone it takes the role from the certificate, which the client presents in the TLS
handshake. With both, the token names the role and the certificate satisfies a broker that requires
one on connect. A client with neither presents no credential.

#### Acknowledgements and recovery

Nervix can start the domain or add an ingestor to a running domain while Pulsar is out of reach.
The ingestor connects and joins its subscription in the background. The Pulsar driver makes one
attempt per connection or operation. Nervix schedules retries using the ingestor's `RETRY POLICY`
in an `ACK` mode and the node's reconnect policy in `MODE NO ACK`.

`DESCRIBE INGESTOR` shows `misconfigured:` for a refused credential (`AuthenticationError`), a
role without permission (`AuthorizationError`), a missing topic (`TopicNotFound`), or a missing
subscription (`SubscriptionNotFound` or a provisioned-subscription check that finds no
subscription). These failures use the normal [retry cadence](#retry-cadence): `BACKOFF` first in
`ACK` mode or the node's reconnect initial delay in `MODE NO ACK`, growing to the applicable
maximum after further attempts. A lost connection or busy consumer is a `transient error:` and
follows the same cadence.
Connection and TLS handshake failures report the driver's cause. A consumer can rejoin its own
partition while the remaining partitions keep flowing. Each topic lookup or subscribe on the
rejoin uses the driver's 30-second operation timeout. See the
[generated Pulsar outcomes](connector-capabilities.md#pulsar-topic-ingest) for the declared broker
answers.

In an `ACK` mode the ingestor acknowledges the messages a batch read from each topic in one
acknowledgement and waits for the broker's answer, within the client's 30-second operation
timeout. An acknowledgement the broker refuses shows its server error and reason as the transient
error, as in `the PULSAR broker refused an acknowledgement with NotAllowedError: ...`, and one it
does not answer in time, or whose connection closes first, shows `the PULSAR broker did not confirm
an acknowledgement`. Either way the messages are rejected and delivered again. A rejection asks the
broker to redeliver the messages and returns once the consumer sent that request, because the
broker does not answer it; a request the consumer cannot send, such as while it reconnects to a
broker it cannot reach, shows `the PULSAR consumer did not confirm sending a redelivery request`,
and the broker redelivers the messages once the consumer reconnects. `MODE NO ACK` acknowledges
each message without waiting for the broker's answer.

In `MODE NO ACK`, a payload its codec refuses is consumed as a decode rejection, offered to the
ingestor's own error arms and counted. The ingestor queues its acknowledgement without waiting
for the broker's answer. See
[When The Codec Refuses A Payload](#when-the-codec-refuses-a-payload) for reporting and the separate
contract of a message that decoded but failed in a route.

Under `FAILOVER` and `EXCLUSIVE` the broker does not take one message back: a rejection rewinds the
consumer to everything it has not acknowledged. The messages behind a rejected one arrive again,
after those the consumer already received, so delivery stays at least once and neither a single
delivery nor the topic's order holds across a rejection.

When a `RATE LIMIT … PAUSE` clause refuses a message in a read batch, the ingestor stops at that
message, settles and acknowledges any accepted or skipped messages before it (including in
`MODE NO ACK`, where accepted and skipped messages are queued for acknowledgement and returned
messages are not acknowledged), pauses the consumer's flow permits so the broker sends no further
messages while the ingestor waits, and asks the broker to redeliver the returned unacknowledged
messages (one request per topic). The broker does not answer a redelivery request, so the return
completes once the consumer sends it; if the consumer cannot send it while reconnecting, the broker
redelivers unacknowledged messages once the consumer reconnects. While paused (including across
reconnects), the consumer issues no new flow permits until the next admitted read resumes it; at
most the flow permits already granted before the pause (up to the driver's 1,000-message
flow-permit window) and the 1,000-message receiver queue can remain held by the driver under
backpressure.

What a rate-limit return costs depends on the subscription's `TYPE` and delivery mode:

- Under `SHARED` and `KEY_SHARED`, a returned message can reach another consumer of the
  subscription and arrive out of order, also within one key.
- Under `FAILOVER` and `EXCLUSIVE`, the returned messages return to the same consumer. Because the
  accepted prefix is acknowledged before the redelivery request is sent, and the consumer advances
  its PIP-84 `consumer_epoch` and discards stale prefetched deliveries from before the rewind,
  accepted messages before the pause are not repeated.
- With `ACK PARALLEL MAX n`, a pause can return up to `n - 1` messages behind an accepted prefix,
  and each return is a redelivery the broker counts (reflected in broker redelivery statistics and
  `metadata.redelivery_count`).

Suspension disconnects the consumer. The durable subscription retains its backlog and redelivers
unacknowledged in-flight messages. Broker message TTL, backlog quota policy, and inactive-subscription
expiry remain in force. If an owned subscription expires, resume creates it again at its declared
`START AT` position: `EARLIEST` can deliver retained earlier messages again, while `LATEST` skips
the backlog present at recreation. What the topic no longer retains from the suspension window
is lost.
If a `PROVISIONED` subscription expires, the next join checks for it again. A missing subscription
is reported as `misconfigured:` and checked on the growing [retry cadence](#retry-cadence) until
the operator provisions it again.

### RabbitMQ

`RABBITMQ QUEUE` consumes an externally provisioned queue. To receive messages from an exchange,
provision a queue and its exchange bindings first, then consume that queue; an exchange is not an
ingestor entity. [RabbitMQ emitters](emitters.md#rabbitmq) publish either through the default
exchange to a queue or through a named exchange and a computed routing key.

<!-- connector-matrix:ingest-rabbitmq-queue:start -->
```plexus,ignore
CREATE RABBITMQ QUEUE INGESTOR <name>
  FROM <client> QUEUE 'orders'
  [INSTANCES 2]
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | RABBITMQ client |
| Locator and validation rule | QUEUE 'orders' (rabbitmq_queue) |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `INSTANCES 2` (positive count); optional; default 1 |
| Headers | `read_header`, `read_headers`; `sorted_by_name`, exact names: one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | instances |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: the consumer is cancelled so the broker stops pushing deliveries, every returned delivery and any unread buffered delivery is negatively acknowledged with requeue on the channel it arrived on, and the channel stays open for already-accepted deliveries and heartbeats. Refuses `PAUSE` elsewhere: In NO ACK the broker deletes a delivery when it sends it, so it cannot take one back. |
| Metadata | metadata.exchange: STRING OPTIONAL<br>metadata.routing_key: STRING OPTIONAL<br>metadata.delivery_tag: U64 OPTIONAL<br>metadata.redelivered: BOOL OPTIONAL<br>metadata.content_type: STRING OPTIONAL<br>metadata.content_encoding: STRING OPTIONAL<br>metadata.message_id: STRING OPTIONAL<br>metadata.correlation_id: STRING OPTIONAL<br>metadata.reply_to: STRING OPTIONAL<br>metadata.type: STRING OPTIONAL<br>metadata.app_id: STRING OPTIONAL<br>metadata.user_id: STRING OPTIONAL<br>metadata.priority: U8 OPTIONAL<br>metadata.expiration: STRING OPTIONAL<br>metadata.timestamp: DATETIME OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | broker_redelivered |
| Acknowledgement confirmation | written |
| External outcomes | `403`: misconfigured<br>`404`: misconfigured |
| Buffers | `frame_buffers` (not measured, owned by connection): Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one frame, up to the negotiated frame_max; frame_max is the smaller of the URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at most 16 MiB where the URI leaves it out: set by one frame_max each way, at least 64 KiB; when full, holds back what fills it<br>`delivery_assembly` (not measured, owned by connection): the body of one delivery Lapin assembles frame by frame; a delivery whose content header announces a larger body is read past without being held, one frame at a time, then rejected without requeue in an acknowledged mode and reported as a LIMIT failure: set by max_message_size; when full, drops and counts what does not fit<br>`receive_queue` (not measured, owned by consumer): deliveries the broker sent that the host has not taken, in Lapin's consumer queue; broker prefetch also covers deliveries drained on a pause and metadata for oversized deliveries still awaiting rejection on that channel. Under NO ACK Lapin stops reading the connection once the queue is full and reads again once half of it is taken: set by no_ack_buffer_messages under NO ACK, 8 by default; 1 under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise; when full, holds back what fills it<br>`gathered_deliveries` (not measured, owned by operation): deliveries gathered for one host read: set by 1 under NO ACK and ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 65,535; when full, holds back what fills it |
| Network waits | gathering further deliveries after the first under ACK PARALLEL; cancellation hands over every delivery already gathered: `BATCH TIMEOUT`<br>connection: name resolution, address attempts, TLS, the AMQP handshake, channel open and consume: `connect_timeout_ms`; 30s when omitted<br>closing or suspending the consumer: awaiting AMQP Connection.Close-Ok before shutting down the socket: `connect_timeout_ms`; 30s when omitted<br>cancelling or reopening the consumer around a RATE LIMIT PAUSE wait: `connect_timeout_ms`; 30s when omitted<br>a silent connection: driver default, twice the negotiated heartbeat |
| Driver limits | Consumer prefetch is 1 under ACK SEQUENTIAL and ACK PARALLEL MAX under ACK PARALLEL, at most 65,535; the broker holds back deliveries beyond that window.<br>NO ACK has no prefetch window: while the deliveries Lapin holds wait for the host, Lapin reads nothing more from the connection, so TCP holds the broker back and what the broker has not sent stays in the queue. Heartbeats continue, and the unread connection does not count as a silent broker. What TCP and the broker's flow control hold in flight is lost with the connection, as every NO ACK delivery is.<br>A frame above the negotiated frame_max ends the connection.<br>AMQP lets a client decline no message body, so the body of a delivery above max_message_size still crosses the network: Lapin reads it, one frame at a time, before the next delivery. The broker drops a rejected delivery, or routes it to the queue's dead-letter exchange where one is configured. |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms` |

See the [RABBITMQ QUEUE capability and mirror reference](connector-capabilities.md#rabbitmq-queue-ingest).
<!-- connector-matrix:ingest-rabbitmq-queue:end -->

#### Queue names, metadata and headers

`QUEUE` names an existing queue and preserves its spelling, including letter case and Unicode.
Its string literal must contain 1 to 255 UTF-8 bytes, the AMQP short-string limit; a multibyte
character contributes every byte to that limit. `SHOW CREATE INGESTOR` retains the exact queue
name and the configured acknowledgement, retry and instance policies.

Each delivery exposes its envelope and its AMQP basic properties as metadata.
`metadata.exchange` is the exchange it was published to, `''` for the default exchange, which is
AMQP's name for it, and `metadata.routing_key` the routing key it was published with.
`metadata.delivery_tag` is the `U64` tag its consumer channel gave it, counting from 1 on each
channel, so a reconnected instance starts again at 1. `metadata.redelivered` is true when the broker
delivered the message before, such as after a requeue or a lost connection. `metadata.content_type`,
`content_encoding`, `message_id`, `correlation_id`, `reply_to`, `type`, `app_id`, `user_id`,
`priority`, `expiration` and `timestamp` are its basic properties, each null when the publisher did
not set it. `priority` is the `U8` octet the publisher wrote, whatever priorities the queue
supports, and `expiration` keeps the text the publisher wrote. `metadata.timestamp` reads the AMQP
timestamp, a count of whole seconds since the Unix epoch, as that exact `DATETIME` instant, so
`TIMESTAMP AT metadata.timestamp` admits a message at the instant its producer wrote. A count no
`DATETIME` holds, past 2262-04-11, such as milliseconds written where AMQP specifies seconds, refuses
its message wherever the ingestor's route programs or its `TIMESTAMP AT` read `metadata.timestamp`,
with class `validation` and operation `admit`, and refuses nothing in an ingestor that reads none.

`read_header` and `read_headers` read the AMQP header table, separately from these basic properties.
`DESCRIBE INGESTOR` shows `sorted_by_name` with exact names. The table keeps one value per name and
orders the names by their bytes. For example, `tenant` comes before `zone` even if the publisher
wrote `zone` first. `read_headers("Tenant")` returns a one-element list if `Tenant` is present and
an empty list if only `tenant` is present. Copy a header or metadata value into a schema field
when downstream processing needs it.

#### Consumption and settlement

Choose `MODE NO ACK`, `MODE ACK SEQUENTIAL ACK TIMEOUT <duration> RETRY POLICY …`, or
`MODE ACK PARALLEL MAX <n> BATCH TIMEOUT <duration> ACK TIMEOUT <duration> RETRY POLICY …`.
`DESCRIBE INGESTOR` prints the complete selected mode.

| Mode | Consumer prefetch per instance | What completes a transport delivery |
| --- | --- | --- |
| `NO ACK` | No prefetch request | The broker sends it; no downstream result can requeue it. |
| `ACK SEQUENTIAL` | 1 | Its graph outcome decides an individual acknowledgement or requeue. |
| `ACK PARALLEL MAX n` | `n`, from 1 through 65,535 | Each delivery's graph outcome settles it independently of its siblings. |

`ACK TIMEOUT` bounds the absence of graph acknowledgement progress, not total processing time;
see [Delivery Modes](#delivery-modes). `BATCH TIMEOUT` bounds gathering after the first delivery of
a parallel read. Neither replaces consumer prefetch. These are consumer controls; an emitter's
`ACK` waits for publisher confirms and does not acknowledge queue consumption.

`NO ACK` registers an automatically acknowledging consumer, sends no prefetch request and sends
no delivery acknowledgements or rejections. RabbitMQ considers a delivery complete when it sends
it, so connection loss, broker restart or a stopped consumer can lose a delivery the graph has not
processed. RabbitMQ also sends such a consumer every message the moment it is queued, so the client
holds at most `no_ack_buffer_messages` deliveries the ingestor has not taken, 8 when the client's
`INGESTOR` block leaves it out; see [RabbitMQ client](#rabbitmq-client). Once it holds that many,
it reads nothing more from the connection, so TCP holds the broker back and what the broker has not
sent stays in its queue, and it reads again once the ingestor took half of them. The connection
keeps its heartbeats while it is not read, so a graph that takes nothing for a while, such as a
payload that waits for a data-path permit, does not end it. See
[When Every Data-Path Permit Is Held](#when-every-data-path-permit-is-held). What the client holds
and what TCP and the broker hold in flight are lost with the connection, as every `NO ACK`
delivery is. Use an acknowledged mode when the broker must retain unprocessed deliveries.

`ACK SEQUENTIAL` uses a prefetch of one. `ACK PARALLEL MAX n` uses a prefetch of `n` per instance,
where `n` is in `1..=65535`, the range of AMQP's prefetch field. Each read gathers up to that count,
ending at `BATCH TIMEOUT` after its first delivery. Each delivery keeps its own graph outcome and
is acknowledged or negatively acknowledged individually; one failed delivery does not requeue
successful siblings. A failed or timed-out graph acknowledgement, or a failed transport
acknowledgement, makes the instance try to negatively acknowledge that delivery with requeue.
After settlement the declared `RETRY POLICY` paces another read if anything was requeued. If a
transport settlement fails, the instance suspends and reconnects as described below.
It first keeps the graph waits of deliveries already admitted to their outcomes, so broker replay
cannot overtake downstream work from that connection.

A payload its codec refuses is consumed and acknowledged, and its decode rejection is offered to the
ingestor's own error arms; see [When The Codec Refuses A
Payload](#when-the-codec-refuses-a-payload).

Under `RATE LIMIT … PAUSE` in `ACK SEQUENTIAL` or `ACK PARALLEL`, the ingestor always reads what its
delivery mode asks for and judges each delivery in order. At the first delivery a `PAUSE` clause
refuses, the batch stops: deliveries accepted before it continue through the graph and settle on the
same open channel, while the ingestor cancels its AMQP consumer (so the broker does not push
requeued messages straight back), drains any unread deliveries already buffered in the client, and
negatively acknowledges every returned and unread delivery with requeue. Heartbeats continue on the
open connection during the pause, and the ingestor starts consuming again on that channel once the
pause ends (reconnecting if the broker closed the session while paused). Every returned delivery
arrives again with `metadata.redelivered` set to `true`, can be delivered to another consumer of the
queue, and can arrive out of order. A quorum queue counts each return toward its delivery limit,
where one is set, and drops or dead-letters a message that reaches it, so operators consuming a
quorum queue with `PAUSE` should choose `ACK SEQUENTIAL` or a small `MAX`. With
`ACK PARALLEL MAX n`, a pause behind an accepted prefix can return up to `n - 1` deliveries (or all
`n` when the first delivery of the batch is refused). `MODE NO ACK` refuses `PAUSE` because the
broker deletes each delivery as soon as it sends it.

#### Messages larger than the client allows

A `RABBITMQ QUEUE` ingestor never holds a message body larger than its client's
`max_message_size`; see [RabbitMQ client](#rabbitmq-client). A delivery announces the size of its
body before any of the body arrives. When it announces more than the limit, the client reads the
body past one frame at a time and keeps none of it. AMQP gives a client no way to decline a body,
so its bytes still cross the network, at no more than one frame in memory. The message never
becomes a row, so no error arm sees it, and what happens to it depends on the mode:

- In `ACK SEQUENTIAL` and `ACK PARALLEL`, the instance rejects the delivery without requeue. The
  broker drops it, or routes it to the queue's dead-letter exchange where one is configured, and
  never delivers it again. Give the queue a dead-letter exchange to keep such messages.
- In `MODE NO ACK`, the broker removed the message when it sent it.

Either way, Nervix counts the message in `nervix_ingestor_oversized_payloads_total`, which
`DESCRIBE INGESTOR` shows, and always reports it as a `LIMIT` failure naming the queue, the body's
size and the limit, for example `RABBITMQ delivery from queue 'orders' has a body of 307200 bytes,
larger than the client's max_message_size of 65536 bytes`. The deliveries after it are read as
usual; one read before it in the same `ACK PARALLEL` batch reaches the graph first. A message the
broker itself refuses is larger than the broker's own `max_message_size`, which no client can
raise.

#### Queue verification and broker errors

Nervix verifies the queue by starting a consumer on the configured name. The broker's answer to
that request also tells Nervix whether the queue exists and the client may consume from it.
Provision the queue outside Nervix. See [verification of provisioned entities](connector-contract.md#verification-of-provisioned-entities).

The queue ingestor treats reply codes `403 ACCESS_REFUSED` and `404 NOT_FOUND` as setup problems.
For example, if the broker refuses the login or denies read access to the queue, `DESCRIBE INGESTOR`
shows the refusal on its `misconfigured:` line. If the queue is missing, for example after it
expired, it shows
`RABBITMQ QUEUE '<name>' does not exist` on that line. The instance uses its
[configured retry cadence](#retry-cadence), starting at the initial delay and growing to its
maximum. A lost connection, an expired deadline or an unclassified reply is a transient failure
and uses the same cadence.

#### Suspension and reconnects

Suspending or closing a consumer sends AMQP `Connection.Close` and waits for `Connection.Close-Ok`
within the client's `connect_timeout_ms` (falling back to shutting down the socket if the broker
does not confirm the close in time). That removes the consumer and makes RabbitMQ requeue
unacknowledged in-flight deliveries before the ingestor finishes stopping or suspending. Other
consumers on the same queue continue. Queue length, message TTL, overflow, and auto-expiry policies
remain in force.

A connection that closes while an acknowledged-mode delivery is still unacknowledged, because the broker restarted,
closed it, or the network dropped it, also makes RabbitMQ requeue that delivery. The acknowledgement
or the requeue the ingestor still owes it can only be sent on the connection it arrived on, so the
instance reconnects on its `RETRY POLICY` cadence. Once that reconnect succeeds, it discards the
pending positions instead of retrying them on the new connection, counts them once in
`nervix_ingestor_transport_redeliveries_total`, which `DESCRIBE INGESTOR` also prints, and consumes
again. RabbitMQ then delivers the message again: a delivery that failed in the graph is retried,
and one the graph had already acknowledged is ingested a second time, so delivery across a
reconnect is at least once.

The acknowledgement confirmation is `written`: Nervix waits for its ACK or requeue frame to be
written, but AMQP sends no acknowledgement of that consumer settlement. A connection lost at that
boundary can therefore redeliver a message whose graph work completed. Delivery tags are scoped to
the channel and cannot be used to settle a replay on a replacement channel.

#### RabbitMQ client

One `RABBITMQ CLIENT` configuration serves queue ingestion and both emitter entities. The
[generated client key reference](connector-capabilities.md#rabbitmq-client) lists every supported
key, its value constraints, owner, confidentiality and TLS file role. It is an unpooled client:
consumer instances and emitters open their own connections. Queue names, exchange names, routing,
persistence and message properties belong to their entity statements, not to client `CONFIG`.

Each instance resolves the host of the client's `addr` through the node's configured DNS resolver
every time it connects, so a changed DNS answer takes effect on the next connection, and tries the
addresses it receives in order. A literal IPv4 address, or an IPv6 address in brackets, is
connected to as written. Resolution, the TCP connection, for `amqps` the TLS handshake, the AMQP
handshake, opening the channel, setting the prefetch window and starting the consumer share the
client's `connect_timeout_ms`, 30 seconds when it is left out; the broker certificate must name the
host `addr` names. A connection that fails or runs out of that deadline, including a name that does
not resolve, cannot start a consumer or acknowledge any deliveries. For how Nervix reports and
retries these failures, see [queue verification and broker errors](#queue-verification-and-broker-errors).

Every `RABBITMQ QUEUE` ingestor reads `max_message_size` in the client's `INGESTOR` block: the
largest message body, in bytes, the client assembles for an instance. It is a positive count with
no default, and `CREATE RABBITMQ QUEUE INGESTOR` refuses a client that does not set it before commit,
with `missing client config key 'max_message_size' in INGESTOR, required by RABBITMQ QUEUE
ingestor`. A client used only by emitters needs none, and emitters do not read it. RabbitMQ never
tells a client its own `max_message_size`, 16 MiB by default since RabbitMQ 4.0.1 and at most 512
MiB, so choose the limit from the messages the queue carries and the memory the node can give
them: every delivery an instance holds may be that large, up to `no_ack_buffer_messages` deliveries
under `NO ACK`, one under `ACK SEQUENTIAL` and `MAX` under `ACK PARALLEL`. A larger message is
handled as [Messages larger than the client allows](#messages-larger-than-the-client-allows)
describes.

```plexus
CREATE RABBITMQ CLIENT orders_broker CONFIG { addr = 'amqp://rabbitmq.example.net:5672' }
  INGESTOR { max_message_size = 1048576 };
```

A `RABBITMQ QUEUE` ingestor in `MODE NO ACK` reads `no_ack_buffer_messages` in the client's
`INGESTOR` block: the most deliveries the client holds for an instance before it stops reading the
connection, a positive count, 8 when omitted. It reads again once the instance took half of them,
rounded up, so a window of 1 or 2 wakes the connection for every delivery taken, which reads
fewer messages per second when the graph, not the broker, is the bottleneck. A larger window keeps
up with a faster graph, and holds, and loses with a lost connection, that many more deliveries. An
ingestor in an acknowledged mode ignores the key, because the broker's prefetch window already
bounds what it sends.

The client's `addr` is an AMQP URI whose scheme is `amqp` or `amqps`, which names a host, and whose
port, when it names one, is not 0. Lapin would take `localhost` for an address that names no host,
so `CREATE RABBITMQ CLIENT` refuses such an address before commit, together with any other address
of that kind and any credentials, virtual host or query option (`heartbeat`, `frame_max`,
`channel_max`, `connection_timeout` or `auth_mechanism`) that Lapin cannot read. The refusal names
the key, never the address, which can carry credentials. Every connection reads the address the
same way.

An `amqps` connection trusts the platform roots and the PEM certificates in `tls_ca_file`, and
verifies the broker certificate against the host `addr` names, whichever of its addresses was
dialled. A client names `tls_cert_file` and `tls_key_file` together or not at all. With them, the
connection presents that PEM certificate chain and its unencrypted PEM private key, PKCS #8,
PKCS #1 or SEC1, to a broker that asks for a client certificate. A file that cannot be read, that is
damaged, or that holds no PEM certificate or no private key, fails the connection as a configuration
error that [names the file](#tls-client-configuration). A broker
that requires a client certificate and receives none, or one it does not accept, ends the TLS
session with an alert: `DESCRIBE INGESTOR` shows that the broker refused the TLS session, naming the
alert, as the transient error, and the instance tries again on its
[retry cadence](#retry-cadence).
`tls_ca_file`, `tls_cert_file` and `tls_key_file` require an `amqps` address, and certificate and
key must be supplied together. A client that violates either rule is refused before commit,
naming the key and its required constraint without repeating the address or file path.

### Redis Pub/Sub

<!-- connector-matrix:ingest-redis-pubsub:start -->
```plexus,ignore
CREATE REDIS PUBSUB INGESTOR <name>
  FROM <client> (CHANNEL 'orders' | PATTERN 'orders.*')
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | REDIS client |
| Locator and validation rule | CHANNEL 'orders' (redis_channel) \| PATTERN 'orders.*' (redis_channel_pattern) |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: Redis Pub/Sub carries a channel and a payload, and for a pattern subscription the pattern that matched, but no headers. A subscription has no acknowledgement; PUBLISH answers with a subscriber count rather than a delivery receipt. An ingestor subscribes to a quoted channel or channel pattern and an emitter publishes to a quoted channel, each case-preserving. |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: The server pushes every message and keeps none. |
| Metadata | metadata.channel: STRING OPTIONAL<br>metadata.pattern: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | `NOAUTH`: misconfigured<br>`WRONGPASS`: misconfigured<br>`NOPERM`: misconfigured<br>`text containing called without any password configured for the default user`: misconfigured<br>`text containing client sent auth, but no password is set`: misconfigured |
| Buffers | `reply_decoder` (not measured, owned by connection): the message the reply decoder is reading, counted in bytes as Redis sends it with its channel, pattern and framing, plus one 8 KiB read; nothing is read while the host asks for no batch, and a longer message is discarded as it arrives: set by max_message_size; when full, drops and counts what does not fit |
| Network waits | subscription: name resolution, address attempts, TLS, Redis setup and SUBSCRIBE or PSUBSCRIBE: `connect_timeout_ms`; 30s when omitted<br>idle subscription activity, including its PING probe: `idle_timeout_ms`; required |
| Driver limits | Redis closes a subscription whose unsent messages pass the server's client-output-buffer-limit for Pub/Sub clients, by default 32 MiB at once or 8 MiB held for 60 seconds; the messages it held are lost. |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms`<br>`STALLED PEER idle_timeout_ms` |

See the [REDIS PUBSUB capability and mirror reference](connector-capabilities.md#redis-pubsub-ingest).
<!-- connector-matrix:ingest-redis-pubsub:end -->

An ingestor names what it subscribes to with exactly one of `CHANNEL` and `PATTERN`.

`CHANNEL` takes a nonempty string literal of at most 1,024 UTF-8 bytes. Nervix preserves its case,
spaces and punctuation in both directions. For example, `CHANNEL 'Orders:EU/*'` subscribes to that
exact channel: the star is a literal character.

`PATTERN` subscribes to every channel a Redis glob pattern matches, through Redis's `PSUBSCRIBE`.
It takes a nonempty string literal of at most 1,024 UTF-8 bytes, which Nervix sends exactly as
written. Redis matches it byte by byte against the channel each message is published to: `*`
matches any run of bytes, `?` any one byte, `[...]` one byte of a set or range, `[^...]` one byte
outside it, and `\` makes the next byte literal. Redis accepts any text as a pattern, so a pattern
without these characters matches only the channel of that exact name. For example,
`PATTERN 'orders.*'` receives what is published to `orders.eu` and to `orders.us`, but not to
`returns.eu`. An emitter always publishes to one `CHANNEL`.

Every message exposes two typed metadata fields, both `STRING` and optional:

| Field | Value |
| --- | --- |
| `metadata.channel` | The channel the message was published to. For a `CHANNEL` subscription it is the subscribed channel. A pattern can match a channel whose name is not UTF-8 text, published by another client; that message's `metadata.channel` is null. |
| `metadata.pattern` | The pattern that matched the message. It is null for a `CHANNEL` subscription. |

For example, `SET channel = metadata.channel` records which channel delivered each message of a
`PATTERN 'orders.*'` subscription, and the same route's `WHERE channel = 'orders.eu'` then keeps
only that channel's messages. `ALTER REDIS PUBSUB INGESTOR ... SET CHANNEL '<channel>'` or
`SET PATTERN '<pattern>'` replaces the subscription, as a `SET FROM` with a complete body does, so
either moves an ingestor from a channel to a pattern or back; the ingestor then subscribes again
with the new body.

Redis Pub/Sub carries no transport headers, so `read_header` and `read_headers` are refused when
the ingestor is created.

Redis Pub/Sub has no retained backlog, so it cannot suspend honestly. A model alteration's entity
hold and a domain pause apply `ON QUIESCE` and keep the subscription open: `BUFFER` and `DROP`
both keep reading and keep the subscriber healthy. `BUFFER` retains payloads up to its byte bound,
then applies its declared `DROP OLDEST` or `DROP NEWEST` overflow policy; `DROP` discards every
payload during the hold. Discards count in `nervix_ingestor_quiesce_dropped_total`. Memory
pressure also keeps reading and sheds what arrives, as [Quiesce Modes](#quiesce-modes) describes.

An ownership handoff and a graceful shutdown do not consult `ON QUIESCE`. They stop intake by
suspending the ingestor, and suspending a Redis ingestor closes its subscription. A message published
from then until an instance subscribes again reaches no Nervix subscriber and is lost: after a
handoff, until the destination subscribes once the new schedule revision activates, and after a
failed fence or drain, until the former owner subscribes again. A payload intake had already taken
continues through its routes, while messages Redis had already sent that the ingestor had not read
are lost with the closed connection.

A `REDIS CLIENT` declares connection-pool bounds even when only ingestors reference it; see
[Database Client Connection Pools](database-client-pools.md). Each subscription owns a separate
connection, which the client's command-pool lifetimes, `pool_idle_timeout_ms` and
`pool_max_lifetime_ms`, never close. It resolves the `addr` hostname through the node's
asynchronous DNS resolver on initial subscribe and every resume after a disconnect; it does not
consume a pooled command connection. DNS and connection failures follow the ingestor's
[retry cadence](#retry-cadence); Redis Pub/Sub does not replay messages missed while disconnected.

The subscription and an emitter's command connections of one client reach the server the same way.
For `rediss://`, or `valkeys://`, TLS verifies the original hostname and negotiates only the
algorithms the cluster's [outward TLS policy](cryptography.md#outward-tls-policy) allows when the
connection opens. It trusts the host's trust store, or only the certificates in `tls_ca_file` when
the client sets it, and presents `tls_cert_file` with `tls_key_file` as its client certificate.
These files are read once, when the ingestor or the pool opens; one that cannot be read or used keeps
it from opening, and its transient error says what is wrong. A plaintext `redis://` or `valkey://`
address reads none of them. Without `tls_ca_file`, an ingestor reads the host's trust store once, when
it opens, and the pool reads it again for each command connection. A certificate added to the store or
withdrawn from it therefore counts from the next command connection on, and for a subscription from
the next time its ingestor starts. When part of the store cannot be read, such as an unreadable file
or a malformed certificate, Nervix logs a warning and trusts the certificates it could read.
`CREATE REDIS CLIENT` accepts an address with the driver's `#insecure` fragment, but no connection is
opened with it; the ingestor and the emitter each report the refusal as their transient error and
retry on their policy.

A Redis ingestor's client must set `max_message_size` and `idle_timeout_ms` in its `CONFIG`;
neither key has an implicit default, and a client used only by emitters needs neither.
`max_message_size` is the longest message the ingestor reads, in bytes as Redis sends it: the
channel, the pattern of a pattern subscription, the payload and Redis's framing, about 30 bytes plus
the channel's and pattern's lengths more than the payload. It is a positive whole number of bytes
that one allocation can hold. For example, choose `max_message_size = '1048576'` and
`idle_timeout_ms = '30000'` for messages of up to 1 MiB and a 30-second idle interval. Malformed
values are refused at CREATE CLIENT, including after template rendering, and the ingestor still
requires both keys when it opens.

The ingestor reads its subscription only while the host asks it for messages, one message at a
time, so it keeps no queue of its own: a message the host has not asked for yet waits in the
connection. While a message arrives, the ingestor holds at most `max_message_size` bytes of it and
one 8 KiB read. A longer message is read past and discarded as it arrives, never held whole. It does
not reach the codec and is not a decode rejection: the ingestor counts it in
`nervix_ingestor_oversized_payloads_total`, which `DESCRIBE INGESTOR` shows, and the next message
arrives on the same connection. Quiesced intake still applies its declared `BUFFER` overflow policy
or counts the messages `DROP` discards. Redis Pub/Sub still offers no replay or delivery
acknowledgement, so no buffer recovers messages missed during a disconnect.

Redis does not wait for a subscriber that stops reading. It keeps what it cannot send in the
subscriber's output buffer and closes the subscription once that passes its
`client-output-buffer-limit` for Pub/Sub clients, by default 32 MiB at once or 8 MiB held for 60
seconds. The messages it held are lost. The ingestor hands intake what it had already read, then
reports the closed subscription as a transient read failure and subscribes again on its retry
cadence. Since the ingestor reads only what the host asks for, a graph that falls behind leaves
the unread messages there. Where intake can fall that far behind its publishers, raise the server's
limit or expect that loss.

`idle_timeout_ms` is a positive whole number of schedulable milliseconds. The
subscription sends a same-connection `PING` after half that interval without activity and requires
activity within the remaining half. Activity means a complete Redis message or probe reply.
A probe that goes unanswered is a transient read failure visible in `DESCRIBE INGESTOR`, followed by
the existing reconnect backoff. A healthy idle connection stays subscribed. The interval counts only
while the host is reading: time the host spends with a batch, or holding intake, is not the
connection's silence. Neither `max_message_size` nor the quiesce byte bound includes kernel buffers.
Configure both bounds for the expected payload sizes.

#### Redis answers and outcomes

On its connection the ingestor logs in with `AUTH`, or with `HELLO` over RESP3, sends `SELECT` when
`addr` names a database other than 0, subscribes with `SUBSCRIBE` or `PSUBSCRIBE`, and later sends the
idle `PING`. Redis refuses any of them with an error reply: a prefix, such as `NOPERM`, then a text.
The ingestor classifies the three prefixes and the two `ERR` texts below as misconfigured. It reads
the declaration that also supplies the **External outcomes** row in the [Redis Pub/Sub ingest
table](connector-capabilities.md#redis-pubsub-ingest). Other replies are transient. The subscription
only receives records, so these failures describe its connection to Redis.

| What the subscription met | Shown as | `<failure>` |
| --- | --- | --- |
| `WRONGPASS`: a login whose user or password Redis does not accept | misconfigured | `"WRONGPASS": invalid username-password pair or user is disabled.` |
| `NOAUTH`: a client without a password, where Redis requires a login | misconfigured | `"NOAUTH": Authentication required.` |
| `NOPERM`: a command or a channel the user has no permission for | misconfigured | `NoPerm: No permissions to access a channel` |
| `ERR` with one of the two declared texts: a password sent to a server that has none | misconfigured | `ResponseError: AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?` |
| Any other reply, such as the `ERR` of a server that has no such database, `OOM` to a subscription while Redis holds its `maxmemory`, or `BUSY` while it runs a script | transient error | `ResponseError: DB index is out of range` |
| A connection that cannot be opened, that is lost, or that runs out of `connect_timeout_ms` or `idle_timeout_ms` | transient error | The connection's own cause |

`DESCRIBE INGESTOR` shows `misconfigured: <failure>` or `transient error: <failure>`. After a
transient failure the ingestor waits the next wait of its [retry cadence](#retry-cadence). After a
misconfigured one it starts at the node's `--connector-reconnect-initial-delay` and grows toward
`--connector-reconnect-max-delay` until an operator repairs the setup. The user it logs in as needs permission for `SUBSCRIBE` or
`PSUBSCRIBE` and its channel or pattern, for `PING`, and for `SELECT` when `addr` names a database
other than 0.

### MQTT

<!-- connector-matrix:ingest-mqtt-topic:start -->
```plexus,ignore
CREATE MQTT TOPIC INGESTOR <name>
  FROM <client> TOPIC 'devices/+/orders'
  [INSTANCES 2]
  (SESSION CLEAN | SESSION PERSISTENT)
  (QOS 0 | QOS 1 | QOS 2)
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | MQTT client |
| Locator and validation rule | TOPIC 'devices/+/orders' (mqtt_topic_filter) |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s (requires SESSION PERSISTENT and QOS 1 or 2)<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s (requires SESSION PERSISTENT and QOS 1 or 2) |
| Options in statement order | `INSTANCES 2` (positive count); optional; default 1<br>`SESSION CLEAN` (keyword choice); `SESSION PERSISTENT` (keyword choice); required<br>`QOS 0` (keyword choice); `QOS 1` (keyword choice); `QOS 2` (keyword choice); required |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | instances |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND (requires SESSION PERSISTENT and QOS 1 or 2)<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Refuses `PAUSE` elsewhere: A message that was read cannot go back to its sender. |
| Metadata | metadata.topic: STRING OPTIONAL<br>metadata.retain: BOOL OPTIONAL<br>metadata.qos: U8 OPTIONAL<br>metadata.duplicate: BOOL OPTIONAL<br>metadata.content_type: STRING OPTIONAL<br>metadata.response_topic: STRING OPTIONAL<br>metadata.correlation_data: BYTES OPTIONAL<br>metadata.message_expiry: U32 OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes after every intake of a mode that acknowledges; otherwise once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | broker_redelivered |
| Acknowledgement confirmation | written |
| External outcomes | `CONNACK ProtocolError`: misconfigured<br>`CONNACK UnsupportedProtocolVersion`: misconfigured<br>`CONNACK ClientIdentifierNotValid`: misconfigured<br>`CONNACK BadUserNamePassword`: misconfigured<br>`CONNACK NotAuthorized`: misconfigured<br>`CONNACK ServerUnavailable`: transient<br>`CONNACK ServerBusy`: transient<br>`CONNACK Banned`: misconfigured<br>`CONNACK BadAuthenticationMethod`: misconfigured<br>`CONNACK QuotaExceeded`: transient<br>`CONNACK ConnectionRateExceeded`: transient<br>`CONNACK shared subscriptions unavailable`: misconfigured<br>`135`: misconfigured<br>`151`: transient<br>`158`: misconfigured |
| Buffers | `receive_frame` (not measured, owned by connection): each raw MQTT frame, bounded by the Maximum Packet Size advertised at CONNECT: at most 268435460 bytes; when full, its peer, told this capacity, discards what does not fit instead of sending it<br>`decoded_packet` (not measured, owned by operation): one decoded incoming packet, whose publish is taken only for an active read: at most 1 packet per driver read; when full, holds back what fills it<br>`read_reply` (not measured, owned by operation): the ingestor read's single reply, with admitted topic, payload and headers: set by max_packet_size, 10240 bytes when omitted; when full, drops and counts what does not fit<br>`unanswered_outcomes` (holds no data in memory, owned by connection): QoS 1 and QoS 2 outcomes the broker can have in flight; the driver tracks these by MQTT packet identifier without retaining their payloads: set by the advertised Receive Maximum: 1 under ACK SEQUENTIAL, ACK PARALLEL MAX up to 65,535 under ACK PARALLEL, 65,535 under NO ACK; when full, holds back what fills it<br>`discarded_packet` (holds no data in memory, owned by connection): a deferred or in-progress size rejection retained across reads: at most 1 discard; when full, holds back what fills it<br>`acknowledgement_requests` (holds no data in memory, owned by connection): SUBSCRIBE, PUBACK and PUBREC requests for the connection: set by the Receive Maximum, or 1 under NO ACK; when full, holds back what fills it |
| Network waits | connection: name resolution, TCP, TLS and CONNECT: driver default, 5 s<br>SUBACK: unbounded<br>retire a refused or downgraded subscription, or a session its preceding input left with another subscription, before subscribing: driver default, 5 s<br>ordinary and oversized-discard acknowledgements written to the connection: client key `keep_alive_ms`; one interval of it, or of the broker's Server Keep Alive; 60 s when omitted<br>a silent connection: client key `keep_alive_ms`; while reads can progress, two intervals, pinging after the first; uses the broker's Server Keep Alive when supplied, otherwise 60 s when omitted. While a publish waits for a read request, pings continue and the driver waits for demand before judging a missing reply |
| Driver limits | The driver reads one packet at a time, accepts no incoming topic aliases and leaves the next publish unread between host reads. A read interrupted during the handoff can take the same reply on its next read.<br>Nervix keeps writing keep-alive pings and requested acknowledgements while a publish waits. A reply behind that publish can be read only when the host asks for it.<br>An oversized publish is acknowledged before the ingestor counts its size rejection. The raw packet bound is MQTT's protocol maximum, separate from max_packet_size.<br>MQTT flow control only limits in-flight QoS 1 and 2. The TCP receive window holds the broker back when the socket fills. The broker's queue and session policies determine whether unread publishes remain available, including best-effort QoS 0. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [MQTT TOPIC capability and mirror reference](connector-capabilities.md#mqtt-topic-ingest).
<!-- connector-matrix:ingest-mqtt-topic:end -->

#### MQTT broker and client

The topic filter is a string literal; see [External Names](#external-names) for the levels and
wildcards it may hold. The broker must support MQTT 5 shared subscriptions and permit the
subscription `$share/<domain>~<ingestor>/<filter>` at the declared QoS. Every instance joins that
group, including an ingestor with only one instance. Write just the filter in `TOPIC`: Nervix
adds the share group, and a filter cannot begin with a `$share` level of its own.

The client's `addr` names the broker by its scheme, host and port alone: `mqtt://` or `mqtts://`, a
host, and a nonzero port, such as `mqtt://broker.example.com:1883`. A connection reads nothing else
from it, so `CREATE MQTT CLIENT` refuses an address that leaves out its port or writes credentials,
a path, a query or a fragment. Credentials, the keep-alive and the admitted publish size are keys
of their own, and `CREATE MQTT CLIENT` refuses any key it does not declare:

| Key | What it sets |
| --- | --- |
| `addr` | The broker: `mqtt://` or `mqtts://`, a host and a nonzero port. Required. |
| `client_id` | The identity template every connection renders, at most 65,535 bytes, not empty and without NUL; see the identities below. Omitted, each connection uses its entity's default identity. |
| `username`, `password` | The credentials every `CONNECT` carries, each at most 65,535 bytes. MQTT 5 lets a client write either alone. `DESCRIBE CLIENT` and `SHOW CREATE CLIENT` redact the password. |
| `keep_alive_ms` | The keep-alive every `CONNECT` asks for: whole seconds from 1 s through 65,535 s, written in milliseconds. `60000` when omitted. |
| `max_packet_size` | The largest complete publish, in bytes, an ingestor admits; see the oversized publishes below. From 1 through 268,435,460, `10240` when omitted. Emitters do not read it. |
| `tls_ca_file`, `tls_cert_file`, `tls_key_file` | The TLS files of an `mqtts` connection, refused with `mqtt`. An `mqtts` client requires `tls_ca_file`, its only trust root, and writes the certificate and key together. |

Every `CONNECT` asks the broker for the client's `keep_alive_ms`. A broker that supplies a Server
Keep Alive replaces it for that connection. The connection sends a ping after one interval without
traffic. When it can read the stream, a second full interval without an answer ends the connection.
If a publish is waiting for the host, the connection keeps sending pings while later replies wait
behind that publish. One interval bounds each acknowledgement write. A broker-supplied zero
disables keep-alive and the acknowledgement-write deadline derived from it.

#### MQTT broker refusals

A broker answers every `CONNECT` with a `CONNACK` and the subscription with a `SUBACK`, and either
can refuse with an MQTT 5 reason code. The ingestor classifies the answers it declares, which also
supply the **External outcomes** row above and in the [MQTT TOPIC ingest
table](connector-capabilities.md#mqtt-topic-ingest). That row writes a `SUBACK` refusal as its
reason code alone, so the table below gives each code with the name `DESCRIBE INGESTOR` shows. Any
other refusal, and a connection that fails without an answer, is transient. The subscription only
receives publishes, so these answers describe its connection and its subscription, never a record.

| What the broker answered | Shown as | `<failure>` |
| --- | --- | --- |
| A `CONNACK` that refuses the client's setup: `ProtocolError` (130), `UnsupportedProtocolVersion` (132), `ClientIdentifierNotValid` (133), `BadUserNamePassword` (134), `NotAuthorized` (135), `Banned` (138) or `BadAuthenticationMethod` (140) | misconfigured | ``Connection refused, return code: `BadUserNamePassword` `` |
| A `CONNACK` whose Shared Subscription Available property says the broker has none | misconfigured | `the MQTT broker does not support shared subscriptions` |
| A `SUBACK` with `NotAuthorized` (135) or `SharedSubscriptionsNotSupported` (158) | misconfigured | `the MQTT broker refused the subscription: [NotAuthorized]` |
| A `CONNACK` that refuses for now: `ServerUnavailable` (136), `ServerBusy` (137), `QuotaExceeded` (151) or `ConnectionRateExceeded` (159) | transient error | ``Connection refused, return code: `ServerBusy` `` |
| A `SUBACK` with `QuotaExceeded` (151) | transient error | `the MQTT broker refused the subscription: [QuotaExceeded]` |
| Any other refusal, such as a `CONNACK` with `ImplementationSpecificError` (131) or a `SUBACK` with `Unspecified` (128) | transient error | The refusal, written the same way |
| A host that does not resolve; a connection that cannot be opened, fails its TLS handshake or is lost | transient error | The connection's own cause |

`DESCRIBE INGESTOR` shows `misconfigured: <failure>` or `transient error: <failure>`. After a
transient failure the ingestor waits the next wait of its [retry cadence](#retry-cadence). After a
misconfigured one it waits from `BACKOFF`, increasing up to the cadence's `MAX` until an operator repairs the
setup. The ingestor stays unready until it has a valid subscription, and after a refused
subscription its next attempt first retires the broker session, as [MQTT sessions and delivery
modes](#mqtt-sessions-and-delivery-modes) describes.

#### MQTT sessions and delivery modes

`SESSION CLEAN` starts a fresh broker session on every connection and retains no session after
disconnect. `SESSION PERSISTENT` resumes the broker session for the same client identity and
requests the maximum Session Expiry Interval (`0xFFFFFFFF`). The broker's accepted expiry,
offline-queue limits and eviction policy still govern retention. Plexus exposes no session-expiry
setting. An ingestor also accepts a retained broker session when a new owner connects without
local protocol state; the broker redelivers its unacknowledged QoS 1/2 publishes. Nervix keeps
delivery attempts and acknowledgements in memory; a persistent broker session does not persist
that local state. The [emitter's session recovery](emitters.md#mqtt) has a separate boundary.

`SESSION` and `QOS` are required, in that order before `MODE`. The legal combinations are:

| Session | QoS | Mode families | Quiesce choices |
| --- | --- | --- | --- |
| `CLEAN` | `0`, `1`, `2` | `NO ACK` | `BUFFER`, `DROP` |
| `PERSISTENT` | `0` | `NO ACK` | `BUFFER`, `DROP` |
| `PERSISTENT` | `1`, `2` | `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL` | `SUSPEND`, `BUFFER`, `DROP` |

Use the complete mode and quiesce bodies from the declaration above. `NO ACK` at QoS 1 or 2
still uses that QoS on the connection, but settles before graph processing; it has no in-flight
ACK window and never takes `MAX`. `SUSPEND` is valid with persistent QoS 1/2 even under `NO ACK`.

Delivery constraints:

- every statement writes its session, `SESSION CLEAN` or `SESSION PERSISTENT`, and then its quality
  of service, `QOS 0`, `QOS 1` or `QOS 2`, before `MODE`. Neither has a default, and `MODE` names
  only the acknowledgement: `NO ACK` or an `ACK` mode
- `NO ACK` has no in-flight ACK window, so it never accepts `MAX <n>`
- `ACK` modes require `SESSION PERSISTENT` at `QOS 1` or `QOS 2`. CREATE and ALTER refuse any other
  pairing, naming the session and quality of service the statement writes and underlining the
  mode, such as `MQTT TOPIC ingestors name MODE ACK SEQUENTIAL only with SESSION PERSISTENT and
  QOS 1 or 2; the statement writes SESSION CLEAN and QOS 1`. Completion after `MODE` offers only the
  modes the written session and quality of service keep, so any other pairing offers `NO ACK` alone
- `ACK PARALLEL MAX <n>` is the in-flight ACK window and `BATCH TIMEOUT` is the maximum partial-batch wait;
  a quiesce change or a stop that meets a partial batch takes in the publishes it gathered at once
  rather than after its batch timeout
- every `CONNECT` sets the Receive Maximum, the number of QoS 1 and 2 publishes that can wait
  on MQTT acknowledgements at once. It is 1 under `ACK SEQUENTIAL`, `MAX` up to 65,535 under
  `ACK PARALLEL`, and 65,535 under `NO ACK`. When the broker reaches this limit, it waits for
  acknowledgements before sending more QoS 1 or 2 publishes
- `INSTANCES <count>` controls Nervix consumer parallelism within the shared subscription group

A new subscription normally becomes ready when the broker grants the declared QoS. A broker can
send publishes before its answer. In that case the host reads them in order so the connection can
reach the answer, then checks the grant. For a lower grant, `DESCRIBE INGESTOR` names the requested
and granted levels. This applies to `NO ACK` too: its QoS still determines the broker's storage and redelivery
contract. An explicit subscription refusal also fails readiness, even when the broker keeps the
empty persistent session. After either refusal, the next attempt first retires that broker session
through a clean connection, unsubscription and session expiry zero. Cleanup failure keeps retirement pending, so a
retained subscription cannot turn the rejection into a successful resume. Suspension preserves that
pending retirement. Permission granted later permits a fresh subscription attempt. An accepted
persistent session keeps its original grant across reconnects; changing the filter or QoS retires
that session. Each start of a persistent instance (a domain `START`, a node start, a move or a
failover) subscribes once to its filter even when the broker kept its session, so a session the
broker kept without the subscription still delivers the filter. The ingestor keeps the broker’s answer and the publish order under the same rules as for a fresh subscription.
Reconnects within one start resume the session without subscribing again.

After connection setup completes, if a quiesce change cancels the wait for a subscription grant,
the ingestor retains that pending exchange and continues it on resume. Earlier connection waits
remain cancellable and release their resources; a replacement still keeps its retirement pending. It does not replace an unobserved `SUBACK`
with a fresh connection's retained-session answer or discard a session that was granted.
An unready setup stays unpolled during suspension and ends on terminal close. Established
subscriptions retain their ordinary disconnect and persistent-session resume behavior.

#### MQTT metadata and user properties

Each publish's packet supplies its metadata and headers:

- `metadata.topic` is the topic the broker delivered the publish on, with the levels a `+` or `#`
  matched written out. Route on it to tell apart what one wildcard filter receives
- `metadata.retain` is the retain flag its publisher wrote, because every subscription asks for
  Retain As Published; without that option a broker clears the flag on what it forwards. A broker
  sends a shared subscription nothing it retained before, so a publish reads `true` only when its
  publisher set the flag while the subscription existed
- `metadata.qos` is the quality of service of the delivered packet: the lower of what its publisher
  sent and the subscription's `QOS`
- `metadata.duplicate` is the packet's duplicate flag, which a broker sets when it delivers a
  publish again. A publish the ingestor reads again after rejecting it is the same packet and keeps
  the value it arrived with
- `metadata.content_type`, `metadata.response_topic`, `metadata.correlation_data` (`BYTES`) and
  `metadata.message_expiry` (`U32`, in seconds) are its MQTT 5 properties. Each is null where the
  publisher set none, while an empty string, empty bytes or a zero expiry stay values. A broker
  counts the expiry down while it holds the publish, so it reads the lifetime left when the broker
  sent it, not the interval the publisher wrote. `hex_encode(metadata.correlation_data)` or
  `bytes_to_utf8(metadata.correlation_data)` explicitly converts the correlation data for a string
  field
- `read_header` and `read_headers` read its MQTT 5 user properties, in the order the publisher wrote
  them with each repeat of a name in its place. A name matches only a name spelled the same, letter
  case included

An `ON QUIESCE BUFFER` retains a publish's metadata and user properties with its payload, and its
`MAX SIZE` counts the payload alone.

#### MQTT acknowledgement and keep-alive

In an `ACK` mode an ingestor acknowledges a batch once every `PUBACK` its QoS 1 publishes ask for,
and every `PUBREC` its QoS 2 publishes ask for, is written to the connection, within one keep-alive
interval. The broker answers a `PUBACK` with nothing, and a `PUBREC` with a `PUBREL` that the
connection completes with `PUBCOMP` on its own. Nothing is written for a publish the ingestor
rejects: it delivers that publish again from its own replay, ahead of anything the broker sends
next, on the mode's `RETRY POLICY`, and writes its one acknowledgement once the publish is
accepted.

While the host is busy with a batch, the connection leaves the next publish unread. In every mode,
it keeps writing scheduled pings and requested acknowledgements. MQTT sends broker packets in
order, so a ping reply behind the waiting publish stays unread until the host asks for that publish.
The driver does not treat such a delayed reply as a lost connection.

The broker's queue and session rules govern unread publishes. MQTT's Receive Maximum applies to
QoS 1 and 2. When the TCP receive window fills, the broker has to wait or apply its own queue
policy to further traffic. QoS 0 has no acknowledgement or delivery guarantee. For example, on
EMQX the message queue length and whether it stores QoS 0 are broker settings. Nervix does not drop
an admitted publish because the host is slow.

Under `NO ACK` the MQTT connection acknowledges QoS 1 or 2 when it reads the publish, before the
graph processes it. At QoS 2, once the connection writes `PUBREC` the broker releases the publish
with `PUBREL`. Nervix keeps local delivery attempts and acknowledgements in memory. A persistent
session can redeliver an unacknowledged publish when the ingestor reconnects.

Every MQTT connection advertises the full protocol framing limit of 268,435,460 bytes in its
`CONNECT`. Nervix separately admits complete publishes of at most the `max_packet_size` in
the client's `INGESTOR` block, measured in
bytes, 10,240 when omitted, including their topic, properties and framing, so the payload must
leave room for that overhead. It drops larger publishes locally, acknowledges them when their QoS
requires it, then counts them in `nervix_ingestor_oversized_payloads_total`, visible in
`DESCRIBE INGESTOR`. They never reach the codec and do not count as decode rejections. Releasing
their broker inflight slots lets a persistent session continue delivering ordinary messages even
after many oversized publishes; a broker told the smaller bound in `CONNECT` could instead keep a
larger publish in its inflight window and stall the session. Raw framing may therefore use
substantially more memory than an admitted publish; the two bounds are declared separately above.

Cancellation retains any discard acknowledgement and its original keep-alive deadline for the
next read. An ordinary partial batch ahead of a discard is returned and acknowledged first,
preserving MQTT acknowledgement order. The following read starts the discard acknowledgement's
deadline and reports its size exactly once after that acknowledgement has been written.

#### MQTT identities, suspension and retirement

Without a `client_id` in the client configuration, one instance connects as
`<domain>~<ingestor>`. Multiple instances connect as `<domain>~<ingestor>~<instance>`, with
zero-based instance indices. A `client_id` is a template: its `{{instance}}` placeholder, however
its braces are spaced, renders the zero-based index of the instance that connects, and an emitter
that shares the client connects as instance 0. Each instance must render an identity of its own, so
an ingestor with more than one instance names `{{instance}}` in its `client_id`. Instances whose
identities render alike never subscribe: each reports
`MQTT client_id '<identity>' is shared by <count> instances` as its transient error. An explicit
identity replaces the whole default, including its domain prefix: choose identities unique to each
live connection on the same broker, across domains too. Identities remain stable across node
ownership changes.

`DROP INGESTOR` releases the broker sessions, including after `STOP`. Nervix stops the ingestor,
opens a clean cleanup connection for each distinct identity, sends `UNSUBSCRIBE` for its filter,
and sends `DISCONNECT` with session expiry zero. Cleanup is best-effort: an unreachable broker is
reported and does not prevent the drop. Its retained state can remain until the broker expires it
or the operator clears it.

Changing the input with `ALTER MQTT TOPIC INGESTOR`, by `SET FROM ...` or by an operation such as
`SET TOPIC`, retires the preceding filter. A failure to clean up the preceding endpoint does not
prevent moving to a reachable new endpoint. A change that replaces the ingestor without rebuilding
its domain cleans, before the replacement starts, each session the replacement opens under another
broker, transport or client identity than the preceding input, and fails while that endpoint does not
answer. A change that rebuilds the domain, such as one that also creates a processor or that leaves
the ingestor with fewer instances, does not wait for that: each replacement instance cleans its
changed session itself before it first subscribes. Sessions whose broker, identity, filter, session
mode and QoS still match are retained, including across an instance-count change. Changing a filter
discards the retired filter's broker queue. Ordinary `STOP`, reconnect and ownership transfer retain
persistent broker sessions.

A node retires the preceding sessions only once the change can no longer be undone there. An
alteration that fails on a node keeps the preceding ingestor running there on its sessions, with
what the broker queued in them meanwhile. An alteration that keeps the broker and client identity
but changes the topic or QoS of a persistent session applies even when that session cannot be
cleaned while it applies: the replacement retires the session itself before it first subscribes,
once the broker answers, so it never reads what the broker queued for the preceding filter. The
same holds for every changed session of a change that rebuilds the domain: each node tries once, for
at most five seconds, to clean the preceding sessions, and a broker that does not answer delays the
change by no more than that. Its silence is then the transient error of each instance that must
retire its session first. The cluster records, with the alteration itself, which instances still
owe their sessions that retirement, so it outlives a `STOP` and `START` of the domain, a restart of
the node that runs the instance, a relocation or drain and a failover: whichever node runs the
instance next retires the session before it subscribes. An instance records through the cluster
that it retired its session and subscribes only once that record is committed, so no later start
retires a session it already subscribed in. A later alteration that changes the topic or QoS again
owes the retirement again; one that drops the ingestor or makes its session clean owes none.

`SUSPEND` is valid only with `SESSION PERSISTENT` at `QOS 1` or `QOS 2`. CREATE refuses any other
pairing with `MQTT ON QUIESCE SUSPEND requires SESSION PERSISTENT and QOS 1 or 2`, underlining
`SUSPEND`. An unsupported QoS number is refused with the supplied value and the accepted ingestor
levels, such as `MQTT QOS must be 0, 1 or 2, found 3`. Completion offers only the
session's valid quiesce choices.

`SUSPEND` disconnects while asking the broker to
retain the session; broker offline-queue bounds and session expiry limit what can return. If the
session expires, resume establishes a fresh session and the interim is lost. `BUFFER` and `DROP`
remain connected under any valid session declaration. In ACK modes, Nervix acknowledges a payload
when it is buffered or deliberately dropped, trading broker redelivery for the declared connected
behavior.

Each instance resolves the host of its client's `addr` through the node's asynchronous DNS
resolver whenever it connects: on its first subscription and on every resume after a lost
connection. It dials the answers in order within the client's five-second connect timeout, which
also covers TLS and the MQTT handshake. For `mqtts`, TLS verifies the configured host name. A name
that does not resolve is a connection failure, never a message rejection: the instance resumes
again on its [retry cadence](#retry-cadence). See
[DNS for MQTT](connector-contract.md#dns-for-mqtt).

### NATS

NATS has two ingestor entities, one for each way a NATS server hands out messages, and both read
through a `NATS CLIENT`. `NATS SUBJECT` subscribes to a subject through Core NATS as a member of a
queue group: the server hands each message to one member of the group as it arrives and retains
nothing, so the entity reads in `MODE NO ACK` and quiesces with `BUFFER` or `DROP`. `NATS STREAM`
reads a JetStream stream through a durable pull consumer: the stream stores what is published to
its subjects and keeps it for as long as its operator's retention policy and limits allow, and the
consumer keeps the position, so the entity acknowledges each delivery in `MODE ACK SEQUENTIAL` or
`MODE ACK PARALLEL` and can also quiesce with `SUSPEND`. A stream stores a Core publication to one
of its subjects as it stores a JetStream one, and a subscription receives a JetStream publication
to its subject as it receives a Core one, so either entity reads what either
[NATS emitter](emitters.md#nats) publishes to a subject it reads.

Every `NATS CLIENT` requires a positive `max_message_size` in its `CONFIG` block. It is the
maximum byte count of one incoming NATS protocol frame, including the protocol line, headers,
payload and terminators. The same cap applies during the handshake and after reconnecting, and no
announcement of the server changes it.

Each NATS server announces the largest message it accepts, its `max_payload`, 1 MiB unless its
operator set another. A server that announces more than the client's `max_message_size` is
refused. The refusal comes in the greeting of the first connection or of one that replaces a lost
connection, as after the server restarts with a larger limit, before the client logs in, or in an
update the server sends on an open connection. The ingestor using the client stops at once and
reports a client error naming both sizes: `client receive limit exceeded: the peer announced a
maximum message size of 8388608 bytes, configured maximum is 2097152 bytes`. It opens no further
connection and does not try again, and the refusal is no record's error: a `NATS STREAM`
ingestor's unacknowledged deliveries stay with its consumer. A server announcing exactly the
client's `max_message_size` is accepted, so `max_message_size = 1048576` works with a server at
its default. To resume, bring the client's `max_message_size` and the server's `max_payload` into
line, then restart the ingestor.

`max_payload` counts a message's headers and payload but not its protocol line, so a message within
the server's limit can still arrive as a frame above `max_message_size`. Allow room for those
protocol bytes when choosing a limit for a payload near the server's maximum. If an incoming frame
exceeds the cap, the driver closes the connection before reading the whole frame. The ingestor
stops and reports the required and configured sizes as a client error. To resume, correct the
server's traffic or the client configuration and restart the ingestor. A JetStream delivery that
fits this connection cap but exceeds `max_pull_bytes` still follows the STREAM delivery rule below.

<a id="nats-time-limits"></a>

A `NATS CLIENT` can also set `timeout_ms`, a time limit that two of the four NATS entities use. It
bounds the release of a `NATS STREAM` ingestor's pull, described below, and each write of a
[`NATS SUBJECT` emitter](emitters.md#nats). No wait of a `NATS SUBJECT` ingestor or a `NATS STREAM`
emitter ends at it, so those two refuse a client that sets it rather than ignore the limit. For
example, a `NATS SUBJECT` emitter can write through this client:

```plexus
CREATE NATS CLIENT orders_writer CONFIG {
  addr = 'nats://nats.example.net:4222', max_message_size = 1048576, timeout_ms = 2000
};
```

Creating a `NATS SUBJECT` ingestor that reads through `orders_writer` fails with
`NATS SUBJECT ingestor does not read client config key 'timeout_ms' in CONFIG`. `ALTER` is refused
in the same way when it moves such an entity to a client that sets the key, and when it adds the key
to a client such an entity already uses. Give the ingestor a client of its own without the key. A
second client opens no additional connection, because every NATS ingestor instance and emitter
connects by itself. `ALTER NATS CLIENT` cannot remove a key, so to take a limit away from an entity, move
the entity to another client with `SET CLIENT`.

Both ingestors preserve header order, including repeated names separated by other headers.
For headers `Trace=one`, `Route=blue`, `Trace=two` in that order, `read_header('Trace')`
returns `one` and `read_headers('Trace')` returns `['one', 'two']`. Names match exactly, so
`trace` is a different name. The tables call this model `ordered_repeats` with exact names.

<!-- connector-matrix:ingest-nats-subject:start -->
```plexus,ignore
CREATE NATS SUBJECT INGESTOR <name>
  FROM <client> SUBJECT 'orders.created'
  (QUEUE GROUP 'workers')
  (INSTANCES 2)
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | NATS client |
| Locator and validation rule | SUBJECT 'orders.created' (nats_subject) |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | `QUEUE GROUP 'workers'` (string literal checked by nats_queue_group); required<br>`INSTANCES 2` (positive count); required |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | instances |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: The server pushes every message and keeps none. |
| Metadata | metadata.subject: STRING OPTIONAL<br>metadata.reply: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Subscription to`: misconfigured |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`receive_queue` (not measured, owned by consumer): messages the subscription holds ahead of the host: driver default, 65,536 messages; when full, drops what does not fit without counting it |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>the subscription's flush: unbounded<br>a silent connection: driver default, a ping every 60 s; the connection ends after 2 go unanswered |
| Driver limits | A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [NATS SUBJECT capability and mirror reference](connector-capabilities.md#nats-subject-ingest).
<!-- connector-matrix:ingest-nats-subject:end -->

`SUBJECT` and `QUEUE GROUP` are string literals Nervix subscribes with exactly as written, letter
case included, within the [external name rules](#external-names). A subscription subject may use
the NATS wildcards as whole tokens: `SUBJECT 'orders.*.EU'` matches one token in the middle, and
`SUBJECT 'orders.>'` every remaining token, so `>` comes last. `metadata.subject` is the concrete
subject of the delivered message, including when the subscription uses a wildcard.
`metadata.reply` is its reply subject, or `NULL` when absent. Both have type `STRING`.

`NATS SUBJECT` ingestors use Core NATS queue subscriptions. `QUEUE GROUP` and `INSTANCES`
are mandatory. `INSTANCES <n>` creates that many queue-group members across the cluster; use
`INSTANCES 1` for one member. Every member subscribes to the same subject and queue group, and
Core NATS chooses the member that receives each message. A subject has no partitions, so there is
no partition form of `INSTANCES` here; see [Instancing](#instancing).

The NATS client accepts one optional authentication key: `token`, `nkey_seed` for a user NKey
seed, or `credentials_file` for a NATS user credentials file containing its JWT and signing seed.
These three keys are mutually exclusive; `CREATE NATS CLIENT` refuses any pair before connecting.
Mount a resource containing a credentials file and write its resolved path, such as
`credentials_file = '{{identity}}/user.creds'`. All three keys are confidential in public
inspection. URL user information remains delegated to the NATS driver.

Ingestors and emitters use the same authentication and TLS options. A `tls://` address requires
TLS on every connection the client makes, reconnections and servers the cluster announces
included, whichever direction it serves; a `nats://` address uses TLS only when the server
announces that it requires it. The client verifies the server's certificate against the
platform's native roots, or only against `tls_ca_file` when it is set, and presents
`tls_cert_file` with `tls_key_file` as its client certificate.
An unreadable or malformed credentials file is a configuration failure. A server that refuses the
client's login answers `Authorization Violation`, which makes every NATS ingestor and emitter of the
client misconfigured: `DESCRIBE INGESTOR` shows `misconfigured: NATS answered: Authorization
Violation`, and the instance waits from the initial delay of its [retry cadence](#retry-cadence),
increasing to the maximum between attempts until an operator repairs the client's identity. A
server that lets the client log in can still refuse its user a
subject or a JetStream request; it answers that only with a notice that names the subject, and
each ingestor shows the notice as misconfigured too, as described below. Nervix does not create
accounts or users on the broker.

Core NATS retains no backlog, so `SUSPEND` is unavailable to `NATS SUBJECT`. A quiesced surviving
instance remains a member of its queue group and keeps receiving its share; that share is buffered
or discarded rather than shifted to other members. When an `ALTER` lowers `INSTANCES`, departing
instances disable quiesce buffering and cleanly drain (`UNSUB` + flush) before surviving instances
pause so the NATS server shifts arriving messages to the surviving queue-group members.

A server that refuses the client's user the subscription delivers nothing to it and says so in a
notice of its own. The notice ends the subscription once the messages received before it were
read: `DESCRIBE INGESTOR` shows `misconfigured: NATS answered: Permissions Violation for
Subscription to "<subject>" using queue "<queue group>"`, and the instance subscribes again on
its growing [retry cadence](#retry-cadence), starting at the initial delay.

A lost connection to the server ends the instance's subscription, and so does a server that stops
answering the client's pings, once two of them go unanswered. Messages the client received before
the loss are still delivered. `DESCRIBE INGESTOR` shows the loss as its transient error,
`NATS connection lost`, and then each failed attempt to connect and subscribe again, such as
`failed to connect NATS client`, with the delay before the next attempt as its reconnect backoff.
The instance connects and subscribes again on its [retry cadence](#retry-cadence), the node's
reconnect policy. An instance that cannot connect when the ingestor starts does not fail the start;
it reports the failure and tries again on the same cadence. Once the instance has subscribed again,
`DESCRIBE INGESTOR` shows `ready: true`, while the last transient error and its backoff stay until
the instance takes in its next message, which also returns the wait to its start. Core NATS retains
nothing for a subscription that is not connected, so messages published while the instance
reconnects never reach it.

<!-- connector-matrix:ingest-nats-stream:start -->
```plexus,ignore
CREATE NATS STREAM INGESTOR <name>
  FROM <client> STREAM 'orders'
  (CONSUMER 'nervix')
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | NATS client |
| Locator and validation rule | STREAM 'orders' (nats_stream) |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `CONSUMER 'nervix'` (string literal checked by nats_consumer); required |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: each returned delivery has been negatively acknowledged and answered by the server, and no pull request remains outstanding while paused. |
| Metadata | metadata.subject: STRING OPTIONAL<br>metadata.reply: STRING OPTIONAL<br>metadata.stream: STRING OPTIONAL<br>metadata.consumer: STRING OPTIONAL<br>metadata.sequence: U64 OPTIONAL<br>metadata.timestamp: DATETIME OPTIONAL<br>metadata.delivered: U64 OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | broker_redelivered |
| Acknowledgement confirmation | answered |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Publish to`: misconfigured<br>`text containing Permissions Violation for Subscription to`: misconfigured<br>`10059`: misconfigured<br>`10014`: misconfigured |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`pulled_messages` (not measured, owned by operation): deliveries a pull request brought ahead of the host, including the original subject, acknowledgement subject, serialized headers and payload: set by max_pull_bytes; when full, holds back what fills it<br>`pulled_messages` (not measured, owned by operation): the pull's inbox subscription, which holds one request's deliveries and two completion statuses: set by ACK PARALLEL MAX plus 2, 3 under ACK SEQUENTIAL; when full, holds back what fills it |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>the consumer lookup: driver default, 5 s request timeout<br>the answer to an acknowledgement, negative acknowledgement or terminal acknowledgement: driver default, 10 s request timeout<br>a pull request, and a silent connection: driver default, a ping every 60 s; the connection ends after 2 go unanswered<br>queueing the inbox drain on a live connection during release: `timeout_ms`; unbounded when omitted<br>taking deliveries until the driver closes the inbox during release: `timeout_ms`; unbounded when omitted<br>queueing negative acknowledgements on a live connection during release: `timeout_ms`; unbounded when omitted<br>flushing the negative acknowledgements to the socket during release: `timeout_ms`; unbounded when omitted |
| Driver limits | A pull request asks for at most the consumer's MaxRequestBatch and waits at most its MaxRequestExpires, where its operator set them.<br>The consumer's MaxRequestMaxBytes must be at least max_pull_bytes when it is set.<br>The driver holds at most 2^61 - 1 messages on a 64-bit node, including two completion statuses, so a pull request asks for at most 2^61 - 3 deliveries.<br>The release waits share one timeout_ms if set. Loss of the original connection also ends the release.<br>A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |

See the [NATS STREAM capability and mirror reference](connector-capabilities.md#nats-stream-ingest).
<!-- connector-matrix:ingest-nats-stream:end -->

`NATS STREAM` reads a JetStream stream through one durable pull consumer of it, and both belong to
an operator: Nervix creates neither. `STREAM` and `CONSUMER` are string literals Nervix names
exactly as written within the [external name rules](#external-names). This entity runs one instance
and accepts no `INSTANCES` clause.

Set a positive `max_pull_bytes` in the client’s `INGESTOR` block. A STREAM ingestor requires
this key. A SUBJECT ingestor refuses a client whose INGESTOR block contains it.

```plexus
CREATE NATS CLIENT orders_reader CONFIG { addr = 'nats://nats.example.net:4222', max_message_size = 1048576 }
  INGESTOR { max_pull_bytes = 65536 };
```

After connecting and before pulling messages, the instance looks up the named consumer on the
configured stream. A pull consumer sends messages when the instance asks for them. It must use
explicit acknowledgements so that the server tracks each message's confirmation. If the consumer
sets a `MaxRequestMaxBytes` below the client's `max_pull_bytes`, Nervix reports a
misconfiguration with both values.

A missing stream (JetStream code `10059`) or consumer (`10014`) is reported by name, for example
`misconfigured: NATS consumer 'nervix' does not exist`. If the server denies the lookup, Nervix
reports `misconfigured: access to NATS consumer 'nervix' was refused` with the server's notice. A
push consumer, which delivers to a subject of its own, is also misconfigured, as is a consumer
with a different acknowledgement policy. The instance tries those checks again from `BACKOFF`,
increasing to its `RETRY POLICY`'s `MAX` while the setup issue lasts. If the lookup gets no answer,
for example because the connection drops, Nervix treats it as transient and retries on its normal cadence.
The instance stays unready and makes no pull request until the check succeeds.

A refused pull request, acknowledgement or subscription to the inbox the deliveries arrive on
ends the instance's pull as misconfigured, after the deliveries it already received were read.

The instance pulls its deliveries. One pull request at a time asks for as many deliveries as the
delivery mode lets wait on their acknowledgement, one under `ACK SEQUENTIAL` and `MAX` under
`ACK PARALLEL`, and at most the consumer's `MaxRequestBatch` where its operator set one. A request
also ends when it reaches `max_pull_bytes`. JetStream counts the original subject,
acknowledgement subject, serialized headers and payload toward those bytes. This means a
payload needs room for its addressing and headers as well. The inbox has room for all the
deliveries from one request, alongside the server's completion status. A pull
request waits without expiry, or for the consumer's `MaxRequestExpires` where its operator set one,
after which the next request asks again. A delivery is acknowledged once every route and error
delivery its records unfolded into has completed, and the acknowledgement is a request the server
answers once it recorded it. A delivery the ingestor rejects, because its `ACK TIMEOUT` passed or a
record of it failed, is negatively acknowledged, so the consumer delivers it again at once and the
ingestor reads it again on its `RETRY POLICY`. Where the consumer's operator set a `MaxDeliver`, it
bounds how often the consumer delivers a message, and JetStream stops delivering one that reached
it.

With a `RATE LIMIT … PAUSE` clause (counting or measured with `OF …`), the ingestor always pulls
what its delivery mode asks for and judges each delivery in order. At the first delivery a `PAUSE`
clause refuses, the batch stops: deliveries before it enter the graph and settle independently,
while that delivery and every later delivery of the batch are negatively acknowledged back to
JetStream (`-NAK`), waiting for the server's answer to each. If a pull request was still open on
the inbox (for example after `BATCH TIMEOUT` returned a partial batch), Nervix retires that inbox
and opens a fresh one before waiting, negatively acknowledging any in-transit deliveries as well,
so nothing arrives during the pause and the consumer holds no waiting pull request. Returning a
delivery for `PAUSE` reports no failure, is not paced by `RETRY POLICY`, and is counted in
`nervix_ingestor_rate_limit_returned_total`. Each return is still one delivery toward the
consumer's `MaxDeliver` where its operator set one, and JetStream stops delivering a message that
reaches that limit; an operator who sets `MaxDeliver` should choose `ACK SEQUENTIAL` (where each
pause returns at most one delivery, and each message is returned at most once per pause) or a small
`ACK PARALLEL MAX` (where a pause behind an accepted prefix can return up to `n - 1` deliveries, or
all `n` if the first delivery is refused). If another consumer shares the same durable JetStream
consumer, it can receive a returned delivery.

When JetStream says the next message would exceed the bytes remaining in a pull, Nervix asks
for one message by itself. A message that fits the configured limit follows its normal route.
For a message that exceeds the limit, the driver reads and discards the body in pieces. Nervix
asks JetStream to stop delivering that message and counts it in
`nervix_ingestor_oversized_payloads_total`. The permanent error, with the stream sequence, size
and limit, never became a row, so no error arm handles it: Nervix always reports it as a `LIMIT`
failure. The next message can then arrive.

`SUSPEND` lets the instance's pull go: the instance unsubscribes the inbox its pull requests
deliver to, so the consumer delivers nothing to it while it is suspended. What is published
meanwhile waits in the stream for the consumer, unless the stream's own limits, such as a maximum
age, discard it first. During suspension or close, Nervix asks JetStream to make each delivery
already waiting in the inbox eligible for immediate redelivery. The client's optional `timeout_ms`
covers the entire release, from unsubscribing the inbox to writing the requests that return its
deliveries. A lost connection ends the release too. If the deadline expires, Nervix reports which
operation timed out and lets the stop or suspension continue. JetStream makes deliveries that
remain unacknowledged eligible again after its `AckWait`, subject to its retention and delivery limits.

Under `BUFFER` and `DROP` the instance keeps pulling while it is quiesced and acknowledges each
delivery once the host buffered or dropped it, as every acknowledged ingestor does in those modes.

The consumer's position is the stream's: an instance that resumes, on its own node or on another one
after its owner stopped, continues after the last delivery it acknowledged. A delivery an instance
received and had not acknowledged when its connection was lost is delivered again once the
consumer's `AckWait` passes. A delivery carries the headers it was published with; its stream and
consumer identity, stream sequence, timestamp and delivery count are exposed as typed metadata.
Stream messages expose `metadata.subject` and `metadata.reply` as well as `metadata.stream` and
`metadata.consumer` (`STRING`), `metadata.sequence` and `metadata.delivered` (`U64`), and
`metadata.timestamp` (`DATETIME`). The sequence is the stream sequence; the delivery count is the
number of attempts to deliver this message. The timestamp is when the server accepted the
publication and can supply `TIMESTAMP AT metadata.timestamp`. A stream delivery's reply subject
is the server's `$JS.ACK` acknowledgement subject.
Delivery metadata is decoded only where a program reads it. A malformed requested field, a
nonpositive sequence or delivery count, or a timestamp outside Nervix's signed Unix-nanosecond
range refuses that row through the ingestor's own error arms, after `FILTER WHERE` and before
event-time selection; none becomes a null or a zero. Unread metadata does not change settlement
through the delivery's opaque acknowledgement subject. Buffering retains each field's typed value or
failure.

A lost connection ends the instance's pull as it ends a `NATS SUBJECT` instance's subscription, and
`DESCRIBE INGESTOR` shows it as the transient error `NATS connection lost` until the instance has
connected, looked the consumer up and pulled again on its `RETRY POLICY`.

`ALTER NATS STREAM INGESTOR` changes one part of the stored body in place, as
[Altering Ingestors](#altering-ingestors) describes: `SET STREAM '<stream>'`,
`SET CONSUMER '<consumer>'` and `SET MODE` write the parts this entity declares, beside `SET CLIENT`
and `SET QUIESCE`. A position belongs to its consumer, so after `SET STREAM` or `SET CONSUMER` the
ingestor continues from the position of the consumer it now names, and the consumer it left keeps
its own position, with everything published to its stream since pending for it.

### ZeroMQ

<!-- connector-matrix:ingest-zeromq-pull:start -->
```plexus,ignore
CREATE ZEROMQ PULL INGESTOR <name>
  FROM <client>
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | ZEROMQ client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: The PULL listener receives payload frames and the PUSH socket sends them; neither has a broker acknowledgement or header map. |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: A message that was read cannot go back to its sender. |
| Metadata | Not offered: The driver exposes no peer identity on receive. Only frame 0 is ingested, with no broker position or typed transport metadata namespace. |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |
| Buffers | `connections` (holds no data in memory, owned by connector instance): connections a listening socket holds from the peers that connect to it, each counted from its accept, handshake included, until it closes; one beyond the ceiling is accepted and closed at once, and one that has not completed its handshake within handshake_timeout_ms is closed then: set by max_connections; when full, immediately refuses the request for its sender to retry<br>`receive_frame` (not measured, owned by connection): the message a peer is sending, every frame of it with the driver's handle for each frame, per connection, across at most max_connections connections of a listening socket or the one connection of a connecting socket: set by max_message_size per frame; when exceeded, closes only that peer's session |
| Network waits | connecting, retried without limit: unbounded<br>the ZMTP handshake of a connecting socket: unbounded<br>the ZMTP handshake of a peer a listening socket accepted: `handshake_timeout_ms`; required<br>accepting again after an accept failed for a reason of the listening socket's own, such as running out of file descriptors: node setting `--listener-accept-retry-delay`; at the bound, accepts again<br>receiving the next message: unbounded |
| Driver limits | The driver has no heartbeat.<br>The driver retries a refused connection by itself, without limit and with no setting to turn it off: about 1.4 s after the first refusal, then at most about 5.4 s apart. Any other failure to connect ends the attempt.<br>A listening socket notices that a peer closed its connection while the ingestor reads, and only then frees the connection's place. |
| Stalled-peer checks | `STALLED PEER handshake_timeout_ms` |

See the [ZEROMQ PULL capability and mirror reference](connector-capabilities.md#zeromq-pull-ingest).
<!-- connector-matrix:ingest-zeromq-pull:end -->

The ingestor is a PULL socket on the client's `addr`, a `tcp://<host>:<port>` or `ipc://<path>`
endpoint. With `bind = 'true'` the socket binds that address and pushing peers connect to it;
with `bind = 'false'`, or when `bind` is omitted, it connects to a peer bound there. `bind`
accepts only `true` or `false`, ignoring letter case; any other value is refused at `CREATE CLIENT`.
`CREATE CLIENT` also checks `addr` with the socket driver's TCP/IPC endpoint parser before storing
the configuration. Rendered address templates pass that same check before commit; it opens no
socket and performs no name lookup. For a TCP hostname, the ZeroMQ driver's connection uses the
system resolver, not the node's configured resolver; see [Name Resolution](name-resolution.md#residual-resolution).
Every value of the client's `CONFIG` can name its pinned `MOUNT`. The ingestor's plan resolves
those values and keeps the mount for as long as the ingestor runs; see
[Client Config Mounts](resources.md#client-config-mounts). A node that cannot provide the mount or
render its values cannot start the ingestor, and `DESCRIBE INGESTOR` shows that failure as its
transient error, naming the entry or the resource. A refusal during pre-commit validation is
returned by `CREATE CLIENT` instead.

Each received message contributes only frame 0 as the payload. Additional multipart frames are
discarded; a message with no frames is skipped. A present but empty first frame is still a payload
and follows the configured codec and the routes' error arms. ZeroMQ supplies neither transport
headers nor peer identity or a position to acknowledge.

Every `ZEROMQ` client sets `max_message_size`, the largest message, in bytes, that its sockets
admit from a peer. The key has no default, and `CREATE CLIENT` refuses a client without it, a
value that is not a positive whole number, or a value above 9223372036854775807, the most one
allocation can hold. A message counts the bytes of all of its frames, the discarded ones included,
plus 32 bytes for each frame, the handle the driver keeps for it, so a peer cannot grow a message
without bound by sending empty frames. The socket decodes a message's frames one after another, so
a message of thousands of frames, all of them in one read, is read like any other. Each frame of
the opening handshake, a peer's `READY` command included, counts the same way on its own. A ZMTP frame begins with its length, and the
socket checks that length before it reserves any room for the frame: a peer that announces a frame
taking its message past `max_message_size` loses its connection, and nothing of that message
reaches the ingestor. The socket keeps reading its other peers, and the ingestor reports no error.
A PUSH peer usually reconnects and sends the same message again, so a message above the limit
never gets in until the client's `max_message_size` grows. Each connected peer holds at most one
such message at a time.

A listening client, one with `bind = 'true'`, also sets `max_connections`, the most connections
its socket holds from the peers that connect to it. The key has no default: `CREATE CLIENT` refuses
a listening client without it or with a value that is not a positive whole number, and refuses the
key on a connecting client, which opens its one connection itself. A connection counts from the
moment the socket accepts it, its handshake included, until it closes. One more is accepted and
closed at once, before the socket sends it anything, and the driver logs the peer's address and the
limit at debug level; the peers already connected keep delivering. A ZeroMQ peer connects again by
itself, libzmq every 100 ms by default, so a refused peer gets in once a place frees. A peer that
closes its connection gives its place back as soon as the socket notices, which it does while the
ingestor reads. The socket therefore holds at most `max_connections` messages of
`max_message_size` bytes, as the **Buffers** row above declares.

A listening client also sets `handshake_timeout_ms`, the time each peer has, from the moment the
socket accepts its connection, to complete its ZMTP handshake: its greeting and its `READY`
command. The key has no default: `CREATE CLIENT` refuses a listening client without it or with a
value that is not a positive whole number of milliseconds, and refuses the key on a connecting
client, which accepts no peer. A peer that has not completed its handshake by then, such as a port
scanner, a health check that only opens the port or a hung process, has its connection closed,
which gives its place back, and the driver logs the peer's address and the timeout at debug level.
The ingestor keeps reading its other peers meanwhile. Without the bound, a few programs that
connect and say nothing would hold every place, and every real peer would be closed at once.

When an accept fails for a reason of the listening socket's own, such as the process running out of
file descriptors, the socket waits the node's `--listener-accept-retry-delay`, the pause every
listener of the node takes, before it accepts again. An accept that failed because of the arriving
connection alone, a peer that reset its connection before the socket took it, is retried at once.

The ingestor reads no other deadline key: a `ZEROMQ` client's `timeout_ms` and `connect_timeout_ms`
bound only an emitter's waits. A connecting socket connects when the ingestor starts. The driver
retries a refused connection on its own, without limit, about 1.4 s after the first refusal and
then at most about 5.4 s apart, as its driver limits declare, and waits for the peer's ZMTP
handshake without a deadline. Until a peer accepts, `DESCRIBE INGESTOR` shows the ingestor not
ready, and the refused attempts are not reported as a transient error. Any other failure to bind or connect, such as
another socket holding the address or a host name that does not resolve, is the ingestor's
transient error. The ingestor then opens a new socket on its [retry cadence](#retry-cadence), the
node's reconnect policy. A stop or a quiesce change ends a connection attempt that is still waiting.

A ZeroMQ peer answers nothing, and the ingestor declares that as its **External outcomes** in the
table above. No answer refuses a message or reports a misconfiguration, so every bind, connect or
receive failure the ingestor reports is its transient error, and `DESCRIBE INGESTOR` never shows
the ingestor as misconfigured because of its peer. A payload the codec refuses is the ingestor's own
decode rejection, never an answer of the peer. The address locates a peer socket rather than a
queue or topic, so the ingestor looks nothing up before it reads; see [Verification of provisioned
entities](connector-contract.md#verification-of-provisioned-entities).

The driver has no heartbeat and never reconnects. A bound socket accepts every peer that connects,
including one that reconnects after its connection ended. When several peers push to it, the driver
can leave a message one of them already delivered unread until some peer sends again. A connecting
socket keeps the one
connection it made: when the peer closes it or goes away, the driver reports nothing and does not
connect again, so the ingestor stays ready and receives nothing more until it is started again by
an alteration, a move to another node or a restart of its node. Where a peer can restart, bind the
ingestor's socket and let the pushing peers connect to it. The driver also understands no ZMTP
command after the handshake, so it closes the connection of a peer that sends one, a heartbeat or a
second `READY`, at the first one; leave heartbeats off on the peers. It closes the connection of a
peer whose command it cannot parse the same way, such as an empty command or one whose property
claims more bytes than its frame holds, during the handshake too. The socket keeps reading its
other peers, and the ingestor reports no error. A message still in a connection when it ends is
lost.

`SUSPEND` keeps the socket open but unread, so transport buffers fill and the peer's own
high-water-mark policy determines whether sends queue, block, or drop. Buffered transport data is
read on resume. `BUFFER` and `DROP` keep reading locally.

### Syslog

<!-- connector-matrix:ingest-syslog-listener:start -->
```plexus,ignore
CREATE SYSLOG LISTENER INGESTOR <name>
  FROM <client>
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | SYSLOG client |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | No entity-specific options. |
| Headers | Not offered: A listener admits UDP datagrams or framed TCP/TLS input and exposes its peer socket address, IP without its port, transport and optional verified TLS client subject; a collector writes encoded syslog records. Syslog fields belong to the wire schema rather than a transport header map. |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: A message that was read cannot go back to its sender. |
| Metadata | metadata.peer_addr: STRING OPTIONAL<br>metadata.transport: STRING OPTIONAL<br>metadata.tls_peer: STRING OPTIONAL<br>metadata.remote_ip: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | yes |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |
| Buffers | `datagrams` (measured by itself, owned by connector instance): UDP datagrams admitted after a fixed 65,535-byte receive scratch buffer: set by max_message_size per frame, 131072 bytes when omitted; when full, drops and counts what does not fit<br>`connections` (holds no data in memory, owned by connector instance): TCP and TLS connections the listener holds; one beyond the ceiling is accepted and closed at once: set by max_connections; when full, immediately refuses the request for its sender to retry<br>`frame_assembly` (measured by itself, owned by connection): TCP and TLS frame assembly (max_message_size + 11 bytes per connection, across at most max_connections connections): set by max_message_size, 131072 bytes when omitted; when exceeded, closes only that peer's session<br>`completed_frames` (measured by itself, owned by connector instance): completed TCP and TLS frames waiting for the intake queue (one frame per connection, at most max_message_size bytes, across at most max_connections connections): set by max_message_size per frame, 131072 bytes when omitted; when full, holds back what fills it<br>`completed_frames` (measured by itself, owned by connector instance): frames read from TCP and TLS connections: set by node setting `--syslog-intake-queue-capacity`; when full, holds back what fills it |
| Network waits | the TLS handshake of an accepted connection: `connect_timeout_ms`; 30s when omitted<br>reading a connection: `idle_timeout_ms`; unbounded when omitted |
| Driver limits | Datagrams wait in the kernel's UDP receive buffer, which drops what does not fit. |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms`<br>`STALLED PEER idle_timeout_ms` |

See the [SYSLOG LISTENER capability and mirror reference](connector-capabilities.md#syslog-listener-ingest).
<!-- connector-matrix:ingest-syslog-listener:end -->

The client binds a UDP, TCP, or TLS listener. UDP treats one datagram as one message; TCP detects
RFC 6587 octet-counted or LF-terminated framing per frame unless the client selects one with
`framing`; TLS uses RFC 5425 octet counting.
Messages expose optional `STRING` fields `metadata.peer_addr`, `metadata.transport` (`udp`, `tcp`
or `tls`) and `metadata.tls_peer` (the verified TLS client certificate's subject, null without a
verified client identity). Routes may select a transport in `WHERE` and assign these values to
schema fields; quiesce buffering retains the complete row. The ingestor takes no `INSTANCES` clause
and has no application acknowledgment. Every live cluster node runs the listener; it is independent
of the leader and restarts or joins with its owning node. See [Syslog](syslog.md) for the client keys,
cluster lifecycle, framing, TLS, limits, and failure semantics.
A client key the listener does not read, a host name in its `addr` or a TLS client without a server
identity refuses the statement that binds the client. A TLS file that holds no usable certificate or
key fails listener startup with the file and its underlying cause. A frame or connection failure
keeps its cause in the ingestor
diagnostic. These failures do not acknowledge a message; Syslog has no application ACK.

### SQS

<!-- connector-matrix:ingest-sqs-queue:start -->
```plexus,ignore
CREATE SQS QUEUE INGESTOR <name>
  FROM <client> QUEUE 'orders'
  [INSTANCES 2]
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | SQS client |
| Locator and validation rule | QUEUE 'orders' (sqs_queue) |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 10 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |
| Options in statement order | `INSTANCES 2` (positive count); optional; default 1 |
| Headers | `read_header`, `read_headers`; `last_wins`, exact names: one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |
| Connector events | None declared. |
| Instancing | instances |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: every returned message has been made visible again at once via ChangeMessageVisibilityBatch (up to ten per request) once the queue service answered, with no receive outstanding during the pause. |
| Metadata | metadata.message_id: STRING OPTIONAL<br>metadata.sent_at: DATETIME OPTIONAL<br>metadata.receive_count: U32 OPTIONAL<br>metadata.first_received_at: DATETIME OPTIONAL<br>metadata.group_id: STRING OPTIONAL<br>metadata.deduplication_id: STRING OPTIONAL<br>metadata.sequence_number: STRING OPTIONAL<br>metadata.sender_id: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | broker_redelivered |
| Acknowledgement confirmation | answered |
| External outcomes | `AccessDenied`: misconfigured<br>`AccessDeniedException`: misconfigured<br>`AWS.SimpleQueueService.NonExistentQueue`: misconfigured<br>`QueueDoesNotExist`: misconfigured<br>`KMS.AccessDeniedException`: misconfigured<br>`KmsAccessDenied`: misconfigured<br>`KMS.DisabledException`: misconfigured<br>`KmsDisabled`: misconfigured<br>`KMS.InvalidKeyUsageException`: misconfigured<br>`KmsInvalidKeyUsage`: misconfigured<br>`KMS.NotFoundException`: misconfigured<br>`KmsNotFound`: misconfigured<br>`KMS.OptInRequired`: misconfigured<br>`KmsOptInRequired`: misconfigured<br>`InvalidSecurity`: misconfigured<br>`InvalidClientTokenId`: misconfigured<br>`SignatureDoesNotMatch`: misconfigured<br>`UnrecognizedClientException`: misconfigured<br>`MissingAuthenticationToken`: misconfigured<br>`IncompleteSignature`: misconfigured<br>`ExpiredToken`: misconfigured<br>`RequestThrottled`: transient<br>`KMS.ThrottlingException`: transient<br>`KmsThrottled`: transient<br>`KMS.InvalidStateException`: transient<br>`KmsInvalidState`: transient<br>`RequestExpired`: transient<br>`OverLimit`: transient |
| Buffers | `receive_response` (not measured, owned by operation): one ReceiveMessage response, which the SDK reads whole before it is parsed; the service sends at most the messages it asks for, each at most 1 MiB: set by 1 message under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 10, within the limit at most 1048576 bytes; when full, holds back what fills it<br>`gathered_messages` (not measured, owned by operation): messages gathered for one host read: set by 1 under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 10; when full, holds back what fills it |
| Network waits | gathering further messages after the first under ACK PARALLEL; cancellation hands over every message already gathered: `BATCH TIMEOUT`<br>connection: name resolution, TCP and TLS: driver default, 3.1 s<br>the queue URL lookup, a deletion, a batch deletion and a batch visibility change: `timeout_ms`; unbounded when omitted<br>a receive, after the long poll of at most one second it asks the service to hold it for: `timeout_ms`; unbounded when omitted |
| Driver limits | A request that stalls below 1 byte a second for 5 s is cancelled. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |

See the [SQS QUEUE capability and mirror reference](connector-capabilities.md#sqs-queue-ingest).
<!-- connector-matrix:ingest-sqs-queue:end -->

`QUEUE` takes a string literal that SQS accepts as a queue name: 1 to 80 ASCII letters, digits,
`-` and `_`, where a FIFO queue's name ends in `.fifo` and the suffix counts toward the 80. Nervix
preserves its case in both directions, so `QUEUE 'Orders-EU_1.fifo'` reads exactly that queue. The
ingestor reads a message's attributes through `read_header` and `read_headers`, each value as text:
a `String` or `Number` attribute's value exactly as SQS carries it, and a `Binary` attribute's bytes
as UTF-8, with each invalid sequence replaced by U+FFFD, so binary data that is not UTF-8 text does
not survive the read. It names `MODE ACK SEQUENTIAL` or `MODE ACK PARALLEL MAX <n> ...`, and
`ON QUIESCE SUSPEND`, the delivery and quiesce modes it declares: the queue keeps each message until
the ingestor deletes it, so suspending loses nothing. An `ACK PARALLEL` window holds 1 to 10 messages, the most one SQS receive
returns, and `CREATE` refuses a larger one, as in `SQS ACK PARALLEL MAX must be between 1 and 10,
found 11`.

The `SQS CLIENT` an ingestor or emitter names declares `endpoint`, `region`, `access_key_id` and
`secret_access_key`, which are required, and the optional `session_token`, `timeout_ms` and
`tls_ca_file`. `CREATE SQS CLIENT` refuses any other key and a client that omits a required one.
Every request is signed for `region` with `access_key_id` and `secret_access_key`, and carries
`session_token` when those are temporary credentials. `SHOW CREATE CLIENT` and `DESCRIBE` print the
three credentials as `********`. `timeout_ms` bounds every request of both directions, name
resolution, connection setup, TLS and the answer included: the queue lookup of an ingestor or an
emitter, each deletion, batch deletion and batch visibility change, each send, and each receive
once its long poll of at most one second has passed, because a service with no message holds a
receive for its long poll before it answers. Without `timeout_ms` those waits are unbounded, though
connecting, its lookup included, still ends at the SDK's 3.1-second connect timeout.
`CREATE SQS CLIENT` reads `tls_ca_file` before it commits the client, and refuses a file holding a
section that is not a certificate, or no certificate at all, as
`invalid client config key 'tls_ca_file'`: a client that trusted it alone could reach no service.

Each receive requests SQS system attributes separately from the message attributes that
`read_header` and `read_headers` read. Routes can read the following optional, non-sensitive
metadata fields:

| Field | Type | Value |
| --- | --- | --- |
| `metadata.message_id` | `STRING` | The service's message identifier, retained across redelivery; this is not the receipt handle used to delete a delivery. |
| `metadata.sent_at` | `DATETIME` | SQS `SentTimestamp`, converted exactly from Unix milliseconds. |
| `metadata.receive_count` | `U32` | SQS `ApproximateReceiveCount`: receives across queues before deletion, including this receive. |
| `metadata.first_received_at` | `DATETIME` | SQS `ApproximateFirstReceiveTimestamp`, converted exactly from Unix milliseconds and retained across redelivery. |
| `metadata.group_id` | `STRING` | `MessageGroupId`, when supplied by the service. |
| `metadata.deduplication_id` | `STRING` | `MessageDeduplicationId`, when supplied by the service. |
| `metadata.sequence_number` | `STRING` | SQS's FIFO sequence number, preserved as text without narrowing its range. |
| `metadata.sender_id` | `STRING` | The service's sender identifier. |

A field the service omits is null. Invalid numeric system attributes fail the read with a typed
error naming the attribute; they never become zero or null. Timestamps must fit Nervix's signed
Unix-nanosecond range. `TIMESTAMP AT metadata.sent_at` selects the service's send time for event
admission and downstream windows. A route may use `WHERE metadata.receive_count >= 2`
to direct redeliveries to a retry relay. The values remain attached to their exact message through
ingest grouping and an in-flight receive completed during quiesce.

Each ingestor instance prepares its client locally when it opens and looks up its queue on its
first resume. It keeps the queue's URL from then on, suspensions included, until the service
answers that the queue does not exist. The ingestor
resolves the host of its client's `endpoint` through the node's asynchronous resolver each time it
opens a connection, and dials the answers as [Dialling The
Answers](name-resolution.md#dialling-the-answers) describes for Smithy's client. Every request is
still signed for the configured host, and over HTTPS the service certificate must name that host.
Without `tls_ca_file` the client trusts the platform's native roots; with it, the client trusts that
CA alone. Either way it connects directly: an SQS client takes no proxy, and ignores the
`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` environment variables of its node. A missing
name, a silent name server, an unreachable answer or a service that does not answer within
`timeout_ms` fails the queue lookup, a poll, or a deletion. The AWS SDK makes each request once. A
request that fails without a service answer is a transient failure that `DESCRIBE INGESTOR` shows,
such as `could not verify SQS queue 'orders': the SQS queue lookup did not finish within timeout_ms 5s`.
The ingestor host schedules retries using the ingestor's `RETRY POLICY`, so an ingestor started
while the service is unreachable consumes once the service answers.

The [SQS ingestor outcome table](connector-capabilities.md#sqs-queue-ingest) classifies service
refusals of queue lookups, receives, deletes and visibility changes. A lookup recognizes a
missing-queue code directly and names the queue, as in `SQS queue 'orders' does not exist`. For
other refusals, Nervix treats a fault the service attributes to itself as transient, even if the
code matches a row in the table. Unlisted codes, throttling and `KMS.InvalidStateException` are
also transient. The table classifies a missing queue, denied access to a queue or its encryption
key, and refusals of a key's configuration or the client's credentials as misconfigurations.
For example, an access refusal on a poll reports
`SQS ReceiveMessage failed: the queue service answered AccessDenied`. An access refusal on a lookup
also names the queue, as in `access to SQS queue 'orders' was refused: SQS GetQueueUrl failed: the
queue service answered AccessDenied`. `DESCRIBE INGESTOR` shows misconfigurations on its
`misconfigured:` line. The host retries from `BACKOFF`, increasing to the `RETRY POLICY`'s `MAX` until the operation
succeeds. An `ExpiredToken` refusal calls for replacing the client's configured `session_token`.
A missing-queue code in a refusal of a whole receive, delete or visibility change request also
makes the instance look up its queue again before it receives anything more.

Under `ACK SEQUENTIAL` each poll is a `ReceiveMessage` for one message with all of its attributes,
which the service answers as soon as a message arrives or after a one-second wait without one.
Under `ACK PARALLEL MAX <n>` the poll asks for `n` messages, and the service may answer with fewer
than the queue holds. Once the first message arrives the ingestor sends further receives for the
messages its batch still lacks, until the batch holds `n` or its `BATCH TIMEOUT`, counted from that
first message, has passed: a receive waits up to a second while a whole second of the window
remains and does not wait after that, and a receive that did not wait and brought nothing ends the
batch. The batch's messages then wait on their acknowledgements together. The service hides every
message it returns from every other receive until the queue's visibility timeout ends, and the
ingestor deletes a batch's messages only once the batch is acknowledged, with one
`DeleteMessageBatch` request for each ten of them and one `DeleteMessage` request for a message
left alone, as every `ACK SEQUENTIAL` batch is.

A batch whose acknowledgement fails or does not arrive within the mode's `ACK TIMEOUT` is rejected:
one `ChangeMessageVisibilityBatch` request for each ten of its messages makes them visible again at
once, and the ingestor polls again after its `RETRY POLICY` delay, so it receives them again then
instead of after the queue's visibility timeout. Under `INSTANCES` greater than one, another
instance can receive them sooner.

When a `RATE LIMIT … PAUSE` clause stops a batch, the ingestor always receives what its delivery
mode asks for, sends the messages before the first refused message into the graph, and makes the
refused message and every message read after it visible in the queue again at once with one
`ChangeMessageVisibilityBatch` request for each ten of them, waiting until the queue service has
answered. Returning messages reports no failure and is not paced by `RETRY POLICY`, and while the
ingestor waits out the limiter's pause no `ReceiveMessage` request is outstanding, so no message
stays hidden on the ingestor's account. Both counting and measured (`OF …`) `PAUSE` clauses are
accepted in `ACK SEQUENTIAL` and `ACK PARALLEL`. With `ACK PARALLEL MAX n`, a pause can return up
to `n - 1` messages behind an accepted prefix. Each return counts as one receive toward the
queue's dead-letter rule (`maxReceiveCount`), where the queue has one, which moves a message away
once its receive count reaches that limit; operators with a dead-letter rule therefore choose
`ACK SEQUENTIAL` or a small `MAX`. In a FIFO queue, a returned message keeps its place in its
message group. Under `INSTANCES` greater than one, another instance can receive a returned message,
each instance judging by its own allowance. Returning needs `sqs:ChangeMessageVisibility`.

A successful `DeleteMessageBatch` request can still report individual deletes that failed. The
acknowledgement then fails with a typed error that reports how many deletes failed and the first
failure code. The host rejects the batch. Messages still on the queue can be received again,
including messages the graph already processed. For a batch visibility change, Nervix treats a
failed entry marked as the sender's fault as a sign that its receipt handle no longer keeps the
message hidden. It reports entries marked as service faults as a typed visibility change failure.
A message that stays hidden after a failed visibility change becomes visible when the queue's
visibility timeout expires. Deleting needs `sqs:DeleteMessage`, and rejecting needs
`sqs:ChangeMessageVisibility`. A queue whose visibility timeout is shorter than the mode's
`ACK TIMEOUT` can also hand a message that still awaits its acknowledgement to another receive.

A receive can return a message without the receipt handle needed to delete it, or with an invalid
system attribute. Nervix leaves that message on the queue and reports a typed read error that
identifies the missing handle or names the invalid attribute. If the read gathered other messages,
it hands them to the host before reporting the error on the next read. The invalid message
becomes visible again when its visibility timeout expires.

A receive whose connection breaks, or that Nervix gives up on after the client's `timeout_ms`, can
still be waiting at SQS. The service may answer it with the next message, which then reaches nobody
and stays hidden until the queue's visibility timeout ends. The ingestor receives that message
afterwards, so after such a failure a message can arrive late by up to the visibility timeout.

Suspension stops polling. Messages wait in the queue only for its configured retention period, and
the ingestor resumes by polling past anything the service expired. A poll still waiting when the
ingestor quiesces or stops is never abandoned, because the service hides the message it answers
with until its visibility timeout ends: the ingestor sends no further poll and waits for that answer,
which a responsive service gives within the poll's wait of at most one second, and the messages it
brings dispatch, with those its batch had already gathered, before the ingestor suspends or closes.
Only a service that has not answered within 10 seconds of the quiesce change or the stop, or within
the poll's `timeout_ms` after its long poll when that ends sooner, ends that poll unanswered, which
`DESCRIBE INGESTOR` shows as a transient error; a message the poll was returning then stays
invisible until its visibility timeout ends.

### Prometheus

<!-- connector-matrix:ingest-prometheus-query:start -->
```plexus,ignore
CREATE PROMETHEUS QUERY INGESTOR <name>
  FROM <client>
  (QUERY 'up')
  [MAX BODY SIZE 16MiB]
  (EVERY 15s)
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | PROMETHEUS client |
| Locator and validation rule | Not offered: QUERY is a PromQL expression option rather than an external entity name. |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | `QUERY 'up'` (string literal); required<br>`MAX BODY SIZE 16MiB` (byte size); optional; default 16MiB<br>`EVERY 15s` (duration); required |
| Headers | Not offered: An HTTP response's headers describe a whole answer rather than one of its samples, and each sample's labels travel in its payload under metric, so a query ingestor reads no transport headers. |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST |
| RATE LIMIT | Refused: the entity reads on its `EVERY` cadence. |
| Metadata | metadata.query: STRING OPTIONAL<br>metadata.evaluated_at: DATETIME OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host polls once for each occurrence of the domain cadence `EVERY` names<br>the first poll is due one period after the cadence binds<br>a poll's messages enter in batches of at most 1024 samples, or of one ingest group where that holds fewer<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | `401`: misconfigured<br>`403`: misconfigured<br>`bad_data`: misconfigured<br>`timeout`: transient<br>`canceled`: transient<br>`unavailable`: transient<br>`internal`: transient<br>`execution`: transient |
| Buffers | `response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`query_response` (measured by itself, owned by operation): the query response: set by MAX BODY SIZE; when exceeded, fails the poll; the next poll reads again<br>`intake_batch` (counted with the rest its ingestor or emitter holds, owned by connector instance): samples the host takes in as one intake batch: at most 1024 samples; when full, holds back what fills it |
| Network waits | a query: name resolution, connection, TLS and the response: `timeout_ms`; required |
| Driver limits | HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of 16,384 bytes or more as HTTP/2 counts them, are refused. |
| Stalled-peer checks | `STALLED PEER timeout_ms` |

See the [PROMETHEUS QUERY capability and mirror reference](connector-capabilities.md#prometheus-query-ingest).
<!-- connector-matrix:ingest-prometheus-query:end -->

A `PROMETHEUS QUERY` ingestor evaluates one PromQL instant query on a cadence of domain time,
through a `PROMETHEUS CLIENT`, and delivers one JSON object for each float sample of the answer. One
scheduled node runs it. Every query asks for its own instant, so `NO ACK` is its only mode: nothing
acknowledges a sample, and an instant no query read stays a gap in the series.

```plexus
CREATE SCHEMA sample ( job STRING, value F64, timestamp STRING );
CREATE SCHEMA evaluated_sample (
  job STRING,
  value F64,
  timestamp STRING,
  evaluated_at DATETIME OPTIONAL
);
CREATE JAQ JSON CODEC sample_codec TO SCHEMA sample
  WITH JAQ TRANSFORMATIONS ON INGESTION '{job: .metric.job, value, timestamp}';
CREATE RELAY samples SCHEMA evaluated_sample UNPARAMETRIZED;

CREATE PROMETHEUS CLIENT prom_main
  CONFIG {
    addr = 'https://prometheus.example.com/monitoring',
    timeout_ms = 5000
  };

CREATE PROMETHEUS QUERY INGESTOR node_up
  FROM prom_main
  QUERY 'up{job="node"}'
  EVERY 15s
  MODE NO ACK
  ON QUIESCE SUSPEND
  DECODE USING sample_codec
  TIMESTAMP AT metadata.evaluated_at
  TO samples INHERIT ALL SET evaluated_at = metadata.evaluated_at
  UNPARAMETRIZED FLUSH IMMEDIATE;
```

#### Prometheus Samples

A query ingestor reads the `vector` of float samples an instant query answers. It delivers one object
per sample: what the API's `vector` result holds for the sample, with the sample's instant written
out as text.

```json
{"metric":{"__name__":"up","instance":"node-1:9100","job":"node"},"value":1,"timestamp":"2026-04-07T00:00:00.123Z"}
```

- `metric` holds the series' labels in ascending name order, its `__name__` among them where the
  series has one. A label named `value` or `timestamp` stays under `metric`, beside the sample's own.
- `value` is a JSON number: an integer the API writes stays that integer where it fits 64 bits, and
  any other value is the shortest text of the same float, so `18446744073709551616` arrives as
  `1.8446744073709552e+19`. JSON has no number for `NaN`, `+Inf` or `-Inf`, so each travels as the
  string the API writes it as, for the codec to judge per record. A `string` wire field reads it,
  and a `number` wire field refuses that record as a
  [decode rejection](#when-the-codec-refuses-a-payload), while the samples beside it are delivered.
- `timestamp` is the sample's own instant as RFC 3339 text in UTC, read from the digits of the API's
  decimal seconds so that no float rounds them. Prometheus reports it to the millisecond.

A sample the ingestor cannot turn into that object at all, because its value is no number and none
of the strings above, or its instant does not fit a timestamp, never reaches the codec. A
Prometheus server never answers such a sample, but another server that answers the same API can.
The ingestor consumes it as a [decode rejection](#when-the-codec-refuses-a-payload) of its
connector, offered to its own error arms with a null `error.payload`: it is counted in
`nervix_ingestor_decode_rejections_total`, `DESCRIBE INGESTOR` shows it as the last decode
rejection, such as `connector PROMETHEUS refused the payload: PROMETHEUS ingestor could not decode
one message it read: invalid Prometheus sample value: …`, and the samples beside it are delivered.
The next poll reads it, and refuses it, again.

`WIRE JSON` declares no nested object, so a codec that reads a label is a JAQ codec, as in the
example above. A codec that reads only the sample's own members can stay a `MODE LOOSE` wire schema,
which drops `metric`:

```plexus
CREATE SCHEMA sample_value ( value F64 );
CREATE WIRE JSON SCHEMA sample_wire MODE LOOSE ( value number );
CREATE WIRE JSON CODEC value_codec FROM WIRE SCHEMA sample_wire TO SCHEMA sample_value;
```

A route reads what the sample answers through its metadata. `metadata.query` is the statement's
`QUERY` as written, and `metadata.evaluated_at` is the instant the poll asked the API to evaluate it
at, the due instant of the ingestor's cadence, which `TIMESTAMP AT metadata.evaluated_at` takes as
each sample's event time.

#### Prometheus Cadence

The first query becomes due after one `EVERY` interval, where an `HTTP REQUEST` polls at once. Later
queries stay on that anchored schedule of the domain clock. Nervix sends each due instant as the
query's evaluation time, so a paced domain queries the instant its own clock has reached rather
than the present. A query slower than `EVERY` coalesces the occurrences it missed into one query at
the newest due instant, and returned samples are evaluated with a fresh domain execution snapshot.

#### When A Prometheus Poll Fails

A poll that cannot read its answer fails as a whole, before any sample of the answer is delivered,
and every attached session receives the failure as a server error. A failed poll is not sent again,
so its instant stays a gap in the series, and the next query that succeeds clears the failure. What
the poll met decides how `DESCRIBE INGESTOR` shows it and when the next query runs:

- A failure a later query can get past is the ingestor's transient error, in the form
  `transient error: failed to read from PROMETHEUS ingestor: <failure>`. The next query runs at the
  next due instant.
- A failure only a change of the setup repairs is shown as `misconfigured: <failure>`. The server
  answers every query the same way until then, so the next one waits the initial delay of the
  ingestor's [retry cadence](#retry-cadence), the node's `--connector-reconnect-initial-delay`, and later
  waits grow to `--connector-reconnect-max-delay`. `DESCRIBE INGESTOR` shows the current wait as `reconnect
  backoff:`, and Nervix coalesces the query occurrences it missed meanwhile.

A `429 Too Many Requests` or `503 Service Unavailable` with one valid `Retry-After` defers the query
after a transient failure to the instant it names, by at most one `EVERY` interval, as for
[an HTTP poll](#when-an-http-poll-fails): a deferred query keeps the instant it was due as its
evaluation instant, so the series stays on its grid. `DESCRIBE INGESTOR` shows the wait on its
`server back-off:` line beside the failure whose answer stated it: the two clear together, and a
later failure replaces both.

| What the poll met | Shown as | `<failure>` |
| --- | --- | --- |
| A query the API finds invalid, which it names `bad_data` | misconfigured | `Prometheus rejected query 'sum(' with HTTP status 400 Bad Request: bad_data: invalid parameter "query": 1:5: parse error: unclosed left parenthesis` |
| A `401` or `403` whose body is the API's error | misconfigured | `Prometheus rejected query 'up' with HTTP status 403 Forbidden: forbidden: this tenant may not read it` |
| A `401` or `403` with any other body, or one the poll cannot read | misconfigured | `Prometheus query failed with HTTP status 401 Unauthorized` |
| A query the API refuses for any other reason: `timeout`, `canceled`, `unavailable`, `internal`, `execution`, or a word only another server that answers the same API writes | transient error | `Prometheus rejected the query with HTTP status 422 Unprocessable Entity: execution: invalid regular expression in label_replace(): (` |
| Any other failing status whose body is not the API's error, such as a proxy's page or a redirect, or whose body the poll cannot read | transient error | `Prometheus query failed with HTTP status 503 Service Unavailable`, then what stopped the read of a body it cannot read, such as `Prometheus query response exceeds MAX BODY SIZE 16MiB` |
| A `matrix`, `scalar` or `string` result, which a query ingestor does not read | transient error | `Prometheus query returned unsupported result type 'matrix'` |
| A `vector` that holds a native histogram | transient error | `Prometheus query returned unsupported result type 'native histogram'` |
| A successful response above `MAX BODY SIZE` | transient error | `Prometheus query response exceeds MAX BODY SIZE 16MiB` |
| A successful status whose body is not the API's answer | transient error | `failed to decode Prometheus query response` |
| A request that could not be sent, or had no answer within `timeout_ms` | transient error | `failed to send Prometheus query`, then the transport's cause |
| A successful response whose body ended early or outlasted `timeout_ms` | transient error | `failed to read Prometheus query response`, then the transport's cause |

A rejection quotes the API's own `errorType` and message, and one that is misconfigured names the
query as the statement writes it. The status decides ahead of the `errorType`: a server that refuses
access refuses it whatever else it says.

No failure names the request's URL, which carries the instant and any credentials `addr` holds beside
the PromQL.

A sample the ingestor cannot turn into its object fails no poll. The ingestor consumes it as a
[decode rejection](#when-the-codec-refuses-a-payload) of its connector, as
[Prometheus Samples](#prometheus-samples) describes, and the samples beside it are delivered. The
poll that read it succeeds, so it clears the failure of an earlier one.

#### Prometheus Response Bound

`MAX BODY SIZE <bytes>`, written between `QUERY` and `EVERY`, bounds how many bytes of one query
response a poll reads; a statement that leaves it out reads at most `16MiB`. The size is a whole
number greater than zero followed by `B`, `KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`, `TB` or `TiB`, and
`SHOW CREATE` renders it in the unit it was written in. The bound counts the bytes of the
response's JSON: a response the server compressed is counted as it is decompressed, so the bound
limits the JSON a poll reads rather than the size of its transfer. A response whose announced
length or whose body exceeds the bound fails its poll.

`DESCRIBE INGESTOR` prints the bound in effect, whether the statement wrote it or not, in
`options: QUERY 'bulk' MAX BODY SIZE 16MiB EVERY 1s`. `DROP MAX BODY SIZE` restores that bound,
and so does a `SET FROM` whose new body leaves `MAX BODY SIZE` out, because it replaces the whole
body.

#### Prometheus Intake And Quiesce

The samples of one response enter the graph in intake batches of at most 1024 samples, and each
batch is decoded and routed as its own group, so a large vector is never taken in as one batch of
any size. The remaining samples wait while a batch is routed, and the next query waits until every
sample of the current one has entered the graph or, while a `BUFFER` quiesce holds the ingestor,
has been handed to its buffer. If every data-path permit is held, the payload waits for a permit
before its `ON INGESTION` transformation can run. See
[When Every Data-Path Permit Is Held](#when-every-data-path-permit-is-held).

`SUSPEND` skips queries and leaves a gap in the series. `BUFFER` keeps querying at the declared
cadence and delivers retained results in order after resume. It retains each intake batch as one
payload: `MAX SIZE` counts the bytes of its samples' JSON, `ON OVERFLOW` drops whole batches, and
`nervix_ingestor_quiesce_buffered_records` and `nervix_ingestor_quiesce_dropped_total` count batches
rather than samples. On resume, each retained batch enters the graph as an ingest group of its own,
oldest first. Memory-pressure quiesce skips queries under either mode; see
[Quiesce Modes](#quiesce-modes).

A quiesce change or a stop that meets a query in flight abandons that query and keeps nothing of its
answer. A hold that begins or ends during a query therefore leaves a gap of one occurrence, under
`BUFFER` too.

#### `PROMETHEUS CLIENT`

Every key of a `PROMETHEUS CLIENT`'s `CONFIG` is Nervix's own:

| Key | Required | Value |
| --- | --- | --- |
| `addr` | Yes | The root of the Prometheus HTTP API: an `http` or `https` URL with a host, whose path is the prefix the API is served under, such as `/monitoring` behind a reverse proxy. Each query is sent to `api/v1/query` beneath it, so the URL carries no query string and no fragment. |
| `timeout_ms` | Yes | A positive whole number of milliseconds that bounds one query, as [Client Deadlines](#client-deadlines) defines. It covers name resolution, connection setup, TLS and the whole response. |
| `tls_ca_file` | No | PEM certificate authorities that HTTPS trusts in addition to the Mozilla roots Nervix ships and the host's native roots. |
| `tls_cert_file`, `tls_key_file` | Together | The PEM certificate chain and private key the client presents to authenticate over HTTPS. |

`CREATE PROMETHEUS CLIENT` refuses a configuration that cannot configure a query ingestor, and names the key:
a key the client does not declare, a key written twice, a missing `addr` or `timeout_ms`, an
`addr` that is not such a URL, a `timeout_ms` that is not a positive whole number of
milliseconds, or one of `tls_cert_file` and `tls_key_file` without the other. For example,
`client 'prom_main' configuration is invalid in domain 'shop': missing required client config key 'timeout_ms'`.
Keys are lowercase and case-sensitive. A value can name a file
of the client's `MOUNT`, as in `tls_ca_file = '{{ dev_tls }}/ca.pem'`. The rendered configuration
must satisfy these rules before commitment. When Nervix prepares the ingestor's plan, it turns the
rendered address into the checked API root the ingestor uses for its queries.

#### Prometheus Client Transport

A query travels through the HTTP client Nervix shares with HTTP polling, Sentry and OTEL over HTTP,
and inherits its [transport contract](connector-contract.md#http-client-transport):

- Each query is one `GET` to `api/v1/query` beneath `addr`, with the PromQL in its `query` parameter
  and the due instant, in decimal seconds, in its `time` parameter. The PromQL travels in the URL, so
  it must fit what the server and any proxy in front of it accept in one. The request carries no
  `timeout` parameter, so the server's own query timeout applies beside `timeout_ms`.
- The host of `addr` is resolved through the node's DNS resolver. It stays the HTTP authority and the
  name HTTPS verifies, as [Connection Identity](name-resolution.md#connection-identity) describes.
- No proxy is used. A `PROMETHEUS CLIENT` declares no `proxy`, and the proxy environment variables
  `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` and their lowercase forms are never read.
- No redirect is followed, so a query goes only to the host of `addr`. A `3xx` answer fails its poll
  with its status, such as `Prometheus query failed with HTTP status 302 Found`, so `addr` must name
  the root that answers rather than one that redirects to it.
- A client declares no bearer token, and a query writes no headers. A server that requires
  authentication is reached with a client certificate, or with Basic credentials in the user
  information of `addr`, as in `https://reader:secret@prometheus.example.com`. Every query sends
  them in its `Authorization` header. `SHOW CREATE CLIENT` and `DESCRIBE CLIENT` mask such an `addr`
  as `********`, and complete serialization keeps it, so a backup archive holds it; see
  [Backup And Restore](backup-and-restore.md).

### `HTTP ENDPOINT` And `WEBSOCKETS ENDPOINT`

Both endpoints use the node's [Listener Bounds](node-settings.md#listener-bounds) for connection
admission, HTTP parsing and TLS. They wait for Data memory before taking more request or message
bytes. Time spent waiting for memory does not use the HTTP body, WebSocket signaling or
connection idle deadlines. The WebSocket frame and message limits are shared by every node in
the cluster.

If a WebSocket frame or assembled message exceeds its limit, or its peer is idle for too long
while Nervix is ready to read, Nervix ends that session without sending a WebSocket Close frame.
Other sessions keep running. A ping cannot pass an unread data frame, so a client's own ping
deadline can end its connection while Nervix waits for room. After an HTTP endpoint receives
the complete body, the request can wait for the graph's outcome or the end of a pause without
using its connection idle time.

#### HTTP ENDPOINT

<!-- connector-matrix:ingest-http-endpoint:start -->
```plexus,ignore
CREATE HTTP ENDPOINT INGESTOR <name>
  FROM <endpoint>
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | Http endpoint |
| Locator and validation rule | Not offered: The endpoint declaration owns the host and path this cluster serves; this body has no separate external-name locator. |
| Modes (complete bodies after MODE) | NO ACK<br>ACK MAX 8 ACK TIMEOUT 5s |
| Options in statement order | No entity-specific options. |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | REJECT RETRY AFTER 5s<br>BUFFER MAX SIZE 64MiB RESPOND IMMEDIATE<br>BUFFER MAX SIZE 64MiB RESPOND AFTER RESUME |
| RATE LIMIT | Refuses `RATE LIMIT` in `NO ACK`, `ACK`. |
| Metadata | metadata.method: STRING OPTIONAL<br>metadata.path: STRING OPTIONAL<br>metadata.query: STRING OPTIONAL<br>metadata.remote_addr: STRING OPTIONAL<br>metadata.host: STRING OPTIONAL<br>metadata.remote_ip: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | yes |
| How the host runs it | this node's listeners hand the host each request as it arrives<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | none |
| Acknowledgement confirmation | none |
| Buffers | `request_head` (the node's shared listener, counted for no domain, owned by listener): a request head: set by node setting `--public-listener-http1-max-header-bytes`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`header_lines` (the node's shared listener, counted for no domain, owned by listener): the header lines of a request head: set by node setting `--public-listener-http1-max-headers`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`request_body` (counted with the rest its ingestor or emitter holds, owned by operation): a request body: set by node setting `--endpoint-http-max-request-body-bytes`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`connection_input` (the node's shared listener, counted for no domain, owned by listener): the request input of every HTTP endpoint connection on the node together, read buffers included: set by node setting `--execution-data-memory-bytes`; when full, holds back what fills it<br>`unresolved_requests` (holds no data in memory, owned by connector instance): unresolved requests under MODE ACK, per node and ingestor: set by MODE ACK MAX; when full, immediately refuses the request for its sender to retry<br>`pause_buffer` (counted with the rest its ingestor or emitter holds, owned by connector instance): request bodies and their metadata retained during a pause, per node and ingestor: set by ON QUIESCE BUFFER MAX SIZE; when full, immediately refuses the request for its sender to retry |
| Network waits | a client's request head: node setting `--public-listener-http1-request-head-timeout`; at the bound, closes the connection without an answer<br>a client's request body: node setting `--endpoint-http-request-body-timeout`; at the bound, refuses the request as timed out<br>graph acknowledgement under MODE ACK: `ACK TIMEOUT from complete body arrival, client disconnect, or intake ending`<br>HTTP MODE NO ACK response under RESPOND AFTER RESUME, or for a restarting ingestor: `resume, the ingestor's next run, client disconnect, or intake ending` |
| Driver limits | None declared. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [HTTP ENDPOINT capability and mirror reference](connector-capabilities.md#http-endpoint-ingest).
<!-- connector-matrix:ingest-http-endpoint:end -->

#### WEBSOCKETS ENDPOINT

<!-- connector-matrix:ingest-websockets-endpoint:start -->
```plexus,ignore
CREATE WEBSOCKETS ENDPOINT INGESTOR <name>
  FROM <endpoint>
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | Websockets endpoint |
| Locator and validation rule | Not offered: The configured client or endpoint owns the address and path; this body has no separate external-name locator. |
| Modes (complete bodies after MODE) | NO ACK<br>ACK MAX 8 ACK TIMEOUT 5s |
| Options in statement order | No entity-specific options. |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | REJECT RETRY AFTER 5s<br>BUFFER MAX SIZE 64MiB RESPOND IMMEDIATE<br>BUFFER MAX SIZE 64MiB RESPOND AFTER RESUME |
| RATE LIMIT | Refuses `RATE LIMIT` in `NO ACK`, `ACK`. |
| Metadata | metadata.frame_type: STRING OPTIONAL<br>metadata.remote_addr: STRING OPTIONAL<br>metadata.path: STRING OPTIONAL<br>metadata.remote_ip: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | yes |
| How the host runs it | this node's listeners hand the host each request as it arrives<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | not used |
| Position class | none |
| Acknowledgement confirmation | none |
| Buffers | `request_head` (the node's shared listener, counted for no domain, owned by listener): the upgrade request head: set by node setting `--public-listener-http1-max-header-bytes`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`header_lines` (the node's shared listener, counted for no domain, owned by listener): the header lines of the upgrade request head: set by node setting `--public-listener-http1-max-headers`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`frame_payload` (counted with the rest its ingestor or emitter holds, owned by connection): an incoming frame payload, per session: set by cluster parameter `ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES`; when exceeded, closes only that peer's session<br>`message_assembly` (counted with the rest its ingestor or emitter holds, owned by connection): an incoming message assembled from frames, per session: set by cluster parameter `ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES`; when exceeded, closes only that peer's session<br>`received_data` (counted with the rest its ingestor or emitter holds, owned by listener): incoming endpoint WebSocket data, including frame and assembly buffers, across all connections on the node: set by node setting `--execution-data-memory-bytes`; when full, holds back what fills it<br>`write_buffer` (not measured, owned by connection): outgoing frames collected before a write, per session: set by node setting `--public-listener-websocket-write-buffer-bytes`; when full, holds back what fills it<br>`unresolved_frames` (holds no data in memory, owned by connector instance): unresolved data frames under MODE ACK, per node and ingestor: set by MODE ACK MAX; when full, immediately refuses the request for its sender to retry<br>`pause_buffer` (counted with the rest its ingestor or emitter holds, owned by connector instance): data frames and their metadata retained during a pause, per node and ingestor: set by ON QUIESCE BUFFER MAX SIZE; when exceeded, closes only that peer's session<br>`waiting_frame` (counted with the rest its ingestor or emitter holds, owned by connection): a data frame under MODE ACK waiting for its paused or restarting ingestor: at most 1 frame per connection; when exceeded, closes only that peer's session<br>`waiting_frame` (counted with the rest its ingestor or emitter holds, owned by connection): a data frame under MODE NO ACK waiting for its restarting ingestor: at most 1 frame per connection; when full, holds back what fills it<br>`next_message` (counted with the rest its ingestor or emitter holds, owned by connection): a message read as the previous frame enters the graph: at most 1 message per connection; when full, holds back what fills it |
| Network waits | the upgrade request head: node setting `--public-listener-http1-request-head-timeout`; at the bound, closes the connection without an answer<br>the signaling handshake: `the signaling protocol's TIMEOUT`<br>reading the next frame: node setting `--public-listener-io-idle-timeout`; at the bound, closes that session after no read or write byte progress<br>graph acknowledgement under MODE ACK: `ACK TIMEOUT from complete frame arrival, client disconnect, or intake ending`<br>a data frame under MODE NO ACK for its restarting ingestor: `the ingestor's next run, or intake ending` |
| Driver limits | None declared. |
| Stalled-peer checks | None: no client deadline key bounds a wait. |

See the [WEBSOCKETS ENDPOINT capability and mirror reference](connector-capabilities.md#websockets-endpoint-ingest).
<!-- connector-matrix:ingest-websockets-endpoint:end -->

Nervix receives inbound HTTP requests and WebSocket connections on its server endpoints. A
Prometheus endpoint serves measurements from its domain. The declaration names its kind in the head.

```text
CREATE [IF NOT EXISTS] HTTP ENDPOINT <name> ON <vhost> PATH '<path>';
CREATE [IF NOT EXISTS] WEBSOCKETS ENDPOINT <name> ON <vhost> PATH '<path>'
  [WITH SIGNALING PROTOCOL <protocol>];
CREATE [IF NOT EXISTS] PROMETHEUS ENDPOINT <name> ON <vhost> PATH '<path>';
```

The path starts with `/`. Only the WebSockets endpoint body accepts a signaling protocol.
`SHOW CREATE ENDPOINT <name>` renders the same kinded declaration, and `DESCRIBE ENDPOINT <name>`
reports the declared kind. Inspection and deletion address an endpoint by name with
`SHOW CREATE ENDPOINT`, `DESCRIBE ENDPOINT`, or `DROP ENDPOINT`.

An `HTTP ENDPOINT` ingestor reads an `HTTP ENDPOINT`, and a `WEBSOCKETS ENDPOINT` ingestor reads a
`WEBSOCKETS ENDPOINT`; completion after `FROM` offers only endpoints of that kind. An endpoint of
the other kind is refused when the statement is applied, with a message such as
`requires a HTTP ENDPOINT, but endpoint 'stream' is WEBSOCKETS ENDPOINT`. Both ingestor heads take
the same body.

Prometheus takes no ingestor binding. To configure the address and scrape it, see
[Domain Prometheus endpoints](metrics-and-observability.md#domain-prometheus-endpoints).

Both endpoint entities accept `MODE NO ACK` or `MODE ACK MAX <n> ACK TIMEOUT <duration>`.
The ACK window is explicit: `MAX` is 1–65,535 outstanding requests per ingestor on each node,
including buffered requests that still owe a reply. The sender owns retries. Transport headers
are available through `read_header` and
`read_headers`, and each entity declares the typed metadata of a request or a frame. Both ingestors
execute on every cluster node and are excluded from placement members and placement completion.

An `HTTP ENDPOINT` ingestor reads each admitted request's metadata in its route expressions:

| Field | Value |
| --- | --- |
| `metadata.method` | The request's method. The endpoint admits only `POST`, so an admitted request always reads `POST`. |
| `metadata.path` | The path of the request target, exactly as the request wrote it, without its query. Routing matches it exactly, so it is the endpoint's `PATH`. |
| `metadata.query` | The query of the request target after `?`, exactly as written and not decoded: empty for a target that ends with `?`, and absent for one with no `?`. |
| `metadata.remote_addr` | The address and port of the peer whose TCP connection carried the request, such as `127.0.0.1:52144` or `[2001:db8::1]:52144`. It is the connection's peer, not a forwarding header such as `X-Forwarded-For`. |
| `metadata.host` | The host the request was routed by: its `Host` value in ASCII lowercase and without its port, one of the names of the endpoint's `VHOST`. |

A `WEBSOCKETS ENDPOINT` ingestor reads each data frame's metadata:

| Field | Value |
| --- | --- |
| `metadata.frame_type` | `text` or `binary`, the kind of the data frame. |
| `metadata.remote_addr` | The address and port of the peer whose TCP connection opened the WebSocket. |
| `metadata.path` | The path the connection's upgrade request named, which is the endpoint's `PATH`. |

Every field is `STRING OPTIONAL` and declared non-sensitive. Every frame of a connection reads the
same `remote_addr` and `path`, including frames its signaling protocol accepts before the handshake
ends. Each node reads the
requests and frames it receives, so a field never depends on the node that owns the ingestor's
output. A body that `BUFFER` retains keeps its metadata, and its replay reads the values it
arrived with. This route keeps only acme's requests and records the peer that sent each one:

```plexus
CREATE HTTP ENDPOINT INGESTOR tenant_requests
  FROM intake MODE NO ACK
  ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
  TO acme_events
    INHERIT ALL
    SET peer = metadata.remote_addr, query = metadata.query
    WHERE metadata.query = 'tenant=acme'
    UNPARAMETRIZED FLUSH IMMEDIATE;
```

Both endpoints record header names in ASCII lowercase and keep every value of a repeated name in
that name's original value order. They declare no ordering between different names. WebSocket
header reads refer to the opening upgrade request, not to later data frames.
A value that is UTF-8, whether or not it is ASCII, reaches `read_header` and `read_headers` unchanged,
and a value that is not UTF-8 is
dropped and counted in `nervix_ingestor_header_values_dropped_total` for every ingestor the request
or WebSocket upgrade was routed to.

For example, this Plexus declaration holds the HTTP response while its payload's acknowledgement
root waits for every attached downstream route:

```plexus
CREATE HTTP ENDPOINT INGESTOR acknowledged
  FROM intake MODE ACK MAX 8 ACK TIMEOUT 5s
  ON QUIESCE REJECT RETRY AFTER 1s
  DECODE USING event_codec
  TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
```

| HTTP result in `MODE ACK` | `outcome` | `cause` | Meaning |
| --- | --- | --- | --- |
| 200 | `completed` | `none` | The payload's graph acknowledgement root completed under the declared error arms. |
| 400 | `processing_failed` | `rejected` | The codec or local route construction refused the input. |
| 503 | `not_admitted` | `busy` | The response window or pause buffer is full, the node is stopping, or unfolding needs a charge larger than its whole memory class. A payload whose only wait is for a data-path permit keeps its place while the request lasts. |
| 503 | `not_admitted` | `suspended` | Intake is quiesced, or the deadline or intake ended while the payload was still waiting to enter the graph. |
| 503 | `processing_failed` | `rejected` | Downstream negatively acknowledged admitted work. |
| 503 | `processing_failed` | `ack_timeout` | The absolute response deadline expired after admission. |
| 503 | `outcome_unknown` | `interrupted` | Intake ended while admitted work still owed a response. |

Every ACK response has a JSON object containing exactly `outcome` and `cause`, using the existing
[client submission outcome vocabulary](client-io-architecture.md). For example, a local refusal
is `{"outcome":"processing_failed","cause":"rejected"}`. Downstream rejection uses that same
object with status 503. The response contains no payload or diagnostic details. Runtime events
retain the ingestor's ordinary diagnostics.
A 503 carries `Retry-After` when the quiesce mode declares a retry delay, rounded up to whole
seconds. A retry can duplicate output that already completed.

The physical ACK timeout starts when the complete payload arrives, including during a pause. It
is positive and fits the supported physical deadline range. A buffered ACK request claims a
response slot immediately and holds it until its reply ends. A window already
full at the HTTP head refuses before reading the body; dispatch checks capacity again after the
body completes, so competing requests cannot overrun the window. HTTP request-head and body reads,
input memory and WebSocket message and frame sizes follow the node's separately declared
[Listener Bounds](node-settings.md#listener-bounds).

In `MODE NO ACK`, admission still answers HTTP 202 without waiting for downstream acknowledgement.
A codec refusal becomes a decode rejection offered to the ingestor's own error arms and also
answers 202. During a planned stop or replacement, an intake closes to new requests first. A
request it already admitted can finish handing its records to the graph before the ingestor's
routes stop. The same order applies when a node retries a change.

If Nervix cuts a request during that handoff, for example when an enforced stop ends its wait,
HTTP answers 503 with `{"outcome":"outcome_unknown","cause":"interrupted"}` while the connection can
still carry a reply. Some records might already have reached the graph. Retrying the whole request
can repeat those records.

WebSocket data frames receive no per-frame graph-completion reply in this mode; signaling replies
still follow their protocol. Under `RESPOND AFTER RESUME`, an unacknowledged HTTP request waits
until resume, it disconnects, or the intake ends. A request still waiting when the domain stops
receives HTTP 503 and its body is discarded. When every data-path permit is held, a fresh HTTP body
waits for one for as long as its request lasts. A fresh WebSocket frame waits for a permit, and its
connection reads nothing further in the meantime. Buffered payloads keep their places until a
permit becomes available. See
[When Every Data-Path Permit Is Held](#when-every-data-path-permit-is-held) and
[When The Codec Refuses A Payload](#when-the-codec-refuses-a-payload).

Quiesce is enforced independently on every serving node. `REJECT` refuses new requests and
WebSocket upgrades with 503. A stopped or absent intake refuses new requests too. A route shared
by unacknowledged ingestors accepts when at least one accepts and each admitted handoff finishes
without interruption. A cut handoff makes the HTTP outcome uncertain even when another ingestor
received its copy. When all bindings refuse admission, the reply includes `Retry-After` only when
all refusals supply a delay. When an acknowledged binding participates, success waits for its root.
After any binding admits input, the reply describes the resulting delivery or processing outcome.

Each acknowledged WebSocket connection can hold one frame during a pause, including during
`ACCEPT DATA`. If it sends another data frame while every ingestor of the route still holds the
first, Nervix closes that connection with 1013 and removes the waiting frame, so its client can send
both again. Once one of the ingestors took the first frame, the connection stays open instead, and
the next frame waits until the first has its reply. An ingestor in `MODE NO ACK` that shares the
route takes a frame as soon as its pause buffer has it. Requests on other connections retain their
place.

Each node counts every request and WebSocket data frame it receives once for each ingestor bound to
the route, in `nervix_ingestor_endpoint_requests_total` under the outcome that ingestor reached:
`accepted`, `busy`, `refused`, `not_admitted`, `decode_rejected` or `processing_failed`. An
ingestor that refuses the requests of a route it shares with an available ingestor counts each of
them once. `DESCRIBE INGESTOR` shows the family under `source:` for the node that answers it;
[Ingestor Source Interactions](metrics-and-observability.md#ingestor-source-interactions) defines
each outcome.

A WebSocket endpoint in `MODE ACK` requires an explicit signaling protocol. Its outbound wire
format encodes the same `outcome` / `cause` object for each data frame, both during `ACCEPT DATA`
and after signaling. JSON and YAML use text; CBOR and protobuf use binary. RAW carries the object's
JSON text. A protobuf outbound message must represent both string fields; startup validates every
fixed outcome before binding intake. The protocol's control frames retain their declared meaning.

A WebSocket retains its selected route and signaling protocol throughout the connection. In
`MODE ACK` a payload that no ingestor of the route takes is answered `not_admitted`, and the
connection stays open unless the pause buffer was full. Where no answer can tell the client, the
connection closes with 1013 (Try Again Later), during signaling too. Either way the payload was not
taken, so the client sends it again, after a close on a new connection. An interrupted
acknowledgement wait returns HTTP 503 or the equivalent WebSocket outcome frame. A request admitted
before its ingestor ended may still finish.

Stopping a domain withdraws only its routes and intakes; the hostnames of its VHOSTs belong to no
other domain. A withdrawn route returns HTTP 404.

An endpoint that is declared but that no ingestor reads from returns HTTP 503. Once the endpoint, or
its `VHOST`, is dropped, its paths return HTTP 404. This needs no other change in the domain.

A hostname can move to another domain. One domain drops its endpoints and its `VHOST`, and once that
has finished another domain takes the same name for a `VHOST` of its own. A node can learn of both
changes at once, for example after it was cut off for a while. It then answers every path of the hostname from the first
domain until the ingestors of the second one run, and from then on every path from the second one. A
request never finds some paths of each. An HTTP request that the first domain accepted finishes
there, and a WebSocket connection opened there closes with 1013 on its next frame. A node that learns
of the release first answers 404 for the hostname until the other domain takes it.

The first domain can go on answering only as long as everything behind its ingestors is still there.
If the same catch-up also stops or pauses that domain, drops a relay or an emitter that its requests
reach, or changes it in a way that restarts its ingestors, the hostname answers 503 until the
ingestors of the second domain run. The same holds for two domains that exchange hostnames, and for a
statement that changes the graph of the first domain while a node still answers the hostname for it.

A node can fail to install one domain of a change while it installs the others, and it tries again
until it succeeds. Meanwhile the routes of that domain stay as they were, and so do all paths of a
hostname that passes to it or from it. The routes of the other domains change at once.

A node answers 404 only once it has installed a revision since it started. Before that, it cannot
tell a route the cluster binds from one no domain declares. This happens, for example, when the
node restarts while its cluster has no quorum to catch up through. Such a node refuses every
request without a published route with HTTP 503 and no retry delay, and a WebSocket upgrade the
same way. A route that is already published is served at once. Stopping the node clears its routes
and returns it to that state.

Server-side endpoints are hosted under a `VHOST`. A plain VHOST serves HTTP and WS on the HTTP listener. A TLS-enabled VHOST serves HTTPS and WSS on the separate HTTPS listener.

A hostname belongs to the one domain whose VHOST serves it. A statement that gives a VHOST a
hostname a VHOST of another domain serves, compared in ASCII lowercase, is refused and changes
nothing:

```text
vhost 'edge' in domain 'billing' claims hostname 'shop.example.com', which vhost 'web' in domain 'orders' already serves
```

Dropping the VHOST that serves a hostname releases it once the transaction step that dropped it has
finished, and another domain can claim it from then on. A statement sent outside `BEGIN`/`COMMIT`
applies through [a transaction of its own](./control-plane.md#replicated-plexus-transactions), so
the same holds for it. Until the step finishes, the hostname stays with its domain and a claim is
refused as above, because undoing the step gives the VHOST back. In a running domain the step
finishes once every live node has installed the change, or once its wait for them failed. When two
domains claim one hostname at the same moment, only the claim that commits first takes effect. The
other is refused as it commits, naming the domain that now serves the hostname, and running it
again reports the refusal above.

TLS is configured on the VHOST itself:

```plexus
CREATE IF NOT EXISTS VHOST edge api.example.com, ws.example.com
  WITH TLS tls_bundle VERSION 3;
```

`WITH TLS` requires a version. `VERSION LATEST` binds the highest completed version of the bundle
when the statement is applied:

```plexus
CREATE IF NOT EXISTS VHOST edge api.example.com, ws.example.com
  WITH TLS tls_bundle VERSION LATEST;
```

Either way the VHOST stores one concrete version and keeps presenting that certificate after later
uploads; `SHOW CREATE VHOST` renders the number it bound. Rotate the certificate by uploading a new
version and moving the VHOST to it with `REBIND RESOURCE`, which refreshes the HTTPS listener on
every node without pausing ingestion. See [Resources](./resources.md#rebinding-existing-models).

The referenced resource bundle must contain:

- `tls.crt`
- `tls.key`
- `ca.crt`

#### While A Statement Restarts The Ingestor

Some statements stop an endpoint's ingestor on every node and start it again. A statement that
pauses a domain can rebuild the domain's execution, such as a `CREATE` that moves graph nodes to
other servers or `ALTER PARAMETRIZER … SET MAX BRANCHES`, and the ingestor then runs again only once
the domain does. An `ALTER` of the ingestor itself replaces it the same way. The endpoint keeps its
route meanwhile, its WebSocket connections stay open, and the ingestor's `ON QUIESCE` mode decides
what becomes of whatever arrives:

- During the pause, `BUFFER` keeps each request and each WebSocket frame, answering a request with
  202 at once under `RESPOND IMMEDIATE`. `REJECT` refuses each with its declared delay, as
  `ON QUIESCE` describes.
- Between the end of the pause and the start of the ingestor's next run, `BUFFER` keeps what arrives
  until that run delivers it, and answers it then, whatever its `RESPOND`. A WebSocket connection
  whose frame waits like that reads nothing further in `MODE NO ACK`, so its client is held back,
  not refused. A new WebSocket client is let in. `REJECT` goes on refusing. This time is usually
  well under a second. It is longer when a statement outlasts its own pause, as an `ALTER` of the
  ingestor does that takes longer than the cluster parameter `ENTITY_GATE_DEADLINE`. What the pause
  kept waits for the next run then too.
- The next run delivers what `BUFFER` kept first, in the order it arrived, and then takes whatever
  arrives later. A WebSocket client therefore sees its connection go on: each frame it sent before,
  during and after the statement is delivered once, in order.

In `MODE ACK` the client is told what became of its own payload, whichever run of the ingestor
delivers it. A run that stops leaves the answer to the graph, which still acknowledges what the run
delivered. A request or a frame that a statement finds waiting for its answer still gets it when the
statement changes the ingestor to `MODE NO ACK`.

The same holds for a request whose route was resolved while the stopped ingestor still ran, such as
one still uploading its body when the ingestor stopped. An ingestor that the statement replaces with
one of another connector or entity, or that the node no longer runs, ends its quiesce instead, which
refuses with 503 what it would have kept.

Several ingestors can read one endpoint. While one of them restarts, a payload waits for its next
run as well, and `MODE ACK` answers once all of them are done with it. When a statement drops one of
them, or makes it read another endpoint, a connection goes on with the others, and in `MODE ACK` its
client is told only what those made of a payload. The same holds for a request or a frame that was
waiting for the end of a pause when a statement dropped one of its ingestors: the dropped one never
takes it, and the others deliver and answer it. If the dropped one was the only ingestor in
`MODE ACK`, nobody is left to confirm a waiting frame. Its client is then told `processing_failed`
even if another ingestor took the frame, and sending it again repeats it there.

A connection goes on only while what it opened under stays the same. It closes with 1013 at its next
payload when:

- no ingestor that read it is left, as after a `STOP` of the domain or the drop of its only one;
- the last ingestor that answered it in `MODE ACK` is gone, so its client would wait in vain;
- one of its ingestors changed between `MODE ACK` and `MODE NO ACK`;
- the endpoint has another address or another signaling protocol.

No ingestor takes the payload that closes a connection for one of these reasons, so its client can
send it again on a new connection, which finds the endpoint as it is now. An ingestor that is created
later for the same endpoint reads only the connections opened after it started.

### `WEBSOCKETS CONNECTION`

<!-- connector-matrix:ingest-websockets-connection:start -->
```plexus,ignore
CREATE WEBSOCKETS CONNECTION INGESTOR <name>
  FROM <client>
  [HEADERS { 'authorization' = 'Bearer token' }]
  MODE <mode>
  ON QUIESCE <quiesce>
  DECODE USING <codec>
  TO <relay> UNPARAMETRIZED FLUSH IMMEDIATE;
```

Angle brackets and alternatives form a synopsis; option values shown are declared examples. Choose one complete mode from the table. Choose a compatible quiesce form and satisfy its option requirements.

| Capability | Declaration |
| --- | --- |
| Reference | WEBSOCKETS client |
| Locator and validation rule | Not offered: The configured client or endpoint owns the address and path; this body has no separate external-name locator. |
| Modes (complete bodies after MODE) | NO ACK |
| Options in statement order | `HEADERS { 'authorization' = 'Bearer token' }` (composed clause); optional; omitted when unset |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |
| Connector events | None declared. |
| Instancing | single |
| External partitions | No enumerable external partition set. |
| Quiesce (complete bodies after ON QUIESCE) | BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: The server pushes every message and keeps none. |
| Metadata | metadata.frame_type: STRING OPTIONAL |
| Payload facts | payload.bytes: U64 |
| Every live node | no; scheduled owner |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes after every intake<br>input taken in while paused passes through the ingestor's quiesce control |
| Node resolver | required; the connector resolves every host it dials through it |
| Position class | none |
| Acknowledgement confirmation | none |
| External outcomes | `401`: misconfigured<br>`403`: misconfigured<br>`TLS failure`: misconfigured<br>`1008`: misconfigured<br>`1011`: transient<br>`1012`: transient<br>`1013`: transient |
| Buffers | `signaling_frames` (not measured, owned by connection): accepted signaling frames retained for ingestor reads: set by max_message_size, 67108864 bytes when omitted, within the limit set by handshake_buffer_capacity, 16 messages when omitted; when full, holds back what fills it<br>`handoff_frame` (not measured, owned by connection): one accepted frame waiting for handoff room: set by max_message_size, 67108864 bytes when omitted; when full, holds back what fills it<br>`read_ahead` (not measured, owned by connection): one data frame read while the host holds the ingestor's loop, which keeps the connection answering pings: set by max_message_size, 67108864 bytes when omitted; when full, holds back what fills it<br>`message_assembly` (not measured, owned by connection): the incoming message assembled by the transport, beside the frame being read, which is copied once out of the read buffer: set by max_frame_size per frame, 16777216 bytes when omitted, within the limit set by max_message_size, 67108864 bytes when omitted; when exceeded, fails the read and reconnects on the retry policy<br>`write_buffer` (not measured, owned by connection): outgoing frames the transport has not written yet: signaling messages, pings, pong replies and the Close: set by write_buffer_size bytes (default 131072), plus max_message_size bytes (default 67108864) or 125, whichever is larger, plus 14 bytes of frame header; when full, holds back what fills it |
| Network waits | connection: name resolution, address attempts, TLS and the opening upgrade: `connect_timeout_ms`; 30s when omitted<br>the signaling handshake: `the signaling protocol's TIMEOUT`<br>reading the next frame, including one catch-up response window after a missed client ping: `idle_timeout_ms`; when omitted, three ping_interval_ms intervals, or 30 s without configured pings<br>writing a configured ping: fixed 1s<br>close: fixed 1s |
| Driver limits | The opening upgrade response carries at most 124 header fields, and at most 64 KiB arrives before its head ends; a larger response fails that connection attempt.<br>The response head arrives within 512 reads that, after the 64th, average at least 128 bytes; a peer that trickles it fails that connection attempt. |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms`<br>`STALLED PEER idle_timeout_ms` |

See the [WEBSOCKETS CONNECTION capability and mirror reference](connector-capabilities.md#websockets-connection-ingest).
<!-- connector-matrix:ingest-websockets-connection:end -->

This opens an outbound WebSocket connection through a `WEBSOCKETS CLIENT` and decodes text or
binary frames. Its optional `HEADERS { 'authorization' = 'Bearer token' }` clause follows `FROM
<client>` and takes literal string names and values. Names are case-insensitive; repeated names,
protocol-owned fields (`Host`, hop-by-hop framing fields and every `Sec-WebSocket-*` field except
`Sec-WebSocket-Protocol`) and malformed values are refused before activation. The committed
`connector-http-request-max-header-fields` and `connector-http-request-max-header-bytes` parameters bound the field count and the total field
name/value bytes; their defaults are 128 fields and 32 KiB. Admission and parameter changes check
these requirements, so lowering a cap cannot invalidate an existing ingestor. Raising a cap
permits new declarations above those defaults, within the HTTP representation's bounds. Each
value, a credential included, is visible in `DESCRIBE INGESTOR` and `SHOW CREATE INGESTOR`.

`HEADERS { 'sec-websocket-protocol' = 'v2.events, v1.events' }` offers subprotocols in the order
of preference written. The value lists one or more subprotocol tokens (RFC 6455): elements
separated by commas, with optional spaces or tabs around each comma. An empty element, an element
that is not a token, and a token offered twice are refused before activation. The upgrade writes
the offer as its tokens joined by commas alone, so the example sends `v2.events,v1.events`, and
the offer counts toward the field bounds above. The peer must select exactly one of the offered
subprotocols. A peer that selects none of them, selects one the upgrade did not offer, or selects
one when the upgrade offered none fails that connection before any frame is read. The ingestor then
tries none of the endpoint's other addresses: the endpoint answered, so another address would
answer the offer the same way. `DESCRIBE INGESTOR` shows the refusal as the transient error,
without naming a subprotocol, because an offer can carry a credential, and the ingestor reconnects
on the host's cadence below. Refusals of a malformed offer likewise name the element's position,
never its value. The selected subprotocol is the opening response's
`sec-websocket-protocol` header, which `read_header('sec-websocket-protocol')` reads.

Each data frame exposes `metadata.frame_type` as `text` or `binary`. `read_header` and
`read_headers` read the opening response's header values that hold only printable ASCII and tabs,
including repeated values in their transport order; a value holding any other byte is left out.
These values belong to the frame's exact connection: accepted signaling frames
and quiesce-buffered frames retain that snapshot across suspension, reconnection and replay.
Headers are not copied into every frame and are not propagated to a relay unless mapped explicitly.
The connection is ingest-only; it declares no emitter envelope or `BATCH` clause.

This client reaches a TLS endpoint signed by its own certificate authority and pings it every 20
seconds; the connection offers two subprotocols and records the one its peer selects and each
frame's kind:

```plexus
CREATE WEBSOCKETS CLIENT market_feed
  MOUNT feed_tls VERSION 1
  CONFIG {
    endpoint = 'wss://stream.example.com/trades',
    ping_interval_ms = 20000,
    tls_ca_file = '{{ feed_tls }}/ca.pem'
  };

CREATE WEBSOCKETS CONNECTION INGESTOR market_trades
  FROM market_feed
  HEADERS { 'sec-websocket-protocol' = 'v2.trades, v1.trades' }
  MODE NO ACK
  ON QUIESCE BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST
  DECODE USING trade_codec
  TO trades
    INHERIT ALL
    SET protocol = read_header('sec-websocket-protocol'),
        frame_type = metadata.frame_type
    UNPARAMETRIZED
    FLUSH IMMEDIATE;
```

With no `idle_timeout_ms`, a peer that sends nothing for three ping intervals, 60 seconds here, is
reconnected when the client has kept its ping cadence. A client without `ping_interval_ms` only
answers its peer's pings and allows 30 seconds of silence. A missed client ping has the bounded
response opportunity described below.

The client's Nervix-owned `CONFIG` is strict: keys are written without quotes in exact lower case,
and an unknown, wrong-case, repeated, or quoted key is a syntax error at the key:

| Key | Contract |
| --- | --- |
| `endpoint` | Required `ws://` or `wss://` URL with a host, without a fragment and without user information. Its path and query are sent in the upgrade request. |
| `connect_timeout_ms` | Positive whole milliseconds for DNS, TCP, TLS and upgrade together; omitted means 30000. |
| `ping_interval_ms` | Positive whole milliseconds between client pings after signaling completes; omitted means only answering peer pings. |
| `idle_timeout_ms` | Positive whole milliseconds without an inbound frame before reconnecting, also bounding the response window of one catch-up ping after a missed client interval. When omitted, three configured ping intervals apply, or 30000 without configured pings. |
| `handshake_buffer_capacity` | Accepted signaling messages retained before readiness: 1–65535, default 16. A full queue backpressures the connection within the signaling `TIMEOUT`. |
| `max_message_size` | Positive whole bytes per message, in each direction: an incoming message, fragmented messages included, and each signaling message the client sends. At most 4294967295, default 67108864 (64 MiB). |
| `max_frame_size` | Positive whole bytes per incoming frame: at most 4294967295, default 16777216 (16 MiB). |
| `write_buffer_size` | Whole bytes of outgoing frames the transport collects before it writes them: 0–4294967295, default 131072 (128 KiB); `0` writes each frame at once. It also sizes the outgoing buffer described below. |
| `tls_ca_file` | Optional PEM CA file holding at least one certificate; only with a `wss://` endpoint. Its certificates are trusted beside the bundled WebPKI roots and the platform's native roots, never instead of them. |
| `tls_cert_file`, `tls_key_file` | Optional client identity files, supplied together; only with a `wss://` endpoint. |

The client's declared key schema refuses unknown, repeated or mistyped keys and TLS file keys with
`ws://`, and supplies the four declared defaults that `DESCRIBE CLIENT` shows. The WebSocket
configuration then refuses an endpoint with a fragment or user information, a count above its
maximum and three ping intervals beyond the schedulable bound. Durations obey the shared
schedulable physical-duration bound. Resource mounts and configuration templates keep their shared
client contract; rendered values are checked before commitment and again when opening the ingestor.
A ping write has a one-second physical budget and a failure triggers recovery.

No WebSockets key is declared confidential, but `DESCRIBE CLIENT` and `SHOW CREATE CLIENT` show an
`endpoint` that carries a query as `********`, because a query can hold a credential. The upgrade
never sends user information, so `CREATE WEBSOCKETS CLIENT` refuses an `endpoint` that carries it
with `'endpoint' must not carry user information`, without printing the value. A peer that needs
credentials receives them as a `HEADERS` field, such as `authorization`, or in the query.

`CREATE WEBSOCKETS CLIENT` requires each TLS file key, once its resource mount template is
rendered, to name a readable regular file. It also refuses a `tls_ca_file` that holds no PEM
certificate, with `client config key 'tls_ca_file' holds no certificate`: such a file adds no trust
root, so a private CA the client was meant to trust would surface only as a verification failure on
every connection. `REBIND RESOURCE` applies the same checks to the version it moves a client to.
The ingestor parses the files when it opens: a CA certificate it cannot parse, or a client
certificate chain and private key it cannot read or pair, fails the ingestor's start, which
`DESCRIBE INGESTOR` shows as its transient status. The server certificate is always verified
against the endpoint's host.

These checks read the file on the node that validates the statement. A mounted file is the pinned
version every node reads. A path outside a mount names each node's own file, and the ingestor does
not repeat the certificate check when it opens: a file that holds no certificate there adds no
trust root, and the bundled and native roots alone verify the server.

After signaling succeeds, the idle timer starts. An explicit idle timeout overrides the
ping-derived value. Every received frame, including a ping or pong, refreshes activity. Sending a
regular client ping or cancelling a read leaves the inactivity deadline in place.

The host may spend longer than that deadline handing a payload off, or the node may stop polling
the connection while busy. If the deadline expires after two ping intervals without either an
inbound frame or a successfully written client ping, Nervix has missed a full ping interval. It
writes one catch-up ping before judging the peer silent and gives the peer one idle-bound response
window, measured from that successful write. Further pings and read cancellation do not renew this
window. A received frame restores ordinary activity tracking; a peer that does not answer still
expires. The ping write retains its one-second bound.

This rule also applies with an explicit `idle_timeout_ms`. On-schedule pings do not extend the
ordinary idle bound. Without configured client pings, the deadline stays in physical time across
handoff and cancelled reads. A silent connection is closed and retried on the host's reconnect
cadence.

Closing it sends the peer a Close frame with status `1001` (going away) if the connection takes the
frame at once. Nervix waits neither to write the frame nor for the peer's reply, so a peer that has
stopped reading never delays the reconnect.
Choose a bound that permits the peer's expected idle periods or keepalive cadence. Three ping
intervals must fit the shared schedulable bound when they supply the deadline; the signaling
handshake has its own `TIMEOUT`.

Accepted signaling data stays in one bounded handoff until the handshake completes. The ingestor
then delivers those messages in order before reading new socket frames. In addition to the queue,
one accepted frame can wait for room, and the transport can assemble a message within its declared
message and frame limits. If a full handoff prevents signaling from completing, the signaling
`TIMEOUT` fails that connection and clears its undelivered handshake data before retrying. An
oversized incoming frame or message also ends the connection with a transient read failure;
reconnection supplies no durable replay guarantee. Ending it sends the peer a Close frame with
status `1009` (message too big) if the connection takes the frame at once. A frame that breaks the
WebSocket framing rules ends the connection the same way with status `1002` (protocol error), and
message text or a Close reason that is not valid UTF-8 with `1007` (invalid frame payload data). As
with the idle deadline, Nervix waits neither to write the frame nor for the peer's reply, so the
Close never delays the reconnect. A connection whose TCP has already ended or failed is released
without a Close.

What the client sends is bounded too. While it connects it sends the messages of its signaling
protocol's `SEND JAQ` programs; after that it sends only control frames: its pings, the pong that
answers each of the peer's pings, and the Close. A control frame carries at most 125 bytes (RFC 6455
section 5.5). The transport collects outgoing frames until it holds more than `write_buffer_size`
bytes, and every frame the client sends is written out at once. Beyond the write buffer, the
transport holds at most one frame of the largest message the client sends, which is
`max_message_size` bytes or 125 bytes, whichever is larger, and 14 bytes of frame header. A peer
that stops reading therefore holds the client back instead of growing its buffer. Each of the
client's own frames waits for room within its own budget: one second for a ping or a Close, the
signaling `TIMEOUT` for a signaling message. A pong that does not fit waits as the one reply to the
peer's latest ping, which RFC 6455 allows. A signaling message larger than `max_message_size` is
never written; it fails the handshake as described below.

A signaling handshake that fails ends its connection the same way, and the ingestor reports the
failure with its cause. A read that fails while signaling earns the status of the read failure
above. A frame a `FAIL JAQ` guard rejects earns status `1008` (policy violation), and the
protocol's `TIMEOUT` earns `1001` (going away), as the idle deadline does. A failure of the
client's own programs earns `1011` (internal error): a `SEND JAQ` program that does not produce
exactly one value, an output the protocol's format cannot encode, an output whose message is larger
than `max_message_size`, or a `CAPTURE` program that fails or produces no object. The ingestor
reports an oversized output with its program and size, for example `SEND JAQ program #1 encodes 19
bytes, above max_message_size 16`. A handshake whose TCP has already ended, or whose own write
failed, is released without a Close.

When the peer sends a Close during signaling, Nervix writes out what the transport already holds
and then the queued reply before releasing the connection, within the same one-second
control-frame budget used after readiness. The reply echoes
the peer's status and reason, and the resume failure retains both as typed values. The status
decides whether that failure is a misconfiguration or a transient one, as [WebSocket answers and
outcomes](#websocket-answers-and-outcomes) lists. A
Close without a status remains distinct from a stream that ended without one. The failed attempt
still discards its accepted payloads, and the host reconnects on the ingestor's
[retry cadence](#retry-cadence).

For `ws` and `wss`, each initial connection and resume resolves the URL host through the node's
asynchronous resolver. It tries the returned addresses in order within the configured
`connect_timeout_ms` budget for DNS, TCP, TLS and the opening upgrade. The upgrade still uses the configured URL for the HTTP Host
header, TLS server name, path and query; custom TLS roots and client identity remain in effect.
An address whose connection, TLS handshake or upgrade fails, including an answer other than
`101 Switching Protocols` and an opening response beyond the transport's limits under Driver
limits above, gives way to the next address within the same budget; only a refused subprotocol
offer ends the attempts at once.
An expired DNS answer is refreshed on a new attempt, while a healthy connection stays open.
Resolution, connection and read failures are transient ingestor failures, except where the server's
answer says that the setup is wrong, as [WebSocket answers and
outcomes](#websocket-answers-and-outcomes) lists. Nervix answers a peer's
Close before releasing the connection and reports any supplied code and reason in `DESCRIBE INGESTOR`;
EOF also triggers recovery. This `MODE NO ACK` ingestor reconnects on its
[retry cadence](#retry-cadence), the node's reconnect policy. A successful upgrade alone does not
reset the wait or clear the last failure: a delivered batch does. A peer that repeatedly connects
and closes without delivering a batch therefore receives the growing wait too. Cancelling or
stopping the ingestor drops a pending connection attempt. Both quiesce modes continue polling the
connection so keepalives and reconnect behavior remain live. A stop-reading mode is unavailable
because it would starve protocol maintenance and become a disconnect.

When the host suspends or closes the ingestor, it sends a Close frame and waits up to one second for
the peer's reply, including the time needed to write what the transport already holds and the
frame, before releasing the connection.
A peer that does not answer cannot hold shutdown indefinitely. Suspension retains queued payloads
from successful signaling and delivers them before opening a replacement connection. Terminal
close clears that queue even if the Close exchange fails or times out.

A `WEBSOCKETS CONNECTION` ingestor is a single-owner ingestor. It keeps its existing primary and
replica assignment through schedule recomputation while every assigned cluster node remains live,
just like Kafka, MQTT, and the other client ingestors. Creating or changing another runtime node, a
cluster node joining or being uncordoned, and a soft placement-policy change do not move its
outbound session. Failover, draining its owner, an explicit `RELOCATE`, or a newly effective
`REQUIRE COLOCATION` group can move it; a real move closes the former owner's session and opens a
new session on the new owner.
`HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT`, and `SYSLOG LISTENER` ingestors are different because
their listeners execute on every live cluster node.

A `WEBSOCKETS CLIENT` can declare `WITH SIGNALING PROTOCOL <name>` after its name. A server-side `WEBSOCKETS ENDPOINT` can declare the same clause
after its `PATH`.

A `WEBSOCKETS CONNECTION` ingestor opens with the declaration its client names when the ingestor
starts. A protocol created, or dropped and created again, in a running domain is therefore the one a
connection opens with once `ALTER WEBSOCKETS CONNECTION INGESTOR … SET CLIENT` gives it a client
that names that protocol.

A signaling protocol declares a wire format and expresses the whole handshake as
[JAQ](./schemas-and-codecs.md#jaq-transformations) programs:

```plexus
CREATE SIGNALING PROTOCOL bybit_subscribe
  FORMAT JSON
  ON CONNECT
  SEND JAQ '{op: "subscribe", args: ["publicTrade.BTCUSDT"]}'
  WAIT JAQ '.op == "subscribe" and .success == true'
    FAIL JAQ 'select(.success == false) | .ret_msg'
    ACCEPT DATA
  TIMEOUT 5s;
```

Steps run strictly in the order they are written: a step completes before the
next one starts, which is what lets a request depend on an earlier reply. A
`SEND` step writes its frames; a `WAIT` step blocks until every matcher it lists
is satisfied, in any arrival order.

Each `SEND JAQ` program must produce exactly one value, sent as a frame in the
declared format. `JSON`, `YAML`, `TOML`, `XML`, and `RAW` travel as text frames;
`CBOR` and `PROTOBUF` travel as binary frames. A `RAW` program must produce a
string, which is sent verbatim — that is how plain-text handshakes are
expressed.

Every incoming frame is decoded with the same format into exactly one value,
which for `XML` is the frame's root element, and offered to the current step. A
textual format also reads payloads delivered as binary frames, since peers
commonly frame text that way; a binary format reads binary frames only.
Failure matchers run first, so a rejection is never swallowed by a lenient
acknowledgement matcher: a `FAIL JAQ` guard on the step is checked before the
protocol-wide one, and the first to produce a value that is neither `null` nor
`false` aborts the handshake carrying that value as the reason. The reason is the
value itself when it is a string and its JSON text otherwise, cut on a character
boundary after its first 512 bytes and marked with `…`, so a peer cannot grow the
ingestor's diagnostic without bound. Otherwise the
step's outstanding matchers are tried and the first satisfied one is consumed.
Because matchers assert only the fields they name, acknowledgements carrying
connection ids, timestamps, or echoed parameters still match.

A matcher that errors on a frame of a different shape counts as a non-match
rather than a connection failure. On timeout, the error names the matchers the
current step was still waiting on.
Invalid signaling programs fail validation with the protocol, clause, step, and compiler cause.
Handshake send, capture, encoding, and transport failures retain their causes in the ingestor
diagnostic. A failed handshake delivers no frame to the relay. A `WEBSOCKETS CLIENT` connection
whose handshake fails ends with a Close frame naming why, with the statuses listed above.

#### WebSocket answers and outcomes

Where a server refuses a `WEBSOCKETS CONNECTION` ingestor or ends its connection, the server's answer
says whether the ingestor only has to wait or an operator has to change something, such as the login,
the permission, the client's certificates or what the client sends first. `DESCRIBE INGESTOR` shows
`misconfigured: <failure>` or `transient error: <failure>`.

| What the connection met | Shown as | `<failure>` |
| --- | --- | --- |
| A `401` or `403` to the opening upgrade: the server refuses the client's access | misconfigured | `the WebSocket endpoint at 203.0.113.7:443 refused the upgrade with HTTP status 403 Forbidden` |
| A failure of TLS while the connection opens: a certificate the client does not trust, a client identity the server refuses, or a server that speaks no TLS | misconfigured | `TLS with the WebSocket endpoint at 203.0.113.7:443 failed: invalid peer certificate: UnknownIssuer` |
| A Close with code `1008` (policy violation) | misconfigured | `WebSocket peer closed with code 1008: subscribe first`, or during signaling `peer closed before signaling completed with code 1008: subscribe first` |
| Any other HTTP status to the opening upgrade, such as `404` or `503` | transient error | `the WebSocket endpoint at 203.0.113.7:443 refused the upgrade with HTTP status 503 Service Unavailable` |
| A Close with any other code, such as `1001`, `1011`, `1012` or `1013` | transient error | `WebSocket peer closed with code 1012: service restart` |
| A Close without a code, or a connection that ended without a Close or broke | transient error | `WebSocket peer closed without a status`, `WebSocket peer ended its connection`, or the transport's own cause |
| An address that accepts no connection, or breaks it while it opens | transient error | `opening a connection to the WebSocket endpoint at 203.0.113.7:443 failed: IO error: Connection refused (os error 111)` |
| A failed name lookup, or an opening that runs out of `connect_timeout_ms` | transient error | The lookup's own cause, or the elapsed deadline |
| A message a `FAIL JAQ` guard of the signaling protocol rejects, or a handshake that outlasts its `TIMEOUT` | transient error | `signaling rejected by FAIL JAQ matcher '.error': subscription refused` |

After a transient failure the ingestor waits the next wait of its [retry cadence](#retry-cadence).
After a misconfigured one it starts at the node's `--connector-reconnect-initial-delay` and grows toward
`--connector-reconnect-max-delay` until an operator repairs the setup. A setup refused by the upgrade's answer, by TLS or by a
Close during signaling clears once a connection is ready. A server that closes a ready connection with
`1008` lets each new one in first, so that failure stays shown until the ingestor takes in a batch.

An endpoint's name can resolve to several addresses, and the ingestor connects to the first that
accepts it. Where none does, an address that refused the client's access or failed its TLS decides
the failure, whatever the other addresses met. A signaling protocol's `FAIL JAQ` guards and its
`TIMEOUT` judge the messages the two sides exchange. They are no answer of the transport, so what
they end stays a transient failure.

### Data Arriving During The Handshake

Peers commonly start streaming before they finish acknowledging. `ACCEPT DATA`
marks when incoming data becomes payload to retain during signaling:

```plexus,ignore
ON CONNECT ACCEPT DATA                                  -- from the first frame
WAIT JAQ '<matcher>' [FAIL JAQ '<matcher>'] [CAPTURE '<program>'] ACCEPT DATA
```

On `ON CONNECT`, acceptance starts with the first frame. On a `WAIT` step, it starts after every
matcher in that step has succeeded. To retain data after one subscription is confirmed while
another is still outstanding, use separate `WAIT` steps: mark the first with `ACCEPT DATA` and
wait for the second afterward, as in the captured-state example below.

Before acceptance starts, unmatched data frames are discarded. After acceptance starts, an
outbound `WEBSOCKETS CONNECTION` ingestor holds payloads in its bounded handshake queue, whose
`handshake_buffer_capacity` defaults to 16 messages. A full queue holds back further accepted
data within the whole handshake's `TIMEOUT`. The ingestor reports readiness only after all
signaling steps succeed, then delivers the retained messages in order before reading new socket
frames. A failed or cancelled handshake discards that attempt's queue. Without `ACCEPT DATA`,
unmatched frames are discarded throughout signaling and ordinary payload reads begin after the
handshake succeeds.

A `WEBSOCKETS ENDPOINT` hands each accepted payload to its ingestors as it arrives, during signaling
as after it, and answers it the same way. A payload that no ingestor takes and no answer reports
closes the connection with 1013 without finishing the handshake.

### Sequencing And Captured State

`CAPTURE` records values from the frame that satisfied its matcher, and every
program can read what has been captured so far through the `$state` variable:

```plexus
CREATE SIGNALING PROTOCOL exchange_login
  FORMAT JSON
  ON CONNECT
  SEND JAQ '{op: "auth", key: "..."}'
  WAIT JAQ '.op == "auth" and .success' CAPTURE '{token: .data.token}'
  SEND JAQ '{op: "subscribe", token: $state.token, id: 1}',
           '{op: "subscribe", token: $state.token, id: 2}'
  WAIT JAQ '.id == 1' ACCEPT DATA
  WAIT JAQ '.id == 2'
  TIMEOUT 5s;
```

`$state` starts as an empty object; each `CAPTURE` must produce an object, whose
entries are merged in with later values winning. A capture that fails or yields
a non-object fails the handshake, because its matcher already accepted the frame.
`CAPTURE` attaches to a single-matcher `WAIT` only, since it describes the one
frame that matched.

A handshake may wait before it sends anything, which is how a server-initiated
challenge is answered — wait for the challenge, capture it, then reply:

```plexus
CREATE SIGNALING PROTOCOL challenge_response
  FORMAT JSON
  ON CONNECT
  WAIT JAQ '.challenge' CAPTURE '{nonce: .challenge}'
  SEND JAQ '{op: "answer", nonce: $state.nonce}'
  WAIT JAQ '.accepted'
  TIMEOUT 5s;
```

The `TIMEOUT` is one budget for the whole handshake, and captured state lives
only for its duration — it is never logged, and does not reach ingestion.

`PROTOBUF` signaling declares its resource, the version it compiles, and one message type per
direction:

```plexus,ignore
CREATE SIGNALING PROTOCOL protobuf_subscribe
  FORMAT PROTOBUF USING RESOURCE proto_bundle VERSION 1
    CONFIG {file = 'signaling.proto', include = '.'}
    SEND MESSAGE 'nervix.test.Subscribe'
    WAIT MESSAGE 'nervix.test.Ack'
  ON CONNECT
  SEND JAQ '{id: 1}'
  WAIT JAQ '.id == 1'
  TIMEOUT 5s;
```

`VERSION` is mandatory. `VERSION LATEST` binds the highest completed version when the statement is
applied, and the protocol stores that number. `SHOW CREATE SIGNALING PROTOCOL` renders it. `CONFIG`
accepts only the four unquoted lower-case keys `file`, `files`, `include`, and `includes`; any
other key, another letter case, or a quoted key is a syntax error when the statement is parsed. A
version whose sources do not compile, or do not declare both messages, is refused before anything is
stored, also by `REBIND RESOURCE`.

Protobuf decoding is permissive: unknown fields are kept and missing fields take
their proto3 defaults, so nearly any binary frame decodes as the `WAIT MESSAGE`
type. Write matchers that test meaningful field values rather than relying on a
decode failure to reject a frame.

## Instancing

The following entities declare `INSTANCES`; presence and defaults follow the vocabulary.

<!-- connector-matrix:instancing:start -->
| Entity | Capability | INSTANCES |
| --- | --- | --- |
| KAFKA TOPIC | per_transport_partition (PER TRANSPORT PARTITION requires OFFSET BY DOMAIN) | optional; default 1 |
| PULSAR TOPIC | per_transport_partition (a count above one requires TYPE SHARED or KEY_SHARED) | optional; default 1 |
| MQTT TOPIC | instances | optional; default 1 |
| NATS SUBJECT | instances | required |
| RABBITMQ QUEUE | instances | optional; default 1 |
| SQS QUEUE | instances | optional; default 1 |
<!-- connector-matrix:instancing:end -->

`Single`, `Instances`, and `PerTransportPartition` are entity capabilities. A `Single` entity
accepts no `INSTANCES` clause. `Instances` permits a fixed count; `PerTransportPartition` also
permits `INSTANCES PER TRANSPORT PARTITION`. KAFKA TOPIC and PULSAR TOPIC declare
`PerTransportPartition`, because their transports keep partitions that Nervix observes. NATS
SUBJECT, RABBITMQ QUEUE, SQS QUEUE and MQTT TOPIC declare `Instances`: their transports have no
partitions, so their instances compete for the same subject, queue or topic. Polling, connection,
listener, and client-producer entities declare `Single`. [Partitioned
Branches](partitioned-branches.md#instances) describes how instances correspond to parametrizer
partitions and how placement treats each form.

A transport without partitions is not followed even when an operator splits it into several
queues, subjects, topics or channels and publishes each key to one of them. Such a layout is a
convention of the broker configuration or the publishers that Nervix cannot observe: its count
would only be declared, growth and a key routed to two shards would go unnoticed, and a change has
no point at which state could move safely. Declare `INSTANCES <n>` where the entity accepts it, and
let the parametrizer's `PARTITIONS n` divide the keys.

`INSTANCES <n>` uses a positive 64-bit count (1 through 18,446,744,073,709,551,615). Before
placement, Nervix refuses a count whose execution-unit entries cannot be addressed on the target.
The declaration and its encodings retain the complete count. Nervix schedules each global index `0..n-1` as an
independent execution unit with its own primary, replicas, readiness, intake buffer, ACK roots,
branch lifecycle and metric checkpoints. Eligible nodes share the primary work; when fewer nodes
are available, several instances can run on one node. A hard whole-entity colocation rule can
require all its units to share an owner. Connector identities retain the global index when a unit
moves; an owner never renumbers its local instances. Broker competition retains the transport's
own subscription and delivery guarantees.

`INSTANCES PER TRANSPORT PARTITION` creates one instance per Nervix partition of the parametrizer
its routes parametrize by, and deals the transport's partitions among them: transport partition `k`
is read by instance `k mod n`. Every constructing route must target the same ordered key-field
contract and partition count. Parametrizer names and retention settings may differ. At least one
route must be parametrized; additional unparametrized routes do not define its partition structure.
Instance `p` is colocated with partition `p` of every constructed relay. A parametrizer with one
partition places instance `0` with the relay's `Single` unit and deals it every transport partition.
Under an [inherited parametrizer](partitioned-branches.md#inherited-partitions), instance `p` reads exactly the transport
partitions of parametrizer partition `p`, so no record crosses a node. Under a parametrizer that
divides its keys by fingerprint (`PARTITIONS n`), a transport partition still carries keys of every
parametrizer partition, and a record travels once to its key's partition.

For Pulsar, every subscription type deals partition topics this way: each instance subscribes only
to the partition topics dealt to it, and an instance dealt none stays idle. An idle instance reads
nothing and wakes for nothing until Nervix stops, pauses or replaces it. Its instances wait,
without reading, until the leader has observed the topic's partitions, and a later change of that
count deals the partition topics again. An unpartitioned topic is one transport partition, read by
instance `0`. A fixed count above one instead requires `TYPE SHARED` or `KEY_SHARED`, as the
`PULSAR TOPIC` declaration states, because each of those instances joins the whole topic's
subscription as one more consumer; see [Subscriptions and consumers](#subscriptions-and-consumers).

For Kafka, `PER TRANSPORT PARTITION` requires `OFFSET BY DOMAIN`, as the `KAFKA TOPIC` declaration
states. Completion and the console's ingestor form offer the form only after `OFFSET BY DOMAIN`, and
the statement grammar refuses it after `OFFSET BY CONSUMER GROUP`, naming the offsets the form needs
and the offsets the statement writes. An alteration that would leave the two together, such as
`SET OFFSET BY CONSUMER GROUP` on an ingestor that runs `INSTANCES PER TRANSPORT PARTITION`, is
refused with the same message. Each unit owns the offsets of the
topic partitions dealt to its global index, and commits through the originator on that unit's
primary. An `OFFSET BY DOMAIN` unit that starts before the leader has committed the topic's
partitions for it waits, asking the broker nothing, until its node installs the change that commits
them, and then reads at once. Changing a domain-offset ingestor's unit count preserves its recorded positions while
running or stopped. Nervix drains the affected units and prepares their redistributed state on the
new primaries and replicas before publishing the layout. A failed preparation retains the preceding
layout. Changing the broker topic's partition set with a fixed instance count retains its existing
rebalance and checkpoint contract.

`DESCRIBE INGESTOR <name>` reports every instance with its node, running state and readiness.
`SHOW INGESTORS` and `SHOW CLUSTER STATUS` list the unit-qualified owners. Generic edge metrics and
ingestor-specific intake metrics carry the `instance` label; see
[Metrics And Observability](metrics-and-observability.md#metric-labels). Moving or stopping one
instance ends its exact ingestor lifetime and leaves sibling ingestor tasks, ACK roots and readiness
handles installed. A count change retains complete metric histories exactly once, with their
original instance and physical-node labels. A retired instance's history remains visible while
one of the current units owns its checkpoint.

The instances of a `KAFKA TOPIC` ingestor under `OFFSET BY CONSUMER GROUP` are members of one group
and share its `START AT`: whichever instance takes a partition the group holds no usable offset for
starts it there, and a partition that moves to another instance resumes from the group's committed
offset. Under `OFFSET BY DOMAIN` the domain's start point places every partition, whichever instance
the schedule assigns it to.

### Inspecting Transport Reads

Read `DESCRIBE INGESTOR`'s `source:` section and the matching Prometheus families for transport
reads, polls, endpoint requests, acknowledgement and lifecycle outcomes. A Kafka read counts its
raw payloads before the filter runs. `HTTP REQUEST` and `PROMETHEUS QUERY` polls report empty
answers and elapsed poll duration. Graph `outgoing_edges` measure the rows and batches sent to
each `relay`. [Connector Interaction Metrics](metrics-and-observability.md#connector-interaction-metrics)
defines the families, labels, timing and replay accounting.
