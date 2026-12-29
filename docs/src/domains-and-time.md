# Domains And Time

*Plexus, the Nervix graph definition language.*

Every runtime graph in Nervix runs inside a domain.

This chapter describes the public language and runtime behavior. See
[Domain Clock](./domain-clock.md) for the internal clock architecture.

Nervix currently supports:

- `CREATE PACED DOMAIN <id> WITH PERIOD <duration> SKEW <duration>;`
- `CREATE UNPACED DOMAIN <id>;`
- `CREATE DOMAIN <id>;`

`CREATE DOMAIN <id>` is the short spelling for `CREATE UNPACED DOMAIN <id>`. Each creation
form accepts trailing [entity labels](entity-labels.md). `DESCRIBE DOMAIN` exposes them on
the selected domain.

Domain creation is never transaction content. A transaction is bound to one already-existing
domain, so `CREATE DOMAIN` runs on its own before `BEGIN`; queueing it is rejected. See
[Replicated Plexus Transactions](control-plane.md#replicated-plexus-transactions).

## Duration Literals

A duration literal can contain several number-and-unit spans, such as `13m 49s` or
`1h 2m 3s 4ms 5us 6ns`. Fractional spans such as `1.5s` are supported too. The spans add
together without losing nanosecond precision. Canonical Plexus may render a duration using
several spans, and that text is accepted wherever a duration literal is expected. The following
clause remains separate: for example, `PERIOD 1m 30s SKEW 250ms` names two durations.

A clause writes this form for a length of time that is a fixed part of its statement, such as
`TTL 5m` or `FLUSH EACH 100ms`. A `DURATION` value, which a field holds and an expression computes,
has a literal of its own with fewer spellings, described under [Duration
Literals](filter-map-functions.md#duration-literals) in Expression Functions;
[Durations](schemas-and-codecs.md#durations) describes the type.

Each consumer still applies its own bounds. Cluster parameters use the limits in
[Node Settings](node-settings.md#committed-parameter-changes); paced domain periods and skews
use the limits below.

## Paced Domains

Paced domains maintain a domain clock.

`PERIOD` must be positive and no larger than `18446744073709551615ns`. `SKEW` may be zero but must
fit in that same 64-bit nanosecond duration range. Invalid durations are rejected before the domain
is stored. Duration text anywhere in Plexus whose spans could add up to 18446744073709551615 seconds,
however they are written, is rejected: a duration literal when the statement is parsed, and a
duration string argument, such as the delay of `PERCENTILE_LINEAR_HISTOGRAM`, when the statement is
validated.

While the domain is running:

- Nervix produces domain ticks
- paced ingestors admit records whose effective timestamp falls within `SKEW` of an eligible
  logical tick center

Centers are `origin + n × PERIOD`, where `origin` is the committed logical start and `n` is
nonnegative. The current domain mapping determines the reached frontier. Only the newest 256
positions through that frontier are eligible; position zero is eligible immediately on start.
`SKEW` is an inclusive logical-time distance: an event exactly at either edge is accepted.
Overlapping windows admit their union, while gaps between windows reject events.

Admission reconstructs these positions from the installed mapping. Delayed, missing, or coalesced
tick notifications do not change eligibility. A hypothetical future center is never eligible:
an event can extend past the last reached center only by its declared `SKEW`. An event before
the origin can be admitted within the origin's tolerance while that position remains eligible.
`TIME RATE` changes when the frontier advances in real time; it does not scale source timestamps,
`PERIOD`, or `SKEW`.

Paced time is also important for expiration:

- branch TTL uses domain logical time in paced domains, including the relay owner's cluster-wide
  branch-presence decision
- materialized-state cleanup follows the same logical-time rule
- deduplication expiry, reorder and correlation retention, window completion, and guest-requested
  WASM timeouts are logical deadlines on the same clock
- a branch's TTL counts from the domain time at which the last record it accepted was finished, so a
  record that waits, for a destination, a match or a missing state, spends none of it

The maintenance scan that releases expired branches and the snapshot wakeups that persist
branch-local state run on the physical clock, and so does the WASM executor's own safety timeout.
An ingestor's [`RATE LIMIT`](ingestors.md#rate-limits) allowances refill and wait on the node's
physical monotonic clock too: a rate limit caps what an ingestor takes from its transport per real
second, so neither `TIME RATE`, a paced frontier nor a stopped domain clock changes it.
Their predicates still compare logical deadlines, so a scan never expires a branch early: its
interval is release latency measured after the logical boundary, reported separately from the TTL
itself. See [TTL](relay.md#ttl).

Deterministic Roto UDFs preserve reproducibility when paced input is replayed at an accelerated
time rate. See the [deterministic-by-default and `VOLATILE` contract](udfs.md#nulls-errors-and-volatility),
including common-subexpression reuse and the rule that user code is never constant-folded.

## Unpaced Domains

Unpaced domains do not produce ticks.

Ingestors in an unpaced domain admit records as they arrive, and branch TTL uses wall clock time.

## Placement Rules

Placement belongs to named rules in the active domain. Create a domain, then use a domain-wide
rule to express a policy on all eligible hops:

```plexus
CREATE PACED DOMAIN production WITH PERIOD 1s SKEW 100ms;
CREATE PLACEMENT prefer_local DOMAIN WIDE PREFER COLOCATION;
```

Domain-wide and corridor rules share ordinary rank precedence and per-hop validation. Hard and
preferred colocation require a data-independent unit correspondence; a competing-consumer intake
into a partitioned relay permits only `NEUTRAL`. A stronger neutral corridor can carve that hop
out of a broader rule. [Placement Across Units](partitioned-branches.md#placement-across-units)
describes the hop classes.

A newly effective hard requirement can move corresponding execution-unit groups during graph
activation. Soft policies influence future decisions and preserve existing assignments. With no
rule on a hop, ordinary scheduler heuristics apply. See [Placement Policies](placement.md) for
unit classes, path-gated coverage, rank resolution and inspection.

A node rule selects the cluster nodes a runtime node may run on, or should prefer, by their
committed records:

```plexus
CREATE PLACEMENT eu_only DOMAIN WIDE REQUIRE NODES WHERE tag('zone') = 'eu';
```

A running domain refuses a change that would put an executing unit on a node its rules do not
admit. A stopped domain accepts the rule, and its next `START` places every unit on an admitted
node first. See [Node Rules](placement.md#node-rules).

## Start And Stop

Domain lifecycle commands apply to the active domain:

- `START;`
- `START AT NOW [TIME RATE <float>];`
- `START AT <rfc3339_timestamp> [TIME RATE <float>];`
- `STOP;`
- `STOP ENFORCE AFTER <duration>;`
- `STOP CANCEL AFTER <duration>;`
- `SYNC <level> [CANCEL AFTER <duration>];`, with a level of [Saving A Domain On
  Request](#saving-a-domain-on-request)
- `CANCEL '<id>';`
- `ENFORCE '<id>';`
- `SHOW OPERATIONS;`

`START` and `STOP` switch the domain's processing on and off; they change none of its
configuration, so they never run inside a transaction. Between `BEGIN` and `COMMIT`, queuing either
is refused at once with `START cannot be queued in a transaction; START and STOP run on their own,
after COMMIT` (or the same for `STOP`), and the open transaction keeps every statement it already
holds. Each runs on its own as one command under its own execution reference, after `COMMIT` or
`REVERT`.

Important runtime consequences:

- `START;` resumes from persisted domain-owned runtime state when an ingestor supports it
- `START AT NOW` reinitializes paced time and domain-owned ingestor offsets from current wall clock
- `STOP` preserves persisted runtime state
- `START` clears materialized relay state for the active domain before new execution proceeds
- When an ephemeral activation expires, the leader stops every running domain through the same
  graceful stop, forced a fixed 60 seconds after the expiry, and `DESCRIBE DOMAIN` reports
  `stopped by licensing: <reason>` until the next `START`, which is refused while the licensing
  stop gate stays closed (see [Cluster Licensing](node-settings.md#cluster-licensing))

### Stopping A Domain

A `STOP` is graceful and has no time limit of its own. It runs in this order:

1. **Intake stops.** On every node the domain's ingestors stop taking input, whatever their
   `ON QUIESCE` mode, its generators stop producing, and its client producers stay attached with
   admission suspended. What an ingestor had already read when the stop reached it still comes in.
   The domain's endpoints are withdrawn, so a request that arrives later is answered `404`; one that
   reached an endpoint without being admitted is answered `503`, and a request admitted before the
   stop gets its real answer. The domain shows `status: stopping`.
2. **Messages in motion finish.** The domain's graph keeps running, and so does its clock. Every
   collector, route buffer and emitter buffer is flushed whatever its cadence, and a publish attempt
   already on the wire runs to its outcome. While the domain runs, an emitter retrying a record or
   an emitter or reingestor waiting on `REQUIRED WAIT` leaves its further input in its relays so
   later batches stay in arrival order behind the blocked one. While the domain stops on every node,
   it takes that queued input too, so neither a destination that is down nor missing required state
   holds the stop open: the records behind the retried or waiting one, in the relay, in a route
   before it or in a request that waits for room, all move on into the emitter or reingestor in
   arrival order, and every other consumer of those relays gets its share of them. If missing state
   arrives while the stop drains, the waiting records resume in arrival order before the stop rests.

   The stop waits, with no limit, until nothing is in motion: no ingestor still finishing a read, no
   admitted request or client batch still on its way to a relay, no step in hand, no batch in a
   relay, no publish on the wire, and no acknowledgement on its way to its source. A record can be
   delivered on another node than the one that read it, so its acknowledgement first crosses back to
   that node, and the ingestor there then confirms the position to its transport, as a Kafka
   ingestor commits its offset. Once a graceful `STOP` has answered, a source that takes
   acknowledgements was told of every record whose delivery the stop waited for, and `START` brings
   none of them again. A confirmation the transport refuses, or does not answer by its deadline,
   ends there, and the transport delivers that record again after `START`.

   Once every node has finished releasing work in motion and the stop begins confirming that nothing
   still moves, processors that start results on a timer — windows and WASM guests — come to rest
   and branch expiration pauses on every node. A result that falls due from that point on stays in
   the branch's saved state instead of entering a graph that is about to end: `START` restores that
   state and sends the result once. If `STOP CANCEL AFTER` or `CANCEL` calls the stop off instead,
   the resting units wake up with the domain and send what fell due meanwhile, once.
3. **Held work is cut and reported.** Work that cannot move on does not hold the stop open: messages
   a `REQUIRED WAIT` retains, records an emitter holds for a retry with those that waited behind
   them, and rows a reorderer or correlator holds until their time or their partner. Until each kind
   has a saved form, the stop cuts it as stopping always has: its sources hear "not processed", so
   an acknowledged source delivers it again after `START` and a `MODE NO ACK` source loses it. The
   rows a window retains are not held work: the window confirmed each as it admitted it, so they
   stay in its saved state, nothing about them is cut and no source sends them again. Because
   windows and WASM guests rest once confirmation begins, a result that falls due between
   confirmation and teardown stays in that saved state too, so the stop cuts nothing for it and
   `START` sends it once. A reorderer
   saves the rows it holds only so that a crash does not lose them: the stop cuts them, and its last
   copy is an empty one, so no row returns beside the one its source sends again. What an
   ingestor's pause buffer still retains at the stop is discarded.
4. **The domain's tasks end** and the final snapshot is written. Apart from what step 3 cuts, a
   graceful stop negatively acknowledges nothing and drops nothing.

`STOP ENFORCE AFTER <duration>;` ends the domain's tasks at once once its time has passed: work
still in motion is answered "not processed", the last snapshot of every processor's branch state is
left as it was, and the answer says the stop was enforced and lists what it cut. For a Kafka
ingestor with `OFFSET BY DOMAIN`, enforcement also ends any wait for state replicas to confirm a
committed reading position (in both `MODE NO ACK` and `MODE ACK SEQUENTIAL`): a position the
replicas do not already hold counts as not confirmed, while a position they already hold still
counts as confirmed. A planned `STOP` without `ENFORCE` continues waiting for live replicas on a
unit its node still owns. A request or a
client batch that an ingestor still has in hand is cut too, and its client hears that the outcome is
unknown, because some of its records can have reached the graph already. A window branch continues
from that snapshot after `START`, without the rows it confirmed after it ([Window Acknowledgements
And Recovery](processors.md#window-acknowledgements-and-recovery)). A reorderer branch continues
with the rows it held at its last snapshot, although the answer lists them as cut: their sources
were told that they were not processed, so a source that sends them again has them passed on twice,
and the rows of a `MODE NO ACK` source are not lost ([Held Rows When A Node Is
Lost](processors.md#held-rows-when-a-node-is-lost)). A zero duration enforces at once. `STOP CANCEL
AFTER <duration>;` withdraws its request once its time has passed: a domain left with no request
runs on, intake resumes, its endpoints are published again, and nothing is cut. The answer of a
cancelled request fails, says it was cancelled and names what the stop was waiting for. A statement
carries at most one of the two clauses; each counts from when its command was admitted.

A `STOP` that finds the domain stopping joins its stop as a request of its own. The earliest
`ENFORCE` of any request ends the stop for all of them, and a `CANCEL` withdraws only its own
request. The licensing stop is one more request, forced 60 seconds after the expiry in committed
licensing time, which no `CANCEL` withdraws. While a domain stops, it refuses every other change:
`START`, `ALTER`, transactions, `DROP`, `BACKUP` and relocation are refused until the stop ends or
is called off, and the refusal names every waiting request with the two commands that end it.

#### Ending A Waiting Operation By Hand

A `STOP` or a [`SYNC`](#saving-a-domain-on-request) that waits can be ended at any time, from any
session, by the id of its request. The id is the execution reference the statement was sent under.
It is printed as soon as the statement begins to wait, and `SHOW OPERATIONS`, `DESCRIBE DOMAIN`,
`SHOW CLUSTER STATUS` and the domain record that clients receive list it with since when it waits.
Only the leader runs a `SYNC`, so only a session on the leader finds one in these lists.

- `CANCEL '<id>';` withdraws a `STOP`, as its `CANCEL AFTER` would. Other requests of the same
  stop keep waiting. Once no request is left the stop is called off: the domain runs on, intake
  resumes and nothing is cut. The withdrawn `STOP` fails, names the `CANCEL` that withdrew it and
  what it was still waiting for.
- `ENFORCE '<id>';` ends the stop at once, as an `ENFORCE AFTER` that came due would. Every request
  of that stop answers, names the request that was enforced and lists what was cut. The `ENFORCE`
  itself answers with the same typed stop report.
- `CANCEL '<id>';` calls off a `SYNC`, and only that one. The `SYNC` fails at once and says how far
  each partition came, and what was saved stays saved. The `CANCEL` answers with what the statement
  was waiting for. Its own answer comes once [every live node has applied
  it](command-completion.md#all-live-node-barriers), as for every durable command, so it can take
  longer while a server that was just lost still counts as live. `ENFORCE '<id>';` refuses a `SYNC`,
  because a copy that is missing cannot be forced.

Each id ends exactly once: a cancel, an enforce and the stop's own completion are decided in one
order by the cluster, and a command that comes after the decision is refused because the operation
is not waiting. The leader that runs a `SYNC` decides in the same way between a cancel and the
statement's own end. An unknown id, a command that finished and a command that waits for nothing
are refused the same way, and the refusal says which it is. A `SYNC` leaves no record, so the id of
one that ended is refused as unknown: `no command with the id '<id>' is known, and a SYNC that ended
leaves no record`. The licensing stop has no id, so nothing calls it off. `CANCEL` and `ENFORCE`
run as durable commands under execution references of their own, so a leader change neither loses
nor repeats them, and they never run inside a transaction.

`SHOW OPERATIONS;` lists every waiting request of the cluster, then what each waiting operation
still waits for per node and entity. It is served by the leader, which knows what a stop waits for
and runs every `SYNC`. Its typed result has two sections:

- `operations` has `id` (absent for the licensing stop), `kind` (`stop` or `sync`), `domain`,
  `since` and `clause`.
- `waits` has `id`, `domain`, `node`, `entity_kind`, `entity`, `waits_for` and `items`. The `id`
  names the one `SYNC` that waits, and is absent for what every request of a domain's stop waits
  for. The `node` is absent while no server runs a partition that a `SYNC` waits for. `items` counts
  the work in motion a stop waits for, and for a `SYNC` the partitions of the entity that wait for
  the same there.

Every answer says how the stop ended and what it cut, node by node and entity by entity. A stop
that cut nothing answers `stopped domain '<domain>': every message in motion finished`; an enforced
one names the request that enforced it. A clause per reason then lists the cuts, each entity once
with every kind it lost, as `<node>: <kind> '<entity>': <what> (<count>), <what> (<count>)`: `cut by
enforcement` for work in motion an enforcement ended, `cut because it cannot be saved yet` for the
held kinds of step 3, and `discarded with the ingestor session` for what an ingestor's pause buffer
still retained. A node has at most one count of an entity for each kind.

Work in motion is listed under the state it was in, the states `DESCRIBE DOMAIN` names while the
stop waits. Each count has its own unit:

| In the answer | What it counts |
| --- | --- |
| `steps and batches in hand` | Steps a node was running, requests and client batches an ingestor had admitted and not yet handed to its routes, and batches a node had queued, collected or buffered for a route |
| `batches being delivered` | Batches a relay held for consumers that take them; a batch waiting for attached and for detached consumers counts once for each of the two |
| `a relay admitting a batch` | The relay itself, once, when it took a batch while its node looked at what the domain held |
| `records still to publish` | Records an emitter held to publish and its connector had not confirmed, the records of a publish on the wire included |
| `publishes on the wire` | Publish attempts an emitter had on the wire, each one attempt however many records it carries |

An emitter's records are counted one by one, as `records still to publish` and as the undelivered
records of a retry alike. A record counts until its connector confirms it as delivered, however much
of its batch is left. A rejected record counts until its message error is handled, and a record a
connector staged counts until its commit ends. What confirms a record is its connector's own, and a
stop looks no further: an HTTP emitter confirms each record with its successful response, and a
broker's emitter with what its `MODE` and its client wait for. A `DROP` of the emitter counts its
undelivered records the same way.

While the stop waits, `DESCRIBE DOMAIN`, `SHOW OPERATIONS` and `SHOW CLUSTER STATUS` can name one
more state, `acknowledgements still on their way to their source`. It is one count for the whole
node rather than for an entity: rows whose outcome the node already knows, and whose source has yet
to take it. An enforced stop does not list them as cut, because the domain finished those records.
It can still end before their source was told, and the source then delivers them again after `START`,
so an enforced stop can repeat a delivered record.

The counts of these states overlap. A record whose publish is on the wire is still to be published
and is still part of the step that publishes it, so `STOP ENFORCE AFTER 0s;` can answer `cut by
enforcement: node-1: emitter 'published': steps and batches in hand (1), records still to publish
(1), publishes on the wire (1)` for one record. The counts of different states never add up to a
number of records: read each as what its own state held. A completed stop waited for all motion, so
it lists only two of these states, and each only when held work moved again after its drain had
rested. One is a relay admitting a batch, as when the time of a reorderer's rows comes. The other is
a publish on the wire: a retry began an attempt, and its destination had not answered when
`DOMAIN_DRAIN_TIMEOUT` ended the emitter's time to finish. Nobody enforced such a cut, and its
clause says `cut while still in motion`.

Held work is listed where it rests. A record that waited behind a retry reaches its emitter as the
domain stops, so the answer names that emitter, and not the relay, route or ingestor the record
waited in. `STOP` of a domain with one order that a web service refuses and two that wait behind it
answers `cut because it cannot be saved yet: node-1: emitter 'published': an emitter's undelivered
records (3)`.

A destination can come back while the domain stops. While the stop is still draining other work in
motion, a retry that comes due publishes as usual, and its records are delivered and confirmed to
their source. Once the stop enters its confirmation step to verify that nothing is in motion, each retrying
emitter rests and begins no further retry attempts until the stop ends or is called off; if the
stop is called off, retrying emitters resume immediately. Any publish that was
already on the wire before the emitter rested finishes and confirms its source before the stop
concludes that the domain is at rest, and if teardown begins with an attempt still on the wire, the
emitter lets that attempt run to its outcome before counting what it still holds. A record that
fails in an emitter once its node has listed what the rest of the graph holds counts there too, and
reaches no `ON … ERROR` arm. A completed stop therefore never delivers a record without telling its
source and never lists a record its connector confirmed. Only an attempt whose destination gives no
answer within `DOMAIN_DRAIN_TIMEOUT` ends with its outcome open: its records are listed as
undelivered, and `publishes on the wire (1)` beside them says that the destination may have taken
them all the same. An enforced stop waits for no answer, so a destination may have taken a record
which that stop lists, too.

The command's outcome carries the same facts as a typed [stop
report](client-session-protocol.md#drop-and-stop-reports): the ending, the request that enforced it
and every node's cuts, so a program reads what was cut without reading the answer's text.
While the domain stops, `DESCRIBE DOMAIN` lists its stop requests and what the stop waits for per
node and entity, and `SHOW CLUSTER STATUS` lists every stopping domain the same way under
`[stops]`; what a stop waits for is known to its owner, the leader, so another node names the
requests alone. Once the domain stopped, `DESCRIBE DOMAIN` says how the stop ended and what was
cut, until the next `START`.

Successful lifecycle commands are completion boundaries. `START` returns after every current live
node has prepared the same revision and every configured listener and assigned ingestor has completed
startup. `STOP` returns once its stop ended and every node that ran the domain reported what its
teardown cut, including when it is the last running domain.

`START` holds the domain's mutation lease from its admission until it answers. It first refuses a
domain that cannot start: one that is already running, paused by a model alteration, or stopping;
one whose restore has not finished installing its state; and every domain while the licensing stop
gate is closed. A domain left paused by an alteration whose command no longer exists is resumed,
and then answered as already running. The restore and the licensing gate are checked again in the
same replicated write that starts the domain.

Before it commits, `START` places every unit of a stopped domain on a node its node rules admit,
moving a unit stored elsewhere with its state. While some unit has no admitted node, `START` waits
before committing anything, holding the domain's mutation lease so its other changes are refused,
and continues once a node that satisfies the rules is live; see [When Node Rules Take
Effect](placement.md#when-node-rules-take-effect).

`START` commits the domain running before the cluster activates it, and nothing undoes that
commit. Once every live node has prepared the revision, each node starts the domain's ingestors
and takes input at once; `START` itself waits for the slowest live node to report the revision
ready. A node that is not ready by the readiness deadline, the node-unavailability timeout plus
the runtime readiness propagation bound, keeps `START` waiting: the leader applies the revision
again and waits once more, while the domain runs on every node that started it. When applying the
revision on the leader fails for another reason, such as an ingestor there that cannot reach its
source, `START` answers with that failure, but the domain stays running and every node keeps
applying the revision, so the ingestor joins once its source is reachable. A `START` that waits
or fails stops nothing and cuts nothing; only `STOP` stops the domain. A graceful stop's teardown has every
deduplicator and window branch write the state it published last, and the records of every
materialized relay and the domain offsets of every Kafka ingestor written as they stood once the
tasks that change them ended, so a backup taken as soon as `STOP` returns holds that state. A
dependent connection, observation, or publish can follow immediately through any live node.

The lifecycle state, active paced-clock anchor, and one clock authority are replicated. The
authority identifies a concrete incarnation of a named cluster node and carries a revision that
advances whenever ownership changes or is revoked. `START` resolves its start point, paced mapping
and authority and commits them in the one replicated write that starts the domain, and that write
records its revision in the command's execution. After leader failover, reconciliation uses that
committed state: the next leader resumes an applying `START` under its execution reference, waits
for the domain to become ready at the recorded revision when the start already committed, and
otherwise checks, places and commits it afresh, since nothing ran under an uncommitted decision.
A committed `START` is never committed again, and leadership transfer alone does not establish a
new anchor or authority.

Every live node installs that committed mapping before it builds executable work for the domain.
The installed capability is bound to the domain name and `START` generation. A joining node uses
the existing logical origin, physical UTC anchor, and rate; it does not establish a new anchor from
its join time. An unpaced domain receives actual UTC through the same domain-bound capability. A
missing domain, stopped clock, uninstalled paced mapping, or task bound to an earlier generation is
a lifecycle error and never selects wall time as a paced fallback. Reads on one node do not move
backward within a generation.

Nervix assumes every cluster host maintains UTC closely enough for the deployment's event-time
contract. Operators must run and monitor a clock-synchronization service on every node. The
committed mapping prevents authority changes and joins from inventing a new logical origin, and
each node clamps its own reads so they do not move backward within a generation. It does not make
simultaneous reads on different hosts identical or establish a distributed total order. Host UTC
offset affects a newly established `START AT NOW`, unpaced observations, and each node's projection
of a paced mapping; `TIME RATE` multiplies that projection error. `SKEW` is event-admission
tolerance around logical tick centers, not an allowance for unsynchronized hosts.

The authority begins producing once its own node installs the mapping and fence of the consensus
revision that assigns it. Each live peer receives progress once it has installed that fence. A
node installs a reassigned fence ahead of its graph installation, so neither the authority nor a
peer waits for its own or another node's graph installation or activation. Join, restart, owner
loss, and membership change can select a new authority without changing the clock mapping. When
the authority's node becomes unavailable, the consensus leader commits a replacement and retries a
proposal its new leadership could not yet accept; if that node also led consensus, the remaining
voters elect a leader first. A progress report is accepted only when its `START` generation,
authority revision, node incarnation, and authenticated peer match the committed authority.
Duplicate, delayed, reordered, or superseded progress is ignored and cannot create a domain. `STOP`
revokes the authority in the same replicated lifecycle transition; a later `START` commits a new
generation and mapping. Automatic ALTER quiescing keeps the authority and clock running.

Progress crosses the interconnection as a typed HTTP/2 management request in the reserved progress
subquota. For each domain and each remote node that installed its clock, the authority retains one
replaceable pending report and permits one delivery attempt at a time. A newer frontier replaces an
older pending frontier while connection capacity or a response is delayed. The interconnection
bounds all in-flight progress requests independently of the stream and memory reservations for
health, cancellation, admission, and terminal outcomes. A receiver opens delivery with a
`domain_clock_attach` management request once its clocks match the committed runtime revision,
ahead of graph readiness. It names its incarnation, installed revision and addressed authority
fence, and attaches again after a newer installation or authority reassignment. Accepted
attachments intersected with effective availability select delivery targets, so a joining or
reconnected node receives the newest retained frontier through its installed-clock attachment.

Each attachment or progress attempt has a two-second physical deadline. A failed attempt retries
the current attachment or newest frontier after a 200-millisecond physical backoff. Replacement
and terminal shutdown cancel the request and that backoff. The progress response only confirms
that the authenticated receiver evaluated the report;
the committed generation and authority fence decide whether it is current. Progress never replaces
the committed mapping or moves a node's logical clock. Its wire value contains typed logical and
UTC timestamps and never contains a process-local monotonic instant.

An explicit `START AT` timestamp must fit exactly in signed Unix nanoseconds. The inclusive range
is `1677-09-21T00:12:43.145224192Z` through `2262-04-11T23:47:16.854775807Z`; valid RFC 3339 values
immediately outside those endpoints are rejected by the command. Nervix converts accepted text to
a timestamp at the language boundary and carries that timestamp through persistence and runtime
state without reparsing it. An offset is converted to UTC, fractional digits past the ninth are
truncated, and a leap second, which RFC 3339 writes as `:60`, reads as the instant one second past
the second before it, because Unix nanoseconds have no leap seconds.

`TIME RATE` accepts every positive finite `f64`, including scientific notation such as `5e-324`
and `1.7976931348623157e308`. Zero, negative values, infinities, and NaN are rejected. The committed
start mapping remains the sole clock anchor for that run. Tick delivery records progress but never
re-anchors logical time, so a delayed tick cannot move time backwards.

Clock projection rounds fractional logical nanoseconds down. Converting a logical target to a
physical wait rounds fractional physical nanoseconds up, which prevents a deadline from firing
early. Timestamp, duration, boundary, and tick-id overflow are errors. If tick production wakes
after several periods have passed, it emits one tick at the latest due logical boundary and next
targets the first future boundary.

Domain cadence and data-lifecycle policy create logical deadlines from a bound domain clock.
Connection, retry, cancellation, drain, and other operational policy create physical deadlines on
the process monotonic clock. The two deadline kinds cannot be interchanged. A logical wait
revalidates its domain and generation after every wake and returns both the logical instant that
became due and a fresh execution-time snapshot. Cancellation is a separate typed outcome.

HTTP `EVERY` polling and generator `EACH` scheduling have an immediate first occurrence;
Prometheus `EVERY` polling first becomes due after one interval. Later occurrences remain anchored
to that initial logical schedule. If work takes long enough to miss several occurrences, Nervix
runs once for the newest due instant and advances directly to the first future boundary. It never
bursts through the missed intervals. Prometheus sends the due instant as its query evaluation time,
then takes a fresh domain execution snapshot when the response is decoded and evaluated. Skipped
polls and generators during quiescing do not stop or re-anchor the cadence.

`COLLECT FOR`, `FLUSH EACH`, and the Iceberg `COMMIT EACH` are domain-logical durations, in
emitters exactly as in every other flush-based node. A paced domain's `TIME RATE` therefore
accelerates or slows them, and a stopped clock cannot silently turn any of them into a wall-clock
wait. Each source relay and branch owns its collection deadline; each concrete output
branch owns its route deadline. A deadline starts only when data enters an empty buffer and is
cleared when that buffer is released by time, size, force flush, shutdown, or error handling. For
`COMMIT EACH` that buffer is the Iceberg emitter's staged rows: its deadline starts when a flush
stages rows while none are staged, not at the domain time those rows' batch was accepted at, and a
retry or drain commits them without reading the clock.

`FLUSH IMMEDIATE` instead uses a physical 100 µs minimum on the process monotonic clock, regardless
of domain rate. The ingest-group bound of 1,024 messages and 5 ms idle close are also
physical and run before route-local flushing. Connector retry and backoff timers remain separate
physical controls; none of these operational waits is projected through the domain clock.

An emitter's publish cadence and its publish attempts are separate state. Retry backoff, the
acknowledgement keepalive that holds an upstream `MODE ACK` ingestor open while an emitter is
unavailable, the emitter acknowledgement timeout, the stop and drain deadlines, and an HTTP
`Retry-After` a server returns are all physical: a paced domain never shortens or lengthens the
real wait an external system asked for. A failed attempt keeps the emitter's pending batches, their
acknowledgements, and its unchanged cadence deadline; while a retry is scheduled the emitter waits
for the retry instead of the cadence, and a forced flush or drain still releases the buffer. The
maximum batch size releases a buffer that has reached it as soon as no retry is pending.

### Saving A Domain On Request

A running domain saves what it remembers, and copies it to other servers, on a schedule: most states
once every [`RUNTIME_STATE_SNAPSHOT_INTERVAL`](sizing.md#membership-and-replication), 30 seconds by
default. Until then a change is in the memory of one server only, and a crash of that server loses
it. `SYNC` has the state of the active domain saved and copied now, and answers once all of it is as
safe as the statement asks. Use it before work that could cut a server off without warning, or when
what the domain just took in must survive a crash from now on:

```plexus,ignore
SYNC { DURABLE | IN MEMORY } TO { OWNER | <n> REPLICAS | ALL REPLICAS } [CANCEL AFTER <duration>];
```

The level counts for every partition of every graph node on its own, and a graph node without
partitions counts as one. The server that runs a partition is its owner, and the servers that keep a
copy of its state are its replicas:

| Level | A partition reaches it once |
| --- | --- |
| `DURABLE TO OWNER` | its owner has its state on disk |
| `DURABLE TO <n> REPLICAS` | its owner and at least `<n>` of its replicas have its state on disk |
| `IN MEMORY TO <n> REPLICAS` | at least `<n>` of its replicas hold its state, if only in memory |

On disk means that the state was written and synchronized, so it survives a power failure. `ALL
REPLICAS` asks for as many replicas as the cluster keeps of every partition, its
[`RUNTIME_STATE_REPLICA_COUNT`](sizing.md#membership-and-replication). Different partitions can have
their replicas on different servers. `IN MEMORY` is the least the statement waits for: a replica
stores its copy as it always does, and the statement does not wait until the disk has it. Both parts
of the level are always written, since neither has a default. There is no `IN MEMORY TO OWNER`,
because the owner's memory is where the state already is.

The domain runs on while a `SYNC` waits. No input is paused, no other change of the domain has to
wait for it, and the regular saves keep their schedule.

#### What A Sync Covers

A `SYNC` covers every change the domain's graph nodes had made to their state before the statement
was sent. A branch that had only just appeared is covered as well, and so is what an operator
[changed in the state](state-inspection.md#changing-state): no loss that the level covers brings
back a row that a `DELETE ... STATE` removed, or undoes what an `UPDATE ... STATE` corrected. What
changes after the statement was sent may be saved with it or not. Each partition is saved at a
moment of its own, so the saves together are no picture of the domain at one instant; a
[backup](backup-and-restore.md) takes one. A graph node created after the request is not covered,
and one that is dropped meanwhile is left out of the answer. [What Each Graph Node
Keeps](control-plane.md#what-each-graph-node-keeps) lists the states.

A graph node that runs on every server, such as the ingestor of an HTTP endpoint, keeps a state of
its own on each of them, and no other server copies it. No replica is asked for it, whatever the
level: `DURABLE` saves it on its own server, and `IN MEMORY` has nothing to do. The answer has one
entry for each server that ran the graph node at the request. A cordoned server goes on running it,
so it saves its part like every other one. A server that leaves meanwhile takes its part with it,
and that part fails, whether the server crashed or was shut down.

A relay's materialized state is covered as a read would show it. A row the relay took and still has
queued for the state is not in it yet, so the statement does not cover that row.

The rows a reorderer holds back are covered too, and a crash or a lost server leaves them as it
leaves its regular copies. A `STOP` or a move cuts them all the same, whatever was saved before: a
source that waits for their acknowledgement sends them again, and a `MODE NO ACK` source loses them
([Held Rows When A Node Is Lost](processors.md#held-rows-when-a-node-is-lost)).

Of a WASM guest a `SYNC` covers what the guest [saved of
itself](wasm-state.md#what-survives-a-failure) after each of its callbacks. Input that a guest keeps
for later without putting it into its save is in no copy. If the guest is lost, a source that waits
for the acknowledgement of that input sends it again, and a `MODE NO ACK` source loses it.

Some states have no saved form, so neither the schedule nor a `SYNC` saves them. The last line of
the answer names each graph node that keeps one, and the statement succeeds beside it:

| In the answer | What the graph node keeps |
| --- | --- |
| `correlator_records` | Records a correlator holds until their partner arrives |
| `required_wait_messages` | Messages a `REQUIRED WAIT` holds until their state is present |
| `emitter_uncommitted_records` | Records an emitter has not completed |
| `iceberg_staged_rows` | Rows an Iceberg emitter staged for its next commit |
| `rate_limit_allowances` | What an ingestor's `RATE LIMIT` still allows |

What an emitter has delivered is no state of the graph, and the answer does not name it. The series
that a [Prometheus exposition emitter](emitters.md#prometheus) serves are such output: they start
from nothing when its server restarts or another server takes the emitter over.

#### What A Sync Waits For

A `SYNC` has no time limit of its own. What cannot be saved or copied yet is waited for, and the
statement goes on by itself once it can be. It follows a partition that moves to another server, and
a replica that takes the place of another. `CANCEL AFTER <duration>` calls the statement off once
its time has passed, counted from when it was admitted.

[`SHOW OPERATIONS`](#ending-a-waiting-operation-by-hand) lists what a `SYNC` waits for, one row for
each graph node, server and reason with the number of its partitions. `DESCRIBE DOMAIN` lists the
same as `sync waits for`, below the `sync` with its id, and `SHOW CLUSTER STATUS` under `[syncs]`.
The leader runs every `SYNC`, so another node answers `known to the leader` there.

| What it waits for | When |
| --- | --- |
| `a server to run it` | No server runs the partition |
| `its owner to begin` | The owner takes the partition over, starts it or hands it to another server, has not answered yet, or is no longer among the servers the cluster sees as live. Or another server is being prepared to take the partition over |
| `its owner to save <states>` | The owner saves these states. A processor that could not bring its branches back on that server has nothing to save there: the server's log says why, and the statement waits until the processor moves |
| `capacity on its owner to save <states>` | The owner has no free worker or no memory for the save until other work returns some |
| `more servers to keep copies (<n> assigned)` | The cluster has too few servers for the replicas the level asks for. A cluster of one server waits for a second one, for example |
| `replicas on <servers>` | These servers have not confirmed their copies |
| `a majority of the cluster to confirm its leader` | Every partition reached the level, and the leader makes sure that it still leads before it answers |

What a partition waits for is what its owner said last. The leader keeps showing it while it cannot
reach that server, until the server answers again or the cluster no longer sees it as live.

A server that the cluster [counts as lost](interconnect.md#judging-a-run-lost) may still answer
while another one is being prepared to take its partitions over. That one goes on from a copy which
may be older than what the first server saves now, so these partitions wait. If the first server
keeps them after all, the statement goes on with it. If the other one takes a partition over, the
statement fails.

A replica counts from its confirmation until the cluster no longer sees it as live. One that is lost
just before the answer may therefore still be counted, like one that is lost right after it. A
replica stores its copy before it confirms, so one that only restarts still has it.

While the keys of a repartitioned parametrizer move to their new partitions, the partitions they
leave are covered as well. A key could move from a partition that has not saved it yet to one that
already did, so the statement then asks the partitions once more. A key that moves after the answer
is as safe as [its move](partitioned-branches.md#guarantees-and-failures) leaves it.

#### How A Sync Ends

A `SYNC` succeeds once every partition has reached the level. It fails in two cases, and its answer
then says how far each partition came:

- **It is called off.** `CANCEL '<id>'` does that, and so does its `CANCEL AFTER`. The client that
  sent it calls it off by interrupting it or by closing its session. It also ends when the domain
  begins to stop, because a `STOP` does not wait for a `SYNC`, and when the server that runs it
  loses the leadership.
- **A partition can no longer reach the level.** The first such partition ends the statement. The
  answer says of each other partition whether it had reached the level or what it still waited for.

A partition fails for one of two reasons:

- `its owner was lost`: the server that ran the partition left or restarted, or a failover or a
  forced recovery put another one in its place. What took its place may have started from an older
  copy, one without a change the `SYNC` covers. The statement cannot know, so it fails even when
  nothing is missing: it may fail without need, but it never reports a safety that was not reached.
  No other server has a copy of the part a graph node keeps on every server, so that part fails with
  its server: once the server restarted, or once the cluster counts it as lost. A server that [runs
  no graph](control-plane.md#a-node-that-runs-no-graph) loses its partitions like one that is down.
  A planned move hands the whole state over and fails nothing, unless the server that the partition
  left restarts at the same moment. A server that cannot write to its disk stops itself
  ([Local Database Failures](shutdown.md#local-database-failures)), so a failed disk shows as a lost
  owner as well.
- `its owner could not save it`: the save failed on a server that goes on. The log of that server
  says why.

Whichever way it ends, what was saved stays saved, and running the statement again is safe. Nothing
of a `SYNC` is stored, neither the request nor how it ended. A client that lost its connection to a
running `SYNC` sends the statement again.

A `SYNC` that can never succeed is refused at once:

- `domain '<domain>' is not running: SYNC saves what a running domain holds`, or `is stopping`. A
  domain that another command has paused for a moment counts as running.
- `SYNC asks for 2 replicas of every partition, and the cluster keeps 1
  (RUNTIME_STATE_REPLICA_COUNT)`
- `SYNC asks for all replicas, and the cluster keeps none (RUNTIME_STATE_REPLICA_COUNT is 0)`. That
  is the default, and `DURABLE TO OWNER` is the only level such a cluster can reach.

It never runs inside a transaction. Queuing one is refused with `SYNC cannot be queued in a
transaction`, and the open transaction keeps its other statements. It takes no `ENFORCE AFTER`, and
`ENFORCE '<id>'` refuses it, because a copy that is missing cannot be forced.

The answer has one line for the partitions of a graph node that ended alike on one server:

```text
synced domain 'payments' DURABLE TO 1 REPLICAS: 4 partitions reached it
  deduplicator 'ledger' on 'node-1': confirmed by 1 replica (asked for 1)
  relay 'payments' partition 1 on 'node-1': confirmed by 2 replicas (asked for 1)
  relay 'payments' partitions 0, 3 on 'node-2': confirmed by 2 replicas (asked for 1)
not saved, because it has no saved form: emitter 'receipts' (emitter_uncommitted_records)
```

One that was called off names the cause, and what each partition still waited for:

```text
the SYNC DURABLE TO 1 REPLICAS of domain 'payments' was cancelled, because its CANCEL AFTER 30s passed; 1 of 3 partitions had reached it, and what was saved stays saved
  deduplicator 'ledger' on 'node-1': confirmed by 1 replica (asked for 1)
  ingestor 'orders' without a server: waited for a server to run it; confirmed by 0 replicas (asked for 1)
  relay 'payments' on 'node-2': waited for replicas on node-3; confirmed by 0 replicas (asked for 1)
```

The command's outcome carries the same facts as a typed [sync
report](client-session-protocol.md#sync-reports), so a program reads them without reading the
answer's text.

## Following A Domain Clock

A client session can follow the active domain's clock instead of inferring it from the domain list:

```plexus
ATTACH DOMAIN CLOCK;
DETACH DOMAIN CLOCK;
```

The attach reply, and a frame after later changes of the installed clock, carry the `START`
generation and the clock as the serving node has it installed: stopped, uninstalled, unpaced, or
paced with its `PERIOD`, `SKEW`, logical origin, UTC anchor, and `TIME RATE`. Changes made before a
frame is sent arrive together as the newest clock. A paced clock is the committed mapping this
chapter describes, so a client projects the domain's logical time for its own UTC observation with
the same arithmetic every node uses, including rounding down, and reconstructs the admission window
from the origin, `PERIOD`, and `SKEW`. A driver of a paced simulation can therefore choose
`TIMESTAMP AT` values the ingestor admits, such as the newest reached center, and compute how long
to wait until a logical instant; the [Paced Simulation Drivers](paced-simulation-drivers.md) are two
runnable such drivers. The projection uses the client host's UTC, so the synchronization requirement
above extends to such a client: its offset from the cluster's hosts, multiplied by `TIME RATE`,
shifts the logical instants and admission centers it projects, and the offset itself moves the end
of every physical wait it computes. The session also receives each newest accepted tick as a
replaceable frame with its id, logical boundary, authority UTC observation, and serving node's
logical reading. A client can pace from those accepted boundaries even if its own UTC is offset; the
serving node's reading gives it a cluster-side anchor.

Both statements are session-local and are refused while a transaction is open, and a session follows
each domain clock at most once. See [Domain Clock Attachment](sessions.md#domain-clock-attachment)
for the delivery contract and [Rust Client Library](client-library.md#following-a-domain-clock) for
the helper that performs this arithmetic, which the shared C binding exposes to its hosts through
`nx_session_domain_clock`.

## Execution-Time Snapshots

Each accepted unit of domain work reads its domain clock once and uses that execution-time snapshot
for every expression in the unit. This applies to ingestion, processor input and output programs,
parametrization, deduplication, ordering, correlation and window expressions, inferencer mappings,
emitter filters, construction, `VALUES` and SQS FIFO-group expressions, and subscription filters.
Buffered emitter batches and retries retain the snapshot assigned when the batch was accepted.
Processor flushes, scheduled callbacks, and other later executions receive a new snapshot when that
work begins. A message released from `REQUIRED WAIT` also begins again with a fresh snapshot.

A message error records the snapshot of the operation that failed, and its error-route `SET`
program uses that same instant. Generator output and WASM rows without a source token receive that
instant as both ingestion watermarks. WASM rows with a source token retain the source metadata.
Guest initialization, batch processing, timeouts, flushing, and state lifecycle calls each receive
the snapshot of their owning execution. Roto and WASM hosts have no context-free time entry point:
their `now()` or domain-time import returns that supplied snapshot and never reads UTC on its own.

Generated timestamps at external boundaries follow their declared clock class. An omitted Sentry
event timestamp uses the emitter batch's domain execution time, while an explicit timestamp is
preserved. OTEL `VALUES` use domain execution time, while `observed_time_unix_nano` records actual
UTC at export. HTTP-date `Retry-After` values are interpreted against actual UTC and converted to a
physical monotonic wait.

## Automatic Model-Alteration Quiescing

Nervix derives a quiesce level from the complete validated model diff. `ALTER SCHEMA`,
`ALTER WIRE ... SCHEMA`, relay schema changes, and relay parametrization changes use an internal paused
lifecycle state when their domain is running. Dynamic changes such as relay capacity do not pause
the domain. There is no Plexus `PAUSE` or `RESUME` statement.

Before changing the live graph, the leader validates the complete candidate graph without writing
it while holding the domain's exclusive ALTER lock. For an entity-pause alteration, Nervix gates
the affected relays or stops the affected ingestor instances on every live node, then waits only
for their rings and target-node work to drain. Unrelated graph paths continue to run. For a
domain-pause alteration, Nervix instead stops domain ingestion and generators on every node, keeps
the processing graph and domain clock alive, force-flushes ingestor route, processor, and emitter
output, and waits for ingestors, generators, ACK roots, and emitter buffers to drain. Both waits are condition-based
and bounded to 60 seconds by default.

After a successful drain, Nervix atomically installs the model batch, replaces the schedule while
ingestion is still withheld, and resumes the domain on the new graph. A timeout or cutover failure
leaves the mutation unapplied, restores the old graph, and automatically resumes it with a clear
outstanding-work error. An ALTER on a stopped domain only validates and persists the new schedule.
Pure `CREATE` and `DROP` batches keep the immediate schedule-rebuild behavior. An all-no-op batch
writes and publishes nothing and never pauses.

For an HTTP emitter, this means a pending request must finish at the origin selected when it was
admitted before a new method, path, body mode, or client takes effect. A failed drain keeps that
emitter definition active. An operator facing a persistently unavailable origin may restore it,
or stop the domain, change the configuration while stopped, and `START`. A graceful `STOP` waits for
a request on the wire to finish, so an origin that never answers needs `STOP ENFORCE AFTER
<duration>`. Stopping leaves no prepared HTTP request or retry state to carry over; an acknowledged
ingestor may redeliver unresolved attached work, including work the destination applied before its
successful response was lost.

Pause is not a restart: domain clock state, start version, broker offsets, branch identity, and
eligible handoff residue are preserved across the quiesce cycle.

## Ingestion Timestamps

`RESTORE ... RESUME` retains the archived start generation, latest start point and paced clock
mapping after installing all compatible runtime state. That mapping projects the downtime, so
`TIMESTAMP AT` admission uses the restored clock's reached windows. Unpaced domains resume without
a mapping. A default restore stays stopped. A later normal `START` advances the generation and
clears materialized relay rows while preserving compatible WASM state, ingestor offsets, branch
lifecycle, deduplicator keys and windows. To start from the archived frontier with a new mapping, use a default restore and
explicit `START AT '<frontier>' TIME RATE <rate>`. `DESCRIBE DOMAIN` exposes the generation, start
point and mapping; `LIST DOMAINS` exposes pace, status and generation. See
[Backup And Restore](backup-and-restore.md#restoring).

Every ingested record receives internal ingestion metadata, including mandatory low and high watermarks with nanosecond precision.

Timestamp sources:

- `TIMESTAMP NOW` selects the installed domain's logical time when the ingest group is delivered.
  Buffered intake released after automatic quiescing receives that delivery time. In an unpaced
  domain, the same clock capability supplies actual UTC. In a paced domain that delivery time is
  tested against the admission window like any event time: it lies less than one `PERIOD` after
  the newest reached tick center, so a `SKEW` smaller than `PERIOD` rejects the records delivered
  between two windows, and a `SKEW` of at least `PERIOD` admits every delivery.
- `TIMESTAMP AT <field>` preserves the decoded `DATETIME` field as the event time.
- `TIMESTAMP AT metadata.<field>` preserves a `DATETIME` metadata field the ingestor's entity
  declares, such as an HTTP poll's scheduled `metadata.polled_at` or a Prometheus sample's
  `metadata.evaluated_at`, as the event time. It is admitted
  exactly as a payload field is, and a message that carries no value for the field is rejected as a
  null payload timestamp is.
- Connector timestamps selected when the clause is omitted in an unpaced domain, and broker
  metadata, retain their external values. None of these values is multiplied by `TIME RATE`.

In paced domains, ingestors must declare a timestamp source explicitly. In unpaced domains, timestamp metadata is still recorded, but it is not used to gate admission.

Both ingestion watermarks initially equal the selected event time and travel with the record
through relays and across nodes. Timestamp selection and admission share one delivery snapshot.
An unknown, stopped, or uninstalled domain clock produces a lifecycle error; a paused domain
withholds delivery until its ingestion path resumes.

Window processors also use this metadata. Duration windows evaluate input event time from the record low watermark. Emitted aggregate records receive a low watermark equal to the minimum input low watermark in the emitted window and a high watermark equal to the current domain time at emission.
