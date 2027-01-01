# Processors

*Plexus, the Nervix graph definition language.*

Processors consume relay records and create one or more route-local outputs. Relay names identify
graph edges; expressions use language-defined scopes instead of relay-qualified fields.

## Shared input and parametrization contracts

A CPU semaphore whose permits are all held, or a full memory class, backpressures accepted input.
The branch keeps its records, acknowledgements and processor state while waiting for a permit or for
room, and takes no more input meanwhile.
The wait produces no error-policy outcome or retry, including for `NO ACK` sources and detached
consumers. The same rule covers branch input preparation, expression programs, inference session
setup and model runs, and WASM input and output processing. Active waits renew the held
acknowledgements, including other rows retained by a reorderer or correlator; an HTTP endpoint's
absolute ACK deadline retains its existing meaning. A window holds no acknowledgement to renew,
because it confirms each row as it admits it. Normal evaluation failures keep their
existing handling. Stop, eviction and ownership teardown bound the wait with their existing
deadlines; logical timers due during a wait run in order afterwards. See
[VM Execution Bounds](vm-functions.md#scheduling-and-execution-bounds).

Ordinary multi-source processors require every `FROM` relay to reference the same declared schema
Model. Merely having structurally equal schemas is not enough. The relays must also use the same
exact parametrizer, or all be unparametrized.

A domain's graph has no loops. Nervix refuses a graph in which data could return to a relay it
already passed. If a junction reads `orders` and its own error arm sends to `orders`, a failed row
would reach the same junction again. That write counts just as a normal route does.

One place in the Model vocabulary, `Model::relay_access`, declares the relay connections for
every kind of Model. It lists the relays a node reads rows from, the relays whose materialized
state it reads (including a generator's `USING MATERIALIZED STATE` source), and each way the node
writes rows. Writes include ordinary routes, `SEND TO` in a route's, node's or emitter's error
arms, and `ON CORRELATION TIMEOUT SEND TO`. Graph validation and the
[plans for changing a running graph](execution-plans.md#incremental-changes-and-rebuilds) read
those same connections.

A standalone change, each [transaction model run](transaction-quiescence.md#from-accepted-operations-to-execution-steps),
and a restore must leave a loop-free graph. The refusal names the loop in the order data would
travel it, starting at the relay whose name sorts first. It labels special hops as `[error route]`,
`[correlation timeout]` or `[state read]`.

```text
the graph of domain 'shop' would contain a loop: RELAY 'orders' → JUNCTION 'enrich' →[error route] RELAY 'orders'
```

Relay inputs may optionally collect incoming Arrow batches before node execution:

```plexus,ignore
FROM <relay> [WHERE <expr>], ...
COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]
```

The optional `ATTACHED | DETACHED` clause follows the complete input list and its optional
`COLLECT FOR`, before the node filter, resource binding, parametrization or output routes. On a
correlator it follows the complete `RIGHT FROM` list and its collection policy. Omitting the clause
selects `ATTACHED`; canonical Plexus and `SHOW CREATE` always write it explicitly in that body
position. The supported `ALTER ... SET ATTACHED | SET DETACHED` operations change the same mode.
These operations are available on junctions, deduplicators, reorderers and reingestors. The
`ALTER` of a window processor, correlator, inferencer or WASM processor changes only its
[error arms](#altering-error-arms) and, an inferencer excepted, its [memory request](#memory-request),
and offers no `SET ATTACHED | SET DETACHED`. Their heads
still select the node kind, and acknowledgement remains a body property; see the
[statement-head contract](architecture.md#statement-heads-and-body-properties).

An `ATTACHED` processor takes part in its source's acknowledgement. A pass-through processor hands
each input row's share on with the output rows that come from it, so the source hears the outcome
once they finish downstream. A terminal processor, such as a window, answers each input row itself
and starts a new acknowledgement for each result. A `DETACHED` processor receives its input after
relay fan-out has acknowledged it upstream. [Pass-through and terminal
nodes](data-plane-concurrency.md#pass-through-and-terminal-nodes) lists which each kind is.

Without `COLLECT FOR`, each relay batch is executed immediately and Nervix creates no additional
input buffer. With it, the duration starts when data enters an empty input collector. The node
executes the accumulated batch when that timer expires or the optional maximum size is reached.
Collection occurs before source-specific `WHERE`, node-wide `FILTER WHERE`, and node-specific
execution. The duration is a domain-logical wait that begins only when an empty collector receives
data.

A processor that preserves the parametrization collects each source relay separately in each
branch, because every branch holds its own part of the processor. A reingestor is an edge of the
branch's subgraph and keeps nothing per branch: it collects all branches of a source relay together,
under one timer and one size boundary, and each branch's rows enter execution as a batch of their
own when the collection releases. The maximum size therefore bounds what the reingestor holds for
the whole relay, and a relay with many active branches releases smaller, more frequent batches than
one with few.

This clause is available on junctions, deduplicators, reorderers, window processors, inferencers,
WASM processors, and reingestors. Correlators configure it independently after each complete
`LEFT FROM` or `RIGHT FROM` relay list. Ingestors cannot use it because they do not consume relays;
generators are scheduled from materialized state and have no `FROM` relay list.

Each accepted input batch receives one domain execution snapshot. Source predicates, the node
filter, construction, keys, aggregate expressions, route predicates, message-error construction,
and any Roto or WASM call made for that execution all see that same instant. A batch released from
`COLLECT FOR` starts a new execution with a fresh snapshot; the collection deadline itself remains
bound to the source relay, domain and `START` generation, and in a processor to the branch.

Parametrization-preserving processors declare one node-wide contract:

```plexus,ignore
PARAMETRIZED BY <parametrizer>
```

or:

```plexus,ignore
UNPARAMETRIZED
```

Every input and output relay must match it exactly. State, scheduling, buffers, and materialized
views are instantiated independently for every branch. Only ingestors and reingestors
construct branch keys.

`DROP <kind> <processor>` removes a processor at once and waits for nothing it holds. Every node
that runs it first takes it out of the relays it reads, then destroys each branch with what it
holds, without a final flush: collected input and output waiting in a route's buffer, `REQUIRED
WAIT` messages, rows a reorderer holds, records a correlator holds for a partner and messages a
WASM guest holds. The processor's share of each is counted as done, the answer reports them by
kind, and the processor's stored state, a deduplicator's keys or a window's rows included, is
removed on every node, so a processor created later under the same name starts empty. A window
confirmed its rows as it admitted them, so a dropped window reports nothing it discarded.

### Memory request

Nervix [plans memory](memory-planning.md) for every processor, reingestor and generator from the
limits its statement declares. The plan assumes the worst: every branch lives and every buffer is
full. When you know what one branch normally uses, write it:

```plexus,ignore
MEMORY REQUEST <bytes>
```

The clause is the last one of the node itself, right before the node's own error arms and its first
`TO`. The size is for one branch, or for the whole node when it is `UNPARAMETRIZED`, and must be
greater than zero. It limits and reserves nothing. An inferencer takes no `MEMORY REQUEST`.

`ALTER <kind> <name> SET MEMORY REQUEST <bytes>` writes or replaces it and `DROP MEMORY REQUEST`
removes it, on every kind that takes one. Dropping one that is not written changes nothing. On its
own the change is dynamic: it pauses, flushes, moves and rebuilds nothing.

### Partitioned processing

A processor or generator whose parametrizer declares `PARTITIONS n` runs as one independently
owned unit per partition. A branch key selects the same partition index throughout the
[parametrizer](parametrization.md).
Each unit has its own supervisor, branch handles, collection and output buffers, retained state,
and state replicas. The scheduled parametrizer partition owns the branch registry and makes the
TTL and `MAX BRANCHES` decisions for its partition. A processor follows its published table and
creates its local branch part as soon as that owner creates the branch, before any row of the branch
arrives, and removes it when that owner removes or replaces the branch. A processor that a branch's
rows never reach, because an earlier filter drops them, still lists that branch, empty, in its
`STATE` and its `DESCRIBE` counts. The owner removes a branch by its `TTL` only once no node [has
anything of it in motion](relay.md#ttl). Each partition's
share of `MAX BRANCHES` bounds its live branches, and the shares add up to the parametrizer's total
(see [The Branch Maximum](relay.md#the-branch-maximum)).

The scheduler prefers the corresponding upstream partition's owner. A materialized dependency
reads the branch from that relay partition's owner, locally when colocated and remotely
otherwise. A remote read waits for the owner for as long as the owner lives: an owner whose workers
are busy costs the message latency, never the message
([Liveness And Deadlines](interconnect.md#liveness-and-deadlines)). Each generator enumerates
only its own partition's materialized rows.

`SHOW CLUSTER STATUS` and `DESCRIBE` report each partition's owner and replicas. Processor metrics
include `partition`. Failover and drain transfer unit-qualified state; a sibling unit keeps its
supervisor and checkpoint tasks. `RELOCATE` without a selector moves every unit of the selected
node together; it does not select an individual branch.

### Branches lost with their list

One node keeps the list of a parametrizer partition's branches. When that node is lost, another one
goes on from its copy of the list. A new branch is in the copies within about one
[`--runtime-state-publication-interval`](node-settings.md), a second by default, so the copy can
lack the branches that began last. The partition can't know them any more. They end on every node,
also on one that was never down, and whatever the processors kept for them is lost. The next record
of such a key starts a new branch, which remembers nothing.

For example, a window gives a result after every third reading of a key. Its node holds one reading
of `acme` and one of `beta`, and keeps running. The node with the list is lost, and the copy that
takes over names only `acme`. After two more readings of each key `acme` has its result. `beta` has
none, because the window's first reading of it is gone.

A processor that kept something of such branches says so when it ends them, once for each time the
list came back older. Each of its partitions reports its own branches, on the node it runs on, with
one `info` event: `branches ended because their parametrizer's list of branches came back from an
older copy that does not name them`. The event has the `domain`, the `kind` and the name
(`processor`) of the graph node, its `unit`, the number of `branches` and what is `lost` with them.
No branch key appears. The counter
[`nervix_graph_node_lost_branches_total`](metrics-and-observability.md#lost-branches) counts the
branches.

| Graph node | What is lost with a branch |
| --- | --- |
| Window processor | The rows in its open windows |
| Deduplicator | The keys it remembered, so a row it had seen can pass once more |
| Reorderer | The rows it held, unless their source sends them again |
| Correlator | The records it kept waiting, unless their source sends them again |
| Inferencer with `STATE` | The state its model carried from message to message |
| WASM processor | The state its guest kept |

A junction and an inferencer without `STATE` keep nothing of a branch and report nothing. A relay
with materialized state deletes the record of such a branch without a report.

A branch that ended by its `TTL`, or to make room under `MAX BRANCHES`, is not lost, and no
processor reports it, also when its node learns of the end only from the next owner's list. Two rare
cases are inexact:

- A branch began after the copy was made, and the partition ended it before its node was lost. The
  copy knows neither, so a processor that still had something of the branch reports it as lost.
- The list moves on to a third node before some node has heard anything from the second one. That
  node compares what it holds with the third node's list alone, so it can miss branches that were
  lost in the first move. They end without a report.

## Filters and construction

Transforming routes use the [working-message model](working-message.md). The scopes below describe
fixed points in that construction timeline.

Processing order is:

1. A source-specific `FROM ... WHERE` predicate.
2. Node-wide `FILTER WHERE`, when the node supports it.
3. Node-specific work such as deduplication, inference, or ordering.
4. Independent route construction and route `WHERE` evaluation.

A transforming route starts empty and may use `INHERIT` and ordered `SET`:

```plexus,ignore
TO projected_notifications
  INHERIT tenant, user_id, amount
  SET amount = amount + 1,
      amount = amount * 2,
      normalized = lower(trim(input.raw))
  WHERE output.amount > 10
  FLUSH IMMEDIATE
```

`INHERIT ALL`, `INHERIT ALL EXCEPT ...`, and explicit field lists require exact type and nullability
matches. Sensitive values may be promoted but not downgraded. Explicit inheritance leakage is
written `INHERIT password LEAK SENSITIVE`.

Assignments run left to right. `output.field` reads only an already initialized output field.
`message.field` and a bare RHS field read the
[working message](working-message.md). Route `WHERE` reads the finalized route output.

Set-only routes reject `INHERIT`. All required fields must be assigned; omitted optional fields
finalize as typed nulls. Generated inferencer and WASM values are immutable read sources and are
visible independently to every route. They never initialize route outputs automatically.

Every flush-based processor route declares `FLUSH EACH <duration> MAX BATCH SIZE <bytes>` or
`FLUSH IMMEDIATE`. The [Plexus Overview](plexus-overview.md) defines the system-owned 100 µs minimum
batching window and its forced-flush exceptions. `FLUSH EACH` is domain-logical, while the Immediate
minimum is physical; both start on the empty-to-buffered transition and remain independent for
each branch. An error arm's `SEND TO` buffers its error records independently and emits them on its
route's same interval or maximum batch-size boundary.

## Materialized relay state

For mechanism selection, including differently keyed data, see
[Choosing An Enrichment Mechanism](lookups.md#choosing-an-enrichment-mechanism).

Normal processors declare ordered node-wide dependencies after their parametrization:

```plexus,ignore
USING MATERIALIZED STATE profiles REQUIRED WAIT
USING MATERIALIZED STATE rules REQUIRED SKIP
USING MATERIALIZED STATE preferences DEFAULT {
  theme = "system",
  alerts = true
}
```

State is read as `relay_state.<relay>.<field>`. Each relay must be materialized, in the same domain,
and share the processor's exact parametrization. Duplicate dependencies are invalid.

Dependencies execute in written order. Real state binds immediately; `DEFAULT` binds a typed
constant record; `REQUIRED SKIP` suppresses the input successfully; and `REQUIRED WAIT` retains the
message in memory, keeps its acknowledgement open, and applies backpressure. When state arrives,
resolution restarts at the first declaration. A suspended message keeps its branch from expiring by
its [`TTL`](relay.md#ttl), however long the state takes. Eviction by `MAX BRANCHES` drops both state
and suspended work.

A normal processor runs each branch independently, so a `REQUIRED WAIT` in one branch does not
hold up another branch. An emitter or a reingestor combines all branches from its relays in one
arrival order: while its domain runs, a batch parked on `REQUIRED WAIT` stops further relay reads
so later batches stay behind it in that exact order, while the task keeps answering force-flushes,
keepalives, drops and retries. Once its domain [stops](domains-and-time.md#stopping-a-domain) on
every node (or its node saves with no other node running the domain), the emitter or reingestor
drains queued relay batches into that same ordered `REQUIRED WAIT` queue so the stop can rest and
list every retained batch as cut. If state arrives before teardown, waiting batches resume strictly
in arrival order; if the stop is called off, backpressure returns and nothing is lost, repeated or
reordered.

A retained message is released when the row it waits for arrives, whether the relay's unit runs on
the processor's node or on another, with no polling interval. Its node learns of a row on another
node from that node, which it asks once for all the units its retained messages wait on there.
Until each branch keeps its own row, a key's first row in a relay unit also lets the messages
retained for the unit's other keys read their own rows again; they stay retained while theirs are
missing. A newer row of a key that already has one, or any row of another relay, wakes no retained
message.

A record that [`DELETE RELAY ... MATERIALIZED STATE`](relay.md#delete-materialized-records) removed
is missing like one that never arrived. From its next batch on, each consumer of that branch does
what its dependency declares, until the relay's next record for the branch arrives.

A record that [`UPDATE RELAY ... MATERIALIZED STATE`](relay.md#correct-a-materialized-record)
corrected is read with its new values from each consumer's next batch on, until the relay's next newer
record for the branch arrives. It wakes no retained message, like any newer row of a key that already
has one.

`REQUIRED SKIP` and `REQUIRED WAIT` gate a node's input. Dependencies resolve once per batch, and
every output route of that batch reads the same resolved values, including the constants bound by
`DEFAULT`. Routes never observe a partially resolved or per-route view of state.

Defaults must initialize every required field. Omitted optional fields become typed nulls. Default
expressions cannot contain field reads, side effects, or nondeterministic calls. A value takes the
type of the field it fills, so `level = 5` fills a `U8` field. A value that is null, such as
`TRY_PARSE('n/a')`, needs an optional field and leaves it null.

## Junction

Junctions perform transforming fan-out:

```plexus
CREATE JUNCTION route_notifications
  FROM notifications WHERE input.active
  FILTER WHERE input.amount > 0
  PARAMETRIZED BY by_tenant
  USING MATERIALIZED STATE profiles REQUIRED SKIP
  TO accepted
    INHERIT ALL
    WHERE relay_state.profiles.enabled
    FLUSH IMMEDIATE
  TO audit
    INHERIT ALL
    FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

`DESCRIBE JUNCTION <junction>` reports the stored inputs, branch and attachment contracts, route
summaries, scheduled owner and replicas, and local incoming and outgoing edge metrics when those
metrics exist.

### Altering Junctions

`ALTER JUNCTION` accepts comma-separated operations and applies them in written order. Input,
materialized-dependency, and route order are preserved:

```plexus
ALTER JUNCTION route_notifications
  ADD FROM priority_notifications WHERE input.active,
  SET COLLECT FOR 25ms MAX BATCH SIZE 1MiB,
  SET FILTER WHERE input.amount >= 10,
  ALTER MATERIALIZED STATE profiles SET REQUIRED WAIT,
  REPLACE ROUTE TO accepted
    INHERIT ALL
    FLUSH IMMEDIATE,
  SET DETACHED;
```

Input operations are `ADD FROM`, `DROP FROM`, and `ALTER FROM ... SET|DROP WHERE`. A junction must
retain at least one input. `DROP FROM` also removes that input's `WHERE`. Collection, node filter,
attachment mode, and parametrization each have `SET` forms; collection and filtering also have
`DROP` forms.

Materialized dependencies support `ADD MATERIALIZED STATE <relay> <policy>`,
`DROP MATERIALIZED STATE <relay>`, and
`ALTER MATERIALIZED STATE <relay> SET <policy>`. Adding appends; altering keeps the existing order
position; duplicate dependencies are invalid.

Routes support `ADD ROUTE TO <relay> <full route body>`, `DROP ROUTE TO <relay>`, and
`REPLACE ROUTE TO <relay> <full route body>`. Adding appends and replacing keeps the route's index.
Multiple routes may target the same relay, so drop and replace require that their target identify
exactly one route. A junction must retain at least one route.
`ALTER ROUTE TO <relay>` changes the [error arms](#altering-error-arms) of one route where it
stands, and the same changes written directly change the junction's own arms.

Filter, per-input `WHERE`, construction, flush, collect, and error arm changes that keep the same
error relays are classified dynamic and hot-applied from the published schedule. Existing input
collectors, buffered route output, pending materialized-state work, subscriptions, and branch-local
processor state remain in place. Before publication, the runtime binds a complete typed plan for
each changed processor against its installed schemas, parametrization, lookups and UDFs. Existing
branches adopt that plan by typed revision identity, and branches that appear later start from the
same plan. Unchanged processors retain the exact prepared programs they already hold. A flush-policy
update also forces an immediate convergence pass so buffered output is evaluated against the new
policy without waiting for another input.

Input/route topology, attachment, parametrization, dependencies, and changed error-route targets are
classified entity pause. Nervix gates their source relays across the cluster, drains affected
relay owner buffers, dispatch slots, and node work, and swaps only the altered junction task. Pending materialized-state
work and branch presence residue are handed to the replacement before it resumes. Other nodes in
the domain continue to run; sibling consumers of a gated relay can experience bounded
backpressure until the gate is released.

## Deduplicator

Name the fields Nervix should remember in a schema. The deduplicator constructs one key in that
schema for each input record. For example, a notification is a repeat if the tenant and event ID
both match an earlier notification in the same branch.

```plexus
CREATE SCHEMA notification_key (tenant STRING, event_id STRING);

CREATE DEDUPLICATOR unique_notifications
  FROM notifications
  FILTER WHERE input.active
  DEDUPLICATE ON SCHEMA notification_key INHERIT tenant, event_id
  MAX TIME 10m
  PARAMETRIZED BY by_tenant
  TO unique_events
    INHERIT ALL
    FLUSH IMMEDIATE;
```

Deduplication state is branch-local. Duplicate details are logged at `debug` or `trace`, never at
`info`.

A parametrized deduplicator is one instance inside each branch. The instance knows only the records
of its own branch, is created with the branch and is destroyed with it, its keys included. The next
record of that branch key starts a new branch, with a new deduplicator that has seen nothing. A
repeat is therefore dropped for `MAX TIME` or until its branch ends, whichever comes first. Where a
repeat has to be dropped for the whole of `MAX TIME`, give the parametrizer a `TTL` of at least
`MAX TIME` and enough `MAX BRANCHES` for the branches that are live in that time.

A branch ends when its parametrizer partition removes it, because its `TTL` passed or the branch
limit needed its place. It ends as well when the cluster loses its record of the branch: the node
that ran the parametrizer partition is lost, and no replica holds that partition's list with the
branch in it. The deduplicator then [reports the branches it lost](#branches-lost-with-their-list).
A branch that moves to another node or partition, or stops and starts with its domain, is the same
branch and keeps its deduplicator's keys. Unparametrized work has no branch to end, so its one
deduplicator keeps each key for `MAX TIME`.

A key uses the fields of its schema in declaration order. `INHERIT` copies fields of the same name
from the input record before any `SET` assignments run. `INHERIT ALL` requires a matching key field
for every input field. To use fewer fields, list the fields to copy or name the fields to leave out
with `INHERIT ALL EXCEPT`. `SET` assigns fields in written order and may replace an inherited value
or an earlier assignment. Bare names and `input.field` read the original record. `output.field`
reads a key field initialized earlier.
The key must have every required field assigned, with the exact declared type and sensitivity.
An unassigned optional field holds a typed null.

Equal keys are repeats. Two nulls compare equal. Lists compare element by element in order,
including nested lists. A missing list and a present empty list are different keys. When a
`SET` assignment fails, for example on division by zero, the row fails alone with an
`evaluation` error of operation `deduplicate`. `error.operation_index` is the failing assignment's
zero-based position among the written assignments and `error.fields` reports the fields it reads. The row reserves no key, is compared with no remembered
key and is never dropped as a repeat, and the rows around it are deduplicated as if it were absent.
The error comes before any route, as [Message errors](#message-errors) describes.

### Inspect Remembered Keys

```plexus
SHOW DEDUPLICATOR unique_notifications STATE keys
  WHERE branch.tenant = 'alpha' LIMIT 100 FORMAT JSON;
```

`SHOW DEDUPLICATOR <name> STATE keys` reads the publication each selected branch made last through
the [shared state-table envelope](state-inspection.md#the-envelope). Its `keys` table contains
`partition` and `branch.<field>` (when parametrized), followed by the declared key fields in schema
order with their exact types. Sensitive values are redacted in returned cells while still usable in
`WHERE`. The last column is the time the key was first seen. It uses `seen_at` when available, then
the first free name among `seen_at_1`, `seen_at_2` and so on. Keys are listed oldest first within
each branch. Keys first seen at the same time, as those of one batch are, follow one another in a
fixed order that says nothing about their values. Expired keys are excluded by the domain's clock,
including when no new input has caused the branch task to prune them.

The ordered `WHERE`, `LIMIT ... AFTER` and `FORMAT` clauses, the order of the branches,
continuations, owner routing and typed refusals are shared with [materialized-state
inspection](relay.md#inspect-materialized-state). A continuation goes on behind the last key the
read looked at, whatever the deduplicator has remembered or forgotten since. Reading state does not
refresh a key's expiry. While a node restores the branches it kept, a read of them is refused as
`not_ready`, so no remembered key is reported as missing. During a [partition
transition](relay.md#changing-the-partition-count), each branch is read from its holder until
installation and from its claimant afterwards. Retained transfer copies add no duplicate rows or
counts. `DESCRIBE DEDUPLICATOR` reports `branches:`, `keys:` and `state bytes:` for each execution
unit; bytes include key values and their `seen_at` timestamps. Partitioned units prefix these lines
with the partition. An unavailable owner reports its typed refusal in place of the count.

#### End-to-End Example: Collisions, Sensitivity, Nested Lists, And Recovery

This example combines a colliding field name (`seen_at`), a `SENSITIVE` key field, an `OPTIONAL`
nested list key (`VEC<ARRAY<I64, 2>>`), branch isolation and recovery:

```plexus
CREATE SCHEMA payment_key (
  seen_at I16,
  account_ref STRING SENSITIVE,
  trail VEC<ARRAY<I64, 2>> OPTIONAL
);

CREATE DEDUPLICATOR unique_payments
  FROM incoming_payments
  DEDUPLICATE ON SCHEMA payment_key
    INHERIT account_ref, trail
    SET seen_at = CAST::<I16>(input.code)
  MAX TIME 1h
  PARAMETRIZED BY by_tenant
  TO first_payments
    INHERIT ALL
    FLUSH IMMEDIATE;
```

- **Branch scope and null/list equality.** Two records with the same key in different `by_tenant`
  branches both pass. Inside one branch, two missing optional `trail` values compare equal (the
  second is dropped as a repeat), while a missing `trail` (`NULL`) and a present empty list (`[]`),
  or `[[1, 2], [3, 4]]` versus `[[2, 1], [3, 4]]`, are distinct keys.
- **Inspection, field-name collision and sensitivity.** Running
  `SHOW DEDUPLICATOR unique_payments STATE keys WHERE branch.tenant = 'east' LIMIT 100 FORMAT JSON;`
  returns `state.seen_at` (`I16`), `state.account_ref` (redacted in returned cells, still readable
  in `WHERE`), `state.trail` (`VEC<ARRAY<I64, 2>>`), and the first-seen timestamp column renamed to
  `state.seen_at_1` because the key schema already defines `seen_at`.
- **Recovery.** Each branch's remembered keys and original first-seen times survive a restart,
  planned handoff, replica promotion and backup/restore, so a repeat sent after recovery stays
  suppressed until `MAX TIME` passes from its original sighting. Renaming a field in `payment_key`
  clears every branch's keyspace through the schema-change pause even if it still reads the same
  source field; editing only labels on `payment_key` keeps the keys intact.

### Delete Remembered Keys

A record that went wrong after the deduplicator let it through cannot simply be sent again, because
its next copy is a repeat. Make the deduplicator forget the record's key first:

```plexus
DELETE DEDUPLICATOR unique_notifications STATE keys
  WHERE state.event_id = 'evt-21234';
```

The deduplicator forgets the keys the condition selects, in every branch, and keeps every other key.
The next record with a forgotten key passes as a first record does and is remembered again. The
deduplicator goes on working meanwhile: it refuses and loses no record, and a branch holds its input
only for the moment in which it removes the keys. A copy the deduplicator had already dropped stays
dropped.

The condition reads the columns that [`SHOW DEDUPLICATOR ... STATE
keys`](#inspect-remembered-keys) lists, so the same condition in a `SHOW` lists beforehand the keys
that will go. Without `WHERE` every branch forgets every key. Expired keys are neither shown nor
counted.

The reply says how many keys went in all, and gives one line for each partition where the
deduplicator has partitions, with the branches it examined and changed and the number of keys that
went. The statement waits while the domain is stopped and for a partition whose node is gone. Ctrl-C,
the end of the session or `CANCEL AFTER <duration>` ends it early. The keys that went by then stay
forgotten, and the reply names the partitions that did not finish.

The keys go from memory at once and from the [saved copies](shutdown.md#saving-state) a little
later, so a key can come back when the node that ran the partition is lost before that. A
[`SYNC`](domains-and-time.md#saving-a-domain-on-request) after the statement saves the change at
once. [Changing State](state-inspection.md#changing-state) describes this, alterations and moves
that meet the statement, and the complete reply. The statement cannot be part of a `BEGIN ...
COMMIT` transaction.

### Altering Deduplicators

`ALTER DEDUPLICATOR` applies comma-separated operations in written order:

```plexus
ALTER DEDUPLICATOR unique_notifications
  SET DEDUPLICATE ON SCHEMA notification_key INHERIT tenant SET event_id = input.external_id,
  SET MAX TIME 30m,
  SET FILTER WHERE input.active,
  REPLACE ROUTE TO unique_events
    INHERIT ALL
    FLUSH IMMEDIATE;
```

The deduplicator-specific operations are `SET DEDUPLICATE ON SCHEMA <schema>` followed by the new construction,
and `SET MAX TIME <duration>`. It also supports the junction-style input, collection, filter, attachment,
parametrization, materialized-state, route, and error arm operations described above. A processor
must retain at least one input and one route. Duplicate materialized dependencies are rejected, and
drop/replace route operations require a unique target when multiple routes use the same relay.

Changing only `MAX TIME`, filters, per-input `WHERE`, collection, route construction/flush, or error
arms that keep the same error relays is dynamic. Changing the key construction is an
entity-pause operation: Nervix gates and drains the input relays, stops the old task, purges its
branch-local and persisted deduplication keyspace, then starts the replacement. Input/route
topology, attachment, parametrization, dependencies, and changed error-route targets also use entity
pause.

A structural edit to the key schema takes the schema-change pause and clears every affected
keyspace. Renaming a field clears the keys even if it still reads the same value. Editing only
schema labels preserves the keys. A rename that changes an assignment target can be applied in
the same transaction as the corresponding change to the key construction.

A [backup](backup-and-restore.md) archives each branch's keyspace with the time every key was
first seen. A restore installs those keys, so a duplicate of an archived message is suppressed and
each key expires `MAX TIME` after its archived first sighting.

## Reorderer

Name the fields a reorderer orders its held rows by in a schema. The reorderer constructs one key in
that schema for each input row, holds the row, and releases the rows it holds in the order of their
keys. For example, events of one branch leave ordered by when they occurred, then by their sequence
number:

```plexus
CREATE SCHEMA event_order (occurred_at DATETIME, sequence U64);

CREATE REORDERER ordered_notifications
  FROM notifications
  BY SCHEMA event_order
    INHERIT occurred_at
    SET sequence = input.source_sequence
  MAX TIME 30s
  PARAMETRIZED BY by_tenant
  TO ordered_events
    INHERIT ALL
    FLUSH IMMEDIATE;
```

Ordering buffers and maximum-time release are independent per branch.

The key is constructed exactly as a deduplicator's key is: `INHERIT` copies fields of the same name
from the input row before any `SET` assignment runs, `INHERIT ALL` and `INHERIT ALL EXCEPT` follow
the transforming-route rules, and `SET` assigns fields in written order and may replace an inherited
value or an earlier assignment. Bare names and `input.field` read the input row; `output.field`
reads a key field initialized earlier. The key must have every required field assigned, with the
exact declared type and sensitivity, and an unassigned optional field holds a typed null. A key
needs `INHERIT`, `SET` or both.

Keys compare field by field in the order the schema declares its fields, whatever order `INHERIT`
and `SET` write them in: the first field whose values differ decides. A null orders before every
other value of its field. Floats order as numbers, with equal signed zeros and the existing treatment
of NaNs, and bytes compare byte by byte. Lists compare element by element, including nested lists:
the first unequal element decides, a list that is a proper prefix of another orders first, and a
present empty list is a value of its own, after a missing optional list. Rows with equal keys leave
in the order they arrived, across batches too.

A `SET` assignment that cannot be computed for a row, such as a division by zero, is not a value.
Its row fails alone with an `evaluation` error of operation `reorder`, whose
`error.operation_index` is the failing assignment's zero-based position among the written `SET`
assignments and whose `error.fields` are the fields that assignment reads. The row never enters an
ordering buffer, and the rows around it are held and released in key order as if it were absent. The
error comes before any route, as [Message errors](#message-errors) describes.

The registry refuses a key before the change commits when its schema does not exist or declares no
field, when the construction leaves a required field unassigned or assigns a value of another type,
or when it would lower a field's sensitivity; the refusal names the reorderer and the schema, as in
`reorderer 'ordered_notifications' in domain 'production' BY compile failed for schema
'event_order'`. A schema a reorderer orders by cannot be dropped, and an edit of its fields is
validated against every reorderer that uses it, in the same transaction.

### Altering Reorderers

`ALTER REORDERER` uses the same ordered common processor operations, plus `SET BY SCHEMA` and
`SET MAX TIME`:

```plexus
ALTER REORDERER ordered_notifications
  SET BY SCHEMA event_order INHERIT occurred_at SET sequence = input.sequence,
  SET MAX TIME 10s,
  SET COLLECT FOR 25ms MAX BATCH SIZE 1MiB,
  SET ATTACHED;
```

`SET BY SCHEMA <schema>`, followed by the new construction, replaces the complete key. `SET MAX TIME
<duration>` changes only the maximum holding time. The shared input, filter, route, error arm,
materialized-state, attachment, and parametrization operations have the same validation and ordering
semantics as deduplicators and junctions.

`MAX TIME` and the shared expression/configuration-only aspects are dynamic. Changing the key uses
entity pause: the input relays are gated, every branch releases the rows it holds in the order of
the key that admitted them, and then the node task is replaced with the new key program, which
orders every later row. An edit of the key schema's fields changes the key too: it is a schema
change, so it pauses the domain, and during the pause's drain every branch releases the rows it
holds under the old key in the same way, while the rest of the domain still carries them on, before
the domain resumes with the new key. A change that does not happen, such as one whose drain runs
out, leaves the rows held. Changing only the labels of the key schema
changes nothing the reorderer holds. Structural shared operations also use entity pause.

### Inspect Held Rows

```plexus
SHOW REORDERER ordered_notifications STATE pending
  LIMIT 100 FORMAT JSON;
SHOW REORDERER ordered_notifications STATE pending
  WHERE branch.tenant = 'alpha' AND ordering_key.sequence > 100 FORMAT TEXT;
```

`SHOW REORDERER <name> STATE pending` reads the rows the reorderer holds back as one flat table. It
takes the same ordered `WHERE`, `LIMIT ... AFTER` and `FORMAT` clauses, typed envelope, redaction,
continuation and refusals as
[`SHOW RELAY ... MATERIALIZED STATE`](relay.md#inspect-materialized-state). A row's `state.<column>`
columns hold the input relay's fields, then `output`, the route it waits on numbered from `0` in
declaration order as `DESCRIBE REORDERER` numbers its outputs; `received_at`, when the batch holding
the row arrived; and `release_at`, when the route releases what it holds: `MAX TIME` after its first
held row arrived, or the route's `FLUSH EACH` deadline when that comes first. The appended `output`,
`received_at` and `release_at` take the first `<name>_<n>` no field of the input row holds when one
of them already has their name. Every route holds its own rows, so a row waiting on two routes is
listed once for each. Each branch lists its routes in order and, within a route, the rows in the
order they arrived; rows are released in key order regardless.

The key a row is ordered by follows as the table's `ordering_key.<field>` columns, one per field of
the key schema, in its declaration order, with the field's declared name, type, nullability and
sensitivity. A key field keeps its name even when a field of the input row has the same name, as an
`INHERIT`ed field always does and a `SET` field often does: the scope keeps the two apart, so
`state.priority` is the value the row arrived with and `ordering_key.priority` the value it is
ordered by. `WHERE` reads a key field the same way, and a key field the key schema declares
`SENSITIVE` is redacted like any sensitive field. Text writes each row with every column under its
display name:

```text
{"partition":0,"branch.tenant":"east","state.priority":5,"state.sequence":2,"state.output":0,"state.received_at":"…","state.release_at":"…","ordering_key.priority":-5,"ordering_key.sequence":2}
```

JSON gives each column its `scope` (`ordering_key` for the key's fields), `name` and `display_name`.
A client reads a key field by its scope, never by a column name, as [State
Inspection](state-inspection.md#the-envelope) describes. No other table has `ordering_key` columns,
and a `WHERE` that reads one on another table is refused as `unknown_column`.

Each branch task answers the read at once with what it held at the end of its last batch, also while
a batch of it waits for a worker or for memory. The read asks the branches one after another, in the
order of their keys. So an inspection never sees a partial batch, never waits for one, and never
changes what the reorderer releases or in which order. A branch whose stop waits for its batch in
hand still answers. One that has ended adds no rows, and a reorderer that is being stopped refuses
the read as `owner_unavailable`. A unit that has not yet installed every branch its node held, while
it restores them after its task starts or takes the unit over, refuses the read as `not_ready`
instead of reporting the branches it has not restored as empty.

A continuation names the last row the read looked at by its route and its arrival number, which a
row keeps for as long as it is held. The next reply goes on behind that row, whatever its branch has
taken in or released since. The rows a reply returns are copied into the owner's bounded inspection page, and
one that finds no room now is read next, as [Bounds And
Memory](state-inspection.md#bounds-and-memory) describes for every table.

`DESCRIBE REORDERER` names the key in one line, `order by: SCHEMA event_order INHERIT occurred_at SET
sequence = input.source_sequence`, the schema and construction as `SHOW CREATE REORDERER` writes
them.

`DESCRIBE REORDERER` reports, for each execution unit, the branches the reorderer runs and
the rows and bytes they hold, after its placement lines. The bytes are the logical Arrow bytes each
route charges against `MAX BATCH SIZE`:

```text
branches: 2
rows: 4
state bytes: 2048
```

A partitioned reorderer prefixes each line with its partition, as in `partition 3 rows: 1`. A unit
whose owner cannot be read reports the typed refusal in place of each count, as in
`rows: unavailable (owner_unavailable)`, and a unit still restoring its branches reports
`rows: unavailable (not_ready)`. A stopped domain keeps its placement but runs no unit, so a stopped
reorderer reports every count of every unit as unavailable, and its `SHOW REORDERER ... STATE` is
refused, both as `owner_unavailable`:

```text
branches: unavailable (owner_unavailable)
rows: unavailable (owner_unavailable)
state bytes: unavailable (owner_unavailable)
```

`DESCRIBE REORDERER` also reports `persistent state: true` and `replicated state: true`: the node
saves the rows a reorderer holds, and its replicas keep a copy of them, as [Held Rows When A Node Is
Lost](#held-rows-when-a-node-is-lost) describes.

#### End-to-End Example: Schema Precedence, Collisions, Nested Lists, And Recovery

This example declares `priority` before `sequence` and a nested list `trail` plus a `SENSITIVE`
tie-breaker in the key schema, while `SET` writes `sequence` before `priority`:

```plexus
CREATE SCHEMA delivery_order (
  priority I64 OPTIONAL,
  sequence I64,
  trail VEC<ARRAY<U32, 2>> OPTIONAL,
  secret STRING SENSITIVE
);

CREATE REORDERER held_deliveries
  FROM incoming_deliveries
  BY SCHEMA delivery_order
    INHERIT priority, trail, secret
    SET sequence = input.sequence / input.step,
        priority = -output.priority
  MAX TIME 10m
  PARAMETRIZED BY by_tenant
  TO ordered_deliveries
    INHERIT ALL
    FLUSH EACH 1h MAX BATCH SIZE 1MiB;
```

- **Schema-declaration ordering precedence.** Even though `SET` computes `sequence` before
  overwriting `priority`, held rows sort by `priority` first, then `sequence`, then `trail`, then
  `secret`, following `delivery_order`'s field order. A null `priority` orders before every present
  priority, a null `trail` orders before an empty `[]`, and a shorter prefix list orders before a
  longer list with the same prefix. Equal keys release in arrival order across batches within each
  `by_tenant` branch.
- **Inspection, collision disambiguation and sensitivity.** Running
  `SHOW REORDERER held_deliveries STATE pending WHERE branch.tenant = 'east' AND ordering_key.sequence > 0 FORMAT JSON;`
  lists held rows in arrival order within each branch and route. The original input value appears
  under `state.priority` while the negated ordering key appears under `ordering_key.priority`, so
  shared names never collide. `ordering_key.secret` is redacted in returned cells while still usable
  in `WHERE`.
- **Recovery and alteration.** Replicas keep copies of the held rows and their keys so an owner
  loss or restart preserves them. Replacing the ordering key with `ALTER REORDERER ... SET BY
  SCHEMA` gates input, releases held rows under their admitting key, and then applies the new key to
  later rows.

### Held Rows When A Node Is Lost

Nervix keeps a copy of the rows a reorderer holds, on the disk of the node that runs it and on every
replica. Suppose `ordered_notifications` holds 500 notifications of a `MODE NO ACK` source when its
node is lost. With one replica, the node that takes over continues with the notifications of the
last copy and releases them in the order of their keys. Without a replica, only the disk of the lost
node has the copy: the node continues from it when it comes back before another node has taken over.

Nervix saves and copies the held rows of a branch [like every other
state](shutdown.md#saving-state), and only when they changed. The branch copies no row for that and
waits for no disk and no replica, so the copies hold up neither its input nor its output. They cost
no write and no message for each row either: a reorderer that releases every row before the next
copy is taken writes nothing.

After the loss of a node, a crash of the whole cluster, a power loss, or a stop that was enforced,
every branch continues from its newest surviving copy:

- **What it holds again.** Every row of the copy, with its key, its time of arrival and the route
  that held it. A route releases its rows in key order at the deadline it had, in the domain's time,
  and at once when that deadline has passed. A domain can start again at an earlier time than the
  one it stopped at. A row that arrived later than that counts as arrived at the start, so neither
  it nor a row behind it waits longer than `MAX TIME` and the route's `FLUSH` allow.
- **What it lost.** The rows the branch took in after the copy. A source that waits for an
  acknowledgement sends them again; a `MODE NO ACK` source does not.
- **What can leave twice.** A row the copy holds that its source sends again too, because nobody had
  acknowledged it, and a row its route released after the copy was taken.
- **Who hears of it.** A restored row carries an acknowledgement of its own, as a generated row
  does. Its source was answered already or sends the row again, so nothing about the restored one
  reaches it. A pause, a stop and a backup treat the row like any other held row.
- **What keeps the branch alive.** A restored row is in motion like any other held row, so the
  branch's [`TTL`](relay.md#ttl) counts from the moment the last one is through. If the cluster was
  down for longer than the `TTL`, its branches are still there when it returns: none of them
  expires before the reorderers have their rows back.

A branch continues only while it still exists. Its parametrizer's partition keeps the list of
branches, and that list reaches a replica apart from the copies, so either can be the older one. A
restored branch therefore releases nothing until its node has found it in that list, or until a new
row for it arrives, which only a branch in the list receives. The node that takes over has the
partition's node confirm the list first, because it may have been out of reach when a branch began.
A branch the confirmed list does not name has ended, and no row of its copy leaves, so the rows of an
evicted branch never return.

Each restore that continues any branch with rows is reported once at `info`: `reorderer branches
continued with the rows of their last copies; a row a branch took in after its copy is lost unless
its source sends it again`, with the `domain`, the `reorderer` and the number of `branches`. No
branch key appears. Branches that ended because the list came back older than they are count there
too, and the reorderer then [reports them as lost](#branches-lost-with-their-list).

Planned operations carry no held row. A graceful `STOP`, a node's shutdown, `RELOCATE`,
`DRAIN NODE`, a change of the partition count and an alteration that replaces the reorderer cut the
rows it still holds and report them, and their sources hear that they were not processed. Before
that, each branch publishes that it holds nothing, so no row is both sent again by its source and
restored. After a stop that is enforced no branch publishes anything more: its answer lists the rows
as cut, but their last copy stays, and the rows of that copy continue after `START`. A backup
contains no row a reorderer holds.

## Window processor

Windows are set-only. Aggregates appear directly in route `SET`; there is no `AGGREGATE` clause.
`input.field` is valid only inside aggregate arguments, and aggregates cannot be nested:

```plexus
CREATE WINDOW PROCESSOR latency_windows
  FROM latencies
  FILTER WHERE input.latency >= 0
  WIDTH 5m DURATION
  STEP 1m DURATION
  MAX STATE SIZE 1MiB
  PARAMETRIZED BY by_tenant
  TO latency_summary
    SET count = COUNT(input.latency),
        count_plus_one = COUNT(input.latency) + 1,
        minimum = MIN(input.latency),
        maximum = MAX(input.latency),
        tenant = FIRST(input.tenant)
    WHERE output.count > 0;
```

Aggregate calls may participate in larger scalar expressions and combine with constants. Route
`WHERE` reads the finalized output and cannot read live input rows. Windows use `WIDTH` and `STEP`,
never `FLUSH`. [Window Aggregates](filter-map-functions.md#window-aggregates) owns every aggregate's
types, null handling, numerical behavior, errors, and sensitivity, and
[Approximate Sketches](filter-map-functions.md#approximate-sketches) owns the accuracy, memory, and
expiry of the sketch aggregates.

If a calculation fails, the [error rules](#message-errors) on that output route decide how to handle
the failed result. A window result combines several readings, so its rules have no single `input`
row to read or refuse. Nervix still sends the other results and advances by the declared `STEP`.
For a width of two readings and a step of one, a failed result for the first pair still leaves the
second reading available to pair with the third. The failure does not ask the source to resend its
readings.

Use `COLLECT_VEC` for a variable-length sequence and `COLLECT_ARRAY` for a fixed axis. The
[collection contracts](filter-map-functions.md#window-aggregates) give their argument, width and
result types. Choose a new window processor when a different count width changes the result
schema. Both forms use the branch's retained argument columns through restart and ownership
changes. Those values and the shared `sequence` structure are visible through
[window state inspection](#inspect-retained-window-state).
The [sampled-sequence walkthrough](quickstart-generators.md#collect-samples-for-a-fixed-tensor)
shows how a generator, window and inferencer use these fields.

The window's resident memory reading shows the private bytes of its retained entries, computed
argument columns and accumulator structures, including sketches and delayed histogram removals.
It reports projected arguments and retained input columns as shared input, using the full Arrow
allocation size. The node keeps counting any input and argument allocations pinned by a publication
until the last reference is released. See [Resident memory](state-inspection.md#resident-memory).

`MAX STATE SIZE <bytes>` caps the live state of each branch. It charges retained Arrow
input and argument allocations, with room to rebuild them after a restart or a move, row handles,
branch keys, and the reserved capacity of every sketch in every active pane. `DESCRIBE DOMAIN` shows
[what the fullest branch takes of the cap](memory-planning.md#read-what-a-graph-holds). A row that
would exceed the cap, or a row whose aggregate arguments fail, is refused before it changes the
window. The refusal, with operation `window`, is `LIMIT` for a row over the cap and `EVALUATION` for
a failed argument, and goes to the window processor's own [error arms](#errors-before-the-routes),
which read the refused row as `input`; a refusal they do not handle is reported and the row is not
acknowledged. Sketches require this clause and duration
`WIDTH` and `STEP`. The parametrizer's required `MAX BRANCHES` bounds live sketch state across all
its partitions to `MAX STATE SIZE * MAX BRANCHES`, and each partition to `MAX STATE SIZE` times its
share. An unparametrized window has one state.
A sketch's pane size is the greatest common divisor of its width and step, aligned to the Unix
epoch. Each pane includes its starting timestamp and excludes the next pane's starting timestamp.
Stepping removes records strictly before the step cutoff; records exactly at that cutoff remain.
Panes are merged only from rows still in the active window and are rebuilt after stepping.
Published branch snapshots share the retained Arrow input and argument columns, seal them in bounded
sections, and rebuild the same sketches from those columns when ownership moves, a node recovers or
a [backup](backup-and-restore.md) is restored. A window whose retained rows exceed one 8 MiB
snapshot section persists section by section, through one staged file or, while the node's [staging
area](backup-and-restore-architecture.md#staging-room) has no room, straight into the node's state
store. The window's own `WIDTH` and `MAX STATE SIZE` bound the state it persists. Histogram delayed removals travel in bounded
typed sections beside the columns. A restored window continues only under the archived window model
and branch lifetime; otherwise it starts empty and the restore reports a warning.

Admission reads each consecutive run of retained rows as typed Arrow value slices with their
validity bits. Counts and integer sums are exact across run boundaries. Floating-point sums and
statistics merge each run's compensated or centered result into the branch-local window, so their
last rounded digits can depend on the run and lane grouping. Stepping refolds surviving runs;
restoring a snapshot re-admits its retained rows.

In a window route, `COUNT`, `SUM`, `FIRST`, `LAST`, `MIN`, and `MAX` always name window aggregates.
The [array and vector functions](filter-map-functions.md#array-and-vector-functions) with the same
names apply to one `ARRAY` or `VEC` value everywhere else.

### Window Acknowledgements And Recovery

A window confirms each input row as soon as it admits the row into its state, once the row fits
`MAX STATE SIZE` and its aggregate arguments have been evaluated. The rows it retains hold no
acknowledgement: they are state, like a deduplicator's keys, and stepping past a row answers
nothing. A source therefore never waits for a window to fill or step, and a `MODE ACK SEQUENTIAL`
source can feed a window that needs several rows. A row the window refuses before admission,
because it would exceed `MAX STATE SIZE` or an aggregate argument fails, is handled by the node's
error handling, as [Message errors](#message-errors) describes.

Each window result is a new row with an acknowledgement of its own, as a generator's row is. Nothing
waits for its outcome, and a domain drain counts it only while it is in motion. A result that fails
downstream refuses no input row and makes no source send anything again. `ATTACHED` and `DETACHED`
windows produce results the same way.

No failure after admission empties a window. A publication of the live window that fails keeps
every row, is reported as an `INTERNAL` error that names no row, so no error rule handles it, and is
tried again at the next publication. A single result that fails is handled by its route's error
rules, as above, and the window steps as after any result. A window that cannot compute its
results at all reports the failure the same way and keeps its rows. Only the eviction
or expiry of a branch, and a window whose routes are all gone, clear rows the window accepted. The
rows that go with a removed branch are counted by
[`nervix_window_dropped_rows_total`](metrics-and-observability.md#raw-metrics), and raise no error: a
key that goes quiet is normal.

A planned operation carries the window with every row it admitted: `STOP` and `START`, a restart in
order, `RELOCATE`, `DRAIN NODE`, a [partition move](relay.md#changing-the-partition-count), and a
quiesced backup and its restore cut nothing and send nothing again. A window whose time runs out
while it moves, or while a change rebuilds its domain, still sends its result once. For example, a
window of 6 seconds that is on its way to another node when its time runs out sends its result from
the new node. One whose time runs out while its domain is paused for a new junction sends it when
the domain runs on. After a crash, a forced recovery, an enforced stop, a power loss or a restore
from a `WITHOUT PAUSE` backup, a window branch continues from the newest surviving copy of its
window. Rows the window confirmed after that copy are lost: no source sends them again, so nothing
is counted twice. While the branch itself continues, a crash loses at most the rows accepted since
the window's newest copy, which is the contract [Inferencer State And
Recovery](inferencer-state.md#replay-skips-and-duplicates) states for carried tensors.

A node that was only out of reach still runs the window when it learns that another node took it
over. From then on it confirms no further row. Each one is refused, so its source sends it again,
and the new owner counts it. In front of a `DETACHED` window the input relay on the same node does
this, because it answers for the window's rows. Where the new owner went on from a copy of the
window, it also sends the result once the window's time runs out, and the former owner sends none
any more.

A window continues only in a branch that still exists. Its parametrizer's partition keeps the list
of branches, and that list reaches a replica apart from the copies of their windows. When the node
that ran the partition is lost, the newest list that survives decides, and it can be older than the
copies. A branch it does not name [has ended](#deduplicator), and every row of its window is lost,
the copied ones included. For example, a replica holds a window of `acme` and a window of `beta`
with one row each, and a list that names only `acme`. Once the replica takes over, `acme` continues
with its row, and the next record of `beta` starts a new branch with an empty window.

Every copy a window branch publishes records whether it is the branch's final copy, published as the
branch stopped or handed over or taken by a quiesced backup cut, after which the window confirmed
nothing, or a running copy with the domain time it was published at. A planned ending always leaves
a final copy, even when the window has not changed since its last save. The first running copy
after a final copy, and the first copy of a branch lifetime, is persisted at the next replication
poll instead of waiting for the snapshot interval, so a crash right after `START` leaves unreported
at most the loss of the rows taken before that poll; later copies keep the interval.

Each restore of a window processor's branches that continues any of them from a running copy, and
each branch a partition move installs from one, is reported once at `info`: `window branches
continued from running copies; rows the window confirmed after a copy are lost`, with the `domain`,
the `window`, the number of `branches` that continued from a running copy,
`oldest_copy_published_at`, the domain time of the oldest such copy, and `oldest_copy_age`, its
age in domain time, left out when the domain's clock cannot be read or stands before the copy. No
branch key appears. The counter
[`nervix_window_state_recoveries_total`](metrics-and-observability.md#window-state-recoveries)
counts these reports.

Some of those branches can be missing from the list of branches their parametrizer's partition
recovered. The processor ends them once the partition's node confirmed the list, and until then every
branch goes on with its rows. It then [reports the ones that were
lost](#branches-lost-with-their-list) with the older list. A branch that the partition itself had
ended before the node was lost is not among them.

### Inspect Retained Window State

```plexus
SHOW WINDOW PROCESSOR latency_windows STATE rows
  WHERE state.latency > 1000 LIMIT 100 FORMAT JSON;
```

`SHOW WINDOW PROCESSOR <name> STATE <table>` reads the generation each selected branch published
last and returns one flat table (`rows`, `header`, or `accumulators`). The `rows` table contains the
retained input fields, followed by `sequence`, `received_at`, and `argument_0` onwards: the saved
argument columns in flattened aggregate-demand order. Input fields and argument expressions retain
their declared sensitivity and are redacted before encoding. Rows are listed by branch and then
sequence. A read never changes, emits or steps the live window.

Two additional tables describe the window each selected branch has published, also an empty one:

- `header`: `publication_revision`, `rows`, nullable `first_sequence`, `next_sequence`, nullable
  `incarnation`, nullable `due_at`, and `state_bytes`. The due deadline is the earlier of the oldest
  retained input's duration-width deadline and any delayed histogram removal. A branch with neither
  has no due deadline. State bytes use the production `MAX STATE SIZE` charge, including shared
  Arrow allocations, row handles, branch keys and reserved sketch panes.
- `accumulators`: `structure`, the demand index starting at zero; `kind`, the VM's storage-kind
  name; and `count`, the number of contributing retained argument rows, including pending delayed
  histogram removals. Sketch contents and internal values are never exposed.

`LIMIT` counts the rows of the table the statement names: retained input rows, one header for each
branch, or one row for each accumulator of a branch. A continuation names a retained row by its
`sequence` and an accumulator by its `structure`. The next reply goes on behind it, whatever the
window has taken in or evicted since. Each table is read by a statement of its own, so two of them
can show the same window at different moments. A row that does not fit the current page is read next, as [Bounds And Memory](state-inspection.md#bounds-and-memory) describes for every
table. Read through another node, a single row whose encoded columns exceed the owner's snapshot
section bound, 8 MiB, is refused as `reply_too_large`. Conditions, formats, owner routing and
refusals follow the [shared inspection contract](state-inspection.md). While a node restores the
branches it kept, a read of them is refused as `not_ready`. During a [partition
transition](relay.md#changing-the-partition-count), each branch is read once, from the partition
that counts for it, also while its holder retains the transfer checkpoint.
`DESCRIBE WINDOW PROCESSOR` reports each unit's `branches:`, `rows:` and `state bytes:` without
returning retained rows; the byte count is the sum of the same per-branch charges in the headers.

### Window aggregate functions

The aggregates a window route can compute are `COUNT`, `COUNT_IF`, `BOOL_AND`, `BOOL_OR`, `SUM`,
`AVG`, `MIN`, `MAX`, `FIRST`, `LAST`, `ARG_MIN`, `ARG_MAX`, `VAR_POP`, `VAR_SAMP`, `STDDEV_POP`,
`STDDEV_SAMP`, `COVAR_POP`, `COVAR_SAMP`, `CORR`, `PERCENTILE_LINEAR_HISTOGRAM`,
`APPROX_COUNT_DISTINCT`, `APPROX_QUANTILE`, and `APPROX_TOP_K`. See
[Window Aggregates](filter-map-functions.md#window-aggregates) for each one's arguments, result, and
behavior. `SUM` and `AVG` return the type of the field they fill or the type written after their
name, as in `SUM::<I64>(input.small) > 1000`; see [Result Types Of
Totals](filter-map-functions.md#result-types-of-totals). `DESCRIBE WINDOW PROCESSOR` lists the
shared structures that answer them, each `SUM` and `AVG` with the type it settled on.

A duration width begins at the first retained record's low watermark and becomes due when an input
watermark or the bound domain clock reaches that logical target. A paced `TIME RATE` therefore
changes how soon a partially filled window becomes due in real time without changing its source
event timestamps. Each branch owns independent entries, aggregate state, and deadlines.
The emitted record keeps the minimum input low watermark and uses the emission execution snapshot
as its high watermark.

## Inferencer

Commands that bind an ONNX model inspect its tensor metadata behind the node's control semaphore,
in the ONNX Runtime environment the node loaded when it started: an inspection opens no native
library ([Detected Properties](node-settings.md#detected-properties)). Each inspection is admitted
with a bulk admission token, since ONNX Runtime allocates what it loads itself. Its thirty-second
bound covers memory admission, the wait for a control permit, model loading, metadata extraction
and session release. While every control permit is held, the inspection waits for one; once a permit
frees, the same valid inferencer is created. Tensor names, element types and dimensions are checked
before the model is committed.

Inferencers keep the explicit tensor mapping surface. `INPUTS` expressions may read `input`; route
construction cannot. Routes read immutable generated model fields, declared materialized state,
and the branch:

```plexus
CREATE INFERENCER score_events
  FROM features
  USING RESOURCE scoring VERSION 1
  FILE "score.onnx"
  WORKING MEMORY RELEASED
  INPUTS {
    "features" DENSE TENSOR<F32>[2] = input.features
  }
  OUTPUT SCHEMA {
    "score" DENSE TENSOR<F32>[1]
  }
  PARAMETRIZED BY by_tenant
  TO scores
    SET tenant = branch.tenant,
        score = score
    FLUSH IMMEDIATE;
```

Every required route-output field is explicit. The source input is not implicitly inherited.

Shape a fixed sequence to the model's exact input dimensions with the
[list shape functions](filter-map-functions.md#array-and-vector-functions). For example, an
`ARRAY<F32, 6>` field maps to `DENSE TENSOR<F32>[2, 3]` with
`list_reshape(input.sequence, 2, 3)`. `INPUTS` accepts shape operations checked when the
statement is applied. If a conversion or calculation fails for a row, the inferencer's own
`ON EVALUATION ERROR` arm can handle it. The final tensor field must be required and have the
model's exact `F32` element type.

`USING RESOURCE` requires `VERSION <n>` or `VERSION LATEST`. The inferencer loads the model file
from the one version it stores, so a later upload of the resource does not change the scoring
model; see [Versioning](resources.md#versioning).

### Working memory

Every `CREATE INFERENCER` states its working memory right after `FILE`: `WORKING MEMORY RELEASED` or
`WORKING MEMORY RETAINED`. The clause has no default. It decides what a model's session keeps,
from one run to the next, of the memory a run computes in: the intermediate tensors between the
model's operators and the tensors it answers with. A node loads one session of a model for every
branch on it that runs the model with the same working memory, so the choice applies once per model
on each node; branches that keep different working memory run sessions of their own.

- `RELEASED` keeps nothing between runs. A run allocates each intermediate tensor when it needs it
  and frees it when the run ends, so between runs the session holds only the model: the weights and
  the graph ONNX Runtime optimized from them. Memory a run frees goes back to the process, where
  any other run can use it.
- `RETAINED` keeps a run's working memory for the session's next run, whichever branch's it is, in
  one memory pool and one memory plan for each set of input shapes the session has run. A later run
  then allocates almost nothing. The pool grows in steps that double and never shrinks, so until the
  last branch that runs the session ends it keeps at least the most working memory its runs needed
  at once and often more, and a batched model keeps a plan for every batch size it runs. The state
  tensors the session's runs return to branches that carry `STATE` live in the pool too.

`RELEASED` costs one allocation and one release per intermediate tensor in every run. That is
noticeable only for a model made of many small operations, run on small batches: a model of 120
small operations, run one message at a time, measured about 9% slower per run released than
retained. A model whose operators do substantial work, or whose batch sizes vary, gains nothing
measurable from `RETAINED` and keeps the most memory with it. No executor budget limits the memory
`RETAINED` keeps, so choose `RETAINED` only for a model you have measured. `DESCRIBE INFERENCER`
reports the retained working memory with the model, as `session bytes`, and the working memory of
runs in progress, as `run bytes`; see [What A Model Session
Holds](capacity-planning.md#what-a-model-session-holds).

`SHOW CREATE INFERENCER` renders the clause after `FILE`, and `DESCRIBE INFERENCER` reports it as
`working memory: released` or `working memory: retained`. Nervix also sets every other option of
the ONNX Runtime session itself rather than leaving it to the library: one operator thread and one
graph thread (see [Execution](#execution)), and the library's full graph optimization level. The
library's own telemetry is off for the whole process, so a server sends nothing to Microsoft
whether or not it runs an inferencer; see [ONNX Runtime
Telemetry](node-settings.md#onnx-runtime-telemetry). The binding inspection at `CREATE` never runs
the model, and its session is always released.

### Execution

Every inferencer, with or without `STATE`, runs its model once for each batch it admits, before
any route. It evaluates `INPUTS` over the whole batch, runs the model, and appends the outputs to
every route's buffer. Every route receives that one result, and a route's `FLUSH` decides only when
the route dispatches what it holds; no route runs the model again. `FILTER WHERE` rows never reach
the model, and materialized dependencies resolve before admission, so every route of a batch reads
the values resolved when the batch was admitted.

The tensor declarations select one of two execution modes:

- **One message at a time**, when no tensor declares `BATCH`: one model call for each admitted
  message, in arrival order. A message the model refuses, or whose outputs the declaration does
  not describe, fails alone.
- **Batched**, when every tensor declares one `BATCH` axis: one model call for each group of the
  admitted batch's messages whose mapped tensors share one concrete shape, the messages joined
  along the `BATCH` axis in arrival order. The model's batch is the admitted batch: a relay batch,
  or the batch `COLLECT FOR` releases. Size model batches with
  `COLLECT FOR <duration> MAX BATCH SIZE <bytes>` on the input; a route's `FLUSH` dispatches results
  and never forms a model batch. A call the model refuses raises a `REFUSED` error for each of
  its messages. The error carries the native status without the model's diagnostic text,
  which can quote tensor values.

In both modes, the inferencer handles failures in its own work once per affected row through its
[own error arms](#errors-before-the-routes). A failed `INPUTS` expression is `EVALUATION`.
Mapped values that do not form the declared input tensors are `VALIDATION`. A row the model
refuses is `REFUSED`. An output tensor with the wrong shape or type is `INTERNAL` for the rows
the runtime can identify, or for every row of the batch if it cannot identify them.

If the inferencer cannot find or load the model, or cannot start processing the batch, it raises
one `INTERNAL` error for each row. The next batch attempts to load an unavailable model again.
When no arm matches, Nervix reports the error and negatively acknowledges the row. An arm that
ends in `RETHROW` also negatively acknowledges the row. Good rows reach each configured output
route with their model results. A failure while a route evaluates its own output is offered to
that route's error arms.

Model calls run behind the node's data-path semaphore, each run holding one permit on a blocking
thread. When every permit is held, the admitted batch waits until one frees, without failing, and the
branch keeps its session while it waits. One
message at a time, a message's working set is its mapped input, the native copy the model reads, its
public outputs and any carried state; a message whose working set exceeds the configured relay
operation limit raises a `LIMIT` error for that message, and the other messages of
the batch run in admitted jobs whose working sets fit that limit. A batched call cannot be divided,
so it runs whole and is charged at most that limit. The charge covers what Nervix holds for the run,
not the intermediate tensors the model computes inside it: [`WORKING MEMORY
RELEASED`](#working-memory) frees those when the run ends, and `RETAINED` keeps them for the
branch's next run.

Acknowledgements wait for dispatch: the inferencer releases its share of a message once every route
has taken or buffered its own. A route failure's error record carries the admitted input message as
`input`, never the generated tensors.

### Carried state

A model can carry state from one message of a branch to the next. Name the carried values with the
fields of an internal schema, give a fresh branch the first value of every field with
`INITIALIZE`, hand a field to a model input with `state.<field>`, and declare with `SAVE` which
model output holds each field's next value:

```plexus
CREATE SCHEMA running_state ( total ARRAY<F32, 2> );

CREATE INFERENCER running_total
  FROM features
  USING RESOURCE scoring VERSION 1
  FILE 'running_sum.onnx'
  WORKING MEMORY RELEASED
  INPUTS {
    'features' DENSE TENSOR<F32>[2] = input.features,
    'state_in' DENSE TENSOR<F32>[2] = state.total
  }
  STATE SCHEMA running_state
    INITIALIZE { total = ZEROS }
    SAVE { total = 'state_out' DENSE TENSOR<F32>[2] }
  OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
  PARAMETRIZED BY by_tenant
  TO scores SET score = score FLUSH IMMEDIATE;
```

The schema field gives the carried value a stable name for authors and operators, while the model
keeps its own port names. `STATE SCHEMA` names an existing internal schema of the domain. Each of
its fields is a required `F32` or a fixed-size `ARRAY` of `F32`, such as `ARRAY<F32, 2>` or
`ARRAY<F32, 2, 3>`; an `OPTIONAL` field is refused. A field's type fixes its tensor type: `F32` is
`DENSE TENSOR<F32>[]` and `ARRAY<F32, 2, 3>` is `DENSE TENSOR<F32>[2, 3]`. Referencing a schema for
state places no requirement on processor key equality or ordering.

`INITIALIZE { <field> = <value>, ... }` is the complete record a fresh branch starts from. It sets
every field of the schema exactly once; an unknown, repeated or missing field is refused. `ZEROS`
fills a field with zeros at its declared type and shape. Any other value is a constant expression
checked against the field's declared non-null type, following the same numeric literal typing rule
as route `SET` and `UPDATE ... STATE`: unadorned numeric literals take the declared `F32` element
type, so `[1.0, 10.0]` fills `ARRAY<F32, 2>` and `1.0` fills `F32` without a `CAST`, and explicit
`CAST::<F32>(...)` continues to work. It uses deterministic functions, reads no row, branch,
materialized value, model result, previous state or other field, and performs no side effects.
Nervix validates the whole record before storing the inferencer and prepares it once per revision,
shared by every fresh branch.

`INPUTS` hands a field to the model with `'<port>' <tensor type> = state.<field>`. The binding is
the whole value of that model input, with no function, cast or arithmetic, and the VM never
compiles it: the tensor a branch carries goes to the model as it is. Parentheses around the field
change nothing, so `(state.<field>)` is the same binding. An input that reads a state field inside a
larger expression, such as `abs(state.total)`, is refused before activation. Every field is read by
exactly one model input, whose tensor type is exactly the field's.

`SAVE { <field> = '<port>' <tensor type>, ... }` names, for every field exactly once, the model
output that holds its next value, with the output's tensor type written as `OUTPUT SCHEMA` writes
it and equal to the field's. A `SAVE` value is only a model output: a function call, cast,
arithmetic, field reference or conversion is refused, and the VM never compiles it. A saved output
holds a state update, so it appears in no other clause and routes cannot read it; `OUTPUT SCHEMA`
declares the outputs routes read. A model that also reports its state to routes returns it on a
separate output.

A stateful inferencer cannot declare `BATCH` in any input or output. Port names are distinct across
the declaration, and every ONNX input and output must be bound exactly once, by `INPUTS`,
`OUTPUT SCHEMA` or `SAVE`. Each state port must match its declared shape; a dynamic ONNX axis may
be instantiated with the fixed size the declaration supplies.

Carried state is a variation of [one message at a time](#execution): each branch invokes the model
once for each admitted message, in arrival order, and carries its fields from one message to the
next. A message the model accepts advances every field together, from the outputs `SAVE` names; no
input row, prior state or other field supplies a field's next value. A message that fails alone,
including one whose saved output has the wrong shape, leaves the whole preceding record intact, and
`FILTER WHERE` runs before the model, so a filtered row changes no state. A batch too large for one
job runs its messages as several jobs, and its state advances only once every job's outputs are
joined into the batch's outputs. Messages that fail because their outputs cannot be joined leave the
preceding state intact as well, so each comes again and counts once. Route count and flushing never
decide whether the state advances.

Each admitted batch that advances the state publishes an immutable generation of the record. Nervix
saves and copies the newest generation [like every other state](shutdown.md#saving-state). A restart
continues from the newest surviving snapshot for that model binding and branch incarnation. Recovery
can skip updates made after that snapshot. Inference hands each input's acknowledgement share on
with the output row it dispatches for it, so an input stays unacknowledged, and holds the ingestor's
position, until that row and every other attached consumer of the input have finished. A redelivered
input invokes the model again, including when the restored state already reflects it. A graceful
stop persists the final generation before the branch ends. `STOP` followed by `START` retains it. A
planned ownership handoff, by `RELOCATE`, a node drain or a placement change, carries the generation
each branch published at the handoff's freeze, so the new owner continues every branch from every
input the former owner admitted. An owner loss continues from the newest surviving snapshot, or
reports the branches it reset; see [When The Former Owner Is
Gone](shutdown.md#when-the-former-owner-is-gone). A branch that is [lost with its
list](#branches-lost-with-their-list) loses its record too. A [backup](backup-and-restore.md) also
carries each active branch's published record with its shapes, pinned model identity and branch
incarnation.
Quiesced capture forces publication; `WITHOUT PAUSE` captures the latest published generation
without a common quiesced boundary. Restore validates that identity and installs exact float bits on
the scheduled owner and replicas. Both `RESUME` and a later normal `START` preserve the record;
`WITHOUT STATE` on backup or restore starts branches from `INITIALIZE`.

Branch eviction by `TTL` or `MAX BRANCHES` discards the record and publishes an empty final
generation, so a returning key starts from `INITIALIZE`. Dropping the inferencer removes its stored
state. The state identity includes the resource, pinned version and file, the state declaration
with its `INITIALIZE` and `SAVE` clauses, the model inputs that read state, and every schema the
inferencer depends on, the state schema included; changing that identity starts fresh state.
`UNPARAMETRIZED` owns one record; `PARAMETRIZED BY` owns one per branch key.

The state schema is a dependency of the inferencer. `DROP SCHEMA` is refused while the inferencer
names it, and an `ALTER SCHEMA` that leaves the declaration invalid, such as one that adds a field
`INITIALIZE` does not set, is refused with the inferencer's reason. Change the schema and the
inferencer together in one transaction, as [Altering Schemas](schemas-and-codecs.md#altering-schemas)
describes; any change to the state schema starts every branch from the new `INITIALIZE`.

`REBIND RESOURCE` to a different version starts every stateful branch from its `INITIALIZE`, even
when the new version contains identical ONNX bytes. Applying the running domain's schedule removes
snapshots under the replaced fingerprint, so a restart uses only the current binding's state.
Uploading a newer version alone, rebinding to the version already pinned, or rejecting an
incompatible model leaves the existing record intact. Dropping and recreating the inferencer with
another state declaration starts from that declaration's `INITIALIZE`. The operation retains its
`ENTITY_PAUSE` classification; see [Rebinding](resource-versions.md#rebinding).

`SHOW CREATE INFERENCER` renders `STATE SCHEMA` with its `INITIALIZE` values and `SAVE` outputs,
and the `state.<field>` bindings among `INPUTS`.

The declared state must fit one configured runtime snapshot section, including its shape and
framing metadata. Nervix checks the derived bound at `CREATE` before storing the inferencer and
again while preparing `INITIALIZE` before publishing the processor plan. A message's working set
includes the carried state, so the state counts against the relay operation limit
[Execution](#execution) applies to every message. The state is retained once per active branch;
use the parametrizer's `MAX BRANCHES` to bound the number of live branches.

[Inferencer State And Recovery](inferencer-state.md) describes how the carried state is owned,
published, persisted, replicated, moved, archived and recovered.

### Inspect inference configuration and state

`DESCRIBE INFERENCER <name>;` reports the pinned resource version and file, working memory,
execution mode, the complete declaration with its `INPUTS`, `STATE SCHEMA` and `OUTPUT SCHEMA`
clauses, branch policy and output routes. A stateful inferencer also names its state schema and
summarizes each field: its type, its `INITIALIZE` value, the model input that reads it and the
model output `SAVE` takes its next value from:

```text
state bytes per branch: 8
state schema: running_state
state field total: ARRAY<F32, 2>, initialized to ZEROS, read by 'state_in', saved from 'state_out'
```

The static state bytes per branch count the declared native `F32` elements of every field;
snapshot framing and ONNX session memory are outside that count. A stateless inferencer reports
zero.

For a running inferencer, the summary reports each execution unit's owner and replicas, the branches
in its published state and their bytes, the loaded model sessions its branches run, each once, and
the native memory those hold, the working memory of their runs in progress, and publication,
persistence and replica progress:

```text
owner: node-1
replicas: node-2
branches: 2
state bytes: 16
private state bytes: 16
sessions: 1
session bytes: 4325376
run bytes: 0
published revision: 7
persisted revision: 7
replica node-2 replicated revision: 7
```

`branches` counts the branches that publish carried state, so it is zero for a stateless inferencer
whatever `sessions` reports. [What A Model Session
Holds](capacity-planning.md#what-a-model-session-holds) says what `session bytes` and `run bytes`
cover and how they are measured.

These are observations of immutable publications, not a synchronized state cut. Revisions
are branch-local: a unit's revision at each stage is the highest branch revision observed at that
stage, not a checkpoint covering every branch. Missing observations are shown as unavailable;
revision zero remains a valid observed baseline. A unit without an execution node writes
`owner: -`, and a unit without replicas writes `replicas: -`, as every `DESCRIBE` placement line
does. A partitioned inferencer prefixes each line with its partition, as in
`partition 1 branches: 1`, as [`DESCRIBE REORDERER`](#inspect-held-rows) does.
A unit whose owner cannot answer, such as a unit whose owner node stopped, reports the typed refusal
in place of each count and of each replica's progress, as in
`branches: unavailable (owner_unavailable)`, once failure detection judges that owner gone, and
every unit whose owner answers still reports its own. The summary reads no tensor values or
branch-key values. Any node can serve the command by asking the scheduled unit owners for their
typed facts.

The [inferencer state metrics](metrics-and-observability.md#inferencer-state) measure active state
bytes, loaded sessions and their memory, snapshot failures and branch initialization on each
execution owner.

### Inspect Carried Inference State

```plexus
SHOW INFERENCER running STATE state
  WHERE branch.tenant = 'alpha' LIMIT 100 FORMAT JSON;
```

`SHOW INFERENCER <name> STATE <table>` reads the immutable generation of the carried record
published by each selected branch and returns one flat table, `header` or `state`. It uses the
[shared state-table envelope](state-inspection.md#the-envelope), owner routing, ordered `WHERE`
and paging clauses, declared read bounds and typed refusals. An inferencer without
`STATE SCHEMA` returns `not_materialized`. A stateful inferencer with no live branches returns
zero rows and no continuation.

Each branch has a `header` row with its fingerprint, incarnation, publication revision, persisted
revision, state bytes, confirmed and assigned replica counts, and persistence stage. Stages are
`PUBLISHED`, `PERSISTED` and, when at least one replica is assigned and all confirm the captured revision,
`REPLICA_CONFIRMED`. Progress describes that captured generation; it does not hold up a read.

The `state` table has one row per branch and one column per field of the state schema, named and
typed as the schema declares it: a field `total ARRAY<F32, 2>` reads as `ARRAY<F32, 2>`, and an
`F32` field as `F32`. Float bits are preserved. A `WHERE` condition reads a field as
`state.<field>`, so `WHERE max(state.total) > 10.0` keeps the branches whose total holds an element
above 10. A field declared `SENSITIVE` is a redacted cell, and when any input or branch-key field is
sensitive every field's cell is redacted; lifecycle metadata remains visible. A condition can still
read a redacted field. There is no implicit leakage exception.

`LIMIT` counts the table's rows, one for each branch, and a continuation names the last branch the
read looked at. The next reply goes on behind that branch, whatever the inferencer has carried
since. A record that does not fit the current page is read next, as [Bounds And
Memory](state-inspection.md#bounds-and-memory) describes for every table. While a node restores the
branches it kept, a read of them is refused as `not_ready`. During repartitioning, the installed
claimant or its holder supplies each key exactly once. `SHOW INFERENCER <name> STATE` leaves inference, publication cadence,
branch activity, checkpoints and acknowledgements unchanged.

#### End-to-End Example: Multi-Field State, Inspection, Handoff, And Backup

This example carries two named fields — one initialized with `ZEROS` and one with a braced constant
record marked `SENSITIVE` — and traces the same declaration from model ports through inspection and
recovery:

```plexus
CREATE SCHEMA detector_state (
  running_sum ARRAY<F32, 2>,
  bias ARRAY<F32, 2> SENSITIVE
);

CREATE INFERENCER drift_detector
  FROM features
  USING RESOURCE scoring VERSION 1
  FILE 'models/drift.onnx'
  WORKING MEMORY RELEASED
  INPUTS {
    'features' DENSE TENSOR<F32>[2] = input.features,
    'sum_in' DENSE TENSOR<F32>[2] = state.running_sum,
    'bias_in' DENSE TENSOR<F32>[2] = state.bias
  }
  STATE SCHEMA detector_state
    INITIALIZE {
      running_sum = ZEROS,
      bias = [CAST::<F32>(1), CAST::<F32>(10)]
    }
    SAVE {
      running_sum = 'sum_out' DENSE TENSOR<F32>[2],
      bias = 'bias_out' DENSE TENSOR<F32>[2]
    }
  OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
  PARAMETRIZED BY by_tenant
  TO scores
    SET score = score
    FLUSH IMMEDIATE;
```

- **Port bindings and accepted-call atomicity.** `INPUTS` passes `state.running_sum` and
  `state.bias` whole to `'sum_in'` and `'bias_in'`; `SAVE` binds `'sum_out'` and `'bias_out'`
  directly (neither saved port appears in `OUTPUT SCHEMA`). Each fresh `by_tenant` branch starts
  from `running_sum = [0.0, 0.0]` and `bias = [1.0, 10.0]`. A message advances both fields together
  only if the model call succeeds and its batch outputs join cleanly; a refused or filtered row
  leaves both fields unchanged.
- **Typed inspection and redaction.** `DESCRIBE INFERENCER drift_detector;` reports the schema
  `detector_state`, each field's `INITIALIZE` value and reading/saving ports, and per-unit
  publication, persistence and replica revisions. `SHOW INFERENCER drift_detector STATE header;`
  shows per-branch revision and replication stage (`PUBLISHED`, `PERSISTED`, `REPLICA_CONFIRMED`).
  `SHOW INFERENCER drift_detector STATE state WHERE branch.tenant = 'acme' FORMAT JSON;` returns
  typed `state.running_sum` values and redacts `state.bias` (because `bias` is `SENSITIVE`).
- **Snapshot, handoff, backup and fresh start.** Periodic snapshots and graceful `STOP` persist
  each branch's published generation under its schema and model fingerprint; a planned `RELOCATE`
  or drain carries the frozen publication so every admitted input survives; `BACKUP` archives exact
  `F32` bits and `RESTORE ... RESUME` (or a later `START`) installs them on owners and replicas. A
  `TTL` eviction, `REBIND RESOURCE` to another version, or `ALTER SCHEMA detector_state` starts
  branches fresh from `INITIALIZE`.

### Delete And Update Carried Inference State

```plexus
DELETE INFERENCER running STATE state WHERE branch.tenant = 'acme';

UPDATE INFERENCER running STATE state
  SET total = [0.0, 0.0]
  WHERE branch.tenant = 'acme';
```

`DELETE INFERENCER <name> STATE state [WHERE <condition>] [CANCEL AFTER <duration>];` removes each
selected branch's carried record and publishes that empty state. The branch's next accepted message
starts from the inferencer's `INITIALIZE` record, exactly as for a fresh branch, while every other
branch keeps its carried record. There is no separate reset statement: deleting a branch's carried
record is the reset.

`UPDATE INFERENCER <name> STATE state SET <field> = <expression>[, ...] [WHERE <condition>]
[CANCEL AFTER <duration>];` replaces the named state fields in place on each selected branch while
keeping any unnamed field intact. Each expression reads `state.<field>`, `branch.<field>` (on a
parametrized inferencer) and constants, may use deterministic scalar and list functions, and must
produce the field's exact declared `F32` or fixed-size `ARRAY<F32, ...>` type and shape with
exact `F32` bits preserved. Unadorned numeric literals take the declared `F32` element type, and
explicit `CAST::<F32>(...)` also works. This `SET` is an operator edit compiled by the VM, distinct
from `SAVE` in `CREATE INFERENCER`.

Both statements run between two model calls of each branch on the [shared state-change
path](state-inspection.md#changing-state), publish the changed record as the branch's next
generation for snapshots, replicas, restarts and planned moves, and leave the normal model-call
handoff untouched when no statement runs. `header` stays read-only, and an inferencer without
`STATE SCHEMA` has no `state` table and is refused before anything happens. Sensitivity follows
route rules: a `WHERE` condition may test sensitive fields, returned values stay redacted as `SHOW`
redacts them, and writing a sensitive value into a non-sensitive field requires `leak_sensitive(...)`.

## WASM processor

WASM routes are also set-only and execute only when the guest returns actual output data:

```plexus
CREATE WASM PROCESSOR normalize_events
  FROM events
  USING RESOURCE normalizer VERSION 1
  FILE "processor.wasm"
  MAX FUEL 1000000000
  MAX MEMORY 64MiB
  MAX TABLE ELEMENTS 4096
  PARAMETRIZED BY by_tenant
  TO normalized_events
    SET tenant = tenant,
        normalized = normalized
    WHERE output.normalized != ""
  ON REJECTED STATE PRESERVE;
```

`USING RESOURCE` requires `VERSION <n>` or `VERSION LATEST`, and the processor compiles the module
from the one version it stores. `SHOW CREATE WASM PROCESSOR` renders that version and
`DESCRIBE WASM PROCESSOR` reports it.

Generated guest state is immutable across routes. WASM processors do not declare `FLUSH`; guest
output and guest-requested timeouts own emission cadence. `MAX FUEL`, `MAX MEMORY` and
`MAX TABLE ELEMENTS` are all required, in that order immediately after `FILE`. Fuel bounds one
logical guest operation, memory bounds the branch's Wasmtime linear memory, and table
elements bound the slots of the branch's table. See
[WASM Processor Guests](wasm-processor-guests.md#execution-limits) for exact accounting and
failure behavior.

A guest failure (a trap, a guest error state, exhausted fuel, memory or table elements, output
the host refuses, or a guest instance that cannot be created) goes to the processor's own
[error arms](#errors-before-the-routes), written before its first `TO`, once for each input the
guest held. See [WASM Processor Guests](wasm-processor-guests.md#guest-failures) for the classes
and what the arms decide.

Guest initialization, input processing, requested-timeout callbacks, quiesce flushes, and state
saves and restores each receive the snapshot selected for that operation. The guest cannot ask
the engine for wall time or execute without an explicit snapshot.

`ON REJECTED STATE` decides what happens when a recreated guest refuses the snapshot Nervix hands
it. It is optional and defaults to `PRESERVE`, which keeps the refused snapshot and reports the
refusal; `RESET` opts the processor in to replacing that branch's state lifetime once. Only the
guest's own verdict on the saved bytes reaches this policy, so no module, limit, storage or
replication failure can erase computation state through it. See
[Recovering A Rejected Snapshot](wasm-processor-guests.md#recovering-a-rejected-snapshot).

An `ATTACHED` WASM processor, the default, acknowledges an input once the guest's state that
reflects it is saved in the node's memory; relay fan-out acknowledges the input of a `DETACHED` one
upstream. The replicas and the disk receive the newest state afterwards, as a window's or a
deduplicator's, so no input waits for a copy and none is refused because one cannot be made. After a
crash or an owner loss a branch continues from its newest copy, and inputs acknowledged since are
not sent again; see [Recovery, Replay And
Duplicates](wasm-processor-guests.md#recovery-replay-and-duplicates). A branch that is [lost with
its list](#branches-lost-with-their-list) starts over with a fresh guest. A guest that cannot save
negatively acknowledges what its callback decided, and the branch's next guest starts from the save
before it. `DESCRIBE WASM PROCESSOR` summarizes the committed binding and, per execution unit, the
default state generation, the latest coordinated reset with its readiness, the recorded
rejected-state recoveries by outcome, the counts of the branches whose copies trail their newest
save or whose latest save failed, and the published, persisted and replicated revisions.

### Read guest-state facts from Plexus

`SHOW WASM PROCESSOR <processor> STATE` reads the facts behind that summary through the typed
[state inspection envelope](state-inspection.md), branch by branch, with the clauses every
`SHOW ... STATE` statement shares:

```plexus
SHOW WASM PROCESSOR normalize_events STATE header;
SHOW WASM PROCESSOR normalize_events STATE profiles WHERE branch.tenant = 'acme' FORMAT JSON;
SHOW WASM PROCESSOR normalize_events STATE profiles WHERE state.risk_tier = 'high' LIMIT 100;
SHOW WASM PROCESSOR normalize_events STATE profiles LIMIT 100 AFTER '<continuation>' FORMAT JSON;
```

Every WASM processor exposes the built-in read-only `header` table with one row per branch that
runs in a unit or has a recorded recovery (`state.branch_fingerprint`, `state.generation`,
`state.published_revision`, `state.persisted_revision`, `state.confirmed_replicas`,
`state.replica_count`, `state.latest_save_failed`, `state.state_bytes`,
`state.recovery_generation`, `state.recovery_rejection`, `state.recovery_outcome`), plus any state
tables the bound module declares through its
[`nervix_state_tables`](wasm-processor-guests.md#state-tables) export. A module that declares no
state table offers only `header`, and naming any other table is refused with the processor's
available tables.

When reading a guest-declared table, each branch's owner restores the branch's newest save in memory
onto a scratch instance, calls [`nervix_scan_state_table`](wasm-processor-guests.md#state-tables)
in bounded Arrow IPC batches, validates each batch against the declared schema, evaluates `WHERE` in
the VM, applies `LIMIT` and paging via `AFTER`, and discards the scratch instance. Values are
returned except for columns the guest declares as `sensitive`, which are redacted (while `WHERE` may
still test them). If one branch's scan traps, exhausts a limit, or returns an invalid batch, Nervix
skips only that branch, continues scanning other branches, and reports the failed branch by
fingerprint and typed reason in `branch_failures` on the same `StateTablePage` reply without
affecting the live guest.

See [Saves And Acknowledgements](wasm-processor-guests.md#saves-and-acknowledgements) and
[WASM State And Recovery](wasm-state.md#observability).

### Reset guest state from Plexus

`RESET WASM PROCESSOR <processor> STATE FOR <scope>;` replaces the selected guest-state lifetime of
an existing, running processor in the session's active domain, like every other statement that
acts on a domain. Inside `BEGIN` it acts on the domain the transaction is bound to. Without an
active domain it fails with `no active domain selected`. A processor of the same name in another
domain is a different processor and keeps its state. The scope is mandatory:

```plexus
USE sales;
RESET WASM PROCESSOR normalize_events STATE FOR UNPARAMETRIZED;
RESET WASM PROCESSOR normalize_events STATE FOR ALL BRANCHES;
RESET WASM PROCESSOR normalize_events STATE FOR BRANCH KEY { tenant = 'acme' };
```

Use `FOR UNPARAMETRIZED` only for an unparametrized processor. Use `FOR ALL BRANCHES` or exact
`FOR BRANCH KEY` fields only for a parametrized processor. Key fields must match the parametrizer's branch
schema exactly. A selected branch must already be active; the command does not create one.
The selected branch loses its previous guest computation state and starts from the guest's initial
state. Sibling branches keep their state and continue processing.

Records that the processor's relays had accepted before the command wait for it. They run after it,
once and in order, on the fresh state. `FOR ALL BRANCHES` also covers a branch that is just moving to
another partition because the partition count changed. `FOR BRANCH KEY` is refused while its branch
moves; repeat it once the branch has arrived. [WASM State And
Recovery](wasm-state.md#input-during-a-reset) describes both, and what happens to records when a reset
stops halfway.

The normal client and CLI command path returns success only after the new generation is committed
and every fresh guest has started, with its first state saved in its owner's memory. It waits for no
disk and no replica: for an unparametrized or every-branch reset (and for a single-branch reset once
its partition entry has reached a replica), a failover before the first copy starts the new lifetime
empty too. Repeating
the same command execution reference returns the retained outcome without creating another
generation. A fresh command is a new reset. See [Command Completion](command-completion.md) for
retry validity and expired references.

## Correlator

A correlator pairs a record of its left side with a record of its right side when the keys the two
sides build are equal. Name the key's fields in a schema and say how each side builds them from its
own record. For example, an order and a payment pair when they belong to the same tenant and name
the same order, whatever case each side writes its reference in:

```plexus
CREATE SCHEMA order_key (tenant STRING, order_id STRING);

CREATE CORRELATOR correlate_orders
  LEFT FROM orders WHERE left.active
  COLLECT FOR 10ms
  RIGHT FROM payments WHERE right.approved
  COLLECT FOR 10ms MAX BATCH SIZE 1MiB
  CORRELATE BY SCHEMA order_key
    LEFT INHERIT tenant SET order_id = lower(left.order_id)
    RIGHT INHERIT tenant SET order_id = lower(right.order_ref)
  MATCH EARLIEST
  MAX TIME 5m
  ON CORRELATION TIMEOUT DROP, DROP
  PARAMETRIZED BY by_tenant
  TO paid_orders
    SET order_id = left.order_id,
        amount = right.amount,
        label = concat("paid:", CAST::<STRING>(output.amount))
    FLUSH IMMEDIATE;
```

Correlators use explicit sides and have no default input scope. Relays on each side share one
declared schema; left and right schemas may differ. Correlators reject `FILTER WHERE`, `INHERIT` on
their routes, bare RHS field reads, `input`, and a separate `OUTPUT` block. Correlations occur only
within one branch.

`CORRELATE BY SCHEMA <schema>` names one existing schema of the domain. `LEFT` and `RIGHT` each write
how their side builds a record of that schema: `INHERIT`, ordered `SET` assignments, or both, as a
[deduplicator key](#deduplicator) does. `INHERIT` copies the fields of the same name from that side's
record. A side's `SET` reads its own record through its own scope, `left.field` on the left and
`right.field` on the right, and `output.field` reads a key field the same side set earlier. It never
reads the other side, a bare name or `input`. The two sides may read differently named fields and
call functions over them, so a key can rename, normalize or combine what each side holds. Each side
assigns every required key field with the exact declared type and sensitivity, and an optional field
a side leaves unassigned holds a typed null.

A record's key is computed once, when it arrives, before anything of the waiting state changes. Two
keys are equal when every field is: two nulls are equal, a null and a value are not, and lists are
equal element by element in order at every level, so a permuted, shorter or empty list is another
key. An arriving record looks only at the records waiting on the other side of its branch under an
equal key; records waiting under other keys cost it nothing. A rule that holds between two records,
such as an exact amount, joins the key as a field both sides write. A comparison against a threshold
that differs for each waiting record has no key form. The input `WHERE` clauses still decide which
records enter, and a route's `WHERE` still decides which pairs it delivers.

When records of the other side wait under an equal key, `MATCH EARLIEST` pairs the arriving record
with the one that arrived first and `MATCH LATEST` with the one that arrived last. Several records
may wait under one key, and the others that matched leave the correlation with the chosen one, since
nothing else will pair them. A record that meets no equal key waits under its own.

A record that finds no partner within `MAX TIME` of its arrival leaves the correlation through its
side's `ON CORRELATION TIMEOUT` action, written left side first: `DROP` discards it, and
`SEND TO <relay>` forwards it unchanged, in its own branch, to a relay whose schema is compatible
with that side's schema. A timeout is no error. A timed-out record that `SEND TO` cannot carry to
its relay, which only Nervix breaking its own contract can cause, fails with an `INTERNAL` error
and is not acknowledged; it is never dropped silently.

A record's acknowledgement follows the record. A waiting record holds it. A pair carries the
acknowledgements of both of its records, which resolve once every route has delivered the pair,
dropped it by its `WHERE` or handled its error. A record that matched beside the one `MATCH
EARLIEST` or `MATCH LATEST` chose is acknowledged as it leaves the correlation, and a record that
times out is acknowledged when `DROP` discards it or its `SEND TO` relay accepts it.

When a side's key cannot be computed for the record that arrives, for example because a function an
assignment calls refuses its arguments, that record alone fails, with an `EVALUATION` error of the
operation `correlate`. Its message names the side, `CORRELATE BY LEFT` or `CORRELATE BY RIGHT`,
`error.operation_index` is the failing assignment's zero-based position among the assignments that
side writes, and `error.fields` names the fields the assignment reads. The record emits no pair, does
not wait and changes no waiting record or deadline, whether or not records wait on the other side.
The records around it are correlated as if it were absent, and no waiting record can fail the
records that arrive after it. The failure comes before any route, so it goes to the correlator's own
[error arms](#errors-before-the-routes), which read `left` and `right` with every field optional,
only the arriving record's side set; a failure they do not handle is reported and the record is not
acknowledged.

### Held Records And Recovery

A correlator saves copies of the records it holds, so a pair can still form after the loss of the
server that held one of its records. For example, an order of `acme` and an order of `beta` wait for
their payments when their server is lost. With `RUNTIME_STATE_REPLICA_COUNT` of at least 1, which is
the default, another server has a copy and continues with both orders. Each payment pairs with its
order when it arrives, and an order whose payment never comes gets its `ON CORRELATION TIMEOUT`
action. Without a replica another server that takes over starts without the orders, while a single
server that crashed and runs again continues from the copy on its own disk.

Each branch is saved and copied on its own, [like every other state](shutdown.md#saving-state), and
only when what it holds changed. A copy holds every waiting record of both sides, its place in the
arrival order, the time it arrived, its key and the materialized values it read on arrival. `MATCH
EARLIEST` and `MATCH LATEST` therefore choose the partner they would have chosen, `MAX TIME` still
counts from the original arrival, and a pair's output reads the values the record saw then. A record
whose time ran out while no server ran its branch gets its timeout action as soon as the branch
continues. A domain can start again at an earlier time than the one it stopped at. A record that
arrived later than that counts as arrived at the start, so it never waits longer than `MAX TIME`
from there.

What becomes of the records depends on how their branch stopped running:

| What happens | The records the correlator holds |
| --- | --- |
| The server is lost and a replica takes over | Continue from the newest copy that survives |
| The server is lost and no other server has a copy | Are lost unless their source sends them again. `SHOW CLUSTER STATUS` names the reset, as [When The Former Owner Is Gone](shutdown.md#when-the-former-owner-is-gone) describes |
| The server crashes and runs the correlator again | Continue from the newest copy on its disk |
| `STOP ENFORCE AFTER` ends the domain at once, and `START` follows | Continue from the last copy taken before the stop, although the stop reported them as cut |
| `STOP`, an orderly restart, `RELOCATE`, `DRAIN NODE`, or an `ALTER` that replaces the correlator | Are cut. Their source learns that they were not processed and sends them again; a `MODE NO ACK` source loses them. The copy is emptied too, so no record comes back beside the one its source sends again |
| `ALTER PARAMETRIZER ... SET PARTITIONS`, or a backup that pauses the domain | Hold the operation up until each has paired or timed out. An operation that reaches its own limit first fails, and the records keep waiting |
| The branch expires or is evicted | End with the branch, and the copy with them |

[Graceful Lifecycle 06](https://app.clickup.com/t/86bd1jt22) will let a planned operation and a
backup carry the held records instead of cutting them or waiting for them.

A branch continues only while it still exists. Its parametrizer's partition keeps the list of
branches, and that list reaches a replica apart from the copies of their records. A branch that
continues from a copy therefore delivers nothing, neither a pair nor a timed-out record, until its
server has found it in that list. A branch the list does not name [has ended](#deduplicator), and
the records in its copy are dropped. For example, `beta` was evicted just before its server was
lost, and a replica still holds a copy with an order of `beta`. That order gets no timeout action,
and the next record of `beta` starts a new branch that holds nothing.

A restore that continues any branch with waiting records reports it once at `info`: `correlator
branches continued with the waiting records of their last copies; a record a branch took in after
its copy is lost unless its source sends it again`, with the `domain`, the `correlator` and the
number of `branches`. No branch key appears. Branches that ended because the list came back older
than they are count there too, and the correlator then [reports them as
lost](#branches-lost-with-their-list).

A copy describes the moment it was taken, and a lost server cannot say what it did afterwards:

- A record that arrived after the copy is lost, unless its source sends it again.
- A record that the copy holds and that its source also sends again waits twice, so it can match
  twice.
- A pair that formed after the copy can form again, when its other record is sent again. Otherwise
  the record the copy still holds waits on and gets its timeout action, although it was paired.
- A timeout action that ran after the copy runs again.

A copy is written in sections of at most 8 MiB, and the row, the key and the observed materialized
values of one record must each fit a section. While a branch holds a record that does not fit, the
branch keeps working, its older copy stays as it is, and the server warns that it could not save the
branch.

The [correlator state qualification
ledger](https://github.com/nervix-io/nervix/blob/main/tests/correlator-state-qualification-ledger.md)
names the executable evidence for each of these guarantees.

### Inspect Pending Records

```plexus
SHOW CORRELATOR correlate_orders STATE left LIMIT 100 FORMAT JSON;
```

`SHOW CORRELATOR <name> STATE <left | right>` reads the records the correlator holds waiting for a
match: `left` carries the left side's fields and `right` carries the right side's fields, each
followed by `received_at`, when the record arrived, and `timeout_at`, `MAX TIME` later, when its
`ON CORRELATION TIMEOUT` action applies unless a match arrives first. The key the record waits under
follows as the table's `correlation_key.<field>` columns, one for each field of the key schema in
declaration order with its exact type and sensitivity, under the key schema's declared names: a
record field and a key field that share a name stay apart in their scopes, as `state.order_id` and
`correlation_key.order_id`, and a `WHERE` condition reads the key the same way.

```plexus
SHOW CORRELATOR correlate_orders STATE right
  WHERE correlation_key.order_id = 'abc' FORMAT JSON;
```

Each branch lists its pending records on the requested side in arrival order. The clauses, envelope,
redaction, continuation and refusals are those of
[`SHOW REORDERER ... STATE`](#inspect-held-rows).

`DESCRIBE CORRELATOR` reports the same `branches:`, `rows:` and `state bytes:` lines as
`DESCRIBE REORDERER`, counting the records of both sides. A pending record keeps the batch it
arrived in alive, so the bytes are the logical Arrow bytes of the batches the held records belong
to, each batch counted once however many of its records are pending. It reports
`persistent state: true` and `replicated state: true`, because [each branch saves a copy of the
records it holds](#held-records-and-recovery). Both statements read the running branch tasks and
never a copy, so a stopped correlator reports every count as unavailable, as a stopped reorderer
does.

#### End-to-End Example: Nullable, Sensitive, And Nested Keys With Scoped Inspection

This example matches orders and payments on a named schema that includes an `OPTIONAL` tag, a
`SENSITIVE` account reference, and a nested list `route_hops`:

```plexus
CREATE SCHEMA match_key (
  tenant STRING,
  order_id STRING,
  coupon STRING OPTIONAL,
  account_ref STRING SENSITIVE,
  route_hops VEC<ARRAY<U32, 2>> OPTIONAL
);

CREATE CORRELATOR match_orders
  LEFT FROM orders
  RIGHT FROM payments
  ATTACHED
  CORRELATE BY SCHEMA match_key
    LEFT INHERIT tenant, coupon, account_ref, route_hops
      SET order_id = lower(left.order_id)
    RIGHT INHERIT tenant, coupon, account_ref, route_hops
      SET order_id = lower(right.order_ref)
  MATCH EARLIEST
  MAX TIME 5m
  ON CORRELATION TIMEOUT DROP, DROP
  PARAMETRIZED BY by_region
  TO paid_orders
    SET tenant = left.tenant,
        order_id = left.order_id,
        amount = right.amount
    FLUSH IMMEDIATE;
```

- **Independent construction, null equality and nested lists.** Each side builds `match_key` from
  its own record only (`left.` on the left, `right.` on the right). Inside one `by_region` branch,
  two records whose optional `coupon` is absent (`NULL`) and whose other fields match pair as equal;
  a record with a missing `coupon` does not pair with one carrying `'SAVE10'`. Nested `route_hops`
  must match recursively in length and element order, and a missing `route_hops` (`NULL`) differs
  from an empty list (`[]`).
- **Inspection, collision disambiguation and sensitivity.** Running
  `SHOW CORRELATOR match_orders STATE left WHERE branch.region = 'eu' AND correlation_key.order_id = 'abc' FORMAT JSON;`
  returns the waiting left record's fields under `state.` (`state.order_id` keeps the original
  `'AbC'`) beside the evaluated key under `correlation_key.` (`correlation_key.order_id` holds
  `'abc'`). `correlation_key.account_ref` is redacted in returned cells while still readable in
  `WHERE`.
- **Branch scope and recovery.** Correlation occurs strictly inside each `by_region` branch. Each
  branch saves copies of its waiting records on its owner's disk and on its replicas (`persistent
  state: true`, `replicated state: true`), so after an owner loss or a crash the next owner goes on
  from the newest copy: records in it still pair with partners that arrive later, or time out. A
  stopped domain and a planned move cut the records that still wait and report them. Matched pairs
  already emitted keep their normal downstream delivery guarantees.

## Reingestor

A reingestor transforms records and can change how they are grouped. Each route uses
`UNPARAMETRIZED` or constructs a key with `PARAMETRIZED BY <parametrizer> SET ...`. The named
parametrization must match the destination relay and be distinct from every input relay's
parametrization.

```plexus
CREATE REINGESTOR repartition_events
  FROM events
  USING MATERIALIZED STATE profiles REQUIRED WAIT
  TO by_user_events
    INHERIT ALL
    PARAMETRIZED BY by_user
    SET tenant = message.tenant,
        user_id = message.user_id
    FLUSH IMMEDIATE;
```

Creation and alteration reject a matching name and identify the parametrization and both relays.
The destination's `SET` expressions run for each row the route accepts, including when the input
and destination share a key schema or their keys have equal values.

If a row's key expression fails, the route's [error arms](#message-errors) receive an `EVALUATION`
error with operation `parametrization`. An error relay uses the input relay's parametrizer. The arm
can read the original row and the finalized route output. Other rows continue, and each row's
acknowledgement follows the outcome of its own deliveries.

A message passes its input's `FROM ... WHERE` and then the reingestor's `FILTER WHERE` before any
route constructs it. State lookup uses the incoming branch. The reingestor resolves the outgoing
branch before buffering the route, so each concrete outgoing branch has an independent flush
interval and size boundary. The reingestor owns the flush cadence for the completed Arrow batch it
hands to downstream branch execution.

### Altering Reingestors

`ALTER REINGESTOR` applies the shared input, collection, filter, attachment, materialized-state,
and route operations in written order:

```plexus
ALTER REINGESTOR repartition_events
  ADD FROM priority_events WHERE input.active,
  SET COLLECT FOR 25ms MAX BATCH SIZE 1MiB,
  SET FILTER WHERE input.amount > 0,
  SET DETACHED,
  REPLACE ROUTE TO by_user_events
    INHERIT ALL
    PARAMETRIZED BY by_user
    SET tenant = message.tenant,
        user_id = message.user_id
    FLUSH IMMEDIATE;
```

The input, collection, filter, attachment, materialized-state, and error arm forms are the same as
for junctions; the reingestor's own arms, written before its first `TO`, receive the failures of
its inputs' `FROM ... WHERE` and its `FILTER WHERE`. Parametrization is set on each route. Added
and replaced routes declare `PARAMETRIZED BY <parametrizer> SET ...` or `UNPARAMETRIZED` for their
destination.

Every reingestor change, one of its [memory request](#memory-request) alone excepted, uses entity
pause because inputs, route construction, attachment, and dependency changes affect its relay
consumers or branch-entrypoint wiring. Nervix gates both old
and desired input relays, force-flushes collected input, drains node work, stops only the affected
reingestor tasks, rebuilds their branch entrypoints, and reconnects their relay consumers. Other
domain nodes continue to run. A node that applies the change without that drain, as when it
retries a change that failed there, still loses nothing the stopping reingestor holds: it drains the
input it already received and flushes its output, and its routes deliver every branch's rows before
the replacement starts, with no time limit of their own. A row still waiting for its state under
`REQUIRED WAIT` when the reingestor stops is the exception: its acknowledgement fails with the
stop as its reason, as it does when its domain stops.

## Generator

Generators run from a materialized relay on a domain-clock cadence. Their routes are set-only:

```plexus
CREATE GENERATOR synth_notifications
  USING MATERIALIZED STATE notifications
  EACH 100ms
  UNPARAMETRIZED
  TO generated_notifications
    SET user_id = relay_state.notifications.user_id,
        amount = relay_state.notifications.amount
    FLUSH IMMEDIATE;
```

The first occurrence is immediate. Later occurrences remain anchored to the declared `EACH`
schedule. If reading or generating spans multiple periods, Nervix generates once for the newest
due occurrence and continues at the first future boundary. Route expressions use a fresh domain
execution snapshot taken after the materialized-state read.

### Altering Generators

`ALTER GENERATOR` supports `SET MATERIALIZED STATE <relay>`, `SET EACH <duration>`,
`SET PARAMETRIZED BY <parametrizer>`, `SET UNPARAMETRIZED`, `SET|DROP MEMORY REQUEST`, the ordered
`ADD ROUTE`, `DROP ROUTE`, and `REPLACE ROUTE` operations, and the [error arm](#altering-error-arms)
changes of `ALTER ROUTE TO`:

```plexus
ALTER GENERATOR synth_notifications
  SET EACH 250ms,
  REPLACE ROUTE TO generated_notifications
    SET user_id = relay_state.notifications.user_id,
        amount = relay_state.notifications.amount
    FLUSH IMMEDIATE;
```

Generator route bodies remain set-only and must contain at least one `SET` assignment. Drop and
replace require a unique target when duplicate target relays exist, and the generator must retain
at least one route.

Every generator change, one of its [memory request](#memory-request) alone excepted, uses entity
pause. Nervix gates its old and desired materialized source relays, lets the old timed task force-flush pending route output, waits until that task reports
quiescent, then replaces only that generator task from the published schedule. The gate has a
deadline expiry backstop, so a failed control-plane operation cannot leave generation wedged. A node
that applies the change without that drain, as when it retries a change that failed there, still
loses nothing the old task holds: the task finishes the occurrence in hand and flushes its routes
before the replacement starts.

## Message errors

[Errors And Diagnostics](./errors-and-diagnostics.md) owns the typed failure and structured
message-error model; this section defines the route behavior and available expressions.

When an operation fails for one row inside a route, the row's error is offered to the **error
arms** its route writes after its construction and flush. A failure before any route goes to the
node's own arms instead; see [Errors before the routes](#errors-before-the-routes).

```plexus,ignore
TO order_totals
  SET total = input.price * input.quantity
  FLUSH IMMEDIATE
  ON EVALUATION ERROR
    SEND TO bad_orders SET reason = error.message, order_id = input.order_id
  ON REFUSED ERROR WHERE error.external_code = '23505' DROP
  ON REJECTED ERROR LOG RETHROW
```

An arm is `ON <class> ERROR [WHERE <condition>] <action> … [RETHROW]`:

- `<class>` is one of the [error classes](./errors-and-diagnostics.md#the-message-error-record),
  such as `EVALUATION` or `DESTINATION LIMIT`, a group of them, `REJECTED` or `FAILED`, or `ANY`. A
  class covers the classes that refine it, so `LIMIT` covers `DESTINATION LIMIT`. Every arm writes
  its class.
- `WHERE` takes a condition over what the arm reads. It holds when it is true; a condition that is
  false or null does not hold.
- The actions run in the order the arm writes them. `SEND TO <relay> SET …` constructs a record and
  sends it to an error relay, and an arm may send several. `LOG` reports the error as a runtime
  event and a warning, `<kind> '<name>' message error in domain '<domain>': <message>`. `DROP`
  does nothing more.
- `RETHROW` ends the arm and leaves the row failed. It may stand alone. An arm with neither an
  action nor `RETHROW` is refused.

Arms are tried from top to bottom. The first whose class covers the error's class and whose `WHERE`
holds handles the error, and no other arm of the route runs. An arm that can never run, because an
arm above it has no `WHERE` and covers every class it covers, is refused when the statement is
applied: `ON LIMIT ERROR …` below `ON REJECTED ERROR …`, for example.

How the error ends decides what the row's source is told:

| The error | The row |
| --- | --- |
| An arm handles it and ends normally | Acknowledged, once every record the arm sends is accepted by its relay |
| An arm handles it and ends with `RETHROW` | Not acknowledged, with the error's message as the reason |
| No arm handles it, or the route writes none | Reported as `LOG` reports it, and not acknowledged, with the error's message as the reason |
| The arm itself fails: its `WHERE` cannot be evaluated, or a record it sends cannot be constructed or is refused | The failure is reported as a runtime event and the row is not acknowledged, with that failure as the reason. What the arm sent before it failed stays sent, and no other arm is tried |
| The node is dropped while the arm waits: its `WHERE` or a record's `SET` for a worker, a data-path permit or memory, or a record for room in its error relay | Released as done, as a drop releases everything a reingestor or an emitter holds, or, in a processor's branch, refused with the work the drop throws away, as the drop statements of the [Plexus Overview](./plexus-overview.md) say. The arm ends there: what it sent before stays sent, it sends nothing more, and nothing is reported |

No arm is added that a route does not write, so dropping a row is always a written choice. `RETHROW`
reports nothing by itself: a route that expects failures at a high rate returns them to its source
without an event and a warning for each row, and an arm that should report them as well writes
`LOG RETHROW`. [`nervix_message_errors_total`](./metrics-and-observability.md) counts every error by
class, whatever handles it.

A failure that names a batch and no row of it, such as a route's buffered output that cannot be
assembled, is offered to no arm: it is always reported, as `<kind> '<name>' batch failure in domain
'<domain>': <cause>`, and every row the failed work held is not acknowledged.

`SEND TO` constructs its record with ordered `SET` assignments:

```plexus,ignore
ON ANY ERROR SEND TO processing_errors
SET error_reference = error.reference,
    error_class = error.class,
    failed_node = error.node,
    failed_node_kind = error.node_kind,
    outside_code = error.external_code,
    operation = error.operation,
    source_id = input.id,
    attempted_total = partial_output.total
```

The record starts empty, and its `SET` sets every required field of the error relay's schema. A
statement that leaves one unset is refused before it is stored, because no record could ever be
built from that arm: the error names the node, the route, the arm's number, the error relay and
every field left unset. An optional field that no assignment sets is null. What a `SET` has to set
follows from the relay and its schema, so a change of either is refused too while it would leave an
arm incomplete. To add a required field to an error relay's schema, alter the schema and the arms
in one transaction.

`error` is structured: `error.class` is one of the eleven [error
classes](./errors-and-diagnostics.md#the-message-error-record), `error.node` and `error.node_kind`
name the node that failed, and `error.external_code`, when an outside system refused the row with a
code of its own such as a PostgreSQL SQLSTATE, holds that code and is null otherwise.
`error.payload`, an optional `SENSITIVE` `BYTES` value, holds the bytes a transport payload's codec
refused (the value that failed, for a payload read value by value), those of a payload its `RATE
LIMIT` refused, or the body of an HTTP poll's answer its `ON RESPONSE` arms refuse or cannot read,
which only an ingestor's own arms receive, and is null otherwise;
see [Errors Before The Routes](ingestors.md#errors-before-the-routes).
`error.retry_after` is an optional `DURATION`. In a `THROTTLED` rate-limit error it gives the
time the allowance would take to refill enough for the refused payload. Its
`error.operation_index` names the limiting clause from 1. Both fields can be read in an arm's
`WHERE` and `SET`.
`partial_output` is an all-optional view of the failed route output. An arm may also read the
original `input` (or correlator `left` and `right`; a generator and a window's routes offer none)
and the exact `relay_state` snapshot. Its `WHERE` and the `SET` of each `SEND TO` read the same
scopes, and both name the scope of every field. Error records preserve the branch in which the
failed operation executed and never construct a new key. The condition and the assignments run
through the same typed expression VM as ordinary `WHERE` and `SET`, so deterministic scalar
functions, casts, unary expressions and binary expressions are supported, and an assignment may read
the error-record assignments before it. A field of the record is null until its own assignment has
run, so a required field cannot take the value of one that is set after it. Window aggregates and
side-effect functions are not available in an error arm.

The error relay must declare the same exact parametrizer as the source route, or be unparametrized
when the source is unparametrized. A rejected binding identifies the node, source route, error relay,
and both parametrizers.

### Errors before the routes

Every node with routes except a generator (an ingestor, a reingestor, a junction, a deduplicator, a
reorderer, a window processor, a correlator, an inferencer and a WASM processor) may write its own
ordered list of arms, with the same arm grammar, once among its node-wide clauses before its first
`TO`: a processor writes it after its parametrization and materialized-state clauses. An arm
written after a route's clauses belongs to that route. An emitter has no routes, and its one list
is its only error handling; a generator has no list of its own.

The node's own arms receive only the failures that happen before a row reaches a route, each once:

| Node | Failures its own arms receive |
| --- | --- |
| Every processor and reingestor | Its inputs' `FROM ... WHERE` and its `FILTER WHERE` |
| Deduplicator | Its `DEDUPLICATE ON` key, operation `deduplicate` |
| Reorderer | Its `BY` key, operation `reorder` |
| Correlator | Its `CORRELATE BY` key of either side, operation `correlate` |
| Window processor | A row it refuses before it changes the window, operation `window`: `LIMIT` for one over `MAX STATE SIZE`, `EVALUATION` for a failed aggregate argument |
| Inferencer | Input preparation and model failures, operation `inferencer`. See [Execution](#execution) for the error classes. |
| WASM processor | A guest failure, operation `wasm`: `INTERNAL` for a trap, a guest error state, guest output the host refuses or a guest instance that cannot be created, and `LIMIT` for exhausted fuel, memory or table elements |
| Ingestor | A payload its codec or `RATE LIMIT` refuses, a message it cannot admit and its `FILTER WHERE`; see [Errors Before The Routes](ingestors.md#errors-before-the-routes) |

A route's arms receive only the failures inside that route. The two lists are not a hierarchy:
an error that a route's arms rethrow, or that none of them handles, is reported and its row is not
acknowledged, and it never reaches the node's own arms. An error the node's own arms rethrow, or
that none of them handles, is reported the same way and its row is not acknowledged. `RETHROW`
reports nothing by itself here too.

The node's own arms read the failed row as `input` and the `error` scope, and no `partial_output`,
since no route built one. A window processor's own arms read the
refused input row. A correlator's own arms read `left` and `right` with every field optional: only
the side the failed record arrived on is set. A WASM processor's own arms receive a guest failure
once for each input the guest held, or for each message of the batch when the guest instance could
not be created, with that input as `input`. What the node's own arms send goes to a relay with the
node's exact parametrizer (for a reingestor, its input's), at once, since the list belongs to no
route and to no route's `FLUSH`.

A change treats a relay the node's own arms send to like one its routes write into. An alteration
that replaces the node first lets it deliver what it holds into that relay, failed rows included,
also when another node writes into the relay. So the alteration finishes and each failed row arrives
once.

```plexus
CREATE JUNCTION total_orders
  FROM orders WHERE input.quantity / input.packs > 0
  PARAMETRIZED BY by_tenant
  ON EVALUATION ERROR WHERE error.operation = 'source_where'
    SEND TO bad_orders SET reason = error.message, order_id = input.order_id
  TO order_totals
    SET total = input.price * input.quantity
    FLUSH IMMEDIATE
    ON EVALUATION ERROR
      SEND TO bad_orders SET reason = error.message, order_id = input.order_id;
```

Here a row whose `FROM ... WHERE` divides by zero is sent to `bad_orders` by the junction's own arm,
and a row whose `total` overflows by the route's arm. A row the route's arm could not handle would
be reported and not acknowledged; the junction's own arm is never offered it.

`DESCRIBE` lists a node's own arms as `error arm <n>: <arm>` lines, or `error arms: none`, before
its outputs, and each route's arms as `output <i> error arm <n>: <arm>`.

### Altering Error Arms

Arms are numbered from 1 in written order, separately for the node's own list and for each route,
and `DESCRIBE` shows every arm with its number; a generator, which has no `DESCRIBE`, lists its
arms in that order in `SHOW CREATE GENERATOR`. A node's `ALTER` changes the node's own list with
the changes below written directly, and a route's list with the same changes inside
`ALTER ROUTE TO <relay>`. An emitter's `ALTER` changes the emitter's one list directly:

| Change | Result |
| --- | --- |
| `ADD <arm>` | The arm is appended |
| `ADD <arm> AT <n>` | The arm is inserted at position `n`, and the arms from `n` on move down |
| `DROP ON ERROR <n>` | The arm at position `n` is removed, and the arms below it move up |
| `REPLACE ON ERROR <n> <arm>` | The arm replaces the one at position `n` |
| `SET <arm> …` | The complete list the operation writes replaces the list |
| `DROP ON ERROR` | Every arm is removed |

```plexus,ignore
ALTER JUNCTION total_orders
  ADD ON ANY ERROR LOG,
  ALTER ROUTE TO order_totals ADD ON LIMIT ERROR DROP AT 1,
  ALTER ROUTE TO order_totals REPLACE ON ERROR 2
    ON EVALUATION ERROR SEND TO bad_orders SET reason = error.message, order_id = input.order_id;
```

A window processor, a correlator, an inferencer and a WASM processor change only their arms through
`ALTER`, and all but the inferencer their [memory request](#memory-request). Their `ALTER` accepts
exactly these operations:

```plexus,ignore
ALTER WINDOW PROCESSOR <name> <operation> [, ...];
ALTER CORRELATOR <name> <operation> [, ...];
ALTER INFERENCER <name> <arm operation> [, ...];
ALTER WASM PROCESSOR <name> <operation> [, ...];

<operation> ::=
    <arm operation>
  | SET MEMORY REQUEST <bytes>
  | DROP MEMORY REQUEST

<arm operation> ::=
    <error arm change>
  | ALTER ROUTE TO <relay> <error arm change>

<error arm change> ::=
    ADD <arm> [AT <n>]
  | DROP ON ERROR <n>
  | REPLACE ON ERROR <n> <arm>
  | SET <arm> [<arm> ...]
  | DROP ON ERROR
```

```plexus,ignore
ALTER WINDOW PROCESSOR latency_windows
  ADD ON LIMIT ERROR SEND TO oversized_latencies SET tenant = input.tenant,
  ALTER ROUTE TO latency_summary SET ON EVALUATION ERROR LOG;
```

Any other change of these processors drops and creates the processor in one transaction.

Operations apply in written order, so each position counts the arms as the operations before it left
them. A position outside the list, removing a list that is empty, and a route that does not exist or
is not the only one to its relay are refused. The resulting list is validated exactly as the
`CREATE` that writes it would be, so a change that leaves an arm unreachable, or a `SEND TO` whose
`SET` leaves a required field unset, is refused too.

On a junction, deduplicator, reorderer, window processor, correlator, inferencer or WASM processor,
a change of arms, its own or a route's, that sends to the same set of relays is dynamic: the next
row that fails is offered to the new list, and nothing is paused. A change of that set is an entity
pause, as is every change of an ingestor, a reingestor, a generator or an emitter. Either way an
open window keeps its rows and the time it runs out at. A row that failed under the preceding list
is handled by it, and records its arms had buffered are delivered.
