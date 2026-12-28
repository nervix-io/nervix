# Parametrization

Orders from many customers can arrive on the same feed. Nervix can give each customer a separate
path through the graph. If two customers use the same order number, a deduplicator can remember
that number for each customer independently.

## Vocabulary

- **Parametrization** is the operation that splits records into groups by a key. An order route
  can parametrize each record by its customer ID.
- A **parametrizer** is the named declaration that defines one parametrization. It specifies the
  key schema, idle lifetime, partitions and limit on live branches.
- A **branch** is one branch key mapped to the part of the running graph that serves that key.
  Its relays and processors work on that group's records and keep that group's state. The branch
  schema and branch fields describe the key. Each relay has a record schema of its own.
- **Unparametrized** work runs in one logical scope outside any branch. It has no branch key or
  `branch.<field>` values. A connector may use multiple transport instances in that scope.

Use the *parametriz-* root for the declaration or the act of splitting records, and *branch* for
one resulting path or its key. The same key under two different parametrizers identifies two
separate branches. A branch may span several graph nodes and several servers, even though its key
belongs to one partition of its parametrizer.

## Declaring a parametrizer

```plexus
CREATE SCHEMA tenant_key (tenant STRING);
CREATE SCHEMA order_record (tenant STRING, order_id STRING);
CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;
CREATE RELAY orders SCHEMA order_record UNPARAMETRIZED;
CREATE RELAY orders_by_tenant SCHEMA order_record PARAMETRIZED BY by_tenant;
```

- `SCHEMA` names the internal schema for the non-empty, typed branch key. Here the key is one
  string, `tenant`. Within the branch, expressions with a branch scope read it as `branch.tenant`.
  The order of the fields decides how a partition [sorts its
  branches](branch-owned-runtime.md#the-branch-table): by the first field, then by the second, and
  so on. A state read returns its rows in that order. With the key `(tenant STRING, user_id I64)` it
  finds all users of one tenant side by side, so put the field you ask for most often first.
- `TTL` sets the idle lifetime of a branch: how long the branch stays after the last record it
  accepted is finished. A branch that still holds a record on its way does not expire. The clock is
  wall time in an unpaced domain and domain logical time in a paced domain. [Relay
  TTL](relay.md#ttl) specifies what counts as unfinished and how a branch ends.
- `PARTITIONS n` divides the work among `n` partitions of one parametrizer. Omit it for one
  direct partition. For direct partitioning, read the first eight bytes of the key's
  fingerprint as a little-endian integer and take its remainder modulo `n`. The fingerprint
  comes from the key fields. All relays using the same parametrizer therefore place that key
  in the same partition index. With inherited partitions, the source's Kafka or Pulsar partition
  supplies the coordinate. The parametrizer can follow the observed count or group the transport
  partitions into a declared count. [Partitioned Branches](partitioned-branches.md) describes the
  three declarations, the execution units each partition runs as and, under
  [Inherited Partitions](partitioned-branches.md#inherited-partitions), discovery, the eligible
  sources and the grouping rules.
- `MAX BRANCHES n EVICT LRU` is required, and `n` must be at least the declared partition count.
  It is the parametrizer's total across all its partitions, and each partition holds its share of
  it: partition `i` of `P` holds `floor(n / P)` branches, plus one when `i < n mod P`. A count of
  100 with four partitions allows up to 100 live branches in all, 25 in each partition. Each
  partition starts with zero branches. Its scheduled owner decides when it needs room for another
  key and evicts its own least recently used branch, never a branch of another partition. Entry
  points, processors and generators follow that decision.
  [The Branch Maximum](relay.md#the-branch-maximum) covers an inherited count that outgrows `n`.
  The [relay](relay.md#ttl), [processor](processors.md#partitioned-processing) and
  [emitter](emitters.md#branch-semantics) contracts describe their handling of held work.

`SHOW CREATE PARAMETRIZER` prints the declaration. `DESCRIBE PARAMETRIZER` reports the configured
limit, each partition's share of it and the partition layout.
`ALTER PARAMETRIZER … SET MAX BRANCHES` changes the limit, and
`ALTER PARAMETRIZER … SET PARTITIONS` changes the layout. During the change, Nervix tracks the
prior placement of keys and their retained state until they can be claimed under the new
placement. [Changing the partition count](relay.md#changing-the-partition-count) describes the
transition and how to inspect it.

## Following a record through the graph

1. **Enter a branch.** An ingestor or reingestor route computes the destination key from its
   record with `PARAMETRIZED BY … SET …`. The destination relay must declare that exact
   parametrizer. When a key first arrives, Nervix creates the runtime parts needed for that key.

   ```plexus
   CREATE REINGESTOR split_orders
     FROM orders
     TO orders_by_tenant
       INHERIT ALL
       PARAMETRIZED BY by_tenant SET tenant = message.tenant
       FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
   ```

2. **Keep the key through processing.** A parametrized relay holds the branch's part on that relay
   and, when materialized, its last row. Its partition buffer may carry separate batches for different
   branches. A processor keeps its mutable state for each branch, such as a deduplicator's history,
   a window's retained rows or an inferencer's tensors. Processor and generator routes that
   preserve parametrization use the same parametrizer and carry the same key. A new `acme` order
   can change `acme`'s history only. It leaves `globex`'s history alone.
3. **Leave the current path.** A reingestor processes the input in its current scope. A normal
   output route computes a key for a different parametrizer or declares `UNPARAMETRIZED`. A
   reingestor's route error can instead send a record to an error relay in the input's scope,
   preserving the input key. An emitter takes records from its source branches and keeps their
   identity through collection and delivery. A successfully emitted record leaves the graph.
4. **Retire a branch's state.** Idle expiry and eviction retire the runtime parts for the affected
   key under their lifecycle rules. A later record for that key can create those parts again, and
   they start empty: a deduplicator's keys, a window's rows, an inferencer's tensors and the records a
   correlator held ended with their branch. WASM guest state is the exception:
   [a returning key finds it](wasm-state.md#branch-ownership).
   Sending an individual record through a reingestor boundary or out of an emitter ends that
   record's path. Other records can still use the branch while it is live.

For statement details and the handling of work at each boundary, see
[Ingestors](ingestors.md#branch-semantics), [Reingestor](processors.md#reingestor) and
[Emitters](emitters.md#branch-semantics). For runtime ownership rules, see
[Branch-Owned Runtime](branch-owned-runtime.md).

## From the statement to the running graph

| Layer | What it carries |
| --- | --- |
| Plexus and Models | The `PARAMETRIZER` Model carries the declared schema, TTL, partition policy and maximum. Relay and processor Models carry a named parametrizer or an unparametrized mode. An entry route also carries the assignments that build a key. |
| Registry | Resolves the parametrizer and its schema in the domain, validates exact parametrizer matches and checks that the assignments construct keys of the required field types. It resolves direct partitions and distinguishes an inherited parametrizer that is still awaiting topology from one with an installed layout. |
| Execution planning | The committed schedule assigns ownership to each relevant unit. The typed plan gives the runtime the resolved key schema, partition layout, compiled expressions and retention policy. See [Control Plane](control-plane.md) and [Execution Plans](execution-plans.md). |
| Runtime | Evaluates a key at entry, routes records to the units serving that partition, and executes the branch's state and work there. See [Data Plane](data-plane.md) and [Relay Partitions](relay.md#relay-partitions). |

## Inspection and stored shapes

- A read of a state table selects branches by its condition, as in `WHERE branch.tenant = 'acme'`. A
  condition on the first fields of the key goes [straight to the branches it
  selects](state-inspection.md#filtering-with-where-and-seeks). A read and a reset of WASM state
  select one branch with `BRANCH KEY { tenant = 'acme' }`. Use the scope supported by the statement
  for every branch or for unparametrized work. See [State Inspection](state-inspection.md).
- A parametrized row's session schema includes `parametrizer` and the fields of the branch key.
  The [native client bindings](client-libraries.md) expose the parametrizer on the schema and
  branch keys on rows. The [Client Session Protocol](client-session-protocol.md) defines the
  representation.
- `nervix_branches` counts live branches tracked on a physical node. The
  `nervix_branch_evictions_total` counter records evictions there. They both use the
  `parametrizer` label. See [Branch Lifecycle Signals](metrics-and-observability.md#branch-lifecycle-signals)
  for the exact scope of each metric.

The consensus stored-shape marker names the Raft keyspace for the typed declarations and related
schedule records, and identifies their persisted representation; the registry keeps no copy of its
own. The interconnect wire contract identifies compatible peer messages,
including the representations peers exchange for Models, typed keys and partition operations.
Consult [Consensus Storage And Replication](consensus-storage-and-replication.md) for durable
records and [Cluster Interconnect](interconnect.md#wire-contract-and-payloads) for peer
compatibility. The client session schema is a separate contract from the interconnect.
