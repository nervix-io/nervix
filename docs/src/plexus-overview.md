# Plexus Overview

*Plexus, the Nervix graph definition language.*

Plexus is the language used to define the Nervix graph.

## Language Stability

Plexus has reached alpha. Its period of rapid, broad experimentation is over, and large
backward-incompatible changes are no longer expected. The language is more stable, but alpha is
not a promise of backward compatibility: Plexus will continue to evolve, and focused breaking
changes may still be made when they materially improve the language model or correctness.

AI coding agents can use the portable [Plexus Agent Skill](plexus-agent-skill.md) to design, explain,
review, and troubleshoot Nervix configurations. The guide explains installation without cloning
this repository, skill invocation, useful request details, expected output, and updates.

For application-owned producers and consumers, [Client Ingestors And Emitters](./client-io-architecture.md)
connects the native endpoint grammar to a complete graph and its execution contracts.

## Statement catalog

The current top-level surface includes:

- domain lifecycle statements
- saving a running domain on request, with `SYNC`
- user statements
- create/alter/drop model statements
- reingestor lifecycle statements
- session subscription statements
- explicit transaction controls: `BEGIN`, `COMMIT`, and `REVERT`
- describe and show commands
- entity labels: a trailing `LABELS` clause on creation, `SET LABELS` and `SHOW LABELS`
- cluster administration with `ALTER CLUSTER SET`

`ALTER CLUSTER SET` changes one or more committed cluster parameters atomically, without a node
restart. It runs outside domain transactions and needs no selected domain. See
[Node Settings](node-settings.md#committed-parameter-changes) for the parameter names, value types,
transition checks and bootstrap seed rules.

`SYNC` has the state of the active domain saved, and copied to its replicas, while the domain runs
on, and answers once all of it is as safe as the statement asks, such as `SYNC DURABLE TO OWNER;`.
See [Saving A Domain On Request](domains-and-time.md#saving-a-domain-on-request).

Creation selects the kind in one composed head, such as `HTTP ENDPOINT`, `WIRE JSON CODEC` or
`KAFKA TOPIC INGESTOR`, followed by its name and that kind's body. Supported kinded alterations
repeat the stored kind. Inspection and deletion address the Model kind alone, such as
`SHOW CREATE CODEC` or `DROP ENDPOINT`; wire schemas keep their format because it is part of
their identity. See the [statement-head contract](architecture.md#statement-heads-and-body-properties).
Input acknowledgement is a body property: write `ATTACHED | DETACHED` after the complete inputs
and optional collection policy, as the
[processor](processors.md#shared-input-and-parametrization-contracts) and
[emitter](emitters.md#statement-heads-and-external-names) synopses show.

Declare keyed processing with `CREATE PARAMETRIZER`. An entry route applies the parametrizer and
computes a branch key with `PARAMETRIZED BY … SET …`. Nodes that keep this key declare
`PARAMETRIZED BY` with the same name. The model and its boundaries are described in
[Parametrization](parametrization.md).

Every creation form of a Model, a domain, a logical resource and a user accepts one optional
trailing `LABELS { '<key>' = '<value>', ... }` clause. `SET LABELS ON <entity> { ... }` edits the
labels of an existing entity and `SHOW LABELS ON <entity>` reads them, addressing the entity as
`DROP` and `SHOW CREATE` do. Labels describe an entity and change nothing about how it runs. See
[Entity Labels](entity-labels.md).

Core create statements:

The `<json_type>` in a declared JSON wire schema is one of `string`, `number`, `integer`, `boolean`,
or `array`. `DATETIME` uses `string` with an `RFC3339` codec rule, and `BYTES` uses `string` with a
`BASE64` codec rule. A `DURATION` uses `string` with an `ISO8601` rule, or `integer` or `number`
with `NANOS`, `MICROS`, `MILLIS` or `SECONDS`, the three coarse units optionally followed by `ROUND`,
`CEIL` or `FLOOR` ([Duration Rules](schemas-and-codecs.md#duration-rules)).

The `<avro_type>` in a declared AVRO wire schema is one of `boolean`, `int`, `long`, `float`,
`double`, `string`, `bytes`, or `array<avro_type>`, which names its item type at every depth. A JSON
or CBOR `array` is bare; the codec's `ENCODE <field> AS ...` rule on a list field governs its
innermost elements.

A `CREATE USER` or `ALTER USER … SET PASSWORD` password needs at least 15 characters, each Unicode
code point counted once, and at most 128 bytes ([The Password Profile](cryptography.md#the-password-profile)).
Submit a password or access change on its own, outside a domain transaction. Any signed-in user can
change their own password or reset one for another existing account. Another signed-in user can
suspend (`ALTER USER <name> DISABLE;`), restore (`ALTER USER <name> ENABLE;`), or permanently
delete (`DELETE USER <name>;`) an existing account; a user cannot disable or delete themselves,
and no operation may leave zero enabled accounts (deleting a disabled target succeeds even when
only one enabled account remains). Requesting the account's current access state succeeds with an
unchanged outcome without ending sessions, and suspending or restoring an account preserves its
password, ownership, and labels. Deleting an account removes the account, its password credential,
and its labels together from the live directory and ends its active sessions on each server that
applies the deletion. Ownership of cluster work (transactions, retained command executions, backup
downloads, restores, and upload namespaces) is anchored to an immutable account identity rather
than the login name, so creating a new user with the same spelling starts fresh with its own
password, labels, and ownership and can never claim the former account's work. Repeating an exact
`DELETE USER` execution reference returns its retained result and never deletes a replacement
account created later under the same name. Existing immutable backups, retained command evidence,
and logs keep their own retention lifetimes.
Each server ends the account's earlier sessions when it applies a password change, suspension, or
deletion, so a person or program using the account must sign in again after re-enablement or
rotation. Repeating
the same password still ends earlier sessions. Changing a disabled user's password or labels leaves
it disabled.

To inspect committed cluster accounts without exposing password material, Plexus provides four
cluster-scoped read statements that work without `USE`, including beside an attached transaction:

```plexus,ignore
SHOW USERS [LIMIT <n> [AFTER <name>]] [FORMAT TEXT | JSON];
SHOW CURRENT USER [FORMAT TEXT | JSON];
DESCRIBE USER <name> [FORMAT TEXT | JSON];
SHOW CREATE USER <name> [FORMAT TEXT | JSON];
```

- `SHOW USERS` returns one keyset-paged slice of the committed user directory at one applied
  revision, ordered by canonical lower-case login name, with each account's effective access status
  (`enabled` or `disabled`). When omitted, `LIMIT` defaults to the session collection limit; a positive `LIMIT`
  above that bound is refused. `AFTER <name>` starts strictly after the canonical name. When more
  entries remain or the session byte bound is reached, the page returns `next_after` to resume the
  walk.
- `SHOW CURRENT USER` returns the authenticated login name of the current session, kept distinct
  from any account name being inspected.
- `DESCRIBE USER <name>` returns the account's canonical name, effective access status, applied
  revision, and complete labels under the captured committed label policy. A missing account is
  refused distinctly from an existing account with no labels; an oversized single-user reply is
  refused whole rather than truncated.
- `SHOW CREATE USER <name>` renders the typed public `CREATE USER` declaration with exact labels
  and the unquoted password placeholder `<redacted>` beside the account's access status. `<redacted>`
  is not a valid password literal, so a copied template must be given a new password before it can
  execute.
- Completion derives existing user names from the same committed directory for `ALTER USER`,
  `DELETE USER`, `DESCRIBE USER`, `SHOW CREATE USER`, `SHOW USERS ... AFTER`, `SET LABELS ON USER`,
  and `SHOW LABELS ON USER`.
- Every read defaults to `FORMAT TEXT` and never exposes password hashes, salts, PBKDF2 iteration
  counts, or authentication history. See [Cluster Users](cluster-users.md) for the end-to-end
  operator walkthrough and [Cluster User Management](cluster-user-management.md) for directory
  authority, immutable account identity, and session cutoff internals.

The `<cbor_type>` in a declared CBOR wire schema is one of `integer`, `float`, `boolean`, `text`,
`bytes`, or `array`. `DATETIME` uses `text` with an `RFC3339` codec rule, and `BYTES` uses native
CBOR byte strings. A `DURATION` uses `text` with an `ISO8601` rule, or `integer` or `float` with a
unit rule.

```plexus,ignore
CREATE [IF NOT EXISTS] USER <name> WITH PASSWORD '<password>';
ALTER USER <name> SET PASSWORD '<new password>';
ALTER USER <name> DISABLE | ENABLE;
DELETE USER <name>;

CREATE [IF NOT EXISTS] SCHEMA <name> (<field> <type> [OPTIONAL], ...);
CREATE [IF NOT EXISTS] WIRE JSON SCHEMA <name> MODE STRICT|LOOSE (<field> <json_type> [OPTIONAL], ...);
CREATE [IF NOT EXISTS] WIRE CBOR SCHEMA <name> MODE STRICT|LOOSE (<field> <cbor_type> [OPTIONAL], ...);
CREATE [IF NOT EXISTS] WIRE AVRO SCHEMA <name> MODE STRICT|LOOSE (<field> <avro_type> [OPTIONAL], ...);

CREATE [IF NOT EXISTS] WIRE JSON CODEC <name>
  FROM WIRE SCHEMA <wire_schema>
  TO SCHEMA <schema>
  [ENCODE <field> AS RFC3339|BASE64, ...];

CREATE [IF NOT EXISTS] WIRE CBOR CODEC <name>
  FROM WIRE SCHEMA <wire_schema>
  TO SCHEMA <schema>
  [ENCODE <field> AS RFC3339, ...];

CREATE [IF NOT EXISTS] WIRE AVRO CODEC <name>
  FROM WIRE SCHEMA <wire_schema>
  TO SCHEMA <schema>
  [ENCODE <field> AS RFC3339|BASE64, ...];

CREATE [IF NOT EXISTS] JAQ JSON|YAML|TOML|XML|CBOR CODEC <name>
  TO SCHEMA <schema>
  WITH JAQ TRANSFORMATIONS
  [ON INGESTION '<program>']
  [ON EMITTING '<program>' [ON EMITTING BATCH '<program>']]
  [ENCODE <field> AS RFC3339|BASE64, ...];

CREATE [IF NOT EXISTS] PROTOBUF CODEC <name>
  USING RESOURCE <resource> VERSION <n> | LATEST
  CONFIG {file = '<path.proto>', include = '.'}
  MESSAGE '<package.Message>'
  [BATCH MESSAGE '<package.BatchMessage>']
  TO SCHEMA <schema>
  WITH JAQ TRANSFORMATIONS
  [ON INGESTION '<program>']
  [ON EMITTING '<program>' [ON EMITTING BATCH '<program>']]
  [ENCODE <field> AS RFC3339|BASE64, ...];

CREATE [IF NOT EXISTS] SYSLOG CODEC <name>
  TO SCHEMA <schema>;

CREATE [IF NOT EXISTS] PARAMETRIZER <name> SCHEMA <schema> TTL <duration>
  [PARTITIONS <n> | PARTITIONS INHERITED | PARTITIONS <n> INHERITED]
  MAX BRANCHES <n> EVICT LRU;

CREATE [IF NOT EXISTS] RELAY <name> SCHEMA <schema>
  (PARAMETRIZED BY <parametrizer> | UNPARAMETRIZED)
  [CAPACITY <n>]
  [WITH MATERIALIZED STATE LAST BY TIMESTAMP]
  [MEMORY REQUEST <bytes>];

CREATE [IF NOT EXISTS] PLACEMENT <name>
  FROM <runtime_node> [, <runtime_node> ...]
  TO <runtime_node> [, <runtime_node> ...] | DOMAIN WIDE
  REQUIRE COLOCATION|PREFER COLOCATION|NEUTRAL|SUGGEST SEPARATION
  [RANK <n>];

CREATE [IF NOT EXISTS] PLACEMENT <name>
  FOR <runtime_node> [, <runtime_node> ...] | DOMAIN WIDE
  REQUIRE NODES WHERE <selector>|PREFER NODES WHERE <selector>|ANY NODE
  [RANK <n>];
```

JAQ-backed codecs require at least one direction. When both are present, `ON INGESTION` precedes
`ON EMITTING`.

Core alter statements:

```plexus,ignore
  REQUIRE COLOCATION|PREFER COLOCATION|NEUTRAL|SUGGEST SEPARATION;

ALTER PARAMETRIZER <name>
  SET PARTITIONS <n> |
  SET MAX BRANCHES <n>;

ALTER RELAY <name>
  SET CAPACITY <n> |
  SET SCHEMA <schema> |
  SET PARAMETRIZED BY <parametrizer> |
  SET UNPARAMETRIZED |
  SET MATERIALIZED STATE LAST BY TIMESTAMP |
  DROP MATERIALIZED STATE |
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST
  [, ...];

ALTER JUNCTION <name>
  ADD FROM <relay> [WHERE <expr>] |
  DROP FROM <relay> |
  ALTER FROM <relay> SET WHERE <expr> |
  ALTER FROM <relay> DROP WHERE |
  SET COLLECT FOR <duration> [MAX BATCH SIZE <bytes>] |
  DROP COLLECT |
  SET FILTER WHERE <expr> |
  DROP FILTER WHERE |
  SET ATTACHED | SET DETACHED |
  SET PARAMETRIZED BY <parametrizer> | SET UNPARAMETRIZED |
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  ADD|DROP|ALTER MATERIALIZED STATE ... |
  ADD|DROP|REPLACE ROUTE ... |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER DEDUPLICATOR <name>
  SET DEDUPLICATE ON SCHEMA <schema> [INHERIT ...] [SET ...] |
  SET MAX TIME <duration> |
  ADD|DROP|ALTER FROM ... |
  SET|DROP COLLECT ... |
  SET|DROP FILTER WHERE ... |
  SET ATTACHED | SET DETACHED |
  SET PARAMETRIZED BY <parametrizer> | SET UNPARAMETRIZED |
  SET|DROP MEMORY REQUEST ... |
  ADD|DROP|ALTER MATERIALIZED STATE ... |
  ADD|DROP|REPLACE ROUTE ... |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER REORDERER <name>
  SET BY SCHEMA <schema> [INHERIT ...] [SET <field> = <expr> [, ...]] |
  SET MAX TIME <duration> |
  ADD|DROP|ALTER FROM ... |
  SET|DROP COLLECT ... |
  SET|DROP FILTER WHERE ... |
  SET ATTACHED | SET DETACHED |
  SET PARAMETRIZED BY <parametrizer> | SET UNPARAMETRIZED |
  SET|DROP MEMORY REQUEST ... |
  ADD|DROP|ALTER MATERIALIZED STATE ... |
  ADD|DROP|REPLACE ROUTE ... |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER WINDOW PROCESSOR <name>
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER CORRELATOR <name>
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER INFERENCER <name>
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER WASM PROCESSOR <name>
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER <CONNECTOR> <ENTITY> EMITTER <name>
  ADD FROM <relay> [WHERE <expr>] |
  DROP FROM <relay> |
  ALTER FROM <relay> SET WHERE <expr> |
  ALTER FROM <relay> DROP WHERE |
  SET TO <complete entity body including MODE and payload> |
  SET CLIENT <client> |
  SET <locator> | SET <option> | DROP <option> |
  SET MODE <declared publishing mode> |
  SET ENCODE USING <codec> | DROP ENCODE |
  SET <envelope clause> | DROP <envelope clause> |
  SET PROPERTIES { ... } | DROP PROPERTIES |
  SET INHERIT ... | DROP INHERIT |
  ADD SET <field> = <expr> | DROP SET <field> |
  ADD INVOKE <call> | DROP INVOKE <n> |
  SET WHERE <expr> | DROP WHERE |
  SET COLLECT FOR <duration> [MAX BATCH SIZE <bytes>] | DROP COLLECT |
  SET ATTACHED | SET DETACHED |
  SET INSTANCES <count> | SET INSTANCES PER PARTITION |
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  SET BATCH MAX MESSAGES <n> MAX SIZE <bytes> | DROP BATCH |
  SET FLUSH EACH <duration> MAX BATCH SIZE <bytes> | SET FLUSH IMMEDIATE |
  <error arm change>
  [, ...];

ALTER <CONNECTOR> <ENTITY> INGESTOR <name>
  SET FROM <body> |
  SET CLIENT <client> |
  SET <locator> | SET <option> | DROP <option> |
  SET MODE <declared delivery mode> |
  SET RATE LIMIT <clause> [RATE LIMIT <clause> ...] | DROP RATE LIMIT |
  SET START AT EARLIEST|LATEST |
  SET QUIESCE <declared quiesce body> |
  SET DECODE USING <codec> |
  SET TIMESTAMP NOW | SET TIMESTAMP AT <field> | DROP TIMESTAMP |
  SET FILTER WHERE <expr> | DROP FILTER WHERE |
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  ADD|DROP|REPLACE ROUTE ... |
  ALTER ROUTE TO <relay> <construction change> |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER REINGESTOR <name>
  ADD|DROP|ALTER FROM ... |
  SET|DROP COLLECT ... |
  SET|DROP FILTER WHERE ... |
  SET ATTACHED | SET DETACHED |
  SET|DROP MEMORY REQUEST ... |
  ADD|DROP|ALTER MATERIALIZED STATE ... |
  ADD|DROP|REPLACE ROUTE TO <relay> <construction> PARAMETRIZED BY <parametrizer>|UNPARAMETRIZED ... |
  ALTER ROUTE TO <relay> <error arm change> |
  <error arm change>
  [, ...];

ALTER GENERATOR <name>
  SET MATERIALIZED STATE <relay> |
  SET EACH <duration> |
  SET PARAMETRIZED BY <parametrizer> | SET UNPARAMETRIZED |
  SET MEMORY REQUEST <bytes> | DROP MEMORY REQUEST |
  ADD|DROP|REPLACE ROUTE ... |
  ALTER ROUTE TO <relay> <error arm change>
  [, ...];

ALTER PLACEMENT <placement>
  SET POLICY REQUIRE COLOCATION|PREFER COLOCATION|NEUTRAL|SUGGEST SEPARATION |
  SET POLICY REQUIRE NODES WHERE <selector>|PREFER NODES WHERE <selector>|ANY NODE |
  SET RANK <n> |
  DROP RANK |
  SET FROM <runtime_node> [, ...] TO <runtime_node> [, ...] |
  SET FOR <runtime_node> [, ...] |
  SET DOMAIN WIDE |
  RENAME TO <name>
  [, ...];

ALTER SCHEMA <name>
  ADD FIELD <field> <type> [OPTIONAL] [SENSITIVE],
  DROP FIELD <field>,
  RENAME FIELD <field> TO <field>,
  ALTER FIELD <field> SET TYPE <type>,
  ALTER FIELD <field> SET|DROP OPTIONAL,
  ALTER FIELD <field> SET|DROP SENSITIVE;

ALTER WIRE JSON|CBOR|AVRO SCHEMA <name>
  MODE STRICT|LOOSE,
  ADD FIELD <field> <wire_type> [OPTIONAL],
  DROP FIELD <field>,
  RENAME FIELD <field> TO <field>,
  ALTER FIELD <field> SET TYPE <wire_type>,
  ALTER FIELD <field> SET|DROP OPTIONAL;
```

Operations in one `ALTER RELAY`, `ALTER JUNCTION`, `ALTER DEDUPLICATOR`, `ALTER REORDERER`,
`ALTER WINDOW PROCESSOR`, `ALTER CORRELATOR`, `ALTER INFERENCER`, `ALTER WASM PROCESSOR`,
`ALTER <CONNECTOR> <ENTITY> EMITTER`, `ALTER <CONNECTOR> <ENTITY> INGESTOR`, `ALTER REINGESTOR`,
`ALTER GENERATOR`, or `ALTER PLACEMENT` execute in written order. `ALTER WINDOW PROCESSOR`,
`ALTER CORRELATOR`, `ALTER INFERENCER` and `ALTER WASM PROCESSOR` change only error arms: the
processor's own list directly, and a route's inside `ALTER ROUTE TO <relay>`. All of them but
`ALTER INFERENCER` also change the [memory request](processors.md#memory-request). An ingestor or emitter
`ALTER` repeats its stored connector and entity, such as `ALTER KAFKA TOPIC INGESTOR` or `ALTER OTEL
METRICS EMITTER`, and preserves that pair. Its replacement body uses the same entity's grammar. See
[Relays And State](relay.md#altering-relays) for relay operations and [Relay
Partitions](relay.md#changing-the-partition-count) for `ALTER PARAMETRIZER ... SET PARTITIONS`,
which moves each key's state to its new partition on a running domain, [Processors](processors.md)
for the full processor operation shapes, and [Emitters](emitters.md#altering-emitters) and
[Ingestors](ingestors.md#altering-ingestors) for boundary-node operations. See [Schemas And
Codecs](schemas-and-codecs.md#altering-schemas) for ordered schema changes and atomic migrations,
and [Placement Policies](placement.md) for placement rank, path coverage, and enforcement.

All `CREATE` statements may optionally insert `IF NOT EXISTS` immediately after `CREATE`.

When `IF NOT EXISTS` is present and the named entity already exists, the command succeeds as a no-op instead of failing. Command responses also mark that condition explicitly with `already_existed = true`.

The rest of the graph is built with:

- `CREATE DOMAIN`, `CREATE UNPACED DOMAIN`, `CREATE PACED DOMAIN`
- `CREATE USER`
- `CREATE <CONNECTOR> CLIENT`, such as `CREATE KAFKA CLIENT`, and `ALTER <CONNECTOR> CLIENT`
- `CREATE VHOST`
- `CREATE HTTP ENDPOINT`
- `CREATE WEBSOCKETS ENDPOINT`
- `CREATE PROMETHEUS ENDPOINT`
- `CREATE <CONNECTOR> <ENTITY> INGESTOR`, such as `CREATE KAFKA TOPIC INGESTOR` or
  `CREATE CLIENT PRODUCER INGESTOR`; see [Ingestors](ingestors.md)
- `CREATE GENERATOR`
- `CREATE INFERENCER`
- `CREATE JUNCTION`
- `CREATE DEDUPLICATOR`
- `CREATE REINGESTOR`
- `CREATE <CONNECTOR> <ENTITY> EMITTER`
- `CREATE PLACEMENT`
- `CREATE HASH MAP`

Ingestor and emitter heads always name both the connector and the entity, even when a connector
serves only one entity. Client heads name the connector. The body writes the selected entity's
reference, locator and options; for example a `KAFKA TOPIC` body names its client and quoted topic.
The generated [Connector Capabilities](./connector-capabilities.md) catalog lists the current pairs,
and the [Ingestors](./ingestors.md) and [Emitters](./emitters.md) manuals give each complete body.
Completion offers each composed head as one item. Inspection and addressing use the named Model
kind: `DESCRIBE INGESTOR`, `SHOW CREATE EMITTER` and `DROP CLIENT`. An ingestor body whose entity accepts rate limits may write repeatable
`RATE LIMIT <count> [OF <measure>] PER <duration> BURST <count> PAUSE | SKIP` clauses between its
`MODE` and `ON QUIESCE`; see [Rate Limits](./ingestors.md#rate-limits).

An endpoint ingestor's pause buffer writes when to respond after its size, using
`RESPOND IMMEDIATE` or `RESPOND AFTER RESUME` where its delivery mode supports that choice.
The same form follows `SET QUIESCE` in an alteration. See
[Quiesce Modes](./ingestors.md#quiesce-modes).

`CREATE DOMAIN <name>` is the short spelling for `CREATE UNPACED DOMAIN <name>`.

Every inferencer runs its model once for each admitted batch, before any route, one message at a
time or, when its tensors declare `BATCH`, one call per group of equally shaped messages; see
[Execution](processors.md#execution). Every `CREATE INFERENCER` states its working memory right
after `FILE`, `WORKING MEMORY RELEASED` or `WORKING MEMORY RETAINED`, with no default; see
[Working memory](processors.md#working-memory). `CREATE INFERENCER` may name model-carried
state with `STATE SCHEMA` between `INPUTS` and `OUTPUT SCHEMA`. The
[Inferencer](processors.md#carried-state) section defines its schema fields, `INITIALIZE` values,
`state.<field>` inputs, `SAVE` outputs, per-branch invocation order and reset behavior.

Named placement rules claim directed corridors or use `DOMAIN WIDE` to cover every eligible hop.
Ordinary rank precedence selects each hop's policy, and validation checks that policy against its
unit correspondence. Unclaimed hops use ordinary scheduler heuristics. A node rule's `FOR` members,
or `DOMAIN WIDE`, run only on the cluster nodes its `REQUIRE NODES WHERE` selector admits, favor
the ones a `PREFER NODES WHERE` selector admits, or are freed by `ANY NODE`; a colocation operation
on a node rule, or a node operation on a colocation rule, is refused. See
[Placement Policies](placement.md) for policies, execution units, node rules and lifecycle
commands.

Multiple Plexus statements in one request must be wrapped in an explicit
transaction. `BEGIN` creates a replicated transaction and returns its id,
`COMMIT` executes the queued statements, and `REVERT` drops them without
applying them. A transaction survives an unclean disconnect or leader failover;
the CLI and web console re-attach before sending another command. Sending
multiple statements without `BEGIN` is rejected.

```plexus,ignore
CREATE DOMAIN production;
USE production;

BEGIN;
CREATE SCHEMA notification (user_id I64);
COMMIT;
```

`BEGIN` binds the transaction to the selected domain, which must already exist,
and every queued statement must select that same domain. `BEGIN` inside an
active transaction is an error. `COMMIT` and `REVERT` also require an active
transaction. Queueable content is limited to that domain's model mutations,
including `REBIND RESOURCE`, domain configuration, and `CREATE RESOURCE`. A `SET LABELS` on a
Model or a logical resource queues with them. `CREATE DOMAIN`,
`CREATE USER`, a `SET LABELS` on a domain or a user, `START`, `STOP`, `SYNC`, `CANCEL`, `ENFORCE`,
most read-only statements,
subscriptions, resource uploads, and
node administration are not valid inside a transaction and must be sent separately. `START` and
`STOP` switch the domain's processing on and off rather than change its configuration; queuing one
is refused at once and the transaction keeps what it holds, so run them after `COMMIT`.
A `STOP` or a `SYNC` waits with no time limit and is ended by its id from any session:
`CANCEL '<id>';` calls it off, and `ENFORCE '<id>';` forces a `STOP` through. `SHOW OPERATIONS;`
lists every operation that waits, with its id and what it waits for. See [Ending A Waiting
Operation By Hand](domains-and-time.md#ending-a-waiting-operation-by-hand). A `DELETE ... STATE` or
`UPDATE ... STATE` can wait too, but it has no id: it ends with Ctrl-C in the command line client,
with the session that sent it, or after the `CANCEL AFTER <duration>` it was written with ([Ending A
Change Early](state-inspection.md#ending-a-change-early)).
`SHOW TRANSACTIONS;`, `DESCRIBE TRANSACTION`, `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER`,
and `SHOW CREATE USER` run separately beside an attached
transaction without entering its queue or changing its binding. Use `SHOW TRANSACTIONS;`
to inspect live transactions and retained outcomes. See
[Control Plane](control-plane.md#replicated-plexus-transactions) for attach,
failover, commit-step, expiry, and limit semantics.

`DESCRIBE TRANSACTION` reads one transaction's impact report without changing
that transaction:

[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) explains the planned
and actual scopes, affected topology, and retained outcomes reported by this statement.

```plexus,ignore
DESCRIBE TRANSACTION [ '<id>' ] [ OPERATION <n> ] [ FORMAT TEXT | JSON ];
```

Without an id it reads the transaction attached to the session. A quoted id, as
`BEGIN` and `SHOW TRANSACTIONS` print it, reads that transaction instead; it must
belong to the same user, and reading it never attaches it or selects its domain.
`OPERATION <n>` names an accepted operation, numbered from 1 in the order the
statements were queued, and leads the report with that operation and the
execution step it belongs to without narrowing the rest. `TEXT` is the default;
`FORMAT JSON` prints the same report as one JSON document.
Both formats contain the complete report. Large affected graphs and repeated execution steps are
not paginated or shortened; plan client response memory and output handling for the transaction's
accepted operation count and affected topology.
In the Rust client, reading the attached transaction at its current queue position refreshes the
preview supplied with a later `COMMIT`. An inspection of another id leaves that preview and the
session binding untouched. After a stale-preview refusal, inspect the attached transaction again
before retrying the commit.

The statement is the one read-only statement allowed while a transaction is
open. It is answered before queueing, so it never becomes transaction content and
never consumes an operation number, but it must be sent on its own rather than
inside a multi-statement request:

```plexus
// The transaction attached to this session.
DESCRIBE TRANSACTION;
// Its second queued operation first.
DESCRIBE TRANSACTION OPERATION 2;
// A transaction by id, as one JSON document.
DESCRIBE TRANSACTION '01a0ca64-7062-7302-ac1e-43138ccc2067' FORMAT JSON;
```

For two queued schemas, the text report reads:

```text
transaction: 01a0ca64-7062-7302-ac1e-43138ccc2067
domain: production
state: OPEN
operations: 2 accepted, 0 applied, 2 pending
report: COMPLETE
planning basis: 10b2c6ecf022ec0f2d9149fe98039cc065533d326e5dba7ea74660f64b893ef8
quiesce level: DYNAMIC
pause: NO_PAUSE
operation 1: CREATE_CONFIGURATION kind=schema name=notification
  execution step: 1-2
  reason: CONFIGURATION kind=schema name=notification aspect=ENTITY_CREATED
operation 2: CREATE_CONFIGURATION kind=schema name=delivery
  execution step: 1-2
  reason: CONFIGURATION kind=schema name=delivery aspect=ENTITY_CREATED
execution step 1-2: planned DYNAMIC, actual DYNAMIC, outcome UNATTEMPTED
  pause: NO_PAUSE
  effect: configuration CREATED kind=schema name=delivery operations=2
  effect: configuration CREATED kind=schema name=notification operations=1
  effect: topology before nodes=0 edges=0 after nodes=2 edges=0
```

A paused subgraph lists each paused node and admission gate under its `pause:`
line with the operations that require it, and a finished transaction reports the
`APPLIED` or `FAILED` outcome each execution step recorded, for as long as its
outcome is retained. An inspection that cannot be answered says why: no
transaction is attached, the id is unknown or its retention has expired, the
transaction belongs to another user, the operation number is past the operations
it accepted, or no coherent report can be read for it, as for a transaction that
ended before planning any operation. See
[Control Plane](control-plane.md#inspecting-a-transaction) for what each
transaction state reports.

Ingestors, relay-consuming processors, and generated-output processors use optional node-level
arrival filters and route-local construction. Relay-consuming processors may also attach a
source-level filter to `FROM`:

```plexus,ignore
FROM <relay> [WHERE <expr>], ...
[COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]]
[ATTACHED | DETACHED]
[FILTER WHERE <expr>]
TO <relay>
  [INHERIT ...]
  [SET <field> = <expr>, ...]
  [WHERE <expr>]
  FLUSH ...
  [ON <class> ERROR [WHERE <expr>] <action> ... [RETHROW]] ...
[TO <relay> ...]
```

`COLLECT FOR` is optional on graph nodes that consume relay input through `FROM`. It is unavailable
to ingestors, which read external systems rather than relays. When omitted, each incoming Arrow
batch proceeds directly to node execution. When present, Nervix maintains an input batch for each
source relay, then executes the node when the duration expires or the optional size boundary is
reached. A processor that preserves the parametrization keeps that batch in each branch's part of
the processor; a reingestor or an emitter, an edge of the branch's subgraph, keeps one for all
branches of the relay and executes each branch's rows as a batch of their own when it releases.
Correlators configure the clause independently after each `LEFT FROM` and `RIGHT FROM` relay list.
Emitters place it after their complete `FROM <relay> [WHERE ...] [, ...]` list. All emitter inputs
declare the same payload schema, but they may belong to different parametrizers; each source relay
still collects on its own. Generators do not read a `FROM` relay and therefore have no input
collection clause. The duration is measured on the domain clock and starts when the source's
collector changes from empty to non-empty. A paced domain's `TIME RATE` scales that wait.

Relay-consuming processors and emitters may write `ATTACHED | DETACHED` after their complete
input list and optional `COLLECT FOR`; correlators place it after `RIGHT FROM` and that side's
collection policy. The default is `ATTACHED`. Canonical rendering writes the mode explicitly as
its own body clause, including through `SHOW CREATE`, the formatter and configuration backups.
See [Processors](processors.md#shared-input-and-parametrization-contracts) and
[Emitters](emitters.md#statement-heads-and-external-names) for the complete clause order.

`FROM ... WHERE` runs first. `FILTER WHERE` runs next, before the node accepts rows into its state,
buffer, inferencer, or guest. Every route then creates a new empty output, performs its own ordered
construction, finalizes the declared schema, and evaluates its route `WHERE`. Required fields must
be initialized; omitted optional fields become typed nulls. There is no implicit identity
transformation and no global `SET` or `INHERIT`.

Input collection assembles relay batches before that execution sequence. Its time and size include
rows that a later source or node filter may reject. `COLLECT FOR` controls input delivery to the
node; route-local `FLUSH` controls output delivery from the node. The two policies are independent.

Transforming routes use one [working message](working-message.md) from input through finalization.
Transforming routes—ingestors after decoding, reingestors, junctions, deduplicators, reorderers,
and codec emitters—may use `INHERIT`. Generators, windows, inferencers, WASM processors,
correlators, and direct emitters are set-only and reject `INHERIT` on their routes. A correlator's
`CORRELATE BY SCHEMA` key is no route: each side builds it from its own record with `INHERIT`,
`SET` or both, as a deduplicator's `DEDUPLICATE ON SCHEMA` key does. Generated inferencer and WASM
state is an immutable read source shared independently by every route; it is not an automatically
initialized output and it is not exposed as `input` or `message`.

This surface is available on:

- `CREATE <CONNECTOR> <ENTITY> INGESTOR`
- `CREATE INFERENCER`
- `CREATE JUNCTION`
- `CREATE DEDUPLICATOR`
- `CREATE REINGESTOR`
- `CREATE WASM PROCESSOR`
- `CREATE WINDOW PROCESSOR`
- `CREATE <CONNECTOR> <ENTITY> EMITTER`

Every `TO` destination on a flush-based node requires `FLUSH EACH <duration> MAX BATCH SIZE
<bytes>` or `FLUSH IMMEDIATE`; there are no hidden defaults. Each output branch owns its
buffer and deadline. `FLUSH EACH` measures its duration on the domain clock, beginning when data
first enters an empty buffer. Window processors use `WIDTH` and `STEP`, and WASM processors use
guest-owned output cadence instead of `FLUSH`.

A route's flush deadline is an upper bound on how long the route holds rows, and an unguaranteed
one: it never promises that rows wait that long. Anything that forces a flush sends what a route
holds before its deadline: a failover, forced recovery, move or alteration anywhere in the domain,
an entity gate, a drain, a domain stop or a backup; see
[Incremental Changes And Rebuilds](execution-plans.md#incremental-changes-and-rebuilds).
Early delivery is correct behavior. On an overloaded host a route can also send slightly after its
deadline. Sending early or late does not by itself lose or repeat a row.

This is the authoritative `FLUSH IMMEDIATE` timing rule.
During normal processing, `FLUSH IMMEDIATE` starts a system-owned physical 100 µs minimum batching
timeout when data first enters an empty route buffer. Domain pacing never scales this monotonic
wait. The route flushes when that timeout expires, allowing nearby arrivals to remain in one Arrow
batch instead of collapsing to one batch per message.
`FLUSH IMMEDIATE` has no size boundary; shutdown and error handling may still force pending data
out.

Treat each required `FLUSH` clause as workload-specific operational tuning. `FLUSH IMMEDIATE`
minimizes time spent waiting beyond the system-owned batching window, while `FLUSH EACH <duration>
MAX BATCH SIZE <bytes>` emits when either configured boundary is reached. Choose both values for
the route's traffic, downstream behavior, and branch cardinality. Values in examples are
illustrative, not recommended defaults. Two measured facts decide what a `FLUSH` clause can buy.

`MAX BATCH SIZE` only clamps a batch; it never grows one. The batch a route emits is roughly its
arrival rate multiplied by the `FLUSH EACH` interval, cut off at the byte cap, so raising a cap
that never fires changes nothing and the only way to grow batches is a longer interval, paid in
latency. Upstream of every route, ingestors build their first Arrow batches from ingest groups that
close at 1,024 messages, or earlier after a 5 ms idle gap, independent of any `FLUSH` policy; a
payload a JAQ-backed codec unfolds is never split, so its group may close above 1,024. Larger
batches downstream come only from route buffering across an interval. Read actual batch sizes
from the [`nervix_messages_per_batch` histogram](metrics-and-observability.md) instead of
inferring them.

Larger batches do not make program execution faster beyond about a thousand rows. Execution is
columnar, so its fixed per-batch cost is amortized quickly. The table shows per-row throughput of
the VM batch-size sweep (`crates/nervix-vm/benches/vm.rs`, criterion, one development machine,
September 2026) relative to the 1,024-row value for each program shape: at 64 rows it is 12–60%
of that value and climbs steeply; above 1,024 rows most shapes are flat within measurement noise,
float arithmetic dips, and only the cheapest shape, nullable casts, keeps gaining, because batches
above 1,024 rows execute behind the node's data-path semaphore and their per-batch admission and hand-off
is no longer amortized by more work. Absolute rates are machine-specific; the shape is not.

| program shape | 64 | 256 | 1,024 | 4,096 | 16,384 | 65,536 |
|:--|--:|--:|--:|--:|--:|--:|
| integer arithmetic + filter | 21% | 53% | 100% | 98% | 97% | 100% |
| integer comparison | 19% | 52% | 100% | 96% | 98% | 108% |
| float arithmetic | 28% | 64% | 100% | 84% | 71% | 77% |
| nullable casts | 12% | 41% | 100% | 70% | 133% | 137% |
| string kernels | 24% | 61% | 100% | 82% | 105% | 106% |
| text transforms | 47% | 82% | 100% | 89% | 97% | 105% |
| list builtins | 60% | 87% | 100% | 82% | 93% | 99% |

Larger batches genuinely pay only at boundaries that do work per batch rather than per record:

- OTEL emitters send one export request per batch, so batch size sets request count and the
  compression ratio.
- Iceberg emitters append every flush to one staging file per commit and make one commit per
  `COMMIT EACH ... MAX SIZE` boundary, so commit sizes set file counts and Parquet file sizes.
- Inferencers whose tensor shapes declare a batch dimension run one model invocation per group of
  equally shaped messages in each admitted batch. The admitted batch is a relay batch or a
  `COLLECT FOR` release, so `COLLECT FOR ... MAX BATCH SIZE` on the input sizes the model's batch;
  a route's `FLUSH` only dispatches results the model already produced.
- WASM processors serialize one Arrow IPC payload per batch, and cluster interconnect sends one
  frame per batch, with a fixed 8 MiB frame limit.

Broker emitters — Kafka, Pulsar, NATS, RabbitMQ, MQTT, Redis, ZeroMQ, Sentry, and syslog — encode
and publish one record at a time whatever the batch size; wire batching there belongs to the
client, such as Kafka's `linger.ms` and `batch.size`. SQS `SEND BATCH` sends at most ten records,
within 1 MiB, in each `SendMessageBatch` request, and database emitters split every flush into
statements of at most the
[batching clause's](emitters.md#batching) `MAX MESSAGES` records. On such routes a larger
`MAX BATCH SIZE` or a longer interval buys only fewer flush
cycles, at the cost of latency, memory, and coarser failure and retry granularity: prefer the
shortest interval the emitter tolerates and let the byte cap protect memory.

`MAX BATCH SIZE` measures the logical Arrow data in the current batch slice: value buffers plus
the offsets and validity data needed to represent those values. It does not count unused buffer
capacity or Rust and Arrow object overhead.

`SET` assignments execute left to right and repeated targets are valid. A later assignment may read
an earlier value through the bare field or `output.<field>`. `INHERIT ALL`, `INHERIT ALL EXCEPT
...`, and explicit `INHERIT field, ...` copy compatible same-named input fields. `UNSET` is not part
of Plexus.

Supported expression surface:

- [literals](filter-map-functions.md#literals): integers and floats, which take their type from
  their place, `BOOL`, `STRING`, `DURATION`, and `NULL`
- identifiers: field references from the current row
- arithmetic: `+`, `-`, `*`, `/`, `%`
- [equality](filter-map-functions.md#comparison-and-equality): `=`, `!=`, `IS DISTINCT FROM`,
  `IS NOT DISTINCT FROM`
- ordering comparisons: `>`, `<`, `>=`, `<=`
- [membership and ranges](filter-map-functions.md#membership-and-ranges): `value [NOT] IN
  (constant, ...)` and `value [NOT] BETWEEN low AND high`
- [boolean logic](filter-map-functions.md#logical-operators): `AND`, `OR`, `NOT`
- [conditionals](filter-map-functions.md#conditional-expressions): `IF condition THEN value ELSE value END`, searched
  `CASE WHEN condition THEN value ... [ELSE value] END`, and simple
  `CASE operand WHEN match THEN value ... [ELSE value] END`
- parentheses for nesting and [precedence](filter-map-functions.md#operator-precedence) control
- `CAST` converts a value and `PARSE` reads a value from text. Their `TRY_` forms yield a typed
  null on conversion failure. See [Conversions](filter-map-functions.md#conversions).
- [JSON extraction](filter-map-functions.md#json-documents) from `STRING` values holding JSON:
  `JSON_VALUE(doc, '$.path')`, which fails a message whose document or value does not read as its
  type, `TRY_JSON_VALUE(doc, '$.path')`, which yields a typed null for it instead, and
  `JSON_EXISTS(doc, '$.path')`. It reads a scalar, `VEC<...>`, or `ARRAY<..., n>` type

[Expression Functions](filter-map-functions.md) owns the semantics of every form above, including
conditional typing, the [reserved words](filter-map-functions.md#reserved-words), and the rules for
where each function may run.

Expression types match the full Nervix internal schema type set:

- integers: `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`
- floating point: `F32`, `F64`
- other scalars: `BOOL`, `STRING`, `BYTES`, `DATETIME`, `DURATION`
- exact decimal numbers: `DECIMAL<p, s>`, which take comparisons, [arithmetic and
  rounding](filter-map-functions.md#decimal-arithmetic), and the functions of any type
- lists: `ARRAY<...>` and `VEC<...>`

A conversion or a JSON read that is the whole value assigned to a declared field takes the field's
type. For example, `SET code = PARSE(input.code_text)` reads a value of the type declared for
`code`. Elsewhere, write the type after the function's name, as in `PARSE::<U8>(input.code_text)`.
[Conversions](filter-map-functions.md#conversions) owns the rule and lists the accepted spellings
and pairs.
The duration functions below convert a duration to or from counts of its units.

Supported built-ins include string, null-handling, numeric, regex, and contextual functions such as:

- string transforms: `lower`, `upper`, `trim`, `length`, `concat`
- null handling: `coalesce`, `is_null`, `nullif`
- numeric and predicates: `abs`, `contains`, `starts_with`, `ends_with`
- extrema: `greatest`, `least`, `clamp`
- datetime: `date_part`, `date_trunc`, `date_bin`, `date_add`, `date_diff`, `to_unix`, `from_unix`,
  `format_datetime`, `parse_datetime`, with calendar units and explicit time zones
- durations: `duration_floor`, `duration_ceil`, `duration_round`, `to_duration`, beside `+`, `-` and
  the comparisons of [Durations](schemas-and-codecs.md#durations)
- IP addresses and networks: `ip_from_string`, `ip_to_string`, `ip_family`, `ip_trunc`,
  `ip_in_network`, `ip_unmap`, `is_ip_address`, over 4- or 16-octet `BYTES` addresses
- URLs: `url_scheme`, `url_host`, `url_port`, `url_path`, `url_query`, `url_fragment`,
  `url_query_value`, `url_query_values`, `url_decode`, `is_url`
- contextual functions: `now`, `uuid_v4`, `uuid_v7`

See [Expression Functions](filter-map-functions.md) for the full current function list, signatures, and aliases.

User-defined calls always use `udf::<name>(...)`. The explicit namespace means adding a builtin can
never shadow a UDF or change existing user code. See
[Choosing An Extension Tier](filter-map-functions.md#choosing-an-extension-tier).

General expression rules:

- builtin calls may be nested or chained, for example `lower(trim(raw))`
- arithmetic and predicate expressions may also be nested with parentheses
- use an explicit conversion to resolve a type mismatch
- relay names are graph references, never expression qualifiers
- language scopes are `message`, `input`, `output`, `branch`, `left`, `right`,
  `relay_state.<relay>`, `metadata`, `partial_output`, and `error`; availability depends on context
- transforming construction reads the [working message](working-message.md); `output.field` reads
  only an already initialized output field
- generated routes allow bare reads from immutable generated state until the same-named output is
  initialized; `message` and `input` are unavailable
- `branch.field` must be explicit and is unavailable in successful emitter expressions
- supported ingestors read headers with `read_header(name)` and `read_headers(name)`; each ingestor
  entity declares its typed, optional `metadata.<field>` set, such as Kafka's `metadata.topic`,
  `metadata.partition`, and `metadata.offset` or Syslog's `metadata.peer_addr`, and a route may read
  only a declared field
- supported codec emitters stage ordered `write_header(name, value)` calls in `INVOKE`

Example:

```plexus
CREATE PARAMETRIZER by_tenant
  SCHEMA tenant_branch TTL 5m MAX BRANCHES 100 EVICT LRU;

CREATE HTTP ENDPOINT INGESTOR notifications_in
  FROM ingress MODE NO ACK
  ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
  FILTER WHERE input.active
  TO notifications
    INHERIT ALL EXCEPT raw
    SET amount = message.amount + 1,
        normalized = lower(input.raw)
    PARAMETRIZED BY by_tenant SET tenant = message.tenant
    FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

Another example showing nested conditions and chained calls:

```plexus
CREATE KAFKA TOPIC EMITTER outbound
  FROM notifications
  TO kafka_main TOPIC 'notifications_out'
    MODE ACK PARALLEL MAX 1000 ACK TIMEOUT 30s
      RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING notification_codec
  INHERIT ALL EXCEPT raw
  SET normalized = lower(trim(input.raw)), magnitude = abs(input.amount)
  WHERE (output.active AND output.amount > 5) OR contains(lower(trim(input.raw)), 'urgent')
  INVOKE write_header('tenant', input.tenant)
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

The leader parses and validates these structured expressions immediately when the statement is
applied. Models never store raw executable Plexus, and runtime execution never reparses expressions.

Generators use a narrower surface:

```plexus
CREATE GENERATOR synth_notifications
  USING MATERIALIZED STATE notifications
  EACH 100ms
  PARAMETRIZED BY by_tenant
  TO generated_notifications
    SET user_id = relay_state.notifications.user_id,
        amount = relay_state.notifications.amount
    FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

Generator-specific rules:

- only `SET` is allowed
- exactly one materialized relay is declared and is accessed as
  `relay_state.<relay>.<field>`
- every route sees the same immutable state snapshot for one tick
- `FLUSH EACH <duration> MAX BATCH SIZE <bytes>` or `FLUSH IMMEDIATE` is mandatory and controls buffered emission
- paced domains evaluate both generator cadence and flush cadence against the bound logical clock;
  unpaced domains receive actual UTC through the same domain capability, with no missing-clock
  fallback

## Runtime Node Error Arms

The [Errors And Diagnostics](./errors-and-diagnostics.md) chapter explains how failures are
classified before error arms receive them.

A route of an ingestor, a reingestor, a processor or a generator handles the errors of its rows
inside that route with the error arms it writes after its construction and flush. Every node with
routes except a generator may also write its own arms, once, among its node-wide clauses before its
first `TO`, for the failures that happen before any route. An emitter, which has no routes, writes
one list after its flush:

```plexus,ignore
ON <class> ERROR [WHERE <condition>] <action> ... [RETHROW]

<class>  ::= ANY
           | REJECTED | CODEC | VALIDATION | EVALUATION | LIMIT | DESTINATION LIMIT | REFUSED
           | FAILED | UNAVAILABLE | THROTTLED | TIMEOUT | INTERRUPTED | INTERNAL
<action> ::= SEND TO <relay> SET <field> = <expr>, ...
           | LOG
           | DROP
```

```plexus,ignore
ON EVALUATION ERROR SEND TO error_stream
SET error_reference = error.reference,
    error_class = error.class,
    source_id = input.id,
    attempted_total = partial_output.total
ON REFUSED ERROR WHERE error.external_code = '23505' DROP
ON REJECTED ERROR LOG RETHROW
```

The `error` scope holds `reference`, `class`, `node`, `node_kind`, `external_code`, `message`,
`operation`, `operation_index`, `fields`, `occurred_at` and `payload`. `error.payload` is an
optional `SENSITIVE` `BYTES` value: the bytes a transport payload's codec refused (the value that
failed, for a payload read value by value), those of a payload its `RATE LIMIT` refused, or the body
of an HTTP poll's answer its `ON RESPONSE` arms refuse or cannot read, which only an ingestor's own
arms receive, and null otherwise.

The `SET` of a `SEND TO` sets every required field of the error relay's schema, and a statement that
leaves one unset is refused. The first arm, from top to bottom, whose class covers the error and
whose `WHERE` holds handles it, and no other runs. A row whose arm ends normally is acknowledged. A
row whose arm ends with `RETHROW` is not, and neither is a row that no arm handles, which is
reported as `LOG` reports it. A route or a node that writes no arm is valid. The node's own list
and its routes' lists are independent: an error a route's arms rethrow or do not handle never
reaches the node's own arms. An `ALTER` changes a list by position, written directly for the node's
own list and inside `ALTER ROUTE TO <relay>` for a route's:

```plexus,ignore
<error arm change> ::=
    ADD <arm> [AT <n>]
  | DROP ON ERROR <n>
  | REPLACE ON ERROR <n> <arm>
  | SET <arm> ...
  | DROP ON ERROR
```

[Message errors](processors.md#message-errors) defines matching, the scopes an arm reads, every
outcome, [errors before the routes](processors.md#errors-before-the-routes) and
[altering error arms](processors.md#altering-error-arms).

An ingestor's own arms also receive the decode rejection that replaces every payload its codec
refuses, and the rejection of a payload its `RATE LIMIT` refuses. Such a payload is consumed
whatever the arms do, rather than presented again; the arms keep only what they send. See
[Errors Before The Routes](ingestors.md#errors-before-the-routes). The own arms of a polling
`HTTP REQUEST` ingestor also receive the error of each answer its `ON RESPONSE` arms
[refuse](ingestors.md#http-poll-responses) or [cannot read](ingestors.md#http-poll-response-bodies).
A WASM processor's own arms
receive its guest failures, once for each input the guest held; see
[Guest Failures](wasm-processor-guests.md#guest-failures). A failure that names no row, such as an
emitter's batch failure, reaches no arm: it is always reported, and the work it held is refused.

Message errors carry a stable UUIDv7 reference, class, operation, optional operation index, sorted
affected field paths, timestamp, and a non-sensitive message. Error construction can read the
eligible original input, the exact materialized-state snapshot, an all-optional `partial_output`,
and the structured `error` scope. The error route preserves the branch in which the failure
occurred. On flush-based nodes, `SEND TO` records are buffered independently for the owning `TO`
route and branch, then emitted when that route's `FLUSH` interval or maximum batch size fires. They
are not dispatched immediately. An arm that fails while it handles an error is reported, and its row
is not acknowledged; no arm is tried for that second failure. What a node's own arms send does not
belong to a route and is delivered at once, without a route-local `FLUSH` policy.

Plexus names a client's connector in its head, such as `CREATE KAFKA CLIENT` or
`CREATE HTTP CLIENT`. Put the settings every use shares in `CONFIG`. Put settings that apply
to receiving, sending, or querying in the optional `INGESTOR`, `EMITTER`, or `QUERY` block.
An entity reads `CONFIG` and its own block. A client may mount a resource for settings that
read files, such as TLS material.

```plexus,ignore
CREATE [IF NOT EXISTS] <CONNECTOR> CLIENT <name>
  [MOUNT <resource> VERSION <n>|LATEST]
  CONFIG { <key> = <value> [, ...] }
  [INGESTOR { <key> = <value> [, ...] }]
  [EMITTER { <key> = <value> [, ...] }]
  [QUERY { <key> = <value> [, ...] }];
```

Nervix-owned setting names that are Plexus words are written without quotes in exact lower case
(for example `endpoint = 'https://api.example.com'`, `timeout_ms = 5000`). Driver-owned
properties, delegated driver namespaces (every `KAFKA` key; `s3.*`, `client.*`, `gcs.*`,
`adls.*`, `header.*`), `HTTP` `'secret.<name>'` keys, and non-word keys (`'oauth2-server-uri'`)
stay quoted. Writing an unknown name, another letter case, a key in the wrong block, a repeated
unquoted name, or a disallowed quoted key (including a quoted Nervix key) is a syntax error at
that key. Write each value in a form its setting accepts. See [Names inside option
blocks](architecture.md#names-inside-option-blocks) for the rule shared with codecs and emitters.

A Kafka client can give an ingestor a fetch size and an emitter a queue limit while both use
the same broker address and reply size limit.

```plexus
CREATE KAFKA CLIENT kafka_main
  CONFIG { 'bootstrap.servers' = 'localhost:9092', 'receive.message.max.bytes' = '100000000' }
  INGESTOR { 'fetch.max.bytes' = '10485760' }
  EMITTER { 'queue.buffering.max.kbytes' = '1024' };
```

The [client key reference](connector-capabilities.md#clients) shows each key's block
and readers. Nervix refuses misplaced keys and refuses a binding whose client configuration is
missing a required key or supplies a key the entity cannot read. Only a connector that declares
query settings accepts `QUERY`. A driver property in a connector's declared pass-through
namespace goes to the driver for the block that contains it.

`POSTGRES`, `MYSQL`, `MONGODB`, and `REDIS` clients require `POOL SIZE MIN <n> MAX <n>` after the
name and before the optional mount. See [Database Client Connection Pools](database-client-pools.md).
`HTTP` and `CLICKHOUSE` clients accept `MAX REQUESTS <n>` in that position to limit simultaneous
requests per node. A [BigQuery client](emitters.md#bigquery), an
[Elasticsearch client](emitters.md#elasticsearch) or a [Snowflake client](emitters.md#snowflake)
requires that limit and an `EMITTER` configuration block. It also requires a mounted resource for
its credential, except a BigQuery client that [signs in as a Google service
account](emitters.md#signing-in-to-bigquery). See [Limiting active
requests](database-client-pools.md#limiting-active-requests). `DROP CLIENT`, `SHOW CREATE CLIENT`,
and `DESCRIBE CLIENT` address the client's name without a connector in their head;
`ALTER <CONNECTOR> CLIENT` repeats the client's connector. `DESCRIBE CLIENT <name>` reports the
connector and the effective settings by block, marking declared defaults supplied for omitted keys.
`SHOW CREATE CLIENT <name>` preserves the blocks and their authored settings. Both inspection
commands redact confidential values.

### Altering client settings

Use `ALTER <CONNECTOR> CLIENT` to change individual settings in one or more blocks. The statement
repeats the client's connector kind, as `CREATE` does; applying it to a client of another connector
is refused before anything is saved. After `SET`, write the blocks in the same order as in
`CREATE <CONNECTOR> CLIENT`. Include only the blocks you need to change.

```plexus
ALTER KAFKA CLIENT kafka_main SET CONFIG { 'client.id' = 'orders-client' }
  INGESTOR { 'fetch.max.bytes' = '20971520' };
```

Each supplied key replaces its value or adds the entry if the key was absent. The client keeps every
other setting, along with its connector, name, labels, resource mount, pool bounds and request limit. Write each
key at most once in the settings any single use receives. Nervix checks the resulting configuration
and the entities that already use it before saving. A rejected change leaves the stored client
definition in effect.

Use `SET MAX REQUESTS` to set a new positive request limit for a named `HTTP`, `CLICKHOUSE`,
`BIGQUERY`, `ELASTICSEARCH` or `SNOWFLAKE` client.

```plexus
ALTER HTTP CLIENT partner SET MAX REQUESTS 4;
```

A committed alteration of a running client's settings follows the
[configuration change lifecycle](control-plane.md#alter-lock-and-quiesce-classification).

WebSocket clients and endpoints may also reference a signaling protocol:

```plexus,ignore
CREATE [IF NOT EXISTS] SIGNALING PROTOCOL <name>
  FORMAT JSON | YAML | TOML | XML | CBOR | RAW
       | PROTOBUF USING RESOURCE <resource> VERSION <n> | LATEST
         CONFIG { file = '<path.proto>', include = '.' }
         SEND MESSAGE '<message_type>' WAIT MESSAGE '<message_type>'
  ON CONNECT
  ( SEND JAQ '<program>'[, '<program>'...]
  | WAIT JAQ '<matcher>'[, '<matcher>'...]
  | WAIT JAQ '<matcher>' [CAPTURE '<program>'] [ACCEPT DATA] )+
  [FAIL JAQ '<matcher>'[, '<matcher>'...]]
  TIMEOUT <duration>;

CREATE [IF NOT EXISTS] WEBSOCKETS CLIENT <name>
  WITH SIGNALING PROTOCOL <name>
  CONFIG {
    endpoint = 'wss://example.com/ws'
  };
```

Each `SEND JAQ` program must produce exactly one value, which is serialized in the declared format.
Each `WAIT JAQ` matcher is satisfied by any output that is neither `null` nor `false`, so it can
assert the fields that matter and ignore the connection ids and timestamps real services add.
`FAIL JAQ` matchers abort the handshake immediately with the matched value as the reason.

Steps run strictly in written order: a step completes before the next starts, so a request can
depend on an earlier reply. A `WAIT` step completes when every matcher it lists is satisfied, in any
arrival order. `CAPTURE` records values from the matched frame, which every later program reads
through `$state`.

`ACCEPT DATA` says where payload starts flowing to the relay — on `ON CONNECT` for the first frame,
or on the `WAIT` step whose completion proves the peer is streaming. Frames arriving before that are
dropped rather than buffered. A `FAIL JAQ` guard on a step aborts during that step; the optional one
before `ON CONNECT` applies throughout.

Current built-in client transport kinds include:

- `KAFKA`
- `PULSAR`
- `HTTP`
- `SENTRY`
- `OTEL`
- `PROMETHEUS`
- `RABBITMQ`
- `REDIS`
- `MQTT`
- `NATS`
- `ZEROMQ`
- `SYSLOG`
- `SQS`
- `WEBSOCKETS`
- `S3`
- `GCS`
- `AZURE_BLOB`
- `CLICKHOUSE`
- `BIGQUERY`
- `ELASTICSEARCH`
- `POSTGRES`
- `MYSQL`
- `MONGODB`
- `SNOWFLAKE`
- `ICEBERG_REST`

Resource management commands:

```plexus,ignore
CREATE [IF NOT EXISTS] RESOURCE <name>;
UPLOAD RESOURCE <name> VERSION '<local_directory>';
DESCRIBE RESOURCE <name>;
DESCRIBE RESOURCE <name> VERSION <n>;
REBIND RESOURCE <name> TO VERSION <n> | LATEST
  [FOR <kind> <name> [, <kind> <name> ...]];
```

TLS-capable VHOSTs:

```plexus,ignore
CREATE [IF NOT EXISTS] VHOST <name> <hostname>, ...
  [WITH TLS <resource> VERSION <n> | LATEST];
```

A hostname belongs to the one domain whose VHOST serves it: a VHOST that names a hostname a VHOST of
another domain serves is refused until that VHOST is dropped. See
[Ingestors](./ingestors.md#http-endpoint-and-websockets-endpoint).

Every resource binding names its version: `WITH TLS` on a VHOST, `USING RESOURCE` on a protobuf
codec, protobuf signaling protocol, inferencer, or WASM processor, `FROM RESOURCE` on a hash map,
and `MOUNT` on a client. `VERSION <n>` binds that completed version. `VERSION LATEST` binds the
highest completed version when the statement is applied, and the stored model keeps that number,
so a later upload never moves the binding. See [Versioning](resources.md#versioning).

`REBIND RESOURCE` atomically moves all current usages, or an exact kind-qualified `FOR` selection,
to one completed version. The resource itself is unchanged. Every selected replacement validates
before any model is written; a no-op selection succeeds without a write. Resource descriptions
list all bound usages, while a version-qualified description lists only usages pinned there.

Backup and restore commands, which read and write archive files on the client's machine:

```plexus,ignore
BACKUP CLUSTER TO '<file>' [WITHOUT RESOURCES] [WITHOUT STATE | WITHOUT PAUSE | TIMEOUT <duration>];
BACKUP DOMAIN [<name>] TO '<file>' [WITHOUT RESOURCES] [WITHOUT STATE | WITHOUT PAUSE | TIMEOUT <duration>];
DESCRIBE BACKUP '<file>' [FORMAT TEXT | JSON];
RESTORE CLUSTER FROM '<file>' [RESUME] [ON EXISTING USER FAIL | SKIP | REPLACE] [DRY RUN] [WITHOUT STATE | WITHOUT SOURCE OFFSETS];
RESTORE DOMAIN <name> [AS <new_name>] FROM '<file>' [RESUME] [DRY RUN] [WITHOUT STATE | WITHOUT SOURCE OFFSETS];
```

`BACKUP` is admitted and run by the leader like other persistent commands, and the client
downloads the archive it assembles. `DESCRIBE BACKUP` runs in `nervix-cli` without a server.
`RESTORE` streams the archive to the leader, which verifies and plans the whole restore before it
changes anything, and then recreates the users, the domains stopped, their resource versions under
their archived numbers, their models, and their compatible runtime checkpoints, including
materialized relay rows. `RESUME` makes a complete restored domain running at its archived start
generation and clock mapping. A normal `START` advances that generation and clears materialized
state. A normal backup
quiesces each running domain for the state cut. See [Backup And Restore](backup-and-restore.md).

Session-only commands:

```plexus,ignore
CREATE SUBSCRIPTION <name> TO <relay> [BLOCKING|DROPPING] [BATCH SAMPLE RATE <rate>] [WHERE ...];
DELETE SUBSCRIPTION <name>;
DESCRIBE RELAY <relay> WHERE (...);
DESCRIBE INGESTOR <ingestor>;
DESCRIBE JUNCTION <junction>;
DESCRIBE DEDUPLICATOR <deduplicator>;
DESCRIBE REORDERER <reorderer>;
DESCRIBE WINDOW PROCESSOR <window_processor>;
DESCRIBE INFERENCER <inferencer>;
DESCRIBE HASH MAP <hash_map>;
DESCRIBE PLACEMENT <placement>;
DESCRIBE RELOCATION <selection> ONTO NODE <node_id>
  FOLLOW PREFERENCES | IGNORE PREFERENCES
  [FOR <kind> <name> FOLLOW PREFERENCES | IGNORE PREFERENCES ...];
DESCRIBE DOMAIN;
LOOKUP <hash_map> KEY '<key>';
ATTACH DOMAIN CLOCK;
DETACH DOMAIN CLOCK;
```

Show commands:

```plexus,ignore
SHOW CREATE <kind> <name>;
SHOW CREATE PARAMETRIZER by_tenant;
SHOW PLACEMENTS;
SHOW RELAY <name> MATERIALIZED STATE <table> [<state table clauses>];
SHOW DEDUPLICATOR <name> STATE <table> [<state table clauses>];
SHOW REORDERER <name> STATE <table> [<state table clauses>];
SHOW CORRELATOR <name> STATE <table> [<state table clauses>];
SHOW WINDOW PROCESSOR <name> STATE <table> [<state table clauses>];
SHOW INFERENCER <name> STATE <table> [<state table clauses>];
SHOW WASM PROCESSOR <name> STATE <table> [<state table clauses>];
SHOW CLUSTER STATUS;
SHOW NODES [WHERE <expression>] [FORMAT TEXT | JSON];
DESCRIBE CLUSTER;
DESCRIBE LICENSE;
ROTATE CONTINUATION SECRET;
DROP NODE <node_id>;
CORDON NODE <node_id>;
UNCORDON NODE <node_id>;
DRAIN NODE <node_id>;
RELOCATE <selection> ONTO NODE <node_id>
  FOLLOW PREFERENCES | IGNORE PREFERENCES
  [FOR <kind> <name> FOLLOW PREFERENCES | IGNORE PREFERENCES ...];
```

`<state table clauses>` are, in this order, an optional `WHERE <condition>` over `partition`,
`branch.<field>`, `state.<column>` and the key a table's rows carry (`ordering_key.<field>` on a
reorderer's `pending` table, `correlation_key.<field>` on a correlator's `left` and `right` tables),
an optional `LIMIT <n> [AFTER '<continuation>']` and an
optional `FORMAT TEXT | JSON`. Every state read (including `SHOW WASM PROCESSOR <name> STATE <table>`,
for `header` and guest-declared tables) uses `<state table clauses>` and returns one typed
`StateTablePage` envelope; see
[Inspect Materialized State](relay.md#inspect-materialized-state) for the clauses and
[State Tables](state-inspection.md) for how a read is answered. The rows of a table come in one
[fixed order](state-inspection.md#the-order-of-a-read), so a read goes on where its last reply
ended, whatever changed in the state since. The continuation a read returns
is sealed with a secret only the cluster keeps, so a client passes it back without reading or
changing it. `ROTATE CONTINUATION SECRET;` replaces that secret on every node without a selected
domain, outside domain transactions; continuations issued before it are refused as
`stale_continuation`, and new reads page normally (see
[Continuations](state-inspection.md#continuations)).

A relocation `<selection>` is a kind-qualified list, `<kind> <name>[, ...]`, or a directed corridor,
`FROM <kind> <name>[, ...] TO <kind> <name>[, ...]`.

State statements, which change rows a running graph keeps:

```plexus,ignore
DELETE DEDUPLICATOR <name> STATE keys [WHERE <condition>] [CANCEL AFTER <duration>];
DELETE RELAY <name> MATERIALIZED STATE record [WHERE <condition>] [CANCEL AFTER <duration>];
DELETE INFERENCER <name> STATE state [WHERE <condition>] [CANCEL AFTER <duration>];
DELETE WASM PROCESSOR <name> STATE <table> [WHERE <condition>] [CANCEL AFTER <duration>];
UPDATE RELAY <name> MATERIALIZED STATE record SET <field> = <expression>[, ...]
  [WHERE <condition>] [CANCEL AFTER <duration>];
UPDATE INFERENCER <name> STATE state SET <field> = <expression>[, ...]
  [WHERE <condition>] [CANCEL AFTER <duration>];
UPDATE WASM PROCESSOR <name> STATE <table> SET <field> = <expression>[, ...]
  [WHERE <condition>] [CANCEL AFTER <duration>];
```

The condition is that of `<state table clauses>`, so a `SHOW` with the same condition lists beforehand
the rows a statement will change, and without `WHERE` it changes every row of every branch. An
expression of a `SET` list reads `state.<field>`, `branch.<field>` and constants, and an updated record
keeps its timestamp. The graph keeps running, and the reply reports each partition by itself. `CANCEL
AFTER <duration>` ends the statement early and leaves the work it did in place. The statement runs on
any node and outside a transaction, and a state table refuses a statement it does not accept.
See [Delete Remembered Keys](processors.md#delete-remembered-keys), [Delete And Update Carried
Inference State](processors.md#delete-and-update-carried-inference-state), [Delete Materialized
Records](relay.md#delete-materialized-records), [Correct A Materialized
Record](relay.md#correct-a-materialized-record), [WASM Processor
Guests](wasm-processor-guests.md#state-tables) and [Changing
State](state-inspection.md#changing-state).

For a wire schema, `<kind>` is the exact multi-word kind: `WIRE JSON SCHEMA`, `WIRE CBOR SCHEMA`,
or `WIRE AVRO SCHEMA`. The same exact kind is required by `DROP`.

Drop statements:

```plexus,ignore
DROP <kind> <name>;
DROP WINDOW PROCESSOR counted;
DROP HASH MAP zip_codes;
```

`DROP` removes one entity of the selected domain. `<kind>` is the kind phrase of the entity's
`CREATE` head without its connector, as one item: `SCHEMA`, `PARAMETRIZER`, `WIRE JSON SCHEMA`,
`WIRE CBOR SCHEMA`, `WIRE AVRO SCHEMA`, `CODEC`, `CLIENT`, `VHOST`, `ENDPOINT`,
`SIGNALING PROTOCOL`, `GENERATOR`, `INGESTOR`, `REINGESTOR`, `REORDERER`, `INFERENCER`,
`WASM PROCESSOR`, `RELAY`, `HASH MAP`, `JUNCTION`, `DEDUPLICATOR`, `CORRELATOR`,
`WINDOW PROCESSOR`, `EMITTER`, `PLACEMENT` or `UDF`. A drop that would leave a reference behind is
refused: a relay a processor still reads, a parametrizer a relay or route still names, a signaling
protocol an endpoint still binds or a hash map an expression still reads. The refusal names every
remaining user. Inside a transaction the reference counts only if the whole model run leaves it
behind, so an entity may be dropped before or after the statements that release it.

A drop is a hard operation: it waits for nothing and takes no clause. Every node that runs the
entity first disconnects it from the relays it reads, so no further message reaches it and the
relays' other consumers keep their pace, then destroys it at once with everything it holds: records
an emitter buffered, retried or staged, rows a reorderer holds, records a correlator holds for a
partner, `REQUIRED WAIT` messages, payloads an ingestor retained, and messages a relay or a
processor took in and had not passed on. The entity's share of each such message is released as
done, as it is for a message that arrives after the drop: a source whose message the relay's other
consumers delivered hears it acknowledged, and no error record is written. That covers the batch an
emitter or a reingestor is working on: its wait for required state, for one of its programs to run
or for one of its error arms ends at the drop, and each message of the batch that has no outcome yet
is released and counted like the rest. A processor's branch that
is running a batch, a tick or a flush when the drop arrives throws that work away where it waits,
without finishing it: whatever the work already passed on stays passed on, as does a window's
confirmation of each row it already admitted, and the processor's share of each other message the
work was handling, the batch's own and any row the work had taken out of what the branch holds, is
refused rather than released, so a source that redelivers sends that message again and the relay's
other consumers may receive it twice. A branch reads the state a `REQUIRED WAIT` message waits for
again from time to time, and the message still waits while it does: a drop that arrives then
releases and counts it like every other waiting message. The entity's stored state is removed on
every node, a node that applies the drop later included, so an entity created later under the same
name starts empty. Parametrizers, signaling protocols and the other kinds that run nowhere by
themselves remove no runtime.

A model run that only drops entities pauses, drains and rebuilds nothing, and every other entity
keeps running (see [Transaction Quiescence And Impact
Inspection](transaction-quiescence.md)). When the same run also changes an entity in a way that
pauses it or its domain, an entity it drops inside that pause is drained with the pause first and
then destroyed as above.

The answer reports, for every dropped entity that runs on nodes, what the nodes discarded, summed
by kind, and that its state was removed, such as `emitter 'published' discarded undelivered
records (2), state removed` or `deduplicator 'dedup_txns' discarded nothing, state removed`. A
window confirmed its rows as it admitted them, so its rows are state and a dropped window reports
`window_processor 'latency_windows' discarded nothing, state removed`. The messages of work a
processor's branch threw away are refused, not discarded, so the answer does not count them. A node
that did not report in time, has left, or restarted after the drop is named as not reporting. The
command's outcome carries the same facts as a typed [drop
report](client-session-protocol.md#drop-and-stop-reports), so a program reads what was discarded
without reading the answer's text. A model run that drops an entity and creates it again leaves it
as it was or changes it and does not drop it, so its answer reports nothing for that entity.

`ACTIVATE LICENSE PERSISTENT WITH KEY '<credential>';` and
`ACTIVATE LICENSE EPHEMERAL WITH KEY '<credential>';` activate a cluster on its leader without
a selected domain. `REFRESH LICENSE;` requests a current signed decision.
`ROTATE LICENSE CLUSTER KEY;` replaces the signing key while preserving identity and deadlines.
`RELEASE LICENSE;` commits release locally, with background service confirmation and retained
grant deadlines. These statements are cluster scoped and run outside domain transactions.
`DESCRIBE LICENSE` reports the cluster's effective licensing policy and the state of every
capability.
It takes no name and works on every node without a selected domain. The embedded free policy
disables every capability, and licensing never limits nodes or domains. See
[Licensing](licensing.md) for what a license adds and
[Cluster Licensing](node-settings.md#cluster-licensing) for its fields.

`SHOW NODES` inspects the cluster's node records from any node, including a follower, without a
selected domain. Add `WHERE` to preview which records match a selector. See
[Selecting Nodes](placement.md#selecting-nodes) for the results and
[Node Selectors](filter-map-functions.md#node-selectors) for the expression scope.

`DESCRIBE CLUSTER` shows the prerequisites every live node brings to the cluster, as the node the
session is on sees them. It takes no name and needs neither a selected domain nor the leader: any
node answers it.

```plexus
DESCRIBE CLUSTER;
```

The answer names the leader, or `none`, then the cluster's
[permanent identity](node-settings.md#permanent-cluster-identity) once it is committed, and the
nodes whose Raft heartbeat, gossip interval or clock-skew tolerance differs from the leader's:
`none` when every node agrees, and `unknown, no leader record is published` while the node knows
no leader or no record the leader published. Each live node's newest run follows in node name
order, with its incarnation and its committed capacity claim: the capability line, ending with its
[control-plane, session and client-link capabilities](node-settings.md#control-plane-and-session-capabilities),
then its interconnect, membership, DNS, database and consensus capacities, or what the claim awaits. A
node whose run is [recorded lost](interconnect.md#judging-a-run-lost) shows that beneath its
incarnation, departed or not, with the lost run, since when and the leader term that recorded it, such
as `lost: incarnation 7 since 2026-11-08T12:00:00Z (leader term 5)`. A node
that publishes its running cluster parameters shows its interconnect liveness timings next, and
every prerequisite follows in the order nodes compare them. A timing that differs from the leader's
carries the leader's value beside it, and a node that has not published a record this node can
read shows `prerequisites: not published`. The node's committed
[node record](node-settings.md#the-node-record) follows: the revision that committed it, the
[memories](node-settings.md#physical-memory) of its server, its detected properties and its tags, or
`record: not announced`. Beneath its incarnation, each live node also shows what its graphs hold and
[how much room its server has](sizing.md#how-much-room-a-server-has) for more, as the node reads it
when the command asks:

```text
leader: node-1
cluster uid: 72f3a93e-64f0-40a5-b95d-790c8a738fee
cluster key: <key thumbprint>
cluster created: 2026-11-08T12:00:00Z
timing drift: node-2
node: node-1 (leader)
  incarnation: 3
  held memory: total=0 ingest=0 buffers=0 relays=0 waiting_for_room=0 deliveries=0 emitters=0 generators=0 state=0 sessions=0 runs=0 guests=0 branches=0
  memory room: 9620726742 limited by data
    read: incarnation 3 at 2026-12-27T18:08:58.153Z
    data: room=9620726742 limit=9620726742 (counted by Nervix)
    available RAM: room=52613349376 (reported by the operating system)
    control group "/": room=16642998272 limit=17179869184 used=805306368 file-cache=268435456 (reported by cgroup v2)
  capabilities: committed node-1#3 node-cpu-count=8 memory-bytes=17179869184 database-volume-bytes=536870912000 relay-batch-bytes=33554432 relay-decoded-bytes=33554432 bulk-chunk-bytes=65536 bulk-window-bytes=1048576 vm-inline-row-limit=1024 vm-regex-search-cache-bytes=2097152 vm-dynamic-pattern-cache-capacity=64 vm-pattern-sets-per-batch=64 wasm-stack-bytes=524288 wasm-memory-reservation-bytes=4294967296 wasm-memory-guard-bytes=33554432 wasm-memory-growth-reservation-bytes=2147483648 wasm-parallel-compilation=false udf-watchdog=5s connector-retry-multiplier=2 connector-retry-jitter-percent=0 syslog-intake-queue-capacity=64 syslog-read-chunk-bytes=8192 listeners=ListenerBounds { max_connections: 1024, buffer_bytes: 417792, header_bytes: 16384, header_timeout: 30s, tls_timeout: 10s, idle_timeout: 60s, accept_retry_delay: 100ms, http_keepalive: true, http_body_bytes: 33554432, http_body_copy_bytes: 65536, http_body_timeout: 30s, http_refusal_drain_timeout: 5s, grpc_header_bytes: 16384, grpc_concurrency: 128, grpc_request_timeout: 120s, grpc_max_streams: 256, grpc_keepalive_interval: 30s, grpc_keepalive_timeout: 20s, tcp_keepalive_time: 60s, tcp_keepalive_interval: 10s, tcp_keepalive_retries: 3 } <control-plane, session and client-link capabilities as name=value pairs>
  interconnect: handshakes=32 queue=1024 stream-window=65536 connection-window=262144 setup=5s request=10s progress=5s backoff=200ms max-backoff=5s jitter-permille=0
  membership: gossip-receive-queue-capacity=1024 gossip-tombstone-grace-period=1m
  dns: cache-entries=4096 positive-max-ttl=1h negative-max-ttl=30s hook-budget=30s families=dual-stack trust-negative=true concurrent-lookups=64
  node database: cache-bytes=33554432 journal-bytes=536870912 workers=4 max-open-files=900
  raft database: cache-bytes=33554432 journal-bytes=536870912 workers=4 max-open-files=900
  consensus events: capacity=256
  consensus: append-batch-entries=256 outstanding-append-batches=16 outstanding-append-bytes=16777216 append-idle-bound=5s snapshot-transfer-timeout=30s membership-mutation-timeout=10s retention-admission-timeout=30s purge-batch-entries=1 api-channel-capacity=65536 notification-channel-capacity=65536 state-machine-channel-capacity=1024 api-batch-capacity=4096 snapshot-chunk-bytes=65536 replication-backoff=200ms replication-backoff-maximum=1s membership-step-down-delay=150ms replication-lag-threshold=20000
  interconnect liveness: ping-interval=5s ping-timeout=2s 500ms probe-timeout=1s
  cluster identity: production
  trust root: <64 hexadecimal digits>
  wire contract: <64 hexadecimal digits>
  largest command: 1MiB
  largest management event: 68KiB
  durability promise: fsync every append
  raft-heartbeat-interval: 250ms
  gossip-interval: 500ms
  clock-skew-tolerance: 500ms
  record: revision 41 (incarnation 3)
  physical memory:
    host: 67419930624
  properties:
    architecture: x86_64
    cpu.model: AMD EPYC 7763 64-Core Processor
    gpu.count: 0 (undetected: the library that reports it did not load)
    gpu.models: none
    gpu.memory: none
    gpu.driver: undetected (the library that reports it did not load)
    onnx.version: 1.30.0
    onnx.providers: CPUExecutionProvider
    onnx.cuda: false (the loaded ONNX Runtime has no CUDA execution provider)
    cuda.available: false
  tags:
    pool=cpu
    zone=eu
node: node-2
  incarnation: 7
  held memory: total=0 ingest=0 buffers=0 relays=0 waiting_for_room=0 deliveries=0 emitters=0 generators=0 state=0 sessions=0 runs=0 guests=0 branches=0
  memory room: 9620726742 limited by data
    read: incarnation 7 at 2026-12-27T18:08:58.161Z
    data: room=9620726742 limit=9620726742 (counted by Nervix)
    available RAM: room=51539607552 (reported by the operating system)
    control group "/": room=16911433728 limit=17179869184 used=536870912 file-cache=268435456 (reported by cgroup v2)
  capabilities: awaiting committed claim
  cluster identity: production
  trust root: <64 hexadecimal digits>
  wire contract: <64 hexadecimal digits>
  largest command: 1MiB
  largest management event: 68KiB
  durability promise: fsync every append
  raft-heartbeat-interval: 400ms, the leader's 250ms
  gossip-interval: 500ms
  clock-skew-tolerance: 500ms
  record: not announced
```

Two nodes run together only while every value but the timings is equal and each timing stays
within a factor of two of the other's. [Node Settings](node-settings.md#prerequisites-at-join)
describes what a node outside that bound does, and the `nervix_cluster_timing_drift_nodes` metric
counts the drifting nodes.

General notes:

- keywords are case-insensitive
- autocomplete is derived from the parser surface
- client `CONFIG`, `INGESTOR`, `EMITTER`, and `QUERY` blocks write Nervix-owned Plexus-word keys without quotes in exact lower case, while driver-owned keys, delegated driver namespaces, `HTTP` `'secret.<name>'` keys, and non-word keys stay quoted; [Connector Capabilities](connector-capabilities.md#clients) generates every current key, written form, type, owner and confidentiality rule. Unknown, wrong-case, misplaced-block, repeated unquoted, and disallowed quoted keys are syntax errors at the key; CREATE and ALTER also validate values before storage, including network-free driver parsing; public inspection masks secrets while complete configuration remains available to backup serialization
- native schema fields may use the `SENSITIVE` modifier; session subscription output masks those values as `<masked>`, while emitters may send sensitive values to their configured external emitter
- `CREATE SUBSCRIPTION` and `DELETE SUBSCRIPTION` are not persisted in the registry
- `ATTACH DOMAIN CLOCK` and `DETACH DOMAIN CLOCK` follow and stop following the active domain's
  clock for the session alone and are not persisted either; see
  [Domain Clock Attachment](sessions.md#domain-clock-attachment)
- session subscription names are unique within a connected session; one session may subscribe to relays from multiple domains, and `DELETE SUBSCRIPTION` uses the name rather than repeating subscription parameters
- every `RELAY` is scheduled with one owner, or with one owner per partition when its parametrizer
  declares `PARTITIONS <n>` of more than one. Every batch enters the relay on its owner, which alone
  reports the relay's metrics and serves its subscriptions for the keys it owns
- relay `CAPACITY` is how many batches each branch can hold in the relay, one when it is left out,
  on the owner and on each other node that runs consumers of the relay. Beside them, one batch of
  the branch can be on its way from each producer node to the owner and one from the owner to each
  other node that reads the relay
- materialized state adds scheduler-selected state replicas to the relay rather than a separate
  runtime-node kind; ordinary relays report no replicas
- ingestors and reingestors construct branch keys, and the parametrizer partition applies branch TTL
  and `MAX BRANCHES` once for every relay of its branches, each partition on its own keys within its
  share; relays follow its decisions
- `DESCRIBE INGESTOR` exposes runtime-facing ingestor state, including memory-backpressure state and committed Kafka `OFFSET BY DOMAIN` partition assignment
