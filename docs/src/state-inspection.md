# State Tables

*Plexus, the Nervix graph definition language.*

A running graph holds state: the latest row of every branch of a materialized relay, the keys a
deduplicator remembers, the rows a window retains, the rows a reorderer holds back, the records a
correlator waits to match, the named state an inferencer carries and the tables a WASM guest
declares beside its saves. Every stateful graph node exposes its runtime state as named tables. One
family of Plexus statements, `SHOW <kind> <name> [MATERIALIZED] STATE <table>`, reads a table while
the graph runs, returning one typed `StateInspection` value carrying a flat `StateTablePage`.
A second family changes rows of tables that accept changes, while the graph keeps running: `DELETE
<kind> <name> [MATERIALIZED] STATE <table>` removes them, and `UPDATE <kind> <name> [MATERIALIZED]
STATE <table> SET ...` corrects them. [Changing State](#changing-state) describes both.

The central rule is that a read is answered by the owner of the state, from what the owner has
already published or holds at a batch boundary (or, for a WASM guest, from a scratch instance
restored from the branch's newest save), within bounds the owner enforces before anything crosses
the network, and that reading never changes the state it reads. The rows of a state table come in
one fixed order: by partition, then by the values of the branch key, then in the order their kind
gives them. One reply holds as many of them as its bounds and its time allow, and its continuation
is a sealed pointer to the last position by its values. The next reply goes on from that position in
the state as it is then, so a state too large for one reply is read to its end while the node keeps
changing it.

This chapter describes the architecture end to end and owns the contract every state table shares
for both reading and changing state.
Each surface keeps its own detail: [Runtime Nodes](./processors.md) and
[Relay](./relay.md#inspect-materialized-state) own the statements and the rows of each kind, [Client
Session Protocol](./client-session-protocol.md#state-inspection-envelope) owns the wire tables,
[Cluster Interconnect](./interconnect.md#state-table-page-operation) owns the page, change and count
operations between nodes, [Branch-Owned Runtime](./branch-owned-runtime.md#the-branch-table) owns
the branch table a statement walks, [Data-Plane
Concurrency](./data-plane-concurrency.md#state-table-reads) owns how an owner reads and changes
state beside the work that processes records, [Node
Settings](./node-settings.md#state-inspection-capabilities) owns the bounds, [WASM Processor
Guests](./wasm-processor-guests.md#state-tables) owns the guest's table declaration, scan and
change exports and [WASM State And Recovery](./wasm-state.md#observability) the guest-state facts.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | State inspection models | Complete counts for `DESCRIBE`, flat state-table column scopes (`Partition`, `Branch`, `State`, `OrderingKey`, `CorrelationKey`), the positions of a state table (its lane, a branch by the order of its key's values, and a row in the order of its kind, including an opaque WASM guest position up to 1,024 bytes), the read origin and its `live` or `stored` stage, the typed refusal reasons (including `unknown_table`, `unknown_column`, `invalid_condition` with optional detail), per-branch WASM scan failures (`StateTableBranchFailureReason`), the built-in section/table identities of every processor kind, WASM guest table schemas (`WasmStateTableSchema`), the key catalog a materialized relay's counts compare while keys move, and the three inspection capabilities' setting definitions. |
| Language | Plexus | The `SHOW`, `DELETE`, and `UPDATE ... STATE` heads and the clauses they share: required `<table>`, optional `WHERE <condition>`, `LIMIT` with its `AFTER` continuation and `FORMAT TEXT | FORMAT JSON` for reads, and `SET` and `CANCEL AFTER` for changes across every stateful kind (including `WASM PROCESSOR`). |
| Engines and infrastructure | The VM frontend and runtime | Lowering `WHERE <condition>` under the state-table scope policy (`partition: U32`, `branch.<field>`, `state.<column>`, `ordering_key.<field>`, `correlation_key.<field>`) with Rust-style numeric literal type inference, compiling once before planning, and applying the predicate over the projected Arrow columns of at most 1,024 rows and keys at a time. Lowering a `SET` list over the fields of one row (`state.<column>`, `branch.<field>`), and computing its values over the records of one chunk behind `CpuSemaphore::DataPath`. |
| Engines and infrastructure | The client wire | The `StateInspection` FlatBuffers tables (`StateTablePage` with optional `branch_failures`, `StateInspectionPage`, and `StateInspectionRefused` with optional detail), the `StateChangeReport` tables, the Row sections written straight from Arrow columns by the shared Row encoder, and the text and JSON projections of the same value. |
| Engines and infrastructure | The interconnect | The operations a coordinator asks a unit's owner with: one bounded page of a state table for every kind that has one, the WASM state-table page and description operations, state-change page runs, and the counts and key catalogs of `DESCRIBE`. |
| Engines and infrastructure | The continuation codec | The canonical encoding of a read's `StateInspectionCursor` and the sealing that binds it to its read: the key each node derives from the cluster's continuation secret, the sealed token's layout, and opening a token only for the read it was sealed for. |
| Engines and infrastructure | Consensus | The cluster's continuation secret: 256 random bits replicated to every node, installed when the cluster is first formed and replaced by `ROTATE CONTINUATION SECRET`. |
| Engines and infrastructure | The WASM host and the guest protocol | Reading and validating a guest's fixed `StateTablesDeclaration` via `nervix_state_tables` before commit, scanning one branch's newest save in memory on a scratch instance through `nervix_scan_state_table` (`StateScanRequest` / `StateScanReply`), and applying matched row deletions and updates on the live branch instance between callbacks through `nervix_delete_state_rows` and `nervix_update_state_rows`. |
| Vocabulary | The state declaration | For every kind of graph node, each state it keeps, whether the node's work built it or its rows are messages that wait to be sent, the tables it is read as, and the changes each table accepts. |
| Decisions | The target and the turns of a change | Which units a statement concerns, whether a later schedule still holds the target it was planned for, and the order in which units take their turns while branches move between partitions. |
| Data plane | The owners of the state | Answering a bounded read: walking the branches of one unit in key order through its partition's branch table, judging the condition, and listing one branch's rows from the materialized relay state, the deduplicator, window and inferencer generations a branch publishes, the reorderer and correlator branch tasks, or a WASM processor's `header` facts and scratch-instance guest table scans. Changing the rows of one page of a unit's branches, each branch by the task that keeps its rows (including live-instance WASM guest delete/update exports between callbacks), and computing the values a `SET` list gives them beforehand. |
| Control plane | The inspection coordinator | Planning a read against one committed schedule, turning its condition into the keys it can select, the order in which units are asked and what each may take of the reply, which copy of a moving branch counts, issuing and checking continuations, assembling the reply, and the `DESCRIBE` counts of stateful entities. The licensing policy answers `DESCRIBE LICENSE` and the leader answers `SHOW OPERATIONS` on the same envelope. |
| Control plane | The change coordinator | One statement that changes a table: checking it before any effect, following each unit to the node that runs it, ending it early, and the report of what each partition did. |
| Edges | The session service and the clients | Encoding the whole reply under the session's limits, the Rust client and the host bindings that keep the typed envelopes (`StateInspection` and `StateChangeReport`), the CLI's standalone JSON mode, and the web console, which shows the text projection. |

## The Statement Family

```text
SHOW RELAY <relay> MATERIALIZED STATE <table> <table_clauses>
SHOW DEDUPLICATOR <deduplicator> STATE <table> <table_clauses>
SHOW REORDERER <reorderer> STATE <table> <table_clauses>
SHOW CORRELATOR <correlator> STATE <table> <table_clauses>
SHOW WINDOW PROCESSOR <window_processor> STATE <table> <table_clauses>
SHOW INFERENCER <inferencer> STATE <table> <table_clauses>
SHOW WASM PROCESSOR <wasm_processor> STATE <table> <table_clauses>

<table_clauses> :=
  [ WHERE <condition> ]
  [ LIMIT <n> [ AFTER '<continuation>' ] ]
  [ FORMAT TEXT | FORMAT JSON ]
```

The head names the inspected entity by its Model kind, as every addressing statement does; a relay
adds `MATERIALIZED` because materialized state is the one state a relay has. Every statement
requires the table name (even for a kind with one table), accepts an optional `WHERE` condition,
and returns one flat `StateTablePage`. Completion offers the tables of the named kind (including
`header` plus the tables declared by the bound module for a WASM processor) and the `WHERE` scopes
(`partition`, `branch.`, `state.`, `ordering_key.` on a reorderer's `pending` table, and
`correlation_key.` on a correlator's `left` and `right` tables). A statement reads the session's
active domain and fails without one. Any node serves it: the node a session is attached to
coordinates the read and asks the owners, so a state read is never forwarded to the leader.
`DESCRIBE LICENSE` returns `StateInspectionPage` on the same envelope for the cluster's licensing
state, and `SHOW OPERATIONS` for its waiting operations, both with no domain and no clauses. The
leader serves `SHOW OPERATIONS`, because it alone knows what a `STOP` waits for and runs every
`SYNC`.

| Statement | State it reads | Tables / sections |
| --- | --- | --- |
| `SHOW RELAY ... MATERIALIZED STATE <table>` | The materialized row of every branch group | `record`: the relay's fields, then the row's low and high ingestion watermarks |
| `SHOW DEDUPLICATOR ... STATE <table>` | The keys each branch remembers | `keys` |
| `SHOW REORDERER ... STATE <table>` | The rows each route of a branch holds back | `pending` |
| `SHOW CORRELATOR ... STATE <table>` | The records each side of a branch waits to match, each with the key it waits under | `left`, `right` |
| `SHOW WINDOW PROCESSOR ... STATE <table>` | The inputs and metadata each branch's window retains | `rows`, `header`, `accumulators` |
| `SHOW INFERENCER ... STATE <table>` | The record of state schema fields each branch carries | `header`; `state`, one row per branch with one typed column per state field |
| `SHOW WASM PROCESSOR ... STATE <table>` | The built-in lifecycle/replication metadata and the state tables the bound WASM guest declares | `header` (built-in read-only metadata) plus every table declared by `nervix_state_tables`; per-branch scan failures appear in `branch_failures` on `StateTablePage` |
| `DESCRIBE LICENSE` | The published licensing policy | `summary`, `capabilities`, `transitions` (`StateInspectionPage`) |
| `SHOW OPERATIONS` | The requests for an operation that still wait, and what each waits for | `operations`, `waits` (`StateInspectionPage`) |

[Runtime Nodes](./processors.md#inspect-remembered-keys) and
[Relay](./relay.md#inspect-materialized-state) define each table's columns, order and meaning, and
[Cluster Licensing](./node-settings.md#cluster-licensing) those of `DESCRIBE LICENSE`, one typed
column per fact. [Ending A Waiting Operation By
Hand](./domains-and-time.md#ending-a-waiting-operation-by-hand) defines those of `SHOW OPERATIONS`.
In its `waits` section, `id` and `node` are optional columns: a row without an `id` counts for every
request of its domain's stop, and a row without a `node` names an entity that no server runs.

### Filtering with WHERE and seeks

A state-table read accepts an optional `WHERE <condition>` lowered as a structured `Expression`
Model against these scopes:

- `partition`: the `U32` execution partition index (parametrized nodes only).
- `branch.<field>`: the branch key fields declared by the node's [parametrizer](./parametrization.md)
  (parametrized nodes only).
- `state.<column>`: the table's columns by the exact names the typed reply carries, including
  disambiguated names when a payload field collides with an appended column such as `seen_at` or
  watermarks.
- `ordering_key.<field>`: on a reorderer's `pending` table, the fields of the key each held row is
  ordered by, under the key schema's declared names, which may equal a `state.` column's name.
  Another table has no such column, so a condition reading one there is refused as
  `unknown_column`.
- `correlation_key.<field>`: on a correlator's `left` and `right` tables, the fields of the key
  each waiting record waits under, under the key schema's declared names, which may equal a
  `state.` column's name. Another table has no such column, so a condition reading one there is
  refused as `unknown_column`.

Unadorned integer and float literals infer their exact width from surrounding context with
compile-time range checking (defaulting to `I64` and `F64` when unconstrained), while typed field
operations remain strictly typed. An unknown table is refused before reading as `unknown_table` with
the kind's offered tables; an unknown column is refused as `unknown_column` with the table's offered
columns; referencing `partition` or `branch.` on an unparametrized node, or any non-boolean or
ill-typed condition, is refused as `invalid_condition`. A `DECIMAL` column compares only with
another `DECIMAL`, of any digits, so a condition that compares one with a number or a string is
ill-typed: write `state.price > PARSE::<DECIMAL<10, 2>>('19.90')`.

The conditions a top-level `AND` joins also say where the read has to look. A partition's branch
table is ordered by the values of the branch key, field by field in the order the parametrizer's key
schema declares them, so the owner seeks the first branch a condition can select and stops after the
last one:

- An equality (`=`) with a constant on the first field of the key, on the first two, and so on, leaves
  only the branches whose keys begin with those values. Ordinary `=` and `!=` compare missing values
  directly (two missing values are equal; one missing value is unequal), and state-table seeks
  extract branch-key equalities and ranges directly from `=` and ordered comparisons. With a key of `(tenant, user_id)`,
  `branch.tenant = 'acme'` examines the branches of `acme` and no other, however many branches the
  partition holds.
- `<`, `<=`, `>`, `>=` or `BETWEEN` on the first field no equality fixes narrows the read to that
  range, as `branch.tenant = 'acme' AND branch.user_id BETWEEN 10 AND 19` does.
- Equalities on every field of the key name one branch. Outside a partition transition they also
  name the one partition of a parametrizer that places its keys itself, and no other owner is asked.
- `partition = <literal>` asks only that partition's owner. While keys move between partitions the
  read visits every partition and judges `partition` by the unit it read a row from.
- Two different values for `partition` or for one field of the key return an empty table without
  asking any owner.

A constant is a literal, a negated literal, or a literal cast to the field's type; a `DATETIME`
field takes a `PARSE` of RFC 3339 text, and a `DECIMAL` field a `PARSE` of a number's text or a
`CAST` of an integer, to a decimal of any digits, as long as the constant converts to it and the
field can hold the number exactly. A condition that begins anywhere else in the key, such as
`branch.user_id = 7` alone, walks the partition in key order. When it reads the key alone, the owner
judges it before it looks a branch's state up. Every other condition is judged over the rows
themselves: the owner projects only the columns `WHERE` references, the VM evaluates the predicate
over at most 1,024 rows at a time, and `LIMIT` counts matching rows, so nothing past the limit is
built or transmitted. A seek leaves out only branches the condition rejects, and the whole condition
is still judged for every row it finds. Reads of a stopped domain's stored state filter identically,
and a read without a condition performs no VM work.

A row matches when the condition is true for it. A row for which the condition is null does not
match, and neither does one on which the condition fails, as `100 / state.reading > 10` does on a
reading of zero. A read leaves such rows out. A change treats the failure differently, because it
cannot tell whether the row was meant: [What A Condition Selects](#what-a-condition-selects).

### Limits and formats

`LIMIT n` bounds the data rows of one reply and must be positive. Without `LIMIT`, a read returns at
most the serving node's `state-inspection-max-rows`, or the session's collection bound when that is
smaller; a larger `n` is refused as `invalid_limit`. A reply can hold fewer rows than its limit, or
none, and still carry a [continuation](#continuations). The default format is text (`FORMAT TEXT`);
`FORMAT JSON` renders one JSON document carrying the same typed `StateTablePage` (including any
per-branch `branch_failures` reported during a WASM guest table scan).

## How A Read Is Answered

A read of a state table passes through the same stages for every kind.

1. **Parse.** The statement becomes its Model, with the table, the condition, the page request and
   the format.
2. **Plan.** The coordinator takes one committed runtime state and the domain's schedule and checks
   the read against them: the entity exists with the inspected kind, it has the table the statement
   reads, its schema and parametrization are resolved, the condition compiles over the table's
   columns, the limit fits the bounds, and a continuation opens under the cluster's continuation
   secret for this very read and belongs to the state the schedule describes now.
3. **Route.** The coordinator reads one partition at a time, in [the order of the
   read](#the-order-of-a-read). A partition's owner is the node the schedule runs its unit on, or
   the coordinator itself for a unit that runs on every node; a unit no live node runs has no owner
   to ask. The coordinator reads a unit it owns itself in place, and asks another owner through a
   page operation that names the domain, the table, the unit, the schema fingerprint, the partition
   epoch and the partition count the read was planned under, the condition, the position to go on
   from, what the reply has left of its rows, bytes and time, and the owner's exact process.
4. **Examine.** The owner checks that it is that process, that it has applied the committed state
   the read was planned by, and that it runs the unit under that schema, epoch and count.
   [When the schedule changes during a reply](#when-the-schedule-changes-during-a-reply) says what
   follows when it does not. It walks the unit's branches in key order, from the position or
   from where [the condition](#filtering-with-where-and-seeks) lets it seek, looks each branch's
   state up when its turn comes, and takes the rows the condition selects until the page is full,
   its time is up or the unit has no further branch. It answers with the rows, where each of them
   stands and how far it came. Selection and limits apply on the owner, so only selected rows cross
   the network.
5. **Assemble.** The coordinator writes the rows as Row frames and asks for the next page, of the
   same partition or of the next one, while the reply has room and time. It issues a continuation
   unless it has come to the end of the last partition.
6. **Reply.** The session service encodes the whole reply under the session's actual limits before
   it queues a byte. A state page that does not fit is replaced by a typed `reply_too_large`
   refusal in the requested format.
7. **Project.** The message is the text or JSON projection of the envelope, written within the
   session's string bound; clients keep the envelope itself.

The serving node's `state-inspection-read-timeout`, counted from when the read began, is the time
one reply may look for rows. A reply whose time is up carries the rows it found, or none, and a
continuation. So a condition that selects few rows of a large state is answered over several replies
when one time limit is too short to look at all of it. A reply that has not brought the read any
further by then [goes on until it has](#deadlines-and-liveness).

A `SHOW WASM PROCESSOR ... STATE <table>` read follows the same unified `StateTablePage` path: it
walks partitions by number and branches in key order, and for each branch either reads the built-in
`header` row (from the branch's published save metadata, replica progress and recovery facts) or
scans a guest-declared table on a scratch instance restored from the branch's newest save in memory,
filtering with the VM and reporting any per-branch scan failure in `branch_failures` on the same
reply.

### The order of a read

The rows of a state table have one order, and every reply follows it:

1. **The partition**, by its number.
2. **The branch**, by the values of its key: field by field in the order the parametrizer's key
   schema declares them, and each field in the order of its type, so `9` stands before `10` and a
   `DECIMAL` of `-0.05` before one of `0.00`. [Branch-Owned
   Runtime](./branch-owned-runtime.md#the-branch-table) owns this order and the table that keeps it.
3. **The row**, in the order its kind gives the rows of one branch.

A row's position is made of the same three parts, and each part is a value: the partition's number,
the key, and what the kind names the row by. A row keeps its position for as long as it exists,
whatever happens to the rows around it, so a position says where to go on also after its own row is
gone. It never counts the rows before it. [Sources by kind](#sources-by-kind) lists what each kind
names its rows by, and [Partition transitions](#partition-transitions) which partition a branch
stands in while the partition count changes.

The partitions of a read are read one after another, never side by side. Within a branch the owner
walks the rows again up to the position, except in a window, whose rows it finds by their sequence
number, and in a deduplicator, where it finds the keys of a time by that time. Nothing is kept for
any of them: neither an index inside a branch nor a list of keys beside the partition's branch
table.

A deduplicator keeps its keys in the order it admitted them, and a key's place in that order changes
as soon as one before it goes. So the page itself brings the keys into the order of their names, one
pass after another. A pass looks at the keys of one time, keeps up to 2,048 of them while it looks,
and leaves what does not fit to the next pass. If the domain was started again at an earlier time,
the times of a branch no longer rise with the order it keeps its keys in, and each pass then looks
at every key of the branch.

### Sources by kind

| Kind | What the owner reads for a branch | Its rows, their order, and what names one of them | Bytes the counts of `DESCRIBE` report |
| --- | --- | --- | --- |
| Materialized relay | The row the relay published last; a stopped domain's stored copy | One `record`, which the branch alone names | The rows' logical payload bytes |
| Deduplicator | The generation the branch published last, without the keys that have expired in domain time | `keys`: the remembered keys, oldest first, which is the order they expire in. Keys first seen at one time, as those of one batch are, stand in the order of a digest of their values. A key is named by that time and that digest | The key values and their `seen_at` timestamps |
| Window processor | The generation the branch published last | `rows`: the retained inputs and aggregate arguments (including `DECIMAL` values in canonical form) by their `sequence`. `header`: one row. `accumulators`: in the order the processor's aggregates are declared | The `MAX STATE SIZE` charge of the retained state |
| Inferencer | The record generation the branch published last | `state` and `header`: one row each | The declared fields' bytes of each branch |
| Reorderer | What the branch task held at the end of its last event | `pending`: route by route, and the rows of a route as they arrived. A row is named by its route and its arrival number, and one held for two routes is two rows | The logical Arrow bytes each route charges against `MAX BATCH SIZE` |
| Correlator | What the branch task held at the end of its last event | `left` and `right`: the pending records of that side as the side took them. A record is named by its number among those the side ever took | The batches the pending records keep alive, each counted once |
| WASM processor | For `header`, the branch's published newest save metadata, replica progress and recovery facts; for a guest-declared table, a scratch instance restored from the branch's newest save in memory scanned through `nervix_scan_state_table` | `header`: one row per branch. Guest-declared tables: rows in the guest's scan order, positioned by the guest's opaque position (up to 1,024 bytes) | The newest saved state bytes per branch (live guest linear memory is reported separately in `DESCRIBE WASM PROCESSOR`) |
| License | The published licensing policy revision and its committed usage | The rows of its three sections, always one complete page without a continuation | The sections' bytes |

Published generations are immutable, so a read of a deduplicator, window, inferencer or
materialized relay never waits for the branch task. A deduplicator, a window processor and an
inferencer publish a branch's state under the branch's key, and a unit that starts restores its
branches one after another. A read of such a unit is refused as `not_ready` until all of them are
restored, because a key it finds nothing for could otherwise be one that is still missing.

The rows a reorderer or correlator holds are owned by their branch task alone, so the read asks the
unit for the branch and the branch for its rows, one branch at a time as the walk comes to it. A
reorderer branch also publishes its rows, for its replicas and for a restart, but at most once per
`--runtime-state-publication-interval`, so a read shows what the task holds and never that copy.
Each route and each side keeps an immutable journal of what it holds, and the task answers at
once, even while a batch of it waits for a worker or for memory, with a snapshot of that journal
taken at the end of its last event; the reader gathers the rows it takes from it on its own task.
The WASM read never touches the instance that processes input.

### Resident memory

The typed `counts.resident_memory` object of a [description](#summaries-in-describe) reports
`private_bytes` and `shared_input_bytes` for the state one execution unit of a deduplicator,
reorderer, correlator, window processor, stateful inferencer or materialized relay keeps. Each
unit's report covers all of its rows or keys and counts a shared Arrow allocation once, even when
rows from several branches or slices refer to it. For an exact reading across all units of one graph
node on a server, use the graph-node metrics.

Private bytes cover state structures and data the step owns. A correlator counts materialized
values read at arrival once while records from that batch still wait. A window owns its entries,
aggregate structures and newly allocated argument columns. An argument that projects an input
column keeps the original allocation alive and reports its backing as shared input. A 64-byte row view can
keep an 8 MiB allocation alive. Every step that holds a view reports the whole 8 MiB, including
when the last step holds it. The server counts the allocation once in its physical total. A
snapshot can keep the allocation in that total after the live steps let go of it.

A completed stop releases the native copies once their final checkpoints are on disk.
A previous owner also releases its checkpointed copies when it no longer serves or replicates
that unit. A reader already holding a copy can finish with it. A stopped relay reads its
saved records and reports zero resident memory when it has no live owner. The original `counts.bytes` keeps the meaning in the table
above. The resident fields are present only for kinds that report this measurement.

### Partition transitions

While the partition count of a parametrizer changes, two partitions can hold a copy of the same
branch: the one that had it before the change, and the one whose input has claimed it since. A read
returns each branch once, from the copy that counts. The claimed copy counts as soon as it is
installed, and the former holder's until then. A row's `partition` is the partition it was read
from.

A reorderer and a correlator hand over none of the rows they hold. Those rows end as the former
holder stops the branch, so from then on neither partition lists them.

A parametrizer that places its keys itself also says where each key belongs now. The read goes
through the new partitions by number. For each of them it asks the former partitions that can still
hold a key of it, then the partition itself, about the same stretch of keys, and puts their answers
together in key order. The holders are asked first: a partition installs a claimed branch before its
holder forgets it, so a branch that moves between the two questions is found by one of them at
least.

A node finds the branches of a unit in its copies of the partitions' branch tables, and a node that
was cut off for a moment can have heard only half of a move. Say `beta` moves from partition 1 to
partition 5, while `node-2`, which has the rows of `beta`, can't reach the node that keeps the table
of partition 5. `node-2` then hears that `beta` left partition 1, and none of its tables names
`beta`. Its copy of partition 1's table [keeps a
note](./data-plane-concurrency.md#partition-transitions-and-key-claims) of such a branch until the
node knows where it went, and a read looks the noted branches up as well. So it finds the rows of
`beta` and waits for nobody. Such a note says nothing about whether the branch goes on. The rows of
one that has ended can therefore still show until its unit has removed them.

A parametrizer that takes its partitions from Kafka or Pulsar learns where a key belongs only when
the external system sends it again. While its keys move, the read is one sequence over all
partitions, in the order of the keys alone. So it is while a parametrizer changes from one of these
two ways of placing its keys to the other. A read that began that way keeps this order after the
change has ended.

Such a system can also have sent one key to two of its partitions, so two former partitions hold a
copy of it and no input has claimed either yet. The copy from the later partition epoch counts. Of
two from the same epoch, the one that is where its external partition belongs under the new count
does, and where both are, the one in the partition with the higher number. Where neither is, nothing
says which copy is the branch. The read is then refused as `not_ready` until input claims the key or
one of the copies expires.

Each of the units asked about one stretch gets an equal part of the reply's bytes and time, so a
reply holds fewer rows than usual while keys move. Each of them also names every branch it comes to,
with or without a row to give, so that the copies can be compared. A page names no more branches
than one message between two nodes holds, also when it stays on its node. A unit that has come to
more branches than that ends its page, and the read goes on behind the last of them. No other list
of keys crosses the network, and a read outside a transition asks one unit for each partition.

### When the schedule changes during a reply

A reply takes time, and meanwhile a unit can move to another node, or a change of the partition
count can end and its former partitions leave. Say partition 1 moves from `node-1` to `node-2` while
a reply through `node-3` reads partition 0. The reply then asks `node-1`, which no longer runs
partition 1. `node-1` names the committed state that says so. `node-3` waits until it has applied
that state too, plans the rest of the reply by it, and goes on from where it stands, on `node-2`.
The reader notices nothing.

The nodes of a cluster learn of a committed state one after another, and put it in place one after
another, so the owner can also be the one that is behind. Say `node-2` is asked for partition 1
before it has taken the partition over. It then has nothing of the partition, or a copy from the
last time it ran it, and answers from neither. It waits until it has applied the state the read was
planned by and runs the partition as that state places it, within the time its page has to wait,
and holds no memory meanwhile. A node that has only just started waits in the same way until it runs
its units again. The functions a condition calls come with the domain, so the owner compiles the
condition once this wait is over.

A page also needs the branch table of its partition. The partition's owner, which can be another
node than the unit's, keeps that table and tells every node that follows it of each decision. A node
that has only just begun to follow it, because the domain started or a unit moved there, would get
the table with the owner's next decision, or when the owner next looks at its followers. While no
branch comes or goes, that can take longer than a page may wait. So the page asks the owner for the
table while it waits.

A node can also show a table that is out of date without knowing it. Say `node-2` was paused while
the branch `beta` began, and then takes over a unit that holds rows of `beta`. The unit goes on with
`beta`, but the node's table does not name it yet, and a page that went by this table would leave
the rows out. The unit therefore [asks the partition's owner](branch-owned-runtime.md) about the
table. Until the owner has said that it is still current, or has sent the present one, no page on
`node-2` lists the branches of that partition. A page that waits for this asks the owner as well.

A relay can also keep a record of a branch that its node's table does not name. Say `node-2` has
lost contact with the partition's owner, and another node brings the relay the first record of
`beta`. The relay keeps the record, and from then on a page on `node-2` waits for the owner in the
same way. And while the partition count changes, a unit can take over a branch that no table on its
node tells of, because the branch began and moved while the node was out of reach. From the moment
the unit asks for the state of that branch, a page waits until the node has [looked for it in every
partition](data-plane-concurrency.md#partition-transitions-and-key-claims) that it can be in.

After the change of the count, the tables of the former partitions no longer count. `node-2` may have
known of `beta` from one of those only. So the first page of each partition waits on `node-2` until
the partition's owner has said that the table there is current.

A move can also change who owns a partition right after that wait, while the page waits for memory.
The page then gives its memory back and waits for the new owner's branch table.

When a node could not put the new state in place, nothing says when it will. No page waits once the
attempt has ended without the unit, also when it was another domain that failed. The read is refused
as `owner_unavailable`. A node that [runs no graph at
all](control-plane.md#a-node-that-runs-no-graph) refuses every page the same way, until its units
have moved to nodes that do.

A refusal is only explained this way by a committed state that is later than the plan. Without one
it stands, so a unit whose owner is gone is reported at once. A new plan is always of a later state
than the one before, and none is made once the reply's time is up.

The table itself can change as well. A reply that has read nothing yet begins again under the new
state, and a continuation it was given is judged by [the usual rules](#continuations). A reply that
has read rows of another schema or partition count cannot go on: it is refused as `not_ready`. The
continuation the client sent for it stays as good as it was.

### Stopped domains

A stopped domain keeps its placement, but runs no unit and publishes no branch table. A materialized
relay read of a stopped domain reads the stored copy of each unit's state without starting the
domain, and puts its keys in order for one page at a time. Only a stopped domain is read that way:
while the domain runs, a node's stored copy can be from before the unit moved away. The state of a
processor is read only from its running units, so a read of a stopped one is refused as
`owner_unavailable`, and its `DESCRIBE` reports every count of every unit as unavailable for the
same reason. That includes a reorderer or correlator whose stop was enforced: what its last snapshot
holds shows again once `START` runs its branches. No read opens the copies those branches save for a
recovery.

## The Envelope

`StateInspection` names the inspected entity and carries exactly one result: a `StateTablePage`
(`Table`), a `StateInspectionPage` (`Page`), or a typed refusal (`Rejected`).

- **Entity.** A domain node, its domain and node reference, or the cluster license or the cluster's
  waiting operations, which have neither a domain nor a Model name.
- **Table (`StateTablePage`).** Returned by `SHOW ... STATE <table>` for every stateful kind:
  materialized relays, deduplicators, reorderers, correlators, window processors, inferencers and
  WASM processors. Carries the `table` name, ordered flat `columns` (each pairing a typed scope —
  `Partition`, `Branch`, `State`, `OrderingKey` or `CorrelationKey` — with its unmodified
  `SchemaField`, rendered as `partition`, `branch.<field>`, `state.<column>`,
  `ordering_key.<field>` or `correlation_key.<field>`), verified unparametrized `NXRB` Row frames
  matching those columns positionally, `rows` counting the rows returned in this reply, an optional
  `continuation`, and optional `branch_failures` (per-branch typed scan failures on a WASM guest
  table read). Unfiltered totals, branch counts and resident memory live in `DESCRIBE`.
- **Page (`StateInspectionPage`).** Returned by `DESCRIBE LICENSE` and `SHOW OPERATIONS`. Carries
  complete counts, unit count, ordered unit entries (owner, replicas, read origin, counts and named
  sections), and an optional continuation.
- **Rejected (`StateInspectionRefusal`).** Carries the typed refusal `reason` and an optional
  human-readable `detail` (such as the offered tables for `unknown_table` or offered columns for
  `unknown_column`).

The text projection for `StateTablePage` prints the entity, `table: <name>`, `rows: <count>`, one
compact JSON line per row keyed by each column's scoped display name (`partition`, `branch.<field>`,
`state.<column>`, `ordering_key.<field>`, `correlation_key.<field>`), and `continuation: <token>`
when the read has not come to its end. The JSON projection serializes the same value with `outcome:
"table"`, `table`, `columns`, `frames`, `rows`, and `continuation`, with every cell typed
identically to `StateInspectionPage`. Neither projection is a second report: both are rendered from
the verified envelope, on the server, for the command's message.

## Continuations

A reply that has not come to the end of its read carries a continuation, and
`LIMIT n AFTER '<continuation>'` goes on from there. A reply can end before `LIMIT` rows, because
its bytes, the memory of a node or its time are used up. It carries a continuation whenever a branch
or a partition is left to look at, so the last reply of a read may hold no row.

A continuation of a table read says where the read has come to: the partition, the key of the last
branch it looked at, and the last row it took there. These are values, never counts of rows, so the
state may change in between. Take a relay whose key is `(tenant, user_id)` and a first reply that
ends with `acme` and `9`:

```plexus
SHOW RELAY profiles MATERIALIZED STATE record LIMIT 100 AFTER '<continuation>';
```

The second reply goes on behind `('acme', 9)` in the same partition, also when `('acme', 9)` itself
has ended. It holds a branch `('acme', 12)` that began in this partition a moment ago. It does not
hold a branch `('acme', 8)` that began once the first reply had passed it.

The continuation is a sealed token. A client hands it back verbatim; it can neither read the
position inside it nor change it, because the cluster encrypts and authenticates it with a secret
only the cluster knows. The token works through any node and after restarts, and only for the read
it was issued for.

Inside the seal, the cursor (`StateInspectionCursor`) of every state-table read — including WASM
processors — names the fingerprint of the entity's schema (which is the identity of its state and
incorporates the bound WASM module on a WASM processor), the partition epoch and the partition count
of its parametrizer, and [the position](#the-order-of-a-read) (for a WASM guest table, the guest's
opaque scan position up to 1,024 bytes). The epoch alone would not tell two divisions apart, because
every parametrizer counts its epochs from one, also one that was dropped and created again. The read
the cursor belongs to is not stored in the token: which statement, the domain, the entity, and the
table with its canonical condition. It is bound to the seal as associated data, so a token opens
only for that read. `LIMIT` is not part of the read, so each reply may ask for another number of
rows.

A continuation outlives every change of the state it reads: records arrive, keys expire, branches
begin, end and are reset, a unit moves to another node, its node restarts, and other entities of the
domain change. It is refused as `stale_continuation` once the state is another one:

- an alteration gave the entity's state another identity, or a WASM processor another module;
- the partition count of the parametrizer changed, by a statement or with the transport partitions
  it inherits, or the entity has a parametrizer now that divides its state differently. One that
  replaces another with the same key schema, count and epoch puts every key where it was, so a
  continuation goes on under it;
- `ROTATE CONTINUATION SECRET` replaced the secret the token was sealed under.

### Sealing

The cluster's continuation secret is 256 random bits from the cryptography boundary. The cluster
creates it when it is first formed: the leader's maintenance commits one whenever the committed
state holds none. It is replicated through consensus and lives only in the consensus store and in
memory; no `DESCRIBE`, log, metric, settings report or archive carries it, so a restored cluster
seals with its own.

Each node seals with a key it derives, by NIST SP 800-108 counter mode with HMAC-SHA-256, from the
secret, the secret's generation, its own name, the start identity it draws at random when it starts,
and a key generation. Each sealing is AES-256-GCM through `nervix-crypto`, with the 96-bit nonce
generated inside the module and the full 128-bit tag; the read's identity is the associated data.
No two nodes or starts share a key, and a node that has sealed the 2^32 values one key allows
derives the key of its next generation. A node never returns to an earlier secret: once it has
sealed under a rotated secret, a read that began before the rotation reached the node seals under
the rotated secret too, so the node never derives an earlier key again and counts every value each
key seals. The token, in unpadded URL-safe base64 within the session's string bound, carries the
issuer's name and start identity, the secret and key generations, the nonce and the sealed cursor,
so any node derives the key that opens it. The token's encoding is canonical, and an encoding that
decodes to the same values but is written differently is refused.

`ROTATE CONTINUATION SECRET` replaces the secret with a new one under the next generation, and
answers once every live node applied the change. A token sealed before is refused as
`stale_continuation`, and a new read pages normally. Reading state in pieces is a base feature: it
needs no license and no operator-supplied key.

A resume is a new read that begins at the position its token names. It must use the same statement
head, table and condition. It is refused as `stale_continuation` when the token
does not open, which is when it was changed in any byte, shortened, written in another encoding,
sealed for another read or under a secret that was replaced since, or when it belongs to [another
state](#continuations). The refusal gives no detail of which. A refused resume starts again from a
first reply. Nervix keeps no cursor or page cache between requests: all a resume needs is in its
token.

## Refusals

A refused read is a failed command whose envelope carries the reason, rendered in the requested
format. The reason is one of a fixed set; the internal cause behind it is logged at `debug` with its
complete chain where the refusal is constructed, and no refusal names a branch field value.

| Reason | When the read is refused | What a reader does |
| --- | --- | --- |
| `unknown_entity` | The domain or the entity of that kind is not in the committed schedule | Check the name and the active domain |
| `not_materialized` | The relay has no materialized state, or the inferencer declares no `STATE SCHEMA` | Read a stateful entity |
| `invalid_selection` | The selector does not fit the entity's parametrization, or a branch key is incomplete or mistyped | Write a selector its key schema admits |
| `invalid_limit` | `LIMIT` exceeds the serving node's row bound or the session's collection bound | Ask for fewer rows |
| `stale_continuation` | The continuation does not open for this read (it was changed, shortened, sealed for another read or under a secret replaced since), or it belongs to [another state](#continuations). A change of the state it reads never refuses it | Start a new read |
| `owner_unavailable` | A unit has no running owner, as a stopped domain's processor has none, its node could not put the committed state in place that gives it the unit, the unit is stopping, liveness ended its owner before it answered, or the serving node still had no connection to it when the page's time to wait was up | Read again once the unit runs |
| `not_ready` | The owner cannot answer yet: the unit still restores its branches, [two copies of a moving branch](#partition-transitions) count the same, the table changed its schema or partition count after the reply had read rows, a WASM read met an owner that has applied another committed state than its own, a count met an owner that [could not put the committed state in place](#summaries-in-describe) or has applied a later one that changed the entity's schema or its partitions, a count's census of moving keys raced a branch's installation or removal, the entity's schema or parametrization is not resolved, or the owner admits no more work; or the reply needs a continuation before the new cluster's leader committed its continuation secret | Read again. A unit whose restore failed for good answers this until it moves to another node or its node restarts |
| `deadline` | The read could not be planned within `state-inspection-read-timeout`. A table read whose time ends later replies with what it found and a continuation, a WASM branch scan whose time ends reports a per-branch `DEADLINE` entry in `branch_failures`, and a summary in `DESCRIBE`, which has no time limit, never reports it | Read again |
| `reply_too_large` | A single row could never fit the memory class of its owner or of the reading node, the snapshot section bound or the reply; the continuation, or the message projecting the reply, exceeds the session's string bound; or the complete reply exceeds the session's reply bound | Ask for fewer rows; a single oversized row cannot be read |
| `unknown_table` | The statement named a table that the inspected kind does not offer | Choose one of the offered table names listed in the refusal detail |
| `unknown_column` | `WHERE` referenced a `branch.` or `state.` column that the table does not declare | Choose one of the offered column names listed in the refusal detail |
| `invalid_condition` | `WHERE` referenced `partition` or `branch.` on an unparametrized node, used an unavailable scope, or failed type/range checking | Fix the condition expression and retry |

## Bounds And Memory

Three node capabilities bound a read: `state-inspection-max-rows`, the rows of one reply;
`state-inspection-max-sections`, its sections; and `state-inspection-read-timeout`, how long one
reply looks for rows. [Node Settings](./node-settings.md#state-inspection-capabilities) owns their
defaults and validation. Each serving node enforces its own bounds, and the coordinator also holds
the reply to the session's limits: its collection bound for rows and sections, its string bound for
the continuation and for the message, and its transfer bound for the whole reply. An owner also
keeps every body of a page within its snapshot section bound, a WASM page within one Commands
payload, and a guest render within the processor's guest limits and the host's guest buffer.

A table page uses bounded scratch on its owner, based on the snapshot-section limit. Stored
state it opens has its own State Read and Data admissions. The reader uses Commands for a
received page's transport and decoding buffers.
Every step of a page that cannot yield and is larger than an inline job waits for the control
permit, on the owner and on the reader, so a read never waits behind the data work whose state it
reads, even while every data-path permit is held. Only a condition that calls a user-defined
function waits for a data-path permit, as every program that calls one does.

Until a page has examined anything, it waits for the room it needs: it gives back what it holds and
begins again within a larger share. From then on it takes only what is free. A row, a branch's name
or a window that does not fit ends the page, which answers with what it has and how far it came, and
the read goes on from there. So every page brings its read further, and no page waits for memory
while it holds rows. A branch of a window processor that continues from a checkpoint has its rows in
memory, and a read uses those. Only a window whose branch is still about to continue, as when a
partition has just taken its key over, is opened from its checkpoint for the read. The keys a pass
over a deduplicator's branch keeps are charged before the branch is read, and the next branch uses
the same room. Putting the keys of a [stopped domain](#stopped-domains) in order is charged as well,
with whatever a long key keeps beside its entry.

A table read holds the memory of a page only until the page's rows are Row frames of its reply, and
keeps no charge from one page to the next. The description of a materialized relay does keep
something while [the partition count changes](#partition-transitions): a census of the keys each
unit holds. It is charged to state-read memory, and admitted together with one share of that class
for the counts its own node serves, while the read holds nothing. A count the share has no room for,
or a census its class has no room for, ends the attempt: the read gives everything back, waits for
what the attempt needed, and asks again.

A reading node admits a page's memory one step ahead of what spends it: the descriptor's length
first, then everything the bodies take, from their exact lengths, before it reads a body. It names
in its request how many encoded bytes it has free memory for, and the owner ends the page before a
further row would exceed them. The first row may, and the reading node then waits for the room. Only
a size the whole class could never hold is refused, at once, as `reply_too_large`; a reading node
that waits for `state-inspection-read-timeout` and finds no room leaves the page out, and the reply
ends with what it has. Each step's charge comes from the charge rule of the owner that spends it.
[Cluster Interconnect](./interconnect.md#state-table-page-operation) and [Data-Plane
Concurrency](./data-plane-concurrency.md#state-table-reads) own those steps.

The message is a control-plane buffer bounded by the session's string bound, the bound the reply's
encoding applies to it, and takes no memory class, since control-plane memory has no pool. The node
writes the text or JSON projection through a writer that refuses to grow past that bound, so a
projection that does not fit is never built whole: the read answers `reply_too_large` in the
requested format at once, as the reply's encoding would, and a projection that fits is exactly the
one written without a bound.

## Deadlines And Liveness

One reply looks for rows until its coordinator's `state-inspection-read-timeout` has passed, counted
from when the read began. A table read never fails by it. It ends with the rows it has, and every
reply asks for at least one page, however little time planning has left it.

A page request carries two times. One is how long the owner may look for rows once it has something
to answer with. The other is how long it may wait for others while it has nothing yet: for memory to
read the request in, for the committed state the read was planned by, for its unit or a branch table
to arrive, for memory for the page, for a permit, or for the task of a branch. All of these waits
together stay within it, and an owner that has nothing by then gives the request back, which takes
no memory. Otherwise the owner ends its page by itself and answers with what it found and how far it
came. It never bounds a page by its own `state-inspection-read-timeout`. No exchange has a timer: a
page that is on its way is received to its end, and a summary's count request carries no time at all
and waits as long as its owner lives.

A reply that gave up before it had brought the read any further would be useless. The next one would
begin at the same place, give up there too, and the read would never go on. So these take the time
they need, also when the reply's own time is over:

- **What an owner does itself before it has something to answer with.** A deduplicator can keep
  millions of keys past their time in front of the first one the reader has not seen, and a large
  window may have to be opened from its checkpoint first.
- **The first stretch of keys that several units are asked about**, as [while a table's keys
  move](#partition-transitions). Say a hundred units can hold a branch, and asking all of them takes
  longer than a reply has. The read goes on only once each of them has answered, so the reply asks
  them all. Each unit looks for rows for at least an equal part of the time there was at the start,
  and what one of them does not use goes to those after it.
- **What a page of that first stretch waits for others**, and what the reading node waits for memory
  of its own once an owner has answered. Each such wait may take `state-inspection-read-timeout`
  itself, counted from when it begins. A page that waits longer than that has looked at nothing, and
  the reply ends with what it has.

A reply that has brought the read further asks for nothing more once its time is over. It also gives
up a further stretch that not every unit has answered by then, and the next reply reads it.

So a reply can take longer than `state-inspection-read-timeout`, and nobody has to wait for it. A
read changes nothing, so like [a summary](#summaries-in-describe) it never admits itself: an
operator's interrupt, a `CancelRequest`, stops it at once, whatever it waits for, and frees its
session. Its owners stop as well, because the streams they answer on are reset.

The wait for a stream to the owner, and for memory to write the request in, is one of the waits of a
page, because nothing has been looked at before the request is sent. When others keep every stream
or all of that memory busy that long, the reply ends with what it has and a continuation. When there
is no connection to the owner at all, the read is refused as `owner_unavailable`.

Whether an owner or its connection is gone is decided once, by the interconnect's liveness and by
membership, beneath every exchange; a page whose owner liveness ends is refused as
`owner_unavailable`. A busy or slow owner costs time, never a failure of its own. [Liveness And
Deadlines](./interconnect.md#liveness-and-deadlines) owns the rule.

A WASM guest table read enforces the same `state-inspection-read-timeout` across the reply and
reports any branch whose scratch scan timed out as a typed `DEADLINE` entry in `branch_failures` on
the same `StateTablePage`, continuing with other branches and issuing a continuation if more rows or
branches remain.

## Sensitivity

An inspection shows state no more openly than a subscription shows the rows it delivers.

Window inspection resolves aggregate arguments against the captured schedule. It uses that
schedule's output schemas for any result conversion whose type comes from the assigned field.

- A field declared sensitive, and a sensitive field of a branch key, is a redacted cell in every
  read, local or remote; text renders it as `"<masked>"`.
- A value derived from a sensitive field is redacted like it: a deduplicator key expression, a
  reorderer order key or a window argument that reads one. A correlator's `correlation_key.<field>`
  columns carry the sensitivity the key schema declares, and a key field that can hold a value derived from
  a sensitive field must be declared sensitive. An inferencer's state field declared
  sensitive is a redacted cell, and every state field's cell is redacted when any input or
  branch-key field is sensitive, while the lifecycle facts of its `header` stay visible.
- The columns an inspection adds, watermarks, sequences, arrival and deadline times and the metadata
  sections' facts, are not sensitive by construction.
- `WHERE` condition literals and branch-key values are never written to refusals, logs or metrics.
- A continuation names the values of a branch key, sensitive ones too, and holds them only under its
  [seal](#sealing).
- A WASM guest's declared state-table schema is a trusted sensitivity boundary. Nervix passes each
  input field's `sensitive` flag to the guest at initialization and redacts every state column the
  guest declares as `sensitive` in `SHOW WASM PROCESSOR ... STATE <table>` replies (while `WHERE`
  conditions may still test those columns). Preventing a guest from copying sensitive input into a
  column it declares as non-sensitive is the guest author's responsibility. The built-in `header`
  table carries only non-sensitive lifecycle and replication metadata.

There is no clause that reveals a redacted value: no inspection statement accepts a leakage
exception.

## WASM Guest State Tables

The bytes a guest saves are opaque to Nervix, so a guest declares its own state tables through the
required `nervix_state_tables` export, serves paged Arrow batches through the required
`nervix_scan_state_table` export, and applies operator `DELETE` and `UPDATE` statements through the
required `nervix_delete_state_rows` and `nervix_update_state_rows` exports. Every WASM processor
also offers the built-in read-only `header` table with its lifecycle, revision, replica and
recovery facts. For `SHOW`, each selected branch's owner creates a scratch instance from the pinned
module, initializes it with the branch's `BranchInit`, restores the branch's newest save in memory,
scans batches within bounds, applies `WHERE` in the VM and `LIMIT`, and discards the scratch
instance. For `DELETE` and `UPDATE`, the owner runs scan, VM filtering, `SET` evaluation and schema
validation, the guest change export, and checkpoint publication as one uninterrupted sequence on
the branch's live instance between callbacks, without refusing input or discarding `REQUIRED WAIT`
work. Each scan or change runs behind the node's data-path semaphore, under the processor's
`MAX FUEL`, `MAX MEMORY` and `MAX TABLE ELEMENTS` limits. A table that does not declare the
requested change refuses the statement before anything runs, naming every guest table's allowed
changes.

A branch scan that traps, exhausts a limit, refuses the scan, or returns an invalid or
schema-mismatching batch skips only that branch, continues scanning other branches, and reports the
failed branch by fingerprint, typed failure reason and diagnostic in `branch_failures` on the same
`StateTablePage` reply. It never stops the node, latches the live instance, fails a save, reaches
the processor's error arms or reaches a session as a runtime error. During `DELETE` or `UPDATE`, a
guest refusal leaves the branch unchanged (`GUEST_REFUSED`), and a guest trap or limit exhaustion
drops the live instance so the next callback restores from the newest save (`GUEST_TRAPPED` or
`GUEST_LIMIT_EXCEEDED`), while other branches continue.
[WASM Processor Guests](./wasm-processor-guests.md#state-tables) owns the exports, payloads,
sensitivity responsibility and validation;
[Rust WASM Guest SDK](./wasm-guest-sdk.md#declaring-scanning-and-changing-state-tables) owns
`Processor::state_tables`, `Processor::scan_state_table`, `Processor::delete_state_rows`,
`Processor::update_state_rows` and their defaults.

## Summaries In DESCRIBE

A summary asks each unit's owner for its counts, never for rows. `DESCRIBE RELAY` for a materialized
relay, `DESCRIBE DEDUPLICATOR`, `DESCRIBE REORDERER`, `DESCRIBE CORRELATOR` and
`DESCRIBE WINDOW PROCESSOR` report each execution unit's `branches:`, row or key count and
`state bytes:`. Resident counts appear as `private state bytes:` and `shared memory held by node:`.
An inferencer reports its native tensor footprint as `private state bytes:`. A unit whose owner
cannot answer reports the typed refusal in place of each count, as in
`rows: unavailable (owner_unavailable)`. `DESCRIBE INFERENCER` reports each unit's published
branches, bytes, loaded model sessions with the native memory they hold, and persistence progress
from its owner's typed summary, and a unit whose owner cannot answer reports the same typed refusal
in place of each of them, as in `branches: unavailable (owner_unavailable)`. The processor summaries
prefix a partitioned unit's lines with its partition, as in `partition 1 rows: 1`, and the
materialized relay summary with the label of its placement line, as in `partition 1: rows: 1`.
`DESCRIBE WASM PROCESSOR` reports the default generation, the latest reset, the counts of branches
whose copies or saves lag or failed and of recoveries, and the published revision, the persisted
revision and each replica's. It asks the nodes that execute units of the processor one after
another, each once for all of its units, and the node counts, so the description holds for any
number of branches. A node that is gone fails that command, because its metrics are missing too, and
the reply carries the complete description alone. These summaries read no row, tensor, key or guest
value. The materialized relay summary uses the owner's stored state when the domain is stopped.
While the partition count changes, it first asks every owner which keys its unit holds, by their
fingerprints, and then counts each branch in one unit only, by [the rule a read
follows](#partition-transitions).

A node learns of a committed state before it runs what the state gives it. So a node that has just
taken a unit over, or has only just started, can be asked for counts it does not have yet, and it
never counts the copy it had before. The summary of a relay, a deduplicator, a reorderer, a
correlator or a window processor then waits until that node runs the unit, holds no memory
meanwhile, and asks once more. The unit reports `not_ready` only when its node could not put the
committed state in place, still restores the unit's branches, or has applied a later state by then
that changed the entity's schema or its partitions.

A summary has no time limit, neither per unit nor for the whole command, and never reports
`deadline`. For every kind but a WASM processor, the serving node asks every unit's owner at the
same time and waits for each one for as long as it lives: a slow or busy owner costs time, never its
counts, and a unit whose owner is gone reports `owner_unavailable` at once when the owner is already
known to be gone, or once the interconnect's liveness or membership ends it. For those kinds the
reply streams typed `DescribeRecord` parts before its terminal outcome: first the description that
needs no owner, then each unit's summary as soon as its owner answers, in the order the answers
arrive, and the metrics the owners report. A materialized relay whose read had to start over reports
a unit again, and its last report stands. The terminal outcome carries the complete description,
units in unit order, so a reader that takes only the final reply sees all of it. A summary changes
nothing, so it never admits itself: an operator's interrupt, a `CancelRequest`, stops it at once and
frees its session, and the command is reported as cancelled with no effect. [Client Session
Protocol](./client-session-protocol.md#state-inspection-envelope) owns the records' wire form.

During a repartition, `DESCRIBE PARAMETRIZER` uses the same streaming and cancellation rules.
It shows the parametrizer's description first, then each owner's unit lines as that owner answers.
An answer that exceeds the session's record limits arrives in consecutive pieces. The complete
totals follow the owner updates. The final reply includes every unit in entity and partition
order. See [Changing the partition count](./relay.md#changing-the-partition-count) for the progress
counts and refusals.

## Concurrency

No recurring path gains a lock, a shared map or a wakeup for inspection. A reorderer's route and a
correlator's side keep an immutable journal of the rows they hold, so their branch task answers a
read without waiting for the event it runs: each batch a route takes, and each record a side takes
or releases, records one change, and the task takes the journal's copy as each of its events begins,
which commits the changes of the event before as one group: two pointer copies and at most one small
allocation for each route or side that holds rows, and, while a reorderer holds rows, one that lists
its routes. That is the only recurring cost inspection adds; `just bench-processor-branches`
measures it per batch.

A page is a cold job. It takes the partition's branch table as its node has it, one immutable value
that every record of the partition is routed through too, and walks it in key order; the read adds
no list of keys and no index of its own. When the walk comes to a branch, the page loads the
immutable generation the branch published last, or asks a reorderer's or correlator's unit for the
branch and the branch for its rows, through their existing cold-path request channels. A branch task
answers at once with what it held at the end of its last event, also while an event waits for a
worker or for memory, so a read never sees a partial batch and never waits for one. A branch that
has ended adds no rows, and one that took its place is read instead. The page yields between bounded
units of work, and runs what cannot yield as jobs with cancellation checks between their steps. A
read never refreshes a key's expiry, steps or emits a window, changes what a reorderer releases or
in which order, holds up a checkpoint, an acknowledgement or a publication, or touches a live guest.
[Data-Plane Concurrency](./data-plane-concurrency.md#state-table-reads) owns these protocols and
their evidence.

## Changing State

A wrong row in a running graph can be removed in seconds, without stopping the graph or rebuilding a
graph node. `DELETE ... STATE` names a table and a condition the way a read does, and removes the rows
a `SHOW` with the same condition lists:

```text
SHOW DEDUPLICATOR dedup_events STATE keys WHERE state.txn_id = 21234;
DELETE DEDUPLICATOR dedup_events STATE keys WHERE state.txn_id = 21234;
```

The deduplicator forgets order 21234 in every branch that remembers it, so the next copy of the
order passes as a first one. It keeps everything else it remembers. No message is refused, dropped
or returned while the statement runs, and the reply says how many rows each partition removed.

A wrong record of a materialized relay can also be corrected in place. `UPDATE ... STATE` says which
fields get which values, and in which rows:

```text
UPDATE RELAY profiles MATERIALIZED STATE record SET enabled = false WHERE branch.tenant = 'acme';
```

Graph nodes that read the profile of `acme` see `enabled = false` from their next batch on. The
correction lasts until the source sends a newer profile for `acme`, which replaces it as it would
replace any record.

### Tables That Accept A Change

```text
DELETE RELAY <relay> MATERIALIZED STATE <table> [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
DELETE DEDUPLICATOR <deduplicator> STATE <table> [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
DELETE INFERENCER <inferencer> STATE <table> [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
DELETE WASM PROCESSOR <wasm_processor> STATE <table> [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
UPDATE RELAY <relay> MATERIALIZED STATE <table> SET <field> = <expression>, ...
  [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
UPDATE INFERENCER <inferencer> STATE <table> SET <field> = <expression>, ...
  [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
UPDATE WASM PROCESSOR <wasm_processor> STATE <table> SET <field> = <expression>, ...
  [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
```

Without `WHERE` the statement changes every row of the table in every branch.

| Table | Accepts | What follows |
| --- | --- | --- |
| `keys` of a deduplicator | `DELETE` | The branch forgets the key, and the next row with it passes as a first row. |
| `record` of a materialized relay | `DELETE` | The branch has no record. From its next batch on, each consumer follows the `REQUIRED WAIT`, `REQUIRED SKIP` or `DEFAULT` it declares, and the next record that arrives becomes the branch's record. |
| `record` of a materialized relay | `UPDATE` | The branch has the corrected record. Each consumer reads it from its next batch on, until a newer record arrives. |
| `state` of a stateful inferencer | `DELETE` | The branch has no carried record, and empty state is published. Its next accepted message starts from `INITIALIZE`, exactly as for a fresh branch. |
| `state` of a stateful inferencer | `UPDATE` | The branch carries the corrected fields between two model calls, with exact `F32` bits preserved, and publishes the record as its next generation for snapshots, replicas, restarts and planned moves. |
| Guest-declared table of a WASM processor | `DELETE` (when `allows_delete` is declared), `UPDATE` (when `allows_update` is declared) | Between two callbacks on the live branch instance, the host scans the table through `nervix_scan_state_table`, filters with `WHERE`, computes `SET` values for `UPDATE`, invokes `nervix_delete_state_rows` or `nervix_update_state_rows`, and saves and publishes the resulting state through `nervix_dump_state` without refusing input or discarding `REQUIRED WAIT` work. |
| `pending` of a reorderer, `left` and `right` of a correlator | Nothing | The rows are messages that wait to be sent. Removing one would lose it. |
| `rows`, `accumulators` and `header` of a window processor, `header` of an inferencer, `header` and read-only guest tables of a WASM processor | Nothing | The node computes its next results or lifecycle facts from them, or the guest did not declare the change, and no statement changes them. |

A statement that a table does not accept is refused before anything happens, and the refusal names
the tables that do accept it. The grammar therefore reads the head of every kind that has tables.

Whether the node's work built a state or its rows are messages that wait to be sent, and which
changes each of its tables accepts, are facts of the one declaration of state per kind of graph node.
The check, the refusal and the completion of a statement read that declaration. A new kind or a new
table does not compile until it declares both.

### What A Condition Selects

The condition is the one a read takes, with the same scopes and the same checks. It leaves out the
same partitions and uses the same [seek](#filtering-with-where-and-seeks) on the partition's branch
table: a condition that fixes every branch-key field reaches that one branch, one that fixes a
leading part of the key or a range of the next key field walks only the branches in that range, and
any other condition walks the unit's branches in key order. The whole condition is still judged for
every branch in the range, on the owner over Arrow batches.

- A row for which the condition is null is not selected.
- A condition can fail on a row, as `100 / state.reading > 10` does where the reading is zero. A read
  leaves such a row out. A change cannot tell whether the row was meant, so it changes nothing in
  that row's branch and reports the branch as failed. The other branches are changed. `CASE` guards
  such an operation. `AND` does not, because both of its sides are computed.
- An expired deduplicator key is no row of the table. The branch drops it on the way and does not
  count it.
- A condition may test a sensitive field. The reply, the log and the metrics carry counts and branch
  fingerprints, never a value of a row or a literal of the condition.

### What A `SET` List Writes

A `SET` list is a list of assignments in a fixed order. Each one gives a field of the row the value of
an expression:

```text
UPDATE RELAY profiles MATERIALIZED STATE record
  SET quota = state.quota * 2, note = concat(branch.tenant, ': ', CAST::<STRING>(state.quota))
  WHERE state.quota < 100;
```

- **What it reads.** `state.<column>` is a column of the row, and `branch.<field>` a field of its
  branch key, which only a parametrized graph node has. The columns are the ones a read shows, a
  record's two ingestion watermarks included. An expression reads these and constants, and nothing
  else: not `partition`, not another relay's record and not a lookup hash map.
- **Order.** An assignment reads what the ones before it wrote. `note` above names the doubled quota.
  The condition always reads the row as it was.
- **What it sets.** Only the fields the row itself holds. `branch.tenant` cannot be set, because the
  key says which branch the row belongs to, and the watermarks are read-only. A record often has a
  field with the name of a key field. That one is the record's own data and can be set, and the
  record stays in its branch.
- **Types.** As in the `SET` of a route, a value has exactly the type of its field, and a field that is
  not `OPTIONAL` takes no value that may be null. A field the list does not name keeps its value.
- **Sensitive values.** A value read from a sensitive field reaches a field that is not `SENSITIVE`
  only through `leak_sensitive(...)`.
- **Functions.** Each function gives the same row the same value every time, so `now()`, `uuid_v4()`,
  `uuid_v7()` and a `VOLATILE` UDF are refused.
- **A row an expression fails on**, as `100 / state.visits` does where there was no visit, keeps all of
  its values. Its branch is reported as failed, and the other branches are changed.

All but the last are checked before anything happens. The refusal names the field, column or function
the list went wrong at, and what the table offers instead.

### How A Change Runs

A change belongs to no transaction. It is refused inside `BEGIN ... COMMIT`, takes no graph lock and
is not atomic: each branch is changed by itself, and a reader can see one branch changed and another
not yet.

1. **Check.** Any node serves the statement. Once the node has caught up with the cluster since its
   own start, it checks the statement against the newest committed schedule: the domain, the entity
   and its kind, the table and the change it accepts, the `SET` list of an `UPDATE`, and the
   condition. A refused statement changed nothing.
2. **Plan.** The statement is about the graph node as that schedule defines it: its definition
   without its labels, its schema and parametrizer, and the parametrizer's partition epoch. The
   condition selects the execution units, as it does for a read.
3. **Ask the owners.** Every selected unit's owner gets the change at the same time and runs it
   beside its data work. [Cluster Interconnect](./interconnect.md#state-change-runs) owns the messages.
4. **Confirm the branches.** The owner finds a unit's branches in its node's copy of the partition's
   branch table. If the node was cut off for a moment, a branch that began or moved meanwhile can be
   missing from the copy, and the node can't tell. So before the statement goes over a unit, the
   node that decides about the partition confirms the copy, or brings it up to date first. A node
   that has just come back and has no copy at all gets one the same way. The statement asks once for
   each unit, not for each page or branch, and waits as long as the answer takes.
5. **Walk the branches.** The owner takes the branches from that table in key order, narrowed to the
   range its condition selects, up to 1,024 at a time, starting behind the key position the previous
   page reached, and finds each one's running part. A node keeps no other list of them, and the
   statement builds none of the rows it changes.
6. **Judge the rows.** Each branch publishes the keys it remembers at that moment. The owner evaluates
   the condition over them away from the branch, which goes on with its messages meanwhile. A
   relay's records are published already. For an `UPDATE`, the owner then computes the corrected
   records there too.
7. **Change.** The branch's own task removes the selected keys between two batches and publishes what
   is left. Only this step and the publication before it hold up the branch's input. A relay's
   state task removes the records, or puts the corrected ones in their place, between two batches of
   its unit. A record that a newer one replaced in the meantime counts as changed, and the newer one
   stays. For a WASM processor, the branch task runs scan (`nervix_scan_state_table`), VM filtering,
   `SET` evaluation and schema checking (for `UPDATE`), `nervix_delete_state_rows` or
   `nervix_update_state_rows`, and `nervix_dump_state` publication as one uninterrupted step on the
   live guest instance between two callbacks, holding input only for that step and never refusing
   input or discarding `REQUIRED WAIT` work.
8. **Report.** The reply is sent once every changed state is published, so the next `SHOW` sees it.

A corrected record keeps the timestamp and the watermarks of the record it was computed from. The task
that puts it in place is the one that takes in the records the source sends, so the two always have an
order. The next record from the source replaces the corrected one when its timestamp is newer than the
stored one, and is ignored when it is older, as without the statement. No message waits for a record
of the branch at that moment, because the branch had one, so the statement wakes none.

A unit works on one page of one statement at a time, and further statements take their turns in the
order they came. A unit that no statement runs against does nothing for this on its message path.
[Data-Plane Concurrency](./data-plane-concurrency.md#state-changes) owns the protocol between the
page, the unit's task and its branches.

### Moves, Stops And Alterations

The statement follows each unit through the committed schedule, and nothing but its cancellation
ends a wait.

- **A unit moves to another node.** The old owner says how far it came, and the new owner goes on
  behind that branch. Each branch is changed once.
- **A node is turned off** while units it changes stay on it, because no other node can take them.
  Before it goes, it says how far each unit came, and the change goes on behind that branch once the
  unit runs again, on that node or another one. Each branch is changed once here too.
- **The domain pauses or stops**, for a graph change, a backup or a `STOP`. The statement begins no
  further step until the domain runs again, and then goes on behind the last branch it did.
- **The domain hands a hostname to another domain.** A node has taken such a commit in full only once
  the hostname's next owner answers there ([Hostnames That Pass Between
  Domains](./execution-plans.md#hostnames-that-pass-between-domains)). The statement goes on with that
  node's units then, as a `DROP` in the domain does.
- **A unit has no running owner**, because its node is gone. The statement waits until the unit runs
  again.
- **The node that decides about a partition's branches is out of reach** of the node that has their
  rows. Say `node-1` keeps the branch table of `customer_profiles`, `node-2` has its records, and the
  two lose contact. Meanwhile the first record of the customer `delta` reaches `node-2` through
  `node-3`. A `DELETE` then waits until the two nodes have contact again and `node-2` has the present
  table, and the record of `delta` goes with the others. Only this statement waits for the answer to
  its question: no record does, and no other statement.
- **A unit cannot restore its branches, or cannot take over a branch from its old partition**, for a
  reason that does not pass by itself, such as saved state larger than all the memory its node has
  for such copies. The node reports this once at `error`, and the messages concerned wait until the
  unit starts anew, there or on another node. A statement that comes to such a unit or branch waits
  as well.
- **An owner is lost before its unit is done.** The unit runs again from its last saved state, on
  the same node or on another one that takes it over. That state may still hold rows the lost owner
  deleted. The statement therefore starts that unit over, counts included, even when the lost owner
  had said how far it came. A key that was deleted, let its next copy through and is then deleted
  again lets one more copy through. A record that was corrected and saved is corrected again:
  `SET quota = 100` leaves it the same, and `SET quota = state.quota + 1` adds two in all. Only a lost
  owner can cause that. [While the partition count changes](#while-the-partition-count-changes), a
  unit works in several steps, and only the step the lost owner was at is repeated. Rows changed in an
  earlier step, like the rows of a unit that was already done, can come back with the saved state, as
  [What A Change Costs](#what-a-change-costs) says of every change made just before a loss.

  A unit that starts again after a crash brings back the branches its last saved list names. A branch
  that began after that list was saved comes back with its next message, and with the keys it had
  saved. Until then neither `SHOW` nor `DELETE` finds those keys.
- **A commit changes the target**: the graph node is altered or dropped, or its parametrizer begins
  another partition epoch. The statement is cancelled with the cause that the graph node was
  changed, and what it changed before stays changed. The commit never fails because of the
  statement and does not wait for its end. A label edit, a change of another node, `START` or
  `STOP` of the domain and the end of a partition transition do not touch the target.

A commit, a move, a backup or a stop waits for the work a unit has in hand, and the one short step a
statement is at is part of that work: up to 1,024 branches publish their keys, remove the selected
ones or take their corrected records. The unit begins no further step until the commit, the move, the
backup or the stop is done with it, however many branches the statement still has to change.

### While The Partition Count Changes

During a [partition transition](./partitioned-branches.md#repartitioning), a branch's state moves
from the unit that holds it to the unit the current count places it in. It moves when the branch's
next row arrives there, and a relay's record can move without one. Two units asked at the same time
could both find the branch, or neither.

So the statement goes through the branches in ranges of their keys, and takes each range in the
order the state can move. Where the count places the keys, a branch moves at most once in a
transition and never back, so it is changed once wherever its state lies when its turn comes. For
example, while `by_tenant` grows from four partitions to eight, partition 1 holds the branch `beta`
for partition 5:

1. The units that hold branches for other partitions go first. Partition 1 changes `beta`, and
   answers which branches it settled and which had left it before their turn, up to 1,024 at a time
   within the visit's byte budget.
2. The units the branches belong in go second, and are told those answers. When `beta` arrives in
   partition 5 afterwards, partition 5 leaves it alone. Had `beta` left partition 1 before its turn,
   partition 5 would change it, and ask for its state first if it had not arrived yet.

Each answer names the start of the unit that gave it. The claim that takes a branch over names the
start that released it, so the new unit can tell a branch that was settled before it left from one
that came another way.

A unit in the second step goes by the branch tables of all partitions of the change, and the
statement has [each of them confirmed](#how-a-change-runs) twice first. One round of answers isn't
enough, because a branch can move between two of them. Say the node that keeps the table of
partition 5 has answered, then `beta` moves there, and then the node that keeps the table of
partition 1 answers. Neither answer names `beta`. By the second round partition 5 has it. A branch
that moves only after that leaves its note in the table of partition 1, and the statement goes by
[these notes](#partition-transitions) too.

With [inherited partitions](./partitioned-branches.md#inherited-partitions) the producer places the
keys, and only a record shows where one belongs. While older and newer records of `beta` are read
side by side, two units can each have a `beta` of their own, with rows of their own. The statement
changes both. Every unit goes first, with the branches it holds until a record shows where they
belong, and every unit goes second, with the ones a record gave it. The reply counts `beta` in each
of the two partitions, with the rows that changed there. It can count more rows than the `SHOW` before
it listed, because a `SHOW` lists such a `beta` in only one of the two partitions until the partition
count has finished changing. A relay's consumer reads the newest record of a key, so once that one
is deleted, it reads the older record of the other unit if the condition left it. A corrected record
keeps its timestamp, so the newest record of a key stays the newest.

With inherited partitions, the unit's own branch table alone says which branches a record gave it.
The unit can take over a branch that its node's copy of this table doesn't name yet, because the
node was cut off from the one that keeps it. The statement then goes over no further branch of the
unit until that copy is confirmed anew.

A relay's old unit keeps its copy of a record until the new unit and [every replica of
it](./data-plane-concurrency.md#a-forget-waits-for-the-claimants-replicas) have stored theirs, and a
consumer that finds no record in the new unit reads the old copy. A record is therefore changed in
its new unit only once the old unit has forgotten its copy. Otherwise a deleted record would come
back. Where the relay has replicas, a statement that comes to such a record waits about one to two
publication intervals for that.

A unit that is being handed to another node takes no branch over meanwhile. The branch stays in the
unit that holds it until the handover has ended, and the statement waits for it.

Each range waits for its slowest unit. A unit that starts anew no longer knows which branches it took
over. If the units on both sides of one branch's move start anew in the moment between the take-over
and the old unit's forgetting, the branch can be skipped. With inherited partitions, the same can
happen to a branch that two units have, when one of them starts anew between its two turns. When the
node that keeps a moved branch's new partition table is lost for good before any replica had the
branch, the former partition's table still names that branch as given away while the replacement
owner's table does not list it yet. Before running pages under `PARTITIONS INHERITED`, the unit
checks whether any confirmed partition table has an orphaned given-away branch; if so, it reads the
affected former partitions' claim catalogs for keys given to its partition, asks its partition's
owner to take over any missing keys, waits event-driven until the new owner's table lists them (or
until the statement is cancelled, `CANCEL AFTER` expires, or the unit ends — holding up only this
statement, never records, other statements, or `SHOW … STATE`), and confirms its table once more.
If the partition's owner is replaced mid-statement, the node marks this check pending again so the
next page re-confirms before continuing. Once the partition count has finished changing, a `SHOW`
with the same condition lists what is left.

### Ending A Change Early

Ctrl-C (a `CancelRequest`), a session that ends, `CANCEL AFTER` and a commit that changes the target
all do the same. No further branch is begun, a branch that is being changed is finished, and
everything else is reported as cancelled with its cause. `CANCEL AFTER` counts from when the serving
node begins the statement, and `CANCEL AFTER 0s` changes nothing. After the end, the statement no
longer waits for a node that is gone or that the serving node cannot reach. It reports that node's
partitions as cancelled, with the counts the node had told it before. A statement ended while its
node still catches up with the cluster fails without a report, because no partition was asked yet.

The statement ends with the session that sent it, so it is none of the waiting operations of the
cluster: `SHOW OPERATIONS` does not list it, and `CANCEL '<id>'` does not end it. A client that only
stops waiting for the reply does not end it either. That is all a host library's token or deadline
does, and the web console has no control for it, so a statement sent through one of them runs until it
is done, its `CANCEL AFTER` passes or its session is closed. The next command of that session waits
behind it.

A cancelled statement leaves the work it did in place, and the same statement can be sent again. After
a `DELETE`, a `SHOW` with the same condition lists exactly the rows it left. After an `UPDATE`, it also
lists each corrected row that still matches. Nervix keeps nothing of a statement after its reply: a
repeated request runs again, on the rows that match then. An `UPDATE` therefore corrects such a row a
second time, which makes a difference where its `SET` list reads the field it sets. For that reason a
client whose session was lost before the reply came sends a `DELETE` again by itself, and leaves it to
its caller whether to send an `UPDATE` again.

### The Report

The outcome carries a typed `StateChangeReport`, which every client exposes and none reads from text:

- the graph node, the table and the change;
- for each partition, the branches examined, the branches changed, the rows changed, the rows left
  alone because their messages are in flight, and the outcome: applied, cancelled with its cause, or
  failed with its reason;
- up to 100 branches on which something went wrong, by fingerprint and with the reason, and how many
  more there are.

The command is completed when every partition applied the change, and failed otherwise. The report is
there in both cases. A partition is `failed` when one of its branches is, and its other branches are
changed all the same. The text is a projection of the report:

```text
cancelled in 1 of 2 partitions: the graph node was changed; deleted 2 rows of table 'keys' of deduplicator 'dedup_events' in 2 of 3 examined branches
partition 0: deleted 2 rows in 2 of 2 examined branches
partition 1: deleted 0 rows in 0 of 1 examined branch; cancelled: the graph node was changed
```

A deduplicator settles the messages of a batch before it takes a change, so no key is in flight
between two batches today, and that count is zero.

| Failure, as the text names it | Of | What happened |
| --- | --- | --- |
| "the condition could not be evaluated" | A branch | The condition failed on one of its rows. None of its rows changed. |
| "a row is too large to evaluate the condition on" | A branch | One of its rows is larger than the memory a condition is evaluated in. None of its rows changed. |
| "the branch's task ended before the change was done" | A branch | Its task ended by itself, in the middle of the change or before the statement came to the branch, so whether its rows changed is unknown. The rows its task had published stay, and the branch goes on with them from its next message. The same statement can be sent again then. |
| "a value of the SET list could not be computed" | A branch | An expression of the `SET` list failed on its row. The row did not change. |
| "the WASM guest refused the change" | A branch | The guest returned a typed refusal (`GUEST_REFUSED`) from `nervix_delete_state_rows` or `nervix_update_state_rows`. The branch stayed unchanged and other branches continued. |
| "the WASM guest trapped while changing its state" | A branch | The guest trapped (`GUEST_TRAPPED`) during the change; the live instance was dropped so the next callback restores from the newest save, leaving the change unapplied while other branches continued. |
| "the WASM guest exceeded its execution limits" | A branch | The guest exhausted `MAX FUEL`, `MAX MEMORY` or `MAX TABLE ELEMENTS` (`GUEST_LIMIT_EXCEEDED`); the live instance was dropped and the change was not applied while other branches continued. |
| "the WASM guest returned a reply that did not match its declared table" | A branch | The guest returned a scan batch or change reply violating its declared table contract (`GUEST_INVALID_REPLY`). The change was not applied and other branches continued. |
| "the WASM guest could not be prepared or saved for the change" | A branch | The host could not instantiate, restore or save the guest (`GUEST_FAILED`). The newest prior save stayed intact and other branches continued. |
| "the partition's node refused the change" | A partition | The node that runs it could not carry the change out. Its log names the cause. |

The serving node writes one administration log line at `info` for the statement, with the target, the
table and the counts. `nervix_state_rows_changed_total` counts the changed rows of each graph node by
table, change and outcome, and the entity's `DESCRIBE` shows it.
[Metrics And Observability](./metrics-and-observability.md#changed-state-rows) defines the counter,
and the [Client Session Protocol](./client-session-protocol.md#state-change-report) the tables of the
report.

### What A Change Costs

Before its first page in a unit, a statement asks the node that decides about the partition's
branches one question. The answer is a short message, unless the unit's node missed something: then
the present table comes with it. While the partition count changes, the statement asks the nodes of
all partitions of the change, twice. With `PARTITIONS INHERITED`, it also checks in O(1) whether any
confirmed table still holds a given-away branch that no other partition lists yet; when none exists
it sends no extra messages, and when one exists (for example after losing a new partition's owner
before replication) it reads the affected former partitions' claim catalogs and asks its own
partition's owner to settle those keys once per unit and statement before confirming its table
again. It comes back to a unit for each range of keys then, and doesn't ask again. Only two things
have it ask again: another task runs the unit by then, or the unit's node has learned since that a
table may lack a branch (including when an inherited partition's owner is replaced mid-statement).

A page keeps the published keys of its branches alive while it judges them, up to 1,024 branches at a
time, and waits for room in Commands for the batches of the condition. A branch whose
rows do not fit into one batch is judged in several. A wait for memory has no time limit, and only
the statement waits.

An `UPDATE` computes and stores the corrected records of a page chunk by chunk. A chunk has at most
1,024 records and 64 KiB of the fields its `SET` list reads, or one record that is larger alone. The
values of one chunk wait for a permit for processor time and for room against Data as Completion work, again
without a time limit. Each corrected record has its new values in memory of their own and shares the
values the list did not set with the record it was computed from, which goes once nothing reads it
any more. The state holds the corrected record as it holds one that arrived. A larger one adds to the
memory the node counts, and no update is refused for memory.

The change is made in the owner's memory, and it is saved and copied [like every other
change](shutdown.md#saving-state) of the state. A change made just before its owner is lost can be
lost with it, like any other update of that state, although the statement reported it as applied. A
[`SYNC`](domains-and-time.md#saving-a-domain-on-request) sent after the statement saves and copies
at once what is left. Once it has succeeded, no loss that its level covers brings a deleted row back
or undoes a correction.

## Guarantees And Limits

A read of a state table guarantees:

- [one order](#the-order-of-a-read) of its rows, across all its replies;
- every row that exists for the whole read, exactly once;
- each branch as it is when its turn comes: no partial batch of a reorderer or correlator, and no
  wait for the batch a branch is running;
- each branch once during a partition transition, from the copy that counts, also when its unit's node
  has heard only that the branch left its former partition;
- a continuation that outlives every change of the state, opens only for the read it was sealed for,
  and that a client can neither read nor change;
- a reply that looks for no more rows once `state-inspection-read-timeout` has passed and it has
  brought the read further, and that holds what it found by then;
- sensitive values redacted on every path, including columns a WASM guest declares as sensitive;
- a reply within the serving node's and the session's bounds, or a typed refusal;
- no change to the state, its publication cadence or the work that reads and writes it.

A change guarantees:

- no effect before every check passed;
- exactly the rows its condition selects in the branches it settled, each branch once, also through
  planned moves and a partition transition;
- no branch passed over because the unit's node hadn't heard of it: the statement waits for the node
  that knows, and says that it is done only after that;
- of an `UPDATE`, a complete row that satisfies its schema, or the row as it was: no reader sees some
  of the assignments and not others;
- no message refused, dropped, returned or repeated, and no acknowledgement touched;
- a commit that never waits for it, and a report of what was done until a commit or a cancellation
  ended it;
- a reply only after the changed state is published.

A change does not provide:

- one atomic step over several branches, or a way to undo it;
- the rows that arrive, and the branches that begin, while it runs: it may or may not reach them;
- a single change of each row when an owner is lost in the middle of the statement, as [Moves, Stops
  And Alterations](#moves-stops-and-alterations) explains, or durability before the next snapshot
  or a `SYNC`;
- a correction that outlasts the source's next newer record;
- state a crash left out of sight: a branch that began shortly before a crash can be missing from its
  unit until its next row arrives, and then continue from its own saved state. Neither `SHOW` nor a
  change finds that state before.

A read does not provide:

- one moment for all its rows: branches change while the read goes on, so two branches, or two parts
  of one branch that stand in different replies, can show different moments;
- a row that began or ended during the read, except by chance: it may appear or not;
- the end of a branch at once while the partition count changes: a node that has heard only that the
  branch left its former partition shows its rows until its unit has removed them;
- how much is left: a reply counts only its own rows, and `DESCRIBE` counts the whole state;
- a cursor cache or a page history;
- a WASM `SHOW` read fresher than the branch's newest save (uncommitted changes of an in-progress callback are not visible until saved);
- metrics of its own: the command's typed outcome, its `debug` diagnostics and the `DESCRIBE`
  summaries are its observability;
- state no statement reads yet: the lifecycle of a parametrizer's branches (which branches exist,
  their incarnations and activity order) and the messages a `REQUIRED WAIT` dependency parks;
- the state of ingestors and emitters, such as Kafka domain offsets, lookup hash maps, and the keys
  and claims of a unit and the input that waits for them while its partition count changes, which
  are outside state inspection by decision (`DESCRIBE PARAMETRIZER` reports each unit's progress
  with them as counts, as [Changing the partition count](./relay.md#changing-the-partition-count)
  describes), nor an archived guest save, which `DESCRIBE BACKUP` owns.

## Clients

Every client keeps `CommandOutcome.state` apart from the message, preserves the page-or-refusal
distinction, counts, units, owners, replicas, origins, section schemas, watermark positions, frames
and continuation, and never parses text to recover them.
[Client Implementation Manual](./client-implementation-manual.md#reading-typed-materialized-state)
states what an implementation must do, the [Rust Client Library](./client-library.md#typed-state-reads)
and the host guides show the typed objects, and [Client Host
Bindings](./client-host-bindings.md#typed-inspection) owns how a binding retains frames and their
bytes. The CLI's standalone `--command` mode prints exactly one JSON document for a single
`SHOW ... STATE` statement with `FORMAT JSON` (including `SHOW WASM PROCESSOR ... STATE`). See
[Command Line Client](./client-tools-cli.md#session-and-transaction-statements).

## Evidence

| Method | What it establishes |
| --- | --- |
| Cucumber | One- and three-node public scenarios, most of them with interleaved keys of two branches: `tests/features/runtime/state_reads_in_key_order.feature`, which reads the state of every kind to its end in small replies while records arrive and holds each table to its complete rows, checks the order, the branches a condition examines, what ends a continuation, a read that takes many time limits, and a reply that finds a partition moved to another node, one its new node has yet to take over, with a `DESCRIBE` beside it, or a partition count change ended; `state_table_inspection.feature`, `materialized_state_inspection.feature`, `processor_state_inspection.feature`, `published_processor_state_inspection.feature`, `inferencer_state_inspection.feature`, `wasm_state_inspection.feature`, `partition_state_inspection.feature`, `native_binding_inspection.feature` and `state_inspection_continuations.feature`, which hands a continuation back through another node and after its issuer restarts, changes each of its characters, shortens it, uses it with another read and rotates the secret, and looks for every spelling of the secret, before and after a rotation, in command output, every node's metrics and a backup archive. `describe_summary_stream.feature` has a `DESCRIBE` wait for a node that has only just started, for longer than a read may take. `returned_server_outdated_list.feature` has a read and a delete wait on a node that took over with an outdated table of branches, until it has the current one, and a read wait on a node that keeps a relay's record of a branch it has not heard of yet. `state_table_changes.feature` deletes keys and records of interleaved branches while events keep arriving, checks that leading-key and range conditions examine only the selected branches on one and three nodes, calls statements off half way, and runs them beside an alteration, a stop of the domain, a move, a change of the partition count and a stop of the unit's node. It also cuts the server that has the records off from the one that keeps the list of branches: a delete and an update wait for the list that names a branch which began meanwhile, and a delete reaches the records of branches that moved meanwhile, with `PARTITIONS n` and with inherited partitions, while a read shows the record of one whose server heard only that it left. Two three-node scenarios also lose the server keeping a new inherited partition's branch list before its replica has a moved branch, verifying that both `DELETE` and `UPDATE` reach that branch's row before the next owner's periodic scan runs. It sends one through the CLI, which Ctrl-C ends, and one through the web console. `state_table_updates.feature` corrects records of interleaved branches: processors and a generator read the corrected value from their next batch on, an older record of the source leaves it and a newer one replaces it, a list the record cannot take is refused before anything changes, a record the list fails on stays while the others change, and an update that ends early leaves the records it did not reach. `inferencer_state_changes.feature` deletes and updates carried inferencer state on one and three nodes (`DELETE` resets a branch to `INITIALIZE`, `UPDATE` preserves bit-exact `F32` values). `wasm_state_changes.feature` deletes and updates guest-declared WASM state tables on one and three nodes between callbacks without refusing input or discarding `REQUIRED WAIT` work, covers guest refusals and traps, and verifies that `RESET WASM PROCESSOR ... STATE` is removed |
| Shuttle | Continuations sealed while a rotation replaces the secret: each is sealed under one generation, at least its read's, opens under it and no other, and the seal never returns to an earlier secret, so the rotated key is derived once and counts every continuation sealed under it (`shuttle_a_rotation_while_continuations_are_sealed_and_opened_seals_each_under_one_generation`); the branch task's answer to a read, whole batches in arrival order or a refusal after the end, also while a batch is under way, over the production owner and its driver of commands beside a batch (`shuttle_a_branch_inspection_answers_whole_batches_in_arrival_order_or_is_refused_after_the_end`); an answer while a batch waits for room only the answer releases, with a planned stop that waits for that batch and a drop that does not (`shuttle_a_branch_answers_an_inspection_and_takes_a_stop_while_its_batch_waits_for_room`); reads racing the end of a reorderer's key, before its handoff or before its rows arrive as during a domain pause's drain, while every held row leaves once in the order of the key that admitted it and a key that continues keeps them (`shuttle_a_branch_whose_key_ends_releases_every_held_row_once_in_the_order_that_admitted_it`); a partition's table read page by page on its owner's node and on a follower while branches begin, are evicted and expire, which passes a branch that lives throughout exactly once (`shuttle_a_read_in_pages_passes_a_lasting_branch_once_while_others_come_and_go`); a page that waits until its node has taken over the unit it reads and shows the branch tables it walks, whenever each of them comes and also when a move replaces one of the partitions (`shuttle_a_page_goes_on_once_its_node_shows_the_tables_it_walks`), and that lists nothing by a table that may lack a branch its unit restored (`shuttle_a_page_lists_nothing_by_a_table_that_may_lack_a_restored_branch`); a page beside a branch that moves to the page's unit, whatever the node hears of the move: the page never leaves the branch out once a table here told of it or the unit takes it over (`shuttle_a_page_never_leaves_out_a_branch_that_moves`); a relay's unit that keeps the record of a branch its node's table does not name, so that whoever finds the record has to wait for the owner's next table (`shuttle_a_kept_row_is_never_found_beside_a_table_that_lacks_its_branch`); a WASM scratch-instance state-table read observing whole newest saves beside concurrent live callbacks and snapshot saves (`shuttle_scratch_state_read_sees_whole_newest_save_beside_live_callbacks_and_saves`). The checks of `runtime::state_change::shuttle_tests` run a delete over the production branch task, supervisor and relay state task beside a batch, a publication, the removal of a branch, a planned move, a pause of the domain, the take-over of a record by its new unit, a commit and its own cancellation, and hold it to removing each row at most once and counting exactly the rows that went. An update runs over the relay state task beside a newer and an older record, the removal of the branch, the take-over of a record by its new unit and the end of the task: no correction replaces a newer record or is lost to an older one, each record is corrected at most once, and the count is exactly the records that changed. Three WASM state-change checks race `DELETE`/`UPDATE` against concurrent live callbacks and saves, guest traps with recovery from the newest save, and branch eviction with a cancelling transaction. Two statements choose their branches beside a branch that their unit takes over, while the node can miss any news of it, and neither passes over the branch (`shuttle_a_statement_never_passes_over_a_branch_its_unit_takes_over`). A statement recovering an orphaned given-away branch on a replacement owner races concurrent takeover questions, maintenance catalog passes, claims, and capture holds (`shuttle_a_statement_recovers_a_released_branch_racing_takeover_passes_and_claims`). [Data-Plane Concurrency](./data-plane-concurrency.md#protocols-and-their-checks) lists them |
| Turmoil | Materialized pages recovering after a partition and lost stream chunks (`materialized_inspection_pages_recover_after_partition_and_lost_stream_chunks`); between whole nodes, a relay read to its end in small replies while one of its partitions moves, when the reading node learns of the move later than the former owner and when it can no longer reach that former owner (`whole_nodes_read_a_partitioned_relay_to_its_end_while_a_partition_moves`), and a WASM guest-declared state table read through another node with `branch.` and `state.` `WHERE` filters (`whole_nodes_read_wasm_guest_state_table_from_remote_owner`). A delete whose owner is cut off from the node that asked, starts again, or gives the units away reports each key once, and changes nothing while the owner can't reach the node that keeps the branch tables (`whole_nodes_delete_each_state_row_once_while_its_owner_is_cut_off_restarts_or_gives_it_away`), a WASM guest state change whose owner is cut off reports accurately (`whole_nodes_change_wasm_guest_state_while_owner_cut_off`), and one that is called off ends while its owner cannot be reached (`whole_nodes_end_a_called_off_delete_while_the_rows_owner_cannot_be_reached`) |
| Bolero | The order of branch keys against a reference model, their positions and the ranges a condition seeks (`branch-key-order`, `branch-key-order-conformance`, `branch-key-position`, `branch-key-range`, `branch-table-order`, `branch-table-key-conformance`); pages that together hold every row of a unit once (`state-table-pages`), also while its keys move to the units of another partition count, whoever places them (`state-table-moving-keys`), and every key a deduplicator remembers, also when keys around them are forgotten between two pages (`deduplicator-key-order`); and lossless round trips of the envelope, the published processor sections, the state-table cursor, the page and count messages, the guest's state-table declarations, scan/delete/update requests and replies and checked batches on both sides, the host views and the Python enums, with malformed input refused by type (`client-state-inspection`, `client-published-processor-sections`, `state-inspection-cursor`, `state-inspection-sealed-continuation`, `state-inspection-sealed-continuation-malformed`, `interconnect-state-table-page`, `interconnect-state-table-page-malformed`, `interconnect-state-table-descriptor-room`, `interconnect-state-counts`, `interconnect-state-counts-malformed`, `interconnect-wasm-state-inspection`, `interconnect-wasm-state-inspection-malformed`, `wasm-state-tables`, `wasm-host-state-tables`, `wasm-guest-checked-batch-malformed`, `client-host-inspection-views`, `client-python-inspection-enums`). For a change: the report through the wire, the shared host runtime and the Python and JVM bindings, the messages between nodes, wire and messages with damaged input too, the pages a unit walks in key order against a reference model while keys move between pages, also those its node has only heard leaving, and the rounds a statement makes over the units of a partition transition against a model of the keys (`client-wire-state-change`, `client-wire-state-change-malformed`, `client-host-state-change`, `client-python-state-change`, `client-jvm-state-change`, `interconnect-state-change`, `interconnect-state-change-malformed`, `state-change-pages`, `state-change-rounds`) |
| Kani | The decision about a branch whose state moved between two units while a change ran, or of which two units each have a state of their own, for up to three visits of its key and every pair of starts: a state is changed exactly when no visit changed it before, and no branch is passed over that nobody changed (`moved-key-claimed`, `moved-key-own`, `moved-key-unknown-origin`, `moved-key-without-state`) |
| Chaos | Every `SHOW ... STATE` family read through the packaged CLI while the three-node `owner-crash` fault kills the state owner and it recovers ([State Inspection During Failover](./cluster-chaos.md#state-inspection-during-failover)). A delete of all records while the server that has them can't hear of a branch that moved, with three servers and their packaged image ([Missed Rows](./cluster-chaos.md#missed-rows)), after the server with a new inherited partition's branch list crashes for good before its replica has the moved branch ([Lost List Owner](./cluster-chaos.md#lost-list-owner)), and a WASM guest table `DELETE` under `MODE NO ACK`, retrying sources and `REQUIRED WAIT` traffic with zero lost, duplicated or refused records on five consecutive release runs and one diagnostic run (`wasm-state-delete`) |
| Benchmark | `just bench-state-inspection`: the cost a concurrent reader adds to a materialized relay owner and a window branch, at the default row bound and near the session transfer bound; `just bench-processor-branches`: what a junction's, a reorderer's and a correlator's branch task spends on each batch, the ready copy included; `just bench-state-units`: what a whole deduplicator unit and a whole materialized relay unit spend on each batch while no change runs on them |
| Client conformance | The Python, Ruby and JVM suites' cluster-tier inspection tests and the C suite's contract read the typed envelope through each binding, and the report of a change in which one branch failed, one that was cancelled and one that applied. The C, Java, Python and Ruby suites also correct a materialized relay's records with an `UPDATE` that fails in one branch |

## Adding A Readable State

A new kind of runtime state, a new section, count or bound of an existing kind joins this contract
in the change that adds it:

- a `SHOW <kind> <name> STATE` head through the shared clauses, or a new section of an existing
  head, with parse, negative and completion tests;
- a source on the owner that finds what one branch holds by the branch's key, in published or
  batch-boundary state and without a recurring lock, map or wait, and says what taking each row
  allocates. The shared reader does the rest: the walk in key order, the seek, the condition, the
  bounds, the memory and the position;
- the order of a branch's rows, and a position for each: a value the row keeps for as long as it
  exists, never a count of the rows before it;
- the section's name and fields in the vocabulary, its sensitivity derived from what it reads, and
  its counts' meaning stated in its owning chapter;
- whether the node's work built the state or its rows are messages that wait to be sent, and the
  changes a statement may make to the table, which its declaration does not compile without;
- the row position in the page operation's descriptor and in the continuation, the wire tables when
  the kind has typed facts, and their Bolero properties;
- `DESCRIBE` counts for the entity that holds it;
- the Rust client, every host binding and guide, and the CLI's standalone JSON mode;
- red-first one- and three-node scenarios with two branches, a Shuttle check when a task answers the
  read, and chaos coverage when the state is a branch-local runtime-state kind;
- this chapter, the owning manual section and the Plexus skill's routing.

A table that begins to accept a change adds, in the same change, the task's step between two batches
that applies it and publishes the result, the lookup that finds each branch's state through the unit's
own task, also while branches move between partitions, the table's columns for the condition and, for
an `UPDATE`, the ones its `SET` list reads and sets, one- and three-node scenarios with two branches,
a Shuttle check of the change against a batch, a publication and the end of the branch, and the
table's row in [Tables That Accept A Change](#tables-that-accept-a-change).
