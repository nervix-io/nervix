# State Inspection

*Plexus, the Nervix graph definition language.*

A running graph holds state: the latest row of every branch of a materialized relay, the keys a
deduplicator remembers, the rows a window retains, the rows a reorderer holds back, the records a
correlator waits to match, the named state an inferencer carries and the saves of a WASM guest.
State inspection lets an operator and a program read that state while the graph runs. One family
of Plexus statements, `SHOW <kind> <name> [MATERIALIZED] STATE`, reads it. A complete read has a
typed `StateInspection` value. WASM state reaches the reader as records while the command runs.
A second family changes rows that a read lists, while the graph keeps running: `DELETE <kind> <name>
[MATERIALIZED] STATE` removes them, and `UPDATE <kind> <name> [MATERIALIZED] STATE` corrects them.
[Changing State](#changing-state) describes both.

The central rule is that a read is answered by the owner of the state, from what the owner has
already published or holds at a batch boundary, within bounds the owner enforces before anything
crosses the network, and that reading never changes the state it reads. A read names the cut it
saw, counts the whole selection it was asked for, returns at most one bounded page of it, and
fences its continuation to that cut, so a reader never combines two cuts by accident.

This chapter describes the architecture end to end and owns the contract every state read shares.
Each surface keeps its own detail: [Runtime Nodes](./processors.md) and
[Relay](./relay.md#inspect-materialized-state) own the statements and the rows of each kind,
[Client Session Protocol](./client-session-protocol.md#state-inspection-envelope) owns the wire
tables, [Cluster Interconnect](./interconnect.md#materialized-inspection-page-operation) owns the
page operations between nodes, [Data-Plane
Concurrency](./data-plane-concurrency.md#materialized-inspection-capture) owns how an owner captures
state beside the work that changes it, [Node Settings](./node-settings.md#state-inspection-capabilities)
owns the bounds, [WASM Processor Guests](./wasm-processor-guests.md#state-description) owns the
guest's description export and [WASM State And Recovery](./wasm-state.md#observability) the
guest-state facts.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | State inspection models | Complete counts for `DESCRIBE` and paged reads, flat state-table column scopes (`Partition`, `Branch`, `State`, `OrderingKey`), the read origin and its `live` or `stored` stage, the typed refusal reasons (including `unknown_table`, `unknown_column`, `invalid_condition` with optional detail), the section/table identities of every processor kind, a resolved selector that keeps only a branch fingerprint, continuation positions, the partition census catalog and the three inspection capabilities' setting definitions. |
| Language | Plexus | The `SHOW ... STATE` heads and the clauses they share: required `<table>`, optional `WHERE <condition>`, `LIMIT` with its `AFTER` continuation and `FORMAT` for the six flat state-table kinds (`ShowRelayMaterializedState`, `ShowProcessorState`), and the `FOR` selector for `ShowWasmProcessorState`. |
| Engines and infrastructure | The VM frontend and runtime | Lowering `WHERE <condition>` under the state-table scope policy (`partition: U32`, `branch.<field>`, `state.<column>`, `ordering_key.<field>`, `correlation_key.<field>`) with Rust-style numeric literal type inference, compiling once before planning, and applying the predicate over projected Arrow batches behind `CpuSemaphore::DataPath`. Lowering a `SET` list over the fields of one row (`state.<column>`, `branch.<field>`), and computing its values the same way. |
| Engines and infrastructure | The client wire | The `StateInspection` FlatBuffers tables (`StateInspectionPage`, `StateTablePage`, and `StateInspectionRefused` with optional detail), the Row sections written straight from Arrow columns by the shared Row encoder, and the text and JSON projections of the same value. |
| Engines and infrastructure | The interconnect | The three bounded page operations a coordinator asks a unit's owner with: materialized, processor and WASM state pages. |
| Engines and infrastructure | The continuation codec | The canonical encoding of a read's cursor, per inspected kind, and the sealing that binds it to its read: the key each node derives from the cluster's continuation secret, the sealed token's layout, and opening a token only for the read it was sealed for. |
| Engines and infrastructure | Consensus | The cluster's continuation secret: 256 random bits replicated to every node, installed when the cluster is first formed and replaced by `ROTATE CONTINUATION SECRET`. |
| Engines and infrastructure | The WASM host and the guest protocol | Rendering a guest's description of its newest save on a scratch instance, and the `StateDescription` payload the guest returns. |
| Vocabulary | The state declaration | For every kind of graph node, each state it keeps, whether the node's work built it or its rows are messages that wait to be sent, the tables it is read as, and the changes each table accepts. |
| Decisions | The target and the turns of a change | Which units a statement concerns, whether a later schedule still holds the target it was planned for, and the order in which units take their turns while branches move between partitions. |
| Data plane | The owners of the state | Answering a bounded read: the materialized relay state, the deduplicator, window and inferencer generations a branch publishes, the reorderer and correlator branch tasks, and what a WASM processor's branches publish of their guest state. Changing the rows of one page of a unit's branches, each branch by the task that keeps its rows, and computing the values a `SET` list gives them beforehand. |
| Control plane | The inspection coordinator | Planning a read against one committed schedule, routing each execution unit to its owner, the census during a partition transition, fencing continuations, assembling the page and the `DESCRIBE` counts of stateful processors. The licensing policy answers `DESCRIBE LICENSE` the same way. |
| Control plane | The change coordinator | One statement that changes a table: checking it before any effect, following each unit to the node that runs it, ending it early, and the report of what each partition did. |
| Edges | The session service and the clients | Encoding the whole reply under the session's limits, the Rust client and the host bindings that keep the typed envelope, the CLI's standalone JSON mode, and the web console, which shows the text projection. |

## The Statement Family

```text
SHOW RELAY <relay> MATERIALIZED STATE <table> <table_clauses>
SHOW DEDUPLICATOR <deduplicator> STATE <table> <table_clauses>
SHOW REORDERER <reorderer> STATE <table> <table_clauses>
SHOW CORRELATOR <correlator> STATE <table> <table_clauses>
SHOW WINDOW PROCESSOR <window_processor> STATE <table> <table_clauses>
SHOW INFERENCER <inferencer> STATE <table> <table_clauses>
SHOW WASM PROCESSOR <wasm_processor> STATE <wasm_clauses>

<table_clauses> :=
  [ WHERE <condition> ]
  [ LIMIT <n> [ AFTER '<continuation>' ] ]
  [ FORMAT TEXT | FORMAT JSON ]

<wasm_clauses> :=
  [ FOR ALL BRANCHES | FOR UNPARAMETRIZED | FOR BRANCH KEY { <field> = <literal>, ... } ]
  [ LIMIT <n> [ AFTER '<continuation>' ] ]
  [ FORMAT TEXT | FORMAT JSONL ]
```

The head names the inspected entity by its Model kind, as every addressing statement does; a relay
adds `MATERIALIZED` because materialized state is the one state a relay has. The six non-WASM
statements require the table name (even for a kind with one table), accept an optional `WHERE`
condition in place of `FOR`, and return one flat `StateTablePage`. Completion offers the tables of
the named kind and the `WHERE` scopes (`partition`, `branch.`, `state.`, `ordering_key.` on a
reorderer's `pending` table, and `correlation_key.` on a correlator's `left` and `right` tables). A statement reads the
session's active domain and fails without one. Any node serves it: the node a session is attached
to coordinates the read and asks the owners, so a state read is never forwarded to the leader.
`DESCRIBE LICENSE` returns `StateInspectionPage` on the same envelope for the cluster's licensing
state, and `SHOW OPERATIONS` for its waiting operations, both with no domain and no clauses.
The leader serves `SHOW OPERATIONS`, because it alone knows what a `STOP` waits for and runs every
`SYNC`.

| Statement | State it reads | Tables / sections |
| --- | --- | --- |
| `SHOW RELAY ... MATERIALIZED STATE <table>` | The materialized row of every branch group | `record`: the relay's fields, then the row's low and high ingestion watermarks |
| `SHOW DEDUPLICATOR ... STATE <table>` | The keys each branch remembers | `keys` |
| `SHOW REORDERER ... STATE <table>` | The rows each route of a branch holds back | `pending` |
| `SHOW CORRELATOR ... STATE <table>` | The records each side of a branch waits to match, each with the key it waits under | `left`, `right` |
| `SHOW WINDOW PROCESSOR ... STATE <table>` | The inputs and metadata each branch's window retains | `rows`, `header`, `accumulators` |
| `SHOW INFERENCER ... STATE <table>` | The record of state schema fields each branch carries | `header`; `state`, one row per branch with one typed column per state field |
| `SHOW WASM PROCESSOR ... STATE` | The guest-state facts of each branch, with the revisions of its newest save and of the copies on the disk and each replica, and the guest's description of that save | None: typed WASM facts on `StateInspectionPage` |
| `DESCRIBE LICENSE` | The published licensing policy | `summary`, `capabilities`, `transitions` (`StateInspectionPage`) |
| `SHOW OPERATIONS` | The requests for an operation that still wait, and what each waits for | `operations`, `waits` (`StateInspectionPage`) |

[Runtime Nodes](./processors.md#inspect-remembered-keys) and
[Relay](./relay.md#inspect-materialized-state) define each table's columns, order and meaning, and
[Cluster Licensing](./node-settings.md#cluster-licensing) those of `DESCRIBE LICENSE`, one typed
column per fact. [Ending A Waiting Operation By
Hand](./domains-and-time.md#ending-a-waiting-operation-by-hand) defines those of `SHOW OPERATIONS`.
In its `waits` section, `id` and `node` are optional columns: a row without an `id` counts for every
request of its domain's stop, and a row without a `node` names an entity that no server runs.

### Filtering with WHERE and direct lookups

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
operations remain strictly typed. An unknown table is refused before reading as `unknown_table`
with the kind's offered tables; an unknown column is refused as `unknown_column` with the table's
offered columns; referencing `partition` or `branch.` on an unparametrized node, or any
non-boolean or ill-typed condition, is refused as `invalid_condition`. A `DECIMAL` column compares
only with another `DECIMAL`, of any digits: no literal writes one yet, so a condition that compares
one with a number or a string is ill-typed, and no equality fixes a decimal key field for a direct
lookup.

Before reading, the planner inspects the condition for direct-lookup pruning:
- `partition = <literal>` restricts the read to that single partition's owner.
- Fixing every branch-key field by equality uses direct branch lookup on the owner (and prunes to
  one partition when the parametrizer is not in a partition transition).
- Contradictory partition or branch equalities return an empty table without contacting any owner.
- All other predicates walk branches through each partition's table. On the owner, only columns
  referenced by `WHERE` are projected from the published Arrow generations, the VM evaluates the
  predicate behind `CpuSemaphore::DataPath`, and `LIMIT` counts matching rows so nothing past the
  limit is built or transmitted. Stored-copy reads filter identically. Unfiltered reads perform no
  VM work.

A row matches when the condition is true for it. A row for which the condition is null does not
match, and neither does one on which the condition fails, as `100 / state.reading > 10` does on a
reading of zero. A read leaves such rows out. A change treats the failure differently, because it
cannot tell whether the row was meant: [What A Condition Selects](#what-a-condition-selects).

`SHOW WASM PROCESSOR ... STATE` and `RESET WASM PROCESSOR ... STATE` continue to use `FOR ALL
BRANCHES`, `FOR UNPARAMETRIZED`, and `FOR BRANCH KEY { <field> = <literal>, ... }`.

### Limits and formats

`LIMIT n` bounds the data rows of one reply and must be positive. Without `LIMIT`, a read returns at
most the serving node's `state-inspection-max-rows`, or the session's collection bound when that is
smaller; a larger `n` is refused as `invalid_limit`. A WASM read counts entries instead of rows. The
default format is text. Ordinary state reads offer `FORMAT JSON` for one document. WASM state
offers `FORMAT JSONL` for independently readable lines. Both WASM formats use the same typed
records, and a client can fold a completed sequence into the usual page.

## How A Read Is Answered

A read passes through the same stages for every kind.

1. **Parse.** The statement becomes its Model, with the selector, page request and format.
2. **Plan.** The coordinator takes one committed runtime state, the domain's schedule and its
   control revision, and checks the read against it: the entity exists with the inspected kind,
   it has the state the statement reads, its schema and parametrization are resolved, the selector fits
   its parametrization, the limit fits the bounds, and a continuation opens under the cluster's
   continuation secret for this very read.
3. **Route.** The entity's execution units are read in unit order. Each unit's owner is the node
   the schedule runs it on, or the coordinator itself for a unit that runs on every node; a unit no
   live node runs has no owner to ask. The coordinator reads a unit it owns itself in place, and
   asks another owner through a page operation that names the domain, the entity, the unit, the
   committed control revision, the resolved selector, the position, the limits and the owner's
   exact process, and for a page of rows the schema fingerprint.
4. **Capture.** The owner checks that it is that process, that its committed state is still at
   that revision and schema and that it runs the unit, and reads the state from its source for that
   kind. Selection, counting and the limits apply on the owner, so only the selected page crosses
   the network.
5. **Assemble.** The coordinator adds each unit's complete counts to the page's, keeps at most the
   requested rows and the section bound, and issues a continuation when selected state remains.
6. **Reply.** The session service encodes the whole reply under the session's actual limits before
   it queues a byte. A state page that does not fit is replaced by a typed `reply_too_large`
   refusal in the requested format.
7. **Project.** The message is the text or JSON projection of the envelope, written within the
   session's string bound; clients keep the envelope itself.

The whole read, every unit and page included, runs under the serving node's
`state-inspection-read-timeout`, counted from when the read began.

### Sources by kind

| Kind | What the owner reads | Rows the counts and `LIMIT` count | Bytes the counts report | What a continuation is fenced to |
| --- | --- | --- | --- | --- |
| Materialized relay | Shared Arrow views of the unit's materialized rows, captured under the relay's assignment barrier; a stopped domain's stored state | One row per branch group | The rows' logical payload bytes | The committed control revision, the schema, every captured source lifetime and row watermark (the cut fingerprint), and the last branch and offset |
| Deduplicator | One immutable published generation per selected branch, with expired keys excluded at one domain-clock reading | Remembered keys | The key values and their `seen_at` timestamps | Each branch's publication and visible expiry prefix |
| Window processor | One immutable published generation per selected branch | Retained inputs only | The `MAX STATE SIZE` charge of the retained state | Each branch's publication and lifetime |
| Inferencer | The record generation each selected branch published | `state` rows only | The declared fields' bytes of each selected branch | The publication cut, the owner incarnations, the committed revision and the selector |
| Reorderer | A bounded copy of what the branch task held at the end of its last event | Held rows, once per route that holds them | The logical Arrow bytes each route charges against `MAX BATCH SIZE` | Every read branch's lifetime and the events it handled |
| Correlator | A bounded copy of what the branch task held at the end of its last event | Pending records of both sides | The batches the pending records keep alive, each counted once | As for a reorderer |
| WASM processor | The unit's committed guest-state lifetimes, latest reset and recoveries, the newest save each branch published with how far its copies have come, and a scratch render of each returned save | None: `LIMIT` counts branch entries, `branches` counts the selected branches and `rows` is zero | Zero | The committed control revision the read was planned at |
| License | The published licensing policy revision and its committed usage | Rows of its three sections | The sections' bytes | No continuation: one complete page |

Published generations are immutable, so a read of a deduplicator, window, inferencer or
materialized relay never waits for the branch task. The rows a reorderer or correlator holds are
owned by their branch task alone, so the read asks the task through its existing request channel.
A reorderer branch also publishes its rows, for its replicas and for a restart, but at most once per
`--runtime-state-publication-interval`, so a read shows what the task holds and never that copy.
Each route and each side keeps an immutable journal of what it holds, and the task answers at
once, even while a batch of it waits for a worker or for memory, with a snapshot of that journal
taken at the end of its last event; the reader copies the selected rows from it on its own task.
The WASM read never touches the instance that processes input.

### Resident memory

The typed `counts.resident_memory` object reports `private_bytes` and `shared_input_bytes`
for the selected state of a deduplicator, reorderer, correlator, window processor, stateful
inferencer or materialized relay. These counts cover every selected row or key, including the
ones beyond the page limit. Each execution unit's report counts a shared Arrow allocation once,
even when rows from several branches or slices refer to it. The page total adds the unit reports.
For an exact reading across all units of one graph node on a server, use the graph-node metrics.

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

While a partitioned entity's partition count changes, a branch can be held by its old partition and
claimed by its new one. A materialized relay, deduplicator, window or inferencer read first takes a
census: it asks each captured owner for a count-only answer with its complete catalog of selected
branch fingerprints, and chooses for each branch the one partition that serves it, the current
partition when that partition has installed the branch and its holder otherwise. It then asks each
owner for pages that exclude the copies chosen elsewhere. Each page names its catalog again, and a
catalog that changed since the census refuses the read as `not_ready`, as do two holders with no
installed claimant, so a read during a transition never returns a missing or duplicated branch.
Reads outside a transition carry no catalog. [Data-Plane
Concurrency](./data-plane-concurrency.md#processor-state-inspection-requests) owns the census and
its exclusion rules.

### Stopped domains

A stopped domain keeps its placement but runs no unit. A materialized relay read of a stopped domain
reads the stored state without starting the domain, and its origin reports the `stored` stage. The
rows a reorderer or correlator holds are read only from their running branch tasks, so a read of a
stopped one is refused as `owner_unavailable`, and its `DESCRIBE` reports every count of every unit
as unavailable for the same reason. That includes a reorderer whose stop was enforced: the rows of
its last snapshot show again once `START` runs its branches.

## The Envelope

`StateInspection` names the inspected entity and carries exactly one result: a `StateTablePage`
(`Table`), a `StateInspectionPage` (`Page`), or a typed refusal (`Rejected`).

- **Entity.** A domain node, its domain and node reference, or the cluster license or the cluster's
  waiting operations, which have neither a domain nor a Model name.
- **Table (`StateTablePage`).** Returned by `SHOW ... STATE <table>` for materialized relays,
  deduplicators, reorderers, correlators, window processors and inferencers. Carries the `table`
  name, ordered flat `columns` (each pairing a typed scope — `Partition`, `Branch`, `State`,
  `OrderingKey` or `CorrelationKey` — with its unmodified `SchemaField`, rendered as `partition`,
  `branch.<field>`, `state.<column>`, `ordering_key.<field>` or `correlation_key.<field>`), verified unparametrized `NXRB` Row frames matching those columns positionally,
  `rows` counting the rows returned in this reply, and an optional `continuation`. Unfiltered
  totals, branch counts and resident memory live in `DESCRIBE`.
- **Page (`StateInspectionPage`).** Returned by `DESCRIBE LICENSE`, `SHOW OPERATIONS`, and
  `SHOW WASM PROCESSOR ... STATE`. Carries complete counts, unit count, ordered unit entries
  (owner, replicas, read origin, counts, sections or WASM facts), an optional continuation, and
  for WASM the processor's pinned module.
- **Rejected (`StateInspectionRefusal`).** Carries the typed refusal `reason` and an optional
  human-readable `detail` (such as the offered tables for `unknown_table` or offered columns for
  `unknown_column`).

The text projection for `StateTablePage` prints the entity, `table: <name>`, `rows: <count>`, one
compact JSON line per row keyed by each column's scoped display name (`partition`, `branch.<field>`,
`state.<column>`, `ordering_key.<field>`, `correlation_key.<field>`), and `continuation: <token>`
when more rows remain. The JSON projection
serializes the same value with `outcome: "table"`, `table`, `columns`, `frames`, `rows`, and
`continuation`, with every cell typed identically to `StateInspectionPage`. Neither projection is a
second report: both are rendered from the verified envelope, on the server, for the command's
message.

## Continuations

A page that leaves selected state unread carries a continuation, and
`LIMIT n AFTER '<continuation>'` reads the next page. A page can end before `LIMIT` rows, when the
reply's bytes or the owner's memory share end it, and still carry a continuation.

The continuation is a sealed token. A client hands it back verbatim; it can neither read the
position inside it nor change it, because the cluster encrypts and authenticates it with a secret
only the cluster knows. The token works through any node and after restarts, and only for the read
it was issued for.

Inside the seal, a materialized relay or processor cursor names the schema fingerprint, the
committed control revision, the cut fingerprint of every captured source and the position, either
after a whole unit or a unit, branch and row offset within it. A WASM cursor names the committed
control revision, the unit and the last entry returned. The read the cursor belongs to (which
statement, the domain, the inspected entity and the resolved selector) is not stored in the token:
it is bound to the seal as associated data, so a token opens only for that read.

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

A resume is a new read under the same fences. It must use the same statement head and selector,
and it is refused as `stale_continuation` when the token does not open, which is when it was
changed in any byte, shortened, written in another encoding, sealed for another kind, entity,
domain or selector, or sealed under a secret that was replaced since, or when it names a revision,
schema, unit, source lifetime, publication or position the owner no longer has. The refusal gives no
detail of which. A refused resume starts again from a first page; its rows are never combined with
the abandoned sequence. Nervix keeps no cursor or page cache between requests and promises no
snapshot that spans requests: each page is captured afresh and accepted only when its fences still
hold.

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
| `stale_continuation` | The continuation does not open for this read (it was changed, shortened, sealed for another read or under a secret replaced since) or any of its fences changed, or a change committed between planning the read and the owner's answer | Start a new read |
| `owner_unavailable` | A unit has no running owner, as a stopped domain's reorderer or correlator has none, its owner or branch is stopping, or the owner's page could not be opened before the read's deadline or before liveness ended the owner | Read again once the unit runs |
| `not_ready` | The owner cannot answer yet: a unit still restores its branches, a partition census raced a branch's installation or removal, the entity's schema or parametrization is not resolved, or the owner admits no more work; or the page needs a continuation before the new cluster's leader committed its continuation secret | Read again |
| `deadline` | The whole read passed `state-inspection-read-timeout`, or a receiver found no memory for a page before it; a summary in `DESCRIBE`, which has no time limit, never reports it | Read again, or with a smaller `LIMIT` |
| `reply_too_large` | A page, or a single row, could never fit the owner's or receiver's memory class or the snapshot section bound, the message projecting the page exceeds the session's string bound, or the complete reply exceeds the session's reply bound | Ask for fewer rows; a single oversized row cannot be read |
| `unknown_table` | The statement named a table that the inspected kind does not offer | Choose one of the offered table names listed in the refusal detail |
| `unknown_column` | `WHERE` referenced a `branch.` or `state.` column that the table does not declare | Choose one of the offered column names listed in the refusal detail |
| `invalid_condition` | `WHERE` referenced `partition` or `branch.` on an unparametrized node, used an unavailable scope, or failed type/range checking | Fix the condition expression and retry |

## Bounds And Memory

Three node capabilities bound a read: `state-inspection-max-rows`, the rows of one reply;
`state-inspection-max-sections`, its sections; and `state-inspection-read-timeout`, the elapsed time of the
whole read. [Node Settings](./node-settings.md#state-inspection-capabilities) owns their defaults and
validation. Each serving node enforces its own bounds, and the coordinator also holds the reply to
the session's limits: its collection bound for rows and sections, its string bound for the
continuation and for the message, and its transfer bound for the whole reply. A processor page also
keeps every body within the owner's snapshot section bound, a WASM page within one Commands
payload, and a guest render within the processor's guest limits and the host's guest buffer.

A read takes the memory it needs from the bounded executor's classes, and a full class holds it
back; a full class never refuses it. The owner captures and encodes a page within allowances of the
state-read, restore metadata and bulk classes, taken in that order while it holds nothing of them.
Every capture, encoding and decoding of a page that cannot yield and is larger than an inline job
waits for the control permit, on the owner and on the reader, so a read never waits behind the data
work whose state it reads, even while every data-path permit is held.
The first row of a page is required, and the read waits for room for it; every later row joins only
while the share has room for it now, so a page ends where the share's room ends, with complete
counts and a continuation. A window no batch has reached since its unit was restored is still the
checkpoint its store keeps, and a page of its unit opens every such window to count it. Each one's
metadata and columns are required too, so a share without room for the next one runs the page again
within a larger share.

What a read keeps from one page to the next, an inferencer's layout and the census of a [partition
transition](#partition-transitions), is charged to state-read memory, the class it takes first, and
it keeps no bulk memory. A read that keeps a census admits it together with one share of that class
for the pages its own node serves, while it holds nothing. A page the share has no room for, or a
census its class has no room for, ends the attempt: the read gives everything back, waits for what
the attempt needed, and reads again within the read's deadline.

A receiving coordinator admits a page's memory one step ahead of what spends it: the descriptor's
length first, then everything the bodies take, before it reads a body. Processor pages charge for
the selected column buffers, the views and indices that gather them, and the stored run records that
name their branches. Inferencer pages size their column builders for the accepted records and
headers. Materialized pages charge a requested key catalog by its representation and set aside,
for each selected row, what encoding that row into the page's container adds; their receiver admits
the container's length and what opening a container of the layout the descriptor declares takes,
which bounds what its rows keep from its sections' lengths. Owner pages add the descriptor and Arrow body charges when they send the page to another
node. The reader reports what its current bulk memory can hold with the bodies' decoding charge. The
owner stops before an optional row that would exceed that room. The reader can wait for memory to
receive the first row. Only a size the whole class could never hold is refused, at once, as
`reply_too_large`; a receiver that finds no room before the read's deadline refuses it as
`deadline`. Each step's charge comes from the charge rule of the owner that spends it. [Cluster
Interconnect](./interconnect.md#processor-state-page-operation) and [Data-Plane
Concurrency](./data-plane-concurrency.md#materialized-inspection-capture) own those steps.

The message is a control-plane buffer bounded by the session's string bound, the bound the reply's
encoding applies to it, and takes no memory class, since control-plane memory has no pool. The node
writes the text or JSON projection through a writer that refuses to grow past that bound, so a
projection that does not fit is never built whole: the read answers `reply_too_large` in the
requested format at once, as the reply's encoding would, and a projection that fits is exactly the
one written without a bound.

## Deadlines And Liveness

The read's deadline is the deadline of its caller, the coordinator that holds the statement and
waits for the answer: each page operation carries the read's deadline as the caller's deadline of
its exchange and the time that remains of it in the request, the owner ends its page when that time
has passed, the whole read ends at its own deadline whichever page it waits for, and no exchange has
a timer of its own. An owner never bounds a page by its own `state-inspection-read-timeout`. A summary's
count read carries no remaining time and waits as long as its owner lives. Whether an owner or its connection is gone is decided once, by the interconnect's
liveness and by membership, beneath every exchange; a page whose owner liveness ends is refused as
`owner_unavailable`. A busy or slow owner costs latency within the read's deadline, never a failure
of its own. [Liveness And Deadlines](./interconnect.md#liveness-and-deadlines) owns the rule.

A WASM read streams the entries the owner finishes under this deadline. When the deadline passes,
the serving node stops pulling and writing records and sends the typed terminal refusal. Any
complete branch record the reader already received remains usable, including its continuation.
Only a complete read reports the totals for the whole selection.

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
- A selector's key values stay in the statement: the read keeps only their fingerprint.
- Guest state is always sensitive. Nervix cannot tell which part of a guest's state derives from
  sensitive data, and a guest can hold anything, private keys it derived itself included, so a
  WASM read reports each described section's name, fields, types and row count and never a value.
  Every guest section field is marked sensitive on the wire, and a decoder refuses one that is not.

There is no clause that reveals a redacted value: no inspection statement accepts a leakage
exception, and a separate permission to read guest-state values will come later.

## The Guest's Description

The bytes a guest saves are opaque to Nervix, so a guest describes its own state through the
required `nervix_describe_state` export, which writes a `StateDescription`: named sections, each a
schema and one Arrow IPC batch. For each branch entry a WASM read returns, the branch's owner
creates a scratch instance from the pinned module, initializes it with the branch's `BranchInit`,
restores the branch's newest save, asks for the description and discards the instance.
The render runs behind the node's data-path semaphore, under the processor's `MAX FUEL`, `MAX MEMORY` and
`MAX TABLE ELEMENTS`, the host's guest buffer limit and the read's deadline. It never runs on the
live instance, so it cannot change, delay or fail the branch, and the description lags the live
instance by at most the callback in progress.

A render that fails is reported in its branch's entry, with the `state description` failure stage,
or the stage of the operation that failed before it, and its diagnostic. It never latches the live
instance, fails a save, reaches the processor's error arms or reaches a session as a runtime
error.
[WASM Processor Guests](./wasm-processor-guests.md#state-description) owns the export, the payload
and its validation; [Rust WASM Guest SDK](./wasm-guest-sdk.md#describing-state) owns
`Processor::describe_state` and its empty default.

## Summaries In DESCRIBE

A summary asks the owner for counts with a zero-row page. `DESCRIBE RELAY` for a materialized relay,
`DESCRIBE DEDUPLICATOR`, `DESCRIBE REORDERER`, `DESCRIBE CORRELATOR` and `DESCRIBE WINDOW PROCESSOR`
report each execution unit's `branches:`, row or key count and `state bytes:`. Resident counts
appear as `private state bytes:` and `shared memory held by node:`. An inferencer reports its native
tensor footprint as `private state bytes:`. A unit whose owner cannot answer reports the typed
refusal in place of each count, as in `rows: unavailable (owner_unavailable)`. `DESCRIBE INFERENCER`
reports each unit's published branches, bytes, loaded model sessions with the native memory they
hold, and persistence progress from its owner's typed summary, and a unit whose owner cannot answer
reports the same typed refusal in place of each of them, as in
`branches: unavailable (owner_unavailable)`. The processor summaries prefix a partitioned unit's
lines with its partition, as in `partition 1 rows: 1`, and the materialized relay summary with the
label of its placement line, as in `partition 1: rows: 1`. `DESCRIBE WASM PROCESSOR` reports the
default generation, the latest reset, the counts of branches whose copies or saves lag or failed and
of recoveries, and the published revision, the persisted revision and each replica's. It asks the
nodes that execute units of the processor one after another, each once for all of its units, and the
node counts, so the description holds for any number of branches. A node that is gone fails that
command, because its metrics are missing too, and the reply carries the complete description alone.
These summaries read no row, tensor, key or guest value. The materialized relay summary uses the
owner's stored state when the domain is stopped.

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
measures it per batch. An owner capture is a cold job on the bounded Bulk executor with cancellation
checks between its steps: it clones immutable published generations, or, for a reorderer or
correlator, receives the snapshot its branch task answers with through the task's existing cold-path
request channel and copies the selected rows from it. A branch task answers a read at once with what
it held at the end of its last event, also while an event waits for a worker or for memory, so a
read never sees a partial batch and never waits for one, and a task that has ended refuses it
instead. A read never refreshes a key's expiry, steps or emits a window, changes what a reorderer
releases or in which order, holds up a checkpoint, an acknowledgement or a publication, or touches a
live guest. [Data-Plane
Concurrency](./data-plane-concurrency.md#processor-state-inspection-requests) owns these protocols
and their evidence.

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
UPDATE RELAY <relay> MATERIALIZED STATE <table> SET <field> = <expression>, ...
  [ WHERE <condition> ] [ CANCEL AFTER <duration> ]
```

Without `WHERE` the statement changes every row of the table in every branch.

| Table | Accepts | What follows |
| --- | --- | --- |
| `keys` of a deduplicator | `DELETE` | The branch forgets the key, and the next row with it passes as a first row. |
| `record` of a materialized relay | `DELETE` | The branch has no record. From its next batch on, each consumer follows the `REQUIRED WAIT`, `REQUIRED SKIP` or `DEFAULT` it declares, and the next record that arrives becomes the branch's record. |
| `record` of a materialized relay | `UPDATE` | The branch has the corrected record. Each consumer reads it from its next batch on, until a newer record arrives. |
| `pending` of a reorderer, `left` and `right` of a correlator | Nothing | The rows are messages that wait to be sent. Removing one would lose it. |
| `rows`, `accumulators` and `header` of a window processor, `state` and `header` of an inferencer | Nothing | The node computes its next results from them, and no statement changes them. |

A statement that a table does not accept is refused before anything happens, and the refusal names
the tables that do accept it. The grammar therefore reads the head of every kind that has tables.

Whether the node's work built a state or its rows are messages that wait to be sent, and which
changes each of its tables accepts, are facts of the one declaration of state per kind of graph node.
The check, the refusal and the completion of a statement read that declaration. A new kind or a new
table does not compile until it declares both.

### What A Condition Selects

The condition is the one a read takes, with the same scopes, the same checks and the same [direct
lookups](#filtering-with-where-and-direct-lookups): one that fixes every branch-key field reaches
that one branch without walking the others. It is evaluated on the owner over Arrow batches.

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
4. **Walk the branches.** The owner takes the branches from the partition's branch table in the order
   of their fingerprints, up to 1,024 at a time, and finds each one's running part. A node keeps no
   other list of them, and the statement builds none of the rows it changes. A node that just came
   back may not have the table yet, and asks the node that decides about the partition for it.
5. **Judge the rows.** Each branch publishes the keys it remembers at that moment. The owner evaluates
   the condition over them away from the branch, which goes on with its messages meanwhile. A
   relay's records are published already. For an `UPDATE`, the owner then computes the corrected
   records there too.
6. **Change.** The branch's own task removes the selected keys between two batches and publishes what
   is left. Only this step and the publication before it hold up the branch's input. A relay's
   state task removes the records, or puts the corrected ones in their place, between two batches of
   its unit. A record that a newer one replaced in the meantime counts as changed, and the newer one
   stays.
7. **Report.** The reply is sent once every changed state is published, so the next `SHOW` sees it.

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

So the statement goes through the branches in ranges of their fingerprints, and takes each range in
the order the state can move. Where the count places the keys, a branch moves at most once in a
transition and never back, so it is changed once wherever its state lies when its turn comes. For
example, while `by_tenant` grows from four partitions to eight, partition 1 holds the branch `beta`
for partition 5:

1. The units that hold branches for other partitions go first. Partition 1 changes `beta`, and
   answers which branches it settled and which had left it before their turn, up to 1,024 at a time.
2. The units the branches belong in go second, and are told those answers. When `beta` arrives in
   partition 5 afterwards, partition 5 leaves it alone. Had `beta` left partition 1 before its turn,
   partition 5 would change it, and ask for its state first if it had not arrived yet.

Each answer names the start of the unit that gave it. The claim that takes a branch over names the
start that released it, so the new unit can tell a branch that was settled before it left from one
that came another way.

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

A relay's old unit keeps its copy of a record until the new unit has stored its own, and a consumer
that finds no record in the new unit reads the old copy. A record is therefore changed in its new
unit only once the old unit has forgotten its copy. Otherwise a deleted record would come back.

A unit that is being handed to another node takes no branch over meanwhile. The branch stays in the
unit that holds it until the handover has ended, and the statement waits for it.

Each range waits for its slowest unit. A unit that starts anew no longer knows which branches it took
over. If the units on both sides of one branch's move start anew in the moment between the take-over
and the old unit's forgetting, the branch can be skipped. With inherited partitions, the same can
happen to a branch that two units have, when one of them starts anew between its two turns. Once the
partition count has finished changing, a `SHOW` with the same condition lists what is left.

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
| "the partition's node refused the change" | A partition | The node that runs it could not carry the change out. Its log names the cause. |

The serving node writes one administration log line at `info` for the statement, with the target, the
table and the counts. `nervix_state_rows_changed_total` counts the changed rows of each graph node by
table, change and outcome, and the entity's `DESCRIBE` shows it.
[Metrics And Observability](./metrics-and-observability.md#changed-state-rows) defines the counter,
and the [Client Session Protocol](./client-session-protocol.md#state-change-report) the tables of the
report.

### What A Change Costs

A page keeps the published keys of its branches alive while it judges them, up to 1,024 branches at a
time, and waits for room in the bulk memory class for the batches of the condition. A branch whose
rows do not fit into one batch is judged in several. A wait for memory has no time limit, and only
the statement waits.

An `UPDATE` computes and stores the corrected records of a page chunk by chunk. A chunk has at most
1,024 records and 64 KiB of the fields its `SET` list reads, or one record that is larger alone. The
values of one chunk wait for a permit for processor time and for room in the bulk memory class, again
without a time limit. Each corrected record has its new values in memory of their own and shares the
values the list did not set with the record it was computed from, which goes once nothing reads it
any more. The state holds the corrected record as it holds one that arrived. A larger one adds to the
memory the node counts, and no update is refused for memory.

The change is made in the owner's memory. The regular snapshot saves it, and the replicas receive it
with the next publication. A change made just before its owner is lost can be lost with it, like any
other update of that state, although the statement reported it as applied. A
[`SYNC`](domains-and-time.md#saving-a-domain-on-request) sent after the statement saves and copies
at once what is left. Once it has succeeded, no loss that its level covers brings a deleted row back
or undoes a correction.

## Guarantees And Limits

A read guarantees:

- counts of the complete selected state of every unit it read, whatever the page returns;
- one captured cut per unit, named by its origin's fingerprint, from which every returned row of
  that unit comes;
- a continuation that resumes only under the fences of the cut it was issued for, and only for the
  read it was sealed for, which a client can neither read nor change;
- no partial batch of a reorderer or correlator, and no wait for the batch a branch is running,
  and no duplicated or missing branch during a partition transition;
- sensitive values redacted on every path, and guest-state values never carried;
- a reply within the serving node's and the session's bounds, or a typed refusal;
- no change to the state, its publication cadence or the work that reads and writes it.

A change guarantees:

- no effect before every check passed;
- exactly the rows its condition selects in the branches it settled, each branch once, also through
  planned moves and a partition transition;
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

- one atomic cut across units: each unit's origin names its own cut, captured when its owner read
  it;
- a snapshot across requests, a cursor cache or a page history: a changed cut refuses a resume;
- a WASM description fresher than the branch's newest save, or any guest-state value;
- inferencer header progress as a fence: persistence and replica progress may advance while the
  record stays fixed;
- metrics of its own: the command's typed outcome, its `debug` diagnostics and the `DESCRIBE`
  summaries are its observability;
- state no statement reads yet: the lifecycle of a parametrizer's branches (which branches exist,
  their incarnations and activity order) and the messages a `REQUIRED WAIT` dependency parks;
- the state of ingestors and emitters, such as Kafka domain offsets, lookup hash maps, and the keys,
  claims and parked input of a unit while its partition count changes, which are outside state
  inspection by decision (`DESCRIBE PARAMETRIZER` reports each unit's progress with them as counts,
  as [Changing the partition count](./relay.md#changing-the-partition-count) describes), nor an
  archived guest save, which `DESCRIBE BACKUP` owns.

## Clients

Every client keeps `CommandOutcome.state` apart from the message, preserves the page-or-refusal
distinction, counts, units, owners, replicas, origins, section schemas, watermark positions, frames
and continuation, and never parses text to recover them.
[Client Implementation Manual](./client-implementation-manual.md#reading-typed-materialized-state)
states what an implementation must do, the [Rust Client Library](./client-library.md#typed-state-reads)
and the host guides show the typed objects, and [Client Host
Bindings](./client-host-bindings.md#typed-inspection) owns how a binding retains frames and their
bytes. The CLI's standalone `--command` mode prints exactly one JSON document for a single
`SHOW ... STATE` statement with `FORMAT JSON`. For WASM, `FORMAT JSONL` writes each record as it
arrives. The web console displays those lines as they arrive too. See
[Command Line Client](./client-tools-cli.md#session-and-transaction-statements).

## Evidence

| Method | What it establishes |
| --- | --- |
| Cucumber | One- and three-node public scenarios, most of them with interleaved keys of two branches: `tests/features/runtime/materialized_state_inspection.feature`, `processor_state_inspection.feature`, `published_processor_state_inspection.feature`, `inferencer_state_inspection.feature`, `wasm_state_inspection.feature`, `partition_state_inspection.feature`, `native_binding_inspection.feature` and `state_inspection_continuations.feature`, which hands a continuation back through another node and after its issuer restarts, changes each of its characters, shortens it, uses it with another read and rotates the secret, and looks for every spelling of the secret, before and after a rotation, in command output, every node's metrics and a backup archive. `state_table_changes.feature` deletes keys and records of interleaved branches while events keep arriving, calls statements off half way, and runs them beside an alteration, a stop of the domain, a move, a change of the partition count and a stop of the unit's node. It sends one through the CLI, which Ctrl-C ends, and one through the web console. `state_table_updates.feature` corrects records of interleaved branches: processors and a generator read the corrected value from their next batch on, an older record of the source leaves it and a newer one replaces it, a list the record cannot take is refused before anything changes, a record the list fails on stays while the others change, and an update that ends early leaves the records it did not reach |
| Shuttle | Continuations sealed while a rotation replaces the secret: each is sealed under one generation, at least its read's, opens under it and no other, and the seal never returns to an earlier secret, so the rotated key is derived once and counts every continuation sealed under it (`shuttle_a_rotation_while_continuations_are_sealed_and_opened_seals_each_under_one_generation`); the branch task's answer to a read, whole batches in arrival order or a refusal after the end, also while a batch is under way, over the production owner and its driver of commands beside a batch (`shuttle_a_branch_inspection_answers_whole_batches_in_arrival_order_or_is_refused_after_the_end`); an answer while a batch waits for room only the answer releases, with a planned stop that waits for that batch and a drop that does not (`shuttle_a_branch_answers_an_inspection_and_takes_a_stop_while_its_batch_waits_for_room`); reads racing the end of a reorderer's key, before its handoff or before its rows arrive as during a domain pause's drain, while every held row leaves once in the order of the key that admitted it and a key that continues keeps them (`shuttle_a_branch_whose_key_ends_releases_every_held_row_once_in_the_order_that_admitted_it`). The checks of `runtime::state_change::shuttle_tests` run a delete over the production branch task, supervisor and relay state task beside a batch, a publication, the removal of a branch, a planned move, a pause of the domain, the take-over of a record by its new unit, a commit and its own cancellation, and hold it to removing each row at most once and counting exactly the rows that went. An update runs over the relay state task beside a newer and an older record, the removal of the branch, the take-over of a record by its new unit and the end of the task: no correction replaces a newer record or is lost to an older one, each record is corrected at most once, and the count is exactly the records that changed. [Data-Plane Concurrency](./data-plane-concurrency.md#protocols-and-their-checks) lists them |
| Turmoil | Materialized pages recovering after a partition and lost stream chunks (`materialized_inspection_pages_recover_after_partition_and_lost_stream_chunks`). A delete whose owner is cut off from the node that asked, starts again, or gives the units away reports each key once (`whole_nodes_delete_each_state_row_once_while_its_owner_is_cut_off_restarts_or_gives_it_away`), and one that is called off ends while its owner cannot be reached (`whole_nodes_end_a_called_off_delete_while_the_rows_owner_cannot_be_reached`) |
| Bolero | Lossless round trips of the envelope, the published processor sections, both cursor kinds, the three page messages, the guest's state description on both sides, the host views and the Python enums; damaged guest-state pages, refused typed or decoded to a message that encodes again (`client-state-inspection`, `client-published-processor-sections`, `state-inspection-cursor`, `wasm-state-inspection-cursor`, `state-inspection-sealed-continuation`, `state-inspection-sealed-continuation-malformed`, `interconnect-state-inspection`, `interconnect-processor-state-inspection`, `interconnect-wasm-state-inspection`, `interconnect-wasm-state-inspection-malformed`, `wasm-state-descriptions`, `wasm-host-state-descriptions`, `client-host-inspection-views`, `client-python-inspection-enums`). For a change: the report through the wire, the shared host runtime and the Python and JVM bindings, the messages between nodes, wire and messages with damaged input too, and the rounds a statement makes over the units of a partition transition against a model of the keys (`client-wire-state-change`, `client-wire-state-change-malformed`, `client-host-state-change`, `client-python-state-change`, `client-jvm-state-change`, `interconnect-state-change`, `interconnect-state-change-malformed`, `state-change-rounds`) |
| Kani | The decision about a branch whose state moved between two units while a change ran, or of which two units each have a state of their own, for up to three visits of its key and every pair of starts: a state is changed exactly when no visit changed it before, and no branch is passed over that nobody changed (`moved-key-claimed`, `moved-key-own`, `moved-key-unknown-origin`, `moved-key-without-state`) |
| Chaos | Every `SHOW ... STATE` family read through the packaged CLI while the three-node `owner-crash` fault kills the state owner and it recovers ([State Inspection During Failover](./cluster-chaos.md#state-inspection-during-failover)) |
| Benchmark | `just bench-state-inspection`: the cost a concurrent reader adds to a materialized relay owner and a window branch, at the default row bound and near the session transfer bound; `just bench-processor-branches`: what a junction's, a reorderer's and a correlator's branch task spends on each batch, the ready copy included; `just bench-state-units`: what a whole deduplicator unit and a whole materialized relay unit spend on each batch while no change runs on them |
| Client conformance | The Python, Ruby and JVM suites' cluster-tier inspection tests and the C suite's contract read the typed envelope through each binding, and the report of a change in which one branch failed, one that was cancelled and one that applied. The C, Java, Python and Ruby suites also correct a materialized relay's records with an `UPDATE` that fails in one branch |

## Adding A Readable State

A new kind of runtime state, a new section, count or bound of an existing kind joins this contract
in the change that adds it:

- a `SHOW <kind> <name> STATE` head through the shared clauses, or a new section of an existing
  head, with parse, negative and completion tests;
- a source on the owner that reads published or batch-boundary state without a recurring lock, map
  or wait, applies selection and bounds before transport, takes its memory within the shared
  allowances and is fenced by a continuation that names everything a resume depends on;
- the section's name and fields in the vocabulary, its sensitivity derived from what it reads, and
  its counts' meaning stated in its owning chapter;
- whether the node's work built the state or its rows are messages that wait to be sent, and the
  changes a statement may make to the table, which its declaration does not compile without;
- the page operation's descriptor, the wire tables when the kind has typed facts, and their Bolero
  properties;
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
