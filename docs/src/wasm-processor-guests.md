# WASM Processor Guests

WASM processors are native WebAssembly modules loaded by Wasmtime. They do not use WASI. A guest module exports a small C ABI, owns one reusable linear-memory buffer, and exchanges Arrow IPC record batches with Nervix through that buffer. A module defines at most one linear memory, the one it exports as `memory`, and at most one table, and uses only the [WebAssembly features](#webassembly-features) this chapter lists.

Rust guests use the [Rust WASM Guest SDK](./wasm-guest-sdk.md) rather than implementing this ABI by hand. This chapter is the authoritative wire contract that the SDK implements and that guests in other languages implement directly.

[WASM State And Recovery](./wasm-state.md) is the architecture reference for how Nervix keeps and
copies guest state, fences its lifetimes, replaces them, and recovers them after a failure.

See [Choosing An Extension Tier](filter-map-functions.md#choosing-an-extension-tier) when deciding
between builtins, operator-trusted Roto UDFs, and a WASM processor.

The runtime creates one guest instance per branch. Guest state must therefore be branch-local. Do not aggregate across branch keys inside the guest.

## Module Sharing And Branch Memory

A node compiles the module file a WASM processor pins once, and keeps the compiled module for as
long as the schedule assigns the processor to that node, as its owner or as a replica. The owner
instantiates every branch from it, and a replica that
[forced recovery](shutdown.md#when-the-former-owner-is-gone) promotes restores the branches' guests
from it, so taking over a processor never waits for its module to compile. Each branch
still has its own Wasmtime store, linear memory, guest state, and timeout handles. Compiled code is
shared. Mutable guest memory is not.

Capacity therefore grows with the linear memory and table each live branch's guest holds, not with
a full copy of compiled machine code per branch; each node the processor is assigned to holds one
copy. The node charges every guest's memory to its state-read memory, as
[Guest Memory On A Node](#guest-memory-on-a-node) describes. See
[Capacity Planning For Parametrized Graphs](capacity-planning.md#per-branch-cost-structure).

WASM processor output flush is guest-controlled. `CREATE WASM PROCESSOR` does not accept `FLUSH EACH` or `FLUSH IMMEDIATE`; Nervix routes batches returned from `nervix_process_batch`, batches returned later from `nervix_on_timeout` callbacks requested by the guest, and batches released by `nervix_flush` when the host quiesces the branch, through the processor's declared `TO` clauses.

## Execution Limits

Every declaration requires all three limits immediately after `FILE`, in this order:

```plexus,ignore
FILE "processor.wasm"
MAX FUEL 1000000000
MAX MEMORY 64MiB
MAX TABLE ELEMENTS 4096
```

`MAX FUEL` is the Wasmtime instruction-fuel budget for one logical guest operation. Nervix resets
the store to that budget before initialization, each input batch, each timeout callback, a
quiesce flush, and each state save or load. All guest ABI calls made as part of that
operation share the budget: for example, input-buffer allocation, `nervix_process_batch`, global
error inspection, and every subsequent `nervix_read_emit` call are one batch-processing budget.
Module instantiation also receives one budget. Fuel measures guest WebAssembly execution, not
wall-clock time or host-side work.

A unit of fuel means the same on every node, whatever its Wasmtime version would count by default.
Entering a function costs one unit, and so does every instruction, except `nop`, `drop`, `block`,
`loop`, `else`, `end`, `return` and `unreachable`, which cost nothing. A bulk instruction costs one
more unit for each byte that `memory.copy`, `memory.fill` or `memory.init` works on, each page that
`memory.grow` asks for, and each slot that `table.copy`, `table.fill`, `table.init` or `table.grow`
works on.

`MAX MEMORY` is the Wasmtime linear-memory ceiling for each branch store. It applies to the
initial size of the module's memory and every later `memory.grow`; choose a value large enough for
the module's initial pages and reusable ABI buffer. Each growth is checked against the size the
guest's one memory would reach, so a growth that fails, whether Nervix or Wasmtime refuses it,
takes none of the ceiling. It does not include shared compiled code, host-side Arrow or FlatBuffer
data, or Wasmtime store bookkeeping.

`MAX TABLE ELEMENTS` is the ceiling on the slots of the module's table in each branch store. It
applies to the table's initial size and every later `table.grow`; each slot costs the node one
pointer of host memory. Compiled guests keep their indirect-call targets in this table, and its
size is fixed when the module is linked: a Rust guest built with the
[Rust WASM Guest SDK](./wasm-guest-sdk.md) usually needs one to a few thousand slots, and a guest
without a table may declare `MAX TABLE ELEMENTS 0`. A module whose initial table is larger than the
ceiling cannot instantiate. A growth that the table's own declared maximum refuses returns `-1` to
the guest, as WebAssembly specifies, and takes none of the ceiling.

A module that defines more than one linear memory or more than one table is refused when the node
compiles it, before any branch instantiates.

### Guest Memory On A Node

A node charges the linear memory and table of every live guest to its state-read memory
(`--execution-state-read-memory-bytes`, see [Sizing A Node](sizing.md#what-memory-sizes)), the pool
it shares with decoded materialized snapshots. A guest is charged for the size of its linear memory,
whether or not it has written those pages, and one pointer for each slot of its table: from the
initial sizes when the guest is created, and for every later `memory.grow` and `table.grow` before
Wasmtime performs it. The guest keeps the charge for as long as it lives and gives it back when its
branch ends, through `TTL`, eviction at `MAX BRANCHES` or removal, and when Nervix discards the
instance, after a failed callback or save, a reset or a replaced processor.

When the pool has no room for a guest's charge, the guest waits for it: a new guest before it is
created, and a growing guest inside the call that grows. A callback that waits has made nothing
visible yet, because its output is read only after it returns. Its branch takes no further input
meanwhile, while branches whose guests already hold their memory keep running, and nothing is
refused or lost because the pool is full. Room returns as other guests end and as materialized reads
finish. A stop or a shutdown ends the wait as it ends the branch's other work. When every guest that
holds the pool waits to grow, nothing frees room until a branch ends, so size the pool for the guests
that run at once.

A growth that the memory's or the table's own declared maximum refuses takes no charge and never
waits. A guest whose linear memory and table together would exceed the whole pool could never be
charged, so it fails at once instead of waiting, as a [guest failure](#guest-failures) the processor's
own error arms handle, and Nervix discards that branch's instance.

What every guest is charged counts in its node's held memory too, on the `guests` line of
`nervix_held_memory_by_holder_bytes`, `DESCRIBE CLUSTER` and `SHOW NODES`, from its creation until it
ends, at whatever size it grows to. `DESCRIBE WASM PROCESSOR` reports, for each execution unit, how
many guests of the unit's branches live on their owner (`guests:`) and what their linear memory and
tables are charged together (`guest bytes:`), read when the command asks that owner. A guest that
grows its memory or table shows the growth there as soon as the growth is charged, and its figures
go with it when its branch ends or Nervix discards it. The scratch guests below count on the node's
`guests` line while they live and in no unit's figures.

The scratch guests Nervix creates only to discard them are charged too, each from a share of
state-read memory it takes before anything else, so none waits for state-read room while it holds
other memory:

- A state inspection's render takes its share before its data-path permit, for the save it restores,
  the module's initial memory and table, and room for the save in the guest's own memory.
- The guest a planned ownership move or a forced recovery restores at the destination, to prove each
  checkpoint restores, takes its share before it reads the checkpoint back from the store. The share
  holds the module's initial memory and table and the checkpoint.

A scratch guest that grows past its share runs again within a larger one.

Fuel, memory or table exhaustion is a `LIMIT` [guest failure](#guest-failures), which the
processor's own error arms handle. Nervix discards that branch's guest instance, as after every
failed callback; later work instantiates a replacement from the branch's [newest
save](#saves-and-acknowledgements). Other branches are independent and continue running. There is no
separate WASM wall-clock timeout clause.

Every guest call runs on a stack of its own: the node's `--wasm-stack-bytes` for the guest's frames,
plus a fixed 1.5 MiB for the host functions the guest calls. A guest that recurses past
`--wasm-stack-bytes` traps with a stack overflow. See
[Node Settings](node-settings.md#engine-and-connector-host-capabilities).

Before every guest operation, Nervix supplies one explicit domain execution snapshot to the WASM
host. Initialization, input processing, a timeout callback, quiesce flush, and state save or load
each receive the snapshot of their owning execution. Every call to
`nervix_domain_time_nanos()` during that operation returns exactly that value. The host exposes no
context-free guest invocation and the module cannot choose or read host wall time. Wasmtime epoch
yielding and fuel enforcement remain physical execution safeguards and do not change guest-visible
domain time.

## Guest Failures

A guest failure is offered to the processor's own error arms, the ordered `ON <class> ERROR` arms it
writes before its first `TO`, with operation `wasm`:

| Failure | Class |
| --- | --- |
| A trap, including a Wasmtime call failure, or a callback that leaves the guest in its error state through the [global-error channel](#batch-envelope) | `INTERNAL` |
| `MAX FUEL`, `MAX MEMORY` or `MAX TABLE ELEMENTS` exhausted | `LIMIT` |
| An invalid output envelope, schema or acknowledgement sidecar | `INTERNAL` |
| A guest instance that cannot be created, such as an initialization or restore the guest refuses | `INTERNAL` |

The failure is offered once for each input the guest held, with that input readable as `input`;
when the guest instance cannot be created, it is offered once for each message of the batch that
was to be handed to it. The arms run as a route's arms do: what they send goes to a relay with the
processor's exact parametrizer, and an input whose arm ends normally is acknowledged at once. An
input whose arm rethrows, or that no arm handles, is reported and not acknowledged. A guest's
declared message error for one input is not a guest failure: it goes to the error arms of the route
the guest names. A guest that cannot save its state is a [failed save](#when-a-save-fails), which no
arm handles.

Nervix discards the instance of a failed callback and saves nothing of it, so whatever the callback
changed, whole or half done, goes with the instance. The branch's next input starts a new instance
from the newest save, the state after the last callback that succeeded.

## WebAssembly Features

A guest module may use exactly the WebAssembly features below. Every node enables this set and
nothing else, whatever its Wasmtime version would enable by default, so what a guest may use
changes only together with this chapter. A module that needs anything else is refused when the node
compiles it, before any branch instantiates, and the error names what it needs:

```text
wasm module uses the threads proposal, which a guest may not use
```

| Feature | What a guest may use |
| --- | --- |
| WebAssembly 2.0 | Bulk memory operations, reference types with `funcref`, sign-extension operators, non-trapping float-to-integer conversions, multiple results, fixed-width 128-bit SIMD and mutable globals |
| Tail calls | `return_call`, `return_call_indirect` and `return_call_ref` |
| Extended constant expressions | `add`, `sub` and `mul` of `i32` and `i64` in constant expressions |
| Typed function references | Typed references to functions and `call_ref` |
| The type system of the GC proposal | Recursive type groups and declared subtypes of function types |
| Relaxed SIMD | The relaxed SIMD instructions, with the node's native results |
| 64-bit memories | A linear memory indexed by `i64` |
| Wide arithmetic | `i64.add128`, `i64.sub128`, `i64.mul_wide_s` and `i64.mul_wide_u` |

The engine also enables the multiple memories proposal, but a guest still defines at most one
memory, as [Execution Limits](#execution-limits) states.

A relaxed SIMD instruction returns what the node's processor computes natively, and the proposal
lets x86-64 and AArch64 processors compute different results for the same input. A guest whose
output or saved state must not depend on the node that runs it, for example across a failover
between nodes of different architectures, uses the fixed-width SIMD instructions instead and follows
[Floating-Point NaN Bits](#floating-point-nan-bits).

A guest may not use threads (shared memories and atomic instructions), shared-everything threads,
exception handling in its current or its legacy form, garbage-collected references (`externref`,
`anyref`, `eqref`, `i31ref`, structs and arrays), custom page sizes, stack switching, memory
control, custom descriptors, compact imports or the component model. A node runs Wasmtime without
its garbage collector and without threads, which exception handling, garbage-collected references
and shared memories need; the others are not part of the contract.

A Rust guest built for `wasm32-unknown-unknown` with the target's default features, as the
[Rust WASM Guest SDK](./wasm-guest-sdk.md) builds it, stays within this set.

## Floating-Point NaN Bits

A floating-point operation without a real result, such as `0 / 0`, returns a NaN, and WebAssembly
lets the processor choose which of the many NaN bit patterns that is. A guest gets the bits of the
node's processor, and x86-64 and AArch64 processors choose differently: `0 / 0` as an `f64` is
`0xfff8000000000000` on x86-64 and `0x7ff8000000000000` on AArch64. Nervix does not replace them
with one canonical pattern, because that adds a check after every floating-point operation.

Only the bits of a NaN that an operation computes differ. Any other result of an operation is the
same on every node, apart from relaxed SIMD, and loading, storing, copying, saving or restoring a
value keeps its bits. A NaN from another architecture is still a NaN, so saved state moves between
nodes of different architectures, through a failover or a backup and restore, and stays valid.

A guest that hashes or compares the raw bits of a float, uses them as a key, or must emit identical
bytes on every node replaces a computed NaN with one pattern of its own first.

## Contract Summary

The guest imports host functions from the `env` module:

```text
nervix_domain_time_nanos() -> i64
nervix_timeout_after_nanos(delay_nanos: i64) -> i64
nervix_request_state_reset() -> i32
```

The guest must export its linear memory as `memory` and provide these functions:

```text
nervix_buffer_ptr() -> i32
nervix_alloc(size: i32) -> i32
nervix_init(ptr: i32, size: i32) -> i32
nervix_current_domain_time_nanos() -> i64
nervix_process_batch(ptr: i32, size: i32) -> i32
nervix_on_timeout(handle: i64) -> i32
nervix_flush() -> i32
nervix_read_emit() -> i32
nervix_dump_state() -> i32
nervix_load_state(ptr: i32, size: i32) -> i32
nervix_reset_state() -> i32
nervix_state_tables() -> i32
nervix_scan_state_table(ptr: i32, size: i32) -> i32
nervix_delete_state_rows(ptr: i32, size: i32) -> i32
nervix_update_state_rows(ptr: i32, size: i32) -> i32
```

A guest can also expose the three functions of the [optional global-error channel](#batch-envelope).

Return `0` from fallible functions on success. Return a negative code on guest rejection. Nervix treats negative codes as runtime errors: a failed callback is a [guest failure](#guest-failures), which the processor's own error arms handle. `nervix_dump_state` returns the size of the snapshot it wrote, or a negative code when it cannot serialize its state; Nervix then keeps the state saved last. `nervix_state_tables` returns the size of the [state tables declaration](#state-tables) it wrote, `0` when it declares no table, or a negative code on failure; Nervix calls it on a scratch instance before committing any statement that creates, alters or rebinds the processor. `nervix_scan_state_table` takes a `StateScanRequest` from guest memory and returns the size of the `StateScanReply` it wrote, or a negative code on failure; Nervix calls it on a scratch instance for `SHOW WASM PROCESSOR ... STATE <table>`, and on the live instance between callbacks during `DELETE` or `UPDATE WASM PROCESSOR ... STATE <table>`. `nervix_delete_state_rows` and `nervix_update_state_rows` take a `StateDeleteRequest` or `StateUpdateRequest` from guest memory and return the size of the `StateChangeReply` (`Changed { rows_changed }` or `Refused { reason }`) they wrote, or a negative code on failure; Nervix calls them on the live branch instance between callbacks.

Nervix resolves `nervix_reset_state` when it instantiates a branch but never calls it: every new
state lifetime starts in a newly instantiated guest that is initialized without a restore. A guest
must still export it.

`nervix_load_state` has two reserved codes that classify the saved state itself:

| Code | Verdict |
| --- | --- |
| `-7` | The saved bytes are not a snapshot envelope the guest can decode. |
| `-8` | The guest decoded the snapshot envelope and refuses the application state it carries. |

Only these two codes are a rejection of the saved state. A trap, an exhausted `MAX FUEL`,
`MAX MEMORY` or `MAX TABLE ELEMENTS`, or any other negative code while restoring is a failure of the
restore itself and says
nothing about the saved bytes. When an instance the branch's owner creates fails to restore, Nervix
keeps the saved state, including after a rejection, and reports each outcome as a distinct
[failure stage](#failure-diagnostics).

`nervix_request_state_reset` is answered by the host rather than by the guest: `0` when Nervix
takes the request and `-9` when the guest operation in progress cannot carry one. See
[Guest-requested reset](#guest-requested-reset) for what an accepted request does.

## Buffer Ownership

The guest owns one reusable byte buffer in linear memory.

1. Host estimates the required FlatBuffer capacity and calls `nervix_alloc(capacity)`.
2. Guest ensures its buffer can hold `capacity` bytes and returns its current pointer. The buffer
   may move on every call.
3. Host builds the FlatBuffer directly in that guest-memory range.
4. Because FlatBuffers builds backwards, the completed message may occupy a suffix of the
   allocation. Host calls `nervix_process_batch(ptr, size)` with that exact range.
5. Guest writes pending output or state back into the same buffer.
6. On success, `nervix_read_emit()`, `nervix_dump_state()`, `nervix_state_tables()`,
   `nervix_scan_state_table(ptr, size)`, `nervix_delete_state_rows(ptr, size)`, and
   `nervix_update_state_rows(ptr, size)` return the number of bytes written. The host reads that
   many bytes at the offset returned by `nervix_buffer_ptr()`.

If the capacity estimate is too small, the host finishes the message in temporary spill storage,
releases its linear-memory borrow, calls `nervix_alloc` again with a larger capacity, and copies the
finished message once. Reallocation is never attempted while the host holds a guest-memory slice.
The host enforces a maximum guest buffer size. A guest must still validate the supplied pointer and
size against its current buffer and reject impossible ranges.

## Init Payload

`nervix_init` receives the `BranchInit` variant of the size-prefixed FlatBuffers `Message` union.
`output_schemas` contains one schema per declared `TO` relay. A guest output envelope must name one
of those relays and provide one destination-aligned column descriptor per field before Nervix
applies the route-level `SET` and `WHERE` clauses. WASM routes are set-only: they reject `INHERIT`
and `UNSET`, and construction does not expose `message` or `input`. Guest-generated columns form an
immutable base independently visible to every route. The authoritative cross-language schema is
[`crates/nervix-wasm-protocol/schema/nervix_wasm.fbs`](https://github.com/nervix-io/nervix/blob/main/crates/nervix-wasm-protocol/schema/nervix_wasm.fbs).

```text
{
  "domain_name": text,
  "domain_type": text,
  "branch_key": bytes | null,
  "input_schema": {
    "name": text,
    "fields": [
      { "name": text, "ty": WasmProcessorType, "optional": bool, "sensitive": bool }
    ]
  },
  "output_schemas": [
    {
      "name": text,
      "fields": [
        { "name": text, "ty": WasmProcessorType, "optional": bool }
      ]
    }
  ]
}
```

`domain_type` is currently a descriptive host string. Guests should not branch on
it unless they own a strict compatibility rule for the exact Nervix version they
are targeting.

`branch_key` is the branch key of this instance as its canonical JSON
text, for example `{"tenant":"alpha"}`. It is absent for the explicit
unparametrized instance of an unparametrized processor; an unparametrized execution is
never represented by an empty key.

`ProcessorTypeKind` is a FlatBuffers enum with these scalar variants:

```text
"U8" | "I8" | "U16" | "I16" | "U32" | "I32" | "U64" | "I64"
| "Bool" | "String" | "Bytes" | "Datetime" | "F32" | "F64" | "Duration" | "Decimal"
```

Container variants use the nested `ProcessorType.element` table. Arrays also set `array_len`.
The decimal type carries its precision and scale in the same table.

```text
ProcessorType { kind: Array, element: ProcessorType, array_len: u32 }
ProcessorType { kind: Vec, element: ProcessorType }
ProcessorType { kind: Decimal, decimal_precision: u8, decimal_scale: u8 }
```

`Datetime` values are Arrow `Timestamp(Nanosecond)` values at the wire boundary.
`Duration` values, a `DURATION` field's, are Arrow `Duration(Nanosecond)` arrays: each is a signed
64-bit count of nanoseconds, the whole range a `DURATION` holds, negative lengths included.
`Bytes` values are Arrow `Binary` arrays and retain arbitrary octets without UTF-8 conversion.
Treat nanosecond integers as a boundary format and convert them to your guest's
typed timestamp or duration representation immediately after decoding. A guest returns a
`DURATION` the same way, as a `Duration(Nanosecond)` column, and may declare one in a column of its
[state tables](#state-tables).

For `DECIMAL<p, s>`, precision `p` is the total number of digits and scale `s` is how many
follow the point. Precision ranges from 1 to 76 and scale from 0 through precision. Arrow carries
the exact signed integer coefficient in a `Decimal128(p, s)` array through 38 digits and a
`Decimal256(p, s)` array above 38. The coefficient for `19.99` at scale 2 is `1999`. A guest
receives the same type in a list element and returns both widths with their declared scale and
precision, including nulls where the field is optional.

Treat these schema declarations as configuration for the branch. Store the configuration you need
in guest state. Reject a declaration if the processor cannot run correctly with it.

## Batch Envelope

Every input, output, init, or bundled guest-state payload is one size-prefixed
FlatBuffer. Its root is the `Message` union and its file identifier is `NVXA`.
The identifier names the protocol's version. A change to the guest ABI, such as a new
`ProcessorTypeKind`, moves it. The SDK refuses initialization if the host's first message has
an identifier different from the one the guest was built with. The host rejects any emitted
message whose identifier differs from the current one. Rebuild the guest against the current SDK
or schema.
The ABI size and internal size prefix must agree exactly. Arrow IPC payloads
are FlatBuffers byte vectors. Generated Rust and Go accessors return slices
into the FlatBuffer, avoiding a deserialization copy. Crossing WebAssembly
linear memory still requires writing the source bytes once. On the normal host-to-guest path,
FlatBuffers writes them directly into their final guest-memory representation instead of creating
and then copying a complete host-side FlatBuffer. After a guest emit, the host keeps the generated
Arrow vector as a shared slice of that retained FlatBuffer.

Input envelopes have this shape:

```text
{
  "kind": "input",
  "arrow_ipc_batch": bytes,
  "acks": AckSidecar
}
```

Output envelopes have this shape:

```text
{
  "kind": "output",
  "generated_arrow_ipc_batch": bytes,
  "outputs": [
    {
      "output_relay": text,
      "columns": [
        { "kind": "input", "column_index": u32 },
        { "kind": "generated", "column_index": u32 },
        { "kind": "uninitialized" }
      ],
      "acks": AckSidecar
    }
  ]
}
```

Each routed output's `columns` entries correspond positionally to its
destination fields. An `input` column references the declared processor input
schema by index; source and destination types and nullability must match
exactly, although their names may differ. A `generated` column references the
common generated Arrow batch by index. Index namespaces are determined by the
variant. An `uninitialized` descriptor is encoded as FlatBuffers
`ColumnSource.Uninitialized` with canonical `column_index = 0`. It has no input
or generated-pool index; its type and nullability come from the positionally
aligned destination field, and its row count comes from `acks.rows.len()`.

`generated_arrow_ipc_batch` is either an empty byte string or exactly one Arrow
IPC stream containing one schema and one uncompressed record batch. The stream
ends with the end-of-stream marker, or where its record batch message ends. Its
schema may declare only the Arrow types Nervix carries: integers of 8 to 64
bits, 32- and 64-bit floats, booleans, UTF-8 text, binary, nanosecond
timestamps and durations, and lists and fixed-size lists of those, none dictionary-encoded.
Every message must open with Arrow's continuation marker, `0xFFFFFFFF`, and
declare metadata and body lengths that lie inside the stream. Its record batch
must declare exactly the field nodes and buffers those fields take, every
buffer inside the message body, a validity bitmap long enough for the nulls it
counts and offsets buffers that hold whole offsets. Nervix checks all of this
before it reads the batch or allocates anything from a declared length, and a
stream that fails the check is invalid generated Arrow IPC. The empty byte
string is the only valid empty generated pool; do not encode a zero-column
Arrow stream.
When present, generated schema field names must be empty. Nervix compares every
other field property with each referencing destination field, including data
type, nullability, timestamp units and timezones, nested types, fixed lengths,
and semantic field metadata. Destination schemas remain authoritative for field
names.

Generated columns are immutable and reusable. Several routes, or several
fields in one route, may reference the same generated index. Nervix decodes the
common batch once and clones the same `ArrayRef`; it does not copy, decode, or
serialize that column again. Every generated pool column must be referenced at
least once.

Rows are positional within one output group. For routed row `R`, a generated
reference reads generated array row `R`, while an input reference reads the
host input row selected by that routed row's `source_token`. Every route that
references the generated pool must therefore have the pool's row count and use
the same generated row order. Routes needing different generated counts,
ordering, guest-side filtering, or duplication must be queued as separate
output envelopes and returned by separate positive `nervix_read_emit()` calls.
Generated indexes never cross an envelope boundary. Route-level `SET` and
`WHERE` processing occurs after this materialization and does not prevent
sharing.

Uninitialized columns pass through route processing as explicit VM state. Any
expression read materializes a typed all-NULL column before applying ordinary
NULL semantics, so `coalesce(uninitialized, value)` yields `value` and
`is_null(uninitialized)` yields true. At the node boundary, an uninitialized
optional field becomes typed NULLs, while an uninitialized required field is a
schema error. The marker is not part of a Nervix relay schema and never crosses
a relay, IPC, persistence, interconnect, or node boundary. An uninitialized
descriptor does not by itself require `source_token`.

The ACK sidecar is:

```text
{
  "rows": [
    { "tokens": [u64, ...], "source_token": u64 | null }
  ],
  "acked": [
    { "tokens": [u64, ...] }
  ],
  "nacked": [
    { "tokens": [u64, ...], "reason": text }
  ],
  "message_errors": [
    { "tokens": [u64, ...], "reason": text }
  ]
}
```

For every host input row, Nervix issues one token and sets both `tokens` and
`source_token` to that token. Preserve the complete row sidecar when filtering
or enriching. `source_token` is an optional FlatBuffers scalar and is absent
only for a generated row that has no input source.

If an output envelope contains any `input` column, every output row must have a
non-null, live `source_token`, and that token must occur in the row's `tokens`.
It selects the retained host input row used for every referenced column in that
output row. It also selects the original record exposed through route
expressions such as `input.field`. A source token does not add an ACK use.

If the guest drops an input row, put that row's token set in `acked`. To fail it
directly without offering it to the route's error arms, put it in `nacked` with a reason.

Use `message_errors` for per-message guest errors that the route's error arms must handle. Global
errors are not part of the ACK sidecar because they are guest/node state, not message lineage.

Guests may expose this optional global-error channel:

```text
nervix_global_error_ptr() -> i32
nervix_global_error_len() -> i32
nervix_clear_global_error() -> i32
```

If any of these exports exists, all three must exist. After host calls into the guest
(`nervix_init`, `nervix_process_batch`, `nervix_on_timeout`, `nervix_flush`, and emit reads), and
after a negative result from `nervix_dump_state`, `nervix_load_state`, `nervix_state_tables`,
`nervix_scan_state_table`, `nervix_delete_state_rows`, `nervix_update_state_rows`, or an emit read,
it checks `nervix_global_error_len()`. A positive length means
`nervix_global_error_ptr()` points at UTF-8 error bytes. The host reads the bytes, calls
`nervix_clear_global_error()`, and reports them as the reason for the failure. Failures of
initialization, restore, input processing, timeout callbacks, quiesce flush, and output validation
are [guest failures](#guest-failures), which the processor's own error arms handle; a failure to
save guest state is always reported. Wasmtime call failures and traps are guest failures too.

The guest decides lineage; the host performs the actual ACK/NACK operation. Tokens are host-local hot-path capabilities. They are valid only while the current host instance is alive, and they are never persisted.

A row whose `tokens` are empty carries no input, as a summary a guest emits on a timeout after
confirming its inputs itself does. Nervix starts a new acknowledgement for it, as it does for a
window's result: nothing upstream waits for its outcome, and a domain drain counts it only while it
is in motion.

Each routed output retains its own sidecar because routes may carry different
row lineage or terminal decisions. The host counts carried token uses across
all routed outputs in the callback, so fan-out completes the original input ACK
only after every downstream delivery completes. A terminal decision may occur
only once across the validated callback.

The sidecars must be internally consistent:

- `rows.len()` is the routed output row count and must equal the generated pool row count when that route references a generated column.
- an uninitialized descriptor uses `rows.len()` directly and must use canonical `column_index = 0`.
- every token in `rows`, `acked`, `nacked`, and `message_errors` must come from the current host-provided input sidecar.
- a token may be carried into output rows, or terminally acked/nacked, but not both.
- a token may have at most one terminal decision across `acked`, `nacked`, and `message_errors`.
- a non-null `source_token` must be live and carried in its output row.

It is valid to carry the same input token into more than one emitted row,
routed output, or output group. The host keeps attached child guards and
resolves the original guard only after all derived deliveries complete. All
output groups from one callback are checked together for structural, schema and token errors
before the host dispatches a row or applies a terminal decision.

A generated decimal value can have more digits than its Arrow type declares. For example,
`1000.00` cannot fit a field declared as `DECIMAL<5, 2>`. The host offers that row to the
destination's `ON VALIDATION ERROR` arms with operation `wasm` and the field name. This applies
even when the guest publishes a single output. Other rows and destinations continue. If the row
names a source token, the arms can read its original input. Without a source token, the arms have
the row's branch, timestamps and error details.

For input references, Nervix retains the original input Arrow batch while its
tokens are live. Identity selections reuse the source `ArrayRef`, contiguous
selections use a buffer-sharing slice, and filtered, reordered, duplicated, or
cross-batch selections use host-side Arrow kernels. The guest never has to
serialize unchanged field values back to the host.

All table and vector fields are required, including empty vectors. Unknown
fields are ignored for FlatBuffers schema evolution; unknown union or enum
variants, missing required fields, a wrong identifier or size prefix, trailing
bytes, invalid column counts, bad source tokens, malformed or trailing Arrow
IPC, and exact-schema mismatches are global processor errors. Short headers are
rejected before identifier access, including a complete size prefix whose declared
length matches a buffer too short to hold the root and identifier. Empty output
groups, out-of-range or unreferenced generated columns, and generated
row-layout mismatches are also rejected. Nonzero uninitialized column indexes
are rejected. CBOR and per-output generated-column
envelopes are not supported. There is no format negotiation, legacy decoder,
or fallback path. Rebuild every guest for this FlatBuffers contract.

## State

Use branch-local guest state for the computation state a recreated instance needs to
continue: counters, aggregates, open windows, or whatever else the guest derives from the input it
has already accepted.

Nervix saves guest state through `nervix_dump_state` at the end of every guest callback that
succeeds, as [Saves And Acknowledgements](#saves-and-acknowledgements) describes, and once more when
it freezes a branch for an ownership handoff. It keeps the newest save in the node's memory and
restores it through `nervix_load_state`, after `nervix_init`, when the branch
is recreated.

A save that fails — a negative `nervix_dump_state` code, a trap, or an exhausted limit — is reported
as a `state snapshot` failure. Nervix never replaces the newest save with the result of a failed
one, so a recreated instance restores the last save that succeeded. A save is bounded by the host's
64 MiB guest buffer limit; a larger state fails the save the same way.

Guest state holds computation state only. Execution state that belongs only to one live instance is
never saved:

- input the guest still buffers, together with its ACK tokens, row sidecars, and input-column
  references;
- output groups the guest has not emitted yet;
- error state the guest latched.

Host-scheduled timeouts requested through `nervix_timeout_after_nanos` are persisted by Nervix
alongside the guest's saved bytes in the branch's save envelope. A recreated or moved instance
therefore starts without buffered input, pending output, or latched error state, while its pending
host-scheduled timeouts and next handle counter are restored by the host and follow the domain clock
without requiring another input. A guest releases buffered input from `nervix_flush` before a
handoff.

Keep `nervix_load_state` strict about what it restores. Save what a restore needs to validate the
state, such as the branch configuration it was taken under, and reject state that does not match
the instance it is handed to. The Rust SDK's snapshot envelope permits a restored domain name to
change if the domain type, branch key, and input and output schemas match. Guests with their own
snapshot format decide whether a domain name change is valid for their application state.

A branch evicted for its `TTL` or the branch limit stops without a quiesce flush, and its guest
state ends with it: when the same branch key appears again, it begins a new branch whose instance
starts without a `nervix_load_state` call, as a branch seen for the first time does. See [WASM State
And Recovery](wasm-state.md).

A zero-length `nervix_dump_state` result saves no state at all: the next instance is initialized
without a `nervix_load_state` call. A guest whose computation state can be empty therefore wraps it
in an envelope, as both example guests do with `GuestSnapshot`, so that empty computation state is
still restored as state.

A restore that fails leaves the saved state in place. The next input for that branch instantiates
the guest again and hands it the same saved state, so a guest that rejects its state keeps being
reported with the same saved state revision instead of silently starting fresh. Rejecting the
state with `-7` or `-8` is the only outcome that classifies the saved bytes as unusable; keep
`nervix_load_state` strict and use those codes only for a verdict on the state. A processor can opt
in to discarding a lifetime its guest rejected; see
[Recovering A Rejected Snapshot](#recovering-a-rejected-snapshot).

### State Generations

Every branch's guest state belongs to a generation, one lifetime of that state that the committed
schedule names. A save belongs to the generation that was current when the guest saved it, and
Nervix persists, replicates, serves, restores, and recovers saved state only in the generation the
committed schedule names for its branch. A snapshot of an earlier generation never becomes current
again, whatever revision it carries: a former owner that restarts with older saves, a replica that
missed a transition while it was offline, and a handoff prepared before the transition are all
fenced out.

A new WASM processor starts every branch in its first generation, and a planned ownership handoff
keeps the generation. When an owner is lost and its state is recovered without it, the forced
recovery starts a new generation for every branch of the processor in the same schedule
publication that names the new owner. The checkpoint the recovery selects for a branch continues in
that generation; a branch with no surviving checkpoint of the generation being replaced starts
fresh, and `SHOW CLUSTER STATUS` reports it as a `wasm_processor` reset. A branch that is moving
between partitions at that moment is the exception: it goes on with the state of the partition that
[still holds it](./shutdown.md#when-the-former-owner-is-gone). A recovery whose
preparation fails, including one whose new owner cannot restore a staged checkpoint, starts every
branch fresh the same way, whatever `ON REJECTED STATE` declares. One that runs past its budget,
`OWNERSHIP_FORCED_RECOVERY_BUDGET`, resets nothing: the recovery is not published, every checkpoint stays
where it was, and the next scheduling pass prepares it again; see
[Forced Recovery](./wasm-state.md#forced-recovery). Applying the
same committed schedule again, after a restart or a rebuild, publishes nothing new.

A generation also belongs to the module binding it was published for. A model change that binds
another resource, version, or module file, such as a `REBIND RESOURCE`, starts a new generation for
every branch in the schedule publication that commits it, so the new module starts every branch
without guest state. Changing only the execution limits, the error arms, or the
rejected-state policy leaves the binding alone and keeps every branch in the generation it has. The
node compiles the candidate module before the batch is published, so a module it cannot compile
rejects the whole change while the previous binding and its saved state are still the current ones.
See [Resource Versions And Bindings](./resource-versions.md#classification-and-state-effects).

#### Coordinated reset

The control plane can replace the state lifetime of the explicit unparametrized instance, one branch,
or every branch of a WASM processor, and a guest can ask for the lifetime of its own branch
to be replaced through the same operation. One-branch reset leaves every sibling generation and
task intact. All-branches reset advances the processor's shared generation and also covers branches
that currently exist only as stored checkpoints, so a later appearance cannot restore their old
state.

The owner first stops selected live instances at their callback boundary, initializes fresh guests
without calling `nervix_load_state`, and keeps what each fresh `nervix_dump_state` returned. No
lifetime has changed yet; an initialization failure restores the stopped instances. The control
plane then publishes the new generation as `Publishing`. From that point, the old checkpoints are
unreachable and the operation cannot roll back. The owner makes each fresh guest's state the first
save of the new lifetime and starts the selected branches; then the schedule becomes `Ready` and
input resumes. Nothing in this waits for a replica or a disk. An owner lost before the first copy
leaves the new lifetime empty, and the next owner starts it with a fresh guest, which is the same
state.

Input that has reached the owner drains before the stop boundary, and its buffered output and
acknowledgements are finalized once. Input that a relay had accepted by then and hands over later
waits, and runs once in the fresh lifetime; see [Input During A
Reset](./wasm-state.md#input-during-a-reset). Work still suspended on materialized state is discarded
and negatively acknowledged.
Timeout handles and remaining guest-local capabilities are not copied into the fresh lifetime. A
pre-publication failure reports an ordinary reset failure with the old lifetime still usable. A
post-publication failure reports a committed but unusable reset; retrying the same stable request
reference starts the branches that have not started yet, without advancing the generation again.
Restart, owner failover, and an offline replica follow the same published generation, and no stale
former owner can make an older checkpoint current.

A save of an instance whose generation or ownership has already moved on is refused before the guest
is asked for it, and is reported as a `state authority check` failure. Saves are written to the
node's state store in ordinary blocking calls, never on the worker that runs the guest.

ACK tokens are separate from guest state. They are host-local hot-path runtime capabilities and are
not persisted or replicated. If ACK state is lost with a processor owner, the upstream ingestor
reacts according to its delivery mode and retry policy.

#### Guest-requested reset

A guest asks for the state lifetime of the branch it runs in to be replaced by calling
`nervix_request_state_reset()` from a callback. The host performs the replacement after the
callback returns and never calls back into the guest to do it. The request selects nothing: it is
scoped to the calling branch and to the generation that branch is running in, so a guest can never
name another processor, domain, branch, or generation. Every accepted request is routed through the
same coordinated reset described above, so it has the same fencing and recovery guarantees as an
operator's. `DESCRIBE WASM PROCESSOR` and `SHOW WASM PROCESSOR <processor> STATE` report it with the
reason `GUEST` and its request reference, which begins with `wasm-guest-reset.`.

Only the callbacks that end with a [save](#saves-and-acknowledgements) own uncommitted
effects a reset can discard, so only those admit a request: an input batch, a timeout callback, and
a quiesce flush. Every other operation, including initialization, saving, and restoring, refuses
the request and schedules nothing.

An accepted request is terminal for the callback that made it:

- Output that callback emitted is discarded and never dispatched.
- Every input the branch holds, including input the guest still buffers, is negatively
  acknowledged, so an ingestor with acknowledgements redelivers it into the new lifetime.
- No save follows, because the state that callback would save is the state the reset
  discards.
- The instance is dropped with its pending timeouts, and the branch accepts nothing more until the
  new lifetime is ready. It then resumes through a fresh instance restored from that lifetime's
  first save, which the callback that asked can never observe.
- Effects earlier callbacks published stand, because their state was saved; their
  acknowledgements settle exactly once.

A callback that asks and then fails is still asking, and asking repeatedly — several times in one
callback, or from several callbacks of one lifetime — replaces that lifetime exactly once and
initializes one fresh guest. Acceptance says only that the host took the request; it is never proof
that a new lifetime began. A reset that fails is reported as a runtime error naming the
processor and domain, the branch keeps the lifetime the reset could not replace, and the guest asks
again from its next callback.

Clearing the guest's own fields is an ordinary application-state mutation that the next save holds,
and needs none of this.

### Recovering A Rejected Snapshot

`ON REJECTED STATE` is the processor's answer to a guest that refuses the snapshot it is handed. It
is written after the last `TO` clause, it is optional, and it has two values:

- `PRESERVE`, the default. The refused snapshot stays exactly where it is. Every later instance of
  the branch is handed the same bytes and reports the same
  [failure](#failure-diagnostics), so the state is still there when an operator decides what to do
  with it — including running a [coordinated reset](#coordinated-reset) by hand.
- `RESET`. Nervix replaces that branch's state lifetime once, through the same coordinated reset,
  and the branch resumes on the fresh lifetime it publishes.

Only the guest's own verdict — `-7` or `-8` from `nervix_load_state` — reaches this policy. A
module that does not compile, an initialization the guest refuses, an exhausted `MAX FUEL`,
`MAX MEMORY` or `MAX TABLE ELEMENTS`, a trap while restoring, and every storage, replication and
state-authority failure
leave the saved bytes as usable as they were, so the policy never discards state for any of them.
Losing the branch's owner is the one path that can recreate state without a verdict; see
[Forced Recovery](./wasm-state.md#forced-recovery).

One refused lifetime is worth exactly one recovery attempt. Nervix records that the attempt was
spent before it resets anything, so the budget survives whatever happens next:

- The reset publishes a fresh lifetime and the branch resumes on it. The branch has moved on, and a
  guest that later refuses *that* lifetime is a new failure with an attempt of its own.
- The reset fails before it publishes. The previous lifetime — refused bytes and all — is still
  there, and the spent attempt means the branch reports its refusal from then on instead of
  resetting again on every arriving record.
- The reset is committed but its fresh lifetime is not usable. Admission for the branch stays fenced
  under the published generation, exactly as it does for an operator-requested reset that ends the
  same way.

The record is control-plane state, so a process restart, a leader change and an owner change all
read the same spent attempt. Nothing about the refused guest's memory is kept: the record names the
branch by its opaque fingerprint, the generation that was refused, which of the two verdicts the
guest gave, and what the attempt achieved. `SHOW WASM PROCESSOR <processor> STATE` lists it as the
recovery of that branch's entry, and `DESCRIBE WASM PROCESSOR` counts each unit's recoveries by
outcome beside the `rejected state policy` the processor declares.

### Saves And Acknowledgements

Every guest callback that succeeds — an input batch, a timeout callback, and a quiesce flush that
emits output — ends with a save of the guest instance it leaves behind, and Nervix acknowledges an
input as successful only once the state that reflects it is saved in the node's memory. A branch
handles one callback at a time, in this order:

1. Nervix runs the callback with its execution snapshot and reads every output group the guest
   emits.
2. It checks the structure, schemas and tokens of the callback's output as a whole. A failure
   at this step sends every input the branch holds to the processor's own error arms.
3. It dispatches valid output rows to their relays, negatively acknowledges the `nacked` inputs,
   and offers `message_errors` and rows with oversized decimals to their route's arms.
   It holds back the success of inputs carried into output rows, `acked` inputs, and inputs
   whose message errors were handled.
4. It saves the guest with `nervix_dump_state`. The bytes the guest returned become the branch's
   **newest save** under the branch's next revision, which is what a recreated instance restores.
   While the guest saves, Nervix reports the inputs it holds back alive to their ingestor, so an
   ingestor's `ACK TIMEOUT` shorter than the save does not deliver them again.
5. It releases the held acknowledgements. An input's acknowledgement then succeeds as soon as every
   delivery the callback made for it has succeeded as well.
6. Only then does the branch run its next callback.

Nothing here waits for a disk or for another node. The copies of the newest save follow on their
own, [like those of every other state](shutdown.md#saving-state). A slow disk, or a replica that is
slow, failing or gone, therefore holds up no input and refuses none, and its copy catches up once it
can be made. `SHOW CLUSTER STATUS` lists the replicas the schedule assigns. [Recovery, Replay And
Duplicates](#recovery-replay-and-duplicates) says what the time between two copies means when an
owner is lost.

Declare the optional input mode after `FROM` and its optional `COLLECT FOR`, before
`USING RESOURCE`; see [Shared Input And Parametrization Contracts](processors.md#shared-input-and-parametrization-contracts).
Only an `ATTACHED` processor, the default, holds its ingestor's acknowledgements this way. A
`DETACHED` processor receives its input after relay fan-out has acknowledged it upstream, so no
ingestor acknowledgement waits for its callbacks, although its guest state is saved the same
way.

Branches are independent: one branch whose guest takes long to save delays no other branch's
callbacks. A branch's newest save stays in its owner's memory beside the guest's own memory, and
counts on the `state` line of the node's held memory.

### When A Save Fails

A save fails when the guest cannot save (`state snapshot`), and when the branch's state generation
or ownership has moved on (`state authority check`). Each failure is reported as a runtime error at
its [stage](#failure-diagnostics), whatever the processor's error arms, and then:

- Every input the callback decided, and every input the guest still buffers, is negatively
  acknowledged. An ingestor with acknowledgements redelivers them.
- The newest save stays the one before it.
- The guest instance is discarded with the state it could not save, together with its buffered
  input, pending output and timeouts. The branch never continues from that state: its next input
  instantiates the guest again from the newest save.

A copy that comes late is not a failed save. While the disk is slow, or a replica is slow, failing
or gone, the branch goes on from the newest save in memory: no input is refused, no instance is
discarded, and the copy catches up once it can be made.

A write or a synchronization that the node's database itself fails is not a failed save either. It
is a [local database failure](shutdown.md#local-database-failures): the node exits at once, as for
every other kind of state, and the branch's next owner continues from the newest copy it holds, as
after a crash. An ingestor with acknowledgements redelivers the inputs the node had not answered.

`SHOW WASM PROCESSOR <processor> STATE` reads each unit's scheduled binding and state lifetime at
the unit's owner, beside a read-only sample of that owner's newest saves and their copies, and
`DESCRIBE WASM PROCESSOR` prints the same unit summaries without branch entries. The reset reports
its `PUBLISHING` or `READY` phase, reason, scope, selected generation and request reference. `PUBLISHING` remains fenced even if its initiating command has
returned an error; `READY` means the selected branches started with fresh guests whose first state
is saved in the owner's memory, and the schedule admitted the new lifetime. Reset readiness reports
`RESETTING` while that first save is missing, `AWAITING_USABLE_EXECUTION` when a selected single
branch has saved but its scope is still fenced, and `READY` when the ready schedule is published. An
all-branches reset remains `RESETTING` until ready publication because a sample of currently
materialized branches cannot establish that every selected branch started. Rejected-state recovery
entries retain the refused generation, the original guest rejection class, the request and the
attempt's outcome, including a failed fresh initialization.

For each selected branch that runs in its unit, the state read gives its generation, its published
and persisted revision, the replicated revision of each assigned replica, and whether its latest
save failed. The published revision is the newest save in the owner's memory, and is absent while
the branch has saved nothing. The persisted revision is the newest save on the owner's disk. A
replicated revision is the newest save that replica reported holding, and is absent until it has
reported one to this owner. Copies that trail the published revision hold nothing up. A failed
latest save leaves the published revision at the save before it until the guest saves again. Branch
identities are fixed-size opaque fingerprints; guest bytes and branch field values never enter the
inspection. Counts cover every selected branch, and the branch entries are paged with `LIMIT` and
`AFTER` like every state read, so no entry is cut from a reply without a continuation that resumes
after it. `FORMAT JSON` renders the same typed envelope, which clients receive beside either
rendering. A processor the committed schedule does not hold is refused rather than reported with
invented runtime progress; see
[Read guest-state facts from Plexus](processors.md#read-guest-state-facts-from-plexus).

### Recovery, Replay And Duplicates

A save is not a transaction that spans the guest, its output and external emitters. It guarantees
exactly one thing: once an ingestor has received a successful acknowledgement for an input, the guest
state that reflects the input is saved in the memory of the branch's owner, and every later instance
on that owner continues from it. What that means differs for guest state, for the ingestor, and for
emitters.

- **Guest state.** A graceful stop, a restart, a planned move and a backup carry on every branch's
  newest save. After a crash, the restarted node continues each branch from the newest save it
  wrote, normally at most one `RUNTIME_STATE_SNAPSHOT_INTERVAL` old. After an owner is lost, [forced
  recovery](#state-generations) continues each branch from the newest copy of its generation that
  reached a surviving node, normally about one publication interval old. The changes after that copy
  are lost, and because their inputs were acknowledged, no ingestor sends them again. An input the
  guest acknowledged without output, as an aggregate does, is only in its state and is lost with it.
  Without replicas, only the owner's own storage holds a branch's copies, so recovering without that
  node resets the branch.
- **Ingestor replay.** An input whose acknowledgement is withheld — its callback or its save failed,
  its node stopped first, or the guest still buffers it — is redelivered by an ingestor with
  acknowledgements and lost by one without. Only the branch's live instance can decide an input its
  guest holds, so when the branch ends — it is evicted, stopped, handed to another node, rebuilt or
  replaced — every input its guest still holds is answered as not processed at once, naming the
  processor and the branch, and such an ingestor sends it again without waiting for anything else to
  let go of it. The state the branch continues from can already reflect a redelivered input: a guest
  counts buffered input as it accepts it, and a copy can be made before the acknowledgement of its
  inputs reaches their source. A guest therefore applies a redelivered input again unless it
  recognizes the input itself.
- **External delivery.** Output is dispatched before the guest saves, so an emitter can emit
  output whose input is later negatively acknowledged and redelivered, and the redelivered input
  produces that output again. Delivery through a WASM processor is at least once; see
  [ACK Semantics And Effective Delivery](emitters.md#ack-semantics-and-effective-delivery).

How far the last callback had got when its owner was lost decides which state the branch continues
from and whether the callback's inputs come again. In every case its output may already have been
dispatched:

| The owner was lost | The branch continues from | The callback's inputs |
| --- | --- | --- |
| After dispatching output, before the guest saved | The newest copy, which does not reflect them | Not acknowledged. An ingestor with acknowledgements redelivers them, and each is applied to state that never reflected it and can emit its output again |
| After the save, before the acknowledgements were released | The same | The same |
| After the release, before the save was copied | The newest copy, which does not reflect them | Acknowledged and not redelivered, so their changes are lost |
| After the save was copied | That copy: the disk's on a restart, a replica's after an owner loss | Acknowledged. One whose acknowledgement did not reach its source any more is redelivered and applied again to state that already reflects it |

An ingestor that keeps redelivering an input while no owner accepts it can deliver it to the recovered
branch more than once, so the number of times a redelivered input is applied is not fixed. An ingestor
without acknowledgements delivers nothing again, so it loses the input in the first two cases too.
[Failure At Each Boundary](./wasm-state.md#failure-at-each-boundary) extends this account to the
control plane's authority boundaries.

A branch holds back the acknowledgements of one callback at a time, until its guest has saved. A
node's save at shutdown waits for that callback as work in motion; see [Shutdown And
Restart](./wasm-state.md#shutdown-and-restart).

## State Tables

The bytes a guest saves are opaque to Nervix, so only the guest can say what its state holds and
change it safely. A guest declares its state as a fixed list of typed tables with
`nervix_state_tables`, serves paged scans with `nervix_scan_state_table`, and applies operator
row deletions and updates with `nervix_delete_state_rows` and `nervix_update_state_rows`:

1. **Table declaration (`nervix_state_tables() -> i32`).** The guest writes a
   `StateTablesDeclaration` FlatBuffers message into its reusable buffer and returns its byte size,
   or returns `0` when it declares no table. Each `StateTableDeclaration` carries a
   `ProcessorSchema` (the table's name and ordered columns, each with its `ProcessorType`,
   `optional` flag, and `sensitive` flag) and two capability flags: `allows_delete` and
   `allows_update` (both `false` by default). Table and column names follow the Plexus name rules:
   at most 128 ASCII letters, digits, `-`, `_`, `~` and `.`, compared and reported in lower case.
   The table name `header` is reserved for the built-in read-only metadata table. Table and column
   names must be distinct, every table must declare at least one column, every type must name a
   valid Nervix type, and counts are bounded. Nervix reads and validates this declaration on a
   scratch instance (without calling `nervix_init`) before any statement that creates, alters or
   rebinds the processor commits; a module missing `nervix_state_tables`, `nervix_scan_state_table`,
   `nervix_delete_state_rows`, or `nervix_update_state_rows` or returning an invalid declaration is
   refused before commit.
   - **Read-only by default:** Declare `allows_delete` only on tables whose rows can safely be
     erased, and `allows_update` only on tables whose rows can safely be rewritten. Declare any
     table that holds messages waiting to be sent (or other buffered delivery work) as read-only so
     operator statements cannot discard pending output.
2. **Table scan (`nervix_scan_state_table(ptr: i32, size: i32) -> i32`).** Nervix writes a
   `StateScanRequest` carrying the requested `table_name`, an optional opaque `position` (at most
   1,024 bytes; `null` on the first call for a branch), and `max_rows`. The guest writes a
   `StateScanReply` containing one Arrow IPC stream holding exactly one record batch of at most
   `max_rows` rows matching the table's declared schema (exact column count, Arrow types and
   nullability, with no nulls in non-optional columns) and an optional opaque `next_position` (at
   most 1,024 bytes, absent at end of table; when present, the batch must be non-empty and
   `next_position` must advance past the requested `position`).
3. **Row delete (`nervix_delete_state_rows(ptr: i32, size: i32) -> i32`).** Nervix writes a
   `StateDeleteRequest` carrying the `table_name` and one Arrow IPC stream containing the matched
   rows to remove (validated against the table's declared schema). The guest removes those rows
   from its own in-memory state and writes a `StateChangeReply`: either `Changed { rows_changed }`
   or `Refused { reason }`.
4. **Row update (`nervix_update_state_rows(ptr: i32, size: i32) -> i32`).** Nervix writes a
   `StateUpdateRequest` carrying the `table_name`, one Arrow IPC stream of the matched current rows,
   and one Arrow IPC stream of the corresponding updated rows (evaluated from `SET` and validated
   against the table's declared schema before the guest sees them). The guest applies the updates
   to its own in-memory state and writes a `StateChangeReply`: either `Changed { rows_changed }` or
   `Refused { reason }`.

For `SHOW WASM PROCESSOR <processor> STATE <table> [WHERE ...] [LIMIT <n> [AFTER '<token>']]`,
Nervix calls `nervix_scan_state_table` only on a scratch instance restored from the branch's newest
save in memory, never on the live instance that processes input. For each selected branch, the
branch's owner creates a scratch instance from the pinned module, initializes it with the branch's
`BranchInit`, restores the branch's newest save in memory with `nervix_load_state`, calls
`nervix_scan_state_table` in bounded batches, applies the `WHERE` predicate in the VM and applies
`LIMIT`, and discards the scratch instance. Each scratch scan runs behind the node's data-path
semaphore under the processor's `MAX FUEL`, `MAX MEMORY` and `MAX TABLE ELEMENTS`, the host's guest
buffer limit, state-read memory admission and the read's deadline. A scan never changes guest state,
never holds up the live guest, delivers no timeouts, and refuses `nervix_request_state_reset`. The
scanned state reflects the branch's newest save in memory, which lags the live instance by at most
the callback in progress. [State Inspection](./state-inspection.md) describes the unified table read.

For `DELETE WASM PROCESSOR <processor> STATE <table> [WHERE ...] [CANCEL AFTER ...]` and
`UPDATE WASM PROCESSOR <processor> STATE <table> SET ... [WHERE ...] [CANCEL AFTER ...]`, Nervix
first checks that the named table is declared and accepts that change (refusing the statement with
every declared table's allowed changes otherwise). On each selected branch, the change runs on the
live instance between two callbacks as one uninterrupted sequence behind the node's data-path
semaphore under the guest's `MAX FUEL`, `MAX MEMORY`, and `MAX TABLE ELEMENTS` limits: Nervix scans
the table with `nervix_scan_state_table`, filters with the VM, evaluates and schema-checks `SET`
assignments (for `UPDATE`), calls `nervix_delete_state_rows` or `nervix_update_state_rows`, saves
the resulting state through `nervix_dump_state`, and publishes the save before reporting the branch's
counts. No callback runs in between, no input is refused or dropped, and work parked on
`REQUIRED WAIT` stays parked. A guest refusal (`Refused`) leaves the live instance healthy and its
state unchanged, reporting `GUEST_REFUSED` for that branch. A guest trap or limit exhaustion is
handled like a trap in any callback: the live instance is dropped so the next callback restores from
the newest save, leaving the change unapplied, while other branches continue.

### Sensitivity Boundary

Nervix passes every input field's `sensitive` attribute to the guest in `BranchInit`, and trusts
the `sensitive` flag the guest declares on each column of its state tables:

- Columns marked `sensitive: true` are redacted in `SHOW WASM PROCESSOR ... STATE` replies, while
  `WHERE` conditions may still test them just like native state tables.
- **Guest author responsibility:** A guest's declared table schema is a trusted sensitivity
  boundary. Nervix cannot inspect opaque guest memory to determine how a state column was computed.
  A guest that copies or derives data from a sensitive input field into a state column it declares
  as `sensitive: false` discloses that value to operators reading that table. Preventing such
  disclosure is the guest author's responsibility.

### Per-Branch Scan Failures

If one branch's scratch scan fails — because the module fails to compile, the scratch instance
fails to instantiate, initialize or restore its saved state, the guest traps, exhausts `MAX FUEL`,
`MAX MEMORY`, `MAX TABLE ELEMENTS` or the host's guest buffer/state-read memory limit, returns a
negative refusal code, returns a malformed `StateScanReply` or an Arrow batch that violates the
declared schema or advancing-position contract, or exceeds the read's deadline — Nervix skips only
that branch, continues scanning the remaining branches, and returns both the healthy branches' rows
and a typed `branch_failures` entry naming the failed branch by its fingerprint, failure reason,
and diagnostic detail on the same `StateTablePage` reply. A scan failure never stops the node,
never latches the live instance, never fails a save, and never reaches the processor's error arms.

## Timeouts

A guest can call `nervix_timeout_after_nanos(delay)` while processing. The request is anchored at
that operation's supplied domain snapshot, and `delay` is a logical duration. The host returns a
monotonically increasing handle for that branch, counting from one, and answers a negative
`delay` with `-1`, which no granted handle can be. When the same bound domain and `START`
generation reach the requested instant, the host calls:

```text
nervix_on_timeout(handle)
```

After any successful timeout callback, the host repeatedly calls
`nervix_read_emit()` and forwards every emitted output group. Shared generated
columns work identically in timeout output. Input-column references remain
valid while their source token is live.

Timeout handles belong to the branch that requested them. Nervix persists pending host-scheduled
timeouts and the branch's next timeout handle counter alongside the guest's saved state, so a
recreated or moved branch restores its pending timeouts on the domain clock and fires each due
timeout once without waiting for another input. A [guest-requested reset](#guest-requested-reset)
drops the instance that asked together with every timeout it had requested, so no old handle
survives into the new lifetime.

## Quiesce Flush

When Nervix quiesces a branch — to hand it to a replacement node during an `ENTITY_PAUSE`
alteration or an ownership move, to pause its domain, to stop it for a coordinated reset, or to shut
it down — it calls:

```text
nervix_flush()
```

Emit every buffered output group during this call; the host drains them with `nervix_read_emit()`
exactly as it does after a timeout, and a flush that emitted output is completed by a
[save](#saves-and-acknowledgements) like any other callback. A flush that emits nothing decides no
input, so no save follows it. A guest that keeps input past `nervix_flush` leaves
it unacknowledged until the branch resumes; a branch that ends instead answers that input as not
processed, and an ingestor with acknowledgements sends it again. A guest that buffers between calls
must therefore release that buffer here instead of waiting for more input or for its next timeout. A
guest that never buffers can return success without emitting.

An ownership move asks the guest to flush before it copies the guest's state, and asks again
whenever a batch reached the guest after it answered. So the copy is taken only when the guest has no
input left that it wasn't asked to flush. From that copy on, the earlier instance runs no timeout that
falls due, and it gets no further `nervix_flush` either, unless a callback ran since the last one.
The new instance goes on from the copied state alone, so a result such as the total of a period leaves
once.

A change that rebuilds the domain asks for one flush while the domain drains. After it the guest
rests until the domain runs on: its timeouts wait, unless a source still waits for an input the
guest has not decided. If the rebuild replaces the instance meanwhile, the new one starts from the
saved state and without timeouts, so it has to request the timeout it needs again, as with any other
new instance.

This is what lets a WASM processor participate in `ENTITY_PAUSE` like every other stateful node:
the host pauses intake at the relay gate, asks the guest to flush, saves it, and restores that save
into the replacement instance.

## Rust SDK

The `nervix-wasm-sdk` crate owns the complete exported ABI surface — the
reusable buffer, envelope encoding and decoding, the emit queue, the
global-error channel, panic conversion, error-state latching, and
`GuestSnapshot` plumbing — and exposes the typed `Processor` trait instead.
See [Rust WASM Guest SDK](./wasm-guest-sdk.md) for installation and usage, and
`examples/wasm-processors/rust-guest` for the complete reference guest.

## Go Sketch

The prototype Go guest is in `examples/wasm-processors/go-guest` and is built with TinyGo:

```go
//go:wasmimport env nervix_domain_time_nanos
func hostDomainTimeNanos() int64

//go:wasmimport env nervix_timeout_after_nanos
func hostTimeoutAfterNanos(delayNanos int64) int64

var buffer []byte
var pendingEmit [][]byte

//export nervix_alloc
func nervixAlloc(size int32) int32 {
    if size < 0 {
        return -1
    }
    if cap(buffer) < int(size) {
        buffer = make([]byte, int(size))
    } else {
        buffer = buffer[:int(size)]
        clear(buffer)
    }
    return int32(uintptr(unsafe.Pointer(&buffer[0])))
}

//export nervix_process_batch
func nervixProcessBatch(ptr int32, size int32) int32 {
    input, code := readBufferRange(ptr, size)
    if code != 0 {
        return code
    }
    envelope, code := decodeEnvelope(input)
    if code != 0 {
        return code
    }
    _ = hostTimeoutAfterNanos(1_000_000_000)
    pendingEmit, code = buildOutputEnvelopes(envelope)
    return code
}

//export nervix_read_emit
func nervixReadEmit() int32 {
    if len(pendingEmit) == 0 {
        return 0
    }
    next := pendingEmit[0]
    pendingEmit = pendingEmit[1:]
    buffer = append(buffer[:0], next...)
    return int32(len(buffer))
}

//export nervix_state_tables
func nervixStateTables() int32 {
    // This sketch declares no state tables: it writes nothing and returns zero. A guest that
    // exposes state tables writes a StateTablesDeclaration message into buffer and returns its size.
    return 0
}

//export nervix_scan_state_table
func nervixScanStateTable(ptr int32, size int32) int32 {
    // This sketch declares no state tables, so any scan request is refused. A guest that declares
    // tables decodes StateScanRequest from buffer[ptr:ptr+size], encodes one Arrow IPC batch and
    // optional next_position into a StateScanReply in buffer, and returns its byte size.
    return -1
}

//export nervix_delete_state_rows
func nervixDeleteStateRows(ptr int32, size int32) int32 {
    // This sketch declares no changeable tables, so any delete request is refused.
    return -1
}

//export nervix_update_state_rows
func nervixUpdateStateRows(ptr int32, size int32) int32 {
    // This sketch declares no changeable tables, so any update request is refused.
    return -1
}
```

The Go guest uses bindings generated from `nervix_wasm.fbs`. FlatBuffers byte
vectors are exposed as slices backed by the input buffer, so parse Arrow IPC
directly from those slices while the ABI buffer remains alive. Guest-side
domain structs should stay explicit before they are passed to the generated
builders:

```go
type ackSidecar struct {
    Rows          []outputRow
    Acked         []ackTokenSet
    Nacked        []nackSet
    MessageErrors []messageErrorSet
}

type outputRow struct {
    Tokens      []uint64
    SourceToken *uint64
}

type ackTokenSet struct {
    Tokens []uint64
}

type nackSet struct {
    Tokens []uint64
    Reason string
}
```

Use the generated `MessagePayload` union and enum values rather than string
tags. In particular, an input reference to column zero must set the generated
column index to `0`. The same filter contract applies in Go: preserve the
complete row sidecar for rows you emit, add dropped rows to `Acked`, and add
rejected rows to `Nacked` with a reason.

Use the declared digits to choose an exact Go Arrow decimal type when reading or building a
decimal column. Given a generated `ProcessorType` whose kind is `Decimal`, the mapping is:

```go
func decimalArrowType(field *nervixwasm.ProcessorType) (arrow.DataType, bool) {
    precision := int32(field.DecimalPrecision())
    scale := int32(field.DecimalScale())
    if precision < 1 || precision > 76 || scale > precision {
        return nil, false
    }
    if precision <= 38 {
        return &arrow.Decimal128Type{Precision: precision, Scale: scale}, true
    }
    return &arrow.Decimal256Type{Precision: precision, Scale: scale}, true
}
```

Keep the values in Arrow's integer decimal types when computing with them. When forwarding an
unchanged field, the Go reference guest matches its name, exact type and nullability in branch
metadata and emits an input reference. A one-column destination of the first input's type and
nullability receives that first input column under its destination name. Input references also
preserve lists of decimals.

Build with TinyGo's non-WASI `wasm-unknown` target; standard Go only produces
`js/wasm` and `wasip1/wasm` modules. TinyGo compiles against the standard library
of the Go toolchain that `go` selects, so select the toolchain pinned in the
guest's `go.mod` explicitly; automatic selection keeps a newer host Go that
TinyGo may not support:

```bash
cd examples/wasm-processors/go-guest
GOTOOLCHAIN="$(sed -n 's/^toolchain //p' go.mod)" tinygo build \
  -target=wasm-unknown \
  -scheduler=none \
  -opt=z \
  -panic=trap \
  -no-debug \
  -o nervix_wasm_processor_go_guest.wasm \
  .
```

Because Nervix calls only the `nervix_*` exports and never calls TinyGo's `_initialize` reactor
entry point, a TinyGo guest must initialize TinyGo's heap once before its first heap allocation
(for example when `nervix_state_tables` runs on a fresh scratch instance before `nervix_alloc` or
`nervix_init`). The Go reference guest links `_initialize` with `//go:linkname` and invokes it once
at entry to `nervix_state_tables` and `nervix_alloc`.

## Common Mistakes

- Do not use WASI imports. The host does not provide WASI.
- Do not keep global mixed-branch state. Each module instance is branch-local.
- Do not invent ACK tokens. Only carry, ack, or nack tokens that arrived in the input sidecar.
- Do not omit `source_token` when preserving an input-derived row.
- Do not serialize a generated column separately for every route; place it once in the common generated batch and reference its index.
- Do not give common generated schema fields destination names; their names must be empty.
- Do not emit an encoded zero-column Arrow stream; use an empty byte string for an empty pool.
- Do not leave generated pool columns unreferenced or reuse a pool for routes with different generated row layouts.
- Do not rebuild unchanged input fields in the guest; emit input-column references.
- Do not ack/nack a token and also carry it into an emitted row.
- Do not silently accept an init payload whose schema does not match what the guest implements.
- Do not persist guest state in a custom host-facing format unless `load_state` can reject bad bytes cleanly.
- Do not save buffered input, ACK tokens, pending output, timeout handles, or latched error state in guest state; save only durable computation state.
- Do not call host ACK/NACK directly. The guest only reports lineage and decisions in the sidecar.

## Failure Diagnostics

Nervix reports a module that fails to compile, and every failure of a branch's guest
operations and saved state, in one shape:

```text
wasm processor '<processor>' <stage> failed (<branch>, resource '<resource>' version <version> file '<file>'[, export '<export>'][, saved state revision <revision>]): <cause>
```

`<branch>` is `branch` followed by the lowercase hexadecimal fingerprint of the branch's
key, or `unparametrized`. The fingerprint is the one `SHOW WASM PROCESSOR <processor> STATE` names
the branch's entry by, and a diagnostic never contains the key's field values, which the branch
schema may declare `SENSITIVE`. `<export>` names the
guest export whose call failed, or the export that runs the failed operation. `<revision>` appears
when the failed operation was restoring saved state, and is the revision of that save.
`<cause>` is the complete chain of failures below the stage, ending with the guest's own reason when
it put one on the global-error channel. A module that fails to compile is reported without a branch
or export. Diagnostics never contain guest payloads or saved state bytes, and a diagnostic raised on
another node reaches the session unchanged.

| Stage | What failed |
| --- | --- |
| `module compilation` | Resolving, reading, or compiling the pinned module file. |
| `instantiation` | Creating the branch store, instantiating the module, or resolving its exports; for a state inspection's scratch instance, also preparing it, such as the data-path semaphore or state-read memory refusing the render. |
| `initialization` | `nervix_init`. The saved state revision appears when the instance was about to restore state. |
| `snapshot envelope decoding` | `nervix_load_state` rejected the saved bytes with `-7`. |
| `application state restoration` | `nervix_load_state` rejected the saved application state with `-8`. |
| `state restore` | `nervix_load_state` failed without a verdict: a trap, an exhausted limit, or another negative code. |
| `batch processing` | `nervix_process_batch` and the emit reads that follow it. |
| `timeout callback` | `nervix_on_timeout` and the emit reads that follow it. |
| `quiesce flush` | `nervix_flush` and the emit reads that follow it. |
| `output emission` | An emitted envelope the host cannot decode, or output that fails validation. |
| `state snapshot` | `nervix_dump_state`. Nervix keeps the state saved last. |
| `state tables declaration` | `nervix_state_tables` on the scratch instance validated before commit, or a declaration that violates name, uniqueness, type or count bounds. |
| `state table scan` | `nervix_scan_state_table` on the scratch instance a state inspection scans, or a scan reply or Arrow batch that violates the declared schema or position rules. Reported in `branch_failures` on the `StateTablePage` reply only. |
| `state table delete` | `nervix_delete_state_rows` on the live instance between callbacks, or a `StateChangeReply` that cannot be decoded. Reported per branch on `StateChangeReport` (`GUEST_REFUSED`, `GUEST_TRAPPED`, `GUEST_LIMIT_EXCEEDED`, `GUEST_INVALID_REPLY`, `GUEST_FAILED`). |
| `state table update` | `nervix_update_state_rows` on the live instance between callbacks, or a `StateChangeReply` that cannot be decoded. Reported per branch on `StateChangeReport`. |
| `state authority check` | This node no longer holds the state: the branch's state generation or ownership moved on, so the guest is not asked to save, or not restored. |

For example, the branch keyed by tenant `alpha` whose guest rejects its saved counters after an
instance was recreated is reported as:

```text
wasm processor 'sessionizer' application state restoration failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource 'sessionizer' version 3 file 'sessionizer.wasm', export 'nervix_load_state', saved state revision 12): wasm guest rejected the application state in its saved snapshot: counters header is truncated
```

## Troubleshooting

`module compilation failed`

: The module is not valid `wasm32-unknown-unknown`, imports something outside
  the `env` functions listed above, or is not actually a WASM module.

`wasm module uses ..., which a guest may not use`

: The module needs a WebAssembly feature outside the guest contract, such as a
  shared memory or atomic instructions from the threads proposal. Build it
  without that feature; [WebAssembly Features](#webassembly-features) lists what
  a guest may use.

`missing required export`

: The guest did not export one of the required `nervix_*` functions with the
  expected C ABI signature.

`guest buffer size ... exceeds configured limit`

: The host refused to write or read a buffer larger than the configured safety
  limit. Split the output, reduce the input batch size, or raise `MAX MEMORY` if
  the processor's linear-memory ceiling is the constraining limit.

`wasm guest exhausted MAX FUEL ...`

: One logical guest operation consumed its complete Wasmtime fuel budget. Raise
  `MAX FUEL` for expected work or remove an unbounded/overly expensive guest loop.

`the node refused to charge the wasm guest's memory`

: The guest's linear memory and table would exceed the node's whole state-read
  memory, so no wait could make room for them. Reduce the guest's allocation or
  `MAX MEMORY`, or raise `--execution-state-read-memory-bytes`. The cause beneath
  names the guest's memory, its table slots and the pool's capacity.

`wasm guest exceeded MAX MEMORY ...`

: The branch guest tried to instantiate or grow linear memory beyond `MAX MEMORY`.
  Reduce guest allocation or raise the declared ceiling.

`wasm guest exceeded MAX TABLE ELEMENTS ...`

: The branch guest's table needs more slots than `MAX TABLE ELEMENTS`, either at instantiation,
  where the module's initial table is larger than the ceiling, or through `table.grow`. Raise the
  declared ceiling to cover the table the module links, or stop the guest growing its table.

`wasm module defines ... linear memories, but a guest defines at most 1`

: The module defines a second linear memory, which the guest contract does not allow. Keep every
  buffer in the one exported `memory`.

`wasm module defines ... tables, but a guest defines at most 1`

: The module defines a second table, which the guest contract does not allow.

`generated column ... has ... rows, but the routed output has ... rows`

: A generated pool and one referencing route disagree. Emit exactly one
  `rows` entry per generated Arrow value, or move the incompatible route into a
  separate output group.

`missing source token for output row ...`

: An output uses an input-column reference, but the row does not select a live
  input row. Preserve the host-provided `source_token` and keep it in `tokens`.

`wasm output referenced unknown ack token ...`

: The guest emitted or completed a token that did not come from the host input
  sidecar for the current live instance.

`snapshot envelope decoding failed` or `application state restoration failed`

: The guest rejected the saved state it was asked to restore. Under the default
  `ON REJECTED STATE PRESERVE`, Nervix keeps that state and reports the rejection
  again, with the same saved state revision, each time the branch is
  instantiated. Keep `load_state` strict; rejecting the state is preferred to
  running with partially decoded state. Declare `ON REJECTED STATE RESET` to have
  the branch's lifetime replaced once instead; see
  [Recovering A Rejected Snapshot](#recovering-a-rejected-snapshot).

`rejected-state recovery failed`

: A processor that declares `ON REJECTED STATE RESET` could not replace the
  rejected lifetime, and the one attempt that lifetime was worth is now spent.
  The branch keeps reporting its rejection until an operator acts.
  `SHOW WASM PROCESSOR <processor> STATE` reports the attempt as the recovery
  of the branch's entry, naming the generation, the verdict, the request and
  the outcome.

`state restore failed`

: Restoring the saved state failed without a verdict on it, for example because
  the guest trapped or exhausted `MAX FUEL`. Fix the failure; the saved state is
  unchanged and is restored again on the next attempt.
