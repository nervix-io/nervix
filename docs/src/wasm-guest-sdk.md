# Rust WASM Guest SDK

The `nervix-wasm-sdk` crate is the supported way to write Nervix WASM
processor guests in Rust. A guest implements the `Processor` trait for one
branch-local type and registers it with `export_processor!`; the SDK owns the
complete guest side of the [WASM processor ABI](./wasm-processor-guests.md):
the reusable linear-memory buffer, FlatBuffers envelope encoding and decoding,
the emit queue, the global-error channel, panic conversion, error-state
latching, and guest snapshot plumbing. Processor code only sees typed inputs,
typed outputs, and the branch configuration.

Use this chapter to write a Rust guest. The
[WASM Processor Guests](./wasm-processor-guests.md) chapter remains the
authoritative wire contract the SDK implements and the reference for guests
written in other languages.

## Installing The SDK

The SDK is not published to crates.io yet. Install it as a git dependency from
the Nervix repository and pin a revision so builds stay reproducible:

```toml
[package]
edition = "2024"
name = "my-wasm-guest"
version = "0.1.0"

[lib]
crate-type = ["cdylib"]

[dependencies]
arrow-array = "58"
error-stack = "0.5"
nervix-wasm-sdk = { git = "https://github.com/nervix-io/nervix", rev = "<commit>" }

[profile.release]
codegen-units = 1
lto = true
opt-level = 3
panic = "abort"
strip = true
```

Guests are native `wasm32-unknown-unknown` modules without WASI:

```bash
rustup target add wasm32-unknown-unknown
cargo build --target wasm32-unknown-unknown --release
```

The finished module is
`target/wasm32-unknown-unknown/release/my_wasm_guest.wasm`.

## A Minimal Guest

The SDK's representation properties exercise all current scalar and nested Arrow types, null
validity and float bits, retained input buffers, shared output columns and ordered emissions.
Snapshot properties preserve raw application bytes, accept a domain rename with the same branch
contract, and reject another branch configuration before calling application restore. They run
through the production SDK APIs in both ordinary Bolero tests and registered sanitizer targets;
the [WASM representation register](https://github.com/nervix-io/nervix/blob/main/tests/wasm-representation-coverage.md)
states the projections and verification boundaries.

This guest passes every input field through unchanged and appends one
generated `bucket` column. It assumes the destination schema lists the input
fields first and a required `bucket STRING` field last:

```rust
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array, StringArray};
use error_stack::{Report, Result};
use nervix_wasm_sdk::{
    BranchContext, GuestContext, GuestError, InputBatch, OutputColumnRef, OutputEnvelope,
    Processor,
};

struct SeverityBucketer;

impl Processor for SeverityBucketer {
    fn create(branch: &BranchContext) -> Result<Self, GuestError> {
        if branch.output_schemas().len() != 1 {
            return Err(GuestError::failed(
                "severity_bucketer expects exactly one TO relay",
            ));
        }
        Ok(Self)
    }

    fn process_batch(
        &mut self,
        ctx: &mut GuestContext<'_>,
        input: InputBatch,
    ) -> Result<(), GuestError> {
        let mut buckets = Vec::new();
        for batch in input.batches() {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| GuestError::failed("input column 0 must be a required I32"))?;
            for row in 0..values.len() {
                buckets.push(if values.value(row) >= 100 { "HIGH" } else { "LOW" });
            }
        }

        let mut output = OutputEnvelope::new();
        let bucket = output.add_generated_column(
            Arc::new(StringArray::from(buckets)) as ArrayRef,
            false,
        );
        let input_fields = u32::try_from(ctx.branch().input_schema().fields.len())
            .map_err(|_| Report::new(GuestError::InvalidSize))?;
        let mut columns = (0..input_fields)
            .map(|column_index| OutputColumnRef::Input { column_index })
            .collect::<Vec<_>>();
        columns.push(OutputColumnRef::Generated {
            column_index: bucket,
        });
        let relay = ctx.branch().output_schemas()[0].name.clone();
        output.add_route(relay, columns, input.acks().clone());
        ctx.emit(output)
    }
}

nervix_wasm_sdk::export_processor!(SeverityBucketer);
```

Reusing `input.acks().clone()` preserves the complete host row sidecar: every
output row keeps its tokens and `source_token`, so input-column references and
route expressions such as `input.field` keep working, and pre-existing
terminal decisions pass through unchanged.

## Lifecycle

The host creates one guest instance per branch. The SDK maps the ABI
callbacks onto the trait:

| Trait method | When the host calls it |
| --- | --- |
| `create` | Branch initialization, with the decoded `BranchInit` payload as a `BranchContext`: domain, the branch key, which is absent for the unparametrized instance of an unparametrized processor, and the exact input and output schemas. |
| `process_batch` | One input envelope, decoded into an `InputBatch`: Arrow record batches and the ACK sidecar. |
| `on_timeout` | A previously requested domain-clock timeout fired. |
| `flush` | The runtime is quiescing this branch: for an entity or domain pause, an ownership move, a coordinated reset, or a shutdown. Emit everything the processor still buffers; whatever it keeps stays unacknowledged until the branch resumes. |
| `save_state` | After every `process_batch` and `on_timeout` call that succeeded, unless it requested a new state lifetime; after a successful `flush` that emitted output; and once more as the branch moves to another node. Return the processor's durable computation state, or an error when it cannot be serialized. |
| `restore` | The host recreates the branch, for example after a restart or on the node a branch moved to, and hands it the application state of the save the branch continues from. |
| `describe_state` | A state inspection reads the branch, on a scratch instance the host restores from the branch's newest save and discards afterwards. Return the [description of the processor's state](#describing-state). |

Keep all state branch-local. Never aggregate across branch keys inside one
guest, and reject init payloads whose schemas the guest does not implement
instead of accepting them silently.

## Building Output

`OutputEnvelope` builds one output group:

- `add_generated_column(array, optional)` places one immutable Arrow array in
  the common generated pool and returns the index used by
  `OutputColumnRef::Generated` references. The SDK encodes the pool with the
  required empty field names; `optional` must match the nullability of every
  destination field that references the column. Several routes, or several
  fields in one route, may reference the same index.
- `add_route(relay, columns, acks)` adds one routed output. `columns` align
  positionally with the destination relay schema:
  `OutputColumnRef::Input { column_index }` references an unchanged input
  column without re-serializing its values, `Generated` references the pool,
  and `Uninitialized` leaves an optional destination field to materialize as
  typed NULLs.
- `GuestContext::emit` encodes the envelope and queues it; the host collects
  every queued envelope after the callback returns. Routes that need different
  generated row counts or ordering belong in separate emitted envelopes.

Row lineage follows the ABI contract: preserve the complete row sidecar for
rows you keep, put dropped rows' tokens in `acked`, failed rows in `nacked`
with a reason, and rows for the route's error arms in `message_errors`. The full validation rules
are in [WASM Processor Guests](./wasm-processor-guests.md).

`ProcessorTypeArrow::arrow_data_type` maps ABI schema types to the exact Arrow
types Nervix compares, including `Datetime` as
`Timestamp(Nanosecond, "+00:00")`, `Duration` as `Duration(Nanosecond)` and `Bytes` as Arrow
`Binary`. Use it when constructing generated arrays for non-trivial destination fields. A
`DURATION` field reaches the guest as a `DurationNanosecondArray`, whose values are `i64` counts of
nanoseconds under Arrow's `DurationNanosecondType`, and the guest returns one the same way.
`ProcessorType::Decimal` carries checked `DecimalDigits`. Its Arrow type is `Decimal128` through
38 digits and `Decimal256` through 76, with the exact precision and scale from the declaration.
When producing a decimal array, keep its signed integer coefficients and set the precision and
scale to match the output field. The host checks the coefficients and offers a row with too
many digits to that output's validation error arms. Rebuild the module with the SDK that uses
message identifier `NVXA`.

## Error Handling

The `Processor` callbacks and fallible SDK methods return
`error_stack::Result<T, GuestError>`. Create a report where a failure occurs;
keep a source error in that report and add context when the guest gives it a
processor-specific meaning. The SDK renders the report only when it crosses the
guest ABI, so its Rust callers can still inspect typed causes.

- Message errors are lineage: route the affected tokens through the
  `message_errors` sidecar of an emitted envelope. The host offers each to the route's error arms.
- A generated decimal value outside its declared precision raises a validation error for the
  row on the route you published. The host still delivers valid rows.
- `GuestContext::report_global_error(reason)` reports a global processor error
  from a callback that returns successfully. The host treats the callback as failed: it dispatches
  none of its output and offers the failure to the processor's own error arms as an `INTERNAL`
  [guest failure](./wasm-processor-guests.md#guest-failures). The guest latches into error state.
- Returning `Err(GuestError::failed(reason))` from a callback reports the
  reason through the global-error channel, fails the callback, and latches the
  guest into error state. `GuestError::failed` creates the report for that
  failure. Other `GuestError` variants return their negative ABI code without
  latching.

After a failed callback the host saves nothing and discards the instance. The next input for the
branch creates another one from the state saved last, so nothing the failed callback changed is
kept, and neither is its error state. The latch only makes whatever is still called on the failed
instance report the same failure.

The guest ABI fixes only that a failure is negative, and reserves `-7` and `-8`
for `nervix_load_state` verdicts and `-9` for a refused reset request. The SDK
numbers its other failure kinds, and the example guests return the same codes:

| Code | `GuestError` | Meaning |
| --- | --- | --- |
| `-1` | `InvalidSize` | A byte size is negative or does not fit the guest address space. |
| `-2` | `OutOfBounds` | A pointer and size range lies outside guest memory. |
| `-3` | `NotInitialized` | The processor was invoked before `nervix_init`. |
| `-4` | `ArrowIpc` | An Arrow IPC decode or encode error. |
| `-5` | `Protocol` | A batch envelope decode or encode error. |
| `-6` | `Failed` | The guest latched into error state; the reason is on the global-error channel. |

Panics are converted into latched global errors; with `panic = "abort"` they
surface as Wasmtime traps, which the host also treats as
[guest failures](./wasm-processor-guests.md#guest-failures). The SDK's export wrapper is the guest's
declared panic boundary: a guest's own panic is its documented failure, and only that wrapper
observes it. A panic in the node that runs the guest is not a guest failure: it ends the node's
process ([Panics End The Process](./errors-and-diagnostics.md#panics-end-the-process)).

## Guest State

The runtime persists and replicates guest state so it can recreate the guest for a branch.
[WASM State And Recovery](./wasm-state.md) describes how. `save_state` returns the processor's
durable computation state. It includes everything the recreated guest needs to continue, such as
counters, aggregates, or open windows. The SDK stores those application bytes
in its snapshot together with the branch configuration the guest was
initialized with, and `restore` receives the application bytes back.

Save computation state, never execution state. The input a processor still
buffers, its ACK tokens and row sidecars, and output envelopes it has not emitted
belong to the live instance and mean nothing to one created later. Release
buffered input from `flush`; ACK tokens are host-local runtime capabilities that
are never persisted or replicated, and when ACK state is lost with a processor
owner, the upstream ingestor reacts according to its delivery mode and retry
policy. The SDK keeps its own execution state out of the snapshot as well: a
recreated instance starts without error state and with an empty emit queue.
Host-scheduled timeouts requested through `GuestContext::request_timeout` are
persisted and restored by Nervix alongside the saved snapshot so pending timers
continue to follow the domain clock across moves and restarts.

`save_state` is fallible. Return an error when the state cannot be serialized:
Nervix reports a `state snapshot`
[failure](./wasm-processor-guests.md#failure-diagnostics), refuses the inputs of the callback it
followed and discards the instance. It keeps the state saved last, and the next instance restores
that. The error follows the same rules as a callback error: `GuestError::failed` puts its reason on
the global-error channel and latches the instance into error state.

`restore` must stay strict: reject bytes the current build cannot interpret
instead of silently resetting. Empty application bytes are the valid state of a
stateless processor, not a request to discard state: the default `save_state`
returns them, the SDK still wraps them in a snapshot, and the default `restore`
accepts them and rejects anything else.

The SDK reports every restore verdict with the reserved
[`nervix_load_state` codes](./wasm-processor-guests.md#contract-summary): a
snapshot it cannot decode, including its branch configuration, or a snapshot
taken under a different branch configuration than the one the instance was
just initialized with, is a rejected snapshot envelope, and any error `restore`
returns is a rejected application state with that error as the reason. Nervix
keeps the saved state after a rejection and reports it under the
`snapshot envelope decoding` or `application state restoration`
[failure stage](./wasm-processor-guests.md#failure-diagnostics), so return an
error from `restore` only when the saved state itself is unusable.

## Declaring, Scanning, And Changing State Tables

`state_tables`, `scan_state_table`, `delete_state_rows`, and `update_state_rows` let an operator
inspect and change a processor's state through `SHOW`, `DELETE`, and
`UPDATE WASM PROCESSOR <processor> STATE <table> [WHERE ...]`. Because the bytes `save_state`
returns are opaque to Nervix, the guest declares the fixed list of state tables its module exposes,
declares per table which changes it accepts (`allow_delete()` / `allow_update()`, both `false` by
default), answers paged scan requests, and applies row deletions and updates through its own
functions:

```rust
fn state_tables() -> Result<StateTablesDeclaration, GuestError> {
    let mut declaration = StateTablesDeclaration::new();
    declaration.add_table(
        "progress",
        vec![ProcessorField {
            name: "processed_rows".to_string(),
            ty: ProcessorType::U64,
            optional: false,
            sensitive: false,
        }],
        false,
        false,
    )?;
    Ok(declaration)
}

fn scan_state_table(
    &self,
    request: &StateScanRequest,
) -> Result<StateScanReply, GuestError> {
    if request.table != "progress" {
        return Err(GuestError::application(format!(
            "unknown state table '{}'",
            request.table
        )));
    }
    let columns: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(vec![self.processed_rows]))];
    StateScanReply::from_columns(
        "progress",
        &[ProcessorField {
            name: "processed_rows".to_string(),
            ty: ProcessorType::U64,
            optional: false,
            sensitive: false,
        }],
        columns,
        None,
    )
}

fn delete_state_rows(
    &mut self,
    _request: &StateDeleteRequest,
) -> Result<StateChangeOutcome, GuestError> {
    Ok(StateChangeOutcome::Refused {
        reason: "table is read-only".to_string(),
    })
}

fn update_state_rows(
    &mut self,
    _request: &StateUpdateRequest,
) -> Result<StateChangeOutcome, GuestError> {
    Ok(StateChangeOutcome::Refused {
        reason: "table is read-only".to_string(),
    })
}
```

The default `Processor::state_tables` declares no tables (the processor still offers the built-in
read-only `header` table), the default `Processor::scan_state_table` refuses every table name as
unknown, and the default `Processor::delete_state_rows` and `Processor::update_state_rows` refuse
every change with `StateChangeOutcome::Refused` without latching the guest's error state. Nervix
validates `state_tables` and verifies that all four state-table exports exist on a scratch instance
before the statement that creates, alters or rebinds the processor commits.

A table is read-only by default. Only opt into `allow_delete()` or `allow_update()` for tables
whose rows can safely be removed or edited by an operator; declare any table that holds messages
waiting to be sent (or other buffered delivery work) as read-only so an operator cannot discard
pending messages through a state-change statement.

For `SHOW`, the host calls `scan_state_table` only on a scratch instance it restored from the
branch's newest save in memory and discards afterwards, never on the instance that processes input,
so scanning state cannot change, delay or fail the branch, and `GuestContext` is not available. An
error, trap or limit exhaustion during a scan skips only that branch and reports its fingerprint
and typed failure reason on the `StateTablePage` reply without stopping other branches or latching
the live instance.

For `DELETE` and `UPDATE`, Nervix runs one uninterrupted sequence on each selected branch's live
instance between callbacks: it scans the table through `scan_state_table`, filters rows with the VM
(and computes and schema-checks updated rows for `UPDATE`), calls `delete_state_rows` or
`update_state_rows` with the matched Arrow batches, saves the resulting guest state like any
callback, and publishes it. No input is refused and no `REQUIRED WAIT` work is discarded. Returning
`StateChangeOutcome::Refused` leaves the live instance healthy and unchanged and reports
`GUEST_REFUSED` for that branch; trapping or exceeding limits drops the live instance so the next
callback restores from the newest save, leaving the change unapplied, while other branches continue.

Nervix passes every input field's `sensitive` attribute to the guest in `BranchInit` and redacts
every state column the guest marks `sensitive: true` in `SHOW WASM PROCESSOR ... STATE` replies
(while still letting `WHERE` conditions test those columns). A guest's declared table schema is a
trusted sensitivity boundary: a guest that copies sensitive input into a state column it declares
as `sensitive: false` discloses that value, and preventing that is the guest author's
responsibility. See [WASM Processor Guests](./wasm-processor-guests.md#state-tables) and
[State Inspection](./state-inspection.md).

## Requesting A New State Lifetime

`GuestContext::request_state_reset()` asks Nervix to replace the complete guest-state lifetime of
the branch the callback is running in. Nervix performs the replacement after the callback returns
and never calls back into the guest to do it, so the SDK is never re-entered. The request selects
nothing: it is scoped to the calling branch and to the generation it runs in, and it is routed
through the coordinated reset with its durability and replica-fencing guarantees.

The request is terminal for the callback that made it. Output queued with `GuestContext::emit` is
discarded, the input the branch holds is left unacknowledged for its ingestor to redeliver, nothing
is saved, and the instance is dropped with its pending timeouts. Effects earlier callbacks published
stand. The processor is then created by `Processor::create` in the new lifetime, without a
`Processor::restore` call, and it is that initialization — not the returned `Ok(())` — that tells
the guest its new lifetime began.

Asking repeatedly, in one callback or across the callbacks of one lifetime, replaces that lifetime
exactly once. The call returns the host's own answer, `StateResetRequestAnswer`. A `GuestContext`
exists only inside `process_batch`, `on_timeout`, and `flush`, which are exactly the callbacks
Nervix accepts a request from, so a processor sees `Accepted` unless the host it runs on disagrees
about which operation is in progress.

Use it when the processor's own state is unusable and must be abandoned, not to clear fields.
Clearing fields is an ordinary application-state mutation that the next
[save](./wasm-processor-guests.md#saves-and-acknowledgements) records.

```rust,ignore
fn process_batch(
    &mut self,
    ctx: &mut GuestContext<'_>,
    input: InputBatch,
) -> Result<(), GuestError> {
    if self.counters_are_unusable(&input)? {
        if ctx.request_state_reset() == StateResetRequestAnswer::Refused {
            return Err(GuestError::failed("host refused the state reset request"));
        }
        return Ok(());
    }
    // ... ordinary processing
    Ok(())
}
```

## Timeouts

`GuestContext::request_timeout(delay)` asks the host for a domain-clock
timeout and returns its handle; when the domain clock reaches the requested
time the host calls `on_timeout` with that handle. Output emitted from the
timeout callback is routed exactly like batch output. WASM processors have no
`FLUSH` clause — guest-requested timeouts and emitted envelopes own the output
cadence.

Host-scheduled timeouts belong to the branch that requested them and are
persisted by Nervix alongside the branch's saved state. A recreated or moved
instance restores its pending timeouts on the domain clock and receives
`on_timeout` when they fall due even if no new input arrives, while a
guest-requested or operator-triggered state reset clears them with the ended
lifetime.

## Deploying A Guest

Upload the built module as a resource version and reference it from the
processor declaration:

```sql
CREATE RESOURCE normalizer;
UPLOAD RESOURCE normalizer VERSION 'path/to/resource-directory';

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
        normalized = normalized;
```

`VERSION` is mandatory. `VERSION LATEST` binds the highest completed version when the statement is
applied; either form stores one concrete version, so a later upload does not replace the module a
processor runs.

See [Resources](./resources.md) for uploads and
[Runtime Nodes](./processors.md) for the complete `CREATE WASM PROCESSOR`
grammar.

## Reference Guest

The complete reference guest — global-row filtering across buffered batches, a
generated column shared by multiple routes, message errors, global errors, a
failing state save, and a row ordinal as its saved state, followed by the running total of a
`DURATION` field named `wait` when its input has one, which it also returns as a generated
`total_wait` column and describes as its `waits` section — is
`examples/wasm-processors/rust-guest` in the Nervix repository. Build it with:

```bash
cargo build \
  --manifest-path examples/wasm-processors/rust-guest/Cargo.toml \
  --target wasm32-unknown-unknown \
  --release
```

The module is produced at
`examples/wasm-processors/rust-guest/target/wasm32-unknown-unknown/release/nervix_wasm_processor_rust_guest.wasm`.
