# Client Representation Coverage

Names drawn from `nervix-arbitrary` include current Plexus keyword spellings where their name
kind and domain admit them. The [property register](../docs/src/property-testing-and-fuzzing.md)
records each generated domain's revision and input bounds.

Every target below is registered in `tests/bolero-targets.toml`, runs its production path in ordinary
tests and sanitizer-backed libFuzzer, and replays source-adjacent current-domain corpus seeds.
Generators and Arrow dependencies remain in their owning test harnesses.

| Current representation | Target | Complete oracle |
| --- | --- | --- |
| `ClientMessage` | `client-requests` | Complete typed request equality, request identity, prepared retry bytes and re-encoding equality; command/transaction positions, completion/choice context, subscriptions, clocks, producer and consumer requests |
| `Reply` | `client-replies` | Complete typed equality for every reply union member and disposition, every open refusal with each refusal recovery; ordered statement results and diagnostics, transaction/impact inspection with each ownership move's exact unit kind and full 64-bit instance ordinal and each step's planned memory, the memory warnings of a command and of every restored domain, all backup cut kinds with ordered quiesce times and exact counters, restore/resource metadata, the state inspection envelope's WASM tables (pinned binding; per unit its default generation, reset with request, scope, phase, reason, generation and readiness, entry, checkpoint and recovery-outcome counts, its newest published, persisted and replica revisions, and ordered branch entries with their checkpoint's revisions, recovery and guest-state description: restored generation and revision, and either sections of always-sensitive fields with their row counts or a failed render at every stage with its diagnostic), Row opening schemas and client I/O descriptions/outcomes |
| Memory plan of a transaction step and memory warnings | `client-wire-memory-plan` | Complete equality of an assessment, with every graph node's request, holdings, limits, unit runs and servers, every server's room or why it was not read, and every crowded parametrizer, and of a command's warnings; the totals a reader derives are the ones the server had, because no total travels |
| Memory plan and warnings under hostile bytes | `client-wire-memory-plan-malformed` | A typed refusal, or a plan and warnings the encoder writes and reads back as themselves |
| `ServerMessage` events | `client-events`, `client-row-views` | Complete event equality, leader write readiness, every notice level and kind, a refused open's availability of every kind; retained graph text and entities; every Row cell, subscription generation and branch; unsolicited request identity remains absent |
| Upload start/chunk/reply | `client-streams` | Complete start and outcome equality, optional correlation, upload/version identity and opaque chunk bytes; retained slices survive frame and decoded-owner drop |
| Backup download request/start/chunk/complete/failure/redirect | `client-streams` | Complete typed values and exact shared chunk bytes |
| Restore start/chunk/reply | `client-streams` | Complete archive, execution identity, statement text, upload failure and structured command outcome; exact retained chunk bytes |
| Reply parts and assembly | `client-reply-transfer` | Concatenated chunks equal the original complete encoding; offsets, total, identity and final typed reply match; rejected identity and duplicate appends leave progress unchanged |
| Wire Row writer and views | `client-row-views` | Every scalar width and type, float bits, signed nanosecond timestamps and durations, UTF-8/NUL, bytes, null, redaction, fixed arrays and nested/empty vectors; opening schema conformance and cloned buffer lifetime |
| Runtime Arrow to Row | `client-arrow-rows` | Original Arrow logical values and validity recursively compared with production cells; complete opening metadata, selected order, interleaved branches, frame segmentation, explicit sensitivity redaction and retained frames |
| Arrow selection rejection | `client-arrow-selection` | Typed whole-input failure on bounds/order/duplicates and branch-count mismatch; a subsequent complete encoding succeeds |
| Shared C binding | `client-binding-rows` | Exact schema, column states, native scalar bits, variable bytes and offsets, branch values and retained frame bytes after releasing the original reference |
| Shared C binding batch builder and Arrow IPC | `client-ffi-host-columns` | Existing owning property compares complete host columns at every nested level with the built batch and its canonical Arrow IPC stream, after overwriting the input buffers |
| Shared C binding field descriptors | `client-ffi-field-descriptors`, `client-ffi-field-descriptors-malformed` | A field described level by level equals the complete original field, a name in any letter case folding to its canonical spelling; the field and level accessors read back every level's `nx_type` and element count as the header declares them; every invalid level, name or call order fails as an invalid argument and leaves the list as the accepted calls built it |
| Host session runtime Arrow C data exchange | `client-host-arrow-columns` | A batch built level by level, which the Python package exports and imports through the Arrow PyCapsule interface, exports a row schema that imports as its struct type and comes back through its exported struct array and its exported stream as the complete original batch: Arrow logical values with validity, and its canonical Arrow IPC stream byte for byte |
| Host session runtime typed field descriptions | `client-host-typed-field-descriptors` | A field described as `FieldType` levels, as the Python package passes a host's description, equals the complete original field, and every scalar level names its scalar back through its field type's kind |
| Host memory warnings | `client-host-memory-warnings`, `client-python-memory-warnings`, `client-jvm-memory-warnings` | Every shortfall with its server, room, bound, control group and graph nodes, every pending figure and every crowded parametrizer, in the server's order, read through the views each host reads, the Python classes and the Java records, after the outcome that carried them is gone |
| Client emitter delivery decoder | `client-emitter-deliveries` | The server's owning property decodes the stream a client emitter wrote through `EmitterDelivery::decode_record_batch`, the decoder every delivery uses, to the Arrow schema of exactly the declared fields and every delivered row, and has the same bytes refused under another row count or other fields; the [Arrow map](./arrow-representation-coverage.md) records its oracle |
| Every FlatBuffers root under hostile bytes | `client-arbitrary-frames`, `client-frame-corruption` | Production verification and actual decoding under fixed frame, string, collection and depth budgets; typed failure or deterministic acceptance, including Row validation |
| Request union tags | `client-discriminators` | All byte-valued tags structurally verified before use; unknown tags return the owning typed union error |

Request, reply and event family sweeps compare their covered discriminants with the current schema's
declared unions. Reply parts and Row events have their own targets. Each valid-value target treats
an encoding, verification or decoding failure as a failure of its property.
Native producer and consumer openings include their committed generation and endpoint contract in
the complete equality assertion.

## Contract Boundaries

- Float equality means equal bits, including signed zero and NaN payloads. Null differs from a
  present zero or empty value. A redacted sensitive cell is compared with the explicitly redacted
  contract; it is never treated as an equal readable value.
- Arrow physical offsets and allocation layout are private. Its schema, logical cells, validity,
  selected order and branch association are the oracle. Selection of no rows emits no frames;
  every encoded Row batch is nonempty.
- The generic wire properties own no Arrow representation. Graph JSON, connector submission and
  consumer payloads remain exact opaque text or bytes. The `dataflow-graph-json` property compares
  the graph that Graph JSON describes. There is no Row JSON conversion or implicit cast in these
  assertions.
- A host spells a field name in any ASCII letter case, and the binding folds it to the
  vocabulary's lower-case name, so a name read back is the canonical spelling. The descriptor
  properties compare `nx_type` integers with the values the header declares, not with the
  binding's own type conversions.
- The binding's scalar column copies use native byte order. Nested vectors remain readable from
  retained Row frames; asking for a scalar variable-width view of a vector fails with the typed
  type error.
- Malformed targets have a 16 KiB frame budget, 32 KiB transfer budget, 64 collection entries,
  2048 string bytes and depth 16. Inputs include truncation, offset/length corruption, unknown union
  tags and the frame-size boundary. They assert pure representation behavior. Session admission,
  cancellation and recovery retain their public Cucumber and concurrency evidence.

The public scenario `A malformed request is refused with a typed rejection and the session keeps
serving` checks invalid execution text, a split UTF-8 cursor, page sizes zero and above 100, then
valid completion and command requests, on both one- and three-node clusters. Existing native and
binding conformance scenarios exercise extrema, sensitive/null cells, interleaved branches,
command errors, closure, client I/O and clock attachment over live sessions.
