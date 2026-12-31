# VM Functions

*Plexus, the Nervix graph definition language.*

Every Plexus expression runs through one expression VM. That covers a route's `SET`, `WHERE`, and
`INVOKE`, a source or processor filter, a processor key assignment, an emitter mapping, and a
window aggregate's arguments. This chapter is the implementation reference for that VM and its
function catalog. It covers:

- how an expression Model becomes a compiled program
- how a program executes over an Arrow batch
- which kernels compute each function family, and how far each one vectorizes
- how window aggregates and sketches keep branch-local state
- how to add a function without weakening any of these contracts
- what adding an internal type takes, in the VM and in every layer beside it

[Expression Functions](./filter-map-functions.md) owns every contract a user relies on: signatures,
exact types, nulls, errors, limits, and measured costs. This chapter explains how the
implementation delivers those contracts, and links to the reference instead of restating them.
Four other chapters own neighbouring contracts:

- [Data Plane](./data-plane.md): payload, persistence, and acknowledgement semantics
- [Data-Plane Concurrency](./data-plane-concurrency.md): the concurrency of branch tasks and
  published state
- [Domain Clock](./domain-clock.md): the execution snapshot that supplies every expression's time
- [Shutdown And Recovery](./shutdown.md): what a stopping node does with windows it has not emitted

Five rules hold throughout:

- **Arrow batches are the only payload.** A program reads Arrow columns and writes Arrow columns.
  No row is ever held as a map of fields. A value every row shares is held once, not copied into
  each row.
- **Types are exact.** The compiler never inserts a conversion, and every operation's result type
  is decided when the program is compiled.
- **A failure belongs to a row whenever it can.** A kernel records which rows failed and why. Only
  a failure of the batch as a whole, such as a UDF trap, fails the batch.
- **Time is an input.** No kernel reads a clock. The current time arrives in the execution context
  from the caller's domain execution snapshot.
- **The VM decides nothing about the graph.** It runs one program against the bindings its caller
  hands it, and knows nothing of relays, branches, schedules, or connectors.

## Ownership By Layer

The predicate capability and its execution entry point keep paired supported and rejection
Rustdoc examples beside their APIs. `just test-capability-docs` runs them in normal tests and CI,
separately from [execution and concurrency evidence](./execution-primitives.md#verification-contracts).

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | Expression Models in `nervix-models` | `Expression`, `RouteConstruction`, `Assignment`, `Invocation`, and `JsonPath`. A builtin name is a validated `BuiltinFunctionName` identifier, not a closed set, and a UDF name is a `UdfName`. |
| Language | `nervix-plexus` | Parsing a call as a generic `name(args)` or `udf::name(args)` into those Models. The grammar has no function-name table; completion emits a typed builtin or UDF expectation at a call position. |
| Engines and infrastructure | `nervix-vm` | Lowering Models into VM programs, the semantic catalog of every operator, cast, and builtin, type and sensitivity checking, compilation into instructions over typed registers, every kernel, window aggregate lowering and route compilation, and where an execution runs: inline, or behind the node's data-path semaphore, admitted through the bounded executor. |
| Engines and infrastructure | `nervix-roto` | Compiling a typed UDF program behind the node's control semaphore, and the `FunctionInjector` that answers the VM's UDF calls over Arrow arrays under a watchdog. |
| Decisions | Registry validation and resource planning | Compiling every expression it can check with the same compiler the runtime uses when a statement is applied, then selecting scheduled UDF programs and lowering generator and emitter routes, source filters, HTTP fields, ordering groups and emitter mappings against their declared scopes. |
| Data plane | Runtime plan binding and hosts | Binding runtime programs against installed schemas once per typed node revision, projecting carrier batches into VM input, supplying the execution context and injectors, turning row errors into structured message errors, and owning branch-local window accumulators. |
| Control plane | Subscriptions | Compiling a session subscription's `WHERE` into a read-only predicate when the subscription is created. |

The VM compiler, batch constructors, runtime, and `FunctionInjector` return `error-stack`
reports with their semantic `CompileError` or `RuntimeError` context. A compile error retains a
typed code, its existing stable code spelling through `code()`, the operation span, and a safe
message. Registry validation adds the owning model and route while retaining the VM report.
Runtime plan binding likewise adds its operation above the original VM report: a
`RuntimeVmCompileError` names the program and its node, such as a filter, a FILTER-MAP route, a
route parametrization or a generator output, and its caller names the domain above that. A
lowering, `LOOKUP_HASH_MAP` or materialized-state binding failure stays beneath the same program
context instead of being rendered into its text. Roto UDF setup
returns `UdfError` reports; its injected calls return VM runtime reports, retaining an underlying
Arrow failure when one caused the call to fail. Jaq compilation, evaluation, and format conversion
return their own typed reports to the codec or signaling caller. These reports are batch or setup
failures; selected-row execution and `SideError` values remain the row-failure channel.

The compiler failure-contract gate reads source-owned outcome classifications on
`SideErrorReason`, CIDR `NetworkDefect` and JSON `JsonTargetDefect`. These are row or pure type
conversion outcomes; their callers establish the operation report when a whole batch or setup
fails. [Errors And Diagnostics](errors-and-diagnostics.md) owns those compiler contracts.

For ordinary expression completion, the session resolver asks `FunctionName` for the VM's sorted
builtin spellings, including the list families, datetime names and accepted aliases. That list
excludes injected calls and `write_header`. VM lowering and registry validation
still decide whether a call is valid for its arguments. The parser carries the ingestor or emitter kind
with header-function expectations. The resolver adds `read_header` and `read_headers` only for a
ingestor that can read headers, and `write_header` only for an emitter that can write them. UDF candidates
come from the selected domain's Models after the session's queued transaction changes. In a window
route's `SET` value, the parser carries the window's `WIDTH` and `MAX STATE SIZE` and the builtin
calls the position is written inside. The resolver adds each collection aggregate whose
`WindowCollectionBound` the window declares, spelled as the `WindowAggregateFunction` declaration
spells it, unless one of those calls is itself a window aggregate, whose argument admits none.
Registry validation refuses an undeclared bound through the same `WindowCollectionBound`.

Registry planning converts the validated scheduled Models into typed processor specifications.
Before a node revision is installed, runtime plan binding lowers every processor expression against
the installed schemas, parametrizations, lookups and UDF catalog. The complete map of bound
processor plans is published with the domain routing snapshot. Processor supervisors and branch
tasks consume those plans and never read the active graph or a semantic Model.

## The Expression Pipeline

Each representation is produced once, at its boundary, and the next stage consumes it:

```mermaid
flowchart LR
    Text["Plexus text"] -->|parsed once| Model["Expression Models"]
    Model -->|lowered once| Program["VM Program"]
    Program -->|"types, sensitivity, folding, sharing, registers"| Compiled["CompiledProgram"]
    Compiled -->|"executed per batch"| Result["ExecutionResult"]
    Carrier["Carrier Arrow batch"] -->|projected| Input["TypedBatch"]
    Input --> Result
    Result -->|"rows, selection, row errors"| Host["Routes, message errors, ACKs"]
```

Models are persisted; programs are not. A compiled program and everything prepared inside it, such
as a compiled regular expression or an `IN` set, live in memory beside the runtime node that runs
it. Nothing prepared at compile time ever enters a stored Model, and no executable Plexus text is
stored for a runtime to parse again.

### Lowering

`crates/nervix-vm/src/frontend.rs` converts Models once into the VM's program vocabulary in
`program.rs`. The result is a `Program` with an optional `filter`, ordered `set` assignments, and
ordered `invoke` calls, each built from `Expr` trees. Each route kind has one lowering, and each
lowering fixes the scopes a bare field name reads and writes:

| Lowering | Used for | Bare reads and writes |
| --- | --- | --- |
| `lower_transforming_route` | Transforming routes, which begin empty and may `INHERIT` | read and write `output` |
| `lower_set_only_route` | Set-only constructions, such as a set-only processor route or a materialized-state `DEFAULT` | write `output` only |
| `lower_generated_route` | Generator routes | read `generated`, write `output` |
| `lower_parametrization` | `PARAMETRIZED BY ... SET` | read and write `branch` |
| `lower_state_row_update` | The `SET` list of `UPDATE ... STATE` | write the row's `state` columns; reads name `state` or `branch` |
| `lower_finalized_output_filter` | A route `WHERE` over finalized output | read `output` only |
| `lower_route_construction` | A construction under a scope policy its caller chooses, such as a correlator route, an emitter `VALUES` mapping, or an error record | set by the caller |
| `lower_expression` | One standalone expression, such as a subscription `WHERE` | set by the caller |

Window routes have their own lowering in `window.rs`, described under
[Window Aggregates And Sketches](#window-aggregates-and-sketches).

`SemanticScopePolicy` decides what a bare read or write means. A scope the route kind does not
expose is a typed `FrontendError`, never a fabricated name that later fails name resolution.
Lowering settles the result type of every call whose author chooses it, by [one
rule](#where-a-result-type-comes-from) for conversions, JSON reads and totals. It also translates
these surface forms.

| Surface form | Lowered to |
| --- | --- |
| `IF` | `CASE` |
| `NOT IN`, `NOT BETWEEN` | negated membership and range tests |
| `CAST`, `PARSE` and their `TRY_` forms | a typed conversion with the cast or parse operation and its failure policy |
| `SUM`, `AVG`, `sum`, `mean` | `FunctionName::Total`, carrying the result type the call settled on |
| `INHERIT` | plain assignments; a field inherited with `LEAK SENSITIVE` is wrapped in `leak_sensitive` |
| `udf::name(...)` | `FunctionName::Udf` |

Lowering resolves datetime builtins further than other calls, because their literal arguments
choose the kernel. It resolves literal units, time zones, formats, and bin widths once into a
`DatetimeFunction`, and the call keeps only its row-valued arguments. The list statistics resolve
the same way into a `ListStatistic` in `frontend/list_statistics.rs`: `list_quantile` reads its
percentile from its numeric literal and `list_median` names the 50th percentile, so each call keeps
only its list, and a percentile that is no literal or lies outside 0 to 100 is a `FrontendError`.
Every other name is parsed, case-insensitively, into the closed `FunctionName` enum. An alias such
as `ceiling`, `power`, or `substring` maps to the same variant as `ceil`, `pow`, or `substr`, and
messages always use the canonical name. A name that matches nothing becomes
`FunctionName::Unknown`, which the compiler rejects.

A span in the VM is an operation ordinal, not a source offset: the i-th assignment, the route
`WHERE`, or the j-th `INVOKE`. Every node inside one operation shares that operation's span. The
runtime maps a span back to the node, route, operation, operation index, and fields that a
structured message error reports.

The VM never parses Plexus in production code. `nervix-plexus` is a development dependency that only
its tests and benchmarks use to build Models from text.

### The Semantic Catalog

`crates/nervix-vm/src/semantics.rs` owns every operation's meaning; its focused `semantics/catalog.rs`
module registers builtin names, and `semantics/temporal.rs` classifies duration and datetime
arithmetic. Registration
is a set of exhaustive `match` expressions over closed enums, not a runtime table, so a builtin that
misses a decision does not compile. For each builtin the catalog and its neighbours decide:

| Decision | Where | What it records |
| --- | --- | --- |
| Name | `FunctionName::parse` and `as_str` in `program.rs` | The canonical name and its aliases. |
| Lowering | `builtin_descriptor`, producing a `BuiltinLowering` | The operation the runtime executes. Some variants carry values prepared at compile time: a regular-expression call, an `IN` set, an Aho-Corasick matcher, a constant network, or a resolved datetime function. |
| Semantics | `builtin_semantics_for_lowering`, producing `OperationSemantics` | Volatility (`Immutable`, `Stable`, `Volatile`), dependency scope (`Constant`, `ExecutionLocal`, `RowLocal`), side effects, whether it can report a per-row error, and null propagation (`NeverNull`, `Strict`, `Custom`). |
| Signature | `builtin_signature` and `builtin_output_type` | Arity, exact argument types, and the result type. |
| Conditional arms | `builtin_arm_execution`, producing `ArmExecution` | Whether a conditional arm runs the kernel over the whole batch or only over the rows it selects. |
| Folding | `fold_builtin_call` in `compiler.rs` | A folding arm, or an explicit refusal. |
| Execution | `execute_builtin` in `runtime.rs` | The kernel call. It has no wildcard arm. |
| Optional result | `Compiler::expr_may_be_null` | Exceptions to "optional when any argument is". |

`ExpressionSemantics::from_operation` combines an operation with its children bottom-up. It takes
the most volatile child, the widest dependency scope, and any child's side effects or ability to
fail. Some calls have no descriptor: `leak_sensitive`, `LOOKUP_HASH_MAP`, the header functions,
window aggregates, and UDFs. The compiler handles those specially. For a tree that contains one,
`expr_semantics` returns no semantics, so the tree is neither folded nor shared through the builtin
path.

No builtin has side effects. The language's one side effect, `write_header`, is an `INVOKE`
statement rather than an expression. `CompileOptions::header_writes` carries the header values the
emitter's entity declares, and a program compiled without them refuses `INVOKE`. The compiler holds
the name to a `STRING` and the value to one of the declared exact types, `STRING` for text values,
both non-null, and moves each into a register of its own type. The host reads the value back from
that typed register as the record's text or typed header, so an integer or a byte string reaches a
typed transport without passing through text.

A value rule that both folding and execution apply is defined once in the catalog:

- `CaseMapping`: full Unicode, locale-independent `lower` and `upper`
- `FloatClass`: the floating-point classification behind `is_nan`, `is_finite`, and `is_infinite`
- `BitwiseOperation` and `IntegerBits`: integer bit operations
- the IP address and URL text checks

Execution may reach the same value by a faster route. `lower` and `upper` map a column whose
visible bytes are all ASCII in one pass over its buffer, for example, but must produce exactly the
value the contract defines. This is what keeps `upper('grüßen')` and `upper(input.text)` equal.

### Types, Nullability, And Sensitivity

The compiler in `compiler.rs` infers every expression's type from its input bindings and the
catalog. Argument types match by Arrow `DataType` equality. No numeric widening, parsing,
stringification, or datetime–text interchange happens unless a conversion or a declared
JSON extraction requests it. Messages name types by their Arrow names, which the
[reference](./filter-map-functions.md#errors) maps back to Plexus names. A result is optional when
any argument is, unless the catalog or `expr_may_be_null` records an exception. The exceptions are
listed in [Function Properties](./filter-map-functions.md#function-properties).

A program compiles against `CompileBinding`s. Each binding has a namespace, a schema, the sensitive
fields of that schema, and whether it is readable and writable. With more than one binding, input
fields are qualified by namespace, such as `left.id` and `right.id`.

Sensitivity is a compile-time property:

- **Propagation.** `expr_is_sensitive` marks a result sensitive when any operand is sensitive. That
  includes a `CASE` condition, because the arm a sensitive condition selects reveals it.
- **The only exemption.** `leak_sensitive(...)` is the only operation that removes sensitivity. It
  compiles to its argument and costs nothing at run time.
- **Where a leak is rejected.** A `sensitive_leak` error rejects each of these:
  - a sensitive value assigned to a non-sensitive output field
  - an inherited field that would pass sensitive data through
  - a sensitive `write_header` argument
- **The bypass.** `CompileOptions::allow_sensitive_output` turns these checks off where the output
  never leaves Nervix. A predicate always compiles with it off.
- **Unbound sensitivity.** A binding compiled without its sensitive fields enforces nothing. A
  caller whose output can leave Nervix must bind the sensitivity of every input it reads.
- **Conversion errors.** Each compiled conversion records whether its reason may show the value,
  as [What An Error May Show](#what-an-error-may-show) describes.

For direct emitter `VALUES`, the registry lowers each mapping through the same route frontend and
infers its type and sensitivity against the declared input schema. The inference result retains
sensitivity for each assigned field, including a field assigned more than once. The registry
rejects a sensitive mapping before activation unless its expression explicitly calls
`leak_sensitive(...)`; the target column or attribute is identified without including its value.

A `CompileError` carries a stable code, a message, and its operation's span. The codes fall into
these groups:

- binding and namespace errors, such as `unknown_identifier` and `wrong_stream`
- typing errors, such as `type_mismatch` and `unsupported_cast`
- function errors, such as `unknown_function` and `invalid_argument`
- `IN`-set errors
- output-contract errors, such as `missing_set` and `null_for_required_field`
- invocation errors
- `sensitive_leak`

### Folding, Sharing, And Scalar Values

Three mechanisms avoid repeated work. None of them changes a result.

**Constant folding.** `compile_expr` folds an expression only when all of these hold:

- it is not volatile and its dependency scope is `Constant`
- it has no side effects
- the folder produces a non-null value

A folded value becomes one `Literal` instruction. An operation that can fail folds only through
the lane contract its kernel applies, and the folder declines exactly where that contract fails the
lane: the expression then executes, and every row that evaluates it reports the error, as for any
constant that fails. The folder is deliberately small. It folds only:

- among builtins, `lower`, `upper`, `trim`, `length`, `coalesce`, `is_null`, `nullif`,
  `is_nan`, `is_finite`, `is_infinite`, the bitwise functions, `bit_count`, `contains`,
  `starts_with`, `ends_with`, `is_ip_address`, `is_url`, `duration_floor`, `duration_ceil`,
  `duration_round`, and `to_duration`
- among binary operators, comparisons, `AND`, `OR`, and `+` and `-` over two `DURATION` values
- among unary operators, `NOT` and `-` over a `DURATION`

Casts, numeric arithmetic, ranges, JSON, and every other builtin are left to execution. Membership
prepares its constant elements at compilation and can answer a literal null probe from the set's
null membership. Equality folding compares literal and typed nulls by the same rule as execution.
A `DATETIME` value reaches a constant expression through a conversion.

Folding applies the catalog's value contracts rather than calling the runtime kernels, so a folded
call and an executed call agree by construction. The duration operators fold through
`Arithmetic::integer_lane` and `SignedInteger::lane_negation`, the lanes the checked kernels
compute, and the duration conversions through `UnitRounding::whole_units` and
`UnitLength::duration`, the lanes of their kernels. `trim` and `length` are the exception: each has
a separate folding implementation beside its kernel. A new folding arm must reuse a catalog contract
rather than add a second implementation.

Three kinds of constant argument are prepared while the call is lowered: a regular-expression
pattern, a `contains_any` pattern list, and an `ip_in_network` network.

- An invalid constant pattern is kept, and every row that evaluates it reports the error.
- An invalid constant network is a compile error.

**Sharing.** Identical expressions share one register within one generation of the compiler's
expression cache. The generation advances each time an assignment rebinds a writable field, and
each time an uninitialized field is materialized. So an expression is shared within one assignment,
and, after the last assignment, among the route `WHERE` and the invocations. The cache key ignores
spans. An expression is shared only when all of these hold:

- it has no side effects and cannot fail
- it is not volatile
- inside a conditional arm, it contains no injected call, tolerant conversion, or JSON extraction, because
  those answer only the rows the arm selects and leave nulls on the others

A failing expression is compiled at each occurrence, so each occurrence reports its own error. A
UDF call follows its own rule: it is shared unless the UDF, or a UDF among its arguments, is
declared `VOLATILE`. Extractions from one JSON document share one scan for each document register
and selection, as the JSON entry of [Function Families](#function-families) describes.

**Scalar values.** A register holds either a column or a scalar, which is a one-row array standing
for every row:

- **What is scalar.** Literals are scalar. An instruction whose operands are all scalar and that
  is not volatile is computed once, over one row. That covers an all-literal call that was not
  folded, such as `clamp(5, 1, 3)`, and `now()`, which has no operands.
- **Errors.** When a scalar computation fails, as `1 / 0` does, its row error is copied to every
  row that evaluates it.
- **Expansion.** A scalar becomes a column only when a kernel or an output field needs one. It is
  expanded at most once per register and cached.
- **Kernels that read scalars.** `Operand` implements Arrow's `Datum`, so Arrow comparison kernels,
  the checked numeric lanes, and most string and selection kernels take a scalar as it is.

### Compiled Programs And Their Lifetime

`CompiledProgram` in `ir.rs` holds:

- its input and output schemas
- the bindings that load input columns into registers and read outputs from them
- the invocation bindings
- the instruction list
- the register layout of each register space
- the filter register
- an optional injector

Registers are typed. The types are:

- the fourteen scalar types: eight integer widths, two float widths, `Boolean`, `Utf8`, `Binary`,
  and `Duration`, a signed count of nanoseconds
- `Datetime`, a nanosecond UTC timestamp
- `Decimal`, with the precision and scale of its type, held in 128 bits up to 38 digits and in 256
  above
- `Generic`, for lists

The register spaces are `Input`, `Temp`, `Condition`, and `Output`. An `Instruction` carries its
kind, its span, and a selection register. It carries a selection only when its result depends on
which rows it runs for: an operation that can fail, an injected call, a JSON scan, or a cast that
reads or writes text.

Two optimization passes run after compilation:

- **Dead instructions and moves.** Instructions whose results are never read are removed, except
  volatile builtins and injected calls. Redundant moves are removed as well.
- **Temporary registers.** Temporaries are renumbered to reuse slots.

Input registers are never pruned: every readable field is bound, and binding one costs an Arc clone.

There is no separate constant pool. Literals are instructions, and prepared artifacts live inside
their `BuiltinLowering` behind shared pointers. Cloning a program therefore shares its prepared
patterns, sets, matchers, and pattern caches. `CompiledPredicate` wraps a program privately, so a
general construction program cannot be passed where only a read-only filter is allowed.

The VM has no notion of plan activation. The host holds each program as a shared
`Arc<CompiledProgram>`, the primitive boundary's `nervix_primitives::sync::Arc`, inside a published
typed processor plan. A prepared artifact lives exactly as long as that plan. An unchanged scheduled
node reuses the exact plan allocation across a domain revision. A change to its topology, schema
fingerprint, resolved parametrization or processor specification binds a fresh plan before
publication. Existing branches adopt it by its typed revision identity between batches, while a
newly appearing branch starts from the same published allocation.

### Where Programs Are Compiled

Registry validation compiles or type-infers expressions when a statement is applied and discards
the result. The exceptions, which are first checked when their domain's execution is built or a
subscription is created, are listed in
[Where Expressions Run](./filter-map-functions.md#where-expressions-run). The decision layer lowers
the installed revision's expressions into typed plans; node installation binds and compiles those
programs against runtime schemas. [Execution Plans](./execution-plans.md) describes the complete
revision and its publication.

| Program | Compiled for execution |
| --- | --- |
| Routes of junctions, deduplicators, reorderers, inferencers, correlators, window processors and WASM processors, and processor `FROM ... WHERE` and `FILTER WHERE` | Once when the installed typed processor revision is bound, before its domain routing snapshot is published. Every branch shares the plan's programs and prepared artifacts. A valid route that needs no VM program records that prepared absence and uses direct Arrow projection. |
| `DEDUPLICATE ON`, reorderer `BY`, and both sides of `CORRELATE BY` | Once when the installed typed processor revision is bound, then shared by every branch |
| Ingestor `FILTER WHERE`, routes, and `PARAMETRIZED BY ... SET` | Lowered once by the domain's entrypoint plans, then bound when the ingestor starts, before its connector opens. Each ingestor unit binds its programs once; that unit's ingest groups share the bound programs. |
| Reingestor `FROM ... WHERE`, `FILTER WHERE`, routes, and `PARAMETRIZED BY ... SET` | Lowered once by the domain's entrypoint plans, then bound for each input relay before that input's task starts |
| Emitter `FROM ... WHERE`, routes, computed envelope values, SQS `FIFO GROUP`, `VALUES`, and OpenTelemetry mappings | Lowered once into the domain's typed emitter execution plans, then bound against installed schemas and UDFs when the task starts or swaps. Reconnects reuse the bound programs. |
| Window aggregate argument and output programs, inferencer `INPUTS`, and inferencer output routes | Once when the installed typed processor revision is bound, then shared by every branch |
| Generator routes | Lowered into typed ordered route plans from the committed schedule, then compiled once when the domain's execution is built or the generator is swapped; each branch task retains those compiled programs and the exact materialized source branch. |
| Materialized-state `DEFAULT` | Compiled and executed in one step when the default binds |
| The `WHERE` and the `SEND TO ... SET` of an `ON ... ERROR` arm | The registry lowers the condition and the ordered assignments before installation. The domain execution or its replacement binds each lowered program once. It reads the original eligible input, the exact captured state, the optional partial output and structured error fields for each failed record. A change of the arms installs new prepared programs; handling an error never compiles one. |
| Subscription `WHERE` | When the subscription is created |

Emitter `KEY` programs and branch-dependent SQS `FIFO GROUP` programs bind separately for each
input relay against its resolved parametrization. Those source parametrizations belong to the typed
emitter revision, so a source schema or partition-count change binds fresh programs.
`PARTITION FROM BRANCH` alone carries that resolved partition contract and needs no value program.

An HTTP emitter compiles no program for its request: its method, path and headers are literals of
its statement, which the decision layer checks and hands its connector unchanged. With a codec body
its route always compiles, because the route finalizes the record the codec encodes.

### The Runtime Bridge

The host builds a program's input with `project_vm_input_batch` in `src/runtime/vm_input.rs`:

- **Carrier columns.** Each is an Arc clone of the carrier batch's column, checked for its exact
  type. No buffer is copied.
- **Built columns.** Branch key fields, broadcast materialized-state values, lookup results, and
  selected ingest metadata and payload facts are built as new columns. `SharedVmInputColumns` builds each of them
  once per dispatched batch and shares it among every output route that reads it.
- **Missing nullable inputs.** These are typed Arrow null columns with the carrier's row count.
  This includes unread metadata fields such as a Kafka record's binary key. Absence does not pass
  through scalar `RuntimeValue` construction, so an unread `BYTES` declaration needs no scalar
  byte representation and does not visit the message's metadata.
- **Payload inputs.** An ingestor binds only the payload fields its program reads, using the
  entity's required `U64` declaration. A group's projection shares the original byte or batch-row
  count through filtering and every route; an unread required payload field needs no null column.
- **Uninitialized outputs.** These stay `TypedArray::Uninitialized` until finalization
  materializes them.

The host also builds an `ExecutionContext`. It carries the domain execution snapshot's timestamp,
and optionally an injector for this execution alone, such as the header reader or a window's
aggregate results.

`execute_program_with_selection_in_context` returns an `ExecutionResult`. It holds the output
batch, the selection that survived the program's `WHERE`, and any `write_header` invocations. The
VM applies the `WHERE` itself, and always keeps a row that carries an error in the selection, so
the caller sees every failure. A caller must therefore check `batch.errors()` for each selected row
before treating that row as a result.

The kept rows are bitmap operations over the batch: the predicate's values under its validity,
where a null keeps no row, ORed with the bitmap of rows that carry an error when any row does. The
selection is read from the set bits of that bitmap, and the same bitmap filters every output column
and invocation argument.

`src/runtime/filter_map.rs` shows the complete handling:

1. It acknowledges each row the `WHERE` dropped. The kept rows are set in a bitmap directly from
   the selection, and the dropped rows are its clear bits.
2. It turns each row that carries an error into a structured message error. The error holds the
   stable reference, the code, the operation and its index, the fields, and the execution's domain
   time, together with the partial output when the error route reads it.
3. It rejects each row on which a required output field is uninitialized or null. The rows are found
   once per batch, as the OR of the inverted validity bitmaps of the required columns, and a batch
   whose required columns hold no null skips the bitmaps on their null counts. Only a rejected row
   names its fields.
4. It passes every remaining row on as output. The rows it exports are set in a filter bitmap
   directly from their indices.
5. A returned `RuntimeError` fails the whole batch, which no error arm handles. The host keeps its
   report beneath a `PlannedGeneralError` that names the program by its clause and the step that
   failed, and hands back the acknowledgements of every message of the batch with it; the report is
   rendered only when the node reports the failure.

A parametrization program keeps the same split. A row whose key assignment failed keeps its
`SideError` as a typed outcome for its route. A `RuntimeError` fails the whole batch.

## Implementation Map

All paths are relative to the repository root.

| Path | Owns |
| --- | --- |
| `crates/nervix-vm/src/lib.rs` | The public surface and the `with_typed_registers!` expansion over the scalar register types |
| `crates/nervix-vm/src/frontend.rs` | Lowering Models into programs, scope policies, and frontend errors |
| `crates/nervix-vm/src/frontend/conversion.rs` | The one rule that settles the result type of a conversion, a JSON read or a total |
| `crates/nervix-vm/src/program.rs` | `Program`, `Expr`, `FunctionName`, and resolved datetime calls |
| `crates/nervix-vm/src/semantics.rs` | The semantic catalog: lowerings, semantics, signatures, arm execution, and shared value contracts |
| `crates/nervix-vm/src/semantics/catalog.rs` | Exhaustive builtin registration, preserving the root descriptor API |
| `crates/nervix-vm/src/semantics/temporal.rs` | `TemporalArithmetic`, the six binary forms of `DURATION` and `DATETIME` arithmetic that typing and dispatch both classify through |
| `crates/nervix-vm/src/semantics/numeric.rs`, `semantics/decimal.rs` | The argument and result types of the numeric builtins; the operators a `DECIMAL` takes, the type of each result, and why one refuses its operands |
| `crates/nervix-vm/src/compiler.rs` | Type and sensitivity checking, folding, sharing, register allocation, instruction emission, and optimization |
| `crates/nervix-vm/src/ir.rs` | `CompiledProgram`, `CompiledPredicate`, instructions, registers, and bindings |
| `crates/nervix-vm/src/runtime.rs` | Execution, register banks, scalar sharing, conditional arms, the builtin dispatch, and the list and most string kernels |
| `crates/nervix-vm/src/conversion.rs` and `conversion/` | Every `CAST` and `PARSE` rule: the accepted text, the ranges, the kernels for scalars, list elements and constants, and the reasons a value does not convert, with or without its value |
| `crates/nervix-vm/src/cast.rs` | Which pairs of types convert, and the list conversion plan and kernel |
| `crates/nervix-vm/src/batch.rs`, `operand.rs` | Typed batches and arrays; column versus scalar operands and broadcasting |
| `crates/nervix-vm/src/error.rs` | `CompileError`, `RuntimeError`, `SideError`, error codes, and sparse `RowErrors` |
| `crates/nervix-vm/src/numeric.rs` and `numeric/` | Checked numeric lanes, comparisons, math, bit operations, and decimal rounding |
| `crates/simd-kernels/src/flags.rs` | Packing the checked lanes' per-lane failure bytes into bitmap words at the selected SIMD level |
| `crates/simd-kernels/src/checked.rs`, `benches/checked_lanes.rs` | Checked integer addition, subtraction and multiplication in vector registers at the selected SIMD level, returning each lane's value together with the failure words, and their measurement beside the lane loop they replaced |
| `crates/simd-kernels/src/division.rs`, `division/lanes.rs`, `benches/constant_division.rs` | Constant integer divisors prepared once per call, exact reciprocal quotient and remainder kernels, and comparisons with scalar reciprocal and checked division loops |
| `crates/nervix-vm/src/datetime.rs` and `datetime/` | Fixed-unit datetime kernels, calendar arithmetic, time zones, formats, and the `DURATION` operators and conversions in `datetime/duration.rs` |
| `crates/nervix-vm/src/decimal.rs` and `decimal/`, `runtime/decimal_arithmetic.rs`, `runtime/list_decimal.rs`, `runtime/list_arithmetic/decimal.rs` | The kernels over `DECIMAL` operands of any digits and either width: comparison, arithmetic, functions keeping the argument type, exact list `sum`/`mean`/`dot`, closest-`F64` `distance`, and decimal element-wise list arithmetic; the members of an `IN` set moved to the digits of its operand; the dispatch of those kernels and the row error of each failed lane |
| `crates/decimal/src/lib.rs`, `arithmetic.rs`, `rounding.rs`, `total.rs`, `unscaled.rs` | A decimal's digits, its value, canonical text and stored bytes; how two values of any digits compare; the digits and the value of a sum, difference, product, quotient and remainder; exact 256/512-bit window/list totals, truncated decimal averages and exact dot products; rounding, a change of digits, exact or rounded, and the sign; the 128-, 256- and 512-bit integers all of it calculates in |
| `crates/nervix-vm/src/text_column.rs` | The bounded builder for `STRING` and `BYTES` values whose length an argument chooses |
| `crates/nervix-vm/src/text_search.rs`, `regexp.rs` | Splitting, joining, `LIKE`, `contains_any`, NFC normalization, and regular expressions with their caches |
| `crates/nervix-vm/src/membership.rs`, `extremum.rs`, `count.rs` | `IN` sets, `greatest`, `least`, and `clamp`, and integer counts read without narrowing |
| `crates/nervix-vm/src/list_statistics.rs` and its `frontend/`, `semantics/` and `runtime/` children | The list statistics: their names, resolved percentile, semantics and arm execution; the lowering of their literal percentile; their element and result types and the order check `min` and `max` share; their kernels |
| `crates/nervix-vm/src/bytes.rs` | Encodings, hashes, and UTF-8 conversion of `BYTES` |
| `crates/nervix-vm/src/json.rs` | Typed JSON extraction over one parse per document |
| `crates/nervix-vm/src/ip_address.rs`, `url_component.rs` | IP addresses, CIDR networks, and URL components |
| `crates/nervix-vm/src/window.rs`, `window/route.rs` | Lowering window assignments into aggregate demands, and compiling each route's argument and output programs |
| `crates/nervix-vm/benches/` | The Criterion harness, workload shapes, and allocation probe |
| `crates/nervix-roto/src/lib.rs` | The UDF injector and its watchdog |
| `src/registry/validation/` | Apply-time compilation, including `window_route.rs` and the sketch budget in `processor/sketch.rs` |
| `src/registry/entrypoint_plan.rs` | Lowering ingestor and reingestor filters, routes, and parametrizations before a node binds them |
| `src/registry/message_error_plan.rs` | Resolving the scopes error arms read and the schemas, parametrizations and flush policies of what they send, and lowering their conditions and ordered assignments from scheduled Models |
| `src/runtime/entrypoint_routes.rs` | Binding lowered ingestor and reingestor programs to a node's schemas, state, lookups, and UDFs |
| `src/runtime/message_error_plan.rs` | Binding each error-route VM program once to installed relay services and node-local capabilities |
| `src/runtime/vm_compile.rs` | Runtime compilation and message-error sites |
| `src/runtime/vm_input.rs` | Input projection, lookup key execution, and exporting selected output rows |
| `src/runtime/filter_map.rs` | Program execution and result handling for routes and filters |
| `src/runtime/ingest_metadata.rs`, `lookup_hash_map.rs` | The header injector and hash-map lookup calls |
| `src/runtime/message_error.rs` | Structured message errors, the rows whose required outputs are missing, and execution of prepared error-record programs |
| `src/runtime/window_processor.rs`, `window_accumulator/`, `window_state.rs` | Branch-local windows, their aggregate structures, and their snapshots |
| `benches/window_sketches.rs` | The cost of admitting retained rows into pane sketches, from a new pane for every row to a thousand rows per pane |
| `benches/window_collection.rs` | Complete collection-route emission at 64 and 4,096 retained rows, including Arrow gathering and IPC qualification |
| `benches/window_row_admission.rs` | Admitting one batch of 64 or 4,096 rows, each with its own acknowledgement root, into an empty `SUM` window and stepping past them; the window confirms each row as it takes it in |
| `src/runtime/window_archive.rs` | A captured window as bounded archive Arrow groups, and the window snapshot rebuilt from them |
| `src/runtime/subscription_predicate.rs` | Session subscription filters |

Window checkpoints nest two Arrow containers of the shared snapshot codec, the retained input rows
and their argument columns, behind a header that counts the rows and both containers' bytes. A
window whose retained rows fit one 8 MiB snapshot section is encoded in memory under the window's
complete-payload admission; replica synchronization and ownership handoff use that resident
encoding, which checks whether the window fits its Quiesce admission before it encodes a section. A larger window persists through the same container, sealed one group of rows after another
and published as a segmented checkpoint. Its header leads the container but counts the groups, so it
is written into the place kept for it once every group is encoded. The container goes into one
staged file, or straight into the chunks of the state store while the node's [staging
area](backup-and-restore-architecture.md#staging-room) has no room for the file. The chunks are
filed under the container's digest, and nothing can be written behind them, so that way encodes the
window three times: for its header, for the digest and for the chunks. Each bounded typed section of
delayed histogram removals is encoded, written and released before the next, so the removals never
hold more than one section's encoding room. All these encodings are byte-identical for the same
window.
A backup restore seals an archived window the same way, one archived section at a time and a
group's input rows before its argument columns, keeping each archived Arrow section whenever its
rows' identities fit one identity record. A conversion takes room only from what its restore was
promised before it read its archive, so it is never refused for want of room.

Retained input keys may repeat, and argument rows are unparametrized. The relay restore boundary
applies one-record-per-branch validation after this shared decoder; that relay invariant
does not restrict retained window rows. A relay's restored row views stay within its 8 MiB metadata
ceiling, while a branch reopening its window charges the row views of every retained row to the
independent `state_read` memory class, 1/16 of the node's memory by default, so a window retaining
more rows than that ceiling reopens after a restart or a restore. The branch reads in place what the
rows of both sections keep and takes it as one charge before it opens either section, so windows
that reopen beside each other wait for each other's room and never hold it while they wait. A window
the whole class could not hold is refused at once. Relay snapshot transfers use staged files
independently of the window's encoding.

## Worked Example: `clamp`

This example traces one assignment from its declaration to its execution:

```plexus,ignore
SET bounded = clamp(input.latency_ms, 0, input.budget_ms)
```

Here `input.latency_ms` and `input.budget_ms` are `I64` fields and `bounded` is an `I64` output
field.

1. **Parse.** The parser produces `Expression::Call` with the name `clamp` and three argument
   Models. It knows nothing about `clamp`.
2. **Lower.** `clamp` is not a datetime name, so `FunctionName::parse` yields `FunctionName::Clamp`.
   The assignment is the route's first operation, and every node in it carries that operation's
   span.
3. **Catalog.** `builtin_descriptor` maps it to `BuiltinLowering::Clamp`. Its semantics:
   - immutable, with a constant dependency scope
   - strict nulls
   - it can fail, because a row's low bound can exceed its high bound or be NaN

   Its arm execution is `WholeBatch`, because two comparison bitmaps and two selections cost less
   than narrowing a batch to the selected rows.
4. **Type check.** `builtin_output_type` requires three arguments of one identical, ordered type
   (numeric, `STRING`, `DATETIME`, or `DURATION`) and returns that type:
   - an `I32` bound beside an `I64` value is a `type_mismatch`
   - a `BOOL` value is `unsupported_function`

   The result is optional when any argument is, and sensitive when any argument is.
5. **Compile.** Because `clamp` can fail, it is neither folded nor shared. The compiler emits
   `InstructionKind::Builtin { lowering: Clamp, inputs }`. It writes the assignment with a fallback,
   so a row that fails leaves `bounded` null. Inside a `CASE` arm, the instruction also carries the
   arm's selection register. The literal `0` stays a scalar register.
6. **Execute.** `execute_builtin` calls `extremum::clamp`:
   - **Comparisons.** For integers and floats it compares the value with each bound in one pass
     over the value buffers, with IEEE 754 rules, so a NaN value is neither below nor above
     anything. For `STRING`, `DATETIME`, and `DURATION` it calls Arrow's `lt` and `gt`.
   - **Selection.** Two `zip` selections pick the bound or the value for each row. `nullif` then
     nulls every row that has a null argument or invalid bounds.
   - **Errors.** It returns bitmaps of the rows whose bounds are invalid. The runtime builds a
     `SideError` with `InvalidClampBounds` only for the set bits of those bitmaps, so a clean batch
     allocates no error at all.
7. **Report.** A failed row is offered to the route's error arms. Its error has the code
   `evaluation`, the kind `invalid_argument`, the operation `set`, and the operation index `0`. The
   runtime built its field set when it compiled the route: the assigned field and every field the
   expression reads, sorted as `input.budget_ms`, `input.latency_ms`, and `output.bounded`.

The public contract is in [Extrema](./filter-map-functions.md#extrema). Unit tests are in
`extremum_tests.rs`, and the public qualification is the `Greatest, least and clamp` outline in
`tests/features/runtime/membership_ranges_extrema.feature`.

## Batch Execution

Batch input conversion keeps the VM's report beneath the runtime-schema context. Arrow decoding
and batch-container encoding likewise keep informative causes until the codec's reporting
boundary. Calendar checks that return a bounded datetime row refusal keep their semantic outcome
instead of allocating an infrastructure report. A missing register encountered by a shape probe
is reported before the probe takes its nonscalar fallback.

### Typed Batches And Registers

`TypedBatch` carries:

- its schema, held rather than rebuilt for each batch
- one `TypedArray` per field
- its row count
- the row errors it arrived with

A `TypedArray` has one variant per scalar register type, plus these:

- `Datetime`, a nanosecond UTC timestamp array
- `Decimal128` and `Decimal256`, the two widths a decimal is stored in, each array carrying its
  precision and scale
- `Generic`, for lists
- `Uninitialized`, for an output no assignment has written yet

Each Plexus type has one Arrow representation, and the VM executes over all of them:

| Plexus type | Arrow type |
| --- | --- |
| `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64` | The matching unsigned or signed integer type |
| `F32`, `F64` | `Float32`, `Float64` |
| `BOOL` | `Boolean` |
| `STRING` | `Utf8` |
| `BYTES` | `Binary`. Its values may be empty or hold any octets, and are never read as UTF-8 without an explicit conversion. |
| `DATETIME` | `Timestamp(Nanosecond, "+00:00")`. RFC 3339 is only a wire representation of it. |
| `DURATION` | `Duration(Nanosecond)`: signed nanoseconds. The literal form `1h 30m` is only how text shows it. |
| `DECIMAL<p, s>` | `Decimal128(p, s)` up to 38 digits and `Decimal256(p, s)` above: the unscaled integer. Two pairs of digits are two types. |
| `ARRAY<T, n>`, `VEC<T>` | `FixedSizeList` and `List` of the element type |

Execution checks the schema once and then works through these steps:

1. It allocates one register bank for the batch.
2. It loads each input register with an Arc clone of its column. A sliced array keeps its offset,
   and kernels read only its visible span of values.
3. It carries the batch's incoming row errors forward.
4. It runs the instructions in order.
5. It reads each output register, expanding a scalar into a column at this point.
6. For a program with a `WHERE`, it filters the output columns, the invocation arguments, and the
   row errors together.

Route construction is one ordered program, and it executes as follows:

1. **Inherited fields.** An inherited field that no assignment changes is bound straight to its
   input register, so the output column is the input column itself.
2. **Assignments.** Assignments run in written order. A repeated target rebinds the field to the
   later value's register, so it replaces the current output column. A later assignment that reads
   the field reads the value it holds at that point.
3. **Finalization.** Each field is then finalized:
   - Uninitialized optional outputs materialize as typed nulls.
   - A required output that is still uninitialized, or holds a null, fails. The compiler rejects
     both cases statically wherever it can prove them.
4. **Route `WHERE`.** The route's `WHERE` then reads the finalized `output`.

This is the implementation of [The Working Message](./working-message.md), which owns the scopes
and their edge cases.

### Conditional Arms And Selected Rows

The compiler compiles each `CASE` arm under a selection:

- An arm's condition is compiled as `coalesce(condition, false)`, over the rows that no earlier arm
  answered.
- Its result is compiled over the rows its condition selected.
- A nested arm narrows its parent's selection with `AND`.

An instruction observes its arm's selection only when its result on a selected row depends on
which rows it runs for:

- an operation that can report a per-row error
- an injected call
- a JSON scan
- a cast that reads or writes text

Every other instruction runs over the whole batch, even inside an arm. Its value on an unselected
row is discarded, and nothing else it does is observable. This covers every function that cannot
fail, such as `lower`, `replace`, `date_part`, or `format_datetime`.

For an instruction that does observe the selection, an `ArmSelection` reads the selection mask
once. It classifies the mask as all rows, no rows, or some rows, and every instruction under the
same mask reuses that classification. The runtime then chooses how to execute each instruction:

| Case | Plan |
| --- | --- |
| The arm selects no row | Write a typed null without running the kernel. |
| Every operand is scalar and the instruction is not volatile | Compute one row, and copy its errors to the selected rows. |
| `WholeBatch` | Run the kernel over the whole batch, then discard the errors it reported for unselected rows by truncating each row's error list back to its earlier length. |
| `SelectedRows` | Narrow each column operand to the selected rows with one Arrow `filter`, run the kernel over those rows only, and scatter the result back with `take`. Unselected rows get nulls, and errors are re-indexed onto the batch rows. |

`execute_select` then merges the arms from last to first with Arrow `zip`. It skips an arm that
selected no row and takes an arm that selected every row as it is.

The catalog's `ArmExecution` makes the cost decision for each fallible builtin. Narrowing costs a
few nanoseconds for each row of the batch, so it pays only for kernels that cost more per row:

- **`SelectedRows`:**
  - regular expressions, `LIKE`, `contains_any`, `split`, `join`, and `concat_ws`
  - NFC normalization
  - the encodings and decodings, `sha256`, and UTF-8 conversion
  - the transcendental functions
  - `uuid_v7`
  - reading and writing IP address text, and URL parsing
  - `date_trunc`, `date_add`, `date_diff`, and `parse_datetime`
  - casts that read or write text

  `repeat`, `lpad`, and `rpad` must use `SelectedRows`, and not only for cost. Every row's text
  shares one column's size limit, so text built for an unselected row could exhaust that limit and
  fail a selected row.
- **`WholeBatch`:** checked arithmetic, `clamp`, bit shifts, `date_bin`, `from_unix`, and non-text
  casts, which are vectorized kernels.

An injected call, whether a header read, a window aggregate, or a UDF, receives only the narrowed
arguments, the batch indices of the selected rows, and the errors those rows already carry. It is
not called at all when its arm selects no row. A JSON scan parses only the selected documents.

`AND`, `OR`, and `coalesce` compile every operand under the same selection. They run Arrow's
Kleene boolean and `zip` kernels over whole columns. Only conditional arms narrow evaluation.

### Row Errors And Batch Errors

A per-row failure is a `SideError`: a typed `SideErrorReason` and the operation's span. Each reason
maps to one stable `ErrorCode`:

- `division_by_zero`
- `overflow`
- `cast_failed`
- `invalid_argument`

The reason stays typed until the host reports it, so its text is formatted only for a row that
actually failed. `RowErrors` is sparse. A batch without failures allocates nothing, and
`push_failures` builds reasons only for the set bits of a kernel's failure bitmap. Reasons name the
operation, the target type, or a position or length, never the value.

There are three exceptions:

- A `CAST` or `PARSE` reason shows the value that did not convert when its operand [discloses
  it](#what-an-error-may-show).
- A regular-expression syntax error carries the regex crate's message, which quotes the pattern.
  A pattern read from a field can therefore appear in `error.message`, as
  [Regular Expressions](./filter-map-functions.md#regular-expressions) states.
- An injected call's error text is chosen by the injector.

A failure that belongs to the batch is a `RuntimeError`, returned as `Err`:

- a schema that does not match the program
- an Arrow kernel error
- a collection larger than Arrow can address
- an execution the bounded executor did not admit, or that panicked on its worker
- a formatted datetime column larger than its offsets allow
- an invalid injected result, such as the wrong type or row count

Not every caller of the VM has an error route. The [Errors](./filter-map-functions.md#errors)
section of the reference says what each context does with a row error.

### Prepared Patterns, Sets, And Matchers

| Artifact | Prepared | Held | Bound |
| --- | --- | --- | --- |
| Constant regular expression | Once, when the call is lowered (`ConstantPattern`) | Inside the program; one search cache is borrowed from the regex's pool for each batch, so no row takes a lock | 10 MiB fixed compiled size; lazy-DFA search cache from `vm-regex-search-cache-bytes` (2 MiB by default) |
| Pattern read from a field | On a miss, on the executing thread | `DynamicPatterns`, one cache per call site per program, shared by clones and across batches. Each batch loads one `ArcSwap` snapshot and publishes a miss copy-on-write. | `vm-dynamic-pattern-cache-capacity` patterns (64 by default), oldest compiled evicted first; rows that repeat the previous row's pattern skip the lookup |
| Constant `contains_any` list | Once, as an Aho-Corasick matcher | Inside the program | 128 patterns and 64 KiB; over that, each non-null row fails |
| Per-row `contains_any` set | On a miss, for each batch | A per-call cache for one batch; a hit borrows the Arrow strings without allocating | `vm-pattern-sets-per-batch` sets (64 by default) |
| `IN` set | Once, from evaluated constant elements | `MembershipSet` | Up to 8 fixed-width values compared in turn; larger fixed-width sets and every `STRING` set hashed |
| Constant CIDR network | Once, when the call is lowered | Inside the program | A per-row network is reparsed only when its text differs from the previous row's |
| Datetime zone and format | Once, when the call is lowered | Inside the resolved call | A 256-byte longest formatted value, checked at compile time |

`LOOKUP_HASH_MAP` is not a VM function at run time. The runtime rewrites each lookup into an
internal input field, and runs the key expression as its own program before the route's program.
Identical lookups of one program are answered once, and the answer enters the program as an input
column. A key expression that fails fails the batch. The map itself is the resource version the
graph pins; see [Lookups](./lookups.md) and [Resource Versions And
Bindings](./resource-versions.md).

### Allocation And Result Bounds

Registers are allocated for each execution and are not reused across batches. Kernels reserve
their output from the input where the size is known:

- string builders sized from the input's offsets and values
- 32 bytes per row for `md5`
- numeric lanes sized up front
- one scratch string reused across the rows of a batch

The per-row allocations that remain belong to functions whose output is irregular:

- the Unicode path of `lower` and `upper`
- `repeat`
- `uuid_v4`'s text
- list `contains` and `overlap`, which slice each row
- the error copied to each row of a failed shared value

The limits users see are enforced in these places:

- **Argument-sized text.** A value whose length an argument chooses is built through
  `ByteColumnBuilder` in `text_column.rs`. It sizes each value before allocating it and refuses one
  that would take the column past 2,147,483,647 bytes. A shared value is charged once for each row
  it stands for. A refused value fails its row with `overflow`.
- **Text built without that check.** `concat`, `replace`, `regexp_replace`, `translate`, `lower`,
  `upper`, and `initcap` use Arrow's ordinary builders, so no row reports `overflow` for them.
  Arrow's builder does not return an error when its 32-bit offsets overflow: it panics. The
  reference's [Result Size](./filter-map-functions.md#result-size) asks users to keep these results
  within the column limit for that reason.
- **Other bounds.** `split` stops at 65,536 parts, `LIKE` patterns at 4 KiB, JSON documents at
  16 MiB and 128 levels, and `format_datetime` at its preallocated column. Lists that Arrow cannot
  address fail the batch with `CollectionTooLarge`.

### Scheduling And Execution Bounds

The VM's entry point alone decides where a program runs:

| Condition | Where it runs |
| --- | --- |
| At most `vm-inline-row-limit` rows (1,024 by default), and no injected function whose `FunctionExecutionPolicy` is `Unbounded` | Inline, on the caller's task |
| More than the configured inline row limit, and no such function | Behind the node's data-path semaphore, on a blocking thread, admitted through the bounded executor |
| Any `Inject` instruction whose injector's `FunctionExecutionPolicy` is `Unbounded` | Behind the node's data-path semaphore, on a blocking thread, admitted through the bounded executor, whatever the batch size. Every UDF call does this. |

The node resolves its semaphore permits and memory capacities once at startup;
[Execution Capabilities](node-settings.md#execution-capabilities) defines the local bounds.
A caller binds the operation to request work or to `AcceptedWork` and awaits the result; it chooses
neither the semaphore nor the charge. An admitted execution reserves in Data, as accepted work, for
the bytes the batch's columns hold, the usual order of what the program builds from them, and never more
than one relay batch may decode into. A batch Arrow cannot measure is charged that bound. A UDF
runs operator-supplied native code the node cannot bound, so its executions run behind the
data-path semaphore whatever the batch size: one that never returns holds only its own data-path
permit, and every other permit stays free for the rest of the node's data-path work.

Programs for accepted data that run behind the semaphore wait when every data-path permit is held. This includes processor
keys, filters, routes and window programs; ingestor, emitter, reingestor and generator programs;
inference inputs; WASM output routes; and error-record assignments. Held permits produce no
runtime error, error-policy outcome or retry. The branch keeps its input and state, takes no more
input while waiting, and passes backpressure towards its source. The owner ends the wait on
teardown under its existing lifecycle deadline. Logical timers due meanwhile are applied in order
afterwards.

Request programs, including statement constants and session subscription predicates, wait for a
permit the same way, within their own limit (a statement's deadline, a request's
lifetime); `RuntimeError::ExecutionNotAdmitted` answers one only when the executor admits no more
work or its charge is larger than its whole memory class. Permits go to the jobs that asked first,
so a waiting accepted job takes a freed permit ahead of a later request. An admitted job's
panic ends the process; actual cancellation and evaluation failures keep the planned step's existing
handling.

The compiling node resolves these admission and cache capabilities once and carries them in the
compiled program. Set `--vm-inline-row-limit 0` to run every nonempty batch behind the data-path
semaphore; programs that call a UDF run behind it at every limit. Cache capacities affect reuse and admission affects
where work runs; neither changes row errors or expression results. See
[Engine And Connector Host Capabilities](node-settings.md#engine-and-connector-host-capabilities).

An inline execution never yields and has no cancellation point: it runs every instruction over
its batch to completion, and the batch's size and the limits above bound that work. An admitted
execution checks between its instructions whether its caller stopped waiting, and returns
`RuntimeError::ExecutionCancelled` at the next instruction if it did, so it costs at most the
instruction already running. It keeps its completion charge until it actually exits. Stopping a node
or a processor otherwise takes effect between batches. Host loops call `consume_budget` once per
batch iteration, not the VM. A UDF adds its own watchdog, described
[below](#extension-boundaries).

## Kernels

[SIMD Kernels](./simd-kernels.md) owns the primitives boundary, dispatch and build targets,
caller catalog, exact buffer results, scalar/level qualification, and measured evidence. This
chapter owns how the VM selects those operations, masks nulls and failures, and reports errors.

### Kernel Classes

Every kernel falls into one of five classes. The class decides how its cost scales and which claim
about vector instructions it supports.

| Class | Examples | Claim |
| --- | --- | --- |
| Arrow compute kernel | Boolean logic, `STRING`/`BYTES`/`DATETIME`/`DURATION` comparisons, `LIKE`/`ILIKE`, `contains`/`starts_with`/`ends_with`, `CASE`/`coalesce`/`nullif` selection, filter/take/zip/interleave, UTC `date_part`, `bitwise_and`/`or`/`xor`, list `sum` of floats in their own type per row | Whatever Arrow 58.4's kernels do; Nervix adds none of its own |
| Explicit SIMD lanes | Checked `+` and `-` over `I8`, `U8`, `I16`, `U16`, `I32`, `U32`, `I64`, and `U64`, and through the `I64` lanes over `DURATION` and `DATETIME`, checked `*` below 64 bits, integer column-by-scalar `/` and `%` below 64 bits, and `I64` column-by-scalar `/` | `nervix-simd-kernels` selects the vector instructions once per process, with a scalar fallback, and every level computes the same lanes; the [SIMD kernels 07 report](https://app.clickup.com/t/86bc85vc3) and [08 report](https://app.clickup.com/t/86bc85vcf) inspect the generated code |
| One pass over value buffers | Conversions between numbers, `BOOL` and `DATETIME`, integer division by a column, `U64` column-by-scalar `/` and `%` and `I64` column-by-scalar `%` with a prepared reciprocal, checked `*` over `I64` and `U64`, checked float arithmetic, numeric comparisons, fixed-width `IN`, `DECIMAL` comparisons, arithmetic, and rounding, `abs`/`sign`/negation, `ceil`/`floor`/`round`/`round_half_even`/`trunc`, `sqrt`, shifts, classification, fixed-unit `date_trunc`/`date_bin`/`date_add`/`date_diff`, `to_unix`/`from_unix`, `DURATION` negation, `duration_floor`/`duration_ceil`/`duration_round`/`to_duration`, `length`/`octet_length`/`bit_length`, ASCII `lower`/`upper`, list `count` | Written so LLVM may auto-vectorize the loop for the target CPU; no claim that it does |
| Library with runtime SIMD dispatch | JSON structure (simd-json), base64 (base64-simd), hexadecimal (faster-hex), `sha256` (AWS-LC through the [cryptography boundary](cryptography.md#digests-and-randomness), with CPU instruction detection) | The library selects instructions at run time; `xxh3_64` selects them when the binary is built |
| Irregular, per row | Transcendental math, `round(value, digits)` and `round_half_even(value, digits)` over floats and integers, zoned and calendar datetimes, datetime formatting and parsing, conversions that read or write text, Unicode case mapping and NFC, regular expressions, Aho-Corasick, substring and padding functions, `md5`, IP and URL parsing, JSON path walk and conversion, most list functions, UUIDs | Batch API with optimized substeps; scalar work per row |

### Arrow Kernel Reuse

The VM reuses Arrow kernels from `arrow-arith`, `arrow-ord`, `arrow-select`, and `arrow-string`
wherever their semantics are exactly Plexus's. It deliberately avoids them in these
cases:

- **Numeric comparisons.** Arrow's comparison kernels order floats by the IEEE 754 total order.
  Plexus comparison is IEEE 754 equality and ordering, in which NaN equals nothing and the two zeros
  are equal. `numeric::Comparison` evaluates every numeric comparison, integers included, over the
  value buffers. All four equality spellings share the numeric equality result. Simple `CASE`,
  `nullif`, and membership use the same equality rule. List `contains` uses IEEE equality for
  present values. `greatest`, `least`, and `clamp` follow the ordering contracts in the
  [expression reference](filter-map-functions.md#extrema).
- **Arithmetic.** Arrow's wrapping or erroring arithmetic cannot report which rows failed. The
  checked lanes described below compute arithmetic instead.
- **List `sum` and fixed-width float `dot`.** These keep ordered accumulation, checked integer
  overflow, and a finiteness check, rather than Arrow's wrapping sum. An integer `sum` adds each
  row's elements exactly in 128 bits and checks the total against the type its call chose; a float
  `sum` across `F32` and `F64` adds in `F64` and rounds once.
- **Conversions.** No conversion calls Arrow's cast. [One module](#one-owner-for-every-rule) owns
  the rules and the kernels. Its numeric kernels reuse the checked lanes, and it writes text
  through the bounded column builder.
- **UTC `date_part`.** It reads the column as a zoneless timestamp, so Arrow does not convert every
  lane through an offset.

List `min` and `max` are the one place that intentionally keeps Arrow's total order. The reference
[documents](./filter-map-functions.md#array-and-vector-functions) how that differs from `greatest`,
`least`, and the window aggregates.

### Checked Buffer Kernels

`numeric.rs` computes every lane of a checked operation in one branch-free loop:

- **Failure bitmap.** Each lane returns its value and whether it failed. A block of up to 1,024
  lanes runs in one loop that stores each lane's failure as one byte, and one call to
  `nervix-simd-kernels` packs the block's bytes into its failure words with vector compares and
  bitmask extraction at the SIMD level the process selected. No lane shifts its failure into a
  word, so packing does not decide whether the lane loop vectorizes.
- **Explicit integer lanes.** Integer `+` and `-`, and `*` below 64 bits, run no lane loop of
  their own. `CheckedInteger` hands the operands' value buffers, and a scalar operand as the value
  every lane shares, to `CheckedArithmetic` in `nervix-simd-kernels`, which computes a register of
  lanes at a time and returns each lane's value together with the failure words, so no failure
  byte is stored or packed. A sum or a difference wraps in its operands' own lanes, and the signs
  of its operands and result, or the carry out of unsigned lanes, give its failure bit at every
  width. An 8-, 16-, or 32-bit product widens into two registers of lanes twice as wide, where
  every product is exact: comparing it against the narrow type's bounds gives the failure bit, and
  narrowing it back by truncation gives the lane's value. Every lane holds the wrapped value that
  `overflowing_add`, `overflowing_sub`, or `overflowing_mul` returns. A 64-bit product has no wider
  lane to be exact in, so it stays on the lane loop.
- **Failed lanes.** A failed lane becomes null and its value is zeroed, so a wrapped result never
  escapes.
- **Validity.** A result lane is null wherever any operand lane is null.
- **No rerun.** The kernel never reruns a batch. The failure bitmap, restricted to lanes whose
  operands are valid, is the only record of a failure.
- **Scalar operands.** A scalar operand is folded into the lane function, or handed to an explicit
  kernel as the value every lane shares.
- **Inlining.** Each operator passes its own lane function or kernel operation, so the call
  inlines.

The datetime kernels share these lanes. Fixed-unit truncation and binning and `to_unix` prepare
one reciprocal divisor at entry. For a non-power-of-two divisor `d`, the prepared unsigned reciprocal is
`floor(2^64 / d)`. Discarding its lower `64-w` bits gives `floor(2^w / d)` at a narrower
operand width `w`; the high half of its product with a dividend gives a
quotient at most one below the exact quotient. One remainder comparison corrects it. Powers of
two use a shift and mask. Signs are restored after division of unsigned magnitudes, which keeps
`MIN` representable and distinguishes truncation toward zero from Euclidean rounding. Binning
normalizes both its value and origin, then corrects their phase difference by at most one stride.
It fails a lane if subtracting the distance to the bin start overflows.

Fixed-unit `date_diff` subtracts in `i64` and uses its prepared truncating divisor when the
difference fits. Otherwise it computes the difference and division in `i128`, then checks the
result against `i64`. Calendar differences retain their calendar rules. `date_add` and
`from_unix` use checked `i128` multiplication and addition; `from_unix` performs no division.

Integer column-by-scalar `/` and `%` use the same reciprocal primitive. Division by a column
retains the checked scalar lane loop. A quotient by zero or `MIN / -1` fails; a remainder fails
only for zero, so `MIN % -1` remains zero. Operand validity still masks failures, and a null
scalar produces an all-null column without running division. The constant-lane benchmark
compares each width's selected kernel, scalar reciprocal and checked lane loop on identical runs;
`U64` and `I64` remainder retain scalar reciprocal loops because their vector forms measured slower
on `x86-64-v3`. The
retained paths and generated instructions are recorded in the
[SIMD kernels 08 report](https://app.clickup.com/t/86bc85vcf).

Floating-point operations fail a lane that produces NaN or infinity. The transcendental functions
come from the platform math library as opaque calls per lane that no loop vectorizes, so those
kernels compute valid lanes only, as the decimal rounding and calendar kernels do. They read
validity one 64-lane word at a time: a word without a valid lane computes nothing and fails no
lane, a fully valid word runs the ordinary lane loop over its 64 lanes, and any other word computes
its valid lanes alone with the failure bytes of its null lanes cleared. The words' failure bytes
fill the same blocks the other kernels pack, so a null lane never fails, no lane writes a failure
word, and a word with few valid lanes pays for no packing call of its own. `round(value, digits)` and
`round_half_even(value, digits)` round exactly in integer arithmetic on the value's significand, and a
digit count beyond ±400 rounds as ±400 does. A shift reads its
count from any integer type and fails a negative one. A count at or beyond the value's width moves
every bit out, and the lanes stay branch-free.

### Batch Execution, Compiler Vectorization, And Explicit SIMD

These are three different claims, and the implementation makes them separately:

- **Batch execution.** Every function computes a whole column in one call, and the cost of
  dispatch, type checks, and registers is paid once per batch. Every function in the catalog
  executes this way, including the irregular ones.
- **Compiler vectorization.** A buffer loop is written so that LLVM *can* widen it to the vector
  instructions of the CPU the binary targets, and its result is the same whether or not it does.
  The effective compiler flags determine the baseline: local `target-cpu=native` builds use the
  compiling host's features, while untuned builds use the compiler target's baseline. The Amazon
  Linux 2023 image builds its x86-64 payloads for `x86-64-v3` through cargo-sonic. A
  compiler-vectorized loop needs inspection of the generated instructions for the particular build
  before claiming a specific instruction set.
- **Explicit SIMD.** The VM hands typed buffers to `nervix-simd-kernels` for failure packing and
  [checked integer operations](#checked-buffer-kernels). The
  [caller catalog](./simd-kernels.md#kernel-and-caller-catalog) also covers JSON, delivery latency,
  domain/window admission, selections, and text codecs. Library-dispatched functions retain the
  library's selection; xxhash chooses when the binary is built.
- **Dispatch.** The kernel crate caches one `fearless_simd` level per process and enters it once
  per buffer operation. The [build-target matrix](./simd-kernels.md#dispatch-and-build-targets)
  defines SSE2, SSE4.2, AVX2, Ice Lake class AVX-512, NEON, WASM SIMD, and forced fallback, including
  the ambient baseline that can coalesce lower test tokens into a higher backend. Every integer
  lane and failure bit is exact. The VM names no instruction set and uses no `std::arch` or
  `target_feature` of its own.

The [VM functions measurement report](https://app.clickup.com/t/86bc202hj)
records what the measurements establish, and
[Measured Performance](./filter-map-functions.md#measured-performance) turns them into user
guidance:

- **Fixed-width work.** Checked arithmetic ran at about 127 million rows per second on a clean
  1,024-row batch.
- **Variable-length work.** Ragged lists, text search, and JSON ran at single-digit millions.
- **Failures.** Dense failures made checked arithmetic about six times slower, because each failed
  row builds an error.
- **The executor hop.** Crossing the configured inline threshold (1,024 rows in these measurements)
  admits the execution behind the data-path semaphore onto a blocking thread, which costs more than
  executing a small batch.
- **Conditional arms.** A regular expression in an arm that selects half the batch costs about
  twelve times one that selects none.
- **JSON sharing.** Four extractions from one document cost less than a third of four extractions
  from four documents.

The timings were taken on one development machine with other builds running, so they are
diagnostic. Without hardware counters or generated-instruction inspection, they do not establish a
SIMD speedup. The [SIMD kernels 07 report](https://app.clickup.com/t/86bc85vc3)
records the generated instructions and interleaved Criterion rounds of the explicit integer lanes.

### Nulls, NaN, Overflow, And Unicode

- **Nulls.** A strict kernel's result is null wherever any operand is null. Length reuses the
  input's validity. Equality uses the operands' validity and the comparison of present values to
  produce a required Boolean for each lane. A prepared membership set records whether it includes
  null. The kernel selects the lookup strategy once per batch and adjusts the result bitmap in
  place for missing values.
- **Conversion failures.** A row whose value does not convert is null, as [How A Failed Row Is
  Held](#how-a-failed-row-is-held) describes.
- **NaN.** Comparisons are IEEE 754 everywhere except list `min` and `max`. An `IN` set stores
  floats by bit pattern after canonicalizing `-0.0`, and never matches NaN.
- **Overflow.** Integer overflow, division by zero, and `MIN / -1` fail their lane. Datetime results
  outside the nanosecond range fail their lane. A window's integer `SUM` accumulates in i128 and is
  checked against its chosen type only when the window emits, and a list's integer `sum` is checked
  against its chosen type once per row.
- **Unicode.** `STRING` values are valid UTF-8 by Arrow's contract. Case mapping is full Unicode
  without a locale. `length` counts code points by skipping continuation bytes. `STRING` ordering
  is bytewise, which for UTF-8 equals code-point order. Nervix has no collation.

## Operations That Do Not Reduce To SIMD

Several widely used operations cannot be expressed as a fixed-width loop over value buffers. For
the functions this catalog delivers, the implementation optimizes the substeps that can be batched
and leaves the irregular remainder per row, still inside one batch call:

| Operation | Optimized substeps | Remaining scalar or irregular work |
| --- | --- | --- |
| Unicode case mapping and NFC normalization | A column whose visible text is all ASCII is case-mapped in one pass over its value buffer, reusing its offsets and nulls. NFC writes into one bounded builder. | A column with any non-ASCII byte is mapped row by row with allocation. Normalization composes each row. Nervix has no collation to optimize: strings compare bytewise. |
| Regular expressions and captures | Constant patterns compile once. A batch borrows one search cache per pattern. Field-supplied patterns are cached across batches and deduplicated within one. The regex engine runs its own vectorized literal prefilters. Inside a conditional arm, only selected rows are searched. | Each row runs its own search. Captures allocate their slots once per pattern per batch, then each match is extracted and interpolated per row. |
| JSON extraction | simd-json finds a document's structure with instructions chosen at run time. Every extraction from one document column shares one parse. A literal document is parsed once per batch. | The path walk over each tape, conversion to the declared type, and the depth check are per row. |
| Formatted datetimes | A format compiles once. Writing lays the format out into fixed-width templates and fills one preallocated buffer. | Parsing is a strict per-row reader. |
| Calendar and time-zone logic | Fixed-length units in UTC or at a fixed offset use the vectorizable fixed-unit lanes. A time zone resolves once from the bundled database. Consecutive lanes inside one offset span reuse one zone lookup. | Months, quarters, years, and local days or weeks under an IANA zone compute per row through Jiff's civil calendar, including disambiguation and month-end clamping. |
| `contains_any` and `IN` | Constant pattern lists build one Aho-Corasick matcher. Small fixed-width sets compare in turn and larger ones hash, with the threshold chosen by benchmark. | Each row is scanned or hashed individually. Per-row pattern sets build a matcher per distinct set per batch. |
| Lists | Counts read offsets. First, last, and nth are index arithmetic plus one `take`. `min` and `max` over fixed-width lists without null elements compare whole columns one element position at a time. | Ragged-list extrema, `mean`, `distance`, `dot`, `contains`, and `overlap` loop over each row's elements. |
| Sketches and window structures | Aggregate arguments are evaluated once per batch as Arrow columns. Typed runs fold validity by popcount, exact integer sums by split SIMD lanes, floating sums and centered moments by per-lane folds, and histogram indexes before scattering. Non-finite arguments are classified by column bitmaps. | Candidate deque updates, bucket scatter, BLAKE3 per distinct input, t-digest insertion, and Misra-Gries updates remain irregular. Sketch keys reuse a run buffer. |
| Encodings and hashes | Base64, hex, and SHA-256 use library SIMD dispatch per value. Output lengths are checked before encoding. `md5` writes its digest's hexadecimal text through the same hex encoder. | Each value is encoded or hashed separately. `md5` hashes in scalar code. |
| IP addresses and URLs | Constant networks parse once. A containment test is one mask and compare on fixed-width integers. A scalar URL parses once per batch. | Address text and URLs parse per row under the URL Standard. |
| Roto UDFs | One vectorized call per batch or selection, with column methods over Arrow arrays. | Whatever the UDF body does. Its `get` and builder methods are an explicit per-row path. |

## Conversions And Result Types

`CAST` converts a typed value and `PARSE` reads text. Their `TRY_` forms give a typed null where
that conversion itself fails. Every other operation takes its operands' types as they are. The
reference says [what converts to what](./filter-map-functions.md#conversions). This section says
who decides it, and what a new type, function or connector has to follow.

### One Owner For Every Rule

`conversion.rs` owns every rule: the values each type converts to every other type, the text each
type reads and writes, the range each type holds, and the reason a value does not convert. A
column, a list element, a constant element of an `IN` set, and a float literal that takes `F32`
from its place all follow it, so one value gets one answer anywhere in an expression. A decision
that reads a constant without running its expression asks the module too, through `read_decimal`,
`read_datetime` and `closest_f32`. A state read does so when it goes straight to the branches its
condition names.

Conversions preserve values exactly except for conversions into floats and casts from floats to
decimals. A conversion into a float gives the closest value the type holds. It fails for a finite
number too large for that type or a nonzero number that would become zero. A cast from a float to
a decimal rounds the float's shortest round-tripping text, with halves away from zero.

- **Which types convert.** `CastTarget::between` in `cast.rs` answers it for one pair of types and
  one operation. Validation, compilation and constant set elements all ask it, so a pair that
  never converts is one `CastRefusal` with one message.
- **Arrow holds columns and decides nothing.** No conversion calls Arrow's cast, and no kernel or
  builtin converts a value by a rule of its own. A conversion the module does not have yet is added
  to the module.
- **Libraries read and write the digits.** The standard library reads integers and writes floats,
  `lexical-core` turns digits into the closest float, `itoa` writes integers, and chrono reads and
  writes RFC 3339 instants. The module decides which text each of them is given, and checks the
  range of what comes back.

Two neighbours are not conversions and keep contracts of their own. A JSON read takes a value out
of a document by the rules of [Declared Types](./filter-map-functions.md#declared-types), in
`json.rs`. A function that reads or writes a named format, such as `parse_datetime`, `hex_decode`
or `from_unix`, follows its own description.

### How A Failed Row Is Held

A kernel checks each value before it builds the column. A row whose value does not convert is null
above the default value of its type, and the kernel returns the failed rows as a bitmap, so a batch
whose values all convert allocates none. No reason is built while a column converts. `CAST` and
`PARSE` build one for each failed row by reading that row's value again. `TRY_CAST` and `TRY_PARSE`
keep the nulls and report nothing. A list is null as a whole, for the reason of its first element
that failed.

### What An Error May Show

A conversion's reason may show the value that failed, and only when the operand allows it. Each
compiled conversion records its operand's `Disclosure`, which `expr_disclosure` decides from every
field the operand reads:

- **`Shown`**, when each of those fields comes from a binding that declared its sensitivity with
  `CompileBinding::with_sensitivity` and is not sensitive there, or when the operand is wrapped in
  `leak_sensitive(...)`.
- **`Withheld`**, in every other case. The reason then names the failure without the value.

A field the program assigns takes the disclosure of the expression assigned to it, so a sensitive
value written where leak checks are off is never shown. A binding that never declared its
sensitivity discloses nothing, so a forgotten declaration hides a value rather than leaking it. The
result of `LOOKUP_HASH_MAP` arrives through such a binding. A caller that knows which fields are
sensitive declares them, or its authors lose the value that explains their error. For WASM guest
state tables, the guest's declared table schema is a trusted sensitivity boundary: Nervix forwards
input field sensitivity to the guest and passes the guest's per-column `sensitive` flags into the
state-table VM filter and redaction, trusting the guest not to copy sensitive inputs into columns
it marks non-sensitive.

[Conversion Errors](./filter-map-functions.md#conversion-errors) in the reference describes how a
value is written. [Row Errors And Batch Errors](#row-errors-and-batch-errors) names the only other
reasons that can hold text of a message.

### Where A Result Type Comes From

Most functions have one result type for their arguments. The author chooses it for the four
conversions, for `JSON_VALUE` and `TRY_JSON_VALUE`, and for the totals `SUM`, `AVG`, `sum` and
`mean`. One rule in `frontend/conversion.rs` settles it for all of them while the call is lowered:

1. A type written after the name, as in `CAST::<I64>(...)`, is the result type.
2. Without one, the call takes the type of the declared field it fills. It has to be the whole
   assigned value, or the whole result of an `IF` or `CASE` arm in that position.
3. Anywhere else, a call without a type is refused when the statement is applied, and the refusal
   shows the form to write.

No argument ever names a type, and a type written on any other builtin is refused. The declared
field travels down the expression as a `DeclaredResult`, whose type is read only when a call asks
for it. Conditions, operands and arguments receive none. Window routes and state inspection apply
the same rule to the output schema captured for their graph. A JSON read takes the field's type
through the vocabulary's one inverse of `ParseAsType::arrow_data_type`, so a field it cannot fill,
such as a `DATETIME` one, is refused exactly as the same written type is.

The Model keeps what the author wrote. `SHOW CREATE` prints a type only where one was written, and
a field whose type changes gives its new type to every assignment that relied on it.

An integer or float literal takes a type from its place too, but it is checked rather than
converted. The compiler hands down the type of the assigned field, of the other operand, of the
other elements of a set, range, list or conditional, or of a UDF's parameter. An integer literal
takes any integer type that holds it, and a float literal either float type, as the closest value.
A literal its type cannot hold refuses the statement. Without a type from its place, a literal is
`I64` or `F64`. That is also so where a caller infers a program's types before it has an output
schema: emitter `VALUES`, window aggregate arguments, and an inferencer's `INPUTS` and `INITIALIZE`.
[Types Of Number Literals](./filter-map-functions.md#types-of-number-literals) lists every place.
Two typed values are never converted to match each other. Two decimals of different digits need no
conversion either, because a comparison reads the numbers they hold.

A value that is compiled when its statement is applied and again when it runs, such as a
materialized-state default, is compiled against its declared field both times. Inferring its type
the second time would give a literal another type than the one the statement was accepted with.

## Function Families

The reference owns each family's contract. These notes describe its implementation.

- **Numeric.** Checked lanes cover arithmetic, comparison, `abs`, `sign`, and rounding.
  - `round` and `round_half_even` share every kernel. A call carries its rule for an exact half,
    `Halves`, which only the lanes that hold one consult.
  - With `digits` they round exactly, using integer arithmetic on the significand. The unchanged-value
    shortcut checks the distance to both neighbors: a normal power of two has a neighbor toward zero
    only half a unit away. A decimal step near that gap uses the exact decimal expansion, for
    positive and negative digit counts alike. Integer rounding to negative digits computes in 128
    bits.
  - Bit operations reuse Arrow's `binary` and `unary` for `and`, `or`, `xor`, and `not`, and
    branch-free lanes for shifts.
  - Classification never fails.
- **Temporal.** A `DATETIME` is signed nanoseconds since the epoch in an Arrow UTC timestamp.
  - `TemporalArithmetic` in the catalog names the six binary forms a `DATETIME` and a `DURATION`
    take, and both the compiler's typing and the runtime's dispatch classify an operator and its
    operand types through it. Every form is exact `i64` arithmetic on nanoseconds:
    `datetime::duration` reads a `DATETIME` or `DURATION` operand as an `I64` array over the same
    value and validity buffers, without a copy and in the operand's own column or scalar shape, and
    runs the checked integer sums and differences, the explicit SIMD lanes of the `I64` operators. A
    lane whose result leaves `i64` fails, so an instant outside the `DATETIME` range and a duration
    longer than a `DURATION` holds are row errors, never wrapped values.
  - Fixed units compute in checked lanes.
  - Calendar units and zones use Jiff with the IANA database it bundles, and never read the host's
    zone or locale.
  - Time zones, formats, units, and widths resolve once when the call is lowered.
  - `now()` and every execution-local instant come from the execution context.
- **Durations.** A `DURATION` is a signed count of nanoseconds in an Arrow `Duration(Nanosecond)`
  array, with a scalar register type of its own.
  - A literal lowers to its nanoseconds and stays a scalar operand. Unary `-` is the checked integer
    negation, so it fails only for the shortest duration, and `+` and `-` are the forms of
    `TemporalArithmetic` above. Every other arithmetic operator over a duration is a compile error
    that names the operand types.
  - It is one of the ordered types. Comparisons, `BETWEEN`, and `clamp` run Arrow's comparison
    kernels over it as over a `DATETIME`, list extremes and positions compare its elements as
    integers, an `IN` set holds it as native `i64` members, and window ordering and sketches read it
    as one typed slice per run.
  - `duration_floor`, `duration_ceil`, and `duration_round` divide by one unit prepared as a
    `SignedDivisor` once per call, and round from the truncated quotient and remainder, so they
    never fail. `to_duration` multiplies in `i128` and fails a lane that does not fit `i64`.
  - The compiler refuses what would change a duration in silence: a cast to or from any other type,
    alone or as a list element, a `JSON_VALUE` target, and every numeric function and aggregate.
  - A folded operator or conversion applies the lane contract of its kernel, as [Folding, Sharing,
    And Scalar Values](#folding-sharing-and-scalar-values) describes.
- **Decimals.** A `DECIMAL<p, s>` is an unscaled integer in an Arrow `Decimal128(p, s)` or
  `Decimal256(p, s)` array, with a scalar register type that carries its digits.
  - `=`, `!=`, the four orderings, `BETWEEN` and `IS [NOT] DISTINCT FROM` take two decimals of any
    digits and compare their numbers. Arrow's comparison kernels refuse two different pairs of
    digits, so the VM has one of its own. It resolves once per batch which operand moves to the
    other's scale and by which power of ten. A row then costs one integer comparison, after one
    multiplication where the scales differ. A product that overflows 256 bits lies beyond every
    number the other side holds, so its sign decides and no comparison fails.
  - `+`, `-`, `*`, `/` and `%` take two decimals of any digits. `nervix-decimal` names the digits of
    the result, which the compiler gives the result register and the kernel gives its column, so
    the two cannot differ. Arrow's kernels give the same digits, but there one overflow or zero
    divisor fails the whole batch and a result of one digit more than 38 passes unseen, so the VM
    has kernels of its own. They run the checked lanes: a lane whose result has more digits than
    its type, or whose divisor is zero, is null and fails its own row.
  - Two operands of at most 38 digits calculate in 128 bits, and an operand of more in 256. Bringing
    two scales together, and the product or dividend of large values, can leave that width while the
    result still fits it. Such a lane alone repeats its calculation in 256 or 512 bits, so a lane
    fails only where its exact result does not fit. Whatever follows from the digits, such as powers
    of ten and the largest result, is prepared once per batch.
  - `ceil`, `floor`, `trunc`, `round` and `round_half_even` round to a multiple of a power of ten
    prepared once per batch, or once per lane where `digits` is a column. They, `abs`, `sign` and
    unary `-` keep the type of their argument.
  - A function that returns `F64` reads a decimal through the conversion owner, so it calculates on
    the value `CAST::<F64>` gives. An `F64` holds every integer up to 2^53 and every power of ten up
    to the 22nd. While the unscaled integer and ten to the scale are among them, dividing one by the
    other gives the closest float in a single rounding. Any other value is read from its text.
  - No claim is made that a decimal lane vectorizes: x86-64 has no vector multiplication or division
    of 128-bit integers.
  - An `IN` set moves each member to the operand's digits when it is prepared. A member the operand's
    digits cannot hold equals no value of it and is left out.
  - `CASE`, `IF`, `coalesce`, `nullif`, `greatest`, `least`, `clamp` and the list functions of any
    element type take one exact decimal type, whose unscaled integers order as its numbers do.
  - The compiler refuses a decimal beside a number of another kind, naming the `CAST` and `PARSE`
    that convert it, a product whose digits after the point no decimal holds, and a decimal argument
    of a bit function, `to_hex`, a floating-point classification, a list arithmetic function, an
    aggregate or a sketch. Arrow counts a decimal as a number, so each of those rules decides it by
    name before it asks `DataType::is_numeric`.
- **Strings.**
  - `length`, `bit_length`, `octet_length`, and `trim` read or copy contiguous slices.
  - `LIKE` and `ILIKE` are Arrow kernels behind a pattern-length bound.
  - `split` returns an Arrow list, bounded in parts and bytes.
  - Search, capture, and normalization are described [above](#operations-that-do-not-reduce-to-simd).
  - Only NFC normalization exists.
- **Arrays and vectors.** `ListColumn` reads a variable list's offsets or a fixed list's width.
  - Construction and `concat` use Arrow `interleave`. `list_range` builds indices for one `take`.
  - `ListElements` in the catalog decides, when the call is compiled, which functions reject
    nested elements, so no batch reaches a kernel with an element type it cannot read.
  - `list_reshape` resolves positive literal dimensions at lowering and validates their product
    against the fixed input shape at compilation. Execution rebuilds the list levels around the
    same innermost child buffer; fixed `list_flatten` also reuses its child buffer. Rebuilt levels
    expand the input container's null mask, including for sliced inputs.
  - `list_flatten` removes one level. With a variable level it composes offsets and shares the
    child values where their validity permits; hidden null children of a null fixed container are
    omitted when constructing a vector with required elements.
  - `list_transpose` gathers the second-level child once, then exchanges the two outer fixed
    levels. Deeper levels remain whole. `first`, `last`, and `nth` select nested list values through
    the same Arrow `take` as scalar elements.
  - Explicit list arithmetic validates exact numeric leaf types and fixed inner shapes in
    `semantics/list_arithmetic.rs`. Its runtime owner applies the existing checked numeric kernels
    to a whole fixed child run; ragged pairs and per-row scalar operands use a segmented pass.
    One failed lane invalidates its parent message and reports the scalar error kind once per
    call. Required child values stay physical, while the parent carries null and failure validity.
    Unsigned absolute value retains the original list. Zero-based vector offsets and unchanged
    validity are shared; a sliced vector normalizes only its active offset span. Child-field
    metadata stays with its exact type. No per-row payload value or scalar broadcast column is
    constructed.
  - The list statistics in `runtime/list_statistics.rs` work on each list's slice of the child
    buffer. A variance or standard deviation calls the window statistics' `moments` kernel and
    `Estimator` in `nervix-simd-kernels` once per list, after one non-finite mask over the whole
    child buffer marks the lists that fail. A quantile copies one list's values at a time into a
    scratch buffer the batch reuses, selects the lower rank with `select_nth_unstable_by` under
    Arrow's total order and takes the least value above it for the upper rank, interpolating with
    the window quantiles' `QuantileRank`, so the column is never reordered. `list_argmin` and
    `list_argmax` scan the child values where they lie, comparing them as `min` and `max` do and
    replacing the extreme only on a strictly more extreme value. A variance runs over the whole
    batch in a conditional arm, like `mean`; a quantile runs over the selected rows only.
- **Bytes, encodings, and hashes.** `BYTES` is an Arrow `Binary` column.
  - Encoders check each output's length against the column before encoding.
  - `bytes_from_utf8` reuses the text's buffers without copying.
  - Hashing preserves sensitivity like any other function.
- **JSON.** One `JsonScan` instruction per document register and selection parses each document
  once, into a tape. Every `JsonScanOutput` then walks its path over that tape and appends directly
  to a typed column of its declared type, truncating back to a mark when a row fails.
  - A document is never held as an untyped value, and no row becomes a map.
  - `JSON_VALUE` and `TRY_JSON_VALUE` are one extraction with different `CastFailure` choices.
    Even the tolerant form still reports a result too large for its column.
- **Network.** An IP address is a 4- or 16-byte `BYTES` value, held internally as a 32- or 128-bit
  integer.
  - A network is a network and mask pair, so containment is one mask and compare.
  - URLs parse with the `url` crate, and the functions never resolve a host or fetch anything.
- **Conversions.** All four functions share the kernels of the module that [owns their
  rules](#conversions-and-result-types). `CAST` selects value conversion and `PARSE` selects text
  reading during validation, and the operand's type names the operation at run time, since only
  `PARSE` reads `STRING`.
  - A list cast compiles to a `ListCast` plan prepared once from the validated pair. The plan holds
    each level's container change and the item field it converts to, and the element conversion.
  - The kernel converts the innermost child values with the scalar conversion, and marks a reason
    as a list element's. It then rebuilds each level from the input's offsets and validity, reusing
    the element values when their type is unchanged. It gathers by index only when a row fails or a
    null row's layout is one the target cannot keep, such as a `VEC` hiding elements that do not
    convert.
  - A list cast whose elements read or write text runs over an arm's selected rows only, as a
    scalar text cast does. Every other list cast converts the whole batch.

## Context, Determinism, And Extension Boundaries

### Node Selectors

The node selector uses the shared semantic compiler with the vocabulary's fixed `node` schema.
The frontend exposes that scope and `tag` in selector expressions. It resolves each literal tag
key to a nullable string column filled from the committed node records. Pure, immutable builtins
and ordinary constant folding apply. The selector's scalar result must be Boolean.

A selector evaluates one typed batch whose rows keep the decisions layer's order of node names.
Only a successful true result includes a node. The VM preserves error indices from the original
batch so the caller can identify the node whose predicate failed. See
[Selecting nodes](placement.md#selecting-nodes).

### Domain Time

The one timestamp an execution sees is `ExecutionContext::now`. The host takes it from the
[domain execution snapshot](./domain-clock.md#execution-time-snapshots) of the unit of work. All of
these use it:

- `now()`, and every datetime function applied to it
- `uuid_v7()`, whose timestamp field it encodes
- `error.occurred_at` in a structured message error

`now()` is `Stable` with an `ExecutionLocal` dependency scope. It is therefore never folded, which
requires a constant scope, but it is shared and computed once per execution. A paced domain's time
before the epoch reaches `uuid_v7()` as it is, and each row that evaluates the call fails rather
than encoding a different instant. No VM or datetime code calls `SystemTime` or `Instant`.

Processor and materialized relay tasks retain the installed domain clock that supplies each unit's
snapshot. Filtered subscriptions retain its lifecycle owner so a subscription opened before
`START DOMAIN` follows the subsequently installed generation. Each subscription generation also
retains the node's executor and supplies it directly to predicate evaluation, preserving bounded
admission for UDF calls. Batch evaluation reads these publications directly; it does not
discover its clock through the runtime registry.

### Deterministic And Volatile Functions

Only `uuid_v4` and `uuid_v7` are `Volatile`. A volatile builtin:

- is never shared by the compiler
- is never computed once for all rows
- is never removed as dead code

Window aggregates and header reads are `Stable`, because they answer from their context. A UDF is
deterministic unless it is declared `VOLATILE`. Only a volatile UDF can call `now`, `rand_f64`, or
`uuid_v4`, and UDF code never runs during constant folding.

### Extension Boundaries

The `FunctionInjector` trait is the VM's only extension point. The compiler emits an `Inject`
instruction for three kinds of call: `read_header` and `read_headers`, window aggregates, and UDFs.

At run time the VM looks for an injector in two places: the injector in the execution context
first, then the one compiled into the program. Every answer is validated. A result of the wrong
type or row count, or a side error that names a row outside the call, is a batch error.

The injectors:

- **Header reads.** `IngestHeaderFunctionInjector` answers header reads from the ingest metadata of
  one execution. Outbound WebSockets supply their connection's captured response headers, including
  after quiesce replay; where a route reads `metadata.frame_type`, the metadata builder writes the
  retained frame kind into a typed STRING column before VM execution.
- **Window aggregates.** `WindowAggregateResults` answers window aggregates from the accumulators at
  emission.
- **UDFs.** `nervix-roto`'s `UdfExecutor` answers UDF calls:
  - It receives one call per batch or selection, and masks rows whose required arguments are null
    or already failed.
  - Every execution that calls a UDF runs behind the node's data-path semaphore. A panic there, in
    a native function the UDF calls or in the Roto runtime, is a defect of the node and ends its
    process ([Panics End The Process](./errors-and-diagnostics.md#panics-end-the-process)).
  - It reports per-row errors as side errors, and fails the batch for a bridge failure, a wrong
    type or row count, an unexplained null, or a call that returns after its 5-second watchdog.
  - The watchdog is checked only after the call returns. It cannot reclaim a permit from native
    code that never returns, as [User-Defined Functions](./udfs.md) explains.

WASM processors are not VM functions. `nervix-wasm` does not depend on the VM. A WASM processor's
routes are ordinary set-only VM programs over the guest's output, and the host gathers guest
columns with Arrow identity, slice, take, and concatenate. Guest execution, isolation, and state
belong to [WASM Processor Guests](./wasm-processor-guests.md) and
[WASM State And Recovery](./wasm-state.md).

`FunctionInjector` and retained window accumulator traits declare recurring compiler contracts,
so their implementations and dynamic callers retain the VM callback frequency across crate
metadata. UDF result builders document the retained column and admitted execution bound; external
Arrow, formatting and operator callback effects are declared at their owning callable. Paired
Rust API doctests verify that injection accepts the domain timestamp with its selected-row error
mask and rejects an unrelated scalar time. The annotations do not replace executor admission,
selected-row validation or the concurrency checks.
[Data-Plane Concurrency](./data-plane-concurrency.md#source-contracts) owns compiler contract syntax
and diagnostics.

## Window Aggregates And Sketches

### Planning

`window.rs` lowers a window route's assignments:

- **What is rejected.** It rejects `INHERIT` and `INVOKE`, and targets other than a bare field or
  `output.<field>`. `input` may be read only inside an aggregate argument, and an aggregate
  argument may read only `input`. Nested aggregates, and configuration arguments that are not
  constants, are rejected too.
- **Demands.** It rewrites each aggregate call into a demand. A demand names its function, its
  shared storage kind, and its per-row arguments. Two demands merge when their storage, arguments,
  histogram configuration, and sketch configuration all match. That merging is what lets `AVG` and
  `STDDEV_POP` of one argument share one `moments` structure. A `SUM` or `AVG` invocation carries
  the result type its call settled on, so two totals of one argument with different result types
  share one structure and each reads it in its own type. Only a lowered total is read as `SUM` or
  `AVG`, so every such invocation has its type.

`window/route.rs` then compiles two kinds of program for each route:

- **The argument program.** One program evaluates every demand's per-row arguments over an input
  batch, writing internal `window_argument.demand_<id>_<position>` fields.
- **The output programs.** For each assignment, a one-row output program turns aggregate results
  into the output field. Each aggregate call becomes an `Inject` instruction. Aggregate calls may
  therefore sit inside arithmetic, a conditional, or a list, because they compile like any other
  scalar operand.

Registry validation compiles the same route with the same compiler when the processor is applied.
It also rejects arguments containing `BYTES`, checks the sketch budget, and requires the bound the
declaration's `WindowCollectionBound` names for each collection: a message `WIDTH` or
`MAX STATE SIZE` for `COLLECT_VEC`, and a count-only `WIDTH` for `COLLECT_ARRAY`. Collection refuses a nullable argument with a typed
route error and a `coalesce` instruction. `COLLECT_VEC` injects a required `VEC` whose non-null
item has the argument's exact type, including a nested array or vector. For `COLLECT_ARRAY`, the
vocabulary projects a positive message width only from a count-only bound. Validation refuses
other bounds with the processor, route, function and authored bound; compilation receives that
same width during validation, installation and restored argument-schema construction. The
compiler wraps the argument type in a required fixed-size list of that width, independently of
the assigned field. Widths and necessarily present nested fixed-list field lengths exceeding
Arrow's signed 32-bit representation are refused before allocation. Per-node relay byte limits
remain emission admission, since capabilities do not select graph acceptance.

Cold state inspection projects the same argument program through
`CompiledWindowRoute::argument_inspection_fields` with the input schema's sensitivity and the
committed UDF signatures. The resulting fields follow flattened demand/argument order, matching
`argument_snapshot_schema` and its shared `argument_snapshot_column` names. This does not change
the private execution program or add work to record processing. Storage-kind names exposed by
window inspection derive from `WindowAggregateStorageKind`; a count accompanies each name without
exposing accumulator values or sketch contents.

### Branch Ownership And Accumulation

A window and every accumulator in it are fields of the live window of exactly one branch.
Only that branch's task changes them, through `&mut self`, without a lock. What leaves the task is
an immutable publication. See [Window and WASM
state](./data-plane-concurrency.md#window-and-wasm-state).

For each batch, the task works through these steps:

1. It evaluates the argument program once. A whole-batch failure fails every message in the batch.
2. It refuses a row whose argument failed, or whose float argument is not finite where the
   structure requires finite values. Each floating argument column supplies a non-finite bitmap.
3. It checks the state budget, then admits the rest in runs of consecutive rows. A run ends where
   the window's width fills.
4. For each run, every structure reads one typed value slice and validity bitmap from the shared
   argument columns. Counts use bitmap popcounts; integer sums use exact high and low lane halves;
   float sums use per-lane TwoSum; moments use a compensated mean pass and a centered second pass,
   normalizing by the largest contributing magnitude when summing finite inputs overflows before division, then one
   Chan merge into the branch's aggregate. Histogram indexes are computed for the run and
   scattered into bucket counts. Each retained
   row holds its sequence, its timestamp, and a row view of the Arc'd input and argument batches.
   The normalized mean is clamped to its operand range before rescaling; a constant finite run
   keeps its exact mean and zero M2 and cross moment even when its sum overflows.
5. It emits while the width is met, and then steps the window. The window completed each row's
   acknowledgement as it admitted the row, so stepping answers nothing, and each result row starts
   an acknowledgement root of its own on the domain's root tracker.

Tumbling and sliding windows use this same path, with different `WIDTH` and `STEP`.

| Structure | Functions | Algorithm | Retraction when the window steps |
| --- | --- | --- | --- |
| `counter` | `COUNT` | Exact 64-bit count | Subtract |
| `truth_counter` | `COUNT_IF`, `BOOL_AND`, `BOOL_OR` | Exact true and false counts | Subtract |
| `sum` over integers | `SUM` | Exact 128-bit sum from high and low 32-bit SIMD halves, checked against each call's chosen integer type at emission | Subtract the same run kernel's result |
| `sum` over floats | `SUM` | Per-lane Knuth two-sum in a two-stack window, accumulated in `F64` and rounded to each call's chosen `F32` or `F64` | Refold typed surviving runs, never subtract |
| `moments` | `AVG`, variances, standard deviations | Two-pass centered count, mean, and M2 with one Chan merge per run, in a two-stack window; `AVG` rounds the mean to its chosen `F32` or `F64` | Refold typed surviving runs |
| `co_moments` | Covariances, `CORR` | Two-pass centered co-moments with one Chan merge per run; `CORR` clamped to `[-1, 1]` | Refold typed surviving runs |
| `extremes`, `sequence`, `arg_extremes` | `MIN`/`MAX`, `FIRST`/`LAST`, `ARG_MIN`/`ARG_MAX` | Monotonic candidate deque ordered by value, arrival, or key; ties keep the earliest row | Drop front candidates older than the first survivor |
| `sequence` | `COLLECT_VEC`, `COLLECT_ARRAY` | Gather every retained argument in ingestion-low-watermark/admission order, sharing the argument and endpoint structure with `FIRST`/`LAST` | Read only the surviving rows; no extra retained state |
| `linear_histogram` | `PERCENTILE_LINEAR_HISTOGRAM` | Fixed-range buckets, answered with a bucket midpoint | Immediately, or after the configured delay on the domain clock |
| `hll` | `APPROX_COUNT_DISTINCT` | HyperLogLog over the first 8 bytes of a BLAKE3 hash of a type-tagged key, with linear counting at small cardinalities | Rebuilt from survivors |
| `quantile_sketch` | `APPROX_QUANTILE` | t-digest capped at its capacity, merging the least-cost adjacent centroids; exact while it holds every value | Rebuilt from survivors |
| `frequent_items` | `APPROX_TOP_K` | Misra-Gries candidates, ordered by count and then key bytes | Rebuilt from survivors |

The two-stack window keeps its floating-point statistics exact under sliding:

- **Front.** A stack whose entries aggregate the oldest retained rows. Its top entry covers the
  oldest front row together with every newer front row, so dropping that row pops one entry.
- **Back.** One aggregate of every retained row after the front, extended as rows are admitted.
- **Refold.** A retraction that reaches past the front groups survivors by typed argument run and
  folds each run from newest to oldest into a fresh front.

Nothing is ever subtracted, so a value that left the window leaves no rounding behind, at amortized
constant cost per row.

Run boundaries and SIMD lane order determine the association of floating-point additions and Chan
merges. Their results are associative up to floating-point rounding and can differ slightly when
batching changes. Integer sums and counts remain bit-identical regardless of run boundaries.

### Retained Sequences

A relay carries a record as one unit. Batches group records for execution and can be split by
buffering, transport or routing. A window therefore emits its sequence in one `ARRAY` or `VEC`
field of one record, so every value travels with the rest of that sequence.

The window already owns retention, step decisions and durable state for its branch. A generator
samples the latest materialized record at each occurrence. Accumulating samples in the generator
would require another owner for retention and its recovery. A count window fills after the
configured number of samples arrives. If the generator coalesces a missed occurrence, that same
count can span more domain time. A generator can record `now()` with each sample so a collecting
window can carry the timestamps beside the values and downstream code can observe the gaps.
A series of per-interval totals, including intervals with no input, would need a window that
emits for every interval. Sampling a materialized aggregate can repeat the last available value
across several generator occurrences. [Generators quickstart](quickstart-generators.md#collect-samples-for-a-fixed-tensor).

Both collection aggregates use the `sequence` storage kind. The planner shares an argument
evaluation and demand with `FIRST` and `LAST` when the argument is identical within a route.
The endpoint calls read a single endpoint. A collection gathers every retained argument in
low-watermark order, with the admission sequence breaking ties. A `COLLECT_VEC` result keeps its
variable-length type for every supported bound. The count-only width of `COLLECT_ARRAY` supplies
its outer dimension, with the full argument type inside it. Shaping or explicitly converting
the resulting list happens in an expression. Nervix's inferencer binds required `F32` tensors,
with fixed axes mapped to the corresponding fixed dimensions. [Inferencer](processors.md#inferencer).

`CollectedSequence` measures selected Arrow slices and reserves their complete gather payload
and metadata together in Data, as accepted work. It captures immutable row addresses cooperatively
and waits for a data-path permit under the branch task's lifetime. The job, on a blocking thread,
sorts the addresses by `(timestamp, sequence)`, gathers consecutive runs from their Arrow columns
and checks cancellation between runs. Exact child capacities keep a selected empty vector from
allocating space for absent values. The gather preserves nested types and floating-point bits.
The fixed form checks the retained count against its compiled width before capture and charging.
Both forms gather the same child column. The vector adds two outer offsets, and the fixed array
uses a fixed-size Arrow list.

| Boundary | Owner and bound |
| --- | --- |
| Retained rows and bytes | The declared window `WIDTH` and `WindowStateLimit` govern retention. `WindowProcessorState::check_admission` charges retained storage against `MAX STATE SIZE` when present. |
| Fixed shape | Arrow's `i32::MAX` bounds each fixed width and the product of the necessarily present consecutive fixed levels in a fixed collection. `ArrayDimensions` checks the positive literal widths and addressable product of a reshape, which must equal the input element count. Flattening two fixed levels checks their product against the same fixed-width limit. |
| Collected values | `CollectedSequence` requires the retained count to fit `i32`. During measurement, `SelectionShape` checks cumulative string bytes and variable-list offsets at each represented level against `i32::MAX`. Child capacities and byte charges use checked arithmetic. |
| List statistic arguments | `ListPercentile` accepts literal percentiles in the inclusive range 0–100. Numeric elements and results follow the exact type and finite-result rules of the respective list functions. |
| Expression execution and gather admission | `VmInlineRowLimit` defaults to 1,024 rows for inline VM execution. The gather reserves in Data, as accepted work, and runs behind the data-path semaphore, whose permits default to one for each CPU (`--execution-data-path-permits`). |
| Emitted batch | `RelayDecodedBytes` bounds the final decoded output. A bounded Arrow IPC writer applies `RelayEncodedBytes`. Both default to 1/96 of the node's memory, capped at 32 MiB. [Node Settings](node-settings.md#execution-capabilities). |

The `window_collection` benchmark measures full emission, including IPC size qualification.
A typed gather, admission or output-size failure uses the window emission failure path: the
failed result is offered to its route's error arms, no input row's acknowledgement is affected,
since the window confirmed each row as it admitted it, and the window keeps its rows. Routes that
already emitted keep their output. A session subscription independently checks its negotiated row
and frame limits, and reports `RowsSkippedCause::EncodingFailed` if a qualifying relay record
cannot fit them.

Collection derives its output from the same retained input and evaluated argument columns the
window already publishes. Those columns, their watermarks and admission order are sufficient to
rebuild the sequence. The snapshot and archive require no collection-specific state or field.
The Sequence Values recovery scenarios check exact scalar, vector and nested fixed outputs across
stop and start, restart, handoff, replica promotion and backup restore, and verify the empty
window after a restore without state. The partition simulation checks the collected values
through owner replacement, and the external stateful chaos verifier checks the order of both
list containers through recovery. [Sequence Values 07](https://app.clickup.com/t/86bd0xgrg),
[recovery scenarios](https://github.com/nervix-io/nervix/blob/main/tests/features/cluster/window_collection_recovery.feature).

### Sketch Panes, Merge, And Expiry

A sketch window keeps one sketch per pane. A pane is a span of the greatest common divisor of
`WIDTH` and `STEP`, aligned to the Unix epoch, and a window spans at most `WIDTH / pane + 2` panes.
At emission the window merges every live pane into a fresh sketch:

- HyperLogLog takes the register-wise maximum.
- The t-digest inserts every centroid and compresses.
- Misra-Gries adds weighted counts.

Each top-k value is sliced from the earliest retained row with that key.

The first row admitted into a pane creates its sketch, found or inserted by one search of the
window's ordered pane map; every later row of the pane updates that sketch in place. A row whose
argument is absent admits nothing, so a pane holding only such rows keeps no sketch.
`just bench-window-sketches` measures admission at one, 16 and 1,024 rows per pane for each
sketch.

A sketch cannot subtract a row. When a window steps, every pane is cleared, and every surviving row
is admitted again. This rebuilds the whole window rather than one pane, so a row that left the
window never contributes to a later estimate. Mergeability is what makes the pane merge cheap; it
never implies that a sketch can retract a row.

### Bounded State

A sketch's reservation per pane is fixed by its configuration:

- `2^precision + 128` bytes for HyperLogLog
- `32 * capacity + 128` bytes for the t-digest
- `160 * capacity + 128` bytes for Misra-Gries

When the processor is applied, `processor/sketch.rs` requires these declarations:

- `MAX STATE SIZE`
- duration `WIDTH` and `STEP`

It rejects a route when `1024 + reservations * (maximum panes + 1)` bytes exceed that size. The
extra pane is the merged sketch built at emission. The parametrizer's required `MAX BRANCHES`
bounds how many live windows its partitions hold together, each partition its share.

At run time, `check_admission` charges a branch before any state changes. The charge covers:

- a fixed base
- per-row bookkeeping
- each shared input and argument batch, charged once at the greater of its actual and its
  estimated size
- the branch key
- every sketch in every active pane, plus the merged sketch

A run that does not fit is retried one row at a time. A single row that still does not fit belongs
to no route: it is reported as `LOG` reports an error and left unacknowledged. More
active panes than the maximum is refused the same way. Restoring a snapshot passes the same check.
Only a window that declares `MAX STATE SIZE` is charged, and every sketch window must declare it.
Histogram buckets are not charged, as the reference
[states](./filter-map-functions.md#linear-histogram-percentiles).

### Publication, Handoff, And Recovery

A branch task marks its window dirty after every admission and every emission that changes it. It
publishes an immutable generation through an `ArcSwap` on these occasions:

- when it first changes after a publication, no sooner than one `--runtime-state-publication-interval`
  after the previous publication request
- when a [`SYNC`](./domains-and-time.md#saving-a-domain-on-request) asks for a save
- before an ownership-handoff checkpoint
- when the branch stops

The snapshot task persists publications on its own interval. See
[Data Plane](./data-plane.md) for the persistence guarantees.

A published window carries its retained rows, each with its sequence, timestamp, key, and the Arrow
row views of its input and argument columns. It does not carry the accumulators themselves. The
snapshot codec seals those views as bounded Arrow sections on the bulk executor. Only the
histogram's delayed removals ride beside them in a typed section, because the retained rows cannot
reproduce them.

Each delayed removal archives its bucket index as a fixed-width 64-bit count, with checked native
decoding. The current snapshot frame begins with `NVXWIN64`, and window state uses runtime-state
kind tag `8`. These identify the current stored and transferred shape before decoding; an
unrecognized frame fails validation, and stored state outside the current namespace must be
recreated. The count contract is defined in [Archived Counts](./typed-states.md#archived-counts).

A snapshot from an earlier incarnation of the branch restores an empty window and marks it for
publication, so a late checkpoint of a previous lifetime cannot restore its panes. A snapshot from a
later incarnation also restores an empty window, but stays published for the branch it belongs to;
[The lifetimes of a branch key](./data-plane-concurrency.md#the-lifetimes-of-a-branch-key) states
when each happens. Its header alone names its incarnation, so neither opens its sections. Otherwise,
restoring checks that the snapshot's sequences are consecutive, that its input schema matches, and
that every row belongs to this branch. It then re-admits every row in order. That rebuilds every
exact structure and every sketch pane from the rows themselves, then reapplies any delayed
removals.

The argument columns of a snapshot have one schema, which the window compiler derives from the
route's aggregate demands: one nullable column per argument of every demand, in demand order.
Native snapshots and backup archives both use it, and a reader opens a sealed snapshot only
against that schema and the window's input relay schema.

A [backup](./backup-and-restore.md) archives the same publication in a public form. Each window
branch becomes an rkyv descriptor holding the retained rows' admission sequences and watermarks,
the branch incarnation, the window model digest and every histogram's delayed removals, together
with bounded groups of the retained input rows and their argument columns as Arrow IPC. A restore
converts those groups back into a native snapshot, which the branch task restores as it restores
any other: every row is re-admitted in order, and the histograms take their delayed removals back.
The window model digest is the BLAKE3 hash of the window processor's canonical Plexus, so a window
whose `WIDTH`, `STEP`, state limit or aggregates changed starts empty instead. It identifies the
definition for state matching and authorizes nothing, a non-security purpose the [cryptography
register](cryptography.md#classification-register) records.

How each ending treats the window:

| Ending | Effect on the window |
| --- | --- |
| Handoff or detach | Leaves a window whose width is met to [whoever goes on from its state](./data-plane-concurrency.md#ownership-handoff-drain-before-freeze), and sends its result only when nobody does. Then publishes what remains. |
| Eviction | Resets the window first, so its final publication is empty and a later branch with the same key starts fresh. |
| Stop | Publishes a final copy, even when nothing changed since the window's last publication. |
| Quiesced backup cut | Publishes any change since the window's last publication when the cut's lifecycle checkpoint asks. The retained rows hold no acknowledgement, so they do not hold the cut open; the archive records the cut's window as a final copy. |
| A task an enforced stop or a forced exit ends | Loses the changes made after its last publication. |

Snapshot transfer between nodes follows the bulk transfer rules of the [Cluster
Interconnect](./interconnect.md#membership-consensus-and-bulk-transfer). The save and its forced
flush at shutdown follow [Shutdown And Recovery](./shutdown.md#saving-what-the-node-holds).

A result that does not fit its type fails that result when the window emits:

- a `SUM` outside its chosen result type
- an `AVG` outside its chosen `F32`
- a statistic that overflows `F64`
- a sketch estimate outside `I64`

The failure is an `evaluation` error of operation `window`, offered to the route's error arms. No
input row's acknowledgement is affected, since the window confirmed each row as it admitted it, and
the window keeps its rows and steps as after any result. The routes the window emitted before the
failing one keep their output. A failure after admission never empties the window: a window that
cannot compute its results reports the failure, which names no row and so meets no error rule, and
keeps its rows, and a publication of the live window that fails keeps every row, is reported as an
`INTERNAL` error the same way and is tried again at the next publication. Only the eviction or
expiry of a branch, and a window whose routes are all gone, clear rows the window accepted.

## Adding An Internal Type

An internal type reaches every layer that lists the types, and a statement Nervix accepts must not
fail later in a corner that forgot it. Treat this as the checklist for a new internal type, the
way `DURATION` and `DECIMAL` were added. Every step lands in the same change, except that a
boundary may first refuse the type and carry it in a later change, as the codecs, WASM guests and
UDFs did for `DURATION` and do for `DECIMAL`.

1. **Vocabulary.** Add the `ParseAsType` variant, its `ScalarKind`, its `Display` and canonical
   spelling, and its one Arrow data type in `arrow_data_type()`. A value of the type that crosses
   layers as a scalar, such as a literal, a branch key field or a binding, is one semantic
   vocabulary type, as `DurationValue` and `DecimalValue` are, never a raw integer. A type with
   parameters, as `DECIMAL<p, s>` is, holds them checked in the variant, so no Model holds digits
   outside its bounds, and its `ScalarKind` names the kind apart from the parameters: an editor
   offers the kind and asks for the parameters, a generator draws them, and a list of every type
   without parameters is `ScalarKind::parameterless`. Two parameterizations are two types, and the
   reverse Arrow mapping reads the parameters back and refuses an Arrow type no parameterization
   is.
2. **Language.** Add the type keyword to the shared token definition, the schema type parser and the
   types an expression may declare in a cast or a JSON read. A literal for the type is one shared
   grammar primitive, read by expressions, relay bindings and the branch selection of a state read
   alike, with positive, negative and completion-context tests and a clean `just
   plexus-completion-walk`.
3. **Stored shapes and the interconnect.** A new `ParseAsType` or `Literal` variant changes the
   consensus keyspace namespace (its [stored-shape
   marker](./consensus-storage-and-replication.md#keyspace-names-and-the-stored-shape-marker)), the
   consensus `ClusterState` metadata encoding and the interconnect's `WIRE_CONTRACT` fingerprint in
   the same change. Every other archived enum the type reaches either changes its own marker, as
   backup state values change their record version, or appends the new variant after every earlier
   one, as remote branch-key values and deduplicator key snapshots do, so that no stored or peer
   archive of an earlier variant is read as the new one.
4. **The VM.** Add its register type and `TypedArray` variant through `with_typed_registers!`, its
   comparisons, its place in the ordered types if it orders, its set elements, list item
   selection and extremes, and window ordering. Decide every catch-all arm the type would otherwise
   fall into in silence: a generic array, a conversion kernel, a JSON target, a total's result. A
   register type with parameters carries them, and a register bank that stores two Arrow widths, as
   a decimal's 128 and 256 bits do, admits each array by the width its parameters choose. A bank for
   such a type exists only in the programs that hold a value of it, as `DecimalBank` does, because
   every run of a program sets up and drops the banks it has. Arrow counts a decimal as a number, so
   every rule that asks `DataType::is_numeric` decides decimals explicitly before it.

   Decide `CAST` and `PARSE` for the type in the same change, by the [rules every conversion
   follows](#conversions-and-result-types). An identity cast alone is an answer, as it is for
   `BYTES` and `DURATION`.
   - Which types it converts to and from, and what each refused pair says. `CastTarget::between`
     answers for scalars and list elements alike, and the `CastRefusal` names what to write instead.
   - Which values convert exactly, and what fails. Conversions into floats and casts from floats
     to decimals use the rounding rules in the conversion owner.
   - Which text `CAST::<STRING>` writes and `PARSE` reads. `PARSE` must read every written text
     back as the same value.
   - What each failure's reason says, how it writes a value the operand discloses, and what it says
     when the value is withheld.
   - Its evidence: unit tests of every rule, a registered property against an independent
     reference, a Kani proof where one full-width boundary decides whether a value changes, a
     benchmark case, and a public scenario.
5. **Runtime values.** Add the `RuntimeValue` variant with its remote, serializable, backup and
   key-text forms, its retained size, the reverse Arrow mapping, the IPC field layouts a peer's
   stream is held to, the client Row encoder, deduplication and reorder key parts, and window
   argument values. A payload wider than every existing variant is boxed, as a decimal's is, so no
   existing type's value, key or message grows. Every measure that sizes a key group, a page or the
   room of a restore counts the width of the type's column and the box beside it: a measure that
   falls back to the eight bytes of the other scalars lets a group outgrow its bound. When Arrow
   builds the type's column without checking its values, as it does a decimal's digits, every
   decoder of a stream the node did not write checks them before any owner reads one. Add it to the
   projection of runtime values into a program's input columns, which is how a program reads it from
   materialized state, a branch key or a lookup: a type missing there compiles and then fails every
   message.
6. **Decisions.** Every boundary either carries the type in a representation it declares or refuses
   it when the statement is created, with a typed error naming the field: codecs and their wire
   bindings, WASM guest schemas, UDF signatures, inferencer tensors, header writes and envelope
   properties, and connector mapped values, which declare it rejected.
7. **Carrying it across a boundary.** Where a boundary carries the type:
   - A codec binds it and converts it as [Adding A Wire Type Or An Encoding
     Rule](./wire-schema-binding.md#adding-a-wire-type-or-an-encoding-rule) sets out, and its value
     has one form in the JSON view of JAQ and protobuf programs.
   - A WASM guest takes it as a `ProcessorTypeKind` of the guest protocol, whose FlatBuffers
     identifier changes with it, so a guest built against the previous protocol is refused. The
     generated guest code, the SDK's Arrow mapping, the host's type conversions both ways, the
     reference guests and the checked-in chaos guest follow in the same change.
   - A UDF takes it as a Roto column type that holds the Arrow values without conversion, with the
     operations that mean something for the type and their per-row errors.
8. **Clients.** Add the session cell to `session.fbs`, its row views and its text and JSON
   renderings, the host `FieldType`, every binding with its typed stub and the C header, every
   conformance probe and host suite, the conformance ledger and the client-wire corpus. A type
   with parameters names them in the field type, not in each cell, so a cell never contradicts its
   schema, and a host declares such a field with its parameters. The web console's schema and UDF
   editors list `ScalarKind::ALL`, asking for the parameters of a kind that has them; check the
   forms that offer a choice by type.
9. **Generators and properties.** Add the type to every generator in `nervix-arbitrary` and to the
   generators and oracles that enumerate the value variants themselves (interconnect, backup,
   runtime-state, generated-batch and client properties), keep it out of the domains of the
   boundaries that refuse it, and register the round-trip and malformed-input properties it needs.
   Advance the domain version of every target whose generated domain grows, the targets that draw
   the type only through a generated schema, statement or expression included, with the register
   and its pins.
10. **Documentation.** The type table and the type's own section in [Schemas And
    Codecs](./schemas-and-codecs.md#internal-schemas); the literal, the type names in messages, the
    limits and each function's type list in [Expression Functions](./filter-map-functions.md); the
    binding table in [Wire Schema Binding](./wire-schema-binding.md#the-binding-rule); the
    mapped-value tables of [Emitters](./emitters.md); [User-Defined Functions](./udfs.md) and [WASM
    Processor Guests](./wasm-processor-guests.md); the client manual and every host guide; the
    chapters that list what the stored shapes and the interconnect's contract hold; and the Plexus
    skill.

## Adding A Function

Treat this as the checklist for a new builtin, or for a new family.

1. **Decide the contract first.** Write down these, and check that the function respects the
   reference's [Function Properties](./filter-map-functions.md#function-properties):
   - exact argument and result types, and which results are optional. A result type the author has
     to choose comes from the assigned field or from `::<TYPE>`, by the [one
     rule](#where-a-result-type-comes-from), and never from an argument
   - null handling, and every error kind and message
   - volatility and dependency scope
   - sensitivity and eligible contexts

   A new type shape, such as a map payload, is a product change that needs its own contract, not a
   scalar function name.
2. **Register it.** Add the following:
   - a `FunctionName` variant with its `parse` and `as_str` arms, plus aliases only when they are
     part of the contract
   - a `BuiltinLowering` variant
   - its arms in `builtin_descriptor`, `builtin_semantics_for_lowering`, `builtin_output_type`, and
     `builtin_arm_execution`
   - any `expr_may_be_null` exception

   A datetime function resolves its literal arguments at lowering instead.
3. **Decide folding.** Either add a folding arm that applies a shared catalog contract, or list
   the function in `fold_builtin_call`'s refusals. Never fold anything that is volatile or reads
   execution-local state. Fold a function that can fail only through the lane contract its kernel
   applies, declining wherever that contract fails the lane, as the duration conversions do.
4. **Decide `can_error` honestly.** A builtin that pushes a row error must declare `can_error`.
   Otherwise the compiler shares it and gives it no selection, so the errors of unselected `CASE`
   arms would leak into error handling.
5. **Choose the kernel.**
   - Reuse an Arrow kernel when its semantics are exactly Plexus's, including float ordering,
     overflow, and null rules.
   - Otherwise write one pass over value buffers with the checked lanes, pushing failures from a
     bitmap.
   - Keep a dependency with runtime SIMD dispatch only when it preserves the semantic contract.
   - Irregular work stays a batch API with per-row substeps.

   Build text or bytes whose length an argument chooses through the bounded column builder. Read
   integer counts through `count.rs`. Take scalars as `Operand`s instead of expanding them.
6. **Choose arm execution.** Use `SelectedRows` for work costing well above a few nanoseconds per
   row, and for any text sized by an argument. Use `WholeBatch` for vectorized kernels.
7. **Keep errors typed.** Add a `SideErrorReason` variant with typed fields and its `ErrorCode`.
   Format nothing per row, and never include an argument's value in a reason; only a conversion's
   reason shows a value, and only one its operand [discloses](#what-an-error-may-show). A failure of
   the batch as a whole extends `RuntimeError` and propagates through `error-stack`.
8. **Preserve the invariants.**
   - no implicit conversion
   - sensitivity from every operand
   - no clock read
   - no row-oriented carrier
   - no lock per row
   - no prepared object outside the compiled program
9. **Test it.**
   - kernel and compiler unit tests next to the code, through `just test-vm`, covering nulls, NaN,
     overflow, sliced arrays, scalar operands, and conditional arms
   - a public Cucumber scenario outline on one and three nodes that proves values and failures
     through a graph and a session subscription, run with `just test-scenarios --input <feature>`
   - a row in the [qualification ledger](https://github.com/nervix-io/nervix/blob/main/tests/vm-function-qualification.md)
   - a registered Bolero property over the production kernel's invariant, using the complete
     outcome of an independent reference where available, as `round(value, digits)` has in
     `vm-decimal-rounding-floats` and `vm-decimal-rounding-integers`.
     [Property Testing And Fuzzing](./property-testing-and-fuzzing.md).
   - for a window aggregate, interleaved branches and eviction, its structure in
     `DESCRIBE WINDOW PROCESSOR`, evaluated argument columns in `SHOW WINDOW PROCESSOR STATE`,
     and snapshot and archive coverage
10. **Measure it.** Add a Criterion case to `crates/nervix-vm/benches/vm.rs` or its workload
    shapes, and run it with `just bench-vm`. Use `just bench-vm-alloc` for allocation evidence, and
    the serialized `just benchmark-ab` for any end-to-end claim.
    - Claim vectorization only after inspecting the generated instructions for the target.
    - Claim a speedup only from a same-host A/B.
    - Record the result on the function's ClickUp task, beside the
      [VM functions measurement report](https://app.clickup.com/t/86bc202hj).
11. **Document it.**
    - Add its contract to [Expression Functions](./filter-map-functions.md), including a catalog
      row.
    - Update the Plexus skill only where its routing or checks change, then regenerate the book.
    - Update this chapter when the function changes a mechanism rather than adding an instance of
      one.

## Guarantees And Limits

**Guarantees:**

- An expression's value never depends on the other rows in its batch, on the batch's size, or on
  whether a kernel was vectorized.
- A folded, shared, or scalar computation produces the value that per-row evaluation would.
- Only a conditional expression evaluates an operand for some rows and not others. An unselected
  arm never reports an error.
- Every execution reads one domain timestamp, supplied by its caller.
- Window state belongs to one branch task. It is published only as immutable generations, and
  after a handoff or recovery it is rebuilt from its retained rows.

**Limits:**

- Column limits: 2,147,483,647 bytes of text or bytes in one column. The node's `vm-inline-row-limit`
  decides which batches run inline and which run behind its data-path semaphore.
- Regular expressions: 10 MiB compiled. Search caches and retained field-supplied patterns follow
  `vm-regex-search-cache-bytes` and `vm-dynamic-pattern-cache-capacity`.
- Pattern sets: 128 patterns and 64 KiB per constant `contains_any` list. The node's
  `vm-pattern-sets-per-batch` controls retained per-row matchers without changing these rejection limits.
- Text functions: 4 KiB `LIKE` patterns and 65,536 `split` parts.
- JSON: 16 MiB, 128-level documents, and 64-step paths.
- Datetimes: 256-byte formatted values.
- Sketches: precision 4–16, capacity 32–4096, and `k` at most the capacity.

The complete user-facing limits are in [Limits](./filter-map-functions.md#limits).

**Current boundaries:**

- Validation compiles to reject invalid statements, while installation compiles the programs
  selected by the typed revision against local schemas and capabilities.
- Parametrized processor routes compile before publication and share their prepared patterns and
  sets across branch tasks of the same installed node revision.
- The programs of an error arm bind once per installed revision; each failed record executes the
  bound programs its error reaches with its captured inputs.
- The text functions listed under [Allocation And Result Bounds](#allocation-and-result-bounds)
  build their columns without the size check.
- A statement that makes a batch's program slow is bounded only by the input and the limits above.
  The VM has no instruction budget and no preemption.
