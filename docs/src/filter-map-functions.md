# Expression Functions

*Plexus, the Nervix graph definition language.*

This chapter is the reference for Plexus expressions: the operators, conversions, builtin functions,
and window aggregates they can use, with each one's exact types, null handling, errors, and limits.
Expressions appear on ingestors, processors, routes, and emitters, most often in route
construction:

```plexus,ignore
[INHERIT ...]
[SET <field> = <expr>, ...]
[WHERE <expr>]
[INVOKE write_header(<name-expr>, <value-expr>), ...]
```

`SET` assignments and `INVOKE` calls execute left to right. A transforming route begins empty and
may initialize fields with `INHERIT` and `SET`; a set-only route begins empty and supports only
`SET`. Route `WHERE` runs after output finalization. `INVOKE` and `write_header` are emitter-only;
side-effect functions are invalid inside ordinary expressions. See
[The Working Message](working-message.md) for the field scopes a route reads and how they resolve,
and [Where Expressions Run](#where-expressions-run) for every other place an expression appears.

General rules:

- function names are case-insensitive, and an alias such as `ceiling` or `substring` behaves as,
  and is reported under the name of, the function it stands for
- conversions are explicit. `CAST` converts a typed value and `PARSE` reads a value from text.
  Their `TRY_` forms yield null on conversion failure. [Conversions](#conversions) describes all
  four forms. [JSON Documents](#json-documents) covers reading a value from a JSON document.
- argument and result types are validated when the statement is applied, except for the few
  expressions [Where Expressions Run](#where-expressions-run) lists as checked later
- sensitive values retain their sensitivity through expression evaluation; an output field that is
  not sensitive can hold one only through an explicit `leak_sensitive(...)`, as
  [Function Properties](#function-properties) describes
- `now()` returns the execution-local domain time as `DATETIME`, and `uuid_v7()` uses that same
  time when building the UUID

Domain-owned [Roto UDFs](./udfs.md) use the same call syntax and exact typing rules. Builtins take
the unqualified call surface. UDFs use the explicit `udf::` namespace.

The [Catalog](#catalog) at the end of this chapter lists every operator, builtin, and aggregate
with its signature, result, and the section that describes it.

## Choosing An Extension Tier

Use the smallest extension tier that fits the operation:

| Tier | Trust required | Statefulness | Unit of work | Execution | Failure containment |
| --- | --- | --- | --- | --- | --- |
| Builtins | None beyond Nervix itself | Stateless | One expression call | Async-safe runtime execution | Per-row error channel |
| Roto UDFs | Operator-trusted native code | Stateless | Vectorized column function with 1–8 arguments | Behind the node's data-path semaphore | Per-row errors, whole-batch errors, and a post-return watchdog |
| WASM processors | Isolation suitable for third-party code | Branch-local guest state | Batch-and-route processor with guest-owned emission | One guest instance per branch | Message errors, and guest failures and traps handled by the processor's own error arms |

Tenant-supplied or potentially non-terminating logic belongs on the WASM processor path. Roto UDF
creation is operator-trusted administration. See [User-Defined Functions](udfs.md) for the native
execution contract and [Module Sharing And Branch Memory](wasm-processor-guests.md#module-sharing-and-branch-memory)
for the WASM isolation and memory boundary.

## Where Expressions Run

Every operator and builtin on this page is available wherever an expression is, except for the
functions that depend on their context. This table lists those, by the context an expression sits
in:

| Context | Window aggregates | `read_header`, `read_headers` | `LOOKUP_HASH_MAP` | `now()`, `uuid_v4()`, `uuid_v7()` |
| --- | --- | --- | --- | --- |
| Ingestor `FILTER WHERE` and route `INHERIT`, `SET`, and `WHERE` | No | On a header-capable ingestor | Yes | Yes |
| `PARAMETRIZED BY ... SET` on ingestors and reingestors | No | No | Yes | Yes |
| Processor `FROM ... WHERE` and `FILTER WHERE`, and the routes of junctions, deduplicators, reorderers, reingestors, inferencers, and WASM processors | No | No | Yes | Yes |
| Window route `SET` | Yes, and only here | No | No | Yes |
| Window route `WHERE` | No | No | Yes | Yes |
| Generator routes and correlator routes | No | No | No | Yes |
| `DEDUPLICATE ON`, reorderer `BY`, correlator `CORRELATE BY`, and inferencer `INPUTS` | No | No | No | Yes |
| Emitter `FROM ... WHERE`, route `SET`, `WHERE`, and `INVOKE`, `KEY` and other computed envelope values, and SQS `FIFO GROUP` | No | No | Yes | Yes |
| Emitter `VALUES` and OpenTelemetry `ATTRIBUTES` | No | No | No | Yes |
| `ON ... ERROR` arm's `WHERE` and `SEND TO ... SET` | No | For a failure on a header-capable ingestor | No | Yes |
| Materialized-state `DEFAULT` | No | No | No | No |
| `SET` of `UPDATE ... STATE` | No | No | No | No |
| Session subscription `WHERE` | No | No | No | Yes |
| Node selector | No | No | No | No |

- `write_header` is a statement of an emitter route's `INVOKE` clause, never part of an
  expression; see [Header Functions](#header-functions).
- A `udf::` call is available in domain expressions. A materialized-state `DEFAULT` accepts only
  nonvolatile UDFs and reads only constants. The `SET` list of `UPDATE ... STATE` accepts only
  nonvolatile UDFs too, and reads the row as `state.<field>`, its branch key as `branch.<field>` and
  constants.
- Outside a window route, `count`, `sum`, `first`, `last`, `min`, and `max` are the
  [array and vector functions](#array-and-vector-functions), and every other aggregate name is an
  unknown function, such as `unknown function 'avg' with arity 1`.
- Set-only routes, which are the routes of windows, generators, correlators, inferencers, and WASM
  processors, accept no `INHERIT` and no `INVOKE`.

Reorderer `BY` expressions and emitter `VALUES` and `ATTRIBUTES` mappings are compiled when their
domain's execution is built rather than when the statement is applied, and a subscription's
`WHERE` when the subscription is created, so a type error in one of them is reported then.

## Node Selectors

`SHOW NODES WHERE <expression>` reads the `node` scope. The expression must return `BOOL`.
Only true matches a node. A null result skips the node, and an evaluation error skips it and
reports the diagnostic with the node's name. The selector reads committed values and uses
deterministic builtins. Read [Selecting Nodes](placement.md#selecting-nodes) for how to run it.
A node rule's `REQUIRE NODES WHERE` and `PREFER NODES WHERE` read the same scope, compiled when the
rule is admitted; see [Node Rules](placement.md#node-rules).

| Field | Plexus type | Value |
| --- | --- | --- |
| `node.name` | `STRING` | Canonical lowercase cluster node name |
| `node.architecture` | `STRING` | Build architecture |
| `node.cpu.count` | `U64` | CPU count, null if unknown |
| `node.cpu.model` | `STRING` | CPU model, null if undetected |
| `node.memory.limit` | `U64` | Memory limit in bytes, null if unknown |
| `node.gpu.count` | `U64` | Number of detected GPUs |
| `node.gpu.models` | `VEC<STRING>` | GPU models in device order, with null for a device whose model is undetected |
| `node.gpu.memory` | `U64` | Memory of the smallest GPU that reports memory of its own, in bytes, null if unavailable |
| `node.gpu.driver` | `STRING` | Driver version, null if unavailable |
| `node.onnx.version` | `STRING` | Loaded ONNX Runtime version, null if undetected |
| `node.onnx.providers` | `VEC<STRING>` | Providers in the order the runtime reports, null if undetected |
| `node.onnx.cuda` | `BOOL` | Whether the CUDA provider registered |
| `node.cuda.available` | `BOOL` | `node.gpu.count > 0` and `node.onnx.cuda` |

`tag('zone')` returns the exact `STRING` value of the `zone` tag, or null if the node has no such
tag. It takes one literal `STRING` key. The `node` scope and `tag()` are available in selectors.
Selectors accept field references from that scope, for example `node.gpu.count >= 2`. For the
source and lifetime of each value, see [The Node Record](node-settings.md#the-node-record).

## Evaluation Model

Builtins are evaluated over Arrow columns: one call computes its result for every message in a
batch together. A message's result never depends on the other messages in the batch, so batching
does not change any value. The one limit a batch's messages share is the bytes one `STRING` or
`BYTES` column holds; see [Result Size](#result-size). How a function traverses its column, whether
through an Arrow compute kernel, one pass over the column's value buffer, or a loop over its rows,
is internal to the function and does not change its results.

Several builtins run on libraries that choose SIMD instructions at run time from the ones the
node's CPU offers: JSON extraction finds a document's structure that way, base64 and hexadecimal
encoding and decoding process their octets that way, `sha256` uses the SHA instructions of x86-64
CPUs that have them, and substring searches such as `contains_any` and regular expressions scan
text that way. `xxh3_64` uses the SIMD instructions of the CPU target the binary is built for.
Integer `+` and `-`, and `*` over every integer type but `I64` and `U64`, run on Nervix's own
kernels, which also choose vector instructions at run time from the ones the node's CPU offers.
The other checked numeric kernels and passes over value buffers are written as loops the compiler
can turn into vector instructions for the CPU target the binary is built for, and Nervix makes no
claim about which of them it does. None of these choices changes a result. The one exception is the
transcendental functions, whose last places come from the platform's C math library; see
[Numeric Functions](#numeric-functions).

The compiler applies three optimizations that preserve results in the same way:

- A deterministic call whose arguments are all literals may be computed once instead of for every
  batch, when it cannot fail or, as for `10s + 5s`, when computing it succeeds. It produces exactly
  the value that evaluating it for each message would, so `upper('grüßen')` and `upper(input.text)`
  agree when `input.text` holds `grüßen`.
- Identical deterministic expressions that cannot fail may be computed once and shared within one
  assignment or clause. Calls that return a new value for every message, such as `uuid_v4()`, and
  calls that can report a per-message error are evaluated at each occurrence, so each occurrence
  reports its own error.
- A literal, and any expression whose arguments are all literals or `now()`, is carried through a
  batch as one value rather than as a column of copies. A function reads it as one value where it
  can and expands it to a column only where a message-by-message operation or an output field
  needs one, so the result is the same either way. When such an expression fails, such as
  `1 / 0`, every message that evaluates it reports the error.

Every operand of an operator or a function is evaluated for every message the expression
evaluates, so `AND`, `OR`, `coalesce`, and the other operators never skip an operand. Only a
[conditional expression](#conditional-expressions) evaluates an operand for some messages and not
others.

[VM Functions](vm-functions.md) describes the implementation behind this model: how an expression
is compiled and executed over a batch, and which kernels each function family uses.

## Function Properties

Every builtin follows these rules unless its own description says otherwise:

| Property | Contract |
| --- | --- |
| Types | Arguments are never converted implicitly. A function that accepts several types, such as `abs` over every numeric type, takes each of them as it is. A number written as a literal [takes its type from its place](#types-of-number-literals). |
| Nulls | A null argument produces a null result. `coalesce`, `nullif`, `concat`, `concat_ws`, `is_null`, `greatest`, and `least` define their own null handling, and a function can also yield null for present arguments where its description says so, such as `regexp_substr` without a match, `nth` past the end of a list, or `url_host` of a URL without a host. |
| Optional results | A result is optional when any argument is. Equality and membership tests return required `BOOL`. `is_null`, `now`, `uuid_v4`, `uuid_v7`, and `read_headers` are never optional; `coalesce`, `greatest`, and `least` are optional only when every argument is; and `TRY_CAST`, `TRY_PARSE`, `JSON_VALUE`, `TRY_JSON_VALUE`, `nullif`, `LOOKUP_HASH_MAP`, `read_header`, `url_host`, `url_port`, `url_query`, `url_fragment`, `url_query_value`, the list functions `first`, `last`, `nth`, `sum`, `min`, `max`, and `mean`, and the [list statistics](#list-statistics) are always optional. An optional result initializes a required field only through an expression that is never null, such as `coalesce(<result>, <default>)`; assigning it directly is rejected when the statement is applied with `SET field '<field>' may be null but the output field is required`. |
| Sensitivity | A result is sensitive when any argument is sensitive, including results such as `length(...)`, `is_null(...)`, and `count(...)` that do not contain the argument's value. A conditional is sensitive when its operand, any condition, or any result is. Literals and calls without arguments are not sensitive. Only `leak_sensitive(...)` removes sensitivity. |
| Volatility | Every builtin is deterministic except `now()`, which returns one value for an execution, and `uuid_v4()` and `uuid_v7()`, which return a new value for every message. |
| Errors | A function that can fail reports a per-message error and yields null for that message. Inside a conditional, only the selected arm can report one. [Errors](#errors) describes how an error reaches the route's error arms. |

Sensitivity is checked where a value is stored, never where it is only tested. Assigning a
sensitive value to an output field that is not sensitive is rejected with `SET field '<field>'
would store sensitive data in a non-sensitive output field; use leak_sensitive(...) to explicitly
remove sensitivity`, while a `WHERE` clause, a deduplication or ordering key, or a subscription
filter may read sensitive fields freely. `INHERIT <field> LEAK SENSITIVE`, written in an explicit
field list, copies a field as `leak_sensitive(input.<field>)` does. Emitters apply their own rules to
the values they send; see [Emitters](emitters.md). For WASM processors, Nervix passes each input
field's sensitivity into the guest's `BranchInit` schema and redacts state-table columns the guest
declares as `sensitive`; the guest's declared table schema is a trusted sensitivity boundary, so
keeping sensitive input values out of non-sensitive guest state columns is the guest author's
responsibility (see [WASM Processor Guests](wasm-processor-guests.md#sensitivity-boundary)).

## Errors

A function that cannot compute its result for a message reports an error of one of four kinds:

| Kind | Meaning | Examples |
| --- | --- | --- |
| `division_by_zero` | An integer or decimal division or remainder by zero | `integer division by zero`, `decimal remainder by zero` |
| `overflow` | A result its type or its column cannot hold | `integer addition overflowed`, `decimal multiplication overflowed`, `date_add result is outside the DATETIME range`, `duration addition result does not fit a DURATION`, `repeat result exceeds the text one STRING column holds` |
| `cast_failed` | A value that does not read as the requested type | `PARSE text '4x2' is not an integer`, `CAST number 300 does not fit U8`, `CAST list element: number 300 does not fit U8`, `base64_decode input is not valid encoded bytes`, `JSON_VALUE document is not valid JSON` |
| `invalid_argument` | An argument outside the function's domain, or a result that is not finite | `floating-point operation produced a non-finite result`, `invalid regular expression: ...`, `vector lengths differ: left has 3, right has 2` |

The sections below name the kind and message of every failure. A failed message yields null for
the failed operation, and the message then takes its context's error handling:

- A failure in route construction (`INHERIT`, `SET`, route `WHERE`, and `INVOKE`) and in a
  generator route offers the message to the route's error arms, and a failure in an emitter's
  `FROM ... WHERE`, route, or `VALUES` to the emitter's arms. An ingestor's `FILTER WHERE` failure
  is offered once, to the ingestor's own arms, those it writes before its first `TO`. `SET` runs
  before route `WHERE`, so a `SET` failure is reported even for a message that `WHERE` would drop.
- When an ingestor or reingestor cannot evaluate `PARAMETRIZED BY ... SET` for a row, the route's
  error arms receive that row with `error.operation = 'parametrization'`. The message starts with
  `parametrization failed with` and gives the failure kind, reason and operation range. The arm
  reads the route's finalized output as `partial_output`. The other rows continue.
- A failure in a processor's `FROM ... WHERE` or `FILTER WHERE`, in a deduplicator's `DEDUPLICATE
  ON` or a reorderer's `BY` key, in a correlator's `CORRELATE BY` key, or in the argument of a window
  aggregate, comes before any route and is offered to the processor's own error arms, those it
  writes before its first `TO`; one they do not handle is reported, and the message is not
  acknowledged. The null a failed key part yields is never the key's value: the
  deduplicator remembers no key for that message and compares it with none, the reorderer
  never holds it, and the correlator neither pairs it nor keeps it waiting.
- A failure in a session subscription's `WHERE` skips the record, and the session is told how many
  records the filter skipped.
- A failure in the `WHERE` of `SHOW ... STATE` leaves the row out of the page. In the `WHERE` of
  `DELETE ... STATE` or `UPDATE ... STATE` it leaves every row of the row's branch as it is, and in the
  `SET` list of an `UPDATE` it leaves that row as it is. The other branches go on, and the reply names
  the branch by its fingerprint.
- Inferencer `INPUTS` mappings fail before a route is selected and are offered to no error arm.
  Keep expressions that can fail out of them, or guard them with a conditional, a tolerant conversion, or
  `TRY_JSON_VALUE`.

In the `WHERE` and the `SEND TO ... SET` of an error arm, a function failure has the `error` scope
below. Every failure an expression reports has the class `evaluation`; the kind appears in the
message, which names the node, the program, the kind, and the reason, such as `junction 'enrich'
FILTER-MAP side error division_by_zero: integer division by zero at 12..18`. The range at the end
locates the failed operation within the route's program. When several operations fail for one
message, the record reports the first. The scope is the one error record every error of a node has;
[Runtime Message Errors](errors-and-diagnostics.md#runtime-message-errors) lists its eleven classes.

| Field | Type | Holds |
| --- | --- | --- |
| `error.reference` | `STRING` | A stable UUIDv7 that identifies this failure |
| `error.class` | `STRING` | `evaluation` for every expression failure |
| `error.node` | `STRING` | The name of the node whose route failed, such as `enrich` |
| `error.node_kind` | `STRING` | The kind of that node, such as `junction`, `emitter` or `window_processor` |
| `error.external_code` | optional `STRING` | The outside system's own code for a refusal, such as a PostgreSQL SQLSTATE; null for every expression failure |
| `error.message` | `STRING` | The message above. It holds a value of the message in two cases only: a failed [conversion](#conversion-errors) shows a value that is not sensitive, and an invalid pattern is quoted as the [regular expressions](#regular-expressions) section describes |
| `error.operation` | `STRING` | The clause that failed, such as `set`, `inherit`, `route_where`, `filter_where`, `source_where`, `values`, `invoke`, or a deduplicator's or reorderer's key, `deduplicate` or `reorder` |
| `error.operation_index` | optional `U32` | The zero-based position of the failed assignment, counting `INHERIT` fields first, or of the failed `DEDUPLICATE ON` assignment in written order or `BY` key part, or null for a `WHERE` |
| `error.fields` | `VEC<STRING>` | The assigned field, if any, and every field the failed expression reads |
| `error.occurred_at` | `DATETIME` | The execution's domain time |
| `error.payload` | optional `BYTES`, `SENSITIVE` | The bytes a transport payload's codec refused (the value that failed, for a payload read value by value), those of a payload its `RATE LIMIT` refused, or the body of an HTTP poll's answer its `ON RESPONSE` arms refuse or cannot read, offered to its ingestor's own arms; null for every expression failure |

Some failures belong to a batch rather than to a message: a UDF trap, an invalid UDF result, or a
UDF that exceeds its watchdog, a failed key expression of `LOOKUP_HASH_MAP`, and a limit of a
column that a whole batch exceeds, such as the one [`format_datetime`](#writing-values) checks. Such
a failure fails every message of the batch: a processor reports an internal error and leaves the
batch unacknowledged, and an emitter reports a batch failure and refuses the batch's rows.

A statement whose expression does not type-check is rejected when it is applied, with a message
such as `function 'trim' requires Utf8 input, found Int64`. These messages name types by their Arrow
names:

| Plexus type | Name in messages |
| --- | --- |
| `U8` through `I64` | `UInt8`, `Int8`, `UInt16`, `Int16`, `UInt32`, `Int32`, `UInt64`, `Int64` |
| `F32`, `F64` | `Float32`, `Float64` |
| `BOOL` | `Boolean` |
| `STRING` | `Utf8` |
| `BYTES` | `Binary` |
| `DATETIME` | `Datetime`, or `Timestamp(Nanosecond, Some("+00:00"))` |
| `DURATION` | `Duration`, or `Duration(Nanosecond)` |
| `DECIMAL<p, s>` | `DECIMAL<p, s>`, or `Decimal128(p, s)` up to 38 digits and `Decimal256(p, s)` above |
| `ARRAY`, `VEC` | `FixedSizeList(...)`, `List(...)`, or `Generic` |

## Literals

| Literal | Type | Form |
| --- | --- | --- |
| Integer | an integer type [from its place](#types-of-number-literals), or `I64` | Decimal digits, such as `42`. A value above the largest `I64` is rejected. There is no negative literal: `-5` applies unary minus to `5` |
| Float | `F32` or `F64` [from its place](#types-of-number-literals), or `F64` | Decimal digits with a fraction, written as one word, such as `2.5`. An exponent, a leading `.`, a trailing `.`, and a space beside the `.`, as in `2 .5`, are not float literals; write `PARSE::<F64>('1e5')` |
| String | `STRING` | `'text'`, `"text"`, or dollar-quoted `$$text$$` and `$tag$text$tag$`, where the tag is letters, digits, and underscores. A quoted string cannot hold its own quote or a line break; a dollar-quoted string can hold anything but its closing delimiter, line breaks included. No escape sequence is interpreted, so `'a\nb'` is four characters |
| Boolean | `BOOL` | `TRUE`, `FALSE`, in any letter case |
| Duration | `DURATION` | One or more parts, each a number and its unit written right after it, such as `30s`, `250ms`, `1.5s` or `1h 30m`. See [Duration Literals](#duration-literals) |
| Null | inferred from its use | `NULL` in an optional assignment, a conditional result, an equality operand, a simple `CASE` match, or a membership test |

A literal reads the same wherever its expression is written: in a statement, in a web console form,
and in `nervix-cli subscribe --where`.

Write a `DATETIME`, `BYTES`, NaN, or infinity value with the corresponding function:
`PARSE::<DATETIME>('2024-02-29T12:00:00Z')`, `hex_decode('00ff')`, `PARSE::<F64>('NaN')`, or
`PARSE::<F64>('inf')`.
Equality supplies the type of a bare `NULL` from the other operand and can decide `NULL = NULL`
directly. A conditional without `ELSE` and an unsuccessful tolerant conversion produce typed nulls.

### Types Of Number Literals

A number literal takes its type from its place, so it rarely needs a conversion. The type comes from

- the declared field or emitter envelope property it fills, as the whole value or as a whole result
  of an `IF` or `CASE`: `SET level = 5`;
- the value beside it in a comparison, in arithmetic, in `IN`, in `BETWEEN`, or in a simple `CASE`:
  `input.priority > 5`, `input.ratio * 0.5`, `input.level IN (1, 2)`;
- another result of the same `IF` or `CASE`, another element of the same `[...]`, `array` or `vec`,
  or another argument of the same `coalesce`, `nullif`, `greatest`, `least`, `clamp`,
  `bitwise_and`, `bitwise_or` or `bitwise_xor`: `coalesce(input.count, 0)`;
- the elements of the list `contains` searches, or the declared parameter of a UDF.

An integer literal takes any integer type and a float literal takes `F32` or `F64`, never the other
kind: compare an `F32` field with `1.0`, because `1` is refused. No literal is a `DECIMAL`, so a
number written in the place of one is refused too. A number its type cannot hold refuses the
statement, such as `integer literal 300 is out of range for UInt8`.

Where nothing supplies a type, an integer literal is `I64` and a float literal is `F64`. That is so
for the operand of a conversion, a value on its own in an emitter's `VALUES`, the whole argument of
an aggregate, the scalar of a [`_scalar` list function](#list-arithmetic), and an inferencer's
`INPUTS` and `INITIALIZE`. Write `CAST::<I32>(5)` for another type there. An argument that takes a
count of any integer type, such as the digits of `round` and `round_half_even` or the count of a
string or shift function, takes the literal as it is.

Only a literal takes its type this way. A field or a result keeps its own, so
`input.small = input.large` over a `U8` and an `I64` is refused; convert one of them with
[`CAST`](#conversions).

### Duration Literals

A duration literal is one or more parts separated by spaces, each a number with its unit written
right after it: `30s`, `250ms`, `1h 30m`. The units are `ns`, `us`, `ms`, `s`, `m`, `h`, and `d`,
for nanoseconds through days, written exactly so; a day is always 24 hours. A unit whose length
varies is refused with its name, `duration unit 'M' has no fixed length` for months and the same for
years (`y`), and so is every other spelling a clause duration accepts, such as `min`, `sec` or the
weeks unit `w`, with `duration unit 'w' is not written in a literal; a DURATION literal takes the
units ns, us, ms, s, m, h and d`. Each part holds its own unit, so `1h30m` is not a literal; write
`1h 30m`. A part may have a fraction, `1.5s`, when it names a whole number of nanoseconds, and a
fraction finer than that, `1.5ns`, is refused rather than rounded. The parts add up to one value,
which must fit a `DURATION`: `106752d` is refused with `it does not fit a DURATION, which holds at
most 106751d 23h 47m 16s 854ms 775us 807ns`. A literal is never negative: `-30s` applies unary
minus to `30s`, so it is the negative duration thirty seconds long, and `-1h 30m` negates the
whole literal. [Duration And Datetime Arithmetic](#duration-and-datetime-arithmetic) describes the
operators a duration takes, and [Durations](schemas-and-codecs.md#durations) the type as a whole.

Text, the CLI and the web console show a duration in the same literal form, its non-zero parts
from days down to nanoseconds: `1h 30m`, `1s 500ms`, `1d 12h`. Zero shows as `0s`, and a duration
below zero shows with a leading `-`, as `-250ms`.

### Operator Precedence

Operators bind in this order, tightest first:

| Level | Operators | Grouping |
| --- | --- | --- |
| 1 | Literals, fields, calls, conversions, `[...]`, `IF ... END`, `CASE ... END`, and parentheses | |
| 2 | Unary `-` and `NOT` | Repeat, the innermost applying first. `- -x` is `-(-x)`. |
| 3 | `*`, `/`, `%` | From the left |
| 4 | `+`, `-` | From the left |
| 5 | `=`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `[NOT] IN (...)`, `[NOT] BETWEEN ... AND ...` | From the left |
| 6 | `AND` | From the left |
| 7 | `OR` | From the left |

`NOT` binds tighter than comparisons, so `NOT input.count > 5` negates `input.count` and is
rejected with `operator Not is not valid for Int64`. Write `NOT (input.count > 5)` or
`input.count <= 5`. The parentheses of a conversion delimit its whole operand, so
`CAST::<STRING>(input.low + input.high)` formats the sum.

Comparisons group from the left like the arithmetic operators, so `a = b = c` compares `a = b` with
`c`, and `a < b < c` is rejected because `a < b` is a `BOOL`. A trailing comma is accepted in the
arguments of a call, the elements of an `IN` set, and the elements of `[...]`.

### Reserved Words

These words are reserved in expressions: `WHERE`, `SET`, `INHERIT`, `ALL`, `EXCEPT`, `LEAK`,
`SENSITIVE`, `INVOKE`, `CAST`, `TRY_CAST`, `PARSE`, `TRY_PARSE`, `JSON_VALUE`, `TRY_JSON_VALUE`, `JSON_EXISTS`, `AND`, `OR`,
`NOT`, `TRUE`, `FALSE`, `NULL`, `IF`, `CASE`, `WHEN`, `THEN`, `ELSE`, `END`, `IN`, `BETWEEN`, `IS`,
`DISTINCT`, `FROM`, and `UDF`. Wherever a keyword could stand, a reserved word reads as that
keyword, so a bare field, a call, or a `SET`, `DEFAULT` or `INHERIT` field named with one is written
between backticks: `` SET `end` = input.end ``. After a field scope such as `input.` and after
`udf::`, no keyword can stand, so the name is written as it is: `input.end`, `left.from` and
`udf::case(input.value)` read without backticks.

Every other word, including a statement keyword such as `to`, `on`, `by`, or `max`, is an ordinary
name wherever an expression writes one: `SET to = input.to` writes a field named `to`.

Inside an expression, a name between backticks may hold any character a name may, such as `-`, `~`,
`.`, or a leading digit, which a bare word cannot: `` input.`user-id` ``. Canonical Plexus, as
`SHOW CREATE` and `nervix-plexus-format` write it, puts a name between backticks exactly where the
name would not read back otherwise. It also quotes a bare field named like an `ALTER` operation
keyword, `ADD`, `DROP`, `ALTER`, `REPLACE`, or `RENAME`, because inside an `ALTER` statement a comma
before such a word begins the next operation.

### Expressions Inside Statements

A statement reads an expression it embeds for as long as the expression can go on, and the
statement's next clause begins where it cannot, so an expression needs no parentheses to end. After
`WHERE input.total > 10`, a `TO`, `MAX TIME`, or correlator `RIGHT FROM` continues no expression,
so it begins the next clause. A word written where an operand, a call, or a field belongs is part of
the expression, whatever keyword it spells: in `DEDUPLICATE ON SCHEMA peak_key SET max = max(input.readings) MAX TIME 10m`
the first `max` is a field, the second a call, and the third begins `MAX TIME`, and a correlator's
left input can test `right(left.name, 2) = right` before its `RIGHT FROM`.

When the expression goes on with a token and then cannot finish, as an `IN (` that is never closed
cannot, the statement is rejected where the expression fails rather than read as a shorter
expression. Inside an `ALTER` statement, a comma followed by a bare operation keyword begins the next
operation, while a comma inside a call's parentheses never does, so
`SET FILTER WHERE concat(input.kind, replace)` holds one expression.

A statement reads the expression it embeds from its own words, with the same lexer and grammar that
read an expression in a web console form, in `nervix-cli subscribe --where`, and through the client
library. Keywords, literals, comments, and spacing therefore mean the same wherever an expression is
written: text one of them accepts reads as the same expression in all of them, and text one of them
rejects all of them reject. A rejected expression is reported at the word of the statement where it
went wrong. When the expression itself cannot finish, the message is the one a web console form shows
for the same text; when a complete expression is followed by a word no clause of the statement
expects, the statement names the clauses it expected there.

## Logical Operators

`AND`, `OR`, and `NOT` take `BOOL` operands and return `BOOL`. They follow three-valued logic, in
which null means an unknown truth value:

| `a` | `b` | `a AND b` | `a OR b` |
| --- | --- | --- | --- |
| `TRUE` | null | null | `TRUE` |
| `FALSE` | null | `FALSE` | null |
| null | null | null | null |

`NOT` of null is null. A `WHERE` selects only the messages whose condition is `TRUE`, so a null
condition drops the message. The result is optional when either operand is, even where the other
operand decides it.

Both operands are evaluated for every message, whatever the first one holds. A failure in the
second operand therefore fails the message even where the first operand already decides the
result: `input.divisor != 0 AND input.total / input.divisor > 10` reports `division_by_zero` for a
message whose divisor is `0`. Guard such an operand with a conditional, which evaluates it only for
the messages that select it:

```plexus,ignore
WHERE CASE WHEN input.divisor = 0 THEN FALSE ELSE input.total / input.divisor > 10 END
```

An operand of another type is rejected: `operator And is not valid for Int64`, or `binary operator
And requires matching operand types, found Int64 and Boolean` for operands of two types.

## Conditional Expressions

Plexus provides three self-delimited conditional forms:

```plexus,ignore
IF <bool-condition> THEN <result> ELSE <result> END

CASE
  WHEN <bool-condition> THEN <result>
  [WHEN <bool-condition> THEN <result> ...]
  [ELSE <result>]
END

CASE <operand>
  WHEN <match-value> THEN <result>
  [WHEN <match-value> THEN <result> ...]
  [ELSE <result>]
END
```

Every form uses first-match-wins ordering. A searched `CASE` or `IF` takes a branch when its
`BOOL` condition is true. A simple `CASE` computes its operand once and uses ordinary equality to
test each match value. A null operand matches `WHEN NULL`. The operand and match values share one
exact scalar type wherever their types are declared. All non-null results must
have the same exact type, which may be any scalar type but not `ARRAY` or `VEC`; implicit casts are
not inserted. An omitted `ELSE` is a typed null and therefore requires an optional destination. An
`IF` always includes `ELSE`. A statement that breaks these rules is rejected with a message such as
`CASE WHEN condition must evaluate to Boolean, found Int64`, `CASE results must have one exact type,
found Int64 and Utf8`, or `CASE result type List(...) is not supported by conditional selection`,
which `IF` reports too.

Conditional values are computed in the columnar batch engine, and every arm is evaluated only for
the messages that select it: a condition is evaluated for the messages no earlier arm answered, and
a result for the messages its condition selected. A function in an arm therefore never reports an
error for a message that selects another arm, so an error in an unselected arm never reaches the
message's [error handling](#errors), and a `CASE` guard shields a function from the messages it
cannot handle.
Context-injected operations such as window aggregates, header reads, and UDFs are invoked for the
selected messages only, and not at all in a batch where no message selects their arm; a whole-batch
failure of such an invocation still fails the batch it was invoked for.

The words `IF`, `CASE`, `WHEN`, `THEN`, `ELSE`, and `END` are [reserved](#reserved-words).

## Comparison And Equality

`=` and `!=` compare scalars and return a required `BOOL`. Two missing values compare equal, and a
missing value and a present value compare unequal. Present operands use their values. Operands with
declared types must have the same exact type. A bare `NULL` can appear on either side.

| Operands | `=` | `!=` |
| --- | --- | --- |
| `NULL` and `NULL` | `TRUE` | `FALSE` |
| `NULL` and `42` in either order | `FALSE` | `TRUE` |
| `42` and `42` | `TRUE` | `FALSE` |
| `42` and `7` | `FALSE` | `TRUE` |

`IS NOT DISTINCT FROM` and `IS DISTINCT FROM` give the same answers as `=` and `!=`, respectively.
A simple `CASE`, `IN`, `NOT IN`, `nullif(a, b)`, and constructed processor keys (deduplicator,
reorderer, and correlator keys) all use this same equality rule. Use the
[array and vector functions](#array-and-vector-functions) to compare elements of `ARRAY` and `VEC`
in expressions; processor keys compare nested `ARRAY` and `VEC` fields recursively by length and
element order, treating two missing optional lists as equal and a missing list as distinct from an
empty list.

Because `=` and `!=` always produce a required `BOOL` even when both operands are `OPTIONAL`, they
can directly populate required boolean fields, filter routes and subscriptions, match `WHEN NULL`
in simple `CASE`, test membership with `NULL`, and inspect processor keys consistently:

```plexus,ignore
-- Route assignment and filter on optional fields (both NULL => TRUE)
SET codes_match = input.delivery_code = input.expected_code,
    code_changed = input.delivery_code != input.expected_code
WHERE input.delivery_code = input.expected_code

-- Simple CASE and membership with NULL
SET bucket = CASE input.tier
  WHEN NULL THEN 'unset'
  WHEN 'gold' THEN 'priority'
  ELSE 'standard'
END,
    is_special = input.tier IN ('gold', NULL)
```

- **Subscriptions.** `CREATE SUBSCRIPTION s TO orders WHERE input.delivery_code = input.expected_code;`
  and `nervix-cli subscribe s orders --where "input.delivery_code = NULL"` use the same truth table,
  so rows where both optional fields are missing pass `=` and rows with a missing code match `= NULL`.
- **Constructed processor keys and state inspection.** A deduplicator key, reorderer key or
  correlator key built from an `OPTIONAL` field treats two typed `NULL`s in that field as equal and
  a `NULL` opposite a present value as unequal. Querying the same keys with
  `SHOW DEDUPLICATOR ... STATE keys WHERE state.coupon = NULL` or
  `SHOW CORRELATOR ... STATE left WHERE correlation_key.coupon = NULL` follows the identical rule.

The ordering comparisons `<`, `<=`, `>`, and `>=` accept two numeric, `STRING`, `DATETIME`, or
`DURATION` operands of the same exact type, or two `DECIMAL` operands of any digits. A shorter
duration orders before a longer one. An ordering comparison with a null operand returns null.

Decimals are the one exception to the exact-type rule of comparisons: `=`, `!=`, `<`, `<=`, `>`,
`>=` and `IS [NOT] DISTINCT FROM` compare two decimals of any digits by their numbers, exactly, so
`19.9` of a `DECIMAL<10, 1>` equals `19.90` of a `DECIMAL<40, 4>`. Both operands must be
decimals. When the comparison contains a written integer or float, the diagnostic suggests
reading its original digits with `PARSE::<DECIMAL<p, s>>('…')`.
See [Decimals](schemas-and-codecs.md#decimals).

- `BYTES` values compare octet by octet. `STRING` values compare by Unicode code point,
  which is also the order of their UTF-8 bytes. String comparison is case-sensitive.
- Floating-point comparisons follow IEEE 754. NaN is unequal to every value, including another
  NaN, so `=` is false, `!=` is true, and every ordering comparison with NaN is false.
  `0.0` and `-0.0` are equal.

`IN`, `BETWEEN`, and `IS [NOT] DISTINCT FROM` bind like the comparison operators and group from the
left with them, so `a = b IN (TRUE)` tests whether `a = b` is in the set. Unary `NOT` binds more
tightly than any comparison, so `NOT x IN (1, 2)` negates `x` before testing it; write
`x NOT IN (1, 2)` or `NOT (x IN (1, 2))` instead. See [Operator Precedence](#operator-precedence).
There is no `IS NULL` operator: test for null with `is_null(x)` and `NOT is_null(x)`.

## Membership And Ranges

`<value> IN (<element>, ...)` tests whether a value equals an element of a written set, and
`<value> NOT IN (<element>, ...)` is its negation. `<value> BETWEEN <low> AND <high>` tests whether a
value lies in an inclusive range, and `<value> NOT BETWEEN <low> AND <high>` is its negation.

```plexus,ignore
input.status IN ('open', 'held')
input.priority NOT IN (1, 2)
input.weight BETWEEN 1.0 AND 50.0
input.observed_at NOT BETWEEN input.window_start AND input.window_end
```

### Sets

A set lists its elements in parentheses, separated by commas. Every element is a constant.
Use a literal, optionally negated with `-` or `NOT`, or convert a literal with a written type.
For example, write `-1` or `PARSE::<DATETIME>('2026-01-01T00:00:00Z')`.
Each element is evaluated once when the statement is validated. A bare `NULL` or a null
produced by a tolerant conversion is a valid member. A failing conversion such as
`CAST::<U8>(300)` refuses the statement. To test a value against other fields, compare it
with `=` and combine the comparisons with `OR`.

The operand may be a bare `NULL` or have any numeric type, `BOOL`, `STRING`, `DATETIME`,
`DURATION`, or `DECIMAL`. The operand and every element with a declared type must share that exact
type, which each number literal in the set takes, as in `input.priority IN (1, 2, NULL)`. A decimal
operand takes decimal elements of any digits, each compared by its number. For example,
`input.price IN (PARSE::<DECIMAL<10, 2>>('19.99'), NULL)` matches 19.99 or a null price.

Membership always returns a required `BOOL`. A value is in the set if it equals any element.
For example, `NULL IN (1, NULL)` is true and `NULL IN (1)` is false. `NOT IN` reverses that answer.
An empty set makes `IN` false and `NOT IN` true for every operand. Repeated elements give the same
result as one occurrence. NaN matches no element, and `0.0` and `-0.0` count as one element.

A set is prepared once for its program rather than for every batch or message. A small set of
numbers, `BOOL`, `DATETIME`, or `DURATION` values is tested by comparing the value with each of its elements,
while a larger set, and every set of `STRING` values, is looked up by key, so a set of thousands of
elements still costs each message one lookup.

### Ranges

`x BETWEEN low AND high` is `x >= low AND x <= high` with `x` computed once, so an operand that fails
reports its error once. The operand and both bounds must have one exact type: any numeric type,
`STRING`, `DATETIME`, or `DURATION`, the types `<` orders, or decimals of any digits, which compare
by their numbers. Both bounds are inclusive, and a range whose low bound is above its high bound
holds no value; the bounds are never swapped.

Nulls follow `AND`: a null operand makes the result null, and a null bound makes it null unless the
comparison with the other bound is false, which makes it false. NaN lies in no range, so `BETWEEN`
is false for a NaN operand or bound and `NOT BETWEEN` is true. `NOT BETWEEN` negates `BETWEEN`; it is
not `x < low OR x > high`, which is false for a NaN operand.

The `AND` that closes a low bound belongs to the range, so `x BETWEEN 1 AND 5 AND y` is
`(x BETWEEN 1 AND 5) AND y`. A bound that is itself a comparison needs parentheses.

## Arithmetic

`+`, `-`, `*`, `/`, and `%` over integers and floats require both operands to have the same exact
numeric type, and the result has that type. Two decimals combine whatever their digits are, into a
decimal whose digits follow from theirs, as [Decimal Arithmetic](#decimal-arithmetic) states. Unary
`-` applies to signed integer, floating-point, and decimal operands and keeps their type; an unsigned
operand is rejected with `operator Neg is not valid for UInt8`. A null operand makes the result null.
A number literal takes the type of the other operand, so `input.count + 1` works over any integer
field. Two fields of different types are rejected with `binary operator Add requires matching
operand types, found UInt32 and Int64`; convert one of them with [`CAST`](#conversions). `+` does not
join text, which [`concat`](#string-functions) does. A `DURATION` and a `DATETIME` take only the
operators [Duration And Datetime Arithmetic](#duration-and-datetime-arithmetic) lists.

Arithmetic is checked. An operation whose result its type cannot hold reports a per-message error
and yields null for that message, instead of wrapping, saturating, or producing NaN or an infinity.
Only that message fails: every other message in the batch is computed as usual, and a message's
result never depends on the other messages in its batch.

Operators and scalar numeric functions accept scalar values. For element-wise list arithmetic,
use the explicit [list arithmetic functions](#list-arithmetic); scalar broadcasting has its own
named functions.

- Integer `+`, `-`, and `*` report an `overflow` error when the exact result does not fit the operand
  type, so `-` over `U8`, `U16`, `U32`, or `U64` operands fails when the right operand is larger.
- Integer `/` truncates toward zero. A zero divisor reports a `division_by_zero` error, and dividing
  the minimum value of a signed type by `-1` reports an `overflow` error.
- Integer `%` returns the remainder with the sign of the dividend. A zero divisor reports a
  `division_by_zero` error. Every other remainder exists, so the remainder of the minimum value of a
  signed type by `-1` is `0`.
- Unary `-` on the minimum value of a signed integer type reports an `overflow` error.
- `F32` and `F64` arithmetic is IEEE 754 arithmetic at the operand's own width, and `%` returns the
  remainder with the sign of the dividend. A result that is NaN or an infinity reports an
  `invalid_argument` error, which includes every division by zero and every operation on NaN. The
  rule applies to the result, so an infinite operand fails only where the result is not finite:
  `1.0 / x` is `0.0` for an infinite `x`. Unary `-` on a float never fails: it changes the sign of
  every value, including zero, NaN, and the infinities.

The error's message names the failure: `integer addition overflowed`, `integer subtraction
overflowed`, `integer multiplication overflowed`, `integer division overflowed`, or `integer
negation overflowed` for an `overflow`; `integer division by zero` or `integer remainder by zero`
for a `division_by_zero`; and `floating-point operation produced a non-finite result` for an
`invalid_argument`.

### Decimal Arithmetic

Two `DECIMAL` values add, subtract, multiply, and divide digit by digit, as on paper, so
`19.99 * 0.0825` is exactly `1.649175`. They may have different digits. The result is a decimal with
digits of its own:

| Operator over `DECIMAL<p1, s1>` and `DECIMAL<p2, s2>` | Digits after the point | Digits in all |
| --- | --- | --- |
| `+`, `-` | the larger of `s1` and `s2` | the digits after the point, plus the larger of `p1 - s1` and `p2 - s2`, plus 1 |
| `*` | `s1 + s2` | `p1 + p2 + 1` |
| `/` | `s1 + 4` | `p1 + s2 + 4` |
| `%` | the larger of `s1` and `s2` | the digits after the point, plus the smaller of `p1 - s1` and `p2 - s2` |

The digits in all stop at 38 when both operands have at most 38, and at 76 when either has more. The
digits after the point of a `/` stop at the same limit. A `*` that needs more of them than the limit
is refused when the statement is created, because Nervix never chooses which digits a product loses:
`operator Mul is not valid for Decimal128(38, 20) and Decimal128(38, 20): the product has 40 digits
after the point, and a result of these operands holds at most 38`. Round and cast an operand to fewer
digits first.

Over a `price` of `DECIMAL<10, 2>` and a `tax_rate` of `DECIMAL<5, 4>`, the product is a
`DECIMAL<16, 6>`. A field with other digits takes it through [`CAST`](#conversions), which never
rounds a decimal: it fails a message whose value would lose a digit. Say how the digits are lost with
[`round` or `round_half_even`](#precision-rounding) first:

```plexus,ignore
SET tax = CAST(round(input.price * input.tax_rate, 2)),
    total = CAST(input.price + input.shipping)
```

- `/` cuts the digits that do not fit, toward zero: over two `DECIMAL<10, 2>` values, `2.00 / 3.00`
  is `0.666666` and `-2.00 / 3.00` is `-0.666666`. For more digits after the point, cast the dividend
  to a decimal that has more of them. `%` has the sign of the dividend. A zero divisor reports a
  `division_by_zero` error.
- A value with more digits than its result holds reports an `overflow` error. That happens only
  where the digits of the result stop at 38 or 76: any other result has room for every value its
  operands can produce. Unary `-` never fails.
- A decimal combines only with a decimal. An integer or a float beside one is refused with `binary
  operator Mul requires matching operand types, found Decimal128(10, 2) and Int64: a DECIMAL combines
  only with a DECIMAL, so convert the other number with CAST::<DECIMAL<p, s>>(...), or write a
  constant as PARSE::<DECIMAL<p, s>>('...')`. Every `I64` fits a `DECIMAL<19, 0>`, so a price times
  a count is `input.price * CAST::<DECIMAL<19, 0>>(input.quantity)`, and a fixed rate is
  `input.price * PARSE::<DECIMAL<5, 4>>('0.0825')`.
- Aggregates and [list arithmetic functions](#list-arithmetic) refuse decimals when the statement is
  created.

The message of an error names the operation and no value: `decimal addition overflowed`, `decimal
subtraction overflowed`, `decimal multiplication overflowed`, or `decimal division overflowed` for an
`overflow`, and `decimal division by zero` or `decimal remainder by zero` for a `division_by_zero`.

### Duration And Datetime Arithmetic

A `DURATION` and a `DATETIME` take these operators, and no others:

| Expression | Result | Meaning |
| --- | --- | --- |
| `DURATION + DURATION`, `DURATION - DURATION` | `DURATION` | The sum or the difference of two durations |
| `-DURATION` | `DURATION` | A duration as long as the operand, pointing the other way |
| `DATETIME + DURATION`, `DURATION + DATETIME` | `DATETIME` | The instant the duration lies after the datetime, or before it when the duration is negative |
| `DATETIME - DURATION` | `DATETIME` | The instant the duration lies before the datetime |
| `DATETIME - DATETIME` | `DURATION` | The duration from the right instant to the left one, negative when the left one is earlier |

`input.finished_at - input.started_at` is how long something took, `input.sent_at + 30s` is thirty
seconds later, and `input.sent_at - 1h 30m` is ninety minutes earlier. A duration is elapsed time,
so `+ 1d` always moves an instant by exactly 24 hours; [`date_add`](#datetime-functions) moves it by
calendar days, months, or years in a time zone instead.

The operands keep their exact types: a duration takes no `*`, `/`, or `%`, two `DATETIME` values do
not add, a `DATETIME` cannot be subtracted from a `DURATION`, and no number combines with either.
Such a statement is rejected when it is applied, with a message that names the operator and the
types it was given, such as `operator Mul is not valid for Duration(Nanosecond) and Int64` for
`input.wait * 2` and `operator Add is not valid for Timestamp(Nanosecond, Some("+00:00"))` for the
sum of two `DATETIME` values. To scale a duration, convert it to a count of units and back, as
`to_duration('nanosecond', duration_floor('nanosecond', input.wait) * 2)` does. A null operand makes
the result null.

The arithmetic is exact to the nanosecond and checked like integer arithmetic. A result its type
cannot hold reports an `overflow` error and yields null for that message, instead of wrapping or
saturating:

- A `DURATION` holds from `-106751d 23h 47m 16s 854ms 775us 808ns` to
  `106751d 23h 47m 16s 854ms 775us 807ns`, so a sum or a difference of durations fails beyond
  either end, with `duration addition result does not fit a DURATION` or `duration subtraction
  result does not fit a DURATION`. Unary `-` fails only for the shortest duration, whose negation
  is one nanosecond longer than the longest, with `duration negation result does not fit a
  DURATION`.
- An instant moved outside the `DATETIME` range fails with `datetime addition result is outside
  the DATETIME range` or `datetime subtraction result is outside the DATETIME range`.
- The difference of two instants more than about 292 years apart does not fit a `DURATION`, and
  fails with `datetime subtraction result does not fit a DURATION`.

An expression whose operands are all literals is computed once, when the statement is applied:
`10s + 5s` is the constant `15s`. A constant whose result its type cannot hold is not computed
ahead, so every message that evaluates it reports the error.

### Durations As Whole Units

Four functions convert between a `DURATION` and a whole number of one unit, each with the
rounding its name states:

| Function | Returns | Notes |
| --- | --- | --- |
| `duration_floor(unit, value)` | `I64` | The whole units in `value`, rounded toward negative infinity |
| `duration_ceil(unit, value)` | `I64` | The whole units in `value`, rounded toward positive infinity |
| `duration_round(unit, value)` | `I64` | The whole units nearest to `value`. A value exactly halfway between two counts rounds away from zero, as [`round`](#numeric-functions) does |
| `to_duration(unit, count)` | `DURATION` | The duration `count` units long, negative when `count` is negative. `count` may be any integer type |

`unit` is a `STRING` literal written in the call: `nanosecond`, `microsecond`, `millisecond`,
`second`, `minute`, `hour`, or `day`, in any letter case, where a day is always 24 hours. A name
must match exactly apart from letter case, so `ms`, `seconds`, and the calendar units `week`,
`month`, `quarter`, and `year` are refused, with a message such as `function 'duration_floor' does
not accept time unit 'week'; expected one of nanosecond, microsecond, millisecond, second, minute,
hour, day`. A unit that is not a literal is refused with `function 'duration_ceil' requires its time
unit to be a STRING literal`, and a `value` that is not a `DURATION` with `function
'duration_round' requires Duration input, found Int64`.

| `value` | `duration_floor('second', value)` | `duration_ceil('second', value)` | `duration_round('second', value)` |
| --- | --- | --- | --- |
| `1m 30s 400ms` | `90` | `91` | `90` |
| `1s 500ms` | `1` | `2` | `2` |
| `-1s 500ms` | `-2` | `-1` | `-2` |
| `-1m 27s 900ms` | `-88` | `-87` | `-88` |

A count of whole units is never longer than the nanoseconds it counts, so `duration_floor`,
`duration_ceil`, and `duration_round` never fail a message. `to_duration` multiplies exactly and
reports an `overflow` error, `to_duration result does not fit a DURATION`, for a count whose
duration is longer than a `DURATION` holds, such as `to_duration('day', 106752)`. A null argument
produces a null result.

```plexus,ignore
SET took = input.finished_at - input.started_at,
    retry_at = input.finished_at + to_duration('millisecond', input.backoff_ms),
    retry_after_seconds = duration_ceil('second', input.backoff),
    took_ms = duration_round('millisecond', input.finished_at - input.started_at),
    deadline = input.sent_at + 30s
```

## Conversions

Use `CAST` to change the type of a value and `PARSE` to read a typed value from text. The
optional `TRY_` forms let a message continue when that conversion fails.

| Function | Accepted source and target types | A value that does not convert |
| --- | --- | --- |
| `CAST` | Any two numeric types, a number and `BOOL` or `DATETIME` in either direction, a number, `BOOL`, or `DATETIME` to `STRING`, and any type to itself | Reports a `cast_failed` message error, such as `CAST number 300 does not fit U8` |
| `TRY_CAST` | Same as `CAST` | Yields a typed null |
| `PARSE` | `STRING` to any numeric type, `BOOL`, or `DATETIME` | Reports a `cast_failed` message error, such as `PARSE text '4x2' is not an integer` |
| `TRY_PARSE` | Same as `PARSE` | Yields a typed null |

The same functions convert [lists](#lists), element by element. Nervix checks the pair of types when
it validates the statement, and [Pairs That Never Convert](#pairs-that-never-convert) lists what it
refuses.

### Where The Type Comes From

You choose the result type of a conversion, and also of `JSON_VALUE` and `TRY_JSON_VALUE`
([JSON Documents](#json-documents)) and of `SUM`, `AVG`, `sum` and `mean`
([Result Types Of Totals](#result-types-of-totals)). One rule settles it for all of them: the
declared field the call fills supplies the type, or you write it after the function's name.

The field supplies the type when the call is the whole value assigned to it, or a whole result of an
`IF` or `CASE` in that position, nested ones included. This applies to route and error-arm
assignments, branch keys, materialized-state defaults, and every other declared assignment.

```plexus,ignore
SET amount = PARSE(input.amount_text),
    level = IF input.valid THEN TRY_CAST(input.level) ELSE NULL END
```

Anywhere else, write the type as `::<TYPE>`: in a filter, a function argument, an operator operand,
an `IN` set, or an emitter's `VALUES`. You can also write it for a whole assignment, where it must
match the field's declared type exactly.

```plexus,ignore
WHERE PARSE::<I64>(input.amount_text) > 100
```

A call that has neither is refused when the statement is applied, with `PARSE needs a result type
here. Write PARSE::<I64>(...) with the intended type`. Every other function has one result type, so
a type written after its name is refused too, with `function 'abs' returns its one result type and
takes no written type`.

Types are case-insensitive. Use the scalar names from [Schemas And Codecs](schemas-and-codecs.md)
or their long spellings, including `INT64`, `FLOAT32`, `BOOLEAN`, and `UTF8`. A list type uses
`VEC<...>` or `ARRAY<..., n>` and spells each level. Completion offers `(` and `::<` after each
function name and the declared types after `::<`. `SHOW CREATE` preserves whether you supplied
a type. Changing a field's type validates its assignments again with the new type.

### Failures And Nulls

A null operand yields a typed null without an error. A failing `CAST` or `PARSE` takes the
[error handling](#errors) of its context. The `TRY_` forms always have an optional result and
suppress only their own conversion failure. They keep the sensitivity of their operand. To assign
their result to a required field, supply a non-null alternative such as
`coalesce(TRY_PARSE::<I64>(input.amount), 0)`.

```plexus,ignore
SET amount = TRY_PARSE(input.amount),
    amount_state = CASE
      WHEN is_null(input.amount) THEN 'missing'
      WHEN is_null(TRY_PARSE::<I64>(input.amount)) THEN 'malformed'
      ELSE 'converted'
    END
```

`TRY_CAST::<STRING>(100 / input.divisor)` still reports `division_by_zero` when the divisor is
zero. In `TRY_CAST::<STRING>(PARSE::<I64>(input.raw))`, invalid integer text fails the message
because `PARSE` owns that failure. In `CAST::<U8>(TRY_PARSE::<I64>(input.raw))`, invalid integer
text gives a null and a valid integer outside the `U8` range fails the message. Each conversion in
a conditional arm runs for the messages that select that arm.

### Scalar Values

Conversions are exact, with two rules for approximate float values. A number converted to `F32`
or `F64` becomes the closest value the type holds. A float cast to `DECIMAL` rounds to the number
of fractional digits the decimal holds. A refused value fails the message or gives `NULL` under a
`TRY_` form. Casting a value to its own type returns it unchanged.

**Converting a value with `CAST`**

| To | Converts | Fails |
| --- | --- | --- |
| An integer type | An integer in range, a whole float or decimal in range, `BOOL` as `0` or `1`, or a `DATETIME` as its count of nanoseconds since `1970-01-01T00:00:00Z` in range | A fraction, NaN, an infinity, or a value out of range |
| `F32`, `F64` | Any number, as the closest value of the type, large integers included; NaN and the infinities unchanged; `BOOL`; a `DATETIME` as its count of nanoseconds | A finite number too large for the type, and a nonzero number so small that the closest value is zero |
| `DECIMAL<p, s>` | An integer or a decimal that fits exactly, or a finite float rounded to the target scale | A decimal with excess nonzero fractional digits, a result outside the target precision, NaN or an infinity |
| `BOOL` | `0` and `1` | Every other number, NaN included |
| `DATETIME` | A whole number of nanoseconds in range | A fraction, NaN, an infinity, a count out of range |
| `STRING` | Every accepted value, written as below | Nothing |

`CAST::<I32>(2.0)` is `2`, and `CAST::<I32>(2.9)` fails: write `floor`, `ceil`, `trunc`, `round` or
`round_half_even` first to choose the whole number. The integer `16777217` as `F32` is `16777216`, the closest `F32`.
The `F64` value `1e300` fails as `F32`, and so does `1e-300`, whose closest `F32` would be zero.
`CAST::<DATETIME>(1.5)` fails, because a `DATETIME` counts whole nanoseconds.

To cast a float to `DECIMAL`, Nervix rounds the float's shortest text that reads back as the same
float. An exact half rounds away from zero. `CAST::<DECIMAL<10, 2>>(1.005)` gives `1.01` and
`CAST::<DECIMAL<10, 2>>(-2.345)` gives `-2.35`. Whole floats keep all the digits in their shortest
text, including values such as `9007199254740991.0`.

**Reading text with `PARSE`.** Surrounding spaces are never ignored, for any type.

| To | Reads | Fails as unreadable | Fails as not fitting |
| --- | --- | --- | --- |
| An integer type | An optional `+` or `-` and decimal digits; `-0` is `0`, also for an unsigned type | Anything else, `2.0`, `1e3` and `1_000` included | A number outside the type's range |
| `F32`, `F64` | A decimal number with an optional sign, fraction and exponent, as the closest value; `NaN`, `inf` and `infinity` in any letter case with an optional sign | Anything else, `1,5` and `0x10` included | A number too large for the type, or nonzero and read as zero, such as `1e400` and `1e-400` |
| `DECIMAL<p, s>` | An optional `+` or `-`, decimal digits and an optional point followed by digits. `19`, `+19.9` and `19.990` read as `19.00`, `19.90` and `19.99` at scale two | Exponents, missing digits on either side of the point, spaces, separators, NaN and infinities | A number outside the target precision or with excess nonzero fractional digits |
| `BOOL` | `true` and `false`, in any letter case | Anything else, `t`, `yes` and `1` included | — |
| `DATETIME` | An RFC 3339 date and time with a UTC offset, with `T` or a space between them, such as `2024-02-29T12:00:00Z` or `2024-02-29 13:00:00+01:00` | Anything else. Read other forms with [`parse_datetime`](#reading-text) | An instant outside the `DATETIME` range |

Casting a number, `BOOL`, or `DATETIME` to `STRING` writes it as follows, and `PARSE` reads each of
these texts back as exactly the same value.

- Integers use decimal digits and Boolean values use `true` or `false`.
- A decimal uses every digit of its declared scale, as in `19.90` or `0.00`.
- A float uses decimal without an exponent, with the fewest digits that read back as the same
  value. `1.0` is written `1`, `1e21` as `1` and 21 zeros, NaN as `NaN`, the infinities as
  `inf` and `-inf`, and negative zero as `-0`.
- A `DATETIME` uses RFC 3339 with a `+00:00` offset. A nonzero fraction has three, six, or nine
  digits, as in `2024-02-29T12:00:00.500+00:00`.

### Conversion Errors

A conversion error has the kind `cast_failed`, and its message names the operation, what went wrong
and the type in its Plexus spelling. Text that cannot be read, a number that does not fit, and a
fraction where a whole number is needed are told apart:

| Failure | Message |
| --- | --- |
| Text that does not read as the type | `PARSE text '4x2' is not an integer`, `PARSE text '1,5' is not a number`, `PARSE text 'yes' is not true or false`, `PARSE text 'yesterday' is not an RFC 3339 date and time` |
| A number the type cannot hold | `PARSE number 300 does not fit U8`, `PARSE number 1e400 does not fit F64`, `CAST number NaN does not fit I32`, `CAST number 5 does not fit BOOL` |
| A fraction where a whole number is needed | `CAST number 2.9 is not a whole number for I32`, `CAST number 1.5 is not a whole number for DATETIME` |
| A fractional digit the decimal target cannot hold exactly | `PARSE number 19.999 would lose a fractional digit for DECIMAL<10, 2>` |
| An instant the type cannot hold | `PARSE instant 2262-04-12T00:00:00Z does not fit DATETIME`, `CAST instant 2024-02-29T12:00:00+00:00 does not fit I32` |

The error shows the value only when the operand is not sensitive. Nervix knows that when it
validates the statement, from every field the operand reads: an operand that reads a sensitive
field, or the result of a `LOOKUP_HASH_MAP`, gives the same message without its value,
such as `PARSE text is not an integer`, and an operand wrapped in `leak_sensitive(...)` shows its
value. A text is shown in single quotes, with a quote, a backslash or a control character escaped,
and cut to its first 64 characters, followed by `…` when it was cut. A number read from text is
shown as the text wrote it, a float operand with the fewest digits that read back as the same
value, and a `DATETIME` operand as `CAST` writes it as `STRING`. Other functions keep their own
messages: the JSON reads, for example, never show the value they read.

A constant element of an `IN` set converts by the same rules when Nervix validates the statement,
and one that can never convert refuses the statement, such as
`IN set element 2 cannot be evaluated: CAST number 300 does not fit U8`. A `TRY_` form there gives
a null element instead.

Write an exact decimal constant as `PARSE::<DECIMAL<10, 2>>('19.99')`. Plexus prepares constant
decimal text with its program, including in filters, assignments, conditional arms and defaults.
Invalid constant text fails at creation under `PARSE` and gives a typed null under `TRY_PARSE`.

### Lists

The same functions convert list elements or change the list container. The result type
must have exactly the operand's nesting depth. If you write a type, spell each level in full.

```plexus,ignore
SET readings = CAST(input.readings),
    recent = TRY_CAST::<ARRAY<F32, 64>>(input.readings),
    counts = PARSE::<VEC<I64>>(input.texts)
```

A list converts level by level, from its outermost container in:

| From | To | Converts |
| --- | --- | --- |
| `ARRAY<..., n>` | `VEC<...>` | Every list |
| `VEC<...>` | `ARRAY<..., n>` | A list of exactly `n` elements |
| `ARRAY<..., n>` | `ARRAY<..., n>` | Every list |
| `VEC<...>` | `VEC<...>` | Every list |

The innermost elements convert by the scalar conversion of their pair of types, with the rules the
tables above give for each value. `PARSE::<VEC<I64>>(input.texts)` reads each string element as an
integer and `CAST::<VEC<I8>>(input.counts)` fails for an integer outside the `I8` range.

A list holds no null element. It therefore fails as a whole when one of its elements does not
convert, or when one of its `VEC`s, at any level, does not hold the length of the `ARRAY` it
becomes. The error names the first defect from the outermost level in, `CAST list of length 2 does
not fit an ARRAY of length 3`, or else the first element that did not convert and why, as a scalar
conversion error does, such as `PARSE list element: text 'x' is not an integer`. As for a scalar,
only that message fails, and a `TRY_` form yields a typed null instead.

A null list converts to a typed null in each form, and an empty `VEC` converts to an empty `VEC`.
A converted list keeps the sensitivity of its operand, and a converted `ARRAY` binds a fixed-shape
inferencer input. `INPUTS { "matrix" DENSE TENSOR<F32>[2, 3] = CAST(input.rows) }` converts a
`VEC<VEC<I64>>` with two rows of three into the declared tensor type.

### Pairs That Never Convert

Nervix refuses a conversion that can never succeed when it validates the statement, with the code
`unsupported_cast` and the error of the first row that applies:

| Conversion | Error |
| --- | --- |
| `PARSE` of a value that is not a `STRING` | `PARSE requires a STRING operand, found Int64. To convert a typed value, use CAST` |
| `BYTES` to another type, or another type to `BYTES` | `BYTES conversions require bytes_from_utf8, bytes_to_utf8, base64 or hex functions` |
| `DURATION` to another type, or another type to `DURATION` | `a DURATION converts to no other type, and no other type converts to a DURATION` |
| `DECIMAL` to or from `BOOL` or `DATETIME` | `DECIMAL cannot convert directly to or from BOOL or DATETIME` |
| `PARSE` with a `STRING` result | `PARSE cannot return STRING` |
| `CAST` of a `STRING` to another type | `to read a Int64 value from STRING, use PARSE` |
| `BOOL` to `DATETIME`, or `DATETIME` to `BOOL` | `BOOL and DATETIME cannot be converted directly` |
| A list to a scalar type, `STRING` included | `an ARRAY or VEC value converts only to an ARRAY or VEC type` |
| A scalar to a list type | `only an ARRAY or VEC value converts to an ARRAY or VEC type` |
| Lists nested to different depths | `an ARRAY or VEC value nested 1 deep converts only to a type nested 1 deep, found one nested 2 deep` |
| `ARRAY`s of different lengths, at any level | `an ARRAY of length 2 never converts to an ARRAY of length 3` |

The scalar pairs are refused as the elements of a list too. The [bytes
functions](#bytes-encodings-and-hashes) convert between `BYTES` and text, and [Durations As Whole
Units](#durations-as-whole-units) describes the functions that convert between a duration and a
count of units.

## Result Types Of Totals

`SUM` and `AVG` over the rows a [window](#window-aggregates) retains, and `sum` and `mean` over the
elements of [one list](#array-and-vector-functions), return the type the author chooses, by the
[rule of the conversions](#where-the-type-comes-from): the field the whole call fills supplies it,
or it is written after the name. Every other aggregate and list function keeps its one result type.

```plexus,ignore
SET total   = SUM(input.small_count),
    average = AVG(input.reading),
    is_busy = SUM::<I64>(input.small_count) > 1000
```

If `total` is an `I64` and `small_count` a `U8`, the total of a busy window passes 255 without
failing: it is added up exactly and returned as an `I64`.

| Function | Of | Returns |
| --- | --- | --- |
| `SUM`, `sum` | an integer type | any integer type |
| `SUM`, `sum` | `F32` or `F64` | `F32` or `F64` |
| `SUM`, `sum` | `DECIMAL<p, s>` | any `DECIMAL<p2, s2>` with `s2 >= s` |
| `AVG`, `mean` | an integer or `DECIMAL` type | any `DECIMAL`, or `F32`, or `F64` |
| `AVG`, `mean` | `F32` or `F64` | `F32` or `F64` |

Any other pair is refused when the statement is applied, and the refusal names the conversion that
gives the type, such as `SUM of F64 values returns F32 or F64, not I64; convert the total with
CAST`, `SUM of DECIMAL<10, 2> values requires a DECIMAL with at least 2 digits after the point, not
DECIMAL<15, 1>`, or `AVG returns F32 or F64, not I64; convert the average with CAST`.

- **Exactness.** An integer or decimal total is added up exactly (widening beyond 256 bits when
  needed so a window total never wraps before it is read or retracts inaccurately on step) and
  checked against its result type when it is read, so only a total that does not fit that type
  fails, with `SUM of the window does not fit ...` in a window and `integer sum overflowed` or
  `decimal sum overflowed` over a list. An `AVG` or `mean` into a `DECIMAL` divides the exact total
  by the count and cuts digits past the target scale toward zero, as `/` cuts them; into `F32` or
  `F64` it returns the closest floating-point value. A floating-point result is the closest value
  of its type, and one that is not finite in it fails. A list's `sum` in its own floating-point
  type adds in that type; across `F32` and `F64` it adds in `F64` and rounds once.
- **Shared structures.** Totals of one argument share one window `sum` structure whatever result
  type each chooses, and a decimal-returning `AVG` shares that same exact `sum` structure; a
  floating-point `AVG` keeps sharing its `moments` structure with the variances and standard
  deviations.
- **Inspection.** `DESCRIBE WINDOW PROCESSOR` lists each `SUM` and `AVG` with the type it settled
  on, such as `SUM::<I64>`, whether or not the author wrote it.

## JSON Documents

A `STRING` value holding a JSON document is read into typed values explicitly. Three forms read it,
each naming a path to one value in the document:

| Form | Result | A document or value that cannot be read |
| --- | --- | --- |
| `JSON_VALUE[::<type>](<document>, '<path>')` | Optional `<type>` | Reports a per-message error that names the defect and yields null for that message, which takes the [error handling](#errors) of its context |
| `TRY_JSON_VALUE[::<type>](<document>, '<path>')` | Optional `<type>` | Yields a typed null, and the message continues without an error |
| `JSON_EXISTS(<document>, '<path>')` | `BOOL`, optional exactly when `<document>` is | Reports a per-message error, as `JSON_VALUE` does |

`<document>` is any `STRING` expression; any other type rejects the statement when it is applied,
with an error such as `JSON_VALUE document must be STRING, found Int64`. A null document yields null
in all three forms and reports nothing. `<path>` is a string literal in single or double quotes,
parsed and checked when the statement is parsed, so a malformed path rejects the statement; see
[Paths](#paths). `JSON_VALUE`, `TRY_JSON_VALUE`, and `JSON_EXISTS` are [reserved](#reserved-words).

`JSON_VALUE` and `TRY_JSON_VALUE` take the `<type>` they read by the [rule of the
conversions](#where-the-type-comes-from): the field the whole read fills supplies it, or it is
written as `::<TYPE>` after the name.

```plexus,ignore
SET customer_id = JSON_VALUE(input.payload, '$.customer.id'),
    tags = JSON_VALUE(input.payload, '$.tags'),
    first_quantity = TRY_JSON_VALUE(input.payload, '$.items[0].qty'),
    has_note = JSON_EXISTS(input.payload, '$.note')
WHERE JSON_VALUE::<I64>(input.payload, '$.customer.id') > 0
```

A value read from a document keeps the document's sensitivity, as every function result does.

### Paths

A path starts with `$`, which names the whole document, followed by any number of steps, at most 64:

| Step | Leads to |
| --- | --- |
| `.name` | The member of an object named `name`, where `name` is ASCII letters, digits, and underscores not starting with a digit |
| `["name"]` | The member of an object with any name, written as a JSON string in double quotes with its escapes, such as `["unit price"]` or `["café"]` |
| `[n]` | The element of an array at the zero-based index `n`, from `0` to `4294967295`, written without leading zeros |

A path holds no whitespace, and has no wildcards, slices, filters, recursive descent, negative
indexes, or single-quoted names. Member names are compared exactly, letter case included, with no
Unicode normalization. Where an object repeats a member name, `JSON_VALUE` reads the last of them,
and `JSON_EXISTS` finds any of them. A path finds no value when an object lacks the member, an array
is shorter than the index, a member step meets an array, an index step meets an object, or a step
leads into a value that is neither: `$.a.b` finds nothing where `a` is a number, a string, JSON
null, or an array, and `$[0]` finds nothing in an object.

A malformed path rejects the statement with `invalid JSON path '<path>':` followed by the defect,
whose byte positions count from zero:

- `a path starts with '$'`
- `expected '.' or '[' at byte <n>`
- `expected a member name of letters, digits and underscores not starting with a digit at byte <n>;
  write any other name as ["name"]`
- `expected an array index or a double-quoted member name at byte <n>`
- `array index at byte <n> is not an integer from 0 to 4294967295 without leading zeros`
- `member name at byte <n> is not a valid JSON string`
- `expected ']' at byte <n>`
- `a path takes at most 64 steps`

A message error writes its path in one form, with `.name` where a name allows it and `["name"]`
otherwise, so `$["plain"]` appears as `$.plain`.

### Declared Types

`<type>`, whether written or the type of the field the read fills, is a scalar type written with the
same spellings as in [Conversions](#conversions), or a `VEC<...>` or `ARRAY<..., n>` of declared
types written as a schema field declares them, nested to any depth, such as `VEC<VEC<I32>>` or
`ARRAY<F32, 2, 3>`, where `ARRAY<F32, 2, 3>` is two arrays of three and every fixed length is from 1
to 2,147,483,647. JSON has no date or byte type, so `DATETIME` and `BYTES`, including as elements,
reject the statement with an error such as
`JSON_VALUE cannot read DATETIME, which no JSON value is; read the text as STRING and convert it
explicitly`; read the text as a `STRING` and convert it with [`PARSE`](#scalar-values) or
[`parse_datetime`](#reading-text) for a `DATETIME`, or with a [bytes
function](#bytes-encodings-and-hashes) for `BYTES`. JSON has no duration either, and no function
reads one from text, so `DURATION`, including as an element, rejects the statement with
`JSON_VALUE cannot read DURATION, which no JSON value is`. A decimal, including a list element,
reads the digits of a JSON number exactly. For example, `JSON_VALUE::<DECIMAL<10, 2>>(input.doc, '$.price')`
reads `1.99e1` as `19.90` and refuses `19.999`. A value is never
converted between kinds: a number is not read as text, and text is not read as a number.

| Declared type | Reads | Fails for |
| --- | --- | --- |
| `BOOL` | `true` and `false` | Every other value |
| `STRING` | A JSON string, with its escapes decoded | Every other value, numbers included |
| An integer type | A JSON number with no fractional part, so `2`, `2.0`, and `2e0` read as `2` | A number with a fractional part, a number outside the type's range, and every value that is not a number |
| `F64` | A JSON number, as the nearest `F64` | Every value that is not a number |
| `DECIMAL<p, s>` | A JSON number whose original digits fit the precision and scale exactly | A number with excess nonzero digits or a value of another kind |
| `F32` | A JSON number, as the nearest `F32` | A number beyond the `F32` range, and every value that is not a number |
| `VEC<type>` | A JSON array of any length, each element read as `type` | Every value that is not an array, and an array holding an element that `type` does not read |
| `ARRAY<type, n>` | A JSON array of exactly `n` elements, each read as `type` | Every value that is not an array of `n` elements, and an array holding an element that `type` does not read |

`VEC` and `ARRAY` elements are never null, so an array holding JSON null fails as any other element
of the wrong kind does. A number written as digits with an optional `-`, and no fraction or
exponent, is read exactly across the whole 64-bit range. Every other number is read as the nearest
`F64` first, and an integer type accepts it when that `F64` is an integer in its range:
`9007199254740993.0` reads as `9007199254740992`, and `1.0000000000000001` reads as `1`. An integer
written as digits beyond the 64-bit range reads as the nearest `F64` too, so it is out of range for
every integer type, except that the negative integers down to `-9223372036854776832` read as the
`F64` `-2^63`, which is the smallest `I64`. A number whose magnitude is beyond the `F64` range, such
as `1e400`, makes the document unreadable. A nonzero number whose nearest value is zero, such as
`1e-400`, or `1e-300` as `F32`, reads as `0`, where a [conversion](#scalar-values) of the same text
fails. `-0` reads as `0` for every type, and `-0.0` reads as `0` for an integer type and as `-0.0`
for `F64`.

### Missing Values, JSON Null, And Failures

What each form yields depends on what the path finds:

| The document | `JSON_VALUE` | `TRY_JSON_VALUE` | `JSON_EXISTS` |
| --- | --- | --- | --- |
| is not valid JSON | Error `cast_failed`: `JSON_VALUE document is not valid JSON` | Null | Error `cast_failed`: `JSON_EXISTS document is not valid JSON` |
| has no value at the path | Null | Null | `FALSE` |
| holds JSON null at the path | Null | Null | `TRUE` |
| holds a value of another kind | Error `cast_failed`, such as `JSON_VALUE found a JSON string at $.count where I64 is declared` | Null | `TRUE` |
| holds a number the type cannot hold | Error `cast_failed`, such as `JSON_VALUE number at $.level does not fit U8` | Null | `TRUE` |
| holds an array of the wrong length for an `ARRAY` | Error `cast_failed`, such as `JSON_VALUE array at $.point has 3 elements where 2 are declared` | Null | `TRUE` |

A number with a fraction where an integer is declared is a value of another kind, reported as
`JSON_VALUE found a fractional JSON number at $.count where I64 is declared`. A defect inside a
collection names the collection with `in` and the innermost declared element type, such as
`JSON_VALUE found JSON null in $.tags where I64 elements are declared` or `JSON_VALUE array in $.p
has 1 elements where 2 are declared`. An error names the path and the declared type but never a
value from the document, so it can be reported for a sensitive document.

`JSON_VALUE` and `TRY_JSON_VALUE` yield null both where the path finds nothing and where it finds
JSON null; `JSON_EXISTS` tells the two apart. Test the forms together to classify a document without
failing the message:

```plexus,ignore
SET amount = TRY_JSON_VALUE(input.payload, '$.amount'),
    amount_state = CASE
      WHEN is_null(input.payload) THEN 'no document'
      WHEN NOT is_null(TRY_JSON_VALUE::<F64>(input.payload, '$.amount')) THEN 'read'
      WHEN NOT is_null(TRY_JSON_VALUE::<STRING>(input.payload, '$.amount')) THEN 'text'
      ELSE 'missing, null, or unreadable'
    END
```

To tell a malformed document from a missing value, route the message through `JSON_EXISTS` or
`JSON_VALUE` and read the error in an `ON EVALUATION ERROR` arm, where the error names the defect.

The result of both forms is optional, so it initializes a required field only through an expression
that is never null, such as `coalesce(TRY_JSON_VALUE::<U32>(input.payload, '$.qty'), 0)`.
`TRY_JSON_VALUE` suppresses only the failures of reading its document: a failure of its document
expression still fails the message.

### Document Limits

A document is read only when it holds at most 16,777,216 bytes and nests objects and arrays at most
128 deep. A larger or deeper document fails `JSON_VALUE` and `JSON_EXISTS` with an
`invalid_argument` error, such as `JSON_VALUE document exceeds 16777216 bytes` or `JSON_VALUE
document nests deeper than 128 levels`, and yields null from `TRY_JSON_VALUE`. A result whose text
or elements do not fit one column, as with [`repeat`](#result-size), reports an `overflow` error such
as `JSON_VALUE result exceeds what one VEC<STRING> column holds`, from `TRY_JSON_VALUE` too, as
`TRY_JSON_VALUE result exceeds ...`, since it is a limit of the batch rather than a defect of the
document. `JSON_EXISTS` builds no text and never reports it.

Reading a document is bounded by these limits. Like every builtin, an extraction runs to completion
for the batch it is evaluating, so stopping a node or a processor takes effect between batches.

### Reading A Document Once

Every extraction a route makes from the same document field reads one parse of each document,
whether the extractions are in one `SET` assignment or several, in `WHERE`, or a mix of
`JSON_VALUE`, `TRY_JSON_VALUE`, and `JSON_EXISTS`, so reading ten fields costs one parse rather than
ten. A document computed by an expression, such as `coalesce(input.payload, '{}')`, shares one
parse among the extractions of one assignment, and is parsed again for each assignment that reads
it. A document is parsed with SIMD instructions that find its structure, chosen at run time from
the ones the node's CPU offers, and each path is then followed and its value written straight into
a typed column of the declared type; no document is held as an untyped value. A document field that
an earlier `SET` assignment rewrites is a new column, whose documents are parsed again.

Inside a conditional arm, an extraction parses only the documents of the messages that select the
arm, and an extraction in the arm does not share its parse with one outside it. A document written
as a literal is parsed once for each batch and shared by every message of it, so a malformed
literal document fails every message that evaluates it.

## Null Handling

| Function | Returns | Notes |
| --- | --- | --- |
| `coalesce(a, b, ...)` | same type as inputs | Returns the first non-null argument, or a typed null when every argument is null. Takes one or more arguments of one exact type, which may be any type, `ARRAY`, `VEC`, and `BYTES` included |
| `is_null(x)` | `BOOL` | True when the input is null. Takes one argument of any type. Never null |
| `nullif(a, b)` | same type as inputs | Returns a typed null when `a = b` and returns `a` when they are unequal. Both arguments have the same exact scalar type |

`coalesce` is optional only when every argument is, so a required last argument makes its result
required: `coalesce(input.nickname, input.name)` initializes a required field when `name` is
required. It evaluates every argument for every message, including the arguments after the first
present one, so a failing later argument fails the message; guard such an argument with a
conditional. There is no `IS NULL` operator and no `is_not_null` function: write `is_null(x)` and
`NOT is_null(x)`. A bare `NULL` is not an argument of any of these functions; see
[Literals](#literals).

## Extrema

| Function | Returns | Notes |
| --- | --- | --- |
| `greatest(a, ...)` | same type as inputs | The largest present argument, or a typed null when every argument is null |
| `least(a, ...)` | same type as inputs | The smallest present argument, or a typed null when every argument is null |
| `clamp(value, low, high)` | same type as inputs | `low` where `value < low`, `high` where `value > high`, and `value` otherwise |

`greatest` and `least` take one or more arguments of one exact scalar type: any numeric type,
`BOOL`, `STRING`, `DATETIME`, `DURATION`, or `BYTES`. They skip null arguments, so their result is required when
any argument is. They order values the way the window `MIN` and `MAX` aggregates do: `BOOL` orders
`false` before `true`, `STRING` orders by Unicode code point, `BYTES` orders octet by octet, and
floating-point values order NaN above every other value and treat both zeros as equal. Among equal
values the earliest argument is returned, so `greatest(-0.0, 0.0)` is `-0.0` and
`greatest(0.0, -0.0)` is `0.0`. Every argument is evaluated, whichever one is returned.

`clamp` takes three arguments of one exact type: any numeric type, `STRING`, `DATETIME`, or
`DURATION`. It compares exactly as `<` and `>` do, so it returns a NaN value unchanged and keeps
`-0.0` inside a range that starts at `0.0`. A null argument produces a null result. A message whose
low bound is above its high bound, or whose floating-point bound is NaN, reports an
`invalid_argument` error, `clamp lower bound is above its upper bound` or `clamp bound is NaN`, and
yields null, so give a route whose bounds can cross an `ON EVALUATION ERROR` arm. A message with a
null argument is never failed.

## Context And Identity

| Function | Returns | Notes |
| --- | --- | --- |
| `leak_sensitive(value)` | same type as input | Removes sensitivity from a value of any type, including every element of an `ARRAY` or `VEC` |
| `now()` | `DATETIME` | The execution-local domain time. Never null |
| `uuid_v4()` | `STRING` | A random UUID, new for every message |
| `uuid_v7()` | `STRING` | A time-ordered UUID built from the execution-local domain time, new for every message. Reports an `overflow` error when that time is before the Unix epoch |

`leak_sensitive` takes exactly one argument and returns it unchanged, optional exactly when the
argument is; it only changes what the statement may do with the value. `now()`, `uuid_v4()`, and
`uuid_v7()` take no arguments and are never sensitive.

`now()` is one snapshot of the domain clock for each unit of work, shared by every expression of
that unit: an ingested group of messages, a batch a processor accepts, and the timer, flush, or
wait release that resumes work. It is logical time in a paced domain, which can be before 1970, and
actual UTC in an unpaced one. See [Domain Clock](domain-clock.md) for how snapshots are taken.

Both UUID functions return the canonical 36-character lowercase form, such as
`0192f2b5-6c1d-7e3a-9f4b-2a7c1e5d8b90`, and every occurrence of a call in an expression returns its
own value. A version 7 UUID encodes its time as milliseconds since `1970-01-01T00:00:00Z` and fills
the remaining 74 bits at random, so UUIDs of different milliseconds order by time, while UUIDs of
one millisecond, such as those of one batch, have no order among themselves. In a paced domain
whose logical time is earlier than the epoch, such as one started with
`START AT '1969-07-20T20:17:00Z'`, `uuid_v7()` reports `uuid_v7 execution time is before the Unix
epoch` for every message that evaluates it until domain time reaches the epoch. It never encodes
another instant instead.

## Header Functions

| Function | Returns | Notes |
| --- | --- | --- |
| `read_header(name)` | optional `STRING` | Ingestor-only. Returns the first value, or `NULL` when absent |
| `read_headers(name)` | `VEC<STRING>` | Ingestor-only. Returns all values in order, or an empty vector when absent. Never null |
| `write_header(name, value)` | nothing | Emitter-only side effect. Valid only as a top-level call in the final `INVOKE` block |

Header names may be dynamic `STRING` expressions, and a name matches exactly, letter case included,
the names the connector recorded. A null name reads as absent. Each ingestor and emitter declares a
[header model](connector-contract.md#header-models): what a repeated name keeps, the order names
travel in, and whether names are recorded in lowercase, as HTTP field names are. Header reads are available on
`HTTP ENDPOINT`, `WEBSOCKETS ENDPOINT`, `WEBSOCKETS CONNECTION`, `HTTP REQUEST`, `KAFKA TOPIC`, `MQTT TOPIC`,
`NATS SUBJECT`, `NATS STREAM`, `PULSAR TOPIC`, `RABBITMQ QUEUE`, and `SQS QUEUE` ingestors, in their `FILTER WHERE` and route
construction, and in an error route's construction for a failure on such an ingestor. Header writes
are available on Kafka, MQTT, NATS, Pulsar, RabbitMQ, and SQS emitters; an HTTP emitter's
statement declares the headers of every request instead. Anywhere else a statement is rejected when
it is validated, with a message such as `function 'read_header' is only available to ingestors
whose connector supports headers`, `REDIS PUBSUB ingestors do not support read_header or
read_headers`, or `HTTP REQUEST emitters do not support write_header`.

`write_header` arguments must be statically non-null. The name is a `STRING`, and the value has an
exact type its emitter's [header model](connector-contract.md#header-models) declares: `STRING` on
every emitter, and on `SQS QUEUE` also `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64` and
`BYTES`, which SQS carries as `Number` and `Binary` attributes. Any other type is refused when the
statement is validated, with a message such as `write_header value must be STRING, found Int64`. A
sensitive argument requires `leak_sensitive(...)`. They are evaluated after payload construction and
route filtering. Calls are staged in source order in a route-local envelope; if any call fails, no
payload or partial header envelope is published. Where the emitter keeps one value per name, a
second call whose name is a string literal equal, as the emitter compares names, to an earlier
literal one is refused when the statement is validated. See
[Header invocations](emitters.md#header-invocations) for each emitter's header model.

## Lookups And UDF Calls

| Call | Returns | Notes |
| --- | --- | --- |
| `LOOKUP_HASH_MAP('<hash_map>', <key>, '<field>')` | the field's type, always optional | The named field of the record whose key equals `<key>` in a [hash map](lookups.md), or null when the key is missing or null or the field is null |
| `udf::<name>(<arg>, ...)` | the UDF's declared result type | A domain-owned [Roto UDF](udfs.md) with 1–8 exactly typed arguments |

The hash-map name and the field are string literals, checked when the statement is applied; a key
expression that fails for any message fails its whole batch. Identical lookups of one program are
answered once. [Where Expressions Run](#where-expressions-run) lists the contexts that accept a
lookup, and [Lookups](lookups.md) describes hash maps and their resource versions.

A UDF call is optional when the UDF declares an `OPTIONAL` result or when a required parameter
receives an optional argument, is sensitive when any argument is, and is deterministic unless the
UDF is declared `VOLATILE`. It never runs for a message whose required argument is null or whose
earlier operation already failed, and yields null for it. See
[Nulls, errors, and volatility](udfs.md#nulls-errors-and-volatility) for its per-message and
whole-batch errors.

## String Functions

String functions count and select characters, meaning Unicode scalar values, rather than bytes or
grapheme clusters. A combining mark counts as a separate character. Positions count from 1. Every
text argument is exactly `STRING`: a `BYTES` value is rejected, so no string function measures,
joins, or searches octets. Convert between the two with the
[bytes functions](#bytes-encodings-and-hashes).

| Function | Returns | Notes |
| --- | --- | --- |
| `lower(text)` | `STRING` | Lowercases with Unicode full case mapping |
| `upper(text)` | `STRING` | Uppercases with Unicode full case mapping |
| `trim(text)` | `STRING` | Removes leading and trailing Unicode whitespace |
| `btrim(text)` | `STRING` | Same as `trim` |
| `ltrim(text)` | `STRING` | Removes leading Unicode whitespace |
| `rtrim(text)` | `STRING` | Removes trailing Unicode whitespace |
| `length(text)` | `I64` | Character count |
| `char_length(text)` | `I64` | Same as `length` |
| `bit_length(text)` | `I64` | Eight times the UTF-8 byte length |
| `octet_length(text)` | `I64` | UTF-8 byte length, read from the Arrow string offsets |
| `ascii(text)` | `I64` | Unicode code point of the first character, or `0` for an empty string |
| `initcap(text)` | `STRING` | Uppercases the first character of each run of letters and digits and lowercases the rest |
| `left(text, count)` | `STRING` | The first `count` characters. A negative `count` removes that many characters from the end |
| `right(text, count)` | `STRING` | The last `count` characters. A negative `count` removes that many characters from the start |
| `substr(text, start)` | `STRING` | Characters from position `start` to the end |
| `substr(text, start, length)` | `STRING` | At most `length` characters from position `start` |
| `substring(text, start)` | `STRING` | Alias for `substr` |
| `substring(text, start, length)` | `STRING` | Alias for `substr` |
| `concat(a, b, ...)` | `STRING` | Joins one or more `STRING` arguments in order. A null argument contributes nothing, so no message's result is null. See the note on its type below |
| `concat_ws(separator, a, ...)` | `STRING` | Joins the non-null values after `separator`, keeping empty strings, with `separator` between them. A null separator makes the result null |
| `repeat(text, count)` | `STRING` | The text repeated `count` times, or an empty string when `count` is at most `0` |
| `replace(text, from, to)` | `STRING` | Replaces every occurrence of `from`, matched as plain text from left to right without overlaps. An empty `from` inserts `to` before every character and at the end |
| `reverse(text)` | `STRING` | Reverses the characters |
| `lpad(text, length, fill)` | `STRING` | Pads on the left with repetitions of `fill` to `length` characters |
| `rpad(text, length, fill)` | `STRING` | Pads on the right with repetitions of `fill` to `length` characters |
| `split_part(text, delimiter, index)` | `STRING` | The part at position `index` |
| `split(text, delimiter)` | `VEC<STRING>` | All parts in order, including empty parts at the ends or between adjacent delimiters |
| `join(parts, separator)` | `STRING` | Joins an `ARRAY<STRING>` or `VEC<STRING>`; null elements contribute nothing |
| `normalize_nfc(text)` | `STRING` | Unicode canonical composition (NFC); does not change case or apply compatibility folding |
| `strpos(text, needle)` | `I64` | Position of the first occurrence of `needle`, `1` for an empty `needle`, or `0` when it does not occur |
| `translate(text, from_chars, to_chars)` | `STRING` | Replaces each character found in `from_chars` with the character at the same position in `to_chars`, and removes a character that has no counterpart. A character that `from_chars` repeats takes its first position, and characters of `to_chars` past the length of `from_chars` are ignored |
| `to_hex(value)` | `STRING` | Lowercase hexadecimal digits without a prefix. Integer input only; a negative value is written as its two's complement at the input's width, so an integer literal, which is `I64`, is written at 64 bits |
| `md5(text)` | `STRING` | The 32 lowercase hexadecimal digits of the MD5 digest of the text's UTF-8 bytes; a non-cryptographic checksum |

`lower`, `upper`, and `initcap` use Unicode case mappings, which never depend on the node's locale.
A mapping can change a value's length: `upper('Grüßen')` is `GRÜSSEN`. A literal, a field, and a
computed value holding the same text always convert to the same result. `initcap` starts a run at
every letter or digit that follows a character that is neither, and maps each character on its
own: a run that starts with `ß` starts with `SS`, no character takes a titlecase form, and a run
may start with a digit, so `initcap('3rd')` is `3rd`.

`count`, `start`, `length`, and `index` may be any integer type and are never narrowed to another:
an unsigned count above the `I64` range reaches past the end of any text, exactly as the largest
`I64` count does. A floating-point count is rejected.

`substr` treats a `start` at or before `1` as the first character and counts `length` from there. A
`start` past the end, or a negative `length`, returns an empty string.

`lpad` and `rpad` shorten text longer than `length` to its first `length` characters, return an
empty string when `length` is at most `0`, and return shorter text unchanged when `fill` is empty.

`split_part` returns an empty string when `index` is at most `0` or past the last part; it never
counts from the end. With an empty `delimiter`, the whole text is part `1`.

`split` uses the same empty-delimiter rule: it returns one part containing the whole text. An
empty input also produces one empty part. `join` on an empty list produces an empty string;
`concat_ws` with no non-null values after the separator does the same. These functions preserve
the written order.

`concat` never yields null for a message, but a call that has an optional argument has an optional
result, so it initializes a required field only through an expression that is never null, such as
`concat(coalesce(input.first, ''), ' ', coalesce(input.last, ''))`. `concat_ws` follows the same
rule.

### Result Size

The values one call produces for a batch share one `STRING` column, which holds at most
2,147,483,647 bytes of text. A function whose result can be longer than its arguments computes how
long each result is before it builds it, and a result that does not fit in what its column has left
reports an `overflow` error and yields null instead of being built:

| Function | Error |
| --- | --- |
| `repeat`, `lpad`, `rpad`, `concat_ws`, `join`, `normalize_nfc` | `<function> result exceeds the text one STRING column holds`, such as `repeat result exceeds the text one STRING column holds` |
| `split` | `split result exceeds 65,536 parts` for a result of more than 65,536 parts, and `split result exceeds the text one STRING column holds` |
| `base64_encode`, `hex_encode` | `<function> result exceeds the bytes one column holds` |

Inside a conditional arm the column holds only the results of the messages that select the arm, so a
message that selects another arm uses none of its text. A call whose arguments are all literals
computes one value that every message in the batch holds, so that value must fit once for each of
them: `repeat('ab', 600000000)` fits a batch of one message but reports the error on every message
of a batch of two. [JSON extraction](#document-limits), [URL](#urls) and [IP address](#ip-addresses-and-networks)
functions, and [`format_datetime`](#writing-values), bound their results in the same column limit.

`concat`, `replace`, `regexp_replace`, `translate`, `lower`, `upper`, and `initcap` build their
column without this check, so no message reports an `overflow` error for them. Keep the text they
produce for one batch within the column limit: for example, a `replace` with an empty `from`
multiplies the length of its text.

## String Predicates

Plain substring matching is exact and case-sensitive, and compares UTF-8 bytes, so it never
normalizes text.

| Function | Returns | Notes |
| --- | --- | --- |
| `contains(text, needle)` | `BOOL` | True when `needle` occurs in `text` |
| `starts_with(text, prefix)` | `BOOL` | True when `text` begins with `prefix` |
| `ends_with(text, suffix)` | `BOOL` | True when `text` ends with `suffix` |
| `contains_any(text, patterns)` | `BOOL` | True when any non-null string in an `ARRAY<STRING>` or `VEC<STRING>` occurs in `text`; an empty set is false and an empty pattern matches every non-null text |
| `like(text, pattern)` | `BOOL` | SQL LIKE: `%` matches zero or more Unicode characters and `_` matches one, newlines included; a backslash makes the character after it literal |
| `ilike(text, pattern)` | `BOOL` | The same wildcard rules with Unicode loose case-insensitive matching |

`like` and `ilike` match the entire text. A trailing backslash is a literal backslash.
`ilike` follows Arrow's Unicode loose matching: it ignores case without expanding characters,
so `ß` does not equal `SS`. For full Unicode case mapping, apply `lower` or `upper` explicitly;
neither matching function normalizes text. Each LIKE pattern is limited to 4,096 bytes of UTF-8
text: a longer pattern reports an `invalid_argument` error, `LIKE pattern exceeds 4 KiB`, on every
message that evaluates it, whatever its text holds.

`contains_any` compares exact case-sensitive text, including combining marks. A set written in the
call as `array(...)`, `vec(...)`, or `[...]` whose elements are all non-null `STRING` constants is
prepared once with the program. Every other set is read for each message, and the distinct sets of
one batch are prepared once each, keeping at most 64 of them for the batch and replacing the one
prepared first when more are read. A set has at most 128 non-null patterns and 65,536 bytes of
combined pattern text; a larger set reports an `invalid_argument` error, `contains_any pattern set
exceeds 128 patterns or 64 KiB`, on each message with a non-null text and set that uses it, even
when the set is a constant.

## Regular Expressions

Regular-expression functions take `STRING` arguments and use Rust regex syntax. A pattern that does
not compile reports a per-message `invalid_argument` error whose message is `invalid regular
expression:` followed by the parser's description of the defect.

A pattern written as a literal, or an expression that compiles to a constant, such as a `CASE` with
constant conditions or `lower`, `upper`, `trim`, or `coalesce` over literals, is compiled once when
the node is activated and reused by every batch. It is still not a configuration error: a constant
pattern that does not compile reports its per-message error only for the messages that evaluate it,
so an invalid pattern in a conditional arm no message selects reports nothing. Any other pattern,
including one built with `concat`, is compiled when a message first uses it and kept in a cache of
the 64 most recently compiled patterns per call, which evicts the pattern compiled longest ago and
keeps the outcome of a pattern that did not compile. A compiled pattern is limited to 10 MiB; a
pattern that compiles past that limit reports a per-message error like any other invalid pattern. A
message whose text, replacement, or group is null yields null without compiling its pattern, so an
invalid pattern reports nothing for it.

| Function | Returns | Notes |
| --- | --- | --- |
| `regexp_like(text, pattern)` | `BOOL` | True when the pattern matches anywhere in the text |
| `regexp_replace(text, pattern, replacement)` | `STRING` | Replaces every match. `$1` and `${name}` in `replacement` insert a capture group, and `$$` inserts `$`. A group that did not participate inserts nothing |
| `regexp_substr(text, pattern)` | optional `STRING` | The first match, or null when the pattern does not match |
| `regexp_extract(text, pattern, group)` | optional `STRING` | Numbered capture from the first leftmost match; group `0` is the complete match, and an absent group or match produces null |

`regexp_extract` accepts any integer type for `group`. A negative index produces null. Regex syntax
uses Unicode classes by default, while POSIX classes such as `[[:alpha:]]` are ASCII only. Matching
is leftmost-first and supports no backreferences or look-around; the engine keeps linear-time
search guarantees rather than enabling backtracking features. In a replacement, a group name runs
as far as letters, digits, and underscores continue, so `$1a` names a group `1a`; write `${1}a` to
follow group 1 with `a`.

`regexp_substr` and `regexp_extract` are null for a message the pattern does not match even when
every argument is required, so assign them to an `OPTIONAL` field or give them a value with
`coalesce`.

The description of an invalid pattern quotes the pattern. A pattern read from a field is part of the
message, so the error message of such a pattern carries its text: validate patterns before they
reach a route whose error records leave the node, or write patterns as literals.

## Bytes, Encodings And Hashes

`BYTES` values hold arbitrary octets, including zero and non UTF-8 bytes. These functions accept
exact types, propagate nulls, and preserve sensitivity. An encoded or hashed sensitive input stays
sensitive; emitting it still requires explicit leakage. They are the only way between `BYTES` and
text: `CAST` and `PARSE` [never convert](#pairs-that-never-convert) `BYTES`.

| Function | Returns | Notes |
| --- | --- | --- |
| `bytes_from_utf8(text)` | `BYTES` | The exact UTF-8 bytes of a `STRING`, with no terminator or normalization |
| `bytes_to_utf8(bytes)` | `STRING` | Decodes UTF-8; invalid sequences fail that message |
| `base64_encode(bytes)` | `STRING` | RFC 4648 standard alphabet with required `=` padding |
| `base64_decode(text)` | `BYTES` | Accepts canonical padded standard base64; the URL-safe alphabet, missing or extra padding, nonzero trailing bits, and whitespace fail that message |
| `hex_encode(bytes)` | `STRING` | Two lowercase hexadecimal digits per byte, without a prefix |
| `hex_decode(text)` | `BYTES` | Accepts hexadecimal pairs in either letter case, mixed in one value; odd length or any other character fails that message |
| `sha256(bytes)` | `BYTES` | The 32 raw SHA-256 digest bytes |
| `xxh3_64(bytes)` | `U64` | Stable XXH3 64-bit hash with seed zero |

An empty input encodes and decodes to an empty output. `md5` reads `STRING` text and returns
hexadecimal text, while `sha256` reads `BYTES` and returns raw bytes: hash text with
`sha256(bytes_from_utf8(input.text))` and write the digest with `hex_encode`.
Nervix obtains SHA-256 from AWS-LC through its [cryptography
boundary](cryptography.md#the-boundary). `md5` is only a non-cryptographic checksum; use `sha256`
where collision resistance matters.

`xxh3_64` hashes the input octets in their given order and returns the algorithm's unsigned 64-bit
number. The value is independent of host byte order and stays the same across nodes and restarts.
It is a noncryptographic hash, so use `sha256` where collision resistance matters. The
[cryptography register](cryptography.md#classification-register) records both functions'
non-security purposes.

A decoding failure reports a `cast_failed` error: `bytes_to_utf8 input is not valid UTF-8`,
`base64_decode input is not valid encoded bytes`, or `hex_decode input is not valid encoded bytes`.
Like every message error, it names the failed function without exposing its input.

## IP Addresses And Networks

An IP address is a `BYTES` value in network byte order: four octets for an IPv4 address and sixteen
for an IPv6 address, so its length is its family. `ip_from_string` and `is_ip_address` read an
address from text, `ip_in_network` reads its network from text, and every other address function
reads the octets as one 32-bit or 128-bit number. Parse an address once into a `BYTES` field and
mask and test that field, so each further test costs no second parse: `ip_from_string` can fail, so
two calls of it are two parses even in one expression. A function over an address that is not a
constant reports its own errors and is evaluated at each occurrence.

| Function | Returns | Notes |
| --- | --- | --- |
| `ip_from_string(text)` | `BYTES` | The address `text` writes: 4 octets for IPv4 and 16 for IPv6 |
| `ip_to_string(address)` | `STRING` | The address in its canonical text form |
| `ip_family(address)` | `I64` | `4` for an IPv4 address and `6` for an IPv6 address |
| `ip_trunc(address, prefix_length)` | `BYTES` | The address with every bit after its first `prefix_length` bits cleared: the first address of the network of that length that holds it. `prefix_length` may be any integer type |
| `ip_in_network(address, network)` | `BOOL` | True when `address` lies in `network`, a `STRING` in CIDR notation such as `'10.0.0.0/8'` |
| `ip_unmap(address)` | `BYTES` | The IPv4 address an IPv4-mapped IPv6 address carries, and every other address unchanged |
| `is_ip_address(text)` | `BOOL` | True when `ip_from_string` reads an address from `text`. Never fails |

`ip_from_string` reads an IPv4 address as four decimal numbers from `0` to `255` separated by dots,
each without leading zeros, so `010.0.0.1` is rejected rather than read as octal. It reads an IPv6
address in the text forms of RFC 4291: eight groups of one to four hexadecimal digits in either
letter case, `::` in place of one run of zero groups, and optionally the last two groups written as
an IPv4 address, as in `::ffff:192.0.2.1`. The text is the address alone: surrounding whitespace,
brackets, a port, a prefix length, and an IPv6 zone index such as `%eth0` are rejected. No function
resolves a name, so `ip_from_string('localhost')` fails like any other text that is not an address.

`ip_to_string` writes an IPv4 address in dotted decimal and an IPv6 address in the canonical form of
RFC 5952: lowercase hexadecimal groups without leading zeros, with the longest run of two or more
zero groups, or the first of two equally long runs, written as `::`. An IPv4-mapped address is
written with its IPv4 address in dotted decimal.
`ip_to_string(ip_from_string('2001:DB8:0:0:0:0:0:1'))` is `2001:db8::1`, and
`ip_to_string(ip_from_string('::FFFF:C000:201'))` is `::ffff:192.0.2.1`. A `BYTES` address renders
as base64 in subscriptions and JSON payloads, so write it with `ip_to_string` to show it as text.

A network is written as an address, `/`, and a prefix length in decimal without leading zeros: `0`
to `32` for an IPv4 network and `0` to `128` for an IPv6 network. The address may set no bit after
the prefix, so `'10.0.0.1/8'` is rejected rather than read as `'10.0.0.0/8'`. `'0.0.0.0/0'` holds
every IPv4 address and `'::/0'` every IPv6 address. A network written as a literal, or an expression
that compiles to a constant as a [constant pattern](#regular-expressions) does, is read once when the
statement is applied, and one that does not read rejects the statement with a message that names its
defect, such as `function 'ip_in_network' network '10.0.0.1/8' has host bits set past its prefix
length`. Any other network, including one built with `concat`, is read for each message, a message
whose network is the text last read reuses that reading, and a network that does not read fails
its message.

Each address has exactly one family, and no function converts between families unless it says so:

- `ip_in_network` is false for an address of the other family than its network, so no IPv6 address
  lies in an IPv4 network.
- `ip_from_string('::ffff:10.0.0.1')` is a 16-octet IPv6 address, the IPv4-mapped form of
  `10.0.0.1` that dual-stack sockets report for IPv4 clients. It does not lie in `'10.0.0.0/8'`, and
  `ip_unmap` of it does. Test `ip_in_network(ip_unmap(address), '10.0.0.0/8')` to treat such
  clients as IPv4.
- `ip_unmap` converts only IPv4-mapped addresses, the `::ffff:0:0/96` range. An IPv4-compatible
  address such as `::a09:807`, and every other IPv6 or IPv4 address, is returned unchanged.
- A prefix length counts bits at the address's own width, so `ip_trunc(address, 24)` keeps the first
  24 of the 32 bits of an IPv4 address and the first 24 of the 128 bits of an IPv6 address. Where
  both families occur, choose the length by family:
  `ip_trunc(address, IF ip_family(address) = 4 THEN 24 ELSE 48 END)`.

A null argument produces a null result. Otherwise a function fails only the messages it cannot
answer:

| Function | Fails when | Error |
| --- | --- | --- |
| `ip_from_string` | `text` is not an address in the forms above | `cast_failed`: `ip_from_string input is not an IPv4 or IPv6 address` |
| `ip_to_string`, `ip_family`, `ip_trunc`, `ip_in_network`, `ip_unmap` | `address` is neither 4 nor 16 octets long | `invalid_argument`, such as `ip_family input is not a 4 or 16 byte IP address` |
| `ip_trunc` | `prefix_length` is negative or longer than the address | `invalid_argument`, such as `ip_trunc prefix length must be 0 to 32 for an IPv4 address` |
| `ip_in_network` | A network that is not a constant does not read | `invalid_argument`: `ip_in_network network` followed by the defect: `is not written as address/prefix`, `address is not an IPv4 or IPv6 address`, `prefix length is not a decimal number without leading zeros`, `prefix length must be 0 to 32 for an IPv4 network`, or `has host bits set past its prefix length` |
| `ip_from_string`, `ip_trunc`, `ip_to_string` | The result does not fit in what its column has left, as in [Result Size](#result-size) | `overflow`, such as `ip_from_string result exceeds the bytes one column holds` or `ip_to_string result exceeds the text one STRING column holds` |

`ip_trunc` checks its `prefix_length` first, so a null prefix length yields null whatever the
address holds. An address function over a literal, such as `ip_from_string('192.0.2.300')`, is
computed once for each batch, so a literal that does not read fails every message that evaluates
it rather than the statement. A statement that passes an argument of another type is rejected, such
as `function 'ip_in_network' requires BYTES input, found Utf8`.

To route malformed text explicitly instead of failing the message, test it first:
`CASE WHEN is_ip_address(input.client) THEN ip_from_string(input.client) END` reads only the
messages that hold an address and is null for the others. Address functions keep the sensitivity
of their arguments, so whether a sensitive address lies in a network is sensitive.

```plexus,ignore
SET client = ip_from_string(input.client_ip),
    client_subnet = ip_to_string(ip_trunc(output.client, IF ip_family(output.client) = 4 THEN 24 ELSE 48 END)),
    internal = ip_in_network(ip_unmap(output.client), '10.0.0.0/8')
WHERE NOT output.internal
```

## URLs

URL functions read their `STRING` argument as an absolute URL under the WHATWG URL Standard, the
rules web browsers apply, through the Rust `url` crate. They compute only from the text: none
fetches a URL, resolves a host, or consults the public suffix list.

| Function | Returns | Notes |
| --- | --- | --- |
| `url_scheme(url)` | `STRING` | The scheme, lowercased, without its `:` |
| `url_host(url)` | optional `STRING` | The host, or null when the URL has none |
| `url_port(url)` | optional `I64` | The port, the scheme's default port when the URL names none, or null when it has neither |
| `url_path(url)` | `STRING` | The path, percent-encoded |
| `url_query(url)` | optional `STRING` | The query without its `?`, percent-encoded, or null when the URL has no `?` |
| `url_fragment(url)` | optional `STRING` | The fragment without its `#`, percent-encoded, or null when the URL has no `#` |
| `url_query_value(url, name)` | optional `STRING` | The decoded value of the first query parameter named `name`, or null when there is none |
| `url_query_values(url, name)` | `VEC<STRING>` | The decoded values of every query parameter named `name`, in query order, or an empty vector when there is none |
| `url_decode(text)` | `STRING` | `text` with every percent escape decoded |
| `is_url(text)` | `BOOL` | True when the other URL functions read `text` as a URL. Never fails |

A URL is read and normalized as the URL Standard specifies:

- Leading and trailing spaces and control characters are removed, and so are tabs and newlines
  anywhere in the text.
- The scheme is lowercased. For the schemes `http`, `https`, `ws`, `wss`, `ftp`, and `file`, the
  host is lowercased and an internationalized domain name is written in its ASCII form, so the host
  of `http://Bücher.example/` is `xn--bcher-kva.example`. An IPv4 host is written in dotted
  decimal, including the forms browsers accept, so the host of `http://0x7f.1/` is `127.0.0.1`.
- An IPv6 host is written as the URL Standard writes it, lowercase, compressed, and never in dotted
  decimal, and `url_host` returns it without its brackets: the host of `http://[::FFFF:192.0.2.1]/`
  is `::ffff:c000:201`, which `ip_from_string` reads.
- `.` and `..` path segments are resolved, and a space or any other character a path cannot hold is
  percent-encoded: `url_path('https://example.com/a/./b/../c d')` is `/a/c%20d`. The path of a URL
  of those six schemes starts with `/`.
- A port equal to the scheme's default is removed, so `url_port` answers `80` for
  `http://example.com:80/` as for `http://example.com/`. The defaults are `80` for `http` and `ws`,
  `443` for `https` and `wss`, and `21` for `ftp`. A URL of any other scheme that names no port has
  a null port.
- Other schemes have no default port and may have no host: the path of `mailto:ops@example.com` is
  `ops@example.com`, and its host is null. Their hosts are kept as written, letter case included,
  without the ASCII form of an internationalized name.

A component the URL lacks is null: the host of a `mailto:` or `urn:` URL and of a `file:` URL with
an empty host, the query of a URL without `?`, and the fragment of a URL without `#`. A URL that ends
in `?` or `#` has an empty query or fragment rather than a null one.

The query is read as `application/x-www-form-urlencoded` parameters. It is split at every `&`, an
empty parameter is skipped, and each parameter is split at its first `=` into a name and a value; a
parameter without `=` has an empty value. Names and values are percent-decoded with `+` read as a
space, so the query `q=hello+world%21&tag=x&tag=y%26z` has the value `hello world!` for `q` and the
values `x` and `y&z` for `tag`. A parameter matches when its decoded name equals `name` exactly,
letter case included. A parameter whose name does not decode matches no name. `url_query_value`
reads only the first matching parameter, so only its value must decode, while `url_query_values`
fails the message when any matching value does not decode.

`url_decode` replaces each `%` followed by two hexadecimal digits of either case with the octet they
name, and keeps every other character as it is, `+` included, so `url_decode(url_path(input.url))`
is the readable path. Rather than guess, it fails a message whose text has a `%` not followed by two
hexadecimal digits, or whose decoded octets are not UTF-8.

A null argument produces a null result. Otherwise a function fails only the messages it cannot
answer:

| Function | Fails when | Error |
| --- | --- | --- |
| Every URL function except `url_decode` and `is_url` | `url` is not an absolute URL | `cast_failed`, naming the function and the URL Standard's reason, such as `url_host input is not an absolute URL: relative URL without a base`; other reasons include `empty host`, `invalid port number`, `invalid IPv4 address`, `invalid IPv6 address`, `invalid domain character`, and `invalid international domain name`, which a space in the host of an `http` URL reports |
| `url_query_value`, `url_query_values` | The value of a matching parameter is not percent-encoded UTF-8 | `cast_failed`, such as `url_query_value input is not valid percent-encoded UTF-8` |
| `url_decode` | `text` is not percent-encoded UTF-8 | `cast_failed`: `url_decode input is not valid percent-encoded UTF-8` |
| Every URL function except `url_port` and `is_url` | The result does not fit in what its column has left | `overflow`, such as `url_path result exceeds the text one STRING column holds` or `url_query_values result exceeds what one VEC<STRING> column holds` |

A relative reference, such as the request target `/search?q=x` of an HTTP request line, is not an
absolute URL. Prefix it with a base explicitly:
`url_query_value(concat('http://localhost', input.target), 'q')`. To route text that may not be a
URL, test it first: `CASE WHEN is_url(input.referrer) THEN url_host(input.referrer) END` is null for
the messages whose referrer is not a URL.

Each call reads its own URL, so `url_host(input.url)` and `url_path(input.url)` each parse it, while
a URL that every message shares, such as a literal, is read once per batch, and `url_query_value`
and `url_query_values` reuse one reading while consecutive messages hold the same URL. `is_url`
over a constant is answered when the statement is applied. Percent-encoding and ASCII domain names
can make a component longer than the text it came from, and like the results of `repeat`, a
component that does not fit in what its `STRING` column has left reports an `overflow` error. URL
functions keep the sensitivity of their arguments, so the host of a sensitive URL is sensitive.

```plexus,ignore
SET scheme = url_scheme(input.referrer),
    referrer_host = url_host(input.referrer),
    campaign = url_query_value(input.referrer, 'utm_campaign'),
    tags = url_query_values(input.referrer, 'tag'),
    landing_path = url_decode(url_path(input.referrer))
```

## Numeric Functions

Numeric functions accept every integer, floating-point, and `DECIMAL` type unless a description below
narrows it. A function that returns `F64` reads an integer argument as the nearest `F64`, which is
exact for every type up to 32 bits and rounds `I64` and `U64` values beyond 2^53. It reads a decimal
as the nearest `F64` too, and an `F32` argument exactly, so its result follows the `F32`'s stored
value. `atan2`, `log(base, x)`, and `pow` take two
arguments that may have different numeric types, and always return `F64`: `pow(-8, 3)` is the `F64`
`-512.0`. A floating-point result that is not finite, such as `sqrt(-1.0)`, `ln(0.0)`, or
`exp(1000.0)`, reports a per-message `invalid_argument` error and yields null instead of producing
NaN or an infinity. The error names the function by its canonical name, such as `pow produced a
non-finite result` for a call written `power(...)`.

| Function | Returns | Notes |
| --- | --- | --- |
| `abs(x)` | same numeric type as input | The absolute value. An unsigned value is returned unchanged, and `abs(-0.0)` is `0.0`. The minimum value of a signed integer type has none and reports an overflow |
| `acos(x)` | `F64` | Arc cosine in radians |
| `asin(x)` | `F64` | Arc sine in radians |
| `atan(x)` | `F64` | Arc tangent in radians |
| `atan2(y, x)` | `F64` | The angle in radians, from `-π` to `π`, of the point `(x, y)`. The signs of both arguments select the quadrant, so `atan2(0.0, -1.0)` is `π`. `y` comes first, and the two arguments may have different numeric types |
| `ceil(x)` | same numeric type as input | Rounds up. Integer input is returned unchanged |
| `ceiling(x)` | same numeric type as input | Alias for `ceil` |
| `cos(x)` | `F64` | Cosine of an angle in radians |
| `degrees(x)` | `F64` | Converts an angle from radians to degrees |
| `exp(x)` | `F64` | `e` raised to `x` |
| `floor(x)` | same numeric type as input | Rounds down. Integer input is returned unchanged |
| `ln(x)` | `F64` | Natural logarithm |
| `log(x)` | `F64` | Base-10 logarithm |
| `log(base, x)` | `F64` | Logarithm with explicit base |
| `log2(x)` | `F64` | Base-2 logarithm |
| `pow(x, y)` | `F64` | `x` raised to `y` |
| `power(x, y)` | `F64` | Alias for `pow` |
| `radians(x)` | `F64` | Converts an angle from degrees to radians |
| `round(x)` | same numeric type as input | Rounds to the nearest integer, with halves rounded away from zero. Integer input is returned unchanged |
| `round(x, digits)` | same numeric type as `x` | Rounds to `digits` decimal places, or for a negative `digits` to a multiple of `10^-digits`. See [Precision Rounding](#precision-rounding) |
| `round_half_even(x)` | same numeric type as input | Rounds to the nearest integer, with a half rounded to the even one, so `2.5` becomes `2` and `3.5` becomes `4`. Integer input is returned unchanged |
| `round_half_even(x, digits)` | same numeric type as `x` | Rounds as `round(x, digits)` does, with a half rounded to the neighbour whose last digit is even. See [Precision Rounding](#precision-rounding) |
| `sign(x)` | same numeric type as input | `-1` for a negative value, `1` for a positive one, and `0` for zero, so an unsigned value has the sign `0` or `1`. A float zero keeps its sign, an infinity has the sign `-1.0` or `1.0`, and NaN has no sign and reports an error |
| `sin(x)` | `F64` | Sine of an angle in radians |
| `sqrt(x)` | `F64` | Square root |
| `tan(x)` | `F64` | Tangent of an angle in radians |
| `trunc(x)` | same numeric type as input | Rounds toward zero. Integer input is returned unchanged |

`abs`, `ceil`, `floor`, `round`, `round_half_even`, `sign`, `sqrt`, and `trunc` are exact: each
returns the correctly rounded result, which is the same on every node. Rounding keeps the sign of a
zero float, so `ceil(-0.4)`, `round(-0.4)`, and `trunc(-0.5)` are `-0.0`, and `sqrt(-0.0)` is `-0.0`
without an error. `radians` and `degrees` multiply by the `F64` nearest to `π/180` and to `180/π`, so their
result is the same on every node and within two units in the last place of the exact conversion.

`acos`, `asin`, `atan`, `atan2`, `cos`, `exp`, `ln`, `log(x)`, `log2`, `pow`, `sin`, and `tan`
evaluate in IEEE 754 double precision through the C math library of the platform a node runs on,
which is glibc for the published Linux builds. Their precision is that library's: Nervix states no
bound of its own, and a node with another C library, another version of it, or a CPU for which the
library selects another implementation can differ in the last places. `log(base, x)` computes
`ln(x) / ln(base)`, so it carries the rounding of two logarithms and a division, which exceeds two
units in the last place for some arguments.

Over a decimal, the functions that return the type of their argument keep all its digits, those after
the point included: over a `DECIMAL<5, 2>`, `floor(-1.25)` is `-2.00`, `round(1.25)` is `1.00`, and
`sign(-1.25)` is `-1.00`. A result with more digits than the type holds reports an `overflow` error.
`ceil(999.99)` over a `DECIMAL<5, 2>` would be `1000.00` and fails with `decimal ceil overflowed`, and
`sign` of a value other than zero fails where the type has no digit before the point, as
`DECIMAL<4, 4>` has none.

A function reports an error exactly where its result is not a finite value of its type. For finite
arguments other than decimals, that is:

| Function | Arguments that report an error |
| --- | --- |
| `abs`, `ceil`, `floor`, `round(x)`, `round_half_even(x)`, `sign`, `trunc` | None. `abs` over the minimum value of a signed integer type reports an `overflow` error |
| `round(x, digits)`, `round_half_even(x, digits)` | A negative `digits` whose rounded multiple exceeds the range of `x`'s type. A float reports an `invalid_argument` error and an integer an `overflow` error |
| `sqrt(x)` | `x < 0` |
| `ln(x)`, `log(x)`, `log2(x)` | `x <= 0` |
| `log(base, x)` | `x <= 0`, `base < 0`, and `base = 1`. A `base` of `0.0` or `-0.0` gives `0.0` or `-0.0`, since `ln(0)` is an infinity |
| `acos(x)`, `asin(x)` | `x < -1` and `x > 1` |
| `exp(x)` | `x` above about `709.78`, where the result overflows. A result too small to represent is `0.0` |
| `degrees(x)` | `x` beyond about `±3.14e306`, where the result overflows |
| `pow(x, y)` | A result that overflows, `x < 0` with a `y` that is not an integer, and `x = 0` with `y < 0` |
| `atan(x)`, `atan2(y, x)`, `cos(x)`, `radians(x)`, `sin(x)`, `tan(x)` | None |

A NaN or infinite argument reports an error unless a finite result is defined for it, as IEEE 754
defines, for example, for `atan` of an infinity, `atan2` of any arguments that are not NaN, `exp` of
negative infinity, `log(base, x)` with an infinite `base` and a finite positive `x`, and these
`pow` cases: `pow(1, y)` is `1` for every `y`, NaN included; `pow(x, 0)` and `pow(x, -0.0)` are
`1`; `pow(-1, ±inf)` is `1`; `pow(x, -inf)` is `0` where `|x| > 1` and `pow(x, inf)` is `0` where
`|x| < 1`; and `pow(±inf, y)` is a zero for a negative `y`. `sign` of an infinity is also defined.
`abs`, `ceil`, `floor`, `round`, `round_half_even`, and `trunc` report an `invalid_argument` error for
a NaN or infinite argument, such as `floating-point absolute value produced a non-finite result` or
`round produced a non-finite result`.

## Precision Rounding

`round(x, digits)` and `round_half_even(x, digits)` take any integer type for `digits`, independently
of the numeric type of `x`, and return `x`'s type. A positive `digits` counts decimal places after
the point, `0` rounds to the nearest integer as the call without `digits` does, and a negative
`digits` rounds to a multiple of a power of ten: `round(1260, -2)` is `1300`. Every count is accepted.
When `10^-digits` is finer than the smallest step between values of `x`'s type near `x`, the result is
`x` itself, and when `x` is less than half of `10^-digits` in magnitude, the result is zero.

The two differ only where `x` lies exactly halfway between two results. `round` takes the one farther
from zero. `round_half_even` takes the one whose last digit is even, so that over many amounts the
halves that go up balance the halves that go down, which accountants call banker's rounding:

| `x` of `DECIMAL<4, 3>` | `round(x, 2)` | `round_half_even(x, 2)` |
| --- | --- | --- |
| `2.345` | `2.350` | `2.340` |
| `2.335` | `2.340` | `2.340` |
| `-2.345` | `-2.350` | `-2.340` |
| `2.346` | `2.350` | `2.350` |

A decimal is rounded exactly and keeps its digits, so the ones after the rounded place become zero and
a `digits` at or beyond its scale returns it unchanged. A result with more digits than the type holds
reports an `overflow` error: `round(999.95, 1)` over a `DECIMAL<5, 2>` would be `1000.00`, and fails
with `decimal round overflowed`.

A float is rounded exactly. The result is the value of `x`'s type nearest to the stored value of `x`
rounded to `digits` decimal places, so it is the same on every node. The stored value of a decimal
literal is the nearest binary float, which can lie on either side of a decimal tie:

- `round(0.125, 2)` is `0.13` and `round_half_even(0.125, 2)` is `0.12`, because `0.125` is stored
  exactly and is a tie.
- `round(2.675, 2)` and `round_half_even(2.675, 2)` are `2.67`, because the `F64` nearest to `2.675`
  is slightly below it.
- An `F32` rounds its own stored value: the `F32` nearest to `0.15` is slightly above `0.15`, so
  `round(x, 1)` of that `F32` is `0.2`.
- At a power of two the adjacent float toward zero can be closer than the adjacent float away
  from zero. For the `F64` value `5.0321474762477604e-234`, rounding to 249 places returns the
  adjacent value toward zero, `5.03214747624776e-234`.

A float result that is zero keeps the sign of `x`, as `round(-0.004, 2)` is `-0.0`. Rounding to a
multiple of a power of ten can exceed the largest finite value, as `round(1.7976931348623157e308,
-308)` does, and reports an `invalid_argument` error.

An integer has no decimal places, so a `digits` of `0` or more returns it unchanged. A negative
`digits` rounds it to a multiple of `10^-digits`, and a multiple that does not fit its type reports
an `overflow` error: `round(x, -1)` over the `I32` value `2147483647` would be `2147483650`. A half is
settled as for any other number: `round(1250, -2)` is `1300` and `round_half_even(1250, -2)` is `1200`.

## Floating-Point Classification

Classification functions take an `F32` or `F64` argument. An integer or decimal argument is rejected
when the statement is applied, since none is NaN or infinite. A null argument produces a null result,
and no value makes them fail.

| Function | Returns | Notes |
| --- | --- | --- |
| `is_nan(x)` | `BOOL` | True for NaN, whatever its sign or payload |
| `is_finite(x)` | `BOOL` | True for every value that is neither NaN nor an infinity, including both zeros |
| `is_infinite(x)` | `BOOL` | True for positive and negative infinity |

A decoded float or a cast from `STRING` can hold NaN or an infinity, so a route can test for them
before calling a function that would report an error: `IF is_finite(input.reading) THEN
sqrt(abs(input.reading)) ELSE 0.0 END`.

## Bitwise Functions

Bitwise functions take integer arguments and read each value as its two's complement bits at the
width of its type, so `bitwise_not` over the `U8` value `0` is `255` and over the `I8` value `0` is
`-1`. A null argument produces a null result.

| Function | Returns | Notes |
| --- | --- | --- |
| `bitwise_and(a, b)` | same integer type as inputs | Both arguments must have the same integer type |
| `bitwise_or(a, b)` | same integer type as inputs | Both arguments must have the same integer type |
| `bitwise_xor(a, b)` | same integer type as inputs | Both arguments must have the same integer type |
| `bitwise_not(a)` | same integer type as input | Inverts every bit |
| `bit_count(a)` | `I64` | The number of set bits. A negative value counts its sign bits, so `bit_count` of the `I64` value `-1` is `64` |
| `shift_left(value, count)` | same integer type as `value` | `value` multiplied by `2^count` |
| `shift_right(value, count)` | same integer type as `value` | `value` divided by `2^count`, rounded toward negative infinity |

`bitwise_and`, `bitwise_or`, `bitwise_xor`, `bitwise_not`, and `bit_count` never fail.

A shift takes `count` from any integer type, independently of the type of `value`, and a negative
`count` reports an `invalid_argument` error. Shifts are checked like arithmetic:

- `shift_left` reports an `overflow` error when the product does not fit the type of `value`,
  including a signed value whose sign would change: `shift_left` of the `I8` value `64` by `1` fails,
  and of the `I8` value `-1` by `7` is `-128`. A `count` at or beyond the type's width moves every
  bit out, so it returns `0` for a zero `value` and fails for any other.
- `shift_right` never overflows. A signed value keeps its sign, so `shift_right(-5, 1)` is `-3`, and a
  `count` at or beyond the type's width returns `-1` for a negative `value` and `0` for any other.

## Datetime Functions

A `DATETIME` is a UTC instant with nanosecond precision. Its range is the signed Unix-nanosecond
range, `1677-09-21T00:12:43.145224192Z` through `2262-04-11T23:47:16.854775807Z`. Datetime functions
compute exactly from the values they are given and never read a clock, so a call gives the same
result for the same arguments whenever and on whichever node it runs. The current time enters an
expression as a value only through `now()`, which returns the execution-local domain time:
`date_trunc('day', now(), 'Europe/Berlin')` follows a paced domain's logical clock at any
`TIME RATE`, while the work a call does, and how long it takes, never depends on the domain's pace.

| Function | Returns | Notes |
| --- | --- | --- |
| `date_part(part, value[, zone])` | `I64` | One part of `value`'s local date and time in `zone`, named by `part` from the table of date parts below |
| `date_trunc(unit, value[, zone])` | `DATETIME` | The first instant of the local `unit` that holds `value` in `zone`. See [Calendar Arithmetic](#calendar-arithmetic) |
| `date_bin(unit, width, value, origin)` | `DATETIME` | The start of the bin that holds `value`, for bins `width` units wide that start at `origin` and at every whole number of widths before and after it |
| `date_bin(width, value, origin)` | `DATETIME` | The same bins, `width` long, for a `DURATION` literal `width` such as `15m` |
| `date_add(unit, amount, value[, zone])` | `DATETIME` | `value` moved by `amount` units in `zone`, backward when `amount` is negative. `amount` may be any integer type |
| `date_diff(unit, start, end[, zone])` | `I64` | The whole units from `start` to `end` in `zone`, rounded toward zero. Negative when `end` is before `start` |
| `to_unix(unit, value)` | `I64` | The whole units from `1970-01-01T00:00:00Z` to `value`, rounded down |
| `from_unix(unit, count)` | `DATETIME` | The instant `count` units after `1970-01-01T00:00:00Z`, or before it when `count` is negative. `count` may be any integer type |
| `format_datetime(format, value[, zone])` | `STRING` | `value`'s local date and time in `zone`, written in `format`. See [Datetime Formats](#datetime-formats) |
| `parse_datetime(format, text[, zone[, disambiguation]])` | `DATETIME` | The instant `text` names when read in `format`. See [Datetime Formats](#datetime-formats) |

`unit`, `part`, `width`, `zone`, `format`, and `disambiguation` are literals written in the call, not
expressions, and they are checked when the statement is applied: a zone is resolved and a format is
compiled once then, never for each message. `unit`, `part`, `zone`, and `disambiguation` are
`STRING` literals whose names are case-insensitive, and `format` is a `STRING` literal. `width` is a
positive integer literal, and `width` units must not exceed 9,223,372,036,854,775,807 nanoseconds,
about 292 years. In the three-argument form of `date_bin`, `width` is a positive `DURATION`
literal instead, such as `15m` or `1h 30m`, so `date_bin(15m, value, origin)` and
`date_bin('minute', 15, value, origin)` place every value in the same bin; a width of `0s` or less
is refused with `function 'date_bin' requires a positive width, found 0s`, and one that is not a
literal with `function 'date_bin' requires its width to be a DURATION literal`. A name must match exactly apart from letter case, so plurals and abbreviations such
as `days` or `ms` are unknown. A call with an unknown name, a non-literal argument, an invalid
format, or a width that is not positive is rejected, and its message names what the call accepts,
such as `function 'date_bin' does not accept time unit 'month'; expected one of nanosecond,
microsecond, millisecond, second, minute, hour, day, week` or `function 'date_part' requires its
date part to be a STRING literal`. A call that names no `zone` reads in UTC; see
[Time Zones](#time-zones) for the zones a call can name.

The units `nanosecond` through `week` have a fixed length. A `DATETIME` has no leap seconds, so
every UTC day is exactly 86,400 seconds long. `month`, `quarter`, and `year` are calendar units,
whose length depends on the month they count from. `date_trunc`, `date_add`, and `date_diff` accept
every unit; `date_bin`, `to_unix`, and `from_unix` accept only units of fixed length.

| Unit | Length |
| --- | --- |
| `nanosecond` | 1 nanosecond |
| `microsecond` | 1,000 nanoseconds |
| `millisecond` | 1,000 microseconds |
| `second` | 1,000 milliseconds |
| `minute` | 60 seconds |
| `hour` | 60 minutes |
| `day` | 24 hours, or one local calendar day in an IANA time zone |
| `week` | 7 days, or seven local calendar days in an IANA time zone |
| `month` | One calendar month |
| `quarter` | Three calendar months, starting in January, April, July, and October |
| `year` | Twelve calendar months, starting in January |

A date part reads `value`'s local date and time in `zone`:

| Part | Range | Meaning |
| --- | --- | --- |
| `year` | 1677–2262 | The proleptic Gregorian year |
| `quarter` | 1–4 | The quarter of the year |
| `month` | 1–12 | The month |
| `day` | 1–31 | The day of the month |
| `hour` | 0–23 | The hour of the day |
| `minute` | 0–59 | The minute of the hour |
| `second` | 0–59 | The whole seconds of the minute |
| `millisecond` | 0–999 | The whole milliseconds past the second |
| `microsecond` | 0–999,999 | The whole microseconds past the second |
| `nanosecond` | 0–999,999,999 | The nanoseconds past the second |
| `day_of_week` | 0–6 | The day of the week, from Sunday as `0` |
| `day_of_year` | 1–366 | The day of the year |
| `iso_year` | 1677–2262 | The ISO 8601 week-numbering year that `iso_week` belongs to |
| `iso_week` | 1–53 | The ISO 8601 week, whose week 1 holds the year's first Thursday |
| `iso_day_of_week` | 1–7 | The ISO 8601 day of the week, from Monday as `1` |

Results are exact to the nanosecond, and each function rounds in one fixed direction:

- `date_trunc`, `date_bin`, and `to_unix` round toward negative infinity, including before the Unix
  epoch and before an origin, so a value belongs to the unit or bin that starts at or before it.
  `date_trunc('day', ...)` of `1969-12-31T23:59:59.999999999Z` is `1969-12-31T00:00:00Z`, and
  `to_unix('millisecond', ...)` of the same value is `-1`.
- In UTC, a day, and every shorter unit, starts a whole number of units after the Unix epoch. A week
  starts on Monday in `date_trunc`, while `to_unix('week', ...)` counts whole weeks from the epoch
  itself, which was a Thursday.
- `date_bin` accepts an `origin` before or after `value`. A value exactly on a bin boundary starts
  its own bin.
- `date_diff` rounds toward zero. For units that count elapsed time, exchanging `start` and `end`
  only changes the sign of the result, and `date_diff('second', start, end)` is `0` when the two
  values are less than a second apart in either direction.

A null argument produces a null result. `date_part`, `to_unix`, and `format_datetime` never fail a
message; see [Writing Values](#writing-values) for the one batch-wide limit of `format_datetime`.
Another function reports a per-message error and yields null exactly where it cannot produce a
result:

| Function | Fails when |
| --- | --- |
| `date_trunc`, `date_bin` | The unit or bin that holds `value` starts before the `DATETIME` range, with an `overflow` error |
| `date_add` | The moved instant is outside the `DATETIME` range, with an `overflow` error. Only the result is checked, so an `amount` whose units alone are longer than the range fails only when the moved instant is outside it |
| `from_unix` | The instant is outside the `DATETIME` range, with an `overflow` error |
| `date_diff` | The whole units do not fit `I64`, which only a count of nanoseconds between values more than about 292 years apart can reach, with an `overflow` error |
| `parse_datetime` | `text` does not name an instant in `format`, with a `cast_failed` error; its local time does not exist or is ambiguous in `zone`, with an `invalid_argument` error; or the instant is outside the `DATETIME` range, with an `overflow` error. See [Reading Text](#reading-text) |

The error's message names the function, such as `date_add result is outside the DATETIME range`,
`date_diff result does not fit I64`, or
`parse_datetime local time is ambiguous in America/New_York`.

```plexus,ignore
SET hour = date_part('hour', input.occurred_at),
    local_hour = date_part('hour', input.occurred_at, 'America/New_York'),
    quarter_hour = date_bin('minute', 15, input.occurred_at, from_unix('second', 0)),
    local_day = date_trunc('day', input.occurred_at, 'Europe/Berlin'),
    renewal = date_add('month', 1, input.subscribed_at),
    deadline = date_add('millisecond', input.timeout_ms, input.occurred_at),
    age_seconds = date_diff('second', input.occurred_at, now()),
    received_at = from_unix('millisecond', input.epoch_ms),
    label = format_datetime('%a %d %b %Y %H:%M %Z', input.occurred_at, 'Asia/Tokyo'),
    logged_at = parse_datetime('%d/%b/%Y:%H:%M:%S %z', input.log_time)
```

## Calendar Arithmetic

`date_trunc`, `date_add`, and `date_diff` work on the local calendar of their `zone`. In UTC and at a
fixed offset every day is 24 hours long. Under the rules of an IANA time zone a local day can be
shorter or longer, because daylight saving time and other transitions skip or repeat local times. An
`hour` or any shorter unit is always elapsed time: `date_add('hour', 1, ...)` is one hour later in
every zone.

`date_trunc` returns the first instant of the local unit that holds `value`: the earliest instant
from which the zone's clock showed times inside that unit without interruption until `value`. A day
starts at local midnight, a week on Monday, a month on its first day, a quarter on the first day of
January, April, July, or October, and a year on January 1.

- `date_trunc('day', ...)` of `2024-03-10T11:00:00Z` in `America/New_York` is
  `2024-03-10T05:00:00Z`, midnight in New York, even though that day is only 23 hours long.
- A unit whose local start a transition skips starts when the skipped span ends. `America/Sao_Paulo`
  skipped midnight on 2018-11-04, so that day starts at `2018-11-04T03:00:00Z`, local `01:00`.
- A local time a transition repeats stays in one unit. New York showed `01:00` through `02:00` twice
  on 2024-11-03, and `date_trunc('hour', ...)` of both `2024-11-03T05:30:00Z` and
  `2024-11-03T06:30:00Z` is `2024-11-03T05:00:00Z`, where the repeated hour began.
- In an IANA zone every unit follows the zone's clock, including local mean time before standard
  time: New York ran 4:56:02 behind UTC until 1883-11-18T17:00:00Z, when its clocks went back from
  12:03:58 local mean time to 12:00 Eastern Standard Time, so `date_trunc('day', ...)` of
  `1883-11-18T17:01:00Z` there is `1883-11-18T04:56:02Z`.

`date_add` moves `value` in local time:

- An `hour` and every shorter unit move by elapsed time.
- A `day` or a `week` moves by 24 hours or 7 days in UTC and at a fixed offset. In an IANA zone it
  moves the local date and keeps the local time of day, so `date_add('day', 1, ...)` of
  `2024-03-09T12:00:00Z` in `America/New_York` is `2024-03-10T11:00:00Z`, 23 hours later.
- A `month`, `quarter`, or `year` moves the local month and keeps the day of the month and the local
  time of day, unless the new month is shorter, in which case the result is on its last day:
  `date_add('month', 1, ...)` of `2024-01-31T23:30:00Z` is `2024-02-29T23:30:00Z`, and
  `date_add('year', 1, ...)` of `2024-02-29T12:00:00Z` is `2025-02-28T12:00:00Z`. Each call moves
  once from `value`, so adding one month twice to January 31, 2024 lands on March 29, while adding
  two months at once lands on March 31.
- When the moved local time falls in a span the zone skips, the result moves forward by the length
  of that span, and when the zone shows the moved local time twice, the result is the earlier
  instant. Adding a `day` to `2024-03-09T07:30:00Z` in New York lands on the skipped `02:30`, so the
  result is `2024-03-10T07:30:00Z`, local `03:30`.
- An `amount` of `0` returns `value` itself.

`date_diff` counts elapsed time for an `hour` and every shorter unit, and for a `day` or a `week` in
UTC or at a fixed offset. It counts whole calendar units for a `day` or a `week` in an IANA zone and
for a `month`, `quarter`, or `year` in every zone. A calendar count measures from `start`:

1. The count runs to `end`'s local date, moved toward `start` by as few days as it takes for
   `start`'s local time of day on that date to not lie past `end`. `date_diff('day', ...)` from
   `2024-03-09T12:00:00Z` to `2024-03-10T11:00:00Z` in `America/New_York` is `1`, because the start's
   local time of day, `07:00`, on 2024-03-10 in New York is `11:00` in UTC, and it is `0` in UTC,
   where the two instants are 23 hours apart.
2. Days count the dates between. Weeks are whole sevens of those days.
3. Months count from `start`'s local date, and a month is complete once the date has reached
   `start`'s day of the month. `date_diff('month', ...)` from `2024-01-31T00:00:00Z` to
   `2024-02-29T00:00:00Z` is `0`, even though `date_add('month', 1, ...)` of the start is the end.
   Quarters and years are whole threes and twelves of those months.

Because a calendar count measures from `start`, exchanging `start` and `end` can change its
magnitude as well as its sign. Two instants on the same local date are `0` days apart.

## Time Zones

A `zone` is one of:

- `'UTC'`.
- An IANA time zone name, such as `'Europe/Berlin'`, `'America/New_York'`, or `'Asia/Kolkata'`,
  matched without regard to letter case.
- A fixed UTC offset written `'+HH:MM'` or `'-HH:MM'`, from `'-23:59'` to `'+23:59'`. `'-00:00'`
  is the same zone as `'+00:00'`, which reads as UTC does but is written `+00:00` by `%Z` and `%Q`.

Anything else, including an abbreviation such as `'CEST'`, `'PST'`, or `'EDT'` that is not also an
IANA name, the host's local zone, or an offset written another way, is rejected when the statement
is applied, with `function '<name>' does not accept time zone '<zone>'; expected an IANA time zone
name, UTC, or a UTC offset such as '+05:30'`. Some names that look like abbreviations are IANA
names, and are accepted with the rules the database gives them: `'EST'`, `'MST'`, `'HST'`, `'CET'`,
`'EET'`, `'WET'`, `'MET'`, `'GMT'`, `'UCT'`, `'Universal'`, and `'Zulu'`, as well as the
`'Etc/GMT+5'` family, whose sign is the reverse of the offset's. A zone only decides how an instant
reads as a local date and time: every `DATETIME` a function returns is a UTC instant.

Time zone rules come from the IANA Time Zone Database bundled into Nervix, release `2026f` in this
version. Nervix never reads the time zone database, the time zone, or the locale of the host it runs
on, so every node of a cluster computes the same local times. A Nervix upgrade can bundle a newer
release, and a zone whose rules the release changed then reads differently in every computation
after the upgrade, including computations over instants in the past.

An IANA zone keeps the name the database gives it: `%Q` writes `America/New_York` for
`'america/new_york'`, and `US/Eastern` for the alias `'US/Eastern'`. A fixed offset is written in
its `+HH:MM` form by both `%Q` and `%Z`, and UTC as `UTC`.

## Datetime Formats

`format_datetime` writes a local date and time in a format, and `parse_datetime` reads one. A format
is a `STRING` literal in which `%` starts a directive and every other character, including
whitespace, is literal text written as it is and read only where it appears exactly. Names are
English and never depend on a locale.

| Directive | Writes and reads | Longest |
| --- | --- | --- |
| `%Y` | The year, in four digits | 4 |
| `%m` | The month, `01`–`12` | 2 |
| `%b`, `%B` | The month's name, abbreviated as `Jan` or in full as `January` | 3, 9 |
| `%d` | The day of the month, `01`–`31` | 2 |
| `%e` | The day of the month padded with a space, ` 1`–`31` | 2 |
| `%j` | The day of the year, `001`–`366` | 3 |
| `%a`, `%A` | The day of the week's name, abbreviated as `Mon` or in full as `Monday` | 3, 9 |
| `%u` | The ISO 8601 day of the week, from Monday as `1` to Sunday as `7` | 1 |
| `%w` | The day of the week, from Sunday as `0` to Saturday as `6` | 1 |
| `%G` | The ISO 8601 week-numbering year, in four digits | 4 |
| `%V` | The ISO 8601 week, `01`–`53` | 2 |
| `%H` | The hour of the 24-hour clock, `00`–`23` | 2 |
| `%I` | The hour of the 12-hour clock, `01`–`12` | 2 |
| `%p` | `AM` before noon and `PM` from noon | 2 |
| `%M` | The minute, `00`–`59` | 2 |
| `%S` | The second, `00`–`59` | 2 |
| `%f` | The fraction of the second in nine digits | 9 |
| `%1f`–`%9f` | The fraction of the second in exactly that many digits, truncated | 1–9 |
| `%.f` | Nothing for a whole second, and otherwise `.` and the fraction without trailing zeros | 10 |
| `%z` | The UTC offset as `+hhmm`, followed by `ss` when the offset has seconds | 7 |
| `%:z` | The UTC offset as `+hh:mm`, followed by `:ss` when the offset has seconds | 9 |
| `%::z` | The UTC offset as `+hh:mm:ss` | 9 |
| `%s` | The whole seconds since `1970-01-01T00:00:00Z`, rounded down | 20 |
| `%Z` | The abbreviation the zone shows, such as `EST`; written only | The zone's longest |
| `%Q` | The zone's name, such as `Europe/Berlin`; written only | The name's length |
| `%F` | `%Y-%m-%d` | 10 |
| `%T` | `%H:%M:%S` | 8 |
| `%R` | `%H:%M` | 5 |
| `%%`, `%n`, `%t` | A `%`, a newline, and a tab | 1 |

The `-` flag writes a number without padding: `%-m`, `%-d`, `%-j`, `%-V`, `%-H`, `%-I`, `%-M`, and
`%-S`. Any other directive, including a two-digit year, a locale's date or time such as `%c`, a
fraction written `%.3f` rather than `%3f`, and a flag on a directive that does not take it, such as
`%-e`, is rejected when the statement is applied, and the message names the directive and the byte
of the format it starts at, such as `unknown directive '%q' at byte 3`. A format that ends inside a
directive, such as a trailing `%` or `%-`, is rejected with `incomplete directive at byte <n>`. Offsets from local mean time
can have seconds, as New York's `-04:56:02` before 1883 does. `%s` counts whole seconds rounded
down, so `%s%.f` writes `1969-12-31T23:59:59.5Z` as `-1.5`: one second before the epoch plus half a
second.

Every value a format describes must fit in 256 bytes, counting every directive at its longest in
the call's zone. A format that could describe a longer value is rejected when the statement is
applied, so each value of a formatted column holds at most 256 bytes.

### Writing Values

`format_datetime` writes `value`'s local date and time in `zone`, and writes a null `value` as null.
It never fails a message. `format_datetime('%FT%T%:z', ...)` of `2024-11-03T06:30:00Z` in
`America/New_York` is `2024-11-03T01:30:00-05:00`, and an empty format writes an empty string.

A call sizes its column for every message it formats at the format's longest value before it writes
any, so a batch whose messages could together exceed the 2,147,483,647 bytes one `STRING` column
holds fails as a whole with `format_datetime values for <n> messages of up to <m> bytes each could
exceed the text one STRING column holds`. At the 256-byte maximum that takes more than 8,388,607
formatted messages in one batch.

### Reading Text

`parse_datetime` reads `text` from its first byte to its last and never guesses or normalizes what
it reads:

- Literal text must appear exactly, and a directive reads exactly its field: `%m` reads two digits,
  and `%e` reads a space and a digit, or two digits. A `-` flag reads as many digits as the field's
  width allows, with or without a leading zero. `%.f` reads nothing, or `.` and one to nine digits;
  a `.` without a digit after it does not match. `%s` reads an optional `-`, never a `+`, and one to
  nineteen digits. `%Y` and `%G` read any four digits, and a year outside the `DATETIME` range fails
  as that range does.
- Month and weekday names, and `AM` and `PM`, are read without regard to letter case. `%z`, `%:z`,
  and `%::z` read the forms they write, and also read an uppercase `Z` as UTC. Each part of an
  offset is at most `23:59:59`.
- Every field must lie in its range: a 13th month, hour `24`, and second `60` are rejected, since a
  `DATETIME` has no leap seconds. The date must exist, so `2023-02-29` is rejected rather than read
  as March 1, and a day of the week read with a calendar or ordinal date must be that date's day.

The first field that fails is reported, checking the time of day before the date: a text such as
`2023-02-29 24:00:00` reports its hour. A day of the year `366` in a common year and an ISO week
`53` in a year of 52 weeks are dates that do not exist.

A readable format reads each field at most once and names exactly one instant. An empty format
writes an empty string but reads no instant:

- A date, as `%Y` with a month and a day of the month, `%Y` with `%j`, `%G` with `%V` and a day of
  the week, or `%s` with nothing but a fraction of a second. `%Z` and `%Q` cannot be read.
- Optionally a time of day, as `%H`, or `%I` with `%p`. `%M` requires an hour, `%S` requires `%M`,
  and a fraction of a second requires `%S`. A time of day the format does not read is midnight.
- Optionally a UTC offset. A format that reads `%z`, `%:z`, or `%::z` places its local date and time
  at that offset, and one that reads `%s` names its instant directly: both take no `zone`. Every
  other format reads a local date and time and requires a `zone` to place it.

`disambiguation` decides the instant of a local date and time that `zone` skips or repeats:

| Disambiguation | Skipped local time | Repeated local time |
| --- | --- | --- |
| `reject` | Fails with an `invalid_argument` error | Fails with an `invalid_argument` error |
| `earlier` | The earlier of the two instants it could mean, read at the offset after the transition | The earlier instant |
| `later` | The later instant, read at the offset before the transition | The later instant |
| `compatible` | The later instant, as `date_add` moves local times | The earlier instant, as `date_add` moves local times |

A call without `disambiguation` rejects. In `America/New_York`, `2024-03-10 02:30:00` does not exist
and `2024-11-03 01:30:00` happens twice: `earlier` reads them as `2024-03-10T06:30:00Z` and
`2024-11-03T05:30:00Z`, and `later` as `2024-03-10T07:30:00Z` and `2024-11-03T06:30:00Z`.

A null `text` produces a null result. Every other failure fails only its message:

| Error | Message |
| --- | --- |
| `cast_failed` | `parse_datetime input does not match its format at byte 4: expected '-'`, naming the literal text or directive that did not match |
| `cast_failed` | `parse_datetime input continues past its format at byte 19` |
| `cast_failed` | `parse_datetime hour is out of range`, naming the field |
| `cast_failed` | `parse_datetime date does not exist` |
| `cast_failed` | `parse_datetime day of the week does not match the date` |
| `invalid_argument` | `parse_datetime local time does not exist in America/New_York` |
| `invalid_argument` | `parse_datetime local time is ambiguous in America/New_York` |
| `overflow` | `parse_datetime result is outside the DATETIME range` |

A message never quotes the text it could not read. It names byte positions, the format's own
literal text and directives, field names, and the zone.

## Array And Vector Functions

`[a, b, ...]` and `array(a, b, ...)` construct an `ARRAY` whose fixed width is the number of
arguments. `vec(a, b, ...)` constructs a `VEC`; `vec()` constructs an empty vector when it is the
whole value assigned to a declared `VEC` field, which supplies its element type. Constructor
elements must have exactly the same declared type, which may be any type, `BYTES`, `ARRAY`, and
`VEC` included, and a number literal takes the type of the others, as in `[input.low, 0]`. If
any element is null, the constructed container is null; schema elements themselves remain required.
A fixed `ARRAY` has at least one element, so `[]` and `array()` are rejected.

The functions below take `ARRAY` or `VEC` values described in
[Schemas And Codecs](schemas-and-codecs.md#internal-schemas). Their individual contracts determine
which container combinations and lengths are accepted. The elements of a
multidimensional `ARRAY` are its outermost items. A null container produces a null result,
including for binary functions when either container is null.

| Function | Elements | Returns | Notes |
| --- | --- | --- | --- |
| `count(list)` | any | `I64` | Number of elements |
| `sum(list)` | numeric (integers, floats, `DECIMAL`) | optional chosen type: any integer for integers, `F32`/`F64` for floats, any `DECIMAL` with at least the element's scale for decimals | Sum of the elements. An empty list returns null. See [Result Types Of Totals](#result-types-of-totals) |
| `first(list)` | numeric, `BOOL`, `STRING`, `DATETIME`, `DURATION`, `ARRAY`, `VEC` | optional element type | The first element, or null for an empty list |
| `last(list)` | numeric, `BOOL`, `STRING`, `DATETIME`, `DURATION`, `ARRAY`, `VEC` | optional element type | The last element, or null for an empty list |
| `nth(list, index)` | numeric, `BOOL`, `STRING`, `DATETIME`, `DURATION`, `ARRAY`, `VEC` | optional element type | The element at `index`, counting from `0`, or null when `index` is negative or past the end. `index` may be any integer type |
| `list_reshape(list, d1, ..., dk)` | any innermost type, fixed arrays only | `ARRAY<element, d1, ..., dk>` | Changes the fixed dimensions without changing innermost element order |
| `list_flatten(list)` | `ARRAY`, `VEC` | `ARRAY` or `VEC` | Removes exactly one level of nesting; two fixed levels multiply their widths, and either variable level gives a vector |
| `list_transpose(list)` | any innermost type, fixed arrays of rank two or more | `ARRAY` | Exchanges the two outermost dimensions and preserves every deeper dimension |
| `contains(list, element)` | any scalar | `BOOL` | Whether `element`, of exactly the element type, occurs in the list. Empty lists return `false`; a null `element` returns null |
| `overlap(left, right)` | any scalar | `BOOL` | Whether two lists of the same exact element type share an element. An empty list returns `false` |
| `list_range(list, start, length)` | any | `VEC<element>` | Selects up to `length` consecutive elements, counting `start` from `0`: `list_range([10, 20, 30, 40], 1, 2)` is `[20, 30]`. A negative bound acts as zero, a `start` at or past the end or a zero `length` gives an empty `VEC`, and a `length` past the end stops there. A null bound returns null. Both bounds may be any integer type |
| `concat(list, ...)` | any | `ARRAY` or `VEC` | Concatenates lists with one exact element type. All fixed arrays produce a fixed array whose width is their sum; any vector input produces a vector |
| `min(list)`, `max(list)` | numeric, `BOOL`, `STRING`, `DATETIME`, `DURATION` | optional element type | Least or greatest element. Empty lists return null |
| `mean(list)` | numeric (integers, floats, `DECIMAL`) | optional chosen `DECIMAL` (from integers or decimals), `F32`, or `F64` | Arithmetic mean. An empty list returns null; into a `DECIMAL` it is the exact total divided by count with digits past the target scale cut toward zero; into `F32`/`F64` inputs convert to closest `F64` and round to `F32` if chosen |
| `dot(left, right)` | numeric (integers, floats, `DECIMAL`) | element type, or the [decimal product type](#decimal-arithmetic) for decimal operands | Dot product of two lists. Empty lists return zero. Decimal operands may have different `(p, s)` and accumulate their exact sum of products; overflow fails the row |
| `distance(left, right)` | numeric (integers, floats, `DECIMAL`) | `F64` | Euclidean distance of two lists. Empty lists return zero; integer and decimal inputs read as closest `F64` (decimal operands may have different `(p, s)`) |
| `list_add(left, right)`, `list_sub(left, right)`, `list_mul(left, right)`, `list_div(left, right)` | numeric (integers, floats, `DECIMAL`), including fixed nested `ARRAY`s | `ARRAY` or `VEC` | Element-wise arithmetic; matching shapes required; decimal operands may have different `(p, s)` and return the [decimal arithmetic](#decimal-arithmetic) result element type |
| `list_add_scalar(list, value)`, `list_sub_scalar(list, value)`, `list_mul_scalar(list, value)`, `list_div_scalar(list, value)` | numeric (integers, floats, `DECIMAL`), including fixed nested `ARRAY`s | `ARRAY` or `VEC` | Apply the scalar to every leaf element; decimal list and decimal scalar may have different `(p, s)` and return the [decimal arithmetic](#decimal-arithmetic) result element type |
| `list_abs(list)` | numeric (integers, floats, `DECIMAL`), including fixed nested `ARRAY`s | same list type | Apply scalar absolute value to every numeric leaf |

`nth` and `list_range` count from `0`, unlike string positions: `nth(input.values, 0)` is the same
element as `first(input.values)`, and `list_range(input.values, 2, 1)` holds only the third
element. Selecting from `ARRAY<F32, 64, 8>` with `first`, `last`, or `nth` returns an optional
`ARRAY<F32, 8>`; selecting from `VEC<VEC<I64>>` returns an optional `VEC<I64>`.
`first`, `last`, `nth`, `min`, and `max` do not take `BYTES` elements. A function whose elements the
table narrows rejects other element types when the statement is validated.

Reshape dimensions are positive integer literals, each at most 2,147,483,647. Their product must
equal the input's innermost element count. Nervix checks the complete shape when the statement is
applied. For example, `list_reshape(input.series, 1, 64, 1)` changes `ARRAY<F32, 64>` into
`ARRAY<F32, 1, 64, 1>`. Reshape and transpose require every input dimension to be fixed; a `VEC` at
any depth is refused. These functions preserve the element type and sensitivity and report no
per-message error. A null input produces a null result.

Flattening `ARRAY<F32, 64, 8>` gives `ARRAY<F32, 512>`, while flattening `VEC<ARRAY<F32, 8>>` or
`ARRAY<VEC<F32>, 64>` gives `VEC<F32>`. A third list level remains a list level. Transposing
`ARRAY<F32, 64, 8>` gives `ARRAY<F32, 8, 64>`: output element `[feature][time]` is input element
`[time][feature]`. Shape operations never construct a separate record per element.

`min` and `max` order floating-point elements by the IEEE 754 total order, in which `-0.0` is below
`0.0`, a NaN with the sign bit set is below every other value, and any other NaN is above every
other value. This differs from [`greatest` and `least`](#extrema) and from the window `MIN` and
`MAX` aggregates, which treat both zeros as equal and order every NaN above every other value.
Among equal elements, the first is returned.

`sum` adds integers exactly: a total that does not fit its result type reports `integer sum
overflowed` with the kind `overflow`, and a floating-point sum that is not finite in its result
type reports `floating-point sum produced a non-finite result` with the kind `invalid_argument`. `dot` checks its
products and their sum at the element type, so a dot product of two `U8` lists fails once it
reaches 256, with `integer dot product overflowed`. `dot` and `distance` require equal lengths in
every message; a mismatch reports `invalid_argument`, `vector lengths differ: left has 3, right has
2`, for that message. A non-finite `mean`, `dot`, or `distance` reports `invalid_argument`, such as
`mean produced a non-finite result`; `mean` sums its elements in `F64` before it divides, so a sum
beyond the `F64` range fails even where the mean itself would be finite, and an `F32` mean beyond
the `F32` range fails the same way. `contains` and `overlap`
use the scalar equality contract: NaN equals no element, and positive and negative zero are equal.
These functions compare exact element types; they never cast or stringify list elements. A list's
element type or container changes only through an explicit [conversion](#lists).

### List Arithmetic

The `list_` arithmetic functions preserve fixed inner dimensions and exact numeric rules: integer
and floating-point operands require identical element types, while two `DECIMAL` operands (or a
`DECIMAL` list and a `DECIMAL` scalar) may carry different `(p, s)` and produce the element type
defined in [Decimal Arithmetic](#decimal-arithmetic). Mixing a `DECIMAL` with a non-decimal number
is refused at statement creation and names `CAST`. Two `ARRAY` operands return an `ARRAY` and must
have equal widths when the statement is applied. If either operand is a `VEC`, the result is a
`VEC`, and each message's lengths must match. A nested `VEC` is refused; inner `ARRAY` shapes must
match exactly.

The `_scalar` functions take a scalar on the right: `list_sub_scalar(values, adjustment)` subtracts
`adjustment` from each value, broadcasting through every fixed dimension. Integer and float lists
require the exact leaf type (the list does not give a literal its type, so write
`list_mul_scalar(input.samples, CAST::<F32>(0.5))` to halve `F32` elements), while a `DECIMAL` list
accepts any `DECIMAL` scalar (such as `PARSE::<DECIMAL<4, 2>>('1.05')`). A null list or scalar
produces a null list. An empty vector produces an empty vector without evaluating an element
operation.

Each element follows its scalar operation: integer and decimal division cut digits toward zero,
integer and decimal arithmetic are checked (a decimal product whose scale exceeds the width limit
is refused at statement creation), and floating arithmetic rejects a non-finite result. `list_abs`
follows `abs`, keeping the `DECIMAL` type unchanged, including signed-minimum overflow and the
positive absolute value of negative zero. The first failing element reports one error for that
message and makes its result null; the other messages continue. Arguments preserve sensitivity, and
unselected conditional arms report no errors from these calls.

| Failure | Kind and message |
| --- | --- |
| Unequal lengths with a `VEC` operand | `invalid_argument`: `vector lengths differ: left has 3, right has 2` |
| Integer addition, subtraction or multiplication outside its type | `overflow`, such as `integer addition overflowed` |
| Integer division by zero | `division_by_zero`: `integer division by zero` |
| Signed minimum divided by `-1`, or its absolute value | `overflow`: `integer division overflowed` or `integer absolute value overflowed` |
| Non-finite floating arithmetic or absolute value | `invalid_argument`: `floating-point operation produced a non-finite result` or `floating-point absolute value produced a non-finite result` |

These names also denote list operations in a window route, where they can consume a list-valued
aggregate result without shadowing the window aggregate names.

In a [window route](#window-aggregates), `count`, `sum`, `first`, `last`, `min`, and `max` are always
window aggregates, like every other aggregate name. They take a per-row expression over `input` and
aggregate it across the rows the window retained, so `COUNT(input.values)` aggregates retained rows
rather than counting the elements of one list. A window route therefore cannot use these six list
functions, even inside an aggregate's argument, where `SUM(count(input.values))` is rejected as a
nested aggregate. Everywhere else these names are the list functions above.

### List Statistics

Eight functions describe the values of one `ARRAY` or `VEC`, beside `sum`, `mean`, `min`, and
`max`:

| Function | Elements | Returns | Null when |
| --- | --- | --- | --- |
| `list_var_pop(list)`, `list_stddev_pop(list)` | numeric | optional `F64` | the list is empty |
| `list_var_samp(list)`, `list_stddev_samp(list)` | numeric | optional `F64` | the list has fewer than two elements |
| `list_median(list)` | numeric | optional `F64` | the list is empty |
| `list_quantile(list, percentile)` | numeric; `percentile` a numeric literal from 0 to 100 | optional `F64` | the list is empty |
| `list_argmin(list)`, `list_argmax(list)` | numeric, `BOOL`, `STRING`, `DATETIME`, `DURATION` | optional `I64` | the list is empty |

The results are always optional, as those of `mean`, `min`, and `first` are, and a null list gives
null.

- **Variance and standard deviation.** Each element is read as the nearest `F64`, and the moments
  are kept centered on the list's own mean, as the window statistics keep theirs, so a variance is
  never the difference of two large sums of squares. The population forms divide by the number of
  elements `n` and the sample forms by `n - 1`; a standard deviation is the square root of its
  variance.
- **Median and quantile.** `list_quantile` is exact over all of the list's elements: it orders them
  and interpolates linearly at rank `percentile / 100 * (n - 1)`, the rule
  [`APPROX_QUANTILE`](#approximate-sketches) follows within its exact range. `list_median(list)` is
  `list_quantile(list, 50)`. Elements order by the IEEE 754 total order, so equal values and
  `-0.0` beside `0.0` give one result whatever their written order. The percentile is read once,
  when the statement is applied, from an integer or decimal literal such as `90` or `99.5`. Any
  other expression, a negative literal such as `-1` included, is refused with `function
  'list_quantile' requires its percentile to be a numeric literal`, and a literal outside 0 to 100
  with `function 'list_quantile' requires a percentile from 0 to 100, found 101`.
- **Index of the extreme.** `list_argmin` and `list_argmax` return the zero-based position of the
  least or greatest element, counted as `nth` counts. Elements order as `min` and `max` order them,
  floats by the IEEE 754 total order, and the first of equal elements wins, so
  `nth(list, list_argmin(list))` is `min(list)` and `nth(list, list_argmax(list))` is `max(list)`.
  Neither function fails.
- **Errors.** A variance, standard deviation, median, or quantile of a list holding NaN or an
  infinity reports `invalid_argument` with `list_median input contains a non-finite element`,
  naming the function, and a result that is not finite reports `list_var_pop produced a non-finite
  result`, as the variance of `[1e308, -1e308]` does. The function yields null for that message.
- **Types.** A nested `ARRAY` or `VEC` element is refused when the statement is applied, with
  `function 'list_var_pop' requires ARRAY or VEC elements of a scalar type`, and so is a
  non-numeric element of the dispersion and quantile functions, with `function 'list_median'
  requires numeric input, found Utf8`, and a `BYTES` element of `list_argmin` and `list_argmax`,
  with `function 'list_argmax' requires ordered scalar elements, found Binary`.

The `list_` prefix keeps these names apart from the window aggregates. In a window route `VAR_POP`,
`STDDEV_SAMP`, and the other aggregates keep their meaning, and a list statistic reads a collected
sequence, as `list_median(COLLECT_VEC(input.level))` takes the median of the values
`STDDEV_POP(input.level)` reads, or appears inside an aggregate's argument, as
`AVG(list_stddev_pop(input.history))` averages the spread of each retained row's list.

## Window Aggregates

A [window processor](processors.md#window-processor) route computes its output from aggregates over
the rows its window retains when it emits. Aggregates appear directly in the route's `SET`, and
every route uses at least one. An aggregate reads per-row arguments from `input`, and `input` is
available only inside aggregate arguments, which read nothing else. Aggregate calls may take part in
larger scalar expressions, such as arithmetic, a conditional, a datetime function, or a `[...]` over
aggregates, combined with constants, but aggregates cannot be nested. Route `WHERE` reads the
finalized `output`. A statement that breaks these rules is rejected when it is applied, with a
message such as `input.latency is available only inside a window aggregate argument`, `aggregate
functions must not be nested inside aggregate arguments`, `CORR expects 2 argument(s), found 1`, or
`window output 'summary' must contain at least one aggregate function`.

Aggregate names are case-insensitive, and argument and result types are exact and checked when the
processor is applied. No aggregate argument may be `BYTES` or contain `BYTES`, which is rejected
with `... cannot retain BYTES in aggregate demand <n> argument <m>`.

| Function | Arguments | Returns | Typed null when |
| --- | --- | --- | --- |
| `COUNT(value)` | any | `I64` | never; counts every retained row |
| `COUNT_IF(condition)` | `BOOL` | `I64` | never; counts rows whose condition is true |
| `BOOL_AND(condition)` | `BOOL` | `BOOL` | no row has a condition |
| `BOOL_OR(condition)` | `BOOL` | `BOOL` | no row has a condition |
| `SUM(value)` | numeric (integers, floats, `DECIMAL`) | the [chosen type](#result-types-of-totals): any integer for integers, `F32`/`F64` for floats, any `DECIMAL` with at least the argument's scale for decimals | no row has a value |
| `AVG(value)` | numeric (integers, floats, `DECIMAL`) | the [chosen type](#result-types-of-totals): any `DECIMAL` (from integers or decimals), `F32`, or `F64` | no row has a value |
| `MIN(value)`, `MAX(value)` | numeric (including `DECIMAL`), `BOOL`, `STRING`, `DATETIME`, or `DURATION` | the argument's type | no row has a value |
| `FIRST(value)`, `LAST(value)` | any (including `DECIMAL`) | the argument's type | no row has a value |
| `COLLECT_VEC(value)` | any required value (including `DECIMAL`) | required `VEC<value type>` | never; a window emits only while it retains a row |
| `COLLECT_ARRAY(value)` | any required value (including `DECIMAL`); count-only `WIDTH n MESSAGES` | required `ARRAY<value type, n>` | never; each emission retains exactly `n` rows |
| `ARG_MIN(value, key)`, `ARG_MAX(value, key)` | any value; a numeric (including `DECIMAL`), `BOOL`, `STRING`, `DATETIME`, or `DURATION` key | the value's type | no row has both a value and a key |
| `VAR_POP(value)`, `STDDEV_POP(value)` | numeric (including `DECIMAL`, read as closest `F64`) | `F64` | no row has a value |
| `VAR_SAMP(value)`, `STDDEV_SAMP(value)` | numeric (including `DECIMAL`, read as closest `F64`) | `F64` | fewer than two rows have a value |
| `COVAR_POP(first, second)` | numeric, numeric (including `DECIMAL`, read as closest `F64`) | `F64` | no row has both values |
| `COVAR_SAMP(first, second)` | numeric, numeric (including `DECIMAL`, read as closest `F64`) | `F64` | fewer than two rows have both values |
| `CORR(first, second)` | numeric, numeric (including `DECIMAL`, read as closest `F64`) | `F64` | fewer than two rows have both values, or either variable is constant across them |
| `PERCENTILE_LINEAR_HISTOGRAM(value, percentile, buckets, min, max, delay)` | numeric value (including `DECIMAL`, read as closest `F64`), then constants | `F64` | the histogram counts no value |
| `APPROX_COUNT_DISTINCT(value, precision)` | numeric (including `DECIMAL`), `BOOL`, `STRING`, `DATETIME`, or `DURATION`; constant precision 4–16 | `I64` | never; zero when no row contributes |
| `APPROX_QUANTILE(value, percentile, capacity)` | numeric (including `DECIMAL`, read as closest `F64`); constant percentile 0–100 and capacity 32–4096 | `F64` | no row has a value |
| `APPROX_TOP_K(value, k, capacity)` | numeric (including `DECIMAL`), `BOOL`, `STRING`, `DATETIME`, or `DURATION`; constants `1 <= k <= capacity <= 4096` | `VEC<value type>` | never; empty when no row contributes |

`COLLECT_VEC` returns every retained argument value, ordered by ingestion low watermark and then
admission, as `FIRST` and `LAST` are. It preserves the argument's exact type: collecting an
`ARRAY<F32, 2>` produces `VEC<ARRAY<F32, 2>>`, and collecting a `VEC` adds one list level. The
argument must be required, because list elements are never null. An optional argument is refused
when the processor is applied; use `coalesce` to choose its explicit value. A collecting route
requires a message `WIDTH` or `MAX STATE SIZE`; a duration alone does not bound its retained values.
List functions such as `nth`, `mean`, `list_range`, `dot`, and the [list statistics](#list-statistics)
can consume the result in the same route.

`COLLECT_ARRAY` uses the same required argument, order, sensitivity and retained sequence. It is
accepted only under `WIDTH n MESSAGES` with no duration bound. Its length comes from that width,
independently of the assigned field: a field of another length is an exact-type error. A duration
or combined bound is refused when the processor is applied; use `COLLECT_VEC` for those windows.
With `WIDTH 64 MESSAGES`, collecting `[input.cpu, input.mem]` yields `ARRAY<F32, 64, 2>` when both
inputs are required `F32` values. Collecting a vector adds a fixed outer level and retains the
vector inside it. For each consecutive fixed level, the product of the widths through that level
must fit Arrow's signed 32-bit field lengths. Both aggregates check actual collection sizes at
emission. A size or admission refusal follows the window emission-failure policy.
[Sequence bounds and emission](vm-functions.md#retained-sequences).

The [approximate sketches](#approximate-sketches) describe the last three table entries.

**Nulls.** A row contributes to an aggregate only when every argument that aggregate reads is
present, so a null argument contributes nothing. `COUNT` is the exception: it counts every retained
row whatever its argument holds, so `SUM::<I64>(input.amount) / COUNT(input.amount)` is not the mean of an
optional field; use `AVG`. A window emits only while it retains at least one row, so an aggregate
whose arguments are all required always has a value, except the sample statistics and `CORR`, which
can be undefined in any window. `COUNT`, `COUNT_IF`, `COLLECT_VEC`, `COLLECT_ARRAY`, `APPROX_COUNT_DISTINCT`, and `APPROX_TOP_K` are
never optional; `VAR_SAMP`, `STDDEV_SAMP`, `COVAR_SAMP`, and `CORR` are always optional; every other
aggregate is optional exactly when an argument it reads is. Assign an aggregate that can be null to
an `OPTIONAL` field or give it a value with `COALESCE`; assigning it to a required field is rejected
when the processor is applied.

**Order and ties.** `MIN`, `MAX`, `ARG_MIN`, and `ARG_MAX` return the earliest admitted row among
rows with equal keys. `FIRST`, `LAST`, `COLLECT_VEC`, and `COLLECT_ARRAY` order rows by their ingestion low watermark,
then by admission. Element zero of a collection equals `FIRST` and its last element equals `LAST`
over the same argument. `BOOL` orders `false` before `true`, `STRING` orders by bytes, and floating-point keys
order NaN above every other value and treat both zeros as equal.

**Population and sample.** `VAR_POP`, `STDDEV_POP`, and `COVAR_POP` divide by the number of
contributing rows `n`; `VAR_SAMP`, `STDDEV_SAMP`, and `COVAR_SAMP` divide by `n - 1`. Standard
deviations are the square roots of the matching variances. `CORR` is the Pearson correlation, kept
within `[-1, 1]`.

**Numerical behavior.** `COUNT`, `COUNT_IF`, `BOOL_AND`, `BOOL_OR`, `SUM` over integers and
decimals, and `AVG` returning a `DECIMAL` are exact: an integer or decimal `SUM` is accumulated
without overflow (widening beyond 256 bits when needed) and checked against its result type only
when the window emits, and stepping subtracts leaving rows exactly with no rounding left behind.
`AVG` into a `DECIMAL` divides the exact total by the count and cuts digits past the target scale
toward zero. `SUM` over floating-point values carries the rounding error of every addition beside
the running total, accumulates in `F64`, and rounds to an `F32` result when it emits. Float `AVG`,
the variances, standard deviations, covariances, and `CORR` convert each argument (including
`DECIMAL`) to the nearest `F64` and keep centered moments, so a variance is never the difference of
two large sums of squares; an `F32` `AVG` is the `F64` mean rounded to the closest `F32`. Admission
computes a compensated mean and then centered second moments over each typed run; one merge
combines that run with the retained aggregate. Floating-point results can vary slightly with run
and SIMD lane grouping because addition and merging round in a different order. Integer and decimal
sums, decimal averages, and counts are independent of grouping. Stepping a window never subtracts a
floating-point value from a statistic: the statistic of the rows that remain is rebuilt from the
rows themselves, so even a large value that left the window leaves no rounding behind.

**Errors.** A row is refused at admission, and never changes the window, when an argument
expression fails for it, when a floating-point argument of `SUM`, `AVG`, a variance, standard
deviation, covariance, `CORR`, `PERCENTILE_LINEAR_HISTOGRAM`, or a sketch is NaN or infinite, or
when it would exceed the window's [`MAX STATE SIZE`](processors.md#window-processor) or pane limit.
A refused row is logged and not acknowledged, and no route's error arms receive it;
a non-finite argument is reported by the first function, in alphabetical order, of the structure
that reads it, such as `AVG requires finite floating-point arguments`. At emission, a `SUM` that
does not fit its result type, such as `SUM of the window does not fit Float32`, an `AVG` that does
not fit `F32`, such as `AVG of the window does not fit Float32`, or a statistic that overflows
`F64` fails that result: the failure is reported to the route's [error
arms](processors.md#message-errors), no input row's acknowledgement is affected, since the window
confirmed each row as it admitted it, the window keeps its rows and steps as after any result, and
routes the window emitted before the failing one keep their output. The same rule applies when a
collected list cannot be built or exceeds the node's relay output limits; that is a window
emission failure before publication, with its typed cause retained.

**Sensitivity.** An aggregate is sensitive when an argument reads a sensitive field, including
`COUNT`, `COUNT_IF`, `APPROX_COUNT_DISTINCT`, and `APPROX_TOP_K`, whose results do not contain the
field's values. Wrap the aggregate, or its argument, in `leak_sensitive(...)` to assign it to a
field that is not sensitive.

**Shared structures.** Aggregates of one route that can be answered from one structure over the same
arguments share it: `SUM` calls of one argument share a `sum` structure whatever result type each
chooses, and `AVG` returning a `DECIMAL` shares that exact `sum` structure; float `AVG`, the
variances, and the standard deviations of one argument share a `moments` structure; the covariances
and `CORR` of one argument pair, in the same order, share `co_moments`; `COUNT_IF`, `BOOL_AND`, and
`BOOL_OR` share a `truth_counter`; `ARG_MIN` and `ARG_MAX` share `arg_extremes`; `MIN` and `MAX`
share `extremes`; `FIRST`, `LAST`, `COLLECT_VEC`, and `COLLECT_ARRAY` share a `sequence`;
`APPROX_QUANTILE` calls with one argument and capacity share a `quantile_sketch`; and
`PERCENTILE_LINEAR_HISTOGRAM` calls with one argument, bucket count, bounds, and delay share a
`linear_histogram`. `DESCRIBE WINDOW PROCESSOR` lists every structure with the functions it serves,
each `SUM` and `AVG` with the result type it settled on, such as `SUM::<I64>` or
`AVG::<DECIMAL<9, 6>>`, and the arguments it reads.

### Linear Histogram Percentiles

`PERCENTILE_LINEAR_HISTOGRAM(value, percentile, buckets, min, max, delay)` counts `value` in
`buckets` buckets of equal width from `min` to `max`, and returns the midpoint of the bucket that
holds the value of rank `round(percentile / 100 * (n - 1))` among the `n` counted values, clamped to
`[min, max]`. It does not interpolate within a bucket, so its precision is the bucket width,
`(max - min) / buckets`. A value at or below `min` counts in the first bucket and one at or above
`max` in the last, rather than being dropped.

`percentile` is an integer or float literal from `0` to `100`, `buckets` a positive integer literal,
and `min` and `max` numeric literals with `min` below `max`. A negative number is written with
unary minus, which is not a literal, so `min` and `max` are zero or above. `delay` is a duration
literal such as `'2s'`: a row that stepping removes from the window stays counted until the
watermark or the domain clock passes its removal time plus `delay`, and `'0s'` removes it at once.
A delay that names no duration, or whose spans could add up to 18446744073709551615 seconds, is
rejected when the window processor is created, with
`invalid PERCENTILE_LINEAR_HISTOGRAM delay duration '<delay>': <reason>`. Each branch holds eight
bytes per bucket for each histogram, which `MAX STATE SIZE` does not count.

### Approximate Sketches

`APPROX_COUNT_DISTINCT`, `APPROX_QUANTILE`, and `APPROX_TOP_K` answer from bounded sketches instead
of the retained values. A route that uses one needs its window processor to declare `MAX STATE SIZE`
and duration `WIDTH` and `STEP`. A parametrized window also needs its parametrizer to declare
`MAX BRANCHES ... EVICT LRU`, as [Window processor](processors.md#window-processor) describes.
The sketches ignore nulls and
refuse non-finite floating-point values as described under **Errors** above.

| Sketch | Algorithm | Accuracy | Reserved per pane |
| --- | --- | --- | --- |
| `APPROX_COUNT_DISTINCT(value, precision)` | HyperLogLog with `2^precision` registers over a stable, type-tagged BLAKE3 hash of each value | Relative standard error of about `1.04 / sqrt(2^precision)`: 26% at precision 4, 3.25% at 10, and 0.41% at 16 | `2^precision + 128` bytes |
| `APPROX_QUANTILE(value, percentile, capacity)` | t-digest with at most `capacity` centroids, smaller near the tails | Exact, interpolating linearly at rank `percentile / 100 * (n - 1)`, while at most `capacity` values contribute; beyond that, an interpolated estimate whose accuracy depends on the distribution and capacity, with no distribution-independent bound | `32 * capacity + 128` bytes |
| `APPROX_TOP_K(value, k, capacity)` | Misra-Gries frequency candidates, at most `capacity` keys | Every value that occurs more than `n / (capacity + 1)` times among the `n` contributing rows remains a candidate; values near the frequency cutoff may differ from an exact top-k | `160 * capacity + 128` bytes |

`APPROX_TOP_K` returns up to `k` values ordered by estimated frequency, then by the bytes of their
type-tagged key to break ties, so ties among numbers do not follow numeric order. Each value it
returns is the one the earliest retained row with that key holds. Its counts are internal.
`APPROX_COUNT_DISTINCT` hashes `-0.0` and `0.0` as one value and a `STRING` by its UTF-8 bytes.

**Memory.** A sketch window keeps one sketch for each pane, a span of time whose length is the
greatest common divisor of `WIDTH` and `STEP`, aligned to the Unix epoch, and merges the panes still
in the window when it emits. A window with duration `WIDTH` `w` and pane length `p` spans at most
`w / p + 2` panes. For each route, the processor is rejected when it is applied unless
`1024 + (the route's reservations summed) * (w / p + 3)` bytes fit its `MAX STATE SIZE`, with
`window processor '<name>' ... requires <bytes> bytes for <panes> sketch panes, above MAX STATE SIZE
<limit> bytes`. At run time each branch charges the reservation of every sketch in every active pane,
and of the merged sketch it builds at emission, beside the retained rows and their argument columns,
and a row that would exceed `MAX STATE SIZE` is refused. The configured worst case across all
partitions is `MAX STATE SIZE * MAX BRANCHES`, since the partitions share `MAX BRANCHES`. An
unparametrized window has one state.

**Expiry.** Panes are merged only from rows still in the active window and rebuilt after stepping,
so a row that left the window never contributes to a later result. Mergeability does not make a
sketch retractable: nothing is subtracted from one. When a branch's ownership moves or a node
recovers, the sketches are rebuilt from the retained input columns that the branch's snapshots
carry.

**Determinism.** A sketch is deterministic for the same ordered inputs, pane layout, and
configuration, so every node computes the same estimate from the same rows.

**Measured accuracy.** In the VM Functions benchmark report, `APPROX_COUNT_DISTINCT` over full
windows of distinct keys measured a mean absolute relative error of 1.74% for 500 keys and 1.90% for
100 keys at precision 10, whose standard error is 3.25%, and 0.26% for 500 keys at precision 16,
whose standard error is 0.41%, over 31 windows each. The quantile and top-k sketches have no
measured accuracy beyond the exactness above.

## Limits

Expression rejection limits are fixed by Nervix. A window processor declares its state-size bound;
local execution admission and caches follow the node's
[engine capabilities](./node-settings.md#engine-and-connector-host-capabilities).

| Limit | Bound | Reached by |
| --- | --- | --- |
| Text or octets one `STRING` or `BYTES` column holds | 2,147,483,647 bytes for the results of one call in one batch | The functions of [Result Size](#result-size), which fail each message that does not fit with `overflow`, and [`format_datetime`](#writing-values), which fails the batch |
| Parts of one `split` result | 65,536 | `split`, with `overflow` |
| LIKE pattern | 4,096 bytes | `like` and `ilike`, with `invalid_argument` |
| `contains_any` set | 128 non-null patterns and 65,536 bytes of pattern text | `contains_any`, with `invalid_argument` |
| Compiled regular expression | 10 MiB | Regular-expression functions, with `invalid_argument` |
| JSON document | 16,777,216 bytes and 128 levels of nesting | `JSON_VALUE` and `JSON_EXISTS`, with `invalid_argument`; `TRY_JSON_VALUE` yields null |
| JSON path | 64 steps; array index up to 4,294,967,295 | Rejected when the statement is parsed |
| `DATETIME` | `1677-09-21T00:12:43.145224192Z` through `2262-04-11T23:47:16.854775807Z`, in nanoseconds | Datetime functions and conversions, with `overflow` |
| `DURATION` | `-106751d 23h 47m 16s 854ms 775us 808ns` through `106751d 23h 47m 16s 854ms 775us 807ns` | A literal, rejected when the statement is parsed; duration arithmetic and `to_duration`, with `overflow` |
| Datetime format | 256 bytes per value, counting every directive at its longest | Rejected when the statement is applied |
| `date_bin` width | 9,223,372,036,854,775,807 nanoseconds, about 292 years | Rejected when the statement is applied |
| Fixed list width | 1 through 2,147,483,647 elements per fixed level | Declared list types and the fixed widths computed by list expressions and `COLLECT_ARRAY` |
| Collected list offsets | At most 2,147,483,647 retained rows, cumulative bytes per text level or children per variable-list level | `COLLECT_VEC` and `COLLECT_ARRAY` at emission |
| Window sketches | Precision 4–16; capacity 32–4096; `k` at most the capacity | Rejected when the processor is applied |
| Window sketch state | `MAX STATE SIZE` per branch, and at most `MAX BRANCHES` branches across all partitions | Rows refused at admission; see [Approximate Sketches](#approximate-sketches) |

The one bound on how long a builtin runs is the size of its input: every builtin finishes the batch
it is evaluating, bounded by the limits above, so stopping a node or a processor takes effect
between batches. A UDF has its own watchdog; see [User-Defined Functions](udfs.md).

## Measured Performance

Execution is columnar, so a batch pays a fixed cost once and each message pays for its own work.
Two measured facts, from the [VM batch-size sweep](plexus-overview.md) and from the VM function
workloads below, shape what an expression costs:

- Per-message cost falls steeply up to about a thousand messages per batch and then flattens.
  With the default inline limit, batches above 1,024 messages execute behind the node's data-path semaphore, whose admission and hand-off
  cost more than a small batch does to execute.
- An expression costs what its functions do for the messages that evaluate them. Inside a
  conditional arm, some operations run only for the messages that select the arm, so their cost
  follows the share of messages it selects:
  - operations that can fail for a message and cost more than the batch's narrowing does, such as
    pattern matching, text parsing, calendar arithmetic, and transcendental functions
  - UDFs
  - JSON extraction

  Every other operation runs over the whole batch, and the arm keeps only its own messages'
  results.

The table shows the median time to execute a complete compiled program over one batch, measured
with the VM function workloads on one 32-thread x86-64 development machine in September 2026, with
other builds running on the same machine. The absolute rates are specific to that machine and are
not guarantees; the ratios between rows are what carries over.

| Workload, 1,024 messages unless noted | Median per batch | Messages per second |
| --- | --- | --- |
| Checked integer arithmetic, no failures | 8.09 µs | 127 million |
| Checked integer arithmetic, sparse failures | 15.48 µs | 66 million |
| Checked integer arithmetic, dense failures | 51.07 µs | 20 million |
| Arithmetic, 1 message | 3.44 µs | 0.29 million |
| Arithmetic, 8 messages | 3.38 µs | 2.4 million |
| Arithmetic, 1,025 messages, behind the data-path semaphore | 14.40 µs | 71 million |
| Arithmetic over a sliced batch | 10.39 µs | 99 million |
| List function over ragged `VEC` values | 384.74 µs | 2.7 million |
| `contains_any` with a per-message set, 32-byte ASCII text | 117.76 µs | 8.7 million |
| `contains_any` with a per-message set, 1,024-byte UTF-8 text | 143.61 µs | 7.1 million |
| `repeat` producing 1, 8, and 64 copies | 19.59, 25.76, and 40.18 µs | 52, 40, and 25 million |
| Four `JSON_VALUE` extractions from one document field | 548.58 µs | 1.9 million |
| Four `JSON_VALUE` extractions from four document fields | 1,861.2 µs | 0.55 million |
| Regular expression in a conditional arm that selects no, 1%, and 50% of messages | 2.45, 5.25, and 30.05 µs | 417, 195, and 34 million |

What the measurements show:

- A message that fails costs several times what a successful one does: dense failures made checked
  arithmetic six times slower. Guard expected failures with a conditional, a tolerant conversion, or
  `TRY_JSON_VALUE` rather than relying on the error path.
- Extractions from one document share its parse, so four fields read from one document cost less
  than a third of four fields read from four documents.
- Variable-length work such as ragged lists, text search, and JSON runs at millions of messages per
  second rather than the hundred million of fixed-width arithmetic.

The workloads, commands, allocation observations, and hardware are recorded in the
[VM functions measurement report](https://app.clickup.com/t/86bc202hj).

## Catalog

Every operator, builtin, and aggregate, with the section that describes its types, nulls, and
errors. `T` is the argument's type, and a list is an `ARRAY` or a `VEC`.

| Name | Returns | Section |
| --- | --- | --- |
| `+`, `-`, `*`, `/`, `%`, unary `-` | numeric `T` | [Arithmetic](#arithmetic) |
| `+`, `-`, `*`, `/`, `%` over two decimals | `DECIMAL` of the digits its operands give | [Decimal Arithmetic](#decimal-arithmetic) |
| `+`, `-`, unary `-` over `DURATION` and `DATETIME` | `DURATION` or `DATETIME` | [Duration And Datetime Arithmetic](#duration-and-datetime-arithmetic) |
| `duration_floor`, `duration_ceil`, `duration_round` | `I64` | [Durations As Whole Units](#durations-as-whole-units) |
| `to_duration` | `DURATION` | [Durations As Whole Units](#durations-as-whole-units) |
| `AND`, `OR`, `NOT` | `BOOL` | [Logical Operators](#logical-operators) |
| `=`, `!=`, `IS [NOT] DISTINCT FROM` | required `BOOL` | [Comparison And Equality](#comparison-and-equality) |
| `<`, `<=`, `>`, `>=` | `BOOL` | [Comparison And Equality](#comparison-and-equality) |
| `[NOT] IN (...)` | `BOOL` | [Sets](#sets) |
| `[NOT] BETWEEN ... AND ...` | `BOOL` | [Ranges](#ranges) |
| `IF ... END`, `CASE ... END` | the result type | [Conditional Expressions](#conditional-expressions) |
| `CAST[::<type>](value)`, `TRY_CAST[::<type>](value)`, `PARSE[::<type>](text)`, `TRY_PARSE[::<type>](text)` | Declared or written type | [Conversions](#conversions) |
| `JSON_VALUE[::<type>](document, path)`, `TRY_JSON_VALUE[::<type>](document, path)` | Optional declared or written type | [JSON Documents](#json-documents) |
| `JSON_EXISTS` | `BOOL` | [JSON Documents](#json-documents) |
| `coalesce`, `nullif` | `T` | [Null Handling](#null-handling) |
| `is_null` | `BOOL`, never null | [Null Handling](#null-handling) |
| `greatest`, `least`, `clamp` | `T` | [Extrema](#extrema) |
| `leak_sensitive` | `T` | [Context And Identity](#context-and-identity) |
| `now` | `DATETIME` | [Context And Identity](#context-and-identity) |
| `uuid_v4`, `uuid_v7` | `STRING` | [Context And Identity](#context-and-identity) |
| `read_header` | optional `STRING` | [Header Functions](#header-functions) |
| `read_headers` | `VEC<STRING>` | [Header Functions](#header-functions) |
| `tag` | optional `STRING` | [Node Selectors](#node-selectors) |
| `write_header` | nothing; `INVOKE` only | [Header Functions](#header-functions) |
| `LOOKUP_HASH_MAP` | optional field type | [Lookups And UDF Calls](#lookups-and-udf-calls) |
| `udf::<name>` | the UDF's result type | [Lookups And UDF Calls](#lookups-and-udf-calls) |
| `lower`, `upper`, `initcap`, `trim`, `btrim`, `ltrim`, `rtrim`, `reverse`, `normalize_nfc` | `STRING` | [String Functions](#string-functions) |
| `left`, `right`, `substr`, `substring`, `repeat`, `lpad`, `rpad`, `replace`, `translate`, `split_part` | `STRING` | [String Functions](#string-functions) |
| `concat` over text, `concat_ws`, `join` | `STRING` | [String Functions](#string-functions) |
| `split` | `VEC<STRING>` | [String Functions](#string-functions) |
| `length`, `char_length`, `bit_length`, `octet_length`, `ascii`, `strpos` | `I64` | [String Functions](#string-functions) |
| `to_hex`, `md5` | `STRING` | [String Functions](#string-functions) |
| `contains` over text, `starts_with`, `ends_with`, `contains_any`, `like`, `ilike` | `BOOL` | [String Predicates](#string-predicates) |
| `regexp_like` | `BOOL` | [Regular Expressions](#regular-expressions) |
| `regexp_replace` | `STRING` | [Regular Expressions](#regular-expressions) |
| `regexp_substr`, `regexp_extract` | optional `STRING` | [Regular Expressions](#regular-expressions) |
| `bytes_from_utf8`, `base64_decode`, `hex_decode`, `sha256` | `BYTES` | [Bytes, Encodings And Hashes](#bytes-encodings-and-hashes) |
| `bytes_to_utf8`, `base64_encode`, `hex_encode` | `STRING` | [Bytes, Encodings And Hashes](#bytes-encodings-and-hashes) |
| `xxh3_64` | `U64` | [Bytes, Encodings And Hashes](#bytes-encodings-and-hashes) |
| `ip_from_string`, `ip_trunc`, `ip_unmap` | `BYTES` | [IP Addresses And Networks](#ip-addresses-and-networks) |
| `ip_to_string` | `STRING` | [IP Addresses And Networks](#ip-addresses-and-networks) |
| `ip_family` | `I64` | [IP Addresses And Networks](#ip-addresses-and-networks) |
| `ip_in_network`, `is_ip_address` | `BOOL` | [IP Addresses And Networks](#ip-addresses-and-networks) |
| `url_scheme`, `url_path`, `url_decode` | `STRING` | [URLs](#urls) |
| `url_host`, `url_query`, `url_fragment`, `url_query_value` | optional `STRING` | [URLs](#urls) |
| `url_port` | optional `I64` | [URLs](#urls) |
| `url_query_values` | `VEC<STRING>` | [URLs](#urls) |
| `is_url` | `BOOL` | [URLs](#urls) |
| `abs`, `ceil`, `ceiling`, `floor`, `round`, `round_half_even`, `trunc`, `sign` | numeric `T` | [Numeric Functions](#numeric-functions) |
| `acos`, `asin`, `atan`, `atan2`, `cos`, `sin`, `tan`, `degrees`, `radians`, `exp`, `ln`, `log`, `log2`, `pow`, `power`, `sqrt` | `F64` | [Numeric Functions](#numeric-functions) |
| `round(x, digits)`, `round_half_even(x, digits)` | numeric `T` | [Precision Rounding](#precision-rounding) |
| `is_nan`, `is_finite`, `is_infinite` | `BOOL` | [Floating-Point Classification](#floating-point-classification) |
| `bitwise_and`, `bitwise_or`, `bitwise_xor`, `bitwise_not`, `shift_left`, `shift_right` | integer `T` | [Bitwise Functions](#bitwise-functions) |
| `bit_count` | `I64` | [Bitwise Functions](#bitwise-functions) |
| `date_part`, `date_diff`, `to_unix` | `I64` | [Datetime Functions](#datetime-functions) |
| `date_trunc`, `date_bin`, `date_add`, `from_unix`, `parse_datetime` | `DATETIME` | [Datetime Functions](#datetime-functions) |
| `format_datetime` | `STRING` | [Datetime Formats](#datetime-formats) |
| `[...]`, `array` | `ARRAY` | [Array And Vector Functions](#array-and-vector-functions) |
| `vec`, `list_range` | `VEC` | [Array And Vector Functions](#array-and-vector-functions) |
| `concat` over lists | `ARRAY` or `VEC` | [Array And Vector Functions](#array-and-vector-functions) |
| `list_reshape`, `list_transpose` | `ARRAY` | [Array And Vector Functions](#array-and-vector-functions) |
| `list_flatten` | `ARRAY` or `VEC` | [Array And Vector Functions](#array-and-vector-functions) |
| `count` over a list | `I64` | [Array And Vector Functions](#array-and-vector-functions) |
| `sum[::<type>]` over a list | optional chosen integer, `DECIMAL`, `F32` or `F64` type | [Result Types Of Totals](#result-types-of-totals) |
| `first`, `last`, `nth`, `min`, `max` over a list | optional element type | [Array And Vector Functions](#array-and-vector-functions) |
| `contains` over a list, `overlap` | `BOOL` | [Array And Vector Functions](#array-and-vector-functions) |
| `mean[::<type>]` | optional chosen `DECIMAL`, `F32` or `F64` | [Result Types Of Totals](#result-types-of-totals) |
| `dot` | element type or decimal product type | [Array And Vector Functions](#array-and-vector-functions) |
| `distance` | `F64` | [Array And Vector Functions](#array-and-vector-functions) |
| `list_add`, `list_sub`, `list_mul`, `list_div` | `ARRAY` or `VEC` | [List Arithmetic](#list-arithmetic) |
| `list_add_scalar`, `list_sub_scalar`, `list_mul_scalar`, `list_div_scalar`, `list_abs` | `ARRAY` or `VEC` | [List Arithmetic](#list-arithmetic) |
| `list_var_pop`, `list_var_samp`, `list_stddev_pop`, `list_stddev_samp`, `list_median`, `list_quantile` | optional `F64` | [List Statistics](#list-statistics) |
| `list_argmin`, `list_argmax` | optional `I64` | [List Statistics](#list-statistics) |
| `COUNT`, `COUNT_IF`, `APPROX_COUNT_DISTINCT` | `I64` | [Window Aggregates](#window-aggregates) |
| `BOOL_AND`, `BOOL_OR` | `BOOL` | [Window Aggregates](#window-aggregates) |
| `SUM[::<type>]` | chosen integer, `DECIMAL`, `F32` or `F64` type | [Result Types Of Totals](#result-types-of-totals) |
| `MIN`, `MAX`, `FIRST`, `LAST` | the argument's type | [Window Aggregates](#window-aggregates) |
| `COLLECT_VEC` | required `VEC` of the argument's exact type | [Window Aggregates](#window-aggregates) |
| `COLLECT_ARRAY` | required `ARRAY` of the argument's exact type and the count-only window width | [Window Aggregates](#window-aggregates) |
| `ARG_MIN`, `ARG_MAX` | the value's type | [Window Aggregates](#window-aggregates) |
| `AVG[::<type>]` | chosen `DECIMAL`, `F32` or `F64` | [Result Types Of Totals](#result-types-of-totals) |
| `VAR_POP`, `VAR_SAMP`, `STDDEV_POP`, `STDDEV_SAMP`, `COVAR_POP`, `COVAR_SAMP`, `CORR` | `F64` | [Window Aggregates](#window-aggregates) |
| `PERCENTILE_LINEAR_HISTOGRAM` | `F64` | [Linear Histogram Percentiles](#linear-histogram-percentiles) |
| `APPROX_QUANTILE` | `F64` | [Approximate Sketches](#approximate-sketches) |
| `APPROX_TOP_K` | `VEC` of the value's type | [Approximate Sketches](#approximate-sketches) |

## Example

This graph runs without any external system: a node's own HTTP endpoint receives access records,
a junction describes each one with the address, URL, JSON, datetime, conditional, identity, and hash
functions, and a window processor summarizes latency with exact and approximate aggregates. Create
the domain and select it:

```plexus
CREATE UNPACED DOMAIN functions_example;

USE functions_example;
```

Then declare the graph:

```plexus
BEGIN;

CREATE SCHEMA access_event (
  client STRING,
  url STRING,
  payload STRING,
  logged STRING,
  latency_ms I64
);

CREATE WIRE JSON SCHEMA access_wire MODE STRICT (
  client string,
  url string,
  payload string,
  logged string,
  latency_ms integer
);

CREATE WIRE JSON CODEC access_codec
  FROM WIRE SCHEMA access_wire
  TO SCHEMA access_event;

CREATE SCHEMA access_summary (
  client_address BYTES,
  client_subnet STRING,
  internal BOOL,
  host STRING OPTIONAL,
  campaign STRING OPTIONAL,
  customer_id I64 OPTIONAL,
  tags VEC<STRING> OPTIONAL,
  logged_at DATETIME,
  local_hour I64,
  latency_band STRING,
  event_id STRING,
  url_digest STRING
);

CREATE SCHEMA latency_window (
  requests I64,
  mean_latency F64,
  p90_latency F64,
  distinct_clients I64
);

CREATE RELAY access_events SCHEMA access_event UNPARAMETRIZED;

CREATE RELAY access_summaries SCHEMA access_summary UNPARAMETRIZED;

CREATE RELAY latency_windows SCHEMA latency_window UNPARAMETRIZED;

CREATE VHOST functions_edge access.example.com;

CREATE HTTP ENDPOINT access_ingress
  ON functions_edge
  PATH '/access';

CREATE HTTP ENDPOINT INGESTOR access_intake
  FROM access_ingress MODE NO ACK
  ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING access_codec
  TO access_events
    INHERIT ALL
    UNPARAMETRIZED
    FLUSH IMMEDIATE;

CREATE JUNCTION describe_access
  FROM access_events
  UNPARAMETRIZED
  TO access_summaries
    SET client_address = ip_from_string(input.client),
        client_subnet = ip_to_string(ip_trunc(output.client_address, IF ip_family(output.client_address) = 4 THEN 24 ELSE 48 END)),
        internal = ip_in_network(ip_unmap(output.client_address), '10.0.0.0/8'),
        host = url_host(input.url),
        campaign = url_query_value(input.url, 'utm_campaign'),
        customer_id = TRY_JSON_VALUE(input.payload, '$.customer.id'),
        tags = JSON_VALUE(input.payload, '$.tags'),
        logged_at = parse_datetime('%d/%b/%Y:%H:%M:%S %z', input.logged),
        local_hour = date_part('hour', output.logged_at, 'Europe/Berlin'),
        latency_band = CASE
          WHEN input.latency_ms < 100 THEN 'fast'
          WHEN input.latency_ms < 1000 THEN 'slow'
          ELSE 'stalled'
        END,
        event_id = uuid_v7(),
        url_digest = hex_encode(sha256(bytes_from_utf8(lower(trim(input.url)))))
    WHERE NOT output.internal OR output.latency_band != 'fast'
    FLUSH IMMEDIATE;

CREATE WINDOW PROCESSOR access_latency
  FROM access_events
  WIDTH 10s DURATION
  STEP 10s DURATION
  MAX STATE SIZE 1MiB
  UNPARAMETRIZED
  TO latency_windows
    SET requests = COUNT(input.client),
        mean_latency = AVG(input.latency_ms),
        p90_latency = APPROX_QUANTILE(input.latency_ms, 90, 64),
        distinct_clients = APPROX_COUNT_DISTINCT(input.client, 12);

COMMIT;
```

`describe_access` parses the client address once into the `BYTES` field `client_address` and
reads it back through `output.client_address`, so `client_subnet` and `internal` cost no second
parse. `TRY_JSON_VALUE` yields a typed null for a customer id that is not an integer, and every
extraction shares one parse of each payload. `local_hour` reads the local hour in Berlin from the
`logged_at` value an earlier assignment computed. The route drops fast internal requests.

Start the domain, subscribe to both outputs, each in its own terminal, and post three records:

```plexus
START;
```

```bash
nervix-cli --domain functions_example subscribe access_watch access_summaries
nervix-cli --domain functions_example subscribe latency_watch latency_windows

curl -X POST http://127.0.0.1:8080/access -H 'Host: access.example.com' \
  -H 'Content-Type: application/json' \
  -d '{"client":"203.0.113.9","url":"https://Shop.Example.com/landing?utm_campaign=spring&tag=a","payload":"{\"customer\":{\"id\":42},\"tags\":[\"new\",\"vip\"]}","logged":"25/Sep/2026:14:03:07 +0000","latency_ms":85}'
curl -X POST http://127.0.0.1:8080/access -H 'Host: access.example.com' \
  -H 'Content-Type: application/json' \
  -d '{"client":"10.1.2.3","url":"https://shop.example.com/cart","payload":"{\"customer\":{\"id\":\"c-7\"},\"tags\":[]}","logged":"25/Sep/2026:14:03:08 +0000","latency_ms":1450}'
curl -X POST http://127.0.0.1:8080/access -H 'Host: access.example.com' \
  -H 'Content-Type: application/json' \
  -d '{"client":"10.1.2.4","url":"https://shop.example.com/","payload":"{\"tags\":[\"x\"]}","logged":"25/Sep/2026:14:03:09 +0000","latency_ms":40}'
```

`access_summaries` receives the first two records, and the third, a fast internal request, is
filtered out. The subscription renders `BYTES` as base64 and omits a null optional field, and
`event_id` differs on every run:

```json
{"campaign":"spring","client_address":"ywBxCQ==","client_subnet":"203.0.113.0","customer_id":42,"event_id":"01a0d977-422d-7530-a7df-1f7cc335ffd8","host":"shop.example.com","internal":false,"latency_band":"fast","local_hour":16,"logged_at":"2026-09-25T14:03:07+00:00","tags":["new","vip"],"url_digest":"e3573155b66ec8947e80bc6a6cf1d8dc62108261d9d8c0b64906259bd7f47302"}
{"client_address":"CgECAw==","client_subnet":"10.1.2.0","event_id":"01a0d977-423f-7d17-820b-d2be58c6d798","host":"shop.example.com","internal":true,"latency_band":"stalled","local_hour":16,"logged_at":"2026-09-25T14:03:08+00:00","tags":[],"url_digest":"aebca4f73e8e9c15a3679803b396f37c61a468bf9e24a60a95fe1d6d1078131c"}
```

When the ten-second window closes, `latency_windows` receives one summary of all three requests.
Three latencies are within the quantile sketch's capacity of 64, so `p90_latency` is exact: rank
`0.9 * 2` interpolates between `85` and `1450`.

```json
{"distinct_clients":3,"mean_latency":525.0,"p90_latency":1177.0,"requests":3}
```
