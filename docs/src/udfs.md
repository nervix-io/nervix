# User-Defined Functions

*Plexus, the Nervix graph definition language.*

Plexus user-defined functions (UDFs) are domain-owned functions written in
[Roto](roto-language-reference.md) and invoked anywhere
an ordinary expression function can be used. They execute in process over Arrow columns: one UDF
invocation receives every message of a batch that reaches it, or, inside a conditional arm, only
the messages that select that arm, and column methods perform vectorized work without serializing
rows.

UDF creation is trusted-code administration, like uploading a WASM resource. Roto code is native
JIT-compiled code, not a sandbox for third-party programs.

See [Choosing An Extension Tier](filter-map-functions.md#choosing-an-extension-tier) before choosing
between builtins, Roto UDFs, and WASM processors.

Roto execution is synchronous. Nervix therefore runs every UDF-bearing expression behind the node's
data-path semaphore, including small Arrow batches and UDFs used while constructing branch keys, so
native UDF work never occupies an asynchronous runtime worker. Each execution holds one data-path
permit on a blocking thread while it runs, and a UDF that never returns holds only that permit.

The Roto language itself — syntax, types, functions, and `test` blocks — is covered by the
generated [Roto Language Reference](roto-language-reference.md), downloaded from upstream at the
exact Roto release Nervix embeds for `ROTO_0_13`; the language is developed at
[NLnetLabs/roto](https://github.com/NLnetLabs/roto).
The column types and operations available inside a UDF body are the Nervix-provided catalog
described on this page, not part of the Roto standard library.

## Declaration

```plexus,ignore
CREATE [IF NOT EXISTS] UDF <name>
  WITH ROTO_0_13
  ARGS (<argument> <type> [OPTIONAL], ...)
  RETURNS <type> [OPTIONAL]
  [VOLATILE]
  CODE $roto$
    fn <name>(...) -> ... {
        ...
    }
  $roto$;
```

A declaration has between one and eight arguments. Argument and return types use the schema type
grammar: every scalar type, `VEC<T>`, and `ARRAY<T, n>` are accepted. Code is bounded by the
committed `UDF_CODE_BYTES` cluster parameter, 64 KiB by default.
The declared signature must exactly match the named Roto entry function; implicit casts are never
inserted.

Dollar-quoted strings (`$$...$$` and `$tag$...$tag$`) are verbatim and may span lines. They are
valid wherever Plexus accepts a string literal.

For example:

```plexus
CREATE UDF risk_band
  WITH ROTO_0_13
  ARGS (score F64)
  RETURNS STRING
  CODE $roto$
    fn risk_band(score: F64Column) -> StringColumn {
        when_s(score.gt_s(0.9), "critical")
            .when_s(score.gt_s(0.7), "high")
            .otherwise_s("normal")
    }
  $roto$;
```

The Roto column names for scalar declarations are `U8Column`, `I8Column`, `U16Column`,
`I16Column`, `U32Column`, `I32Column`, `U64Column`, `I64Column`, `F32Column`, `F64Column`,
`BoolColumn`, `StringColumn`, `BytesColumn`, `DatetimeColumn`, `DurationColumn` and
`DecimalColumn`. A flat sequence uses the matching `Vec*Column`, including `VecBytesColumn`
and `VecDecimalColumn`. Deeper nesting uses `AnyColumn`. A bytes column carries Arrow
`Binary` values directly.

A duration column carries Arrow `Duration(Nanosecond)` values, each a signed 64-bit count of
nanoseconds, which Roto's `i64` holds exactly; no value is narrowed or rounded on the way in or out.
A UDF computes with a duration directly, with the operations listed under
[Roto column operations](#roto-column-operations), and writes a constant length of time with a
unit function:

```plexus
CREATE UDF padded_wait
  WITH ROTO_0_13
  ARGS (wait DURATION)
  RETURNS DURATION
  CODE $roto$
    fn padded_wait(wait: DurationColumn) -> DurationColumn {
        wait.add_s(millis(250))
    }
  $roto$;
```

## Calling UDFs

Calls use the dedicated, case-insensitive `udf::` qualifier and compose with fields, literals,
builtins, and other call sites:

```plexus
CREATE JUNCTION scoring FROM raw_events
  UNPARAMETRIZED
  TO scored_events
    SET band = udf::risk_band(message.score)
    WHERE udf::risk_band(message.score) != 'normal'
    FLUSH IMMEDIATE;
```

The Plexus compiler validates exact arity and types when the consuming model is created. Use an
explicit [conversion](filter-map-functions.md#conversions) when conversion is intended. An unqualified call never
resolves to a UDF. The separate namespace allows a UDF name to equal a builtin name without
changing either call when a later Nervix version adds builtins. Results retain the maximum
sensitivity of their arguments.

Roto `test` blocks execute during `CREATE UDF`. If any test rejects, creation fails with
`Roto test block failed` and the UDF is not persisted.

The web console's **Create → Roto UDF** form edits ordered arguments and the result with the exact
schema types, optional flags, volatility, and a source editor that keeps the function and its test
blocks verbatim. It renders the completed Model as canonical Plexus and shows **Completed** only
after compilation and all Roto tests succeed. A rejected test leaves the entered declaration and
source in the form for correction.

## Compile budget

Compiling one UDF and running its `test` blocks must take no longer than the committed
`UDF_COMPILE_BUDGET` [cluster parameter](sizing.md#model-and-session-limits), 10 seconds by
default. Change it with `ALTER CLUSTER SET UDF_COMPILE_BUDGET = 30s;`. A function that takes longer
refuses `CREATE UDF` with
`Roto compile and test budget udf-compile-budget (<budget>) was exceeded`, and the UDF is not
persisted. The budget is a cluster parameter because exceeding it refuses the statement. Every
compilation is held to the committed value: the one that validates `CREATE UDF`, and the one each
node runs when it activates or rebuilds the UDF's domain.

The budget is measured on the wall clock of the node that compiles, once compilation and the tests
have finished, so its verdict depends on that node's speed and load: a slower or busier node can
refuse a function that a faster one accepts. It cannot stop a test that never ends. A change
rechecks no committed UDF. A node keeps the functions it compiled while it runs their domain and
their source is unchanged, so a lowered budget judges only the compilations that start after it: a
new or changed UDF, and a node that compiles the domain again after the node restarts or the domain
stops and starts. A function that no longer fits fails that node's installation of its domain until
the budget is raised again.

## Nulls, errors, and volatility

`OPTIONAL` controls boundary nullability; it does not change the Roto column type.

- A null row in a non-optional argument strictly produces a null result row without exposing that
  row to the UDF.
- An optional argument exposes its validity bitmap so the body can use null-aware operations.
- A non-optional result may contain nulls only for strict-propagation rows or rows carrying a
  side error. Any other null is a batch error.
- Checked column operations and `reject_where_s` add per-row errors to the same channel used by
  builtins, so the owning route's error arms apply.
- A Roto trap, invalid result type or row count, or watchdog expiry is a whole-batch error.

Every call of a compiled UDF has a watchdog, the node capability `--udf-watchdog`
(`NERVIX_UDF_WATCHDOG`), 5 seconds by default. A call whose native code returns later than the
watchdog fails its whole batch with `watchdog expired after <watchdog>`, a
[whole-batch failure](errors-and-diagnostics.md#whole-batch-and-node-failures) of the node that
runs the call. Each node judges the calls it runs by its own value, which `DESCRIBE CLUSTER` shows
as `udf-watchdog=` in that node's capability claim; changing it requires restarting the node.

The watchdog detects an overrun after native code returns; Roto provides no in-process
preemption. A non-terminating UDF holds one data-path permit, and the blocking thread it runs on,
permanently. The watchdog converts a late completion into a whole-batch error, but it cannot
reclaim a permit from native code that never returns. A node whose data-path permits are all held
holds further UDF-bearing executions back, waiting for a permit as every job does, and so are its
JAQ transformations, model runs and WASM state renders, which share the semaphore; the node's
relay, control and bulk work keeps its own workers throughout, and password work keeps its own
semaphore, so operators can still log in.

Treat trusted authorship, code review, and passing Roto `test` blocks as admission policy. The
data-path semaphore has one permit for each CPU by default, set by the node capability
`--execution-data-path-permits`, shares those permits with JAQ transformations, inferencer model
runs and WASM state renders, and is not a Plexus setting. Limit concurrent UDF-bearing paths or
isolate them onto separate Nervix processes when one workload could hold every data-path permit.
See [Capacity Planning For Parametrized Graphs](capacity-planning.md).

Non-terminating or third-party code must stay on the isolated WASM processor path.

UDFs are deterministic unless declared `VOLATILE`. Only a volatile UDF can call `now()`,
`rand_f64()`, or `uuid_v4()`. `now()` uses the execution-local domain clock. Deterministic calls
may be reused within one compiled expression; volatile calls are evaluated at every occurrence.
User code is never executed by constant folding.

## Roto column operations

Column methods operate elementwise and preserve the input row count. An `_s` method broadcasts a
Roto scalar over the column.

The `ROTO_0_13` catalog currently includes:

- integer and floating columns: `add`, `sub`, `mul`, `div`, their `_s` forms, `eq`, `lt`, `gt`,
  their `_s` forms, and batch `min`/`max`;
- boolean columns: `and`, `or`, `not`, plus string-column `select`;
- string columns: `trim`, `contains_s`, `regexp_replace`, and the slow-path `get`;
- `I64Column.cast_f64()` and `DatetimeColumn.lt_s(Timestamp)`;
- duration columns: `add` and `sub` with another duration column and their `_s` forms with a
  `Duration`, `mul_s` and `div_s` by an `i64`, `eq`, `lt`, `gt` and their `_s` forms, batch
  `min`/`max` as a `Duration`, and `nanos()`, which gives the same values as an `I64Column` of
  nanoseconds without copying them. A duration multiplied by a duration is not a length of time,
  so no such operation exists;
- `Duration` constants: `nanos`, `micros`, `millis`, `seconds`, `minutes`, `hours` and `days`,
  each taking an `i64` count of its unit, such as `seconds(30)`. A UDF that defines a function of
  one of these names keeps its own;
- [decimal columns](#decimal-columns): `add`, `sub`, `mul`, `eq`, `lt`, `gt`, `neg`,
  `rescale` and `text`. A string column reads decimal text with `decimal`;
- `VecStringColumn.contains_s`;
- string `coalesce`, `when_s(...).when_s(...).otherwise_s(...)`, and `reject_where_s`;
- `ColumnBuilder.bool`, `push`, `push_null`, and `finish` for explicit per-row fallback code;
- volatile `now`, `rand_f64`, and `uuid_v4`.

Arithmetic overflow, division by zero, and explicit rejection produce per-row errors. A duration
result beyond the 64-bit nanosecond range, about 106,751 days either side of zero, is an overflow
like any other. Invalid scalar configuration such as a malformed regular expression, or a
`Duration` constant outside that range such as `days(200000)`, fails the batch.

Use column operations whenever possible. `get` and a builder are the explicit slow path for logic
that has no vectorized kernel.

### Decimal columns

Use `DecimalColumn` for any `DECIMAL<p, s>` argument or result. Nervix keeps the exact Arrow
column, through 38 digits in `Decimal128` and through 76 in `Decimal256`. The Plexus signature
defines the argument and return precision and scale. Roto's scalar integers go up to 64 bits, so
the decimal operations work on whole columns. A flat list of decimals passes through
`VecDecimalColumn` with its element precision and scale intact.

- `left.eq(right)`, `left.lt(right)` and `left.gt(right)` compare the exact numbers, including
  across different precisions, scales and widths. `19.90` and `19.9000` compare equal.
- `left.add(right)`, `left.sub(right)` and `left.mul(right)` compute exact results with the
  same [result digit rules as decimal expressions](filter-map-functions.md#decimal-arithmetic).
  `value.neg()` changes the sign and keeps the digits.
- `value.rescale(precision, scale, rounding)` changes the digits explicitly. Use `"exact"`
  when all digits must survive. Call it before returning an arithmetic result whenever its digits
  differ from the declaration. A result column's type must match the declared return type.
- `value.text()` writes canonical text with every digit of the scale, for example `"19.90"`
  at scale 2. `text.decimal(precision, scale)` reads decimal text exactly into the given type.

To round to fewer decimal places, choose one of these modes. The examples rescale `2.125` and
`-2.125` to two decimal places.

| Mode | Rule | `2.125` | `-2.125` |
| --- | --- | ---: | ---: |
| `"up"` | Round toward positive infinity | `2.13` | `-2.12` |
| `"down"` | Round toward negative infinity | `2.12` | `-2.13` |
| `"toward_zero"` | Drop the extra places | `2.12` | `-2.12` |
| `"half_away_from_zero"` | Round to the nearest value, taking a tie away from zero | `2.13` | `-2.13` |
| `"half_even"` | Round to the nearest value, taking the even last digit in a tie | `2.12` | `-2.12` |

Nulls stay null. Overflow, invalid decimal text and loss of digits in an exact change of scale
fail the affected row. An invalid precision, scale or rounding mode fails the call. A product whose
combined scale exceeds the maximum for its result width also fails the call. Rescale an operand
explicitly first if the calculation needs fewer places.

## Introspection and lifecycle

```plexus
SHOW UDFS;
DESCRIBE UDF risk_band;
SHOW CREATE UDF risk_band;
DROP UDF risk_band;
```

`DESCRIBE UDF` reports the language tag, signature, volatility, content hash, and referencing
nodes. `SHOW CREATE` preserves the Roto source bytes and chooses a safe dollar-quote delimiter.
Dropping a UDF is rejected while a stored model references it.

Changing a UDF body means dropping the old UDF and recreating it, and the drop is rejected until
every referencing model has been removed. While a node references a UDF, that node's UDF semantics
are fixed by the UDF content hash reported by `DESCRIBE UDF`. A UDF body change quiesces the domain
because its callers are spread across the graph.

Roto source is persisted; native JIT output is rebuilt in memory during domain activation. A
server that does not support a stored language tag rejects activation rather than reinterpreting
the source.

Nervix does not currently expose per-UDF invocation, latency, or row-error metrics.
