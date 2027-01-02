# Schemas And Codecs

Nervix separates internal runtime schema from wire schema.

## Internal Schemas

An internal schema describes the typed runtime record:

```plexus
CREATE IF NOT EXISTS SCHEMA notification (
  user_id U32,
  created_at DATETIME,
  payload STRING OPTIONAL,
  cpu_last_64 ARRAY<F32, 64>,
  image ARRAY<F32, 3, 224, 224>,
  detections VEC<ARRAY<F32, 6>> OPTIONAL
);
```

Schemas must declare at least one field.

A schema may name a field with any word, keywords included. An expression writes a field named like
a [reserved word](filter-map-functions.md#reserved-words) between backticks where it stands bare,
and as it is after a scope such as `input.`.

A field has one of these types, the values Nervix stores in runtime records and uses for
subscription matching and processor logic:

| Type | Holds |
| --- | --- |
| `U8`, `U16`, `U32`, `U64` | An unsigned integer of that many bits |
| `I8`, `I16`, `I32`, `I64` | A signed integer of that many bits |
| `F32`, `F64` | An IEEE 754 floating-point number |
| `BOOL` | True or false |
| `STRING` | UTF-8 text |
| `BYTES` | Arbitrary octets |
| `DATETIME` | A UTC instant with nanosecond precision |
| `DURATION` | A signed length of time with nanosecond precision, described under [Durations](#durations) |
| `DECIMAL<p, s>` | An exact decimal number of `p` digits, `s` of them after the point, described under [Decimals](#decimals) |
| `ARRAY<T, D1, ..., Dn>` | A fixed rectangular array |
| `VEC<T>` | A variable-length sequence |

`BYTES` holds arbitrary octets in an Arrow `Binary` column. It is distinct from `STRING`. Use
`bytes_from_utf8` and `bytes_to_utf8` for explicit text conversion, or `hex_decode` and
`base64_decode` for encoded text. A `CAST` never converts between `BYTES` and text. `BYTES` may be a
deduplication or reordering key, ordered lexicographically by octet, but branch key schemas cannot
contain `BYTES`, including nested `ARRAY` or `VEC` elements.
Lookup schemas, materialized-state dependencies, generator source relays, and window aggregate
arguments cannot contain `BYTES`; their declarations fail validation. `LOOKUP_HASH_MAP` key
expressions also cannot produce `BYTES`.

`ARRAY<T, D1, ..., Dn>` is a fixed rectangular array. Each dimension maps to one
nested Arrow `FixedSizeList` level, so `ARRAY<F32, 2, 3>` maps to
`FixedSizeList<FixedSizeList<Float32, 3>, 2>` and remains a 2-by-3 value.
`VEC<T>` is a variable-length sequence and maps to Arrow `List<T>`. The element
type is recursive, so fixed and variable axes can be mixed, for example
`VEC<ARRAY<F32, 6>>` and `ARRAY<VEC<STRING>, 4>`.

List elements are required at every depth. `OPTIONAL` applies to the whole list field.
A sequence in one list stays together within its record when a batch is split. A window can
produce that field from its retained rows. [Window Aggregates](filter-map-functions.md#window-aggregates).

`ARRAY` and `VEC` are distinct and are never implicitly converted. An expression converts a list's
container or element type with an explicit [conversion](filter-map-functions.md#lists) to the full
target list type.
see [Lists](filter-map-functions.md#lists). Every fixed
axis must have a positive length no greater than 2147483647, the largest length
an Arrow `FixedSizeList` carries, fixed arrays must contain exactly that many
elements at runtime, and dense multidimensional values must retain their nested
shape. JSON and CBOR represent both with nested arrays. An AVRO wire schema
declares the item type of each array level, and Nervix writes exactly that item
schema; see [List Fields](#list-fields).

Append `OPTIONAL` to either an internal schema field or a wire schema field when the value may be absent. Optional fields are omitted from runtime records and emitted JSON payloads when no value is present.

### Durations

A `DURATION` is a length of time: a signed 64-bit count of nanoseconds, in an Arrow
`Duration(Nanosecond)` column. It holds up to 106,751 days, 23 hours, 47 minutes and a little over
16 seconds either side of zero. It is signed because the difference of two instants can be negative.
Declare a field that holds a wait, a timeout, an age or an elapsed time as a `DURATION`, so that
nobody who reads it has to know a number's unit:

```plexus
CREATE SCHEMA attempt (
  id STRING,
  started_at DATETIME,
  finished_at DATETIME,
  backoff DURATION,
  retries VEC<DURATION> OPTIONAL
);
```

- **Writing one.** An expression writes a
  [duration literal](filter-map-functions.md#duration-literals), such as `30s`, `250ms` or `1h 30m`,
  and unary minus makes it negative, `-30s`. The same literal binds a `DURATION` branch key field in
  a subscription or a `DESCRIBE RELAY`, `WHERE (window = 5m)`, and names one in a
  [state read](state-inspection.md#filtering-with-where-and-seeks), `WHERE branch.window = 5m`. Every unit
  has a fixed length and a day is 24 hours, so no literal, duration function or codec counts months
  or years.
- **Reading one.** Text, the CLI, the web console and the JSON text of a row show a duration as its
  literal, `1h 30m`, zero as `0s` and a length below zero with a leading `-`, `-250ms`.
- **Comparing.** Durations order by length, so a shorter one comes before a longer one and a
  negative one before zero. Comparisons, sets, ranges, `greatest`, `least` and `clamp`, list
  functions, and the window aggregates `MIN`, `MAX`, `ARG_MIN`, `ARG_MAX`,
  `APPROX_COUNT_DISTINCT` and `APPROX_TOP_K` take them.
- **Calculating.** Durations add, subtract and negate, a duration moves a `DATETIME`, and the
  difference of two `DATETIME` values is a duration
  ([Duration And Datetime Arithmetic](filter-map-functions.md#duration-and-datetime-arithmetic)).
  [`date_bin`](filter-map-functions.md#datetime-functions) takes a duration literal as the width of
  its bins. A duration is not a number: an expression takes no `*`, `/` or `%` of one, and `SUM`,
  `AVG` and the other numeric aggregates refuse it. A Roto UDF can multiply and divide one by a
  whole number ([Roto column operations](udfs.md#roto-column-operations)).
- **Converting.** No cast or parse reads a duration from a number, text or
  `DATETIME`, or turns one into them. `duration_floor`, `duration_ceil` and `duration_round` count a
  duration's whole units, and `to_duration` makes one from a count of them, each with the unit and
  the rounding written out
  ([Durations As Whole Units](filter-map-functions.md#durations-as-whole-units)).
- **Range.** Every calculation is checked: a result longer than a `DURATION` holds fails its own
  message with an `overflow` error, and is never wrapped or rounded.
- **Keys and state.** A `DURATION` may be a branch key field, a deduplication or reordering key, a
  hash map key and an element of an `ARRAY` or `VEC`. It keeps its exact value through relays and
  between nodes, in processor and materialized state, and through backup and restore.

A `DURATION` crosses each edge of Nervix in one declared form. An edge that cannot carry one refuses
it when the statement is created, with the field named:

| Edge | A `DURATION` there |
| --- | --- |
| `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` codecs | ISO 8601 text or a number of a unit, as the field's `ENCODE` rule says; a codec without the rule is refused ([Duration Rules](#duration-rules)) |
| `JAQ` and `PROTOBUF` codecs | ISO 8601 text in the JSON view their programs read and write |
| Client sessions: subscription rows, state reads and branch keys | A signed 64-bit count of nanoseconds in its own cell, which every [client library](client-libraries.md) reads without conversion ([Sessions](sessions.md)) |
| Client ingestors and client emitters | An Arrow `Duration(Nanosecond)` column |
| WASM processors | An Arrow `Duration(Nanosecond)` column the guest reads and returns ([WASM Processor Guests](wasm-processor-guests.md#init-payload)) |
| Roto UDFs | A `DurationColumn` argument or result ([User-Defined Functions](udfs.md#declaration)) |
| `VALUES` of database, Iceberg and OTEL emitters | Refused, alone and as a list element: each column declares it rejected, and an OTEL field takes its own exact type ([Emitters](emitters.md#direct-emitter-values)) |
| Header writes, and the envelope expressions and properties of an emitter | Refused: each takes its own exact type, and none takes a `DURATION` |
| Inferencer tensors | Refused: a tensor takes `F32` values |

To write a duration where an edge refuses it, convert it to a whole number of a unit and name the
unit in the destination: `'wait_ms' = duration_round('millisecond', input.wait)`.

A length of time that is a fixed part of a clause, such as `FLUSH EACH 100ms`, `TTL 5m` or
`DELAY 5s`, is not a `DURATION` value: no expression computes it, and it is never negative. It is
written in the wider [clause form](domains-and-time.md#duration-literals), which also reads
spellings such as `5min`.

### Decimals

A `DECIMAL<p, s>` holds a number exactly: `p` digits in all, from 1 to 76, and `s` of them after
the point, from 0 to `p`. Both are written. A price of up to eight digits before the point and two
after it is a `DECIMAL<10, 2>`; `19.99` stays `19.99` through every relay, key, state and client,
where an `F64` would hold only the nearest binary fraction. A decimal has no NaN and no infinity.
A decimal of up to 38 digits is carried in an Arrow `Decimal128` column and one of more in a
`Decimal256` column; Arrow's narrower decimals are not used.

```plexus
CREATE SCHEMA quote (
  id STRING,
  price DECIMAL<10, 2>,
  notional DECIMAL<40, 4>,
  fees VEC<DECIMAL<10, 2>> OPTIONAL
);
```

Each pair of digits is a type of its own: `DECIMAL<10, 2>` and `DECIMAL<12, 2>` are different
types, so a field, a list element and the result of `CASE` hold one exact decimal type. A pair
outside the bounds is refused where it is written, naming the bound: `invalid DECIMAL precision
'77': precision 77 is outside 1 to 76, the digits a decimal holds`, or `invalid DECIMAL scale
'11': scale 11 is above precision 10: no more digits come after the point than the decimal holds
in total`.

- **Writing one.** A decimal enters a graph as an Arrow decimal column of its field's digits through
  a [client ingestor](ingestors.md#client-ingestors), a JSON number, or a native AVRO or CBOR
  decimal. See [Decimal Wire Fields](#decimal-wire-fields). A value whose unscaled integer
  holds more digits than the precision is refused with the batch, before any row is read, wherever such
  a column enters a node: a client's batch, a peer's stream, a stored checkpoint or a restored
  archive. A route copies, compares, selects and calculates decimals. Write an exact constant in an
  expression as `PARSE::<DECIMAL<10, 2>>('19.99')`, including in a subscription's `WHERE` predicate.
  [`DESCRIBE RELAY`](sessions.md) names the branch of a decimal key field with its text, read
  exactly as the field's digits hold it, `WHERE (price = '19.9')`, which names the same branch as
  `'19.90'`; text with more digits than the field holds is refused rather than rounded. A state
  read's branch selection takes no decimal key field yet, as it takes no `DATETIME`.
- **Reading one.** Text, the CLI, the web console, `SHOW … STATE` and the JSON text of a row show
  a decimal in its canonical form: every digit of its scale written, no exponent, a leading `-`
  below zero and no negative zero, so `DECIMAL<10, 2>` values read `19.90`, `-0.05` and `0.00`.
- **Comparing.** `=`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `BETWEEN` and `IN`
  compare decimals of any digits by their numbers, so `19.9` of a `DECIMAL<10, 1>` equals `19.90`
  of a `DECIMAL<40, 4>`, across both storage widths. `CASE`, `IF`, `coalesce`, `nullif`,
  `greatest`, `least` and `clamp` take one exact decimal type. A decimal and a number of another
  kind are refused: `input.price > input.amount` with an `F64` `amount` does not compile.
- **Lists.** An `ARRAY` or `VEC` of decimals takes `sum` (into any decimal with at least the
  element's scale), `mean` (into any decimal, `F32`, or `F64`), `list_add`, `list_sub`, `list_mul`,
  `list_div` and their `_scalar` forms, `list_abs`, `dot` (returning the decimal product type),
  `distance`, `list_var_*`, `list_stddev_*`, `list_median`, `list_quantile`, `list_argmin`,
  `list_argmax`, and every element-agnostic list function (`contains`, `min`, `max`, `first`,
  `last`, `count`, `list_range`, `concat`, shape functions).
- **Converting.** `PARSE` reads decimal text exactly. `CAST` changes the scale and precision when
  the value fits exactly, and converts between decimals, integers and floats by the rules in
  [Conversions](filter-map-functions.md#conversions). The same rules apply to list elements.
- **Calculating and aggregating.** `+`, `-`, `*`, `/` and `%` combine decimals of any digits into a
  decimal whose digits follow from theirs. Every result is exact, except that `/` cuts the digits
  beyond its own. Unary `-`, `abs`, `sign`, `floor`, `ceil`, `trunc`, `round` and
  `round_half_even` keep the type of their argument. A result with more digits than its type holds
  fails its own message. `SET tax = CAST(round(input.price * input.tax_rate, 2))` fills a
  `DECIMAL<10, 2>` field and says how the digits beyond the cents are rounded. [Decimal
  Arithmetic](filter-map-functions.md#decimal-arithmetic) gives the digits of every result. Window
  processors aggregate decimals with exact `SUM` (into any decimal with at least the argument's
  scale) and exact decimal `AVG` (from decimals or integers), exact `MIN`, `MAX`, `ARG_MIN`,
  `ARG_MAX`, `FIRST`, `LAST`, `COLLECT_VEC`, `COLLECT_ARRAY`, `APPROX_COUNT_DISTINCT` and
  `APPROX_TOP_K`, and closest-`F64` float `AVG`, variances, standard deviations, covariances,
  `CORR`, `APPROX_QUANTILE` and `PERCENTILE_LINEAR_HISTOGRAM`. See [Window
  Aggregates](filter-map-functions.md#window-aggregates).
- **Keys and state.** A decimal may be a branch key field, a deduplication or reordering key, a
  hash-map key or value, a value a correlator's condition compares, and an element of an `ARRAY`
  or `VEC`. A hash-map lookup for `19.9` finds the same key as `19.90`. One number of one
  decimal type has one stored form, so equal decimals are equal keys, and decimal keys of one type
  order as their numbers do. A decimal keeps its exact value through relays and between nodes,
  in processor and materialized state, and through backup and restore.

A `DECIMAL` crosses each edge of Nervix in one declared form, or is refused when the statement is
created, with the field named:

| Edge | A `DECIMAL` there |
| --- | --- |
| Client sessions: subscription rows, state reads and branch keys | Its unscaled integer, 16 bytes up to 38 digits and 32 above, in its own cell, the field's type naming its digits ([Client Session Protocol](client-session-protocol.md)); every [client library](client-libraries.md) reads its host's exact decimal |
| Client ingestors and client emitters | An Arrow `Decimal128` or `Decimal256` column of the field's digits |
| `WIRE AVRO` | `decimal<p, s>` with matching precision and scale, or `int` / `long` with `ENCODE <field> AS FIXED POINT <n>`, including as an `array` item |
| `WIRE CBOR` | `decimal` (native CBOR decimal fraction, scalar only), or `integer` / `array` with `ENCODE <field> AS FIXED POINT <n>` |
| `WIRE JSON` | An exact `number` (including inside a JSON `array`), or an `integer` / `array` with `ENCODE <field> AS FIXED POINT <n>` |
| `JAQ` and `PROTOBUF` codecs | A number in the program's view. The [format's representation](#value-fidelity) determines which numbers survive |
| `SYSLOG` codec | Refused when the codec is declared, with the decimal field named |
| WASM processors | An Arrow column with the field's exact precision and scale, including list elements. An oversized value a guest generates fails its row on that output ([WASM Processor Guests](wasm-processor-guests.md#batch-envelope)) |
| Roto UDFs | A `DecimalColumn` argument or result. A flat list uses `VecDecimalColumn` ([User-Defined Functions](udfs.md#decimal-columns)) |
| `VALUES` of ClickHouse, PostgreSQL, MySQL, MongoDB, Snowflake and Iceberg emitters | Exact decimal values and lists, subject to [each store's precision and scale rules](emitters.md#decimal-columns) |
| `VALUES` of Elasticsearch emitters | Refused, alone and as a list element |
| OTEL fields and attributes, header writes, and the envelope expressions and properties of an emitter | Refused: each takes its own exact type, and none takes a `DECIMAL` |
| Inferencer tensors | Refused: a tensor takes `F32` values |
| State-table `WHERE` conditions on `DECIMAL` `branch.<field>` or `state.<column>` columns | Exact decimal comparisons via `PARSE::<DECIMAL<p, s>>(...)` or integer `CAST`; leading branch-key equality and range seeks work ([Filtering with WHERE and seeks](state-inspection.md#filtering-with-where-and-seeks)) |

## Wire Schemas

Wire schemas describe the serialized format on the transport side.

Declared wire schemas are either `STRICT` or `LOOSE`. Strict wire schemas reject payload fields
that are not declared by the wire schema. Loose wire schemas accept extra payload fields and drop
them before decoding into the internal schema.

JSON wire schema:

```plexus
CREATE IF NOT EXISTS WIRE JSON SCHEMA notification_wire MODE STRICT (
  user_id integer,
  created_at string,
  payload string OPTIONAL
);
```

CBOR wire schema:

```plexus
CREATE IF NOT EXISTS WIRE CBOR SCHEMA notification_wire MODE LOOSE (
  user_id integer,
  created_at text,
  payload bytes OPTIONAL
);
```

AVRO wire schema:

```plexus
CREATE IF NOT EXISTS WIRE AVRO SCHEMA notification_wire MODE STRICT (
  user_id LONG,
  created_at STRING,
  payload STRING OPTIONAL,
  latencies array<double> OPTIONAL
);
```

JSON, CBOR, and AVRO wire schemas must declare at least one field.

JSON fields declare `string`, `number`, `integer`, `boolean`, or `array`. CBOR fields declare
`integer`, `float`, `boolean`, `text`, `bytes`, `decimal`, or `array`. AVRO fields declare
`boolean`, `int`, `long`, `float`, `double`, `string`, `bytes`, `decimal<p, s>`, or `array<item>`,
where `item` is any AVRO type of this list, arrays included. A JSON or CBOR
`array` is bare, because neither format types the items of an array; an AVRO array always names its
item type, because the Avro schema it describes does. Keywords are case-insensitive; canonical
definitions print the types in uppercase, such as `ARRAY<ARRAY<DOUBLE>>`.

| Wire type | Internal type |
| --- | --- |
| JSON `integer` | `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`; `DECIMAL<p, s>` with `ENCODE field AS FIXED POINT <n>` |
| JSON `number` | `F32`, `F64`, `DECIMAL<p, s>` (without an encoding rule) |
| CBOR `integer` | `U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`; `DECIMAL<p, s>` with `ENCODE field AS FIXED POINT <n>` |
| CBOR `float` | `F32`, `F64` |
| JSON, CBOR or AVRO `boolean` | `BOOL` |
| CBOR `text` | `STRING`; `DATETIME` with `ENCODE field AS RFC3339`; `DURATION` with `ENCODE field AS ISO8601` |
| CBOR `bytes` | `BYTES`, without an encoding rule |
| CBOR `decimal` | `DECIMAL<p, s>` of any supported precision and scale, without an encoding rule |
| JSON or AVRO `string` | `STRING`; `DATETIME` with `ENCODE field AS RFC3339`; `BYTES` with `ENCODE field AS BASE64`; `DURATION` with `ENCODE field AS ISO8601` |
| JSON or CBOR `integer`, JSON `number`, CBOR `float` | also `DURATION`, with `ENCODE field AS NANOS`, `MICROS`, `MILLIS` or `SECONDS` |
| AVRO `int` | `I32`; `DECIMAL<p, s>` with `ENCODE field AS FIXED POINT <n>` |
| AVRO `long` | `I64`; `DURATION` with `ENCODE field AS NANOS`, `MICROS`, `MILLIS` or `SECONDS`; `DECIMAL<p, s>` with `ENCODE field AS FIXED POINT <n>` |
| AVRO `float` | `F32` |
| AVRO `double` | `F64`; `DURATION` with `ENCODE field AS NANOS`, `MICROS`, `MILLIS` or `SECONDS` |
| AVRO `bytes` | `BYTES`, without an encoding rule |
| AVRO `decimal<p, s>` | `DECIMAL<p, s>` with the same precision and scale, without an encoding rule |
| JSON or CBOR `array` | `ARRAY` or `VEC` of any depth whose innermost elements bind as described in [List Fields](#list-fields) |
| AVRO `array<item>` | `ARRAY` or `VEC` nested exactly as deep as the declared arrays, whose innermost element type `item` binds as an AVRO field of that type would |

Integer decoding checks the internal type's range. AVRO bindings are exact at every depth: for
example, an `int` field binds an `I32` field, and an `array<int>` field binds a `VEC<I32>` or an
`ARRAY<I32, n>`. An encoding rule declares the representation of a value its wire type does not
carry natively: text, or for a `DURATION` text or a number of a unit
([Duration Rules](#duration-rules)). It is part of the codec's declaration, never a runtime encoding
mode.

### List Fields

A list field's elements are bound the way a scalar field of the innermost element type is, in
every format. A codec's `ENCODE <field> AS <rule>` on a list field governs its innermost scalar
elements, at any nesting depth, and only those elements:

| Innermost internal element | JSON `array` element | CBOR `array` element | AVRO innermost item |
| --- | --- | --- | --- |
| `U8` through `U64`, `I8` through `I64` | integer | integer | `int` for `I32`, `long` for `I64`; no item binds the other widths |
| `F32`, `F64` | number | float | `float` for `F32`, `double` for `F64` |
| `BOOL` | boolean | boolean | `boolean` |
| `STRING` | string | text | `string` |
| `DATETIME` | RFC 3339 string, with `ENCODE <field> AS RFC3339` | RFC 3339 text, with `ENCODE <field> AS RFC3339` | `string`, with `ENCODE <field> AS RFC3339` |
| `BYTES` | base64 string, with `ENCODE <field> AS BASE64` | byte string, without a rule | `bytes` without a rule, or `string` with `ENCODE <field> AS BASE64` |
| `DURATION` | ISO 8601 string with `ENCODE <field> AS ISO8601`, or a number with a unit rule | ISO 8601 text with `ENCODE <field> AS ISO8601`, or a number with a unit rule | `string` with `ENCODE <field> AS ISO8601`, or `long` or `double` with a unit rule |
| `DECIMAL<p, s>` | number without a rule, or integer with `ENCODE <field> AS FIXED POINT <n>` | native integer with `ENCODE <field> AS FIXED POINT <n>` | `decimal<p, s>` with matching digits (no rule), or `int` / `long` with `ENCODE <field> AS FIXED POINT <n>` |

```plexus
CREATE SCHEMA capture (stamps VEC<DATETIME>, chunks VEC<BYTES>, matrix ARRAY<F64, 2, 3>);
CREATE WIRE JSON SCHEMA capture_json MODE STRICT (stamps array, chunks array, matrix array);
CREATE WIRE JSON CODEC capture_json_codec FROM WIRE SCHEMA capture_json TO SCHEMA capture
  ENCODE stamps AS RFC3339, chunks AS BASE64;
CREATE WIRE AVRO SCHEMA capture_avro MODE STRICT (
  stamps array<string>,
  chunks array<bytes>,
  matrix array<array<double>>
);
CREATE WIRE AVRO CODEC capture_avro_codec FROM WIRE SCHEMA capture_avro TO SCHEMA capture
  ENCODE stamps AS RFC3339;
```

A `DURATION` element takes any [duration rule](#duration-rules). A JSON or CBOR `array` declares no
number type, so under a unit rule each element is read from the number it holds and written in the
form that fits it: a whole number of the unit as an integer, any other value as a float. An AVRO
`array<long>` or `array<double>` holds its elements as its items say.

Validation refuses a codec, naming the codec and the field, when a list element has no exact
binding: an AVRO item type other than the element's, an AVRO array nested more or less deeply than
the internal `ARRAY` and `VEC` layers, a `DATETIME`, `BYTES` or `DURATION` element without the rule
its wire type needs, or a `BASE64` rule on elements the format carries as native bytes. The decoder checks
every element against the representation its type and rule require, and the encoder writes each
element in that representation, so the shapes and fixed lengths of the internal type hold on both
paths.

In CBOR, an integer is range-checked for its internal width. A float is decoded as a CBOR float,
including non-finite values. `DATETIME` uses RFC 3339 text, and `DURATION` ISO 8601 text or a number
of a unit, each under an explicit codec rule. CBOR byte strings carry `BYTES` directly. Tags are
reserved for declared [decimal fields](#decimal-wire-fields). An unrecognized tag, non-text map
key, duplicate map key, or null in a required field is a decode error. `OPTIONAL`
permits a missing or null field. `MODE STRICT` rejects undeclared fields, and `MODE LOOSE` ignores
them after validating their CBOR structure.

The web console's **Create** menu provides structured editors for internal schemas and each of
these three declared wire formats. Internal collection controls build nested `ARRAY` and `VEC`
types from an exact scalar type. The AVRO form builds `array<item>` the same way, wrapping the
item type it picks in one array per level, and the JSON and CBOR forms offer their bare `array`.
Field order, `OPTIONAL`, `SENSITIVE`, wire mode, and exact format
are preserved in the completed Model and its canonical command. See [Web Console](client-tools-web-console.md).

SYSLOG is different: it is a predefined singleton wire schema whose shape comes from the syslog
protocol. It has no user-defined name, `CREATE WIRE` declaration, mode, field list, `ALTER`, or
`DROP` lifecycle. A codec references it directly:

```plexus
CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
```

Its fixed field contract is documented in [Syslog](syslog.md).

### Decimal Wire Fields

For a payment with a price of `12.30`, bind a JSON `number` or the format's native decimal type
to a `DECIMAL<10, 2>` field. The codec reads and writes the price exactly.

```plexus
CREATE SCHEMA payment (id STRING, price DECIMAL<10, 2>);
CREATE WIRE JSON SCHEMA payment_json MODE STRICT (id string, price number);
CREATE WIRE JSON CODEC payment_json_codec FROM WIRE SCHEMA payment_json TO SCHEMA payment;
CREATE WIRE AVRO SCHEMA payment_avro MODE STRICT (id string, price decimal<10, 2>);
CREATE WIRE AVRO CODEC payment_avro_codec FROM WIRE SCHEMA payment_avro TO SCHEMA payment;
CREATE WIRE CBOR SCHEMA payment_cbor MODE STRICT (id text, price decimal);
CREATE WIRE CBOR CODEC payment_cbor_codec FROM WIRE SCHEMA payment_cbor TO SCHEMA payment;
```

JSON supplies the original digits. The same two-place field reads `12.3`, `12.300` and
`1.23e1` as `12.30`. It refuses a value such as `12.301` or one larger than the field can hold,
and names the field in the error. The writer emits every digit of the declared scale, so
`12.30` goes out as an unquoted number. A JSON `array` can bind lists nested to any depth whose
elements are decimal fields. A JSON decimal field takes `number` and uses no `ENCODE` rule.

In AVRO, `decimal<p, s>` declares the `decimal` logical type over `bytes`. The bytes hold the
signed unscaled integer in big-endian two's complement. The codec checks that it fits `p` digits.
Its precision and scale must match the internal field exactly, including inside `array<item>`.
[Avro decimal specification](https://avro.apache.org/docs/1.12.0/specification/#decimal)

In CBOR, `decimal` declares a decimal fraction, tag 4. Its two values are a base-10 exponent and
an integer mantissa. Nervix reads a value exactly at the internal field's declared scale and
refuses it if it would lose a digit or exceed the precision. It writes the negative of that scale
as the exponent and uses the shortest integer encoding for the mantissa. A mantissa beyond the
native integer range uses tag 2 or 3. The decimal tag is accepted only at a field declared
`decimal`, and the bignum tags are accepted only as its mantissa. [CBOR specification](https://www.rfc-editor.org/rfc/rfc8949.html#section-3.4.4)

### Fixed-Point Decimal Rules

When a device or external format represents a decimal reading as a scaled integer—such as sending
the integer `2307` to mean `230.7` volts—declare `ENCODE <field> AS FIXED POINT <n>` (`0 <= n <=
76`) on a schemaful codec (`WIRE JSON`, `WIRE CBOR` or `WIRE AVRO`). The integer on the wire
represents `integer / 10^n`, while the internal `DECIMAL<p, s>` field keeps its own declared
precision and scale:

```plexus
CREATE SCHEMA meter (
  id STRING,
  voltage DECIMAL<6, 2>,
  samples VEC<DECIMAL<6, 2>> OPTIONAL
);
CREATE WIRE JSON SCHEMA meter_json MODE STRICT (
  id string,
  voltage integer,
  samples array OPTIONAL
);
CREATE WIRE JSON CODEC meter_json_codec
  FROM WIRE SCHEMA meter_json
  TO SCHEMA meter
  ENCODE voltage AS FIXED POINT 1, samples AS FIXED POINT 1;
```

- `2307` under `FIXED POINT 1` decodes to `230.70` in `DECIMAL<6, 2>` and encodes back to `2307`
  when written to a compatible integer field.
- Both 128-bit (`p <= 38`) and 256-bit (`39 <= p <= 76`) decimals are supported, alone and inside
  nested `ARRAY` and `VEC` containers.
- Supported wire types are JSON `integer` (`i64::MIN..=u64::MAX`) and `array`, CBOR `integer`
  (native CBOR major types 0 and 1, `-2^64..=2^64 - 1`, never bignum tags 2/3) and `array`, and
  AVRO `int` (`i32`), `long` (`i64`) and arrays thereof. Native decimal wire types (JSON `number`,
  CBOR `decimal`, AVRO `decimal<p, s>`) refuse `FIXED POINT`.
- Conversions use checked exact integer arithmetic with no float intermediates, implicit rounding,
  truncation, sign wrap or silent overflow. Reducing from a finer scale succeeds when trailing
  digits are zero (`23070` at `FIXED POINT 3` -> `23.07`) and fails its row when a nonzero digit
  would be discarded. Values exceeding precision or the target wire integer range fail their row
  with a typed field error that names the field and reveals no `SENSITIVE` value, leaving other
  rows unaffected.

## Altering Schemas

Internal and declared wire schemas can be changed without dropping their whole dependent graph
first. Operations in one statement run from left to right, and each operation sees the result of
the previous one.

Internal schema operations are:

- `ADD FIELD <field> <type> [OPTIONAL] [SENSITIVE]`
- `DROP FIELD <field>`
- `RENAME FIELD <field> TO <field>`
- `ALTER FIELD <field> SET TYPE <type>`
- `ALTER FIELD <field> SET OPTIONAL` and `ALTER FIELD <field> DROP OPTIONAL`
- `ALTER FIELD <field> SET SENSITIVE` and `ALTER FIELD <field> DROP SENSITIVE`

For example:

```plexus
ALTER SCHEMA notification
  ADD FIELD note STRING OPTIONAL,
  RENAME FIELD created_at TO received_at,
  ALTER FIELD payload SET SENSITIVE;
```

`DROP SENSITIVE` is the explicit way to downgrade a field. Nervix still rebuilds and validates the
whole candidate graph, including every downstream leakage rule. A schema must retain at least one
field, added and renamed names must be unique, and the target of every drop, rename, or field alter
must exist.

Wire schema operations are:

- `ADD FIELD <field> <wire_type> [OPTIONAL]`
- `DROP FIELD <field>`
- `RENAME FIELD <field> TO <field>`
- `ALTER FIELD <field> SET TYPE <wire_type>`
- `ALTER FIELD <field> SET OPTIONAL` and `ALTER FIELD <field> DROP OPTIONAL`

JSON, CBOR, and AVRO wire schemas are separate entity kinds. They may use the same name without
colliding, and the exact format is required for every ALTER:

```plexus
ALTER WIRE JSON SCHEMA notification_wire
  ADD FIELD note string OPTIONAL;
```

Mode changes use that same exact entity kind:

```plexus
ALTER WIRE JSON SCHEMA notification_wire MODE LOOSE;
```

Use one explicit transaction when a type or shape change requires coordinated updates. Model
mutations for one domain—`CREATE`, schema `ALTER`, relay `ALTER`, and `DROP`—are validated against
one candidate graph and committed atomically. The following replacement changes the wire and
internal types together and recreates their codec without exposing an intermediate invalid graph:

```plexus
BEGIN;
ALTER WIRE JSON SCHEMA notification_wire
  ALTER FIELD user_id SET TYPE number;
ALTER SCHEMA notification
  ALTER FIELD user_id SET TYPE F64;
DROP CODEC notification_codec;
CREATE WIRE JSON CODEC notification_codec
  FROM WIRE SCHEMA notification_wire
  TO SCHEMA notification
  ENCODE created_at AS RFC3339;
COMMIT;
```

If any operation or dependent model fails validation, none of the mutations are persisted.
`SHOW CREATE SCHEMA` and exact wire forms such as
`SHOW CREATE WIRE JSON SCHEMA notification_wire` render the resulting canonical definitions.
Dropping a wire schema is exact-format too, for example
`DROP WIRE JSON SCHEMA notification_wire`.

On a running domain, a schema ALTER is applied through an automatic quiesce cycle: Nervix validates
first, stops new ingestion and generators, force-flushes buffered output, drains in-flight work,
installs the new graph, and resumes. This internal state is not a user-facing lifecycle command.
A drain timeout rejects the batch and resumes the old graph. On a stopped domain, Nervix validates
and persists the change without a quiesce cycle.

Runtime state whose record layout derives from an altered schema is recreated. Independent
stateful nodes retain their state, and so does state that depends on no schema at all: domain-owned
Kafka offsets and the counters behind a node's metrics survive a schema change of their own node.
Persisted schema-bound state is keyed by the fingerprint of the schemas it was written under, so a
stale layout is never restored as the new type. Relay subscriptions closed by the rebuild report
that they must be recreated against the current schema.

An inferencer's [carried state](processors.md#carried-state) is laid out by the schema its
`STATE SCHEMA` names, so an alteration of that schema is validated against the inferencer's
`INITIALIZE`, `SAVE` and `state.<field>` bindings and starts every branch from `INITIALIZE`. An
alteration that adds, drops or renames a state field changes what the declaration must cover, so
alter the schema and recreate the inferencer in one transaction:

```plexus
BEGIN;
ALTER SCHEMA running_state RENAME FIELD total TO sum;
DROP INFERENCER running_total;
CREATE INFERENCER running_total
  FROM features
  USING RESOURCE scoring VERSION 1
  FILE 'running_sum.onnx'
  WORKING MEMORY RELEASED
  INPUTS {
    'features' DENSE TENSOR<F32>[2] = input.features,
    'state_in' DENSE TENSOR<F32>[2] = state.sum
  }
  STATE SCHEMA running_state
    INITIALIZE { sum = ZEROS }
    SAVE { sum = 'state_out' DENSE TENSOR<F32>[2] }
  OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] }
  PARAMETRIZED BY by_tenant
  TO scores SET score = score FLUSH IMMEDIATE;
COMMIT;
```

`DROP SCHEMA` is refused while an inferencer names the schema for its state.

## Codecs

A codec maps one transport payload format to one internal schema.

Its declaration head names the family and format before `CODEC` and the codec's name. Choose
the head for the payload contract:

| Head after `CREATE [IF NOT EXISTS]` | Body before the shared `TO SCHEMA <schema>` clause |
| --- | --- |
| `WIRE JSON CODEC <name>` | `FROM WIRE SCHEMA <json_wire_schema>` |
| `WIRE CBOR CODEC <name>` | `FROM WIRE SCHEMA <cbor_wire_schema>` |
| `WIRE AVRO CODEC <name>` | `FROM WIRE SCHEMA <avro_wire_schema>` |
| `JAQ JSON\|YAML\|TOML\|XML\|CBOR CODEC <name>` | No source clause; directed JAQ transformations follow `TO SCHEMA` |
| `PROTOBUF CODEC <name>` | `USING RESOURCE <resource> VERSION <n>\|LATEST CONFIG {...} MESSAGE '<message>' [BATCH MESSAGE '<message>']` |
| `SYSLOG CODEC <name>` | No source clause; the wire contract is predefined |

`WIRE JSON CODEC` binds a declared JSON wire schema and maps its fields directly.
`JAQ JSON CODEC` reads JSON values and runs the declared JAQ programs. The same distinction applies to
CBOR. After `FROM WIRE SCHEMA`, completion offers only wire schemas of the format in the head.
The console's codec form presents these family and format choices and previews the same
declaration that `SHOW CREATE CODEC <name>` returns.

`DROP CODEC <name>` and `SHOW CREATE CODEC <name>` address the codec by its Model kind and name;
they do not repeat its family or format. Schemaful codecs support kinded in-place alteration:

```plexus
ALTER WIRE JSON CODEC meter_codec
  SET WIRE SCHEMA meter_wire_v2,
  SET SCHEMA meter_v2,
  SET ENCODE voltage AS FIXED POINT 2,
  DROP ENCODE legacy_ts;
```

`ALTER WIRE JSON CODEC`, `ALTER WIRE CBOR CODEC` and `ALTER WIRE AVRO CODEC` repeat the stored
codec's kind (a mismatched kind is refused) and apply comma-separated `SET WIRE SCHEMA <wire_schema>`,
`SET SCHEMA <schema>`, `SET ENCODE <field> AS <rule>` (adds or replaces a field's encoding rule),
and `DROP ENCODE <field>` (removes an existing rule) in written order. The resulting candidate
graph is validated and applied through the same staging, quiescence and domain rebuild pipeline as
other schema alterations. Changing a codec's family or format, or modifying a `JAQ`, `PROTOBUF` or
`SYSLOG` codec, still requires dropping and recreating the codec and its dependents in one
transaction.

Schemaful codecs are type-strict. A JSON `string` wire field does not implicitly decode
into an internal `DATETIME` field. Declare the wire conversion explicitly:

```plexus
CREATE IF NOT EXISTS WIRE JSON CODEC notification_codec
  FROM WIRE SCHEMA notification_wire
  TO SCHEMA notification
  ENCODE created_at AS RFC3339;
```

`created_at` is the internal schema field name. The matching wire field must be a
string, and the internal field must be `DATETIME`, or a list of `DATETIME` elements whose wire
field carries them as text ([List Fields](#list-fields)).

For an internal `BYTES` field carried as a JSON or AVRO `string`, declare its text representation:

```plexus
CREATE SCHEMA binary_event (payload BYTES);
CREATE WIRE JSON SCHEMA binary_wire MODE STRICT (payload string);
CREATE WIRE JSON CODEC binary_codec FROM WIRE SCHEMA binary_wire TO SCHEMA binary_event
  ENCODE payload AS BASE64;
```

`BASE64` uses the RFC 4648 standard alphabet with padding and requires canonical text on decode.
Malformed, unpadded, or noncanonical text is a decode error. AVRO `bytes` and CBOR `bytes` fields
use their formats' native byte sequences and accept no encoding rule. A list of `BYTES` elements
follows the same rules element by element: base64 strings under `ENCODE <field> AS BASE64` in a
JSON `array` or an AVRO `array<string>`, and native byte sequences, without a rule, in a CBOR
`array` or an AVRO `array<bytes>`.

### Duration Rules

A codec writes a `DURATION` field the way its rule says, and every value it writes reads back as
the same duration:

| Rule | 2 seconds is written as | Wire types |
| --- | --- | --- |
| `ENCODE wait AS ISO8601` | the text `"PT2S"` | JSON `string`, CBOR `text`, AVRO `string` |
| `ENCODE wait AS NANOS` | `2000000000` | JSON `integer` or `number`, CBOR `integer` or `float`, AVRO `long` or `double` |
| `ENCODE wait AS MICROS` | `2000000` | the same |
| `ENCODE wait AS MILLIS` | `2000` | the same |
| `ENCODE wait AS SECONDS` | `2` | the same |

```plexus
CREATE SCHEMA job (id STRING, wait DURATION, budget DURATION, retries VEC<DURATION>);
CREATE WIRE JSON SCHEMA job_wire MODE STRICT (id string, wait string, budget number, retries array);
CREATE WIRE JSON CODEC job_codec FROM WIRE SCHEMA job_wire TO SCHEMA job
  ENCODE wait AS ISO8601, budget AS SECONDS, retries AS MILLIS ROUND;
```

`ISO8601` text names days, hours, minutes and seconds, with up to nine fraction digits on the last
unit, a leading `-` for a value below zero, designators in either case and a `.` or `,` before a
fraction: `PT1M30.5S`, `-PT5S`, `P1DT2H` and `pt1h0,5s` all read, and a day is 24 hours. Years,
months and weeks have no fixed length, so text that counts any of them is refused, while `P0Y1D` is
one day. A codec writes one form: hours as the largest unit, such as `PT26H3M4.5S` for one day, two
hours, three minutes and 4.5 seconds, `-PT5S` and `PT0S`.

`MICROS`, `MILLIS` and `SECONDS` are coarser than a `DURATION`, so a value need not be a whole number
of their unit. Without a rounding word, a whole-number field refuses such a value for its row, and a
float field writes the fraction. `ROUND` rounds to the nearest whole number, away from zero from
halfway as `duration_round` does, `CEIL` rounds up and `FLOOR` down, the same for whole-number and
float fields. For 1.5 seconds under `SECONDS`:

| Rule | Whole-number field | Float field |
| --- | --- | --- |
| `ENCODE wait AS SECONDS ROUND` | `2` | `2.0` |
| `ENCODE wait AS SECONDS CEIL` | `2` | `2.0` |
| `ENCODE wait AS SECONDS FLOOR` | `1` | `1.0` |
| `ENCODE wait AS SECONDS` | refused for that row | `1.5` |

A float field writes the float nearest to the value, and only when it reads back as exactly the
same nanoseconds: 100 milliseconds under `SECONDS` is `0.1`, while a `NANOS` float refuses a value
past about 104 days, which no float holds to the nanosecond. `ISO8601` and `NANOS` carry every
value, so they take no rounding word. A row the rule refuses is an encode failure of that row, which
the emitter's error arms handle like any row it cannot encode.

Reading converts exactly or refuses the payload: an integer is that many units, and a float is the
whole number of nanoseconds it names, so `0.1` under `SECONDS` is 100 milliseconds and
`0.0000000001` is refused as finer than a nanosecond. A value longer than a `DURATION` can be, a
float that is not finite and unreadable ISO 8601 text are refused too. A rounding word has no effect
on reading. AVRO's own `duration` logical type of months, days and milliseconds is not bound.

A `DURATION` field needs its rule: a codec without one, or with a rule its wire type does not carry,
is refused when it is created, with the field named, such as `json field 'wait' needs ENCODE wait AS
NANOS, MICROS, MILLIS or SECONDS for its DURATION value`. AVRO `int` and `float` carry no
`DURATION`, since they would narrow it. A JAQ or protobuf codec's programs see a `DURATION` as
ISO 8601 text in the form a codec writes, whatever its rules say.

Live `WIRE JSON` ingestion copies each connector-owned payload into mutable scratch retained by the
open ingest group, then parses it with simd-json using parser buffers retained beside that scratch.
The decoder walks simd-json's borrowed values directly into the batch's typed Arrow builders. It
resolves schema field hashes and Arrow data types when the codec and batch are built, parses each
datetime and each duration once, and streams base64 output into the binary builder. It does not
construct a serde JSON tree or a row map. Strict and loose field behavior, optional nulls, exact
integer ranges, nested sequence shapes, invalid UTF-8 and malformed escape rejection remain the
public wire-schema contract.

On emission, a compiled `WIRE JSON` codec writes each object in schema field order directly from its
typed Arrow columns. Field names are escaped when the codec is compiled. A runtime-selected SIMD
classifier marks quotes, backslashes and control bytes in each string column once per batch; clean
UTF-8 strings are copied without an escape pass, while marked strings use JSON escaping. Optional
null fields are omitted, required null fields fail encoding, datetimes and durations use their
declared wire rules, and bytes use padded base64. Nested arrays retain their declared shape. The
encoder writes into the caller's output buffer, including a bounded buffer when `MAX SIZE` applies.

JAQ-native codecs parse a transport payload in a jaq-supported format and run explicitly directed
JAQ transformations. An ingestion transformation turns every value the payload holds into zero
or more JSON objects, and each object is decoded into the internal schema as one message
([Unfolding Payloads](#unfolding-payloads)):

```plexus
CREATE IF NOT EXISTS JAQ CBOR CODEC notification_cbor
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS ON INGESTION '.';

CREATE IF NOT EXISTS JAQ XML CODEC notification_xml
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS
    ON INGESTION '{user_id: (.c[] | select(.t == "user_id").c[0] | tonumber)}';
```

Protobuf codecs compile `.proto` files from an uploaded resource, decode or encode the selected message with `prost-reflect`, and use JAQ to translate between the protobuf JSON view and the internal schema:

```plexus
CREATE IF NOT EXISTS PROTOBUF CODEC notification_proto
  USING RESOURCE proto_bundle VERSION 1
  CONFIG {file = 'notification.proto', include = '.'}
  MESSAGE 'nervix.test.Notification'
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS ON INGESTION '{user_id: .user_id, payload: .payload}';
```

The resource contains the `.proto` files. `USING RESOURCE` requires `VERSION <n>` or
`VERSION LATEST`, and the codec compiles its descriptors from the one version it stores.
`CONFIG` declares compile parameters using the four unquoted lower-case keys `file`, `files`,
`include`, and `includes`: `file`/`files` select source files and `include`/`includes` select import
roots, all relative to the resource root. Any other key, another letter case, or a quoted key is a
syntax error at that token. If no file is listed, all `.proto` files in the resource are compiled.

A protobuf codec that a [batching emitter](emitters.md#batching) encodes through names the message
a batch is published as, after `MESSAGE`:

```plexus,ignore
CREATE PROTOBUF CODEC notification_proto
  USING RESOURCE proto_bundle VERSION 1
  CONFIG {file = 'notification.proto', include = '.'}
  MESSAGE 'nervix.test.Notification'
  BATCH MESSAGE 'nervix.test.NotificationBatch'
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS ON EMITTING '{user_id: .user_id, action: .action}';
```

`BATCH MESSAGE` names a message in the same compiled descriptors, and the domain build fails when it
does not exist. Without an `ON EMITTING BATCH` transformation it must declare exactly one field,
`repeated <MESSAGE>`, which holds the members. With one, it may have any shape the
transformation's output is a valid instance of.

Current schemaful codec wire formats are:

- `JSON`, with an explicit JSON wire schema
- `CBOR`, with an explicit CBOR wire schema
- `AVRO`, with an explicit AVRO wire schema

Current predefined fixed-contract wire format:

- [`SYSLOG`](syslog.md), a singleton wire schema referenced directly by a codec

Current JAQ-native codec formats are:

- `JSON`
- `YAML`
- `TOML`
- `XML`
- `CBOR`

Current protobuf codec format:

- `PROTOBUF`, with resource-backed `.proto` files, inline compile config, and message name

### Value Fidelity

A schemaful codec decodes every row it encodes back to the same values: every integer width to its
extremes, booleans, any Unicode text, bytes, datetimes and durations to the nanosecond, nested
`ARRAY` and `VEC` values, and nulls of optional fields. The formats themselves set the bounds of
that promise:

- JSON has no number for a NaN or an infinity. `WIRE JSON` writes a non-finite float as `null`,
  which reads back as a null of an optional field and refuses a required field or a list element.
  `WIRE CBOR` reads and writes native CBOR floats, including non-finite values. Records with a
  decimal field also carry scalar and list floats as native CBOR numbers.
- A JSON number read into an `F32` field becomes the nearest `F32`, and the shortest
  decimal a writer prints for an `F32` reads back as that same `F32`, also where the number lies
  exactly halfway between two of them once read as a 64-bit float. A number beyond the type's range
  rounds to an infinity. Every finite float the codec writes reads back to its exact bits. A CBOR
  float narrows directly to `F32` when that is the internal field type. Ciborium widens an `F32`
  before writing CBOR, so an `F32` signaling NaN becomes a quiet NaN with the same sign and payload;
  other `F32` bits are preserved.
- `WIRE AVRO` keeps every float bit pattern. An array element travels as exactly the item type its
  wire schema declares, which binds exactly one internal element type, so every element the codec
  writes reads back unchanged.
- A datetime travels as RFC 3339 text in UTC; text written with another offset reads as the same
  instant.
- A duration travels as its rule says. ISO 8601 text and a `NANOS` integer carry every value, and
  another spelling of the same ISO 8601 duration reads as the same length of time. A coarser unit or
  a float carries the values it can write exactly and refuses the rest, unless the rule writes
  `ROUND`, `CEIL` or `FLOOR`, the one way a codec changes a value.
- A decimal travels as a JSON number or a native AVRO or CBOR decimal. The field keeps its exact
  value and the scale declared by its internal type. See [Decimal Wire Fields](#decimal-wire-fields).
- A `WIRE AVRO` payload is one raw Avro datum, without an object container or a schema registry
  header, and a `WIRE CBOR` payload is one CBOR data item.

For JAQ-native and protobuf codecs, the program decides the shape of the payload in each direction.
With a schema that has a decimal field, the program sees decimals as numbers with their exact
digits. A program that passes a written number through keeps those digits. When JAQ calculates with
decimal fractions, it uses binary floating-point arithmetic. Nervix admits that result to a
decimal field only if its exact stored value fits. The same rule applies to an incoming binary
float. For example, a two-place decimal accepts the binary value `19.75` and refuses the binary
value closest to `19.99`. The written JSON number `19.99` fits exactly.

- **JAQ JSON and YAML** keep the digits of written numbers through a pass-through program.
- **JAQ TOML** reads whole-number tokens as signed 64-bit integers and fractional or exponent
  tokens as binary floats. With a decimal schema, writing a number refuses an integer token
  outside that integer range and any fractional or exponent token whose value changes in
  binary floating point.
- **JAQ XML** carries the written digits as element text. On ingestion, the program can turn the
  text back into a number using `fromjson` before returning the decimal field.
- **JAQ CBOR** carries integer tokens exactly, including CBOR big integers. Fractional or exponent
  tokens travel as binary floats when the value fits exactly. Use `WIRE CBOR` to exchange native
  CBOR decimal fractions.
- **Protobuf** carries signed and unsigned integers within the declared field's range. Writing
  through a `float` or `double` field of a protobuf message refuses a number whose value changes.
  A protobuf message omits default-valued fields from its JSON view. An ingestion program can
  restore an omitted field, as `(.level // 0)` does. A default zero of either sign comes back
  positive.

For a schema without decimals, the ordinary transformed number view keeps 64-bit integers and
interprets decimal fractions as the nearest binary float. TOML may write an unsigned integer
that its signed 64-bit reader refuses.

The shared `YAML` writer emits JSON-compatible flow syntax, quoting string keys and values. This
preserves leading and trailing whitespace, control characters and nested member order when the
value is read again. The writer still streams into the caller's bounded output. This encoding
also serves WebSocket signaling and endpoint acknowledgement frames.

`SYSLOG` writes its timestamp to the microsecond in UTC; see [Syslog](syslog.md).

## JAQ Transformations

JAQ-backed codecs must declare a JAQ transform. The concise
[JAQ Reference](jaq-reference.md) links the full upstream manual for the exact `jaq-core` release
Nervix embeds and summarizes the Nervix-specific boundary:

```plexus
CREATE IF NOT EXISTS JAQ JSON CODEC notification_codec
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS
    ON INGESTION '.payload'
    ON EMITTING '{payload: .}';
```

Semantics:

- JAQ-native codecs use a `JAQ JSON|YAML|TOML|XML|CBOR CODEC` head and declare
  `WITH JAQ TRANSFORMATIONS` after `TO SCHEMA`
- protobuf codecs must use
  `PROTOBUF CODEC ... USING RESOURCE ... VERSION <n>|LATEST CONFIG {...} MESSAGE ... [BATCH MESSAGE ...] TO SCHEMA ... WITH JAQ TRANSFORMATIONS ...`
- codecs using declared wire schemas use a `WIRE JSON|CBOR|AVRO CODEC` head with
  `FROM WIRE SCHEMA ... TO SCHEMA ...` and do not
  carry JAQ transforms
- codecs using the predefined SYSLOG wire schema use `SYSLOG CODEC ... TO SCHEMA ...` and do not
  carry JAQ transformations or field encoding rules
- `WITH JAQ TRANSFORMATIONS` requires `ON INGESTION`, `ON EMITTING`, or both in that order, and
  `ON EMITTING` may be followed by `ON EMITTING BATCH` ([Batch Transformations](#batch-transformations))
- `ON INGESTION` runs on every value the parsed native or protobuf payload holds and may yield zero or more JSON objects, each of which becomes one message compatible with the internal schema ([Unfolding Payloads](#unfolding-payloads))
- `ON EMITTING` runs after the runtime record has been converted into JSON and must yield exactly one native-format or protobuf-message value

JAQ-backed encode/decode runs behind the node's data-path semaphore, so an expensive or non-terminating transform never stalls an async ingestor or emitter task and never holds the workers that relay bodies are encoded and decoded on. A payload that finds every data-path permit held waits for one and is never refused for it: an ingestor's payload waits in its host before it is decoded, an endpoint's HTTP body waits for as long as its request lasts, and an emitter's encoding waits with the rows the emitter already accepted ([When Every Data-Path Permit Is Held](ingestors.md#when-every-data-path-permit-is-held)). Only a node that is stopping, or an unfolding that needs a charge larger than its whole memory class, refuses a payload, without judging it, so an ingested payload then fails its dispatch rather than its decode.
JAQ JSON output intentionally preserves object member declaration order. The serde JSON
`preserve_order` feature exists for that public JAQ behavior; schemaful `WIRE JSON` ingestion does
not depend on serde JSON object storage.

### Batch Transformations

A JAQ-backed codec — JAQ-native or protobuf — may declare a third transformation for emitters that
declare a [batching clause](emitters.md#batching):

```plexus
CREATE IF NOT EXISTS JAQ JSON CODEC notification_envelope
  TO SCHEMA notification
  WITH JAQ TRANSFORMATIONS
    ON EMITTING '{id: .user_id, action: .action}'
    ON EMITTING BATCH '{schema_version: 2, count: length, records: .}';
```

`ON EMITTING BATCH` is written only after `ON EMITTING`, because its input is built from that
transformation's outputs: one array holding the member values of a batch, in publication order. It
must yield exactly one value, valid in the codec's format; for a protobuf codec, a valid instance of
the declared `BATCH MESSAGE`. The program compiles with the codec, so a program that cannot compile
fails the domain build. A batching Sentry emitter requires its codec to declare this
transformation. `ON EMITTING` keeps its meaning exactly: it runs per record and yields one value per
record.

The transformation replaces the format's [batch container](#batch-containers), so an array mapping,
an envelope and a larger value are all ordinary uses:

```plexus,ignore
ON EMITTING BATCH '.'
ON EMITTING BATCH 'map({id: .user_id})'
ON EMITTING BATCH '{count: length, records: .}'
```

Its output is written by the codec's format writer and measured against the emitter's `MAX SIZE`
like any container. Whatever it reports as a count, Nervix still counts, acknowledges and limits the
source records that went in. It sees only the member values, never the source row, materialized
state or headers, so it cannot reach a sensitive value that construction did not already leak.

### Batch Containers

The [Emitter Batching](./emitter-batching.md#exact-bytes-and-bounded-subdivision) architecture
chapter owns how selected members are packed, measured and subdivided under the encoded limit,
and how their membership survives an uncertain publication.

An emitter that declares a [batching clause](emitters.md#batch-payloads) publishes several records
as one payload. Each record contributes one member value, exactly the value it would have been
published as alone: the wire object for `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` codecs, the
`ON EMITTING` output for JAQ-native and protobuf codecs, and the complete RFC 5424 message for
`SYSLOG`. Without an `ON EMITTING BATCH` transformation the members are written in the format's own
container, by the same writer, with the same whitespace and number formatting, that writes one
record:

| Format | Container | Three members |
| --- | --- | --- |
| `WIRE JSON` | Array | `[{"seq":1},{"seq":2},{"seq":3}]` |
| `JAQ JSON` | Value sequence separated by newlines | One JSON value per line |
| `WIRE CBOR` | Definite-length array | Major type 4 with the member count, then the members |
| `JAQ CBOR` | Value sequence of consecutive CBOR items | The three encoded values back to back |
| `YAML` | One document holding a sequence | `[{seq: 1}, {seq: 2}, {seq: 3}]` |
| `WIRE AVRO` | One datum of type `array` whose items are the codec's record schema | One block: the member count, the members, then the terminating zero |
| `TOML` | One document with a single key, `batch` | `[[batch]]` sections, one per member |
| `XML` | One root element, `batch`, whose children are the members | `<batch><event seq="1"/><event seq="2"/><event seq="3"/></batch>` |
| `PROTOBUF` | One instance of the codec's `BATCH MESSAGE` | The members in its single `repeated <MESSAGE>` field |
| `SYSLOG` | One RFC 5424 message | The members' common header, the first member's timestamp, and a `MSG` that is the JSON array of the members' own messages |

TOML and XML have no top-level sequence, so their containers use the single key and the single root
element; an XML member must therefore be an element. A `SYSLOG` frame can say its header once only
for members that share it, so records whose `PRI`, `HOSTNAME`, `APP-NAME`, `PROCID`, `MSGID` or
`STRUCTURED-DATA` differ are published in separate frames, while each member keeps its own timestamp
inside the array:

```text
<134>1 2026-09-24T10:15:00Z app-01 checkout - - - ["<134>1 2026-09-24T10:15:00Z app-01 checkout - - - order accepted","<134>1 2026-09-24T10:15:01Z app-01 checkout - - - order shipped"]
```

For example, use this codec when the emitter and ingestor exchange JSON objects with a `seq`
field.

```plexus
CREATE SCHEMA batch_event (seq I64);
CREATE JAQ JSON CODEC batch_event_codec TO SCHEMA batch_event
  WITH JAQ TRANSFORMATIONS
    ON INGESTION '.'
    ON EMITTING '.';
```

A batching emitter writes three such records as one payload containing three values.

```text
{"seq": 1}
{"seq": 2}
{"seq": 3}
```

Nervix inserts one newline between JSON members. A single member or the last member has no
trailing newline. With `JAQ CBOR`, the writer places each encoded item directly after the previous
one. An ingestor using `ON INGESTION '.'` reads each object as a message, in payload order. The
[streaming decoder](#unfolding-payloads) can read each complete value independently.

Use `ON EMITTING BATCH` when the receiver expects one value such as an array or an object with a
`records` field. The receiving JAQ program can then unfold that value with `'.[]'` or
`'.records[]'`. A protobuf codec whose `MESSAGE` is the batch message can unfold its repeated
field with `'.events[]'`.

### Unfolding Payloads

A JAQ-backed codec decodes a payload as a stream. The payload is parsed into the values its format
holds, `ON INGESTION` runs on each value in payload order, and every object the program yields
becomes one message, in the order the program yields it:

| Format | Values in one payload |
| --- | --- |
| `JSON` | Whitespace-separated JSON values: one document, newline-delimited JSON, or concatenated JSON |
| `CBOR` | Consecutive CBOR data items |
| `YAML` | The documents of a YAML stream |
| `XML` | The root element; a declaration, document type, comment, or processing instruction outside it is not a value |
| `TOML` | Exactly one document |
| `PROTOBUF` | Exactly one message of the declared type |

An empty JSON, CBOR, YAML, or XML payload holds no values and decodes into no messages. jq stream
semantics apply unchanged: `.[]` unfolds an array into one message per element, a comma yields
several messages, and `select` or `empty` yields no message for the values it rejects.

```plexus
CREATE IF NOT EXISTS JAQ JSON CODEC order_lines_codec
  TO SCHEMA order_line
  WITH JAQ TRANSFORMATIONS ON INGESTION '.lines[] | select(.quantity > 0)';
```

Every output must be a JSON object that fits the internal schema: surplus keys are dropped, an
absent or `null` value is accepted only for an `OPTIONAL` field, and every value must match its
field's type exactly. Messages carry no position of their own; a program that needs one computes
it, for example with `range(length) as $i | .[$i] + {index: $i}`.

A `JSON` or `CBOR` payload is read value by value, and a value's messages move on as soon as it is
decoded: a payload never has to be read whole before its first messages reach their routes, and a
payload unfolds into any number of messages. A malformed value, a program evaluation error, or an
output that is not an object or does not fit the schema ends the payload at that point. The messages
before the failure stay and move on, nothing after it is read, and the payload is consumed as a
decode rejection. A `YAML`, `TOML`, `XML` or `PROTOBUF` payload needs its whole text, so its messages
are kept all or none, and any such failure rejects all of them. A decode rejection is a decode
failure of the payload, not a route message error: it is offered to the ingestor's own error
arms, those it writes before its first `TO`, which report it as a runtime error event when none
handles it, and the payload is consumed rather than presented again. The diagnostic names the codec, the cause, and the zero-based position of the input
value, plus the output's position when an output is at fault. It never quotes payload values, so a
mismatched field is described by its JSON kind and a program evaluation error omits the evaluator's
message, which is logged at `trace` level instead.

Decoding reserves in Data, as a source's new work, what it holds: the part of the payload it is
reading, the value it parsed and every message it produced. It takes that memory before it holds it, and when
there is no room it waits, holding nothing, so its ingestor stops reading meanwhile; a full node
never refuses a payload for its size. Only a value that, with the part of the payload it was read
from and the messages it unfolds into, needs more than the whole of Data is refused, as a decode
rejection that names Data, after the messages of the values before it. A payload larger than Data
is read in parts, and a `YAML`, `TOML`, `XML` or `PROTOBUF` payload whose decoding needs
more than the whole class is refused at its first value. A hash map reads its resource file the
same way: value by value through a `JAQ JSON` or `JAQ CBOR` codec, and one payload per line through
every other codec ([Lookups](lookups.md)).

The messages of a `JSON` or `CBOR` payload join the open [ingest group](ingestors.md), and once the
group is full the rest of the payload goes on into the next one, so the messages of one large
payload move on in groups of the normal size and may see several domain execution snapshots. The
messages of a payload of any other format join one group together, so they share its domain
execution snapshot. Every message sees its
payload's ingestor metadata and headers, and is filtered, constructed, parametrized, routed, and
error-handled on its own; ingestor metrics count messages. Ingestor acknowledgement stays per
payload: a payload is acknowledged once it was read to its end or failed and every message it
unfolded into has been acknowledged, a negative acknowledgement of any of them negatively
acknowledges the whole payload so that its already acknowledged messages are delivered again with
it, and a payload that unfolds into no messages is acknowledged as soon as it was read.
`ACK PARALLEL MAX <n>` admits `n` payloads however many messages each unfolds into.

## Why The Split Matters

The schema split lets Nervix:

- keep runtime typing independent from transport shape
- support multiple wire formats
- normalize awkward inbound JSON without changing the internal data model
- reshape outbound payloads during emission without changing the internal record layout
