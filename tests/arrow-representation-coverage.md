# Arrow, Codec And Interconnect Representation Coverage

Names drawn from `nervix-arbitrary` include current Plexus keyword spellings where their name
kind and domain admit them. The [property register](../docs/src/property-testing-and-fuzzing.md)
records each generated domain's revision and input bounds.

Every target is registered in `tests/bolero-targets.toml` for ordinary randomized/corpus checks and
sanitizer libFuzzer. The same bounded generators, production encoders and decoders and complete
assertions run in both modes. The properties run in memory: no target opens a socket, a broker or a
database. All retained inputs contain synthetic data and describe the current shapes.

The server targets build their batches from one test-only generator,
`src/runtime_schema/generated_batches.rs`. It draws a schema of one to four fields over every
current field type, with `VEC` and `ARRAY` nested two levels deep, optional and sensitive fields,
and a batch of zero to five rows cut out of a batch with up to two more rows on either side, so a
carrier meets columns whose data starts inside a larger allocation. Values land on the integer
extremes, on signed zeros, subnormals, the float extremes and NaN payloads, on the whole signed
nanosecond range, on empty and Unicode text with escapes and control characters, and on empty and
arbitrary bytes. A null fixed-size list value owns elements that may themselves be null, and a null
list value may own elements, as Arrow allows. Its oracle compares two batches by their schemas,
field and schema metadata included, their row counts, and every cell as a reader sees it: a null,
or a value with floats compared by their bits and lists compared element by element.

An ordinary randomized run of these server carrier properties hands a property at most 64 bytes,
and a choice read after they run out takes its first option. Each therefore reads what shapes its
case before the case:
the damage and the share of the encoding where it lands, the defect a payload carries, the message
damaged bytes are read as, how a stream ends, whether the batch is parametrized and which rows are
registered, and the format, row count and first damaged payload of a payload group. What can wait
is read after the case, so that it takes none of the bytes an ordinary run has for a schema and its
values: the further damaged payloads of a group. The batch is generated from the bytes that remain,
and the `boundaries` and `ordered` seeds of every corpus carry a case of full size.

Arrow's Rust writer writes every generated stream here, and it takes none of the freedoms the Arrow
format leaves a writer: it writes a validity bitmap for every column with rows and exactly one
offset more than a column has rows. Arrow's C++, Go and JavaScript writers omit the bitmap of a
column without nulls, the Go and JavaScript writers write a bitmap longer than its rows need, the
JavaScript writer leaves more offsets than a column has rows, and the Java writer writes no offset
for a column without rows. `a_stream_another_arrow_writer_would_write_decodes_to_its_rows` and
`a_generated_pool_another_arrow_writer_would_write_decodes_to_its_column` hold the producer batch
and generated pool decoders, the two that read what another Arrow library wrote, to one hand-built
stream for each of the four.

| Representation | Target | Complete oracle |
| --- | --- | --- |
| Declared type: the Arrow data type a schema field of each declared type is carried as, read back by the vocabulary's one inverse | `models-declared-arrow-types` | The declared type read from its Arrow data type is the original, list levels, element types and fixed lengths included |
| Arrow data types a declared type is not carried as | `models-arrow-type-reading` | The reading an independent reference gives: the declared type a canonical timestamp zone or element field represents, a fixed point through its own Arrow type, or the typed refusal of the first non-positive length or the innermost unrepresented type |
| Relay body: one Arrow IPC section of a relay batch, decoded against the relay's schema or without one | `runtime-arrow-bodies` | The decoded batch is the encoded one; a body of several sections is refused by the decoders that take one section and concatenated by the one that takes any number; no charge outlives a body |
| Sealed snapshot section: one Arrow IPC section of a runtime snapshot | `runtime-arrow-bodies` | The decoded section is the encoded batch under its expected schema |
| Damaged relay bodies and snapshot sections | `runtime-arrow-bodies-malformed` | `Framing` with the defect of the stream's framing, `Decode`, `TooManySections`, `NoSection` or `DecodedTooLarge`, never `Admission` or `Execution`; or a batch of the expected schema that encodes and decodes back to itself |
| Producer batch: the canonical Arrow IPC stream the client library writes and the node decodes | `client-producer-batches` | The decoded batch is the submitted one; the client library and the node map the ingestor's fields to one Arrow schema; limits equal to the batch admit it and one row or byte less refuses it with the size and the limit |
| Damaged producer batches | `client-producer-batches-malformed` | A refusal that names a defect of the batch, never a busy node; or a batch of the exact schema within the row limit that the client library writes and the node decodes back to itself |
| Generated column pool: the Arrow IPC stream a WASM guest writes beside its routed outputs | `wasm-generated-pools` | The decoded pool is the written one, unnamed fields with their types, nullability and metadata and every row, value and null, whether the stream ends with the end-of-stream marker or is closed after its record batch |
| Damaged generated pools | `wasm-generated-pools-malformed` | A typed defect of the guest's generated Arrow IPC or of its record batch count; or one record batch of unnamed columns that writes and decodes back to itself; only the empty byte string is no pool |
| `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` rows | `codec-schemaful-rows` | Every row of a batch, encoded one payload per row by a codec of a shape the registry accepts and decoded into one group builder, is the original row, a `DURATION` under `ISO8601` or `NANOS` to the nanosecond |
| `DURATION` fields and lists under every duration rule of `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` | `codec-duration-rules` | Each value decodes back to what its rule's form reads from what it wrote: the original without a rounding word, a whole unit less than one unit away under one; a value the form cannot write refuses its row with the conversion's typed refusal, and a rounded value outside the 64-bit range refuses its payload |
| Connector metadata retained and projected into Arrow columns | `ingest-metadata-projection` | Every declared type, including full-width U64 sequence and delivery counts, preserves all values, typed failures and validity through retention, quiesce replay and lazy column projection; deferred producers run only for requested fields, with ordered headers and transport identity |
| NATS STREAM delivery metadata and headers | `nats-delivery-metadata` | All seven metadata fields, the complete positive U64 coordinate range, signed nanosecond timestamps, payload, acknowledgement subject and every header pair survive borrowed projection and retention |
| MongoDB mapped columns encoded as BSON documents | `mongodb-bson-mapping` | Exact document bytes against a typed reference, including integer widths, float bits, native millisecond dates, binary subtype, arrays and nulls; stored size equals the BSON reference with the generated identifier when one is needed |
| Groups of payloads with damaged members | `codec-schemaful-payload-groups` | Each payload is accepted or refused in a group exactly as alone, with a typed failure of its own bytes, and the group holds exactly the rows its accepted payloads decode to alone |
| `WIRE JSON` rows holding non-finite floats | `codec-json-non-finite-floats` | A non-finite float of an optional top-level field reads back as a null with every other value intact, and one in a required field or a list element refuses the payload with a typed failure |
| Numbers through the JAQ-native `JSON`, `YAML`, `TOML` and `CBOR` codecs and a protobuf codec, with unchanged programs | `codec-transforming-numbers` | Every row of a batch of numbers, encoded one payload per row and decoded, is the original row: an `F64` and an `F32` to their bits, alone and in a list, and an `I64` to its value; a protobuf singular zero of either sign reads back as positive zero |
| Numbers through a JAQ program and through each numeric native format's writer and reader | `jaq-native-numbers` | The identity program answers with the numbers it was given, and `JSON`, `YAML`, `TOML` and `CBOR` read back the numbers they wrote, directly and handed to the identity program: floats to their bits, integers to their value and signedness |
| Routed relay payload from the sending runtime to the receiving runtime's rows | `remote-relay-rows` | The rows, the branch or its absence with key values to the bit and its partition seed, every row's watermarks and one registration per row, under the payload's unit, which owns the decoded key; common and partition-scoped consumers |
| Routed payloads whose parts disagree | `remote-relay-rows-malformed` | The first defect in the receiver's order: the body, the watermark count, the registration count, then the branch key, before any row forms a batch |
| Relay grant request, its relay metadata and the payload the receiver rebuilds, grant replies, admission exchanges, acknowledgement resolutions and connection bindings | `relay-wire-messages` | Every field through the bounded rkyv codec under the class and limit the transport uses, including decoded byte measures, typed receive-bound refusals and operation-owned bulk receive envelopes; the relay unit a payload names, branch key floats by their bits, and no charge outlives a message |
| Damaged relay and acknowledgement messages | `relay-wire-messages-malformed` | The codec's typed decode failure within the depth bound, or a message that encodes and decodes back to itself; either way the decoder frees every allocation it made, counted on the decoding thread, and no charge outlives the bytes |
| Client emitter delivery: the canonical Arrow IPC stream a client emitter writes for the rows of one delivery and the client library decodes | `client-emitter-deliveries` | The decoded batch holds the Arrow schema of exactly the fields the emitter declares, which are its output schema field for field, and every delivered row, value and null in the order the emitter selected them; the same bytes are refused under one row more or fewer and under fields of another optionality, order or number |
| Client producer link: the message that opens a link, the `Open`, `Submit`, `Clear`, `Close`, `Detach` and heartbeat frames of its serving node, and the `Opened`, `Refused`, `Admitting`, `Outcome`, `Admission`, `Ended`, `Closed` and heartbeat answers of its owning node | `client-producer-link-frames` | Every field, including the opening session's typed user identity, through the bounded duplex codec of the link's stream, under the relay class and payload limit the transport encodes a frame with, and no charge outlives a frame |
| Damaged client producer link frames | `client-producer-link-frames-malformed` | The codec's typed decode failure, as bytes that do not decode and never as work the node could not admit or execute, or a frame that encodes and decodes back to itself; no charge outlives the bytes |
| Client consumer stream: the message that opens a stream, the `Settle`, heartbeat and `Close` frames of its serving node, and the `Opened`, `Refused`, `DeliveryStart`, `DeliveryChunk`, `Settled`, `Ended` and heartbeat answers of its owning node | `client-consumer-stream-frames` | Every field through the bounded duplex codec of the stream, under the relay class and payload limit the transport encodes a frame with, and no charge outlives a frame |
| Damaged client consumer stream frames | `client-consumer-stream-frames-malformed` | The codec's typed decode failure, as bytes that do not decode and never as work the node could not admit or execute, or a frame that encodes and decodes back to itself; no charge outlives the bytes |

The MongoDB connector owns its separate generator: 256 ordinary cases with at most 256 input bytes,
paired value/null rows over the supported scalar families, and a nullable `I32` list with nullable
elements. Its domain includes signed and in-range unsigned integers, arbitrary float bits, signed
nanosecond instants, bounded text and bytes, and documents with and without an explicit `_id`.
The `minimum` and `boundaries` corpus inputs run through that same encoder and complete oracle.
Unsigned overflow retains its unit and public scenario evidence; this property generates the
representable signed BSON range.

The earlier Arrow targets remain the owners of their paths: `client-arrow-rows` and
`client-arrow-selection` for Row subscriptions, `client-binding-rows` and `client-ffi-host-columns`
for the shared binding, the WASM targets in the
[WASM representation coverage map](./wasm-representation-coverage.md) for guest envelopes, and the
backup and storage targets in the
[storage representation coverage map](./storage-representation-coverage.md) for archived and stored
Arrow sections. A remote hash map answer travels as the relay body's Arrow IPC stream, which
`runtime-arrow-bodies` covers through its schema-free decoder. A client emitter delivery does not:
the emitter writes it with an encoder of its own and the client library reads it with a decoder of its
own, the pair `client-emitter-deliveries` holds.

The frames of a forwarded client producer and consumer are generated by their own modules beside
the link and the stream. A frame derives equality and no `Clone`, so a property builds the frame it
sends and the frame it compares with from the same bytes. Each case holds one frame, its kind read
first, and the corpus of each round-trip target holds one seed of full size for every kind. Beside
the generated cases, `every_boundary_frame_reaches_the_other_end_whole` walks on every run each
refusal, outcome, admission state, end reason, answer and settlement outcome, keys, submissions,
row counts, lengths and instants at both ends of their range, policy durations of zero, one
nanosecond and the longest duration, a schema of every field type and a delivery with and without a
branch fingerprint.

## Codec Domains

JSON fields use five representation types, CBOR fields six, and AVRO fields seven scalar types and
`array<item>` of any of them, arrays included. Generated JSON `string` byte fields and JSON lists of
bytes declare `BASE64`; generated CBOR `bytes` fields and CBOR lists of bytes hold native byte
strings; generated AVRO byte fields and innermost byte items use either `bytes` directly or `string`
with `BASE64`. A generated list of datetimes declares `RFC3339` in every format. The row,
payload-group and bounded-encoding properties preserve the bytes through these representations.

- `WIRE JSON` preserves every finite value. JSON has no number for a non-finite float, so the JSON
  encoder writes it as `null`, which reads back as a null of an optional field and refuses a
  required field or a list element. `WIRE CBOR` reads and writes native CBOR floats, including
  non-finite values, through its own value model directly into Arrow. A JSON number or CBOR float
  beyond the range of an `F32` field rounds to an infinity, as the nearest float.
- The JSON reader reads a number as a 64-bit float before narrowing it to an `F32` field.
  Where that float lies exactly halfway between two `F32` values, the decoder names the one whose
  shortest decimal reads as the same float, so every `F32` the encoder writes reads back to its
  bits. An exhaustive check of all 2^32 bit patterns found two that rounding half to even would
  otherwise change, `±7.038531e-26`; `a_number_reads_as_the_f32_whose_shortest_decimal_it_is` and
  the JSON scenario outline **A `<wire_format>` number reads as the F32 whose shortest decimal it is**
  retain that case. CBOR narrows its binary float directly to the internal width.
- CBOR binds `integer`, `float`, `boolean`, `text`, `bytes` and `array` to the corresponding
  internal types. `DATETIME` binds `text` with `ENCODE ... AS RFC3339`. JSON uses `integer`,
  `number`, `string`, `boolean` and `array`; AVRO keeps its own scalar types and declares the item
  type of every array level. The generator draws them, and `generated_schemaful_codecs_are_accepted`
  holds every generated codec to the registry's own validation.
- A payload refused while a nested list value is being appended closes that list value inside the
  abandoned row, so its elements never become the first elements of the next row's list. The
  payload-group property and the scenario outline **Kafka NO ACK keeps the nested lists of a
  collected ingest group exact when a `<wire_format>` message is refused inside one** retain that
  case.
- `WIRE AVRO` preserves every float bit pattern. A field and every list element hold a type an
  Avro type binds exactly, and each element travels as the item type the wire schema declares for
  its depth.
- Every format writes a datetime as RFC 3339 text in UTC, which reads back to the same nanosecond
  from 1677 through 2262, and bytes as padded base64 text in JSON and native octets in CBOR and Avro.
- A wire schema lists its fields in any order. Avro writes them in that order, and every format
  decodes into the internal schema's column order.
- The JAQ-native and protobuf codecs are transformations: a JAQ program decides the shape both
  ways, so no property holds them to every value of every schema. Their numbers are held. Through
  unchanged programs a finite `F64` and `F32` of any bit pattern keeps its bits, alone and in a
  list, and an `I64` its value, through `JSON`, `YAML`, `TOML`, `CBOR` and a protobuf message; and
  every number keeps its value through a program's run and through each native format's writer and
  reader.
- serde_json read a decimal with its best-effort reader, which names a neighbouring float for 10
  to 25 percent of the sixteen- and seventeen-digit decimals that computed floats print as. Every
  number a JAQ program answers with is read from its decimal, and a protobuf message is read and
  written through the JSON text of its view, so an `F64` such as `1.4000000000000001`, the product
  of `0.1` and `14`, changed in its last place on its way through either, whatever the format; a
  protobuf round trip could move it twice. The workspace builds serde_json with `float_roundtrip`,
  which reads every decimal as the float nearest to it.
  `a_float_keeps_its_bits_through_a_transforming_codec`, the reproducers of
  `crates/jaq/src/number_properties.rs` and the scenario outlines **Kafka emitter and ingestor keep
  every digit of an F64 through a JAQ native `<format>` codec** and **Kafka emitter and ingestor
  keep every digit of an F64 through a protobuf codec** retain that case. A protobuf signaling
  frame and a Sentry event read numbers the same way: the outline **Websocket endpoint signaling
  sends and matches a protobuf double with every digit** and
  `a_protobuf_frame_keeps_the_bits_of_a_double` hold the frame, and
  `envelope_keeps_every_digit_of_an_event_number` the event, whose public step compares numbers
  after Sentry has stored them.
- Two bounds of those codecs are their formats' own. `TOML` holds signed 64-bit integers: its
  writer writes a larger unsigned integer as it stands and its reader refuses it. A protobuf
  message does not carry a singular field that holds its default, and a zero of either sign is
  that default, so a negative zero of a `double` or `float` field reads back as the positive zero
  an ingestion program restores; an element of a repeated field keeps its sign.
- `SYSLOG` keeps microseconds in UTC and its own header rules, which its owning tests state.

## Contract Boundaries

- Every Arrow IPC stream from outside the node, a relay body, a snapshot section, a producer batch
  or a WASM guest's generated pool, passes one scan before Arrow's reader reads it, and the scan
  alone opens the reader: continuation markers and lengths inside the stream, the schema message
  first with only the field types Nervix carries, uncompressed record batches that declare exactly
  the field nodes and buffers that schema's fields take with every buffer inside its message body,
  and the end-of-stream marker ending the stream. A generated pool may also end where its last
  message ends, as the Arrow format allows a writer that closes its stream, and bytes after its
  marker are the pool's trailing bytes.
- Arrow's reader trusts what a stream declares and panics where the scan now refuses: on a buffer
  past its body, which `runtime-arrow-bodies-malformed` found, on a field type or type parameter it
  does not implement, a list without its child, a dictionary encoding without its index type, a
  schema without its field list, a validity bitmap shorter than the nulls it is declared to hold,
  an offsets buffer that ends inside an offset, variadic buffer counts no field takes and a
  fixed-size list too long to count. It also allocates each message's metadata and body from their
  declared lengths before reading them, so a message that declares a body of 2^60 bytes aborts the
  process; the scan refuses a declared length that reaches past the stream before anything is
  allocated. One hand-built stream for each lives in `src/runtime_schema/crafted_streams.rs`, and
  `a_body_arrows_reader_would_panic_on_is_refused_before_it_is_read`,
  `a_stream_arrows_reader_would_panic_on_is_refused_with_its_defect` and
  `a_generated_pool_arrows_reader_would_panic_on_is_refused_however_it_ends` hold every decoder to
  the scan's exact refusal of each; the inputs the malformed targets found are retained corpus
  regressions. On a guest's pool such a panic ended the processor's task; the scenario outline
  **A WASM processor output whose generated column `<defect>` reports a runtime error** retains a
  buffer past its body, an integer of 7 bits, a null counted without a validity bitmap and a body
  declared longer than its stream.
- The transport receives exactly the body length the grant declared, so a relay body cannot lose
  bytes in transit.
- A stream of no record batch decodes, where any number of sections is accepted, as an empty batch
  of the schema it declares.
- A decoder that takes any schema, the schema-free relay decoder and the generated pool's, accepts
  a timestamp whose zone name is empty, which Arrow's writer writes back as a timestamp without a
  zone. No schema of the node's own declares such a column, and every decoder with an expected
  schema refuses it, so the damaged-input properties compare a batch read back from the writer
  with the original as the writer writes it: every field, nullability, nested field and metadata
  entry, every row and every value, with that one zone spelling set aside.
  `a_rewritten_batch_differs_only_in_an_empty_timestamp_zone` holds the oracle to exactly that.
- A schemaful CBOR payload is one data item and an Avro payload is one datum; bytes after them are
  not read. A JSON payload must hold exactly one object, and a JSON object that repeats a key keeps
  one of its values.
- A remote branch key is read field by field and keyed by name, so a key that repeats a field keeps
  its last value, and a key is not checked against the parametrization its relay declares.
- The relay body travels as HTTP/2 data frames the transport reassembles by appending them, and a
  client consumer stream reassembles its delivery chunks inside the serving loop. Neither has a
  pure reassembly API a property could split arbitrarily; the interconnect simulation owns
  fragmentation of the transport. `client-consumer-stream-frames` holds each `DeliveryStart` and
  `DeliveryChunk` frame whole, a chunk of no bytes and of the 1 MiB the stream sends at most
  included; it does not put chunks back together, so no target holds reassembly to chunk
  invariance.
- A link carries a forwarded batch, and a stream a delivery chunk, as opaque bytes inside a frame.
  The frame targets generate arbitrary bytes for them; `client-producer-batches` and
  `client-emitter-deliveries` own the Arrow streams those bytes are in production.
- A frame is bounded by the relay pool's payload limit, 32 MiB by default. A link grants no batch,
  and a stream sends no chunk, larger than both nodes' relay bounds carry beside the frame's
  envelope, which the frame's archived layout fixes:
  `the_largest_batch_forwarded_within_a_bound_fits_a_frame_of_that_bound` and
  `the_largest_chunk_sent_within_a_bound_fits_a_frame_of_that_bound` hold that relation through the
  codec at every alignment of a narrowed bound, and pin the envelope to the archived frame and at
  most one alignment more. The largest batch the default session limits admit, 4 MiB less the
  submission envelope, and the largest chunk a stream sends, 1 MiB, both fit the default limit:
  `the_largest_batch_a_default_session_submits_fits_a_frame` and the boundary frames hold those two
  relations.
  `a_batch_past_the_payload_limit_is_refused_with_the_typed_encode_failure` and
  `a_chunk_past_the_payload_limit_is_refused_with_the_typed_encode_failure` narrow the limit to
  4 KiB and hold the codec to it byte by byte: every payload up to the largest one the limit
  carries reaches the other end whole, and every longer one fails to encode with the typed failure
  and leaves nothing charged.
- A damaged frame is read under the decoder's depth bound and charged for its encoded bytes. The
  frame targets hold the outcome, a typed decode failure or a canonical frame, and that no charge
  stays; they do not count the decoder's allocations, which `relay-wire-messages-malformed` does
  for the same codec on the decoding thread.
- The client library decodes a delivery through Arrow's reader directly, without the framing scan
  the node applies to the streams it receives. `client-emitter-deliveries` holds valid deliveries
  and their refusal under another row count or other fields; no target holds the client library's
  decoder to damaged streams.
- A body, a stream or a message is generated within the property's input limit, so the decoders'
  configured byte limits are reached by the deterministic boundary tests beside the properties
  rather than by generated values.
