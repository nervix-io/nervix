# End-to-end benchmark framework

The benchmark harness runs the same declared streaming workload against Nervix, Vector, or Flink.
Each run gets fresh Testcontainers dependencies, fresh Kafka topics, a unique consumer group,
a high-rate idempotent producer, a timed steady-state warm-up, and a bounded wait
for the stable output the workload's declared load shape expects. Nothing depends on the
repository's long-lived Docker Compose stack.

Before accepting warm-up or measured input, the load driver requires readable, empty input and
output topics. A new partition can appear in metadata before its leader serves offsets, so setup
retries only `NotLeaderForPartition` and `LeaderNotAvailable` within the existing thirty-second
query budget for each topic. Nonempty topics and other query failures remain fatal. This readiness
wait precedes the measurement clocks; it does not retry measured work or relax the output audit.

List the available workloads and implementations:

```bash
just benchmark list
```

`kafka-filter-map` decodes JSON from Kafka, retains records for which `contains(value, "x")` is
true, uppercases `value`, and publishes JSON to another topic in the same Kafka broker. Every input
cycle sends one retained and one filtered input, producing one output message.

`kafka-dedup-window` is the stateful-processor workload: decode JSON from Kafka, retain the three
quarters of records whose value carries the retain marker, drop the duplicate of every key,
aggregate the survivors into tumbling windows, and publish one JSON summary per closed window. Its
measured path is ingestor → deduplicator → window processor → emitter.

All seven Kafka workloads have `nervix`, `vector`, and `flink` implementations. The four
`hot-path-*` workloads cover direct ingestion, a mapped processor, four-way fanout, and remote
delivery. `branch-owner-below-limit` passes every record unchanged through a parametrized relay
whose records all share one branch, far below the parametrizer's `MAX BRANCHES` limit, so it
measures the branch owner on the hot path without eviction.

## Running implementations

### RabbitMQ publication boundaries

`just bench-rabbitmq-publish` measures the production RabbitMQ queue emitter in `MODE NO ACK`
with 1, 100 and 1,000 messages per write and payloads of 200 and 4,096 bytes. It provisions an
isolated Testcontainers broker and queue before timing. Measurements take the repository's shared
benchmark lock, with a sixty-second acquisition deadline, so concurrent checkouts do not measure
these workloads together.

The `driver_enqueue` and `driver_round_trip` controls differ only in whether their timed region
includes a `basic.qos` answer. Enqueue completion says nothing about broker acceptance. The
`production_no_ack` case invokes the public production emitter and includes record allocation,
its required channel round trip and exact per-record outcome validation. Each sample checks and
consumes exactly its written message count and checks every payload byte outside timing; the
broker retains at most one write.
These are isolated publication costs. They do not measure graph throughput, FLUSH latency,
or CPU time. Keep those measurements separate when qualifying batching.

The benchmark uses the product's jemalloc allocator. Before timing each write shape it warms
one publication, then records the allocator's reported allocation-request delta and allocated,
resident and retained byte snapshots around another production publication. Queue observation
and consumption follow that sample. The counters cover the whole process, including driver threads,
and follow jemalloc's statistics refresh semantics. They are observations rather than an exact
per-thread allocation trace or an in-flight memory peak. Retained bytes here are jemalloc's
retained mappings; they are distinct from buffered payload bytes.

Pass Criterion filters and budgets after the recipe, for example
`just bench-rabbitmq-publish 'rabbitmq_publish/200_bytes/production_no_ack/100$'`.
`just test-rabbitmq-publish-benchmark` runs each body once, including its real-broker count oracle.
Its test mode first catches an intentional panic with a live fixture and checks that Docker
reports the private broker released. The runtime stays entered until every fixture is dropped.
An actual benchmark failure prints the broker's last 200 log lines under a thirty-second bound
before resuming the original panic, so teardown preserves its cause.
Its ordinary native coverage producer has the same name. It is separate from the in-memory
`bench-smoke` suite, so unrelated benchmark smoke checks do not start a broker.

Build the current checkout and run local Nervix:

```bash
just benchmark-nervix-local
```

Run a tagged Nervix image. The harness loads the domain and graph directly through the public
client-core API:

```bash
just benchmark-nervix-image nervix:benchmark
```

Run the Nervix graphs of the six workloads other than `branch-owner-below-limit` as a bounded
codec-declaration smoke check against a local image:

```bash
just benchmark-codec-heads nervix:benchmark
```

This uses the development-profile harness, two Kafka partitions and one second each of warm-up
and measured input. Every run retains its manifest's backlog bound and drain deadline and the
normal output audit. Pass an artifacts directory followed by workload names to select individual
graphs. These short runs verify graph execution; their timings do not establish performance.
`extra-bench-smoke` exercises Criterion bodies separately.

Run Vector 0.57.0 from its pinned official Debian image:

```bash
just benchmark run kafka-filter-map --implementation vector
```

Build Flink 2.0.1 with the matching Kafka SQL connector and run it:

```bash
just benchmark-flink-image
just benchmark run kafka-filter-map --implementation flink
```

The local and CI `run-all` recipes build the Flink image before starting the catalog. The Flink
container starts a local JobManager and TaskManager, submits the rendered SQL job, and signals
readiness only after the job reaches `RUNNING`. Flink assigns Kafka partitions directly, so its
manifests disable the consumer-group membership precheck; the output parity gate remains required.
The benchmark image gives the TaskManager an 8 GiB process budget for the catalog's 16-lane
stateful workloads.

Build the local Nervix binaries once and run every workload implementation in catalog order:

```bash
just benchmark-all-local
```

For pull requests carrying the exact `benchmark` label, the Docker workflow first completes its
normal amd64 Nervix runtime image. A separate downstream job then pulls that exact tag from GHCR and
runs the benchmark catalog against it. The downstream job builds only the benchmark harness; both
server startup and control-plane configuration target the completed image, with no CLI subprocess.
Adding the label starts a Docker build and benchmark run; subsequent commits rerun the complete
catalog. A least-privilege reporter job downloads the resulting artifact and updates one stable PR
comment with every workload and implementation. The runner attempts the rest of the catalog after
an individual implementation fails, retains successful measurements, and lists failed entries in
the same PR report while keeping CI failed. Fork PRs remain excluded because their untrusted
workflow tokens cannot push the image that this job consumes.

The same benchmark worker also runs `just bench-primitives` in the ordinary native mode. Its
atomic, publication, uncontended lock and shared-reference timings are retained as
`primitives/ordinary-cost.txt` in the benchmark artifact and in the job summary. These component
samples supplement the catalog's same-host product comparison; an instrumented model build is
never a performance baseline.

The underlying image-only entry point is available for reproducing that CI path:

```bash
just benchmark-ci nervix:runtime target/benchmarks
```

The generic `benchmark` recipe only builds the harness. Use `benchmark-nervix-local` when the
current server binary also needs to be built.

Override common load fields or workload parameters on any run:

```bash
just benchmark-nervix-local kafka-filter-map \
  --partitions 16 \
  --warmup-seconds 10 \
  --parameter emitter_flush_each=20s \
  --parameter emitter_max_batch_size=1GiB
```

`duration = "auto"` selects at least 30 seconds and twelve cycles of the slowest parameter whose
name ends in `_flush_each`. The example therefore runs for 240 seconds. `--duration-seconds N`
overrides that policy for reproduction or smoke testing.

Nervix consumes the flush values directly as Plexus durations and binary sizes. The runner derives
Vector's `batch.timeout_secs`, `batch.max_bytes`, and `end_every_period_ms` from those same
settings. Flink uses its native Kafka producer and SQL operators; its source and sink batching
cannot be equated to Nervix route flushes or Vector sink batches. Reports retain each product's
native settings. Vector measures its native maximum before serialization, while Nervix limits an
Arrow batch, so byte caps do not imply byte-for-byte equivalence.

`kafka-filter-map` also exposes `ingestor_mode`, the ingestor's whole `MODE` clause, so the same
graph can be measured under acknowledgement instead of the `NO ACK` default. The clause
contains spaces, so quote it twice when overriding it through a `just` recipe — the outer quotes
are consumed by the shell and the inner ones survive into the recipe:

```bash
just benchmark-ab main 5 kafka-filter-map \
  --parameter "'ingestor_mode=ACK PARALLEL MAX 1024 BATCH TIMEOUT 10ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s'"
```

`kafka-dedup-window` matches the drop rate and summed record count across all three implementations.
Vector's `dedupe` evicts by cache size; Nervix deduplication expires by `MAX TIME`. Vector's
`reduce` closes periodically. The Nervix window closes when its message or duration bound is met
and retains buffered records. The Vector cache is sized above the live keyspace, and its period
matches `window_max_delay`, so both produce the record total that parity checks. Flink uses
processing-time `ROW_NUMBER` deduplication and a tumbling SQL window of `window_max_delay`; it has
no `window_messages` closure bound. The optional Nervix sketch and the Plexus-only
`transform_expression` override are not comparable competitor settings; use the manifest defaults
for three-way comparisons.

The `hot-path-remote-delivery` Nervix graph places the source and destination on different nodes.
The Vector and Flink graphs exercise the same Kafka input-to-output contract in one container but
do not add a corresponding remote hop. Their rates are Kafka pipeline references; the comparison
report omits relative deltas and rankings for this workload. The fanout graphs each produce four
output records per input; Vector attaches four sinks, while Flink duplicates rows with a
four-value cross join.

## Load shapes

A workload declares in `[load.shape]` what the driver generates and what the measured path owes it
in return. The driver produces indivisible *cycles* of input messages, each cycle written to one
Kafka partition, and every shape states how many output records one complete cycle must yield.
The expected output count follows that contract, so a graph that drops records has to state its
drop rate rather than assume one output per input.

The uniform shapes send a unique `id` per cycle. `uniform-passthrough` expects one unchanged output
per input, `uniform-uppercase` expects one uppercase output, and `uniform-fanout` expects the
declared number of unchanged copies. `uniform-filter-map` sends one retained `x` value and one
filtered `y` value per cycle and expects one uppercase `X` output. Kafka high watermarks drive the
timed completion; afterward, a separate consumer verifies every expected ID, copy count, and value
across warm-up and measured records. The audit runs after the end-to-end timer stops.

`completion_seconds` starts immediately after measured input generation ends. It includes the
producer flush, delivery acknowledgements, input topic visibility check, and wait for the full
expected output count. `end_to_end_messages_per_second` divides measured input messages by the
generation plus that completion time. A short completion tail means that most work finished while
input was still being generated; it does not mean that the whole workload took that tail time.

`peak_backlog_messages` is the largest sampled difference between accepted input and output work
accounted for between send batches. The cap is a producer throttling ceiling, not a target or a
measurement of a product's internal queue. Staying below the cap only means that the ceiling was
not reached; backlog can still grow substantially during a short run. The reported rate is
achieved throughput, not a measured maximum. The comparison also shows the first backlog sample
after generation stops and the raw report keeps the samples taken after producer flush.

`keyed-windowed` sends cycles of `keys_per_cycle` distinct keys, each produced `copies_per_key`
times as one pass over the key list per copy. The first `retained_keys` keys of a cycle carry the
retain marker `x` at the head of their padded value; the rest are all padding. Every payload is the
same width, so `wire_bytes_per_message` stays a single number. A cycle therefore produces
`keys_per_cycle × copies_per_key` messages, of which `retained_keys × copies_per_key` pass the
filter and exactly `retained_keys` survive deduplication. Because the filter reads only the key's
own value, that count holds whether the node filter runs before or after deduplication.

Window output cardinality is not a function of the input count, so `keyed-windowed` parity is the
sum of the `count_field` the summaries carry rather than a count of output messages. The driver
consumes the output topic from its beginning on a run-scoped assignment and accumulates that sum,
which also drives the live backlog signal, the warm-up handshake, and the drain wait. This checks
the aggregate total, not each input key's identity; the report labels that distinction.

Duplicates of one key are `keys_per_cycle` messages apart on one partition, far enough to exercise
a live keyspace. Distance alone does not keep them together: the broker appends and serves records
in record batches, and nothing bounds the time between two batches of one partition, so a broker
that stalls between the batch holding a key's first copy and the batch holding its second delays
only the second. When that delay exceeds `MAX TIME`, the deduplicator correctly expires the key and
emits the second copy as well. The driver therefore sends every keyed cycle as exactly one record
batch: `batch.num.messages` is the cycle's message count, so a batch is sent when the cycle's last
message is queued, and a batch waits up to 50 seconds for the rest of its cycle rather than the 5
milliseconds the uniform shapes use. A cycle that cannot fit one record batch of 1,000,000 bytes is
refused before the run starts, and a run fails when a cycle takes 50 seconds or longer to queue.
Raising `dedup_max_time` widens the retained keyspace and the memory it costs without changing the
expected output.

Warm-up sends at least one complete cycle per partition and continues under the same backlog bound
for `load.warmup_seconds`. It then waits for the exact records those cycles owe and requires both
the output message count and output record count to remain unchanged for the parity confirmation
interval before it establishes the measured-phase baseline. The catalog uses ten seconds so Kafka,
network, allocator, processor, and output paths reach steady state before measurement begins.

The window that is still filling when generation stops closes on its duration bound, so the
reported `completion_seconds` for a windowed workload includes up to one `window_max_delay` of waiting
that is not backlog.

## Making `MAX BATCH SIZE` bind

A byte cap only clamps a batch; it never grows one. Batch size is arrival rate × flush interval, so
the cap fires only when that product exceeds it. `kafka-dedup-window` carries the binding caps on
its two high-volume routes — the ingestor route at the full input rate and the deduplicator route
at three eighths of it — with `FLUSH EACH 50ms MAX BATCH SIZE 64KiB`. The emitter cannot bind,
because it sees one summary per closed window.

Confirm it from the subject's `messages_per_batch` histogram, scraped from the observability port
during a run. At the manifest defaults the size boundary decides both routes; raising only the caps
hands the decision back to the 50 ms interval and the batches grow:

| Route | `64KiB` caps | `--parameter ingestor_max_batch_size=8MiB --parameter dedup_max_batch_size=8MiB` |
|:--|--:|--:|
| ingestor → deduplicator | 786 rows | 1,741 rows |
| deduplicator → window | 576 rows | 699 rows |

## Comparing two local builds (A/B)

### Typed window admission

`just bench-window-admission` measures the sum, count, moment, and histogram-index kernels for
one nullable 4,096-row run. Use `just benchmark-ab` with `kafka-dedup-window`, one partition,
and the precision-10 sketch for the complete window path. The command, measurements, and
generated-instruction inspection are in [SIMD kernels 05](https://app.clickup.com/t/86bc85vat).

### VM failure packing and selections

`just bench-vm numeric_kernels` and `just bench-vm execute_program_batch_size` measure the checked
lanes, whose failure bytes the kernel crate packs into bitmap words, and complete programs whose
`WHERE` selects rows through bitmap operations. Build both revisions' Criterion binaries before
timing, then alternate the baseline and candidate runs so host load affects both alike.
`just build-vm-bench-x86-64-v3` builds the same harness for the Docker image's x86-64-v3 payload
for `objdump` inspection. The measurements and generated-instruction inspection are in
[SIMD kernels 06](https://app.clickup.com/t/86bc85vbf).

### JSON emission from Arrow columns

`just bench-json-encode` measures a 1,024-row Arrow batch with integer, clean UTF-8, and
mixed escaped and clean string columns. Its columnar case includes the once-per-batch escape
classification; the serde case serializes the same values from a direct Rust row struct. The
serde case is a reference cost for this fixture, not the former server codec path. Run
`just bench-json-encode --test` to check both benchmark bodies, and use
`just benchmark-ab origin/main 3 kafka-filter-map --partitions 1` for end-to-end server evidence.
The full measurements and generated-instruction inspection are in
[SIMD kernels 02](https://app.clickup.com/t/86bc85v8c).

### Emitter flush cost

`just bench-emitter-flush --rows 32 --iterations 1000 --trials 9` measures a retained emitter's
complete flush: buffering, identity-transformation encoding, scripted confirmation and host
outcome accounting. `--emitter` picks what the emitter makes of the rows:

- `records`, the default, encodes each row as one JSON record;
- `json-batch` and `cbor-batch` encode the flush as one payload of a batch codec;
- `mapped-rows` evaluates a `VALUES` mapping of one passed-through and one computed column and
  writes its columns through a row emitter, such as the ClickHouse and PostgreSQL ones;
- `keyed-row-writes` evaluates the same mapping and writes it through a row write emitter, such
  as the Snowflake one, whose writes the host repeats whole after a lost answer.

Each batch exceeds a one-byte size boundary and publishes in that call.
Construction, policy parsing and metric registration precede timing. Every iteration checks
the delivered row count. Each trial writes its emitter, row count, iteration count and elapsed
nanoseconds as JSON. The arguments bound rows, iterations, trials and warmup; the scripted connector
retains only the writes of that bounded trial.

Build both revisions before timing and alternate their executables on one host. Keep the same
compiler, profile, batch sizes and confirmation script, and retain source and driver identities
with the measurements on the owning task. The scripted confirmation isolates host work; broker
latency and end-to-end throughput are outside this measurement's scope. `bench-smoke` executes
one flush of records, of mapped rows and of keyed row writes, each with its row oracle.
`just check-emitter-flush-graph` also checks that the scripted boundary is enabled by
`benchmarks` and absent from the ordinary server's normal and build dependencies.

### Delivery latency per batch

`just bench-relay-interaction delivery_observation` measures what a node input records for one
accepted batch of 1, 64, and 1,024 rows: its traffic counters, its latest ingestion watermark, and
every row's delivery latency, recorded into a node input whose branch-local series sit beside its
global ones. The rows are one millisecond apart, so the 1,024-row batch spans the unit-resolution
and doubling ranges of the latency buckets. Use
`just benchmark-ab origin/main 3 hot-path-processor --partitions 1` for end-to-end server evidence.
The measurements and generated-instruction inspection are in
[SIMD kernels 03](https://app.clickup.com/t/86bc85v94).

### Processor branch tasks per batch

`just bench-processor-branches` measures what a processor branch task spends on each batch it
handles, through its production owner: a planned branch of a junction, of a reorderer that holds
what it takes for a millisecond and releases it in order, and of a correlator whose right batches
match every row its left batches left waiting, at 1, 16 and 256 rows per batch. Each sample hands
the branch task its batches through its input channel, as a unit does, and ends once the branch has
finished all of them; a drain acknowledges what the output relay delivers. The suite covers the
branch task's event loop, the ready copy a reorderer route and a correlator side keep for
inspections, and the dispatch of their output, but no relay hand-over between nodes. To compare two
revisions, build both before timing and alternate their executables on one host, saving the first
as a Criterion baseline and comparing the second against it. `bench-smoke` runs each body once and
checks that the processor passed rows on.

### Branch table of a partition

`just bench-branch-table` measures what the branch table of one parametrizer partition costs,
through its production owner and through the view of a node that follows it. It covers

- finding the branch of a record, which includes making the record's key, when 99 of 100 records
  name a branch that is there and when 9 of 10 name a new key;
- placing a new key, and applying that decision on the following node;
- expiring an idle branch, and applying that decision on the following node;
- placing a new key at the partition's limit, which retires the least recently active branch; and
- the bytes one branch takes on the owner's node and on a following one.

It repeats all of that for seven kinds of keys (a short text, two texts, texts that share their
beginning, random ids, two and three random ids whose first ones repeat, and numbers) with 100,
10,000 and 100,000 branches, prints the fastest and the middle of nine rounds, and writes every
round to `target/branch-table.json`. Pass another path as the first argument.

To compare two revisions, build both before timing, alternate their executables on one host with
`just bench-branch-table-executable <executable> <output>`, and pin every run to the same core: a
processor with fast and slow cores otherwise measures the scheduler. Compare the fastest rounds,
which other work on the host disturbs least. `bench-smoke` runs every operation once.

### Units with state per batch

`just bench-state-units` measures what a whole unit whose rows a `DELETE ... STATE` can remove
spends on each batch while no statement runs on it, through its production tasks. A deduplicator
runs with its supervisor and its branch task: every row brings a key it has not seen, which it
remembers for ten milliseconds, and passes on. A materialized relay runs with its state task: every
row replaces the one record it keeps. Both take 1, 16 and 256 rows per batch from the relay that
feeds them, and a sample ends once the unit has finished its last batch. Compare two revisions as
for the branch tasks above. `bench-smoke` runs each body once, and the benchmark checks after each
case that the deduplicator passed every row on and that the relay keeps the newest one.

### Binding a branch to its model's session

`just bench-inferencer inferencer_session_load` measures what a branch's first batch waits for
while the branch binds to its node's session of the model: `first` binds the first branch of
`table_score.onnx`, whose model holds a 4 MiB table, on a node that holds no session of it, so the
branch loads the session; `later` binds a branch while another branch keeps the node's session of
the model loaded, so the branch runs that session and loads nothing. Each sample ends the branch it
bound, and a first load's session goes with it. To compare two revisions, build both before timing
and alternate their executables on one host, saving the first as a Criterion baseline and comparing
the second against it. `bench-smoke` binds each case once.

### Carried inference state on one and three nodes

Run `just bench-inferencer-state-cluster` on an otherwise idle host. It uses the scenario runner's
development build and a fresh loopback cluster for each of four cases. All four load the same
`running_sum.onnx` model and run it once per message. With carried state, the model reads the
named field `total` of `STATE SCHEMA running_state` through `state.total` and Nervix passes the
output `SAVE` names to the next call. Without it, Plexus supplies a zero tensor on each call and
binds the successor as an ordinary output.
The two relays and the inferencer share the HTTP intake's node in every case.

Each case warms up with 200 acknowledged HTTP requests, then times 2,000 requests with up to eight
in flight. `INFERENCE_BENCHMARK` reports acknowledged rows per second and nearest-rank p50, p95
and p99 request latency in milliseconds. Any refusal fails the run. A final untimed request checks
that the model processed all inputs with the expected score. Use timings from passing cases and
compare the two modes at the same cluster size and on the same host.

### Guest callbacks on one and three nodes

Run `just bench-wasm-state-cluster` on an otherwise idle host. It uses the scenario runner's
development build and a fresh loopback cluster for each of six cases: a guest that saves 4 bytes
and one that saves 4 MiB, each without a replica on one and on three nodes and with one replica on
three. The guest counts the messages of each branch, the host saves its state after every callback,
and the HTTP intake answers a request once the callback that read it has completed. The two relays
and the processor share the intake's node in every case.

Each case is timed twice after 80 warmup requests: with one branch, which measures one callback, and
with eight branches side by side, which measures how fast one node works through the callbacks of
several branches. Every branch gets its next request once the previous one was answered.
`GUEST_BENCHMARK` reports acknowledged rows per second and nearest-rank p50, p95 and p99 request
latency in milliseconds. Any refusal fails the run, and the output relay's row count checks that
the guest counted every message once. To compare two revisions, build both scenario binaries before
timing and alternate them on one host with `just test-scenarios-binary <binary> --input
benches/wasm-state.feature --concurrency 1 --retry 0`.

### Expression VM function workbench

`just bench-vm` runs the existing Criterion VM harness. Its `execute_program_batch_size` group
measures complete expression plans at 1, 8, 64, 256, 1,024, 4,096, 16,384, and 65,536 rows.
`numeric_kernels`, `calendar_kernels`, `string_search`, `json_extraction`, and the other focused
groups retain their failure, null, pattern-cardinality, and function-specific cases. The
`vm_workload_shape` group holds programs fixed while varying contiguous versus sliced Arrow
arrays, fixed versus ragged lists, ASCII versus UTF-8 text, short versus long text, half-null
columns, and `repeat` output growth. Its 1,025-row case crosses the VM's 1,024-row inline limit
to show the executor offload cost beside 1- and 8-row batches.

Run timing with the ordinary allocator build. Criterion reports time and rows per second; the
filter keeps a comparison short enough to repeat on an idle machine. Run the first command on the
baseline revision, then the second on the candidate with the same Criterion target directory:

```bash
just bench-vm 'string_search/dynamic_1/32' --sample-size 20 --warm-up-time 2 --measurement-time 4 --save-baseline before
just bench-vm 'string_search/dynamic_1/32' --sample-size 20 --warm-up-time 2 --measurement-time 4 --baseline before
just bench-vm vm_workload_shape --sample-size 20 --warm-up-time 2 --measurement-time 4
```

`just bench-vm-alloc vm_workload_shape --test` builds the **same harness** with a one-shot System
allocator probe. Each `vm_allocation_evidence` line counts successful allocation and reallocation
calls and their requested bytes during one VM execution. `output_column_bytes` is the memory size
of all Arrow output columns, including projected input columns, so it is a size observation rather
than an allocation count. The probe is excluded from the ordinary timing build. It counts all
threads for that execution, including the blocking-pool worker above 1,024 rows. An isolated run
avoids counting unrelated allocator activity.

The microbenchmarks isolate VM execution, so they cannot establish full-stream throughput or
delivery latency. Use the serialized `benchmark-ab` recipe below for that claim. To make the
`hot-path-processor` workload exercise the dynamic pattern path while preserving its nonempty
input and one-output-per-input contract, pass this expression to **both** A/B arms through the
current harness:

```bash
just benchmark-ab origin/main 3 hot-path-processor --partitions 1 --duration-seconds 30 \
  --parameter "'transform_expression=CASE WHEN contains_any(input.value, vec(input.value)) THEN upper(input.value) ELSE input.value END'"
just benchmark-ab origin/main 3 kafka-dedup-window --partitions 1 --duration-seconds 30 \
  --parameter sketch_enabled=true --parameter sketch_precision=10
```

The manifest keeps `upper(input.value)` as its default. Record the exact baseline and candidate
SHAs, `rustc -Vv`, `lscpu` or the AArch64 CPU model, `Cargo.lock` revision, Criterion time and
throughput intervals, allocation probe output, and A/B throughput. The A/B run retains resolved
input parameters and wire bytes per message in its
artifacts. Use `/usr/bin/time -v` around an isolated Criterion filter to capture user and system
CPU time and peak RSS; these are process totals for the filter, not per-row CPU or allocation
measurements. The retained `nervix-metrics.prom` contains delivery latency histogram buckets;
derive a bounded p99 from those buckets for each run and relay target. Linux `perf` counters and
disassembly can refine a SIMD claim where the host grants profiling access. A run that fills its
configured backlog cap is a bounded-pressure result, not maximum throughput.

The window workload's optional sketch leaves `record_count` as the parity field and adds an
`APPROX_COUNT_DISTINCT(input.key, precision)` result to each summary. Its default remains the
existing exact-count workload. Change `--partitions` to change aggregate keyspace across lanes,
and `--parameter window_messages=N` to change the number of candidate keys per window. Compare
precision 4, 10, and 16 to expose the sketch's bounded-memory cost and its estimate error against
the known generated key counts; do not treat its estimate as an exact parity count.

VM numeric buffer loops may be widened by LLVM, while string search uses Aho-Corasick over Arrow
columns and JSON extraction uses `simd-json`'s runtime-dispatched SIMD parser. The dynamic-pattern
cache change measured here uses borrowed Arrow strings for its lookup; it does not add an explicit
SIMD path or change numeric results. The 1,024-row offload boundary remains unchanged. Exact
types, nulls, per-row errors, sensitivity, and caller-supplied domain time remain the contract to
check with the unit suite and the one- and three-node Cucumber scenarios after a tuning change.

### End-to-end A/B workflow

Performance claims are established locally on identical hardware. CI benchmark comments compare
Nervix and Vector within one run on whatever worker the job landed on, so they are a smoke signal
only, never a perf claim. Before merging a performance change, A/B it on an otherwise idle
machine:

```bash
just benchmark-ab main       # 3 interleaved runs per arm of kafka-filter-map
just benchmark-ab HEAD~1 5   # 5 runs per arm against the previous commit
```

`benchmark-ab <baseline-ref> [runs] [benchmark]` builds `nervix-server` twice — once from a clean
temporary worktree at `<baseline-ref>` and once from the current working tree — and caches the
binaries under `target/ab/`:

- `target/ab/<commit>/nervix-server` — the baseline binary, keyed by the resolved commit hash so a
  moving ref such as `main` re-keys correctly and a re-run skips the whole baseline build;
- `target/ab/candidate/nervix-server` — a snapshot of the current tree's binary, so a concurrent
  `cargo build` cannot swap it mid-comparison;
- `target/ab/build/` and `target/ab/worktree/` — the baseline build's dedicated target directory
  and temporary worktree. The worktree runs its own `just build-web-console`, so the baseline ref
  must already contain that recipe.

The harness `run-ab` subcommand then alternates the arms (baseline, candidate, baseline, …) so
slow machine drift cancels out instead of accumulating in one arm; the candidate always runs
second within a pair, which the per-run table keeps visible. Extra arguments are forwarded to
`run-ab`, so `--duration-seconds`, `--partitions`, and `--parameter` overrides work here too. With
the default 30-second auto duration, a 3+3 comparison takes several minutes after the builds.

Each run keeps the standard artifact layout under `target/benchmarks/ab/<arm>/`, and the summary —
per-arm mean/min/max of `end_to_end_messages_per_second`, the candidate-vs-baseline mean delta,
and a per-run table — is printed and written to `target/benchmarks/ab/ab-comparison.md`. A run
whose `peak_backlog_messages` reaches the configured cap is flagged; treat such rates as
bounded-pressure results, not maximum throughput.

Both arms are configured and measured by the current tree's harness and load driver, and
`run.toml`'s `git_revision` records that harness provenance for both arms; arm identity lives in
the summary labels and binary paths. Do not run concurrent builds or a second `benchmark-ab` from
the same checkout while a comparison is in flight.

## Adding a workload

Create one directory under `benches/benchmarks/<slug>/` containing `benchmark.toml` and one Upon
template per implementation. The manifest owns the common load shape and tuning parameters:

```toml
name = "example"
description = "What crosses the measured path"
dependencies = ["kafka"]

[load]
duration = "auto"
warmup_seconds = 10
partitions = 16
value_bytes = 128
max_backlog_messages = 4194304
wait_timeout_seconds = 120

[load.shape]
kind = "keyed-windowed"
keys_per_cycle = 1024
retained_keys = 768
copies_per_key = 2
count_field = "record_count"

[parameters]
emitter_flush_each = "10ms"
emitter_max_batch_size = "8MiB"

[implementations.nervix]
kind = "nervix"
template = "nervix.plexus.upon"
# Optional: start up to three Nervix nodes and run placement commands after START.
nodes = 2
after_start = "after-start.plexus.upon"
# Defaults to true. Set false for a graph that manages its own Kafka offsets.
require_consumer_group_membership = false

[implementations.competitor]
kind = "container"
image = "vendor/product:explicit-tag"
template = "product.yaml"
config_path = "/etc/product/config.yaml"
command = ["--config", "/etc/product/config.yaml"]
readiness_port = 8686
readiness_path = "/health"
require_consumer_group_membership = true
# Optionally also wait for a startup marker printed after a submitted job is running.
readiness_log = "BENCHMARK_READY"
# Set membership to false when the source assigns Kafka partitions without joining a group.
```

Templates receive `kafka_bootstrap_servers`, `input_topic`, `output_topic`, `consumer_group`, the
integer `lanes` list and `lane_count` resolved from the run's partition count, the manifest's
`parameters`, and a
`dependencies` map containing every started endpoint by its Cucumber key. Container
implementations join Kafka's run-scoped Docker network; a local Nervix process receives Kafka's
random host port instead. A multi-node Nervix implementation receives one certificate and state
directory per node, waits for the complete Raft membership, starts the graph, and then submits its
rendered `after_start` statements. This lets a workload establish remote placement before load
generation without embedding benchmark-only behavior in the server.

`just test-benchmark-framework` renders every workload and splits each Nervix graph and its
`after_start` statements with the statement grammar, as a run does before it submits them. A
template the grammar refuses therefore fails the ordinary tests of the pull request that adds it,
or of the grammar change that leaves it behind, instead of the next `benchmark` run.

The typed dependency contract is Kafka-to-Kafka. The shared test-environment crate retains the
other Cucumber dependency starters, but a workload using one of them needs a corresponding typed
benchmark dependency before it is exposed in a manifest, and a workload whose output cardinality
none of the declared shapes describes needs a new `[load.shape]` variant with its own exact parity
arithmetic. The uniform shapes declare unchanged, uppercase, filtered, or fanout output, and
`keyed-windowed` declares its complete cycle and retained output count.

The `hot-path-ingest`, `hot-path-relay-fanout`, `hot-path-remote-delivery`, and
`hot-path-processor` workloads use `--partitions` as the number of concurrent publishers. The
remote-delivery Nervix graph starts two nodes and pins its ingestors and destination relay on
opposite nodes. Run the Nervix cases with 1, 4, and 16 partitions to reproduce the contentionless
data-plane matrix.

### Kafka branch partitions

`kafka-branch-hashed` and `kafka-branch-inherited` run the same pass-through load. Both use three
Nervix branch partitions and 12 Kafka partitions by default. The hashed graph assigns each key by
its fingerprint. The inherited graph groups Kafka partitions by their native partition numbers.
Both graphs use the Kafka source partition as the branch key. The load driver includes that number
in the record so the graph can construct the key, and verifies it against the input assignment on
every output. Both graphs use Nervix-managed offsets, so warm-up verifies that records reach the
output topic without waiting for a Kafka consumer-group assignment.

| Workload | Implementation | Placement |
| --- | --- | --- |
| `kafka-branch-hashed` | `nervix` | One server |
| `kafka-branch-hashed` | `three-nodes` | Three servers, with the scheduler placing the readers and relay partitions |
| `kafka-branch-inherited` | `nervix` | One server |
| `kafka-branch-inherited` | `three-nodes-local` | One reader, relay partition and emitter on each server, with each relay and its emitter together |
| `kafka-branch-inherited` | `three-nodes-remote` | The same readers and relays, with the emitter owners rotated so each record crosses one server-to-server link |

Use identical load settings when comparing runs. The three-server inherited variants wait for the
Kafka topology to give all three relay partitions owners before requesting placement. They record
the status before relocation in `relay-partition-status.txt` and the installed placement in
`after-start.txt` before the load starts. The benchmark verifies the same input and output records
in every variant.

## Results

Every run writes to:

```text
target/benchmarks/<workload>/<implementation>/<run-id>/
```

Artifacts include the resolved parameters, rendered configuration, post-start statements when
declared, one subject log per node, image identity for container runs, load-driver log, and the
count/rate report. `output-diagnostics.json` retains final
per-partition counts and, for windowed output, the last 32 summaries with their Kafka partition and
offset. `container-diagnostics/` retains inspect output, a final resource snapshot, and logs for
Kafka and container subjects. A Nervix run attempts the end-of-run `/metrics` scrape even after a
load or parity failure, writing the raw response to `nervix-metrics.prom` and, when valid, its
benchmark projection to `nervix-metrics.toml`. The comparison reports `messages_per_batch` p50,
p90, and p99 bucket upper bounds for every runtime target, the exact mean from `messages_total /
batches_total`, and `relay_buffer_len` p50, p90, and p99 bucket upper bounds.

Every runtime series carries both `partition` and `instance` labels, using `-` for an absent
dimension. Reports retain their vocabulary `Unit` identity and physical node; distinct partitions
or ingestor instances never share counters or histograms. Comparisons display those identities
beside each target. The report's required `unit` field also retains the identity when written to
and read from `nervix-metrics.toml`. Invalid indices and a series naming both dimensions are typed
sample errors, with the scrape line and underlying integer or execution-unit validation cause.

`run-all` writes `benchmark-comparison.md` from the exact run directories produced by that
invocation; it never selects unrelated runs by timestamp. It attempts every declared workload and
implementation even when an earlier entry fails, and records every execution in a status table
before the completed measurements and failures. A run passes only after the output records the
workload's shape expects have arrived and remained stable for a confirmation interval, the uniform
output audit has passed where applicable, and, for Nervix, the metrics scrape has been parsed
successfully.

This is a single-host end-to-end benchmark. Its rate includes Kafka, the load driver, the selected
product, and the output drain. Compare products only with identical workload inputs, and do not use
a run whose `peak_backlog_messages` equals the configured cap as a maximum-throughput result.
