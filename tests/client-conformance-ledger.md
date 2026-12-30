# Client wire cross-language conformance ledger

This is the executable ledger of [Client Wire 14](https://app.clickup.com/t/86bc1ahyr), which
[Clock Attach 05](https://app.clickup.com/t/86bc8azn1) extended with the domain clock events the
binding exposes, [Clock Attach 05A](https://app.clickup.com/t/86bc95p44) with the clock an attach
reports, and [Client I/O 04](https://app.clickup.com/t/86bc8bj89) with the producers and consumers
of client endpoints. Native Bindings adds the pyo3 Python package, magnus Ruby gem and JNI JVM
library over the shared Rust host runtime; the C ABI serves C and C++ only.
[Client Suites](https://app.clickup.com/t/86bcz5ctu) gives every binding host a language-level
suite and a guide. This ledger records which runtimes implement the session protocol
independently or reuse that runtime, how to build and run them, and exactly what each probe and
each host suite checks. The native libraries are application interfaces, each with a guide under
the [Client Libraries](../docs/src/client-libraries.md) index; the independent Go and TypeScript
probes are qualification clients rather than maintained SDKs.

The [Client Ingestors And Emitters](../docs/src/client-io-architecture.md) architecture chapter
connects the qualified endpoint operations to graph ownership, ACK/credit boundaries, buffer
lifetimes, restoration and runnable paced workflows. This ledger owns the qualification scope.
The authoritative [Client Host Bindings](../docs/src/client-host-bindings.md) chapter owns the
shared runtime, per-host lifetimes, failure mapping, Arrow exchange, packaging, and the contract of
the host suites and guides. A change to a binding, its shared runtime, a probe, a host suite or
this ledger keeps that chapter current in the same change.

## Paths

| Runtime | Path | Transport | Probe |
| --- | --- | --- | --- |
| C ABI, in process | C ABI over the shared host runtime | Native gRPC | `tests/common/client_conformance/c_abi_probe.rs` |
| C (C11) | C ABI over the shared host runtime | Native gRPC | `tests/client_conformance/c/probe.c` |
| C++ (C++17) | C ABI over the shared host runtime, owned through `std::unique_ptr` | Native gRPC | `tests/client_conformance/cpp/probe.cpp` |
| CPython 3.12+ | Shared Rust host runtime through the pyo3 package `nervix_client`, `crates/client-python` | Native gRPC | `tests/client_conformance/python/probe.py` |
| Java 21+ | Shared Rust host runtime through the JNI library, `crates/client-jvm` | Native gRPC | `tests/client_conformance/java/Probe.java` |
| Ruby 3.3+ | Shared Rust host runtime through the magnus gem, `crates/client-ruby` | Native gRPC | `tests/client_conformance/ruby/probe.rb` |
| Go 1.25+ | Independent native client, `flatc --go` and `google.golang.org/grpc` | Native gRPC | `tests/client_conformance/go/` |
| Node.js 24 | Independent native client, `flatc --ts` and the built-in `WebSocket` | Binary WebSocket | `tests/client_conformance/node/probe.ts` |
| Bun 1.4 | The same TypeScript client, unchanged | Binary WebSocket | `tests/client_conformance/node/probe.ts` |

The shared owner is the host session runtime, `crates/client-host`, which C and C++
hosts reach through the C ABI of `crates/client-ffi`, whose contract is
`crates/client-ffi/include/nervix_client.h`, and CPython hosts through the Python package of
`crates/client-python`, JVM hosts through the JNI jar of `crates/client-jvm`, and Ruby hosts through the native magnus
gem of `crates/client-ruby`. Every binding host drives the Rust client's own state machine, so leader
retry, request correlation, reconnection, execution identity and subscription restoration are the
ones `nervix-client-core` tests, and no host reinterprets an uncertain outcome.
The Go and TypeScript clients implement the protocol themselves: they correlate replies by request
identity, follow a leader redirect with the same execution reference, and fail rather than report
success when an outcome is unknown. Other JVM languages reach the binding through the same Java classes and JNI library as Java. Kotlin and Swift have no live probes in this inventory.

## Build and run

`just test-client-conformance` builds every artifact below into `target/client-conformance` and runs
every probe against one- and three-node clusters. Its argument selects runtimes by tag, for example
`just test-client-conformance '@client_probe_python or @client_probe_bun'`. The in-process probe
runs in the ordinary scenario suite. The CI job `client-conformance` runs the whole ledger for a
pull request labeled `client-conformance`.

| Runtime | Build | Run |
| --- | --- | --- |
| Shared binding | `cargo build --package nervix-client-ffi` | Loaded from `target/debug/libnervix_client_ffi.so` |
| C | `cc -std=c11 -Wall -Wextra -Werror -pthread -I crates/client-ffi/include tests/client_conformance/c/probe.c -L target/debug -lnervix_client_ffi -Wl,-rpath,target/debug -o target/client-conformance/c-probe` | `target/client-conformance/c-probe` |
| C++ | `c++ -std=c++17 -Wall -Wextra -Werror -pthread -I crates/client-ffi/include tests/client_conformance/cpp/probe.cpp -L target/debug -lnervix_client_ffi -Wl,-rpath,target/debug -o target/client-conformance/cpp-probe` | `target/client-conformance/cpp-probe` |
| Python | `just build-client-python`: `maturin build` of `crates/client-python` into an abi3 wheel under `target/client-conformance/wheels`, installed with `pyarrow` into the CPython 3.12 environment `target/client-conformance/python` | `target/client-conformance/python/bin/python tests/client_conformance/python/probe.py` |
| Java | `just build-client-jvm`: Java 21 classes, JNI library bundled into `target/client-conformance/java/nervix-client.jar`, and compiled probe | `java -Xcheck:jni -cp target/client-conformance/java/nervix-client.jar:target/client-conformance/java/probe Probe` |
| Ruby | `just build-client-ruby`: native extension built against the current CRuby 3.3+ interpreter, packaged into a gem and extracted under `target/client-conformance/ruby` | `ruby -I target/client-conformance/ruby/lib tests/client_conformance/ruby/probe.rb` |
| Go | `flatc --go` into a copy of `tests/client_conformance/go`, then `go build` | `target/client-conformance/go-probe`, or `go-probe corpus <dir>` |
| Node.js | `flatc --ts`, `npm ci`, then `esbuild probe.ts --bundle --platform=node --format=esm` | `node target/client-conformance/node/probe.mjs`, or with `corpus <dir>` |
| Bun | The Node.js bundle; Bun is the release the probe's `package-lock.json` pins | `target/client-conformance/node-src/node_modules/.bin/bun target/client-conformance/node/probe.mjs` |

A probe of the C ABI reads `NERVIX_CLIENT_LIBRARY`, and every probe reads its target from
`NERVIX_PROBE_GRPC_URI`, `NERVIX_PROBE_WEBSOCKET_URI`, `NERVIX_PROBE_USERNAME`,
`NERVIX_PROBE_PASSWORD` and `NERVIX_PROBE_DOMAIN`, and its subscription from `NERVIX_PROBE_RELAY`,
`NERVIX_PROBE_SUBSCRIPTION` and `NERVIX_PROBE_ROWS`. An independent probe also reads the UUIDv7
reference of its leader-only command from `NERVIX_PROBE_EXECUTION_REFERENCE`.
Run with the `clock` argument, a binding probe follows the domain's clock instead and reads no
subscription. Run with the `io` argument, it
publishes to the ingestor `NERVIX_PROBE_INGESTOR` names, consumes the emitter
`NERVIX_PROBE_EMITTER` names, and reads no subscription either.

## What every probe proves

`A <runtime> client round-trips an operation, typed rows, an error and a closure` runs each runtime
against a one- and a three-node cluster. The harness waits for every node to agree on the leader,
chooses another node when one exists, and logs the leader and the probe's starting node. The
one-node example is a direct-connection control. Every runtime repeats the typed-row scenario with
an unpartitioned parametrizer and with four partitions: the existing `acme` and `beta` keys select
partitions three and one. Both declarations use the same complete report
oracle, so partition ownership changes neither the public branch identity nor any typed value.
The report compares row lines independently of their order across branches while keeping
the operation, schema and closure lines ordered.

The independent Go, Node.js and Bun probes first create an otherwise unused schema, a leader-only
command whose completion they require before the common read operation. In a three-node example,
they must report its redirect. The harness supplies a UUIDv7 execution reference and checks the
original request, the repeated request and the terminal outcome against that exact reference. Go
follows a command reply's `LeaderRedirect`; TypeScript follows `SessionEnding{LeaderRedirect}`
and keeps its subscription on the replacement console session. A successful operation without
that redirect evidence fails the three-node example. The remaining report is shared by every
runtime and held to one expected report:

- An operation: `SHOW CREATE RELAY` completes.
- An error: a malformed statement fails with one diagnostic at the exact source span.
- The schema a subscription announces: every field's name, type, nullability and sensitivity, the
  parametrizer and its key fields.
- Typed rows from two interleaved branches: every integer width at both extremes, 64-bit
  values on both sides of the JavaScript safe-integer boundary, an absent and a present-zero optional
  value, multi-byte text with an embedded NUL, bytes that are not UTF-8, empty text and bytes,
  `-0.0`, the smallest subnormal and the largest finite floats by their bits, the extreme DATETIME
  nanoseconds, the longest, the zero and the shortest DURATION a literal writes, read as signed
  nanoseconds, and a sensitive field that is always redacted. The ingestor passes integer, text,
  bytes, datetime, optional and sensitive fields through `coalesce`, `concat`, hex encode/decode,
  and `nullif` calls before the client reads them, so the report covers function output through
  the final transport as well as the transport's scalar encoding. A `DECIMAL<10, 2>` and a
  `DECIMAL<40, 4>` field, which no codec carries, are absent from those rows; four more rows that
  the scenario's own client producer sends into the same relay carry them at both extremes of both
  widths, at the smallest negative value, at zero and absent. Every runtime reports a decimal as
  the hex of its unscaled integer, two's complement from the least significant byte, read from the
  field type's digits and the cell's 16 or 32 bytes; a binding host reads it through its host's
  exact decimal or, in C and C++, through `nx_decimal_text` and back through `nx_decimal_words`.
- A closure: deleting the subscription completes.

The C ABI in process, C and C++ also run `A <runtime> C binding connects to an HTTPS seed and
distinguishes session-local repeats from durable recovery` against one- and three-node HTTPS
clusters with the fixture's private CA supplied through `nx_connect_options`. Those examples
start at an unavailable HTTPS address and reach a live HTTPS seed. The probes set connect,
request and retry deadlines, check that an empty subscription event stream waits to its call
deadline rather than closing, and repeat the same prepared ATTACH, CREATE SUBSCRIPTION and DELETE
SUBSCRIPTION executions. ATTACH and CREATE are refused on repeat; DELETE confirms the already
absent subscription. None uses its reference for durable outcome recovery. The binding's owner
tests also check both restoration event kinds' borrowed messages, typed waits and the nanosecond
length only a declared retry has, wrong-kind and missing-output failures, and copied options
buffers.

`A <runtime> client reads the cause, message and typed wait of a restoration refused for now`
opens a subscription through a forwarded gRPC endpoint on one and three nodes, cuts that
connection, arms every node to refuse the next subscription opening as unavailable, with nothing
to announce its end, while it is down, and restores the connection. The C ABI in process, C, C++
and Java each report the interruption, then read the `unavailable` cause, the refusal message, the
`retry` wait and its positive length from the restoration failure event; a wait for an event has
no length to read. `A <runtime> client reads why a subscription whose relay was
dropped while it was disconnected ended` drops the relay instead while the connection is down, and
the same runtimes read the `relay_removed` end reason from the ended event, which S-7 makes the
answer to a reopening of a relay that no longer exists. The owner tests cover the matching
clock-event accessors because no domain-removal request is available to make a live clock
restoration fail on demand.

`A <runtime> client reads the running domain clock it attached to before its ticks and keeps its
generations apart` runs every binding host, the C ABI in process, C, C++, Python, Java and Ruby,
against a one- and a three-node cluster. The scenario starts a paced domain at a logical origin with
a time rate and holds the clock authority's first progress, which proves the owning node and that
every live node has installed the generation. The probe then attaches through a TCP forwarder in
front of `node-1`, which does not own the clock in a three-node cluster, and every probe prints the
same report:

- The attachment: `ATTACH DOMAIN CLOCK;` completes through `nx_session_execute`.
- The clock the attach reported, read with `nx_session_domain_clock` before any event: the domain,
  the generation, the paced state, and the period, skew, logical origin and time rate the scenario
  started the clock with, the rate by its bits.
- The projections of that clock at its own UTC anchor: the logical time there is the origin, one
  period's wait at the scenario's rate, the admission window of the first tick center alone, and
  an event at the skew's edge admitted where one nanosecond past it is refused.
- The first tick, read from its `NX_CLOCK_EVENT_TICK` event and held to the clock the attach
  reported: the same generation, a boundary of the logical origin plus one period for every id
  before it, and a serving node's logical reading that never precedes the origin. A read taken
  after it holds that tick or a newer one of the same generation.
- After the scenario runs `STOP` and a new `START` at another origin and rate, the paced state of
  the new generation from its `NX_CLOCK_EVENT_STATE` event, then that generation's first tick. A
  tick of the old generation after its stopped state, or of the new one before its paced state,
  fails the probe, and so does a read older than a state the probe took. The stopped state and a
  state reporting the new generation uninstalled can be coalesced away, so they are checked, not
  printed.
- After the scenario stops the forwarder, the interruption, then the paced state the restored
  attachment reports, then the first tick after it, each held to the same rules.
- The detachment: `DETACH DOMAIN CLOCK;` completes.

Tick ids, the authority's UTC observation and the UTC anchor depend on when the scenario ran, so
they are checked rather than printed.

`A <runtime> client publishes typed batches through a client ingestor and acknowledges their output
through a client emitter` runs every binding host, the C ABI in process, C, C++, Python, Java and
Ruby, against a one- and a three-node cluster, through a TCP forwarder in front of `node-1`. The
client ingestor parametrizes its rows by tenant, and the client emitter inherits every field, adds
an `echo` of the identifier and leaks the sensitive one, under a sequential window of one attempt.
Every probe prints the same report:

- The opens: a producer and a consumer whose expected fields differ from the endpoint's only in one
  field's sensitivity are both refused as a schema mismatch, read with `nx_error_open_refusal`.
  Then the opened consumer's and producer's generation, state, admission, window, ACK timeout, grant
  and batch limits, and every field of both schemas with its nullability and sensitivity, a list
  type by its levels.
- The waits: a read of no output ends by its deadline, and one cancelled from another thread by its
  token.
- A batch of the wrong schema: built for the consumer's schema, it is refused as the host's
  argument before anything is sent, and the same batch submitted as the stream other Arrow tooling
  would write is refused by the server as an invalid batch of another schema.
- The typed batch, built column by column: every integer width at both extremes, 64-bit values on
  both sides of the JavaScript safe-integer boundary, `-0.0`, the smallest subnormal and the largest
  finite floats by their bits, multi-byte text, text with an embedded NUL, bytes that are not UTF-8,
  empty and null text and bytes, the extreme DATETIME nanoseconds, the extreme signed DURATION
  nanoseconds written and read back, the extreme `DECIMAL<10, 2>` and `DECIMAL<40, 4>` values and an
  absent one, written as unscaled words the host derives from its own exact decimal (in C and C++
  from canonical text through `nx_decimal_words`) and read back exactly, an absent and a present-zero
  optional value, a `VEC<STRING>` holding an empty list and an empty string, an `ARRAY<I16, 2, 2>`
  at the `I16` extremes, and a nullable `VEC<ARRAY<DATETIME, 2>>` that is null, empty, and at the
  extremes. Its submission stays unresolved while its output waits, and the output rows are read
  from the delivery one level at a time.
- The settlements: a retry comes back with the same identity and a new reference, the first
  reference then settles as stale, and the retained one acknowledges; the submission completes.
  A rejected delivery finishes its submission as a processing failure the application rejected.
- The credit: two outstanding submissions take the producer's credit, so a third waits and ends by
  its deadline without being submitted; once both are acknowledged it is submitted and completes.
- The session loss: while one delivery is held unacknowledged, the scenario stops the forwarder.
  The consumer's read reports the interruption, the held delivery can no longer be settled, its
  submission's outcome is unknown because the session was lost, and a producer closed during the
  reconnect stays closed. When the forwarder returns, the consumer receives the held batch again
  under the same identity and the restored producer publishes one more batch, which completes.
- The closure: both handles close, and the endpoints report no producer, no consumer, and no
  outstanding or retained batch.

Beyond the shared report, each kind of probe checks what only it can reach:

| Probe | Checks |
| --- | --- |
| Binding hosts | Rows survive on a retained reference after the first is released, and read identically after collections, allocation churn, and release on another thread. Every column is copied in one call, every string and bytes value borrowed from the frame equals its copy, and every decimal a host reads as its exact decimal holds exactly its field's scale and equals the unscaled words copied in bulk. A wait cancelled from another thread reports `NX_ERROR_CANCELLED`, an expired deadline `NX_ERROR_DEADLINE`, and a cancelled command keeps its execution reference. A clock wait of a session that follows no clock ends the same two ways, and the clock the attach reported and the first tick event read identically on a retained reference after the first is released on another thread. |
| Binding hosts, producers and consumers | Every buffer a host passes a batch builder is overwritten as soon as the call returns, and the rows the consumer reads are still the ones the host built. The stream a host passes `nx_producer_submit_ipc` is overwritten or released as soon as the call returns, and the server still refuses it for its schema rather than as malformed. A delivery's batch borrows the stream the delivery carried. A delivery and its batch retained before the first reference is released on another thread read the same stream and rows, and the retained delivery settles the attempt. A submission's pending list names the one waiting submission, and a wait for its outcome ends by its deadline while its output is unacknowledged. |
| Python | The frame is a `memoryview` whose buffer keeps the event alive; it stays readable after every other reference is dropped and collected. A batch pyarrow builds with `decimal128` and `decimal256` columns is published, and pyarrow reads the output's decimals back exactly; a batch whose `DECIMAL<10, 2>` holds eleven digits is refused as the host's argument before it is sent. |
| Java | Cleaner releases unreachable handles. A read-only direct frame buffer retains its native event, including through slice/duplicate chains after explicit event close. Shared handle leases permit cross-thread cancellation and release. |
| Ruby | Native objects the collector no longer reaches are released; frozen, locked frame and IPC buffers and their slices retain their owners across session closure and collection. |
| Go, TypeScript | A request that omits the required subscription type is rejected rather than defaulted, and cancelling an identity that is not in flight reports `NotInFlight`. The TypeScript client reads every 64-bit value as a `BigInt`. |

## Host suites

A probe holds every runtime to one report. A host suite holds one binding to the behaviour its
guide documents, in that host's own test framework or registered native function table, asserting values and
errors. A suite has two tiers: its boundary tier needs no cluster, and its cluster tier runs
in `tests/features/runtime/client_suites.feature` against a cluster whose session listener serves
the HTTP or HTTPS transport its example names. `tests/client-suites-inventory.toml` registers every test by host, tier and stable identity,
and a run of either tier fails on a registered test that did not run or did not pass, on a skipped
test and on a test the inventory does not register. Each runner prints one
`NERVIX-SUITE <outcome> <identity>` line per test, which the scenario harness and
`scripts/client_suites.py check-run` read. `just validate-client-suites` holds each suite to its
binding's whole public surface, resolved by mypy for Python, Java compiler elements for the JVM,
native magnus registrations with Prism-parsed Ruby references for Ruby, and Clang-resolved
declarations and references for C and C++. Its guide follows the shared section list with every
code block an include of an anchored test.

The cluster runner can request a testing-build action on stdout and await its numbered confirmation
on stdin, through the exchange [Client Suites](../docs/src/integration-test-lifecycle.md#client-suites)
specifies. Python's registered
`test_a_refused_subscription_restoration_reports_its_cause_and_recovers`, the JVM suite's
`aRefusedSubscriptionRestorationReportsItsCauseAndRecovers`, Ruby's
`test_refused_restoration_is_observable_and_the_subscription_recovers`, and the C/C++ case
`test_b7_refused_subscription_restoration_reports_its_cause_and_recovers`, cut their session relay,
ask the scenario to arm every node's next subscription-opening refusal, restore the relay, read
`INTERRUPTED` and `RESTORATION_FAILED` with `UNAVAILABLE`, a message and a positive retry wait,
then read rows from the same subscription after restoration succeeds. All clear unused refusal
tokens during teardown, including when an assertion fails.

The corresponding clock examples are Python's
`test_a_refused_clock_restoration_reports_its_cause_and_recovers`, the JVM's
`aRefusedClockRestorationReportsItsCauseAndRecovers`, Ruby's
`test_refused_clock_restoration_reports_its_cause_and_recovers`, and the C/C++ case
`test_b9_refused_clock_restoration_reports_its_cause_and_recovers`. Each reads the initial unpaced
clock from the cached attach snapshot, cuts its relay, asks for `refuse-next-clock-attachment`,
then restores the relay. It checks `INTERRUPTED`, `RESTORATION_FAILED` with `IN_TRANSACTION`,
a nonempty message and a positive retry
wait, then the restored `STATE` of the same domain and generation. Each teardown clears unused
clock refusals, including on failure. This moves clock restoration failures into live host-suite
evidence. No public domain-removal statement exists, so domain-removed clock ends remain binding
owner-test evidence.

Python's `test_an_upload_completes_again_under_its_identity_and_refuses_another_archive`, the JVM
suite's `anUploadCompletesAgainUnderItsIdentityAndRefusesAnotherArchive`, Ruby's
`test_upload_identity_conflicts_are_typed_outcome_fields` and the C/C++ case
`test_b1_an_upload_completes_again_under_its_identity_and_refuses_another_archive` create a
resource, upload a local directory as its version through the host's execute call, execute the
same prepared execution again and see it complete without a second version, then change the
archive and read `IDENTITY_CONFLICT` from the typed upload failure of the failed outcome.

| Host | Build | Boundary tier | Cluster tier | Covers | Runs in | Guide |
| --- | --- | --- | --- | --- | --- | --- |
| CPython 3.12+ | `just build-client-python`: the wheel with pytest, pyarrow, polars and mypy in `target/client-conformance/python`, and alone in `target/client-conformance/python-bare` | `just test-client-python-api`, which `just test` runs | `just test-client-python-cluster`, or the `@client_suite_python` rows of `just test-client-conformance` | Connection over TLS with seeds and timeouts, execution and recovery by the same execution, resource uploads and their typed identity conflict, completion, subscriptions and their events, domain clocks across generations and a lost session, producers and every outcome class, consumers and every settlement, backup and restore, `with` blocks and collection-driven lifetimes, threads, typed exceptions, Arrow exchange with pyarrow and polars, and the wheel's packaging | Ordinary `tests` boundary tier and ordinary scenario-shard cluster tier; also `client-conformance` | [Python Client Library](../docs/src/client-library-python.md) |
| JVM / Java 21+ | `just build-client-jvm-tests`: the self-loading jar, pinned/digest-verified JUnit 5 console launcher and compiled suite | `just test-client-jvm-api` with `-Xcheck:jni` and exact inventory accounting | `just test-client-jvm-cluster`, or the `@client_suite_java` rows of `just test-client-conformance` | TLS/authentication/seeds/timeouts, execution identity recovery, resource uploads and their typed identity conflict, completion, typed subscriptions and restoration refusal, clock generations and reconnection, producers and credit/outcomes, consumer settlements and recovery, backup/restore, Cleaner/close/buffer lifetimes, concurrent calls and cancellation, records/enums and the exception hierarchy | Ordinary `tests` boundary tier and embedded JNI properties; cluster tier and independent probe in `client-conformance` | [JVM Client Library](../docs/src/client-library-jvm.md) |
| CRuby 3.3+ | `just build-client-ruby`: the native gem, extracted loader and fresh `GEM_HOME` install | `just test-client-ruby-api`; the Rust `host_suite` test runs the prepared minitest boundary tier in ordinary tests | `just test-client-ruby-cluster`, or the `@client_suite_ruby` rows of `just test-client-conformance` | TLS/authentication/seeds/timeouts, execution recovery, resource uploads and their typed identity conflict, completion, subscriptions and restoration refusal, clocks, endpoint metadata/credit/outcomes/settlements/recovery, backup/restore, blocks and ensure, collection and retained slices, GVL release, typed errors and exact scalar/nested IPC | The `client-conformance` job and ordinary boundary tests, with exact inventory accounting | [Ruby Client Library](../docs/src/client-library-ruby.md) |
| C11 | `just build-client-c-suites`: the shared binding, C11/C++17 programs and ASan/UBSan variants | `just test-client-c-api`, also the ordinary Cargo native integration target | `just test-client-c-cluster`, or `@client_suite_c` | Every B-1 to B-16 by named case: explicit releases, retained bytes and cross-thread lifetimes, embedded NULs, bulk columns, cancellation and deadlines, resource uploads and their typed identity conflict, completion, typed materialized state inspection, clocks, backup/restore, all producer outcomes and consumer settlements, gaps and reopen | Ordinary workspace tests and `client-conformance` | [C and C++ Client Library](../docs/src/client-library-c.md) |
| C++17 | The same build with the C++17 compiler and its own native executable | `just test-client-cpp-api`, also the ordinary Cargo native integration target | `just test-client-c-cluster`, or `@client_suite_cpp` | The C ABI cases compiled and run independently as C++17, plus typed custom-deleter `std::unique_ptr` owners, exception unwinding and a retained batch moved across a thread | Ordinary workspace tests and `client-conformance` | [C and C++ Client Library](../docs/src/client-library-c.md) |

Every boundary tier runs in the ordinary `tests` job from archived artifacts. The Python cluster
examples join ordinary scenario shards, which already carry its wheel. JVM, Ruby, C and C++ cluster
examples stay under `client-conformance`, whose toolchains and prepared artifacts they need. Local
host-cluster recipes and the full prepared conformance runner check the boundary tiers, including
packaging smoke, before starting scenarios. Ordinary Python scenario runners keep that gate too.

The native boundary tiers run both ordinary and ASan/UBSan programs; cluster tiers run their
sanitized programs over HTTP and HTTPS on one and three nodes. Both programs restore SIGPIPE's
default action before their first test, so a session relay their cases cut while the client writes
would end the process if the binding raised SIGPIPE. Their fixed ownership registry is
bounded to 512 entries per test and teardown joins every owned host thread before reporting.
The C ABI probes and in-process Rust probe remain independent evidence. Rust coverage observes
the binding and harness, while sanitizers judge host memory and undefined behavior; Deloxide does
not observe these separate host processes.

## Typed state inspection

Typed inspection parity for Python, Ruby and JVM runs in
`tests/features/runtime/native_binding_inspection.feature`: one and three nodes per host, empty
and refused reads (`NOT_MATERIALIZED` and `UNKNOWN_TABLE` with refusal detail), two sensitive
branches read as a flat `StateTablePage` through `SHOW RELAY … MATERIALIZED STATE record` with
`LIMIT 1`/`AFTER` and `WHERE` filtering, typed `Partition`/`Branch`/`State` column scopes,
schemas and read-only frames retained after the originating session and outcomes end.
The same host probes read `DESCRIBE LICENSE` as a cluster-license `StateInspectionPage` on the
same `StateInspection` envelope with typed rows and no branches. Its domain and model name are
absent, its entity kind is `LICENSE`, and its `summary`, `capabilities` and `transitions`
sections use the same Row sections. Each probe reports the three sections' columns in order, one
typed and nullable or required column per fact, and the scenario states them once for every host:
an empty `transitions` section keeps its schema, with each quota as a kind and a nullable bound
and the acknowledgement as a boolean. The Python probe also checks that its one unit lists
exactly those three sections in that order, and that `transitions` carries no frames and omits no
rows. Go, Node.js and Bun decode the typed entity union, `StateTablePage` with scoped columns,
`StateInspectionPage`, and `StateInspectionRefusal` (with optional detail, including
`UNKNOWN_TABLE` and a cluster-license `NotReady` refusal) in the shared corpus.
It is part of `just test-client-conformance` and has the focused
`just test-native-binding-inspection` runner. The host suites register
`test_inspection_metadata_and_verified_frames_survive_their_parents` (pytest/minitest) and
`inspectionMetadataAndVerifiedFramesSurviveTheirParents` (JUnit); the corresponding host guides
include their `inspection` anchors. Those tests read both `SHOW RELAY … MATERIALIZED STATE record`
flat tables (including `WHERE` filtering and scoped columns) and `DESCRIBE LICENSE` facts by
column name and type, as an application does: a string, an unsigned integer, a datetime and a
boolean. The C contract's `test_inspection_retains_typed_state_after_its_outcome_is_released`,
which C++ runs too, reads the flat state table and `DESCRIBE LICENSE` (`licensing_time` as a
datetime and `acknowledged` as a boolean). Native owner tests additionally check u64 boundaries,
all refusal variants and detail text, `StateTablePage` column scopes, exact complete JSON/frame
bytes and independent schema and slice lifetimes.
The shared host property `client-host-inspection-views` is registered for 64 cases with 32-byte
inputs covering `StateTablePage`, `StateInspectionPage`, and `StateInspectionRefusal` with
detail; it does not add a wire format or synchronization owner.
`client-python-inspection-enums` separately registers the bidirectional enum conversions
(including `InspectionColumnScope` and the state-table refusal codes) for 32 cases with 8-byte
inputs; deterministic vocabulary checks name every canonical code.

## Drop, stop and sync reports

Every host suite's cluster tier drops a reorderer that holds two rows back and reads `HELD_ROWS`
with the count two from the typed drop report, drops a relay that held nothing, and reads no report
from a command that dropped nothing. It then stops a domain of its own with two rows a reorderer
holds and reads the completed ending, every node's cuts and the two cut reorderer rows from the
typed stop report, and enforces a second stop, whose report names the enforcing command's own
execution reference. The tests are
`test_a_drop_report_says_what_the_dropped_entity_discarded` and
`test_a_stop_report_says_how_the_stop_ended_and_what_it_cut` (pytest and minitest),
`aDropReportSaysWhatTheDroppedEntityDiscarded` and `aStopReportSaysHowTheStopEndedAndWhatItCut`
(JUnit), and `test_drop_report_says_what_the_dropped_entity_discarded` and
`test_stop_report_says_how_the_stop_ended_and_what_it_cut` (C and C++); the host guides include their
`drop_report` and `stop_report` anchors, and each boundary tier checks the four enumerations.

It also saves a domain of its own twice, while a reorderer holds two rows and an emitter waits for
its consumer. `SYNC DURABLE TO OWNER;` completes: the typed sync report has the reached ending and
the level without a number of replicas, one partition each for the emitter, the ingestor and the
reorderer, in that order, on a named server with no replica asked for, and names
`EMITTER_UNCOMMITTED_RECORDS` of that emitter as the one state no save covers. `SYNC IN MEMORY TO 8
REPLICAS CANCEL AFTER 1s;` asks for as many replicas as the cluster keeps, and it has fewer servers,
so the statement's own limit ends it: the outcome failed and still carries the report, whose ending
keeps the limit's nanoseconds and whose partitions are cancelled, each waiting for more servers
beside the ones that keep a copy. A `SHOW NODES` and a `STOP` carry no sync report. The tests are
`test_a_sync_report_says_how_far_each_partition_came` (pytest and minitest),
`aSyncReportSaysHowFarEachPartitionCame` (JUnit) and
`test_sync_report_says_how_far_each_partition_came` (C and C++); the host guides include their
`sync_report` and `sync_report_cancelled` anchors, and each boundary tier checks the enumerations of
the report.

Go, Node.js and Bun read the three reports in the shared corpus: a drop of every discarded kind with
an entity that held nothing and two nodes that did not report, and a stop that completed, one an
operator enforced and one the licensing stop enforced, each with a node that cut every kind, one that
cut nothing and one that did not report. Six frames carry a sync report, one for each ending and for
each reason a statement is called off. Together they hold every level, a limit of nanoseconds,
partitions of every kind of unit with an owner and without one, one unit on three servers, every wait,
both failures and every state without a saved form.

`client-host-command-reports` rebuilds the three complete reports from the shared host views for 256
cases with 1024-byte inputs, `client-python-command-reports` and `client-jvm-command-reports` read them
back through pyo3 and JNI for 128 cases each, and the C and Ruby owner tests read every kind, reason,
ending, level, wait and failure. `client-wire-command-reports` carries them through the session codec,
and `client-wire-sync-report-malformed` alters the sync report's tables before they are decoded.

## State change reports

Every host suite's cluster tier has a deduplicator with two partitions remember one reading of each of
four sensors, each in a branch of its own, and deletes keys under a condition that divides by the
reading. The branch whose reading is zero fails: the test reads the failed disposition, the graph
node, table and operation, the failed branch with its 32-byte fingerprint and `CONDITION_FAILED`, the
failed partition beside the applied one, and the three deleted rows. It then runs the statement with
`CANCEL AFTER 0s` and reads every partition cancelled with `LIMIT_PASSED` and nothing changed, and
deletes the rest and reads every partition applied with the one row the failed branch had kept. The
relay before the deduplicator keeps the four readings as its records, so the test then sets each
reading to a hundred divided by itself: it reads `UPDATE`, the relay and its table, the one failed
branch with `ASSIGNMENT_FAILED` and the three rows changed, and a `SHOW` finds the zero reading as it
was and the other three corrected. Each host suite then opens a dedicated domain with a stateful
inferencer, runs `UPDATE INFERENCER ... STATE state SET ...` and `DELETE INFERENCER ... STATE state
WHERE ...`, and checks the typed `INFERENCER` / `state` / `UPDATE` and `DELETE` reports and `SHOW`
row counts. `SHOW NODES` has no report. The tests are
`test_a_state_change_report_says_what_each_partition_changed` (pytest and minitest),
`aStateChangeReportSaysWhatEachPartitionChanged` (JUnit) and
`test_state_change_report_says_what_each_partition_changed` (C and C++); the host guides include their
`state_change` anchors, and each boundary tier checks the four enumerations.

Go, Node.js and Bun read the report in the shared corpus: an update that applied, was cancelled for
every cause and failed for every reason across nine partitions, a deletion that applied in both of its
partitions, one with a hundred named failed branches and more not shown, and one of a graph node
without branches.

`client-host-state-change` rebuilds the complete report from the shared host view for 256 cases with
512-byte inputs, `client-python-state-change` and `client-jvm-state-change` read it back through pyo3
and JNI for 128 cases each, and the C and Ruby owner tests read every operation, outcome, cause and
reason.

## Memory warnings

Every host suite's cluster tier creates a schema, which warns of nothing, and then a relay that requests
a pebibyte, which no server has room for. The command completes, and the test reads the one server the
relay was planned for with its room, the relay with its one unit, its requested bytes and `REQUEST` as
what the figure stands on, that no other server has the room, and a shortfall that is the request less
the room. It then adds an ingestor for a Kafka topic whose broker never answers, with `MEMORY REQUEST
2MiB` under `MAX BRANCHES 3000`, and reads 6,000 MiB pending for the ingestor and at least 1 MiB for its
relay, whose figure stands on its declared limits, `MAXIMUM`. The tests are
`test_memory_warnings_say_what_a_change_needs_that_its_servers_lack` (pytest, minitest, C and C++) and
`memoryWarningsSayWhatAChangeNeedsThatItsServersLack` (JUnit); the host guides include their
`memory_warnings` anchors, and each boundary tier checks the two enumerations.

Go, Node.js and Bun read the warnings in the shared corpus: a server bounded by Data and one bounded by
a control group that could not read five other figures, graph nodes planned by a request and by their
limits, figures that are exact and figures that are lower bounds, a graph node another server has room
for, two ingestors that await their partitions, and a parametrizer with more partitions than its `MAX
BRANCHES`. The corpus frame of a restore carries the warnings of one of its domains, whose server is
bounded by its available RAM.

`client-host-memory-warnings` rebuilds the complete warnings from the shared host view for 256 cases with
1,024-byte inputs, `client-python-memory-warnings` and `client-jvm-memory-warnings` read them back
through pyo3 and JNI for 128 cases each, and the C and Ruby owner tests read every bound and basis.

## Domain memory

Every host suite's cluster tier creates a graph with a window processor, `MEMORY REQUEST 2MiB` and `MAX
STATE SIZE 1MiB` under `MAX BRANCHES 3`, and an HTTP request emitter that no record reaches, and reads
from `DESCRIBE DOMAIN` that the stopped domain has no live branches to count. It starts the domain, has
a reorderer keep two rows, and reads the window's request, the 6 MiB planned for its three branches,
`REQUEST` as what the plan stands on and its state limit with no copy using it; the bytes the reorderer
keeps, as an exact figure; and the emitter's figure as a lower bound, with its unmeasured
`request_body` told by what bounds it and its measured `response_body` at zero. The graph nodes, the
servers and the graph's total add up to the same bytes, every one of them in the servers' RAM, no server
is without an answer, and no branch of `by_customer` lives or was left uncounted. An outcome of any other
statement carries no report. The tests are
`test_a_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit` (pytest and minitest),
`test_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit` (C and C++) and
`aMemoryReportShowsWhatAGraphHoldsBesideItsRequestAndItsLimit` (JUnit); the host guides include their
`domain_memory` anchors, and each boundary tier checks the three enumerations.

Go, Node.js and Bun read the report in the shared corpus: a server that answered, with memory of its own,
of a whole GPU and of one instance of a GPU, a server that did not answer, graph nodes with a plan and one
that only holds, every limited resource, a measured buffer and one that names what bounds it, a
parametrizer of a stopped domain and one of a running domain with every reason partitions went uncounted.

`client-host-domain-memory` rebuilds the complete report from the shared host view, and
`client-ffi-domain-memory`, `client-python-domain-memory` and `client-jvm-domain-memory` read the same
facts back through the C ABI, pyo3 and JNI. The Ruby owner test reads them through magnus for 96
generated reports that between them hold every kind of fact.

## Batch buffers

What the binding copies on the way from a host's buffers to the session and back:

| Path | Copies the binding makes |
| --- | --- |
| A batch a host builds | Each builder call copies the buffer it receives before it returns. Finishing assembles the Arrow arrays from those copies without another, and submitting writes the canonical stream once. |
| A stream a host writes | `nx_producer_submit_ipc` copies the stream once before it returns. |
| A delivery's stream | None: `nx_delivery_ipc`, and `nx_batch_ipc` of its batch, borrow the stream the reply carried until the last reference is released. |
| A delivery's columns | `nx_delivery_batch` decodes the stream the first time it is called and keeps the batch, and each read copies one whole level of a column into the host's buffer. |

## The corpus

`crates/client-wire/conformance` holds frames the Rust encoder writes and `corpus.report`, the report
of them. `just test-client-wire` checks that the checked-in bytes are exactly what the encoder writes
and that decoding them prints exactly the report; `just update-client-wire-corpus` regenerates both
for review. The corpus covers what the live relay does not: fixed and variable lists, nested lists,
a list of 76-digit decimals, a NaN with a payload, infinity, a nullable and a sensitive branch key
field, command outcomes with
diagnostics, a drop report and stop and sync reports of every ending, a leader redirect with and
without a known leader, an unknown outcome, a rejection, a
subscription refused with its typed refusal and diagnostic, a subscription ending, and client
requests with a present-zero and an absent optional position, a preview fingerprint, a subscribe
that restores a subscription under the parametrized schema it expects, and the largest request identity.
It also covers the domain clock attachment: the attach and detach requests, a paced clock attached
at the largest generation with the extreme signed timestamps and a time rate read by its bits, clock
frames in the stopped, uninstalled and unpaced states, every refusal of an attach with its typed
refusal, a detach of a clock the session does not follow, and the end of an attachment with its
typed reason.
A tick frame carries its generation, id, boundary, authority UTC observation, and
serving node logical reading through the Rust, Go, and TypeScript readers. Producers are covered by
the open, submit, and close requests with a batch carried as opaque bytes, an opened producer with
its description under a parallel window, a refused open, a closed producer, a submission of
each of the four outcome classes with a typed cause, and the admission-change and end frames of a
producer. Server notices are covered by a frame of each kind (membership, leadership, cluster
parameters, runtime, control plane and licensing) across the three levels, whose reports print the
level and the kind beside the text. The two runtime frames also carry the error of a graph node, an
ingestor's decode rejection and a record too large for an emitter's destination, and their reports
print its class and the node's kind and name. The node inspection a `SHOW NODES` returns is covered
by nodes that gave a memory reading, a node without one and a node that is lost; the report prints a
line for every kind of holder, state included, by the holder's name, and one for every control group,
each figure as its bytes or the reason it is missing. The records there describe GPUs with memory of
their own, a GPU divided into partitions and one that uses the server's RAM, each by its permanent
identifier.
The cluster status is covered by a node that runs the graphs of one revision and refused a newer
one, and by a node that has loaded no graph; the report prints an absent revision as `none`, so a
reader that takes it for zero fails.
Memory warnings are covered by an outcome of a statement whose servers lack the room, with an exact
figure and one that is a lower bound, an ingestor whose partitions are pending and a parametrizer with
more partitions than branches, and by the warnings of one domain in the outcome of a restore. The
report prints each server's bound, every figure missing from its reading and each graph node with its
basis, so a reader that takes a lower bound for an exact figure fails.

Streamed `DESCRIBE` replies are covered by four exchanges, each under its own request identity and
ending with its one terminal outcome, whose message is the complete description. A deduplicator's
exchange carries a unit's counts with and without resident memory, a unit with no lines, an
unassigned unit's `OwnerUnavailable` refusal and the metrics. An inferencer's carries its loaded
sessions and their native memory, the working memory of its runs in progress, a present published
and an absent persisted revision, and one
replica with a revision and one without. A parametrizer during a repartition sends its header in a
start and a details record, one node's units in two consecutive records with counts and a
`NotReady` refusal, unassigned units and its totals; another parametrizer's totals are refused.
Each reader prints every part with its request identity, so a reader that drops a part, files it
under another request or takes a part for the answer fails the shared report. The Rust decoder in
`nervix-client-wire` is held to the same frames, and through it the Rust client, the CLI and the web
console stream the parts. The Python, Ruby, JVM, C ABI, C and C++ hosts expose no part of a streamed
`DESCRIBE`: they read its terminal outcome, whose message carries the complete description, like
any command outcome, so no host probe reads the parts.

`A <runtime> client reads every frame of the conformance corpus the Rust encoder wrote` holds the Go
reader and the TypeScript reader on Node.js and Bun to the same report. Together with the live
scenarios, where the Go and TypeScript clients write every request the Rust server reads, this is
the independent interoperation with Rust in both encoding directions.

## Runnable applications

[Client I/O 05](https://app.clickup.com/t/86bc8bj8d) added
`examples/paced-simulation/python/paced_simulation.py`, a runnable application rather than a probe.
It uses the native `nervix_client` package over the Rust client. Its `DomainClock` projects every
wait and admission check, `BatchBuilder` constructs the input columns, and typed batches expose
the delivery columns. Producer, consumer, clock and inspection loops share one session across
Python threads; blocking calls release the GIL and Python owns each object's lifetime.
`paced_simulation.feature` runs it with `just test-scenarios` beside the Rust driver, on one and
three nodes, against the published example graph. `just tests-deps` builds and installs the wheel
into the interpreter the scenario harness starts.
The contract-change outline alters both emitters and the ingestor within one START generation and
checks reopening, completed outcomes, and each ledger reading's exact effect. Separate one- and
three-node cases check refusal after endpoint removal, schema change, and an unusable consumer
credit request. Outcome threads retain the Python producer object and its credit independently
of the replacement, so neither a late outcome nor object collection affects the replacement.
The credit-wait outline changes the ingestor while a tick waits for the first batch's outcome,
checks that its refusal leaves that reading unapplied, and explicitly replays it exactly once.
A delayed consumer refusal after the last submitted tick also exits promptly instead of waiting
for the outstanding-outcome deadline or a producer close that cannot drain that output.

## Reader boundaries

| Boundary | Probe contract |
| --- | --- |
| Fingerprints | A fingerprint is a table containing exactly 32 bytes. Rust refuses another length, and the corpus readers check it. |
| JavaScript float values | A client that needs exact float bits reads those bits directly, as the TypeScript probe does, instead of materializing a JavaScript Number. |
| Go and TypeScript verification | These FlatBuffers runtimes have no full structural verifier. The probes check the identifier, union discriminants and required values they read. |
| Concurrent producer batches | Outputs of batches outstanding at once may arrive in either order. Each output must preserve its batch's rows, as the ordering contract requires. |

## Limits

- The binding's column access to a subscription's Row events covers scalar, string and bytes
  fields. A list field reports its shape, and its values are read from the borrowed frame with
  generated code. A producer's or consumer's batch reads and writes every field, a list one level at
  a time.
- The loss of an acknowledgement's answer cannot be timed against a live cluster, so the probes do
  not cut a session between the server applying a settlement and its answer. The binding's unit
  test `a_consumer_reads_and_settles_a_delivery_and_a_lost_confirmation_is_uncertain` does, and the
  settlement reports `NX_ERROR_UNCERTAIN`.
- The probes connect over plaintext, except the C binding's connection-policy outline, which
  reaches an HTTPS seed. TLS selection is the Rust client's and is not reimplemented by a binding;
  every host suite's cluster tier connects over TLS with the fixture certificate authority, and
  the JVM, Ruby, C and C++ tiers also over plaintext.
- C and C++ consume the binding. No independent C or C++ reader is maintained.
- Only the Rust client restores subscriptions and domain clock attachments after reconnection. The
  Go and TypeScript clients show that the protocol is implementable, not that they recover; a
  binding host inherits the Rust client's recovery.
- An attach refusal reaches a binding host as a failed disposition and the server's message, not
  as a typed refusal; `nx_session_domain_clock` tells whether the session follows the clock after
  it. A refused restoration of a subscription or a clock reaches it with the typed cause
  `nx_event_restoration_cause` or `nx_clock_event_restoration_cause` reads.
- The Go and TypeScript clients read the attach reply and the clock frames only from the corpus;
  no live probe of theirs follows a domain clock.
- The Go and TypeScript clients decode server notices, with their level and kind, only from the
  corpus: a live probe skips the notices its session receives, which arrive whenever its node sees
  a cluster event rather than at a point the report could fix. Binding hosts read notices through
  the shared host runtime, and each host suite's cluster tier reads the runtime notices of a junction
  error and of a record too large for an emitter's destination, each with its class and node; no
  probe reports notices.


Historical run results and audit findings are retained on [Client Wire 14](https://app.clickup.com/t/86bc1ahyr).
[Client I/O 04](https://app.clickup.com/t/86bc8bj89) retains the concurrent producer-batch observation.
