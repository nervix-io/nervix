# Developing Nervix

*Plexus, the Nervix graph definition language.*

This section is for working on Nervix itself. Everything here assumes a clone of the Nervix
repository and uses its `just` recipes; none of it is required to use Nervix.

## Clone The Repository

```bash
git clone https://github.com/nervix-io/nervix
cd nervix
```

## Prerequisites

The [Client Host Bindings](client-host-bindings.md) architecture chapter maps the C ABI, Python
wheel, Ruby gem and JVM jar to their shared Rust runtime and ownership contracts, and states the
contract of their language-level suites and [guides](client-libraries.md). The toolchains and
preparation commands for those native artifacts and suites are listed below.

Nervix is developed on Linux x86_64, Linux aarch64, and macOS arm64. The `just` recipes install an
ONNX Runtime build for the host and stop on any other.

The server uses `ort` 2.0.0-rc.15 with C API level 28. The installer pins ONNX Runtime 1.30.0
under `.nervix-deps/onnxruntime`. Linux CPU packages come from `scripts/vendor/onnxruntime` in the
checkout. The installer fetches the macOS CPU and Linux CUDA 13 packages from Microsoft. Install
the CPU package or, on Linux x86_64, the CUDA 13 package:

```bash
just download-onnxruntime
just download-onnxruntime gpu_cuda13
```

The optional second argument selects `host` (the default), `linux-x64`,
`linux-aarch64`, or `osx-arm64`. For example, `just download-onnxruntime cpu linux-aarch64`
installs the Linux ARM64 package from another supported development host. CUDA packages are available
only for `linux-x64`. Version and destination are fixed; update the runtime pin together with the
selected `ort` API level.

Install:

- Rust via `rustup`
- `just` (latest release)
- `zellij`
- `uv`, which runs the repository's Python tools, and the CPython headers and shared library
  (`python3-dev` on Debian and Ubuntu, or any CPython that `uv python install` provides), which
  the tests of the Python package, `crates/client-python`, embed

The JVM library requires a JDK 21 or later (`openjdk-21-jdk-headless` on Debian and Ubuntu).
`just build-client-jvm` compiles the API with `javac --release 21` and packages it with the current
target's JNI library into `target/client-conformance/java/nervix-client.jar`; all generated classes,
probe classes and native files stay under `target`. `just test-client-jvm-api` runs the inventoried
JUnit 5 boundary tier with `-Xcheck:jni`,
including bulk columns, Cleaner cleanup, cancellation and the original fresh-class-loader checks.
`just build-client-jvm-tests` downloads JUnit Platform console-standalone 1.13.4 from Maven Central
and verifies SHA-256 before use; it compiles the suite with `javac --release 21 -Xlint:all -Werror`,
without Maven or Gradle. `just test-client-jvm-cluster` runs its one- and three-node cluster tier
over TLS and plaintext through `client_suites.feature`. Java test identities are `class#method`; JUnit reports them
only after test teardown. `just validate-client-suites` uses Java 21 compiler trees and resolved
elements to check every public type, constructor, method, record component and enum constant.
Comments, string contents and methods on a different receiver never satisfy that member;
`just test-client-suites` checks these controls. Validation and documentation tooling require a
JDK 21 as well. `just test-client-jvm` also embeds the JVM for
the JNI failure and representation tests. The all-features workspace recipes `just test` and
`just test-coverage` enable `jvm-tests` and prepare the same fixtures, so they also require JDK 21.
The coverage build packages the jar and fixtures for its restored unit runner. Client conformance
CI and the workspace build/test jobs provision Java 21.
`NERVIX_CLIENT_JVM_TEST_ARTIFACTS` points embedded tests at the prepared Java artifacts; just exports
the configured build root's path so instrumented Rust builds use the same jar and fixtures.

The Ruby gem requires CRuby 3.3 or later, its development headers and shared library
(`ruby-dev` for the selected interpreter on Debian and Ubuntu), plus libclang for rb-sys.
`just build-client-ruby` compiles `crates/client-ruby` through the configured Rust wrapper and
packages a native `nervix-client-*.gem` under `target/client-conformance`. It extracts that exact
gem to `target/client-conformance/ruby`; the probe uses its `lib` directory. Each prebuilt gem
requires the Ruby minor ABI it was compiled against; rebuild with the interpreter that will load
it. The loader rejects another ABI with a clear error. No registry publication is involved.
`just test-client-ruby` embeds that interpreter for the boundary test and two bounded
representation properties. All-features workspace tests enable `ruby-tests` too, so build and
restored unit jobs provision the same Ruby version. `ruby/setup-ruby` provides CI's interpreter,
headers and shared library. No buffer or generated gem is written into the source tree.

The minitest suite in `tests/client_conformance/ruby/suite` uses Ruby's bundled minitest and Prism,
without another gem download. `just test-client-ruby-api` prepares the gem and runs its boundary
tier through the native `host_suite` test; that test also runs in ordinary workspace unit jobs.
`just test-client-ruby-cluster` runs the one- and three-node TLS/plaintext cluster rows.
Packaging prepares a fresh `GEM_HOME` beside the extracted gem, and each tier loads that installed
archive first. The coverage build prepares both forms from its instrumented extension and carries
them in the unit-test archive. `NERVIX_CLIENT_RUBY_TEST_ARTIFACTS` selects those prepared artifacts;
no test invokes a compiler or package manager. `just test-client-ruby-api-run` runs the prepared
boundary tier directly. `just validate-client-suites` compares native magnus registrations with
Prism-parsed constant and typed-receiver references, inventories every minitest identity and
checks the [Ruby guide](client-library-ruby.md)'s anchored includes. `just test-client-ruby-suite-reader`
checks registration, receiver, inventory, guide and actual minitest reporter controls.
The conformance job calls `just test-client-ruby-run` after its artifact build, preserving the
embedded tests and boundary tier without packaging that same gem twice.

The Python package builds with maturin, which `just build-client-python` runs as
`uvx --from maturin==1.16.0 maturin`, into an abi3 wheel for CPython 3.12 and later under
`target/client-conformance/wheels`, with its typed stub `crates/client-python/nervix_client.pyi`
and a `py.typed` marker. The recipe installs the wheel with `pyarrow`, `polars`, `pytest` and `mypy`
into a CPython 3.12 environment at `target/client-conformance/python`, which the probe and the
package's suite run in, and alone into `target/client-conformance/python-bare`, which the boundary
tier's packaging test loads it from; uv downloads CPython 3.12 when none is installed. The
package's own tests run with `cargo test` and embed the CPython that pyo3 finds on `PATH`, with its
library's directory as the tests' run path, so an interpreter outside the loader's default path,
such as pyenv's, runs them too.

The package's pytest suite, `tests/client_conformance/python/suite`, runs in two tiers.
`just test-client-python-api`, which `just test` runs, builds the wheel and runs the boundary tier,
which needs no cluster, and `just test-client-python-cluster` runs the cluster tier's one- and
three-node rows of `tests/features/runtime/client_suites.feature`, building only the wheel and the
scenario suite. `just validate-client-suites`, part of `just validate`, types the suite and the
paced simulation driver with `mypy --strict` against the stub through the repository's uv project,
and holds the suite, its inventory, the stub and the
[Python Client Library](client-library-python.md) chapter to the package's source. The
`client-conformance` CI job builds every host's artifacts, runs the JVM, Ruby, Python, C and C++ boundary tiers,
then runs the probes and the suites' cluster rows together.

The C ABI application suites use C11 and C++17 compilers with POSIX threads, AddressSanitizer and
UndefinedBehaviorSanitizer. `just build-client-c-suites` builds the shared binding and both ordinary
and sanitized programs; `just test-client-c-api` and `just test-client-cpp-api` run their boundary
tiers through a bounded Cargo integration harness. Ordinary workspace tests run the same harness.
`just test-client-c-cluster` runs both hosts' HTTP/HTTPS one-/three-node cluster examples. The
surface checker needs Clang and reads resolved declarations and references from each translation
unit, holding both programs to every function, typedef and enumerator of `nervix_client.h`.
`just validate-client-c-suites` checks that surface, the test tables, inventory and
[C and C++ guide](client-library-c.md) without building a cluster. No test invokes a compiler.

`just build-web-console` builds the console the server embeds. trunk uses a `wasm-bindgen` CLI
from `PATH` when its version equals the one `Cargo.lock` locks, and otherwise downloads it from
GitHub without retrying. So the build installs that exact version with `cargo install --locked`
into `target/tools/wasm-bindgen-<version>`, through the configured compiler wrapper, puts it first
on `PATH` and runs `trunk build --offline`. Cargo checks the crate against the registry index and
retries its own transient network failures. Offline, trunk stops at once when the CLI is missing or
reports another version. The image's `builder` stage runs the same installer,
`python3 scripts/wasm_bindgen.py install`, before its own offline trunk build.

### Debug information in development builds

The `dev` and `test` profiles emit line tables only (`debug = "line-tables-only"`): panics and
backtraces keep their files and lines, and debuggers step by source line, but variables and types
are not described. Full type information for every generic instantiation made the test binaries
several gigabytes and was the largest code-generation and linking cost of an incremental rebuild.
For a debugger session that needs variables, build with `CARGO_PROFILE_DEV_DEBUG=full`, which
rebuilds the dependency graph under that setting. The `loom` profile carries no debug information,
so the `loom` job's instrumented server build fits its runner ([CI runners](#ci-runners)). A Loom
failure still reports its panic location, Loom's location trace and its replay checkpoint, and its
backtraces name functions without their files and lines. The `fuzz` profile sets its own.

## Build Container Images

```bash
just docker-build-al2023
just docker-build-cuda
just docker-build-fips
just docker-build-cuda-fips
```

The repository's remote compiler-cache configuration is optional: `KACHE_S3_BUCKET`,
`KACHE_S3_REGION`, `KACHE_S3_ENDPOINT`, `KACHE_S3_ACCESS_KEY`, and `KACHE_S3_SECRET_KEY`. With all
five, the builder reads and publishes the shared remote cache; with none, kache still wraps every
compilation but keeps its cache in the builder's local store alone, so a first build compiles
everything; with only some of them, the build is refused. The recipes build and load a local image
by default; the existing tag, platform, push, and BuildKit cache arguments are available for
publishing builds. Every build on a builder shares its Cargo target directory, a BuildKit cache, and
Cargo judges a crate fresh by its files' modification times. So before it compiles, each build makes
every copied workspace file newer than any earlier build: Cargo reconsiders every workspace crate,
kache answers those whose content did not change, and an image never carries code older than the
revision it names.

Every image builds on and runs Amazon Linux 2023, the operating system the FIPS certificate of the
AWS-LC module names. The `builder` stage starts from Amazon Linux 2023's standard image and installs
its packages with dnf. GCC 14 (`gcc14`) takes the `cc`, `gcc`, `c++` and `g++` names, and clang uses
its installation for libstdc++ and the C runtime objects. Python 3.13 takes the `python3` name the
build's scripts use. Go, beside CMake and Perl, builds AWS-LC's FIPS module for the FIPS images.
Amazon Linux 2023 packages no LLVM newer than 18, so clang, lld, llvm-ar, llvm-nm, llvm-readelf and
libclang of `LLVM_VERSION` come from LLVM's release archive for the build platform, at the release
`LLVM_RELEASE` pins. The archive must match its pinned SHA-256 and carry a valid signature by the
release key `LLVM_SIGNING_KEY` names, read from the vendored `scripts/vendor/llvm/release-keys.asc`.
Only those tools are unpacked, under `/usr/lib/llvm-23`, and the build calls them as `clang-23`,
`clang++-23`, `llvm-ar-23`, `llvm-nm-23` and `llvm-readelf-23`. sysbench, which the runner
diagnostics run and Amazon Linux 2023 does not package, is built from its pinned release.

The arm64 binaries are cross-compiled on the build platform against a sysroot of Amazon Linux 2023's
own aarch64 packages: glibc with its static archives, kernel headers, GCC 14's runtime objects and
libgcc, and libstdc++, each checked against the Amazon Linux key. Clang's built-in list of aarch64
GCC triples lacks Amazon Linux's, so the build passes `--sysroot`, `--gcc-toolchain` and
`--gcc-triple=aarch64-amazon-linux` to every C, C++ and link step for that target, and to bindgen's
clang, which would otherwise read the build platform's headers.

The `builder` stage installs its build tools at the exact versions that `ARG`s in
`Dockerfile.al2023` pin, and every image build runs that step. kache and trunk come from their
projects' static musl release archives for the build architecture, fetched from the release download
URL with no GitHub API call, and each archive is checked against its pinned SHA-256 before anything
is taken out of it. Both projects build their releases with fat LTO in one codegen unit, which would
take minutes to compile. cargo-auditable and cargo-sonic compile with `cargo install --locked`
against the lockfile each crate published, so a later compatible release of one of their
dependencies can neither change them nor stop them compiling. Moving a tool to another version
changes its version pin and, for an archive, the checksum of each build architecture; an archive
that does not match its checksum fails the build. Kache's archive holds its client and the engine
the client runs only with, and the builder installs both and checks that each reports the pinned
version. The kache pin is the `KACHE_VERSION` that CI's kache-backed jobs install, which the recipes
pass to the build.

`Dockerfile.al2023` has two complete image targets: `cpu` (the default) and `cuda`. The recipes
select them with `--target cpu` and `--target cuda`, respectively. Both targets copy the same
binaries and Sonic bundle from the shared `builder` stage using `COPY --link`, so those artifact
layers are shared across the images. Each target has its own runtime base and ONNX Runtime
installation stage. The CPU stage reads the vendored archive for its target architecture.

Every image-building run of CI's Docker Build workflow builds the CPU image for amd64 and arm64.
The amd64 job then builds the CUDA image and the chaos client image from the same `builder` stage,
so they add only their own layers. A run from this repository pushes all four to
`ghcr.io/nervix-io/nervix`, tagged with the run's build ID: `<build>-al2023-amd64`,
`<build>-al2023-arm64`, `<build>-cuda` and `<build>-chaos-client-amd64`. The CUDA image is amd64
only, so its tag names no architecture. A pull request from a fork builds the images without
pushing them and skips the chaos client image. Only the CPU images enter the multi-architecture
`al2023-latest` manifest, which moves together with the operator's `latest` after both
[deployment checks](installation-kubernetes.md#deployment-qualification) pass.

The FIPS targets, `cpu-fips` and `cuda-fips`, take the same runtime bases. `just docker-build-fips`
and `just docker-build-cuda-fips` run the builder with `NERVIX_CRYPTO_MODULE=fips`, which builds
the server, its Sonic payloads and the CLI with their `fips` features into `/artifacts/fips`, in a
kache manifest of their own. Before the image exists the builder inspects every executable and
refuses one that links an AWS-LC module other than the FIPS module, and it records how the module
was built ([FIPS Images](cryptography.md#fips-images)). The recipes label the image with its module
and as a candidate. CI's Docker Build workflow builds no FIPS image; FIPS candidates come from these
recipes.

The local chaos recipes compile in the same `builder` stage, never on the host, whose C library an
Amazon Linux 2023 image does not have: Ubuntu 24.04 and Debian 13 hosts produce binaries that need
glibc 2.39, and Amazon Linux 2023 has 2.34. Its `NERVIX_LOCAL_BUILD` argument selects what they
need, with the workspace's cargo profiles instead of the release image's fat LTO, in their own
target directory and kache manifest. `just build-chaos-local-image` and
`just build-chaos-diagnostic-image` export the binaries through the `local-artifacts` target, for
the host's architecture, and lay them over an available image; `just build-chaos-client-image`
builds the `chaos-client` target with a debug wheel. An empty `NERVIX_LOCAL_BUILD` builds the image
artifacts.

Both images and the ONNX Runtime installer start from Amazon Linux 2023's minimal image,
`public.ecr.aws/amazonlinux/amazonlinux:2023.12.20261204.0-minimal`, and the builder from the
standard image of the same release, each with its multi-platform digest fixed in
`Dockerfile.al2023`. The CPU image supports AMD64 and ARM64. The CUDA image is AMD64 only. It
installs pinned CUDA 13.2.2 and cuDNN 9.25.1 packages from NVIDIA's Amazon Linux 2023 repository in
one filesystem layer directly above the base, then disables that repository. The next layer runs
`microdnf upgrade` against the latest Amazon Linux 2023 release before installing Nervix's
dependencies, and the disabled repository keeps the CUDA packages at their pinned versions during
that upgrade. That layer also puts `/usr/local/lib` on the dynamic linker's path, where ONNX
Runtime's libraries go. Nervix's user, ONNX Runtime libraries, and binaries follow, so application
changes reuse the large CUDA layer. Both images use the same pinned installer.

The CPU layer order is Amazon Linux 2023 → Amazon Linux updates → Nervix; the GPU layer order is
Amazon Linux 2023 → CUDA/cuDNN → Amazon Linux updates → Nervix. The CUDA layer is built by Nervix
and reused across its image builds.

`just test-onnxruntime` checks package selection and recipe targets. `just test-onnxruntime-docker`
builds both final targets with fixture binaries replacing the compiler stage. It verifies shared
binary layers, Amazon Linux updates immediately after the selected base, preserved CUDA pins, and
runtime shared-library dependencies without requiring remote compiler-cache credentials. The
host NVIDIA driver is provided at container startup by the NVIDIA Container Toolkit.

## Start The Server

The server crate and executable are both named `nervix-server`. The `just server` recipe creates a
development CA and a `default`/`node-1` identity, then runs that dedicated server binary.

```bash
NERVIX_INITIAL_USER_PASSWORD='nervix-local-password' just server
```

Fresh clusters require an initial password for the `default` user. Set
`NERVIX_INITIAL_USER_PASSWORD` or pass `--initial-user-password <password>` on the first
startup. Every password needs at least 15 characters and at most 128 bytes, the
[password profile](cryptography.md#the-password-profile). The leader stores the `default` user's typed PBKDF2-HMAC-SHA-512 credential in the strongly consistent
control plane only when that user does not already exist. After the default user has been created,
remove the environment variable or flag from normal startup. Later users can be created through Plexus:

```plexus
CREATE USER my_username WITH PASSWORD 'my_secure_password';
```

Clustered startup example:

```bash
just server -- \
  --client-session-grpc-server-http-listen-addr 127.0.0.1:47391 \
  --endpoint-http-listen-addr 0.0.0.0:8080 \
  --endpoint-https-listen-addr 0.0.0.0:8443 \
  --client-session-grpc-server-http-advertise-addr 10.0.0.10:47391 \
  --cluster-id production \
  --node-id node-1 \
  --interconnect-listen-addr 0.0.0.0:47395 \
  --interconnect-advertise-addr node-1.internal.example:47395 \
  --interconnect-tls-ca /etc/nervix/interconnect/ca.pem \
  --interconnect-tls-cert /etc/nervix/interconnect/node-1.pem \
  --interconnect-tls-key /etc/nervix/interconnect/node-1-key.pem \
  --cluster-bootstrap-host node-2.internal.example:47395
```

Nervix uses separate listener addresses for plain and TLS server-side traffic:

- `--endpoint-http-listen-addr` for HTTP and WS
- `--endpoint-https-listen-addr` for HTTPS and WSS

All internal node-to-node traffic uses one authenticated HTTP/2 listener. The CA, certificate, and
private-key options are mandatory. Each node certificate must support both TLS server and client
authentication, contain the advertised DNS name or IP address, and contain exactly one identity URI
of the form `nervix://cluster/<cluster-id>/node/<node-id>`. Peers with a different cluster identity
or a certificate identity that disagrees with their protocol identity are rejected. Gossip, Raft,
resource transfer, and relay traffic use independent connection pools on this listener; bounded
rkyv is the internal control encoding, while relay batches remain Arrow IPC.
The server monitors all three interconnect PEM files. It reloads a changed bundle only after two
consecutive reads agree and the complete replacement passes certificate, identity, and lifetime
validation; an incomplete or invalid update leaves the active bundle in service and is retried.

`RUST_LOG` selects what the node logs to standard output, `info` for every target when it is unset.
Whatever it selects, the node never logs a dependency event that carries a record's payload; see
[The Node's Log](./errors-and-diagnostics.md#the-nodes-log).

OpenTelemetry trace export is optional and uses the existing `tracing` instrumentation:

- `--node-trace-export-otlp-endpoint` or `NERVIX_NODE_TRACE_EXPORT_OTLP_ENDPOINT` names the OTLP gRPC collector; without it the node exports no traces
- `--node-trace-export-service-name` or `NERVIX_NODE_TRACE_EXPORT_SERVICE_NAME` sets the OpenTelemetry service name, defaulting to `nervix`
- `--node-trace-export-sample-ratio` or `NERVIX_NODE_TRACE_EXPORT_SAMPLE_RATIO` sets parent-based trace sampling from `0` through `1`
- `--node-trace-export-timeout`, `--node-trace-export-interval`, `--node-trace-export-queue-capacity` and `--node-trace-export-batch-spans` bound the export, as [Trace Export](./node-settings.md#trace-export) describes

No `OTEL_*` environment variable changes the node's trace export.

The node's trace exporter shares its configured name resolver. Startup, timeout and transport
behavior are described in [Node Trace Export](./name-resolution.md#node-trace-export).

The `just deps` stack includes Quickwit and Jaeger for local trace storage and viewing. Quickwit receives OTLP traces on host port `4317`, and the Jaeger dashboard at `http://127.0.0.1:16686` is configured to query Quickwit as its trace backend.

The observability listener exposes health and graph metrics:

- `/livez` reports process liveness
- `/readyz` reports readiness once a leader is known
- `/metrics` reports raw Prometheus text metrics for graph nodes and relays

`DESCRIBE` commands include the same graph-node and relay metric labels, plus local derived values such as counter rates and histogram percentiles. See [Metrics And Observability](metrics-and-observability.md) for the metric families, labels, and rate semantics.

## Local Multi-Node Setup

```bash
just cluster-dashboard
```

The dashboard runs three nodes on loopback addresses. `node-1` bootstraps the cluster, and `node-2`
and `node-3` join it through node-1's interconnect listener on `127.0.0.1:47395`. A node certificate
carries exactly one node identity, so `just generate-dev-tls` issues each node its own interconnect
certificate from the development CA: `tls/dev/node.pem` for `node-1`, and `tls/dev/node-2.pem` and
`tls/dev/node-3.pem` for the other two. A run that finds the `node-2` or `node-3` certificate
missing, or not issued by the current CA, issues it again without replacing the CA or `node-1`'s
identity. Started from inside a zellij session, the dashboard opens a zellij session of its own in
the current pane, because the panes of the outer session would not see the binaries and passwords
it exports.

The zellij dashboard seeds the `default` user once with the local password `nervix-local-password` and exports the
same password for the interactive client pane. Override it by setting `NERVIX_PASSWORD` or
`NERVIX_INITIAL_USER_PASSWORD` before running the dashboard. If the local dashboard state was
already initialized with a different password, run `just reset-local-dashboard-state` before starting
fresh.

## Start The Interactive Client

The separate interactive client crate and executable are both named `nervix-cli`. Its options and
interactive behaviour are documented in [Command Line Client](client-tools-cli.md).

```bash
just client
```

The client connects as `default` unless `--username` or `NERVIX_USERNAME` is set. Pass
`--password`, set `NERVIX_PASSWORD`, or let the client prompt interactively.

Direct subscription example:

```bash
just client subscribe notifications
```

## Start Local Broker Dependencies

```bash
just deps
```

The local dependency stack includes broker and service containers used by the documented examples,
including Kafka, Pulsar, RabbitMQ, Redis, MQTT, ClickHouse, Postgres, MySQL, MongoDB, RustFS,
Prometheus, Quickwit, Jaeger, and a Sentry-compatible Bugsink service.

The local Sentry-compatible service is available at `http://127.0.0.1:18090`. Sign in with
`admin@example.org` / `admin`, create a project, and copy its DSN into a `SENTRY CLIENT` used
by a Sentry emitter. These credentials and the Compose `SECRET_KEY` are development-only.

RustFS provides the local Rust-written S3-compatible target for Iceberg emitters:

- S3 endpoint: `http://127.0.0.1:9900`
- console: `http://127.0.0.1:9901`
- access key: `rustfsadmin`
- secret key: `rustfsadmin`
- bucket: `nervix-iceberg`

The compose stack also starts `fake-gcs` for GCS API emulation and `azurite` for Azure Blob API emulation:

- GCS endpoint: `http://127.0.0.1:4443`
- GCS bucket: `nervix-iceberg`
- Azure Blob endpoint: `http://127.0.0.1:10000/devstoreaccount1`
- Azure Blob container: `nervix-iceberg`
- Azure Blob development account: `devstoreaccount1`

The current Iceberg OpenDAL adapter honors custom GCS service endpoints, so `fake-gcs` can be used for local GCS tests. Azure Blob support is exposed through the adapter's ADLS/Blob URL forms (`wasb://` and `wasbs://`); the pinned adapter derives its endpoint from the storage URL and does not yet honor Azurite's path-style local endpoint, so Azurite is available in compose for blob-client work but Iceberg Azure local integration needs an adapter patch or upstream endpoint support.

Iceberg emitters stage local batch files under `/tmp` by default before committing them to blob storage. Use `--node-temp-directory` or `NERVIX_NODE_TEMP_DIRECTORY` to place runtime temporary files elsewhere.

## Prometheus Local Check

```bash
curl --get 'http://127.0.0.1:9090/api/v1/query' \
  --data-urlencode 'query=label_replace(vector(42.5), "source", "local", "", "")'
```

## OpenTelemetry Local Check

Start Nervix with `--node-trace-export-otlp-endpoint http://127.0.0.1:4317` when `just deps` is running. Open `http://127.0.0.1:16686`, select the `nervix` service, and search for traces. Quickwit is also available at `http://127.0.0.1:7280`.

## Connector Crates

[Connector Crates And The Connector Contract](./connector-contract.md) is the architecture
reference for ownership, ingestor and emitter lifecycle, and the cross-layer checklist for adding an
integration. The notes here identify the repository locations and validation commands.

The shared contract is in `crates/connector`, and each external integration is in
`crates/connectors/<name>`. The server's `src/runtime/ingestors` and emitter modules compose the
typed plans with those crates. Keep driver dependencies in their integration crates; the server
test harness may name a driver in `[dev-dependencies]` to provision or inspect an external system.
The node's own endpoint ingestor lives in `src/runtime/ingestors/endpoint.rs` because it has no
external driver. Follow the architecture chapter's [integration checklist](./connector-contract.md#adding-an-integration)
when extending this layout.

## Validation And Tests

For repository-wide validation:

```bash
just validate
```

`just validate` formats before it validates. Formatting needs a nightly rustfmt, because
`rustfmt.toml` enables unstable options, and takes it from the one pinned nightly that also runs
Miri, the compiler architecture gate's tooling and Bolero's sanitizer campaigns. Install it beside
the product toolchain with `just toolchains-install`: the recipes never install a toolchain on
demand and never name the floating `nightly` channel.
[Pinned Toolchain](./architecture-enforcement.md#pinned-toolchain) lists what builds on the nightly
and the compiler flags every compilation on it takes.

The `checks` and `scenarios-build` CI jobs install the Go formatters through
`scripts/install_go_ci_tool.py`: dockerfmt is pinned to v0.5.4 and ghokin to v3.9.0. The installer
uses Go 1.26 in each job, keeps the public Go checksum database enabled, and disallows an implicit
toolchain download. It retries only a transport failure while reading that database, at most three
attempts within eight minutes. A checksum mismatch, compiler failure, or invalid module version
fails on the first attempt. Each attempt is retained in the job's
`go-tool-bootstrap-<job>` artifact. Run `just test-go-ci-tool` to exercise the classifier and
workflow wiring without network access.

CI installs the latest `just` release.
`just validate`, `just validate-ci`, `just lint` and the Clippy entry points size their work as it
starts. Choose a mode with `NERVIX_PARALLELISM`.

- `measured` is the default. The run measures available CPU and memory before each step. It uses
  whole idle CPUs to size Cargo jobs and starts another step when at least one CPU is idle, more
  than 1 GiB of memory is left after the growth the held memory shares may still take, and memory
  stalls account for less than 10% of the last ten seconds. The CPU reading includes running
  builds. Another step can use the CPUs those builds free as they near the end. A run with no
  active steps can always start one, unless a memory share held by another run leaves no room for
  its own share. A machine whose kernel reports no memory stalls, such as Blacksmith's CI runners,
  is measured by its CPUs, memory and shares alone, by the human's decision of 2026-12-14: before
  it, such a runner took one step at a time, and the scenario build's six builds took turns,
  adding 2 to 4 minutes in checks 49233376445 and 49315550341.
- `full` starts steps immediately and gives each Cargo invocation all CPUs available to the build.
- `cautious` runs one step at a time and gives Cargo one quarter of the available CPUs, rounded
  down to at least one job. An unavailable CPU or memory reading uses cautious sizing for the
  affected setting.

A step whose Cargo command compiles the server, by selecting `nervix-server` or `nervix-scenarios`,
the one package that depends on it, holds a memory share from its start to its end: 11 GiB when it
checks all of the server's targets (`--all-targets` or `--tests`), and 7 GiB when it checks only
its library or one test target. Another step starts only where its own share, or the 1 GiB above,
fits in the available memory once every held share has grown to its size, a held share's growth
being its size less what its step's processes hold now. A share step also starts whenever no share
is held and its run has nothing active, so validation always progresses: with too little memory,
the server's steps run one at a time. Shares are held for the user on the host, in a directory
below the temporary directory, so the validations of several worktrees count each other's server
steps, as the typed ratchet's analyses share one queue. Full mode and an explicit recipe count
start a step at once, and other runs still count its share. kache weighs each compile by the peak
memory it last measured for that crate name on the same machine, which a fresh CI runner has not
measured and the server's small binary target overwrites: in check 48887704333, with four recipes
at a time and no shares, kache admitted up to six checks of the server together and the runner ran
out of memory. On 2026-12-14, with the server recompiling, a step that checks all of the server's
targets peaked at 10.8 GiB, its library and test build side by side, and a step that checks only
the library or one test target at 6.3 GiB; each share is the smallest whole GiB above its peak.
These are the peaks of Clippy's checks, the only validation steps that compile the server. A build
that generates the server's code needs far more: on the same day the Loom build of its library
tests alone exceeded 26 GB.

Pass `just validate 2` to set the recipe limit explicitly. `just --jobs 2 validate` and `JUST_JOBS=2`
also set that limit when the recipe argument is empty. `CARGO_BUILD_JOBS=4` independently sets the
number of jobs inside each Cargo invocation. An explicit Cargo `--jobs` value takes precedence at
that invocation. Set a mode independently of either override, for example
`NERVIX_PARALLELISM=cautious CARGO_BUILD_JOBS=2 just lint`.

On Linux the build counts CPUs available to the process and applies the smallest active control
group CPU quota, rounded up. It samples CPU time over about 25 ms and accounts for usage in groups
with a quota. Available memory is the smaller of host `MemAvailable` and the headroom of every
limited group up the hierarchy, including reclaimable inactive file pages. The decision line shows
these readings, the step's memory share, the shares held and the memory left after their growth,
any fixed limit on active steps, the Cargo job count, and whether the named step starts or waits.
A waiting step remeasures and reports periodically. With `NERVIX_PARALLELISM_RECORD` naming an
absolute file, every decision line, inside a run or outside one, is also appended to that file as it
is made, so a run a time limit stops keeps what it decided, and
`python3 scripts/build_parallelism.py summary <file>` summarizes them.
[Linux CPU counters](https://docs.kernel.org/filesystems/proc.html),
[control group v2](https://docs.kernel.org/admin-guide/cgroup-v2.html),
[pressure stall information](https://docs.kernel.org/accounting/psi.html).

The sizing owner admits steps and sets Cargo's job count. kache schedules compiler cache misses
across worktrees, weighing each compile by its memory use. The typed ratchet owns admission of its
compiler analyses and starts those analyses after the validation lints finish.
[kache scheduling](https://ninja.kunobi.com/docs/kache/how-it-works/limits),
[typed ratchet admission](architecture-enforcement.md#host-memory-admission).

`just validate-ci 1/2` and `just validate-ci 2/2` run the two parts of validation, and a count
after the shard, as in `just validate-ci 1/2 4`, sets the recipe limit explicitly.
The first checks formatting, ordinary, Turmoil and Deloxide lints, and source, dependency and
documentation rules. The second checks the Shuttle and Loom modes and compiler tooling, then runs
the typed ratchet and the script tests. CI runs the shards on separate Boat runners and passes no
count: within each shard the sizing owner admits every step and sizes every Cargo command from the
runner, and the memory shares keep the server's checks within its 32 GB, which four overlapping
server Clippy builds exceeded in checks 48887704333 and 48894234906 and one recipe per CPU in the
cold check 41126961308. Each shard writes its decisions to the job summary and keeps them in its
`runner-load-checks-<shard>` record, as every job that records its load does.
[How much runs at once](#how-much-runs-at-once) lists the current controls and how they change.
The ratchet's server analyses use their own queue after the lints because running them beside the
lints caused an out-of-memory kill in check 41066649586.
`just test-ratchet-units` fails when the shards stop being every check or the gate stops running
after the second shard's lints, as [the debt ratchet's CI contract](architecture-enforcement.md)
describes.

The runs of #1865 on 2026-12-14 set the baseline below, and none of them lost a process to the
memory limit. Beside them are two checks from before 2026-12-03, when both shards ran four recipes
and every Cargo invocation used every CPU. Times are whole jobs on 16-CPU runners with 31.3 GiB. A
pull request that changes the server, or that follows such a change on main, compiles the server
in every lane, as in the third row.

| `checks` run | Shard 1 | Shard 2 | Peak memory, shard 1 / 2 |
| --- | --- | --- | --- |
| Every compile of the server in the cache (two reruns) | 8 and 10 min | 25 and 28 min | 7.4 / 16.4 GiB |
| 13 of shard 1's 28 compiles of the server missing from the cache | 25 min | 26 min | 14.8 / 16.0 GiB |
| Every compile of the server missing, after main had changed it | 39 min | 39 min | 19.6 / 16.7 GiB |
| Cold: a key salt unique to the run, so every compile missed | 38 min | 36 min | 22.8 / 16.0 GiB |
| 2026-12-03, every compile of the server in the cache (check 47221584694) | 15 min | 29 min | 9.2 / 15.3 GiB |
| 2026-12-03, 21 compiles of the server missing (check 47198935414) | 36 min | failed its script tests | 28.5 GiB |

Each package and configuration is a dependency of one shared Clippy recipe, and the configurations
run in lanes. A lane holds the configurations that can reuse one another's build artifacts: one
execution mode, one target and compiler, and packages that share most of their dependency graph,
such as the Plexus language and its clients, the vocabulary and engines below them, the server with
the cluster's network stack, the connectors of HTTP and database services, and those of message
brokers. Mutually exclusive execution modes never share a Cargo invocation or a lane. A lane runs
its configurations one after another in its own directory beneath `CARGO_TARGET_DIR`, or the
repository's `target` directory when that variable is unset, at `clippy/<lane>`, so each finds fresh
what the configurations before it compiled alike, build scripts included. The sizing owner admits
configurations from independent lanes in parallel. Each lane owns its own build directory, so its
work can proceed as soon as it is admitted. The longest lane bounds a run, so a family too large for one
lane splits into numbered sublanes of at most eight configurations, `clippy/<lane>-<n>`, closer
packages together, trading the reuse between sublanes for parallelism. Nothing deletes these directories, locally or on CI:
the lanes bound what a lint leaves on disk. `just cargo-clippy-package <package> [arguments ...]`
runs a focused check of all targets through the same recipe, in a `clippy/package` directory that
repeated focused checks share. The compiler driver builds keep their separate `typed-ratchet/driver`
directory, and the compiler tooling's own Clippy lane builds on the analysis nightly. All builds
retain the configured kache wrapper. Cargo's compiler job limit applies separately within each
invocation.

`just validate-plexus-docs` scans `docs/src` and parses every exact `plexus` code fence directly with
the parser crate. Use `plexus,ignore` only for loose grammar synopses and statement fragments that
are intentionally not complete Plexus scripts; the fence remains identified as Plexus in the rendered
documentation.

For test runs:

```bash
just test
```

For a registered sequential proof, first run `just install-kani` to build the pinned Kani
driver with the host's compiler wrapper. `just validate-kani` checks the inventory without
running a solver. `just test-kani relay-exact-fit` checks the production relay budget decision
for every positive `u64` limit and every used count below that limit when the requested weight
equals the remaining room. The result includes the exact target, assumptions, three reachable
boundary witnesses, the verifier and solver versions, and any counterexample under
`target/kani/results`. The filter selects every proof whose identifier contains it, so
`just test-kani relay` also checks the relay's whole admission precedence, its packed budget word
in both directions and its publication slot keys. The typed evidence reader lives in the separate
`tools/nervix-lint` workspace and writes a normalized JSON record beside the raw verifier report.
A proof establishes only its stated sequential decision; use the relay's unit, public scenario and
concurrency checks for delivery and interleavings.

Each run also writes `run.json` beside the evidence of its attempt: the revision and whether its
working tree was clean, the inventory's digest, the pinned verifier, the discovered, selected,
executed and completed counts, each package's discovery, each proof's outcome with its wall and
solver time, the time per proof family and in all, and the largest peak memory of a process the
run started. A run stops at its first failure, and its record names that failure and every proof
it never reached.

On a `boat-large` runner in Check run 49011125460, the proof packages' 90 unit tests took 52 s with
their build, and discovery and the 24 proofs took 4 min 11 s, 2 min 3 s of it in the solver. So CI
runs the proofs only for a pull request labeled `kani` ([CI labels](#ci-labels)), while `just
validate-kani`'s registration checks run in every `checks (1 of 2)`. That job took 7 min 41 s in all
and peaked at 3.4 GiB of the runner's 16 GB, and its limit is 30 minutes. The `kani` job builds the pinned verifier and
runs `just test-kani-inventory target/kani/run.json`, the proof packages' unit tests and then
every registered proof, and `just verify-kani-record target/kani/run.json <revision>`. That
judgment refuses a record unless every registered proof was discovered and verified on the tested
revision of a clean checkout, with its evidence beside the record: a missing or stale record, a
failed assertion or unwinding check, an unreachable required witness, a timeout, a truncated run
or an unexecuted selection fails the job. Its summary shows each family's discovery, proof and
solver time beside the unit tests', and its `kani-results` artifact keeps the record, the typed
evidence, raw reports, logs and counterexamples whatever the verdict. The job needs no other job,
so a rerun of it alone is complete. `python3 scripts/kani_runner.py identity` names the pinned
verifier, its driver and wrapper integration, the compiler that builds the proofs, the backend
that solves them and the target, and the job's compiler cache belongs to that name and the
runner's platform, so no other verifier shares it. [Release evidence](#release-evidence) requires
a passing `kani` check on the qualified revision. A proof's result is no coverage: neither the
ordinary report nor the full union reads it.

To run one named scenario, quote its name or regular expression as one shell argument:

```bash
just test-scenarios --input tests/features/tools/cli_session.feature \
    --name '^CLI completion uses UTF-8 byte edits after Unicode text$' --concurrency 4 --retry 0
```

`test-scenarios` and `test-scenarios-reuse` forward each argument unchanged. Quote an input glob
such as `'tests/features/runtime/{first,second}.feature'` so the scenario runner expands it.
Pass each option and its value separately; a quoted string containing several options stays one
argument. `test-scenarios-reuse` accepts the same selections and keeps dependency containers for
the next run. `coverage-scenarios` and `coverage-scenarios-append` take an LCOV output path before
the same scenario arguments and preserve those boundaries too. `just test-scenario-arguments`
checks all four recipes without compiling Rust or starting services.

For representation properties and sanitizer fuzzing, see
[Property Testing And Fuzzing](./property-testing-and-fuzzing.md). The focused entry points are
`just test-bolero [filter]`, `just fuzz-list` and
`just fuzz <target> [duration]`. These commands and the dedicated Bolero workflow own target
discovery; repository validation does not run Bolero checks. The temporary CI execution policy
disables Deloxide and sanitizer fuzz targets for every trigger, including labels and manual runs.
Re-enabling either requires an explicit user decision. Local targeted checks remain available when
a concrete risk needs them. CI runs randomized properties for a pull request labeled `bolero-random`
only when its task requires that run. Ordinary diagnostics, coverage integrity and complexity checks
remain required; see [Coverage Reports](./coverage-reports.md). `just help` lists the recipes.

Native CI builds for validation, unit tests, scenarios, client conformance, Turmoil, Shuttle,
Loom, Bolero and extra checks use Clang 23 with Wild. Cargo's `x86_64-unknown-linux-gnu` linker
points to `scripts/ci_linker.sh`, which selects Wild independently of `RUSTFLAGS` and
`CARGO_ENCODED_RUSTFLAGS` supplied by coverage, simulation or sanitizer tooling. Browser targets
use their own linker. `just validate-workflows` checks the Actions workflow definitions.

Connector crates have a focused recipe. `just test-connectors` runs the unit tests of the
`nervix-connector` contract crate and of every `nervix-connector-*` integration crate. Arguments are
passed to the test binaries, so a test name filter narrows the run:

```bash
just test-connectors <filter>
```

NATS authentication has a focused public entry point,
`just test-nats-authentication --concurrency 2 --retry 0`, selecting its real-broker one- and
three-node scenarios and preparing only the tools those scenarios need. The maintained dependency
forks can be qualified from their source checkouts with `just test-nkeys-codec <checkout>` for the
format-only graph, `just test-nkeys-signing <checkout>` for the default/XKey APIs, and
`just test-nats-driver <checkout> auth_utils::tests` for borrowed credentials parsing.
`just fmt-nkeys-codec <checkout>` formats that dependency without changing this repository's
package selection. Ordinary Nervix connector tests exercise the immutable dependency pins.

### How much runs at once

How much work runs at once is policy that only the human directing the session decides, for every
local and CI run. It covers the recipe bodies `just` starts together, the compiler jobs of each
Cargo invocation, the concurrency of tests, scenarios and runners, the typed ratchet's
configurations and the compiler cache's scheduler settings. As `AGENTS.md` requires, an agent never
changes or adds such a value or derivation in a workflow, action, Dockerfile, recipe, script,
harness default or cache setting on its own initiative, and never inside a change made for another
purpose. When a run appears to need different parallelism, it stops, brings the evidence to the
human (durations, memory peaks, runner-load records, the out-of-memory kill or timeout) and proposes
a change to the policy for every run. It goes ahead only once the human agrees to that global
adjustment: agreement to a temporary, per-job or per-change alignment does not count, and is not
asked for. A concurrency that a test's own contract fixes, such as a model checker's serial run, a
Turmoil simulation, a Deloxide inventory's declared load or a benchmark's measurement settings, is
part of that test, not of this policy.

Validation, linting and the builds every other CI job and image build starts share one owner,
`scripts/build_parallelism.py`, which measures the machine before each step starts, and every test
runner asks the same owner how many CPUs it may use right before it starts. The
[Build Parallelism epic](https://app.clickup.com/t/86bd9jm18) tracks the remaining local and CI
controls.

The build recipes of the CI jobs size themselves the same way, locally too.
`test-scenarios-coverage-build`, `test-coverage-binaries`, `build-client-conformance-tests`,
`build-bolero`, `prepare-bolero-shard`, `test-licensing-production-smoke` and
`test-loom-qualification` run their dependencies and body in a run of the owner, which admits each
Cargo invocation right before it starts and sizes its compilers. The scenario coverage build starts
its builds together, and the owner admits each when the machine has room for it. The native
coverage collector starts each producer's prepare, build and finish recipes in such a run, and also
the check of a producer that builds and runs in one step. A check that its producer's separate
build recipe compiled runs outside it, because a test run is sized as one. `bench-primitives`, the
harness build of `benchmark-ci`, and the Miri and mutation recipes ask the owner for the compilers
of their one Cargo invocation. `just sized <recipe> [arguments]` runs any other recipe in a run of
the owner; a CI step starts a recipe that does not size itself this way, such as
`just sized build-web-console`.

The image builds size themselves inside the build container. `Dockerfile.al2023` copies the owner
into the builder as `build-parallelism`. Each Cargo build there asks it for its compilers or runs in
one of its runs, and `make` and `cmake --build` take `build-parallelism jobs <name>`: the compilers a
build other than Cargo may start now, by the rule that sizes Cargo. cargo-sonic builds one payload of
the server for the baseline CPU and one for each target CPU. It starts every payload's build at
once through the Cargo it finds on `PATH`, which in the owner's run admits each when the container
has room for it.

Every CI job that builds Nervix publishes the owner's decisions. The runner-load action, and the
jobs that record their load themselves, point `NERVIX_PARALLELISM_RECORD` at
`${RUNNER_TEMP}/build-parallelism.log`, add its summary to the job summary and keep the file in the
runner-load artifact. An image build's decisions reach the record from BuildKit's plain progress
output. The benchmark job keeps its record with the benchmark results, with no load sampler running
beside the measurements.

| What runs at once | Where it is decided | Value today |
| --- | --- | --- |
| Recipe bodies, such as the lint lanes of the `[parallel]` groups | `scripts/build_parallelism.py` for validation, linting and the CI build recipes. Just applies an explicit recipe `jobs` argument, `--jobs` or `JUST_JOBS`. | Validation, linting and the CI build recipes use measured sizing by default, and the `checks` shards pass no count. The scenario coverage build starts its builds together, and the owner admits each. |
| Memory a step holds while it compiles the server | `scripts/build_parallelism.py`, for validation, linting and the CI build recipes | 11 GiB for a step that checks all of `nervix-server`'s or `nervix-scenarios`' targets, 7 GiB for one that checks only the library or one test target, each the smallest whole GiB above the peak measured on 2026-12-14 |
| Compiler processes of one Cargo invocation | `scripts/build_parallelism.py` for validation, linting, every CI job's builds and the image builds. Cargo honors explicit `--jobs` and `CARGO_BUILD_JOBS`. | Validation, linting and every CI job's and image's builds use measured sizing by default, and no job sets a count. The `loom` job's instrumented server build fits its runner at the owner's count because the `loom` profile carries no debug information (the human's decision of 2026-12-15). Other recipes use Cargo's usual CPU allowance unless a count is set. |
| Scenarios | `tests/common/scenario_parallelism.rs`: the CPUs the owner grants the run right before it starts, times the suite's declared scenarios per CPU, and at most 48 for the one runner thread. The run tells the owner the memory its scenarios take for each CPU, and in `measured` mode gets no more CPUs than that memory fits in. A measured run whose scenarios have waited a minute for a run slot asks the owner again with `grow` and adds one CPU's slots when a CPU was idle over the owner's one-second reading and its memory fits. `--concurrency` sets the slots explicitly | Three per granted CPU for the scenario suite, 24 on an idle 8-CPU shard, with 1 GiB per scenario; two for client conformance, 32 on its idle 16-CPU runner, with 256 MiB per scenario. A run never grows past the slots of every usable CPU, so an idle CI runner, which starts with them, never grows. A focused recipe that fixes a count states the contract that fixes it |
| Shuttle checks | The owner, asked by `scripts/shuttle_checks.py` once its checks are listed. `--jobs` sets the count explicitly | One per granted CPU |
| Typed ratchet configurations | The owner, asked by the ratchet's recipes right before the analysis starts through `scripts/build_parallelism.py runner`. `--jobs` or `NERVIX_TYPED_RATCHET_JOBS` sets the count explicitly | One for every four granted CPUs, rounded up, beside the ratchet's own host memory queue: 4 on the idle 16-CPU validation runner |
| Unit test threads | The owner, asked by `just test` before each Cargo test invocation and by `scripts/unit_test_archive.py run`: before each test executable in `measured` mode, whose grant follows the load, and once for the whole run in `full` and `cautious` mode, whose grants do not. CI's `tests` job runs in `full` mode, since nothing else runs on its runner. `RUST_TEST_THREADS` sets the count explicitly | One per granted CPU, all 4 on the `tests` runner |
| Docker image builds | `build-parallelism`, the owner inside the builder of `Dockerfile.al2023` | Measured sizing from the build container's CPUs and memory, for Cargo, `make`, `cmake --build` and cargo-sonic's payloads |
| Test contracts | `--test-threads=1` of the Loom, Turmoil and Shuttle checks, `concurrency` in `tests/deloxide-inventory.toml`, and the focused recipes whose fixed `--concurrency` states its contract | Fixed by the test, not by the machine |

A scenario run takes its slots from the owner's mode, which `NERVIX_PARALLELISM` selects. In the
default `measured` mode it takes three slots for every idle CPU, and no more CPUs than its 1 GiB
per scenario fits in above the owner's memory floor and the memory other steps hold, so a run
started beside a build starts fewer scenarios than one on an idle machine. It then grows as the
machine frees up: while its scenarios wait for a run slot, it asks the owner again every minute
and adds three slots for one more CPU when the owner finds one idle over a whole second, the checks
that admit another measured step pass and that CPU's memory fits. It never takes more than the slots of every
CPU the process may use, and never gives slots back. `full` gives it three for every CPU the process may use, as an idle CI shard has,
whatever else runs, and `cautious` takes a quarter of those CPUs; neither grows. No mode takes more
than 48 slots, and `--concurrency` sets the count explicitly and keeps it. The owner prints each
decision with its readings on standard error, and the run records the slots it took, and each
growth, in `tests/logs/cucumber.log`:

```bash
just test-scenarios --input tests/features/runtime/generator.feature
NERVIX_PARALLELISM=full just test-scenarios --input tests/features/runtime/generator.feature
NERVIX_PARALLELISM=cautious just test-scenarios --input tests/features/runtime/generator.feature
```

The repository sets nothing for the compiler cache's scheduler: CI's kache configuration holds only
its local store's budget and its remote, so kache's own defaults decide.

### CI runners

Each CI job's `runs-on` label picks one of three kinds of machine.

GitHub's own hosted runners, which are free for a public repository, run the jobs that coordinate a
run or need little of a machine: the test selection, the PR title check, the image metadata and
manifest, the chaos plans and verdicts, the Bolero gate and the combination of its shards, the
benchmark comment, the coverage merges, the book and the deployment checks. They also run the chaos
shards, on the workers the suites were qualified on. `ubuntu-24.04` has 4 CPUs, 16 GB of memory and
a 14 GB SSD, and `ubuntu-24.04-arm` is the same machine on arm64, so each deployment check runs on
its image's own architecture. The organization's GitHub plan runs at most 20 hosted jobs at once
across its repositories; in a week of October 2026 the other jobs had at most 10 running at once, so
a soak suite's shards, which need more, wait for one another. On Boat's workers a container's run,
inspection or stop took 8 to 29 seconds against the chaos suite's 30-second bound of a fault
operation, and three of fourteen soak shards failed their network qualification.

[Boat](https://boat.dev) machines, which the boat CI GitHub App starts for every job whose `runs-on`
names a Boat size, run every other job but those that run on Blacksmith. Each gets a fresh
x86_64 Ubuntu 24.04 virtual machine with Docker, deleted when the job ends.
`.github/actionlint.yaml` declares the Boat labels to `just validate-workflows`. Boat runs a public
repository's jobs only for the GitHub users its account setting lists, and only when both a run's
author and the user who started it are on that list, so it refuses any other run, such as one for a
pull request from a fork. Each job starts one machine, and Boat's plan limits how many start each
minute, hour and day. A job's size follows the memory and disk its builds use rather than its CPUs,
since a Boat machine has only 2 GB of memory per CPU, with 4 GB of swap beside it:

- `boat-xlarge`, with 16 CPUs, 32 GB and 251 GB of disk, runs validation, the diagnostic evidence,
  the extra checks, Shuttle, Loom, the Deloxide
  lane, the Bolero randomized properties, the image builds and the benchmarks. In October 2026 the
  extra checks used about 95 GiB of disk and the amd64 image build lost its runner on a 16 GB
  machine.
  The `loom` job's instrumented server build takes the owner's 14 to 16 compilers like every other
  build, and it fits the machine only because the `loom` profile carries no debug information:
  [The Loom build's memory](#the-loom-builds-memory) has the measurements.
- `boat-large`, with 8 CPUs, 16 GB and 111 GB, runs Turmoil and the Kani proofs. A proof runs the
  solver on one CPU, so more CPUs would only shorten the verifier's build.

A Boat machine sets the `en_US.UTF-8` locale, whose collation orders `sort` output differently from
the `C.UTF-8` of GitHub's runner image, so every workflow sets `LC_ALL=C.UTF-8`. Its Docker daemon
can start a few seconds after a job begins, so a Boat job whose first steps use Docker waits for it.
Its own Node.js comes from nvm, which a job's shell may not load, so a Boat job that runs Node.js or
npm pins it with `actions/setup-node`. Its Rust toolchain is installed system-wide under
`/usr/local/cargo`, so a job creates `~/.cargo` before it writes its Cargo configuration there. Its
git is Ubuntu's 2.43, older than the 2.44 whose `--no-lazy-fetch` the test selection passes, so the
Boat jobs that run the selection's tests install the current git from the git-core PPA, as GitHub's
runner image does.

[Blacksmith](https://www.blacksmith.sh)'s `blacksmith-16vcpu-ubuntu-2404`, with 16 CPUs, 64 GB and
GitHub's runner image, runs the scenario build, the Bolero sanitizer shards, the Loom qualification
shards and client conformance. The sanitizer shards' address-sanitized server build
needs more than Boat's 32 GB, even with eight compilers. The other two are compile-bound builds that kache serves slowly on Boat: in
Check run 40991534806 kache's downloads spent most of their time waiting for the lock of its local
store, 1.8 to 4.6 seconds each against 0.4 seconds on Blacksmith, the Loom qualification shards
reached their two-hour limit after about 107 minutes of compiling, and the client conformance build
took 49 of its job's 60 minutes.

The scenario shards are timing sensitive, and they run on Blacksmith's
`blacksmith-8vcpu-ubuntu-2404`, with 8 CPUs, 32 GB and 160 GB of disk. On `boat-xlarge` a shard
lost on average a tenth of its CPU to its host and up to 58% at peaks, and its failures followed
that loss. The unit tests run on `blacksmith-4vcpu-ubuntu-2404`, with 4 CPUs, 16 GB RAM and
[80 GB advertised storage](https://docs.blacksmith.sh/blacksmith-runners/overview). The job records
total, used and available bytes for its checkout and temporary directory before downloading the
compressed archive, which shares storage with the restored tests. Runner allocation and image
contents determine the available space; the advertised tier alone does not establish that the
archive fits. The archive's path checks, test workload and 30-minute job limit remain in force.
`.github/actionlint.yaml` declares the Blacksmith labels as well.

An archive restores only at the checkout path it was built in, and it checks that path before it
restores any file. The scenario build and the scenario shards run on Blacksmith, whose runners
check a repository out at the same path, so each shard restores and runs from its own checkout.
The build publishes its path, and the `tests` job bind-mounts its checkout there, and restores and
runs from that physical path.

A kache-backed job uses the cache bucket in its runner's region: the EU bucket on Boat's European
machines, and the US bucket on GitHub's hosted runners and on Blacksmith's US runners.
[What Runs Where](integration-test-lifecycle.md#what-runs-where) names their settings.

How much a job runs at once on its runner is not part of the runner's choice. It comes from the
sizing owner, which measures the runner before each step, and no job sets a count. Only the human
directing the session changes the owner's policy, as a change for every run and never inside a change
made for another purpose. [How much runs at once](#how-much-runs-at-once) lists what decides it.

The runs of #1866 on 2026-12-14 set each build job's baseline under the sizing owner. They came
right after main changed the server, so many of the server's compiles missed the cache, as in the
third row of the `checks` table above, and a job whose compiles hit the cache finishes sooner. Times
are whole jobs, memory is the peak of the job's runner-load record, and compilers are the counts the
owner gave each Cargo command. No job lost a process to memory, and the owner held back no step. The
Loom build, which then carried full debug information at eight compilers, and the arm64 image build
came within about 1 GiB of their runner's 31.3 GiB. A step
keeps the compilers it started with: the scenario suite's build, which starts beside the other five
builds of its group, ran with 11. Other branches' scenario builds on the same main took 54.8 to 74.9
minutes.

| Job | Runner | Run | Time | Peak memory | Compilers |
| --- | --- | --- | --- | --- | --- |
| `diagnostic-evidence` | `boat-xlarge` | check 49315550341 | 1.8 min | 2.7 of 31.3 GiB | 16 |
| `loom` | `boat-xlarge` | check 49315550341 | 23.3 min | 30.2 of 31.3 GiB | 8, the count the job then set |
| `shuttle` | `boat-xlarge` | check 49315550341 | 81.2 min | 27.9 of 31.3 GiB | 14 to 16 |
| `turmoil` | `boat-large` | check 49339348665 | 14.2 min | 9.3 of 15.6 GiB | 6 to 8 |
| `extra-tests`, every `extra-*` step | `boat-xlarge` | check 49315550341 | 90.0 min | 17.1 of 31.3 GiB | 11 to 16 |
| `bolero-random` | `boat-xlarge` | check 49315550341 | 78.8 min | 15.6 of 31.3 GiB | 12 to 16 |
| `loom-qualification`, each shard | `blacksmith-16vcpu-ubuntu-2404` | check 49315550341 | 78.8 and 80.9 min | 46.8 and 45.0 of 62.0 GiB | 14 to 16 |
| `client-conformance` | `blacksmith-16vcpu-ubuntu-2404` | check 49315550341 | 30.8 min | 11.3 of 62.0 GiB | 15 to 16 |
| `scenarios-build` | `blacksmith-16vcpu-ubuntu-2404` | check 49339348665 | 55.9 min | 16.5 of 62.0 GiB | 7 to 16, six builds at once |
| `build-al2023-amd64` | `boat-xlarge` | Docker Build 49315550336 | 36.2 min | 26.2 of 31.3 GiB | 13 to 16, two server payloads at once |
| `build-al2023-arm64` | `boat-xlarge` | Docker Build 49315550336 | 35.0 min | 30.2 of 31.3 GiB | 14 to 16 |
| `benchmarks` | `boat-xlarge` | Docker Build 49315550336 | 68.6 min | not sampled beside the measurements | 16 |

#### The Loom build's memory

The `loom` job's peak sits in one compile, the server's library tests in Loom's test mode with
coverage instrumentation, which misses the cache on almost every run. The compiler's front end runs
on one CPU at about 7 GiB for some eight minutes. It then generates the code of the server's 16
code-generation units, since CI builds are not incremental, in two waves of parallel threads, one
thread per compiler slot, and the second wave is the job's peak. Debug information is most of what
each thread holds, so the `loom` profile carries none, by the human's decision of 2026-12-15
([Build Parallelism 09](https://app.clickup.com/t/1k5v1m7731u)), and the job takes the owner's
compilers like every other job. A Loom failure keeps its panic location, Loom's location trace and
its replay checkpoint, which do not depend on debug information.

Memory is the peak of the `loom` job's runner-load record on `boat-xlarge`, which every run reached
inside the server's compile, and the server compile is kache's time for it. The runs of the last
three profiles were cold builds, since a profile setting changes every unit's cache key. Every run
that finished passed its 33 models, and the Loom coverage report did not change without debug
information.

| `loom` profile | Compilers | Run | Peak memory | Server compile | Server in the cache |
| --- | --- | --- | --- | --- | --- |
| Full debug information | 8 | check 49315550341 | 30.2 of 31.3 GiB, and 3 of 7 runs on 2026-12-14 ran out of memory | 739 s | 4.39 GiB |
| Full debug information | 14 to 16 | check 49233376445 | out of memory | | |
| Line tables only | 15 to 16 | check 49395786959 | 29.2 of 31.3 GiB | 665 s | 1.92 GiB |
| Full debug information, 256 code-generation units | 15 to 16 | check 49401149219 | 30.1 of 31.3 GiB | 745 s | 5.51 GiB |
| No debug information | 14 to 16 | check 49406650126 | 24.8 of 31.3 GiB | 602 s | 0.77 GiB |

### CI artifacts

Jobs exchange files and leave their reports and logs through GitHub's artifact service, and
`gh run download <run> --name <artifact>` reads them. The exceptions are the two archives
`scenarios-build` packs: `scenario-suite`, which every `scenarios` shard restores, and `unit-tests`,
which the `tests` job restores. A test job has nothing to run without its archive, so they pass
through one R2 bucket, which fails independently of GitHub. Only the steps that upload and download
them use `.github/actions/ci-artifact-upload` and `.github/actions/ci-artifact-download`.
`scripts/ci_artifacts.py` states the format: a tar stream cut into 128 MiB parts, each sent and
retried on its own, and a manifest written last, so an unfinished upload cannot be read. A rerun of
a test job keeps its archive, and a rerun of `scenarios-build` replaces both. The archives hold the
test executables without their debug information, most of a test executable's bytes, as
[Scenario Shards](integration-test-lifecycle.md#scenario-shards) describes.

Every host suite's boundary tier runs in the ordinary `tests` job. The build prepares the Python
wheel, instrumented JNI jar and JUnit launcher/classes/reporter, native Ruby gem and C/C++ programs
before packing; the restored job installs the Python environments and compiles nothing. C/C++
boundary runs include AddressSanitizer and UndefinedBehaviorSanitizer. The ordinary scenario shards
also run the Python host suite's one-/three-node cluster examples from their existing wheel.
JVM, Ruby and C/C++ cluster examples stay in `client-conformance`: those runtimes and prepared host
artifacts are absent from the ordinary scenario archive. The local host-cluster recipes and the
full conformance runner require their boundary tiers, including packaging smoke, to pass before
starting scenarios. The ordinary Python scenario runners apply the same gate.

A transfer reports every ten seconds how much it moved and how fast, how many parts are done,
moving, waiting to retry or queued, and which moving part is the slowest, so the step's log shows a
transfer that crawls as well as one that stopped. A connection that does not open within 20 s, one
that moves nothing for 60 s, and a part that moves less than 256 KiB/s over 30 s are cut off. R2
sometimes serves an object at a few KiB/s to every request for it, so a part downloaded too slowly
is not asked for again as it was: what is left of it is split into four byte ranges, each a request
of its own on a connection of its own, and a range still too slow is split again, down to 2 MiB and
up to 16 ranges a part. A range that cannot be split resumes after the bytes it already holds.
Failed requests are retried after 2 s doubling to 30 s, at random by up to half again, and six
failures in a row without a byte kept fail the transfer. A transfer that needed retries ends with a
warning in the run's summary, and one that is cancelled reports how far it got as its error. `just
test-ci-artifacts` runs the script's tests against a local fake of the bucket.

| Repository setting | Kind | Value |
| --- | --- | --- |
| `R2_ARTIFACTS_BUCKET` | Variable | The bucket's name |
| `R2_ARTIFACTS_ENDPOINT` | Variable | The account's S3 URL, `https://<account id>.r2.cloudflarestorage.com` |
| `R2_ARTIFACTS_ACCESS_KEY_ID` | Secret | The access key of an Object Read & Write token scoped to that bucket |
| `R2_ARTIFACTS_SECRET_ACCESS_KEY` | Secret | That token's secret access key |

Those steps receive them as environment variables of the same names, and no other step does.
The bucket is private, and its lifecycle rules are the only retention, matching key prefixes:

| Prefix | Rule | Holds |
| --- | --- | --- |
| `transfer/` | Delete after 1 day | The archives' parts |
| `runs/` | Delete after 30 days | The archives' manifests, which outlive their parts so that a late reader is told they expired |

A rerun of a test job more than a day after its build finds the archive's parts gone and says so,
and `scenarios-build` has to run again. With the same settings in the environment, read a run's
archive while the bucket holds it:

```bash
just ci-artifact-download <run> --name scenario-suite --path archive
```

### CI labels

A pull request opts into every method beyond its ordinary jobs through labels, so it pays only for
what its change affects. This table lists every label that changes what CI runs. A change that adds,
removes or renames one updates it in the same change, and `scripts/tests/test_labeled_check_jobs.py`
compares it with the workflows.

| Label | Workflow | What it runs |
| --- | --- | --- |
| `shuttle` | Check | The Shuttle checks and their replay check |
| `loom` | Check | The Loom models and their weakening qualification |
| `turmoil` | Check | The Turmoil simulation suite and its replay check |
| `kani` | Check | Every registered [Kani proof](#validation-and-tests) beside the proof packages' unit tests, and the judgment of the run's record for the tested revision |
| `client-conformance` | Check | The [host-binding](client-host-bindings.md#qualification-and-observability) and independent-client probes and every host suite's cluster tier against one- and three-node clusters, gated by the prepared boundary tiers and packaging smoke. Boundary tiers and Python cluster examples also run in ordinary CI. |
| `licensing-smoke` | Check, through Licensing Smoke | Required [release evidence](licensing-architecture.md#test-service-and-qualification) for production licensing. One- and three-node clusters activate against `licensing.nervix.io`, check the verified test capability and release it. Licensing Smoke also runs nightly on `main`. |
| `bolero-random` | Check, through Bolero | Bolero's randomized properties and corpus replay, which a manual run of the Bolero workflow always runs |
| `extra-doctests` | Check | Capability doctests |
| `extra-miri` | Check | Miri over the expiry map and standalone relay channel |
| `extra-mutation` | Check | Mutation tests of the expiry map and standalone relay channel |
| `extra-runners` | Check | Python coverage of the reporters, gates and collectors: patch coverage, the ordinary merge, the CRAP report, the full union, the paced simulation policy, the release gate, the deployment controller, the kache contract, the connector matrix renderer, the test selection, the wasm-bindgen tool, the external binding chaos controls, the native collector, the client suite readers with the unit-test archive, and the primitive source validator |
| `extra-compiler` | Check | Source contracts, compiler diagnostics, the Rust runner/gate/audit owners, paired API doctests, compiler cache qualification and the Python coverage of the ratchet's callers |
| `extra-bench-smoke` | Check | Benchmark smoke tests, including the standalone relay channel |
| `extra-primitives` | Check | Primitive boundary conformance in ordinary, Shuttle, Loom and Turmoil modes, plus ordinary documentation and browser checks. `coverage-full` then requires those collections |
| `extra-completion-walk` | Check | The Plexus completion walk |
| `extra-connector-matrix` | Check | The Plexus connector declaration export |
| `chaos` | Docker Build | The chaos smoke suite against the release image |
| `chaos-soak` | Docker Build | The chaos soak suite against the release image |
| `benchmark` | Docker Build | The product comparison against the pull request's image and the ordinary primitive probe, with the comparison commented on the pull request |
| `book` | Docker Build | A published preview of the book, its PDF and the Plexus agent index, with its links commented on the pull request |
| `no-docker` | Docker Build | Nothing: it stops the image builds and every job that needs an image, which are `benchmark`, `chaos`, `chaos-soak` and the deployment checks. `book` and every Check job still run |

`chaos`, `chaos-soak`, `benchmark`, `book` and `licensing-smoke` act only on a pull request from a
branch of this repository; `licensing-smoke` needs the repository secret
`NERVIX_LICENSING_SMOKE_KEY`, which GitHub never gives a fork's pull request. `just release-evidence` requires the label of every method in its inventory, which is
all of these except `benchmark`, `book` and `no-docker`, so a qualifying revision has run every
step. It also refuses a revision built with `no-docker`, whose images and deployment checks never
ran.

A pull request labels what its change affects, and the chapter that owns a method says when it
applies. Among the `extra-*` labels, a grammar change carries `extra-completion-walk`, a connector
declaration `extra-connector-matrix`, a change to a compiler rule `extra-compiler`, and a change to
a primitive `extra-primitives`. A pull request carries `benchmark` only when its task requires a
measured comparison, such as a change that claims a performance effect, and `no-docker` only when
nothing in it needs an image. `no-docker` never authorizes a test exclusion.

`deloxide` and `fuzz` do not enable CI execution under the temporary policy; re-enabling either
requires an explicit user decision. Diagnostic Chaos execution is disabled too.
`chaos` and `chaos-soak` are expensive in CI, so they stay off by default and their checks run locally first. A pull request carries one only for a strong, task-specific need
that local verification cannot reasonably satisfy, not because it touches related code. It enables
the fewest lanes that need CI, says why in its description, and records the local commands,
revision, seeds or scenarios and results there. A complete release qualification remains unavailable while its diagnostic and sanitizer evidence
is prohibited; a policy skip supplies no such evidence. Once a label has enabled a check, the check's result
stands: removing the label never hides a failure.

Which runner a job uses, its size, its provider and the cache bucket that follows them change only
with the user's approval, as `AGENTS.md` requires.

The `extra-tests` job stays one job: each `extra-*` label selects its own steps, and the job runs
only when at least one is present. Without any of them it is skipped, and `coverage` and
`coverage-full` treat that as a deliberate selection.

A label change acts through the events each workflow runs on, and the two differ:

- **Check** runs on `labeled` and `unlabeled` for every label, whatever its name, and cancels the
  run in progress on its branch. Adding or removing any label, even one that selects nothing such
  as `bug`, therefore throws away a Check in progress and starts another from its first job. GitHub
  sends one event per label, so a request that adds three labels starts three runs and only the
  last continues. Set a pull request's labels before the run you mean to keep.
- **Docker Build** runs on `labeled` but not `unlabeled`. Adding `benchmark`, `chaos` or
  `chaos-soak` builds the images at once, which cancels a build in progress on the branch, and
  adding `book` builds the book at once. Any other label, `no-docker` included, runs in a
  concurrency group of its own and cancels nothing, so it does not stop a build already running.
  Removing a label starts nothing, so a pull request that drops `no-docker` builds its images on
  its next push.
- Every push runs both workflows with the labels the pull request carries at that moment.

### Compiler architecture gate

`just ratchet`, `just validate` and `just validate-ci` run the same source-driven compiler
architecture gate in the isolated `tools/nervix-lint` workspace. Product builds
remain stable. Tooling, analysis and product artifacts occupy separate target directories.
The workspace contains the compiler driver, shared report vocabulary and `nervix-ratchet` binary;
its separate fixture and fixture-macro crates qualify the diagnostics. Compiler-evidence readers
and writers belong there in Rust, with shared types. Python source validators and coverage, Bolero
and CI runners retain their own contracts and may delegate to the binary without decoding its
compiler evidence.
Install the declared toolchains with `just toolchains-install`, including the pinned analysis
compiler's `wasm32-unknown-unknown` standard library for browser analysis. Prepare the ordinary
server build prerequisites, including `just build-web-console`.
When compiler reports need reanalysis, cleanup selects the configuration's target as well as its
isolated build directory, so browser artifacts cannot remain fresh without their current reports.

```bash
just ratchet
just typed-ratchet --show
just typed-ratchet --configuration shuttle --inventory
just test-typed-ratchet
just test-typed-ratchet-docs
just qualify-typed-ratchet-cache
just lint-audit
just lint-audit --inventory
just test-ratchet-audit
```

`just lint-audit` reads the same complete evidence and reports review candidates for code shaped
around an inaccurate lint, each attributed to the commits and debt counts that introduced it.
It invokes `nervix-ratchet audit`, which calls the matrix runner in-process; `--inventory` and
`--configuration` use warning levels. `just test-ratchet-audit` exercises the audit owners over
private Git histories and recorded GitHub pages, plus its CLI, without compiling a product graph.
[Architecture Rules And The Debt Ratchet](architecture-enforcement.md#auditing-lint-workarounds)
states the candidates, the attribution and the review contract.

The complexity verdict is the ratchet's `functions_over_complexity_30` count: the functions that
the pinned cargo-crap scores above cyclomatic complexity 30. `just ratchet` builds that version
first with `just install-cargo-crap`, into `target/tools/cargo-crap-<version>/` through the
configured wrapper, and refuses a binary of another version. A new function above 30 raises the
count and fails `just validate` and CI's `checks` job, which name it among the listed sites:

```bash
just install-cargo-crap
just ratchet --show functions_over_complexity_30
```

Decompose the function rather than moving the number. The
[function complexity](architecture-enforcement.md#function-complexity) section states the
analyzer's scope, its limits and every failure that refuses an incomplete analysis.

Declare `#[cfg_attr(nervix_lint, nervix::context(...))]` at the source's owning execution boundary.
Choose recurring, lifecycle, observer, outside or bounded; every kind requires a reason, and
bounded protocols also require their identity key and bound. Trait/type/module inheritance and
local call relationships supply defaults. Hot callers of lifecycle-only helpers, unknown dispatch,
invalid annotations and recurring acquisitions produce ordinary Rust diagnostics. Use a narrow
`nervix_primitives::expect_lint!` with a meaningful reason and owning repair task for retained debt.
An expectation covering multiple operations or no operation fails. See
[Data-Plane Concurrency](data-plane-concurrency.md#source-contracts) for the complete authoring
contract, inheritance, supported call effects and limitations.

The same gate checks contextual failure contracts, explicit outcome handling and canonical panic
APIs through `nervix::bare_error_signature`, `nervix::discarded_outcome` and `nervix::bare_panic`.
Aliases, associated outputs, generic calls, inferred closures and boxed future/stream returns
are resolved by the compiler. Ordinary values and custom same-named methods keep their own
contracts. Classify a semantic outcome or modeled library contract with a reason-bearing
`nervix::error_boundary(outcome|library, reason = "...")` on its exact error type or return
contract. These classifications do not inherit module defaults. Standard-error hooks retain a
complete report carrier. [Errors And Diagnostics](errors-and-diagnostics.md) owns the classification
rules and the current carriers. `just validate-typed-errors` separately guards textual
`Result<_, String>` source, including inactive forms.

The JSON output records resolved APIs, spans, owner variants, expansions, source contracts,
compiled configurations and generated/external exclusions. It is generated evidence under
`target/`, not an approval database. Partial selections are inventories; the required diagnostic
gate needs the complete matrix and complete current compiler/Cargo evidence, including zero.

The workspace wrapper nests beneath configured kache. Completion identities cover current source,
annotations, rule code, compiler, driver and ratchet binaries, dependencies, Cargo configuration and flags.
Cargo-fresh artifacts reuse matching complete side reports. Missing reports establish analysis
using `KACHE_KEY_SALT` and rebuild only isolated authored artifacts. `--fresh` reruns Cargo;
`--recompile` discards those authored artifacts to execute the callback. Every path preserves
`RUSTC_WRAPPER`. Changing a caller, callee, annotation or source location needs only a new run.

Cache qualification exercises fresh and Cargo-fresh analysis, an actual kache dependency hit,
changed source/annotation/rule/dependency/configuration inputs, missing and interrupted output,
fixture doctests twice, and cross-worktree rejection in two isolated worktrees. Kache runs
workspace-wrapper chains other than Clippy's directly while caching ordinary dependencies; complete
evidence is validated independently of that detail. Compiler semantic fixtures qualify resolved
lints and cross-crate metadata.

The same gate enforces source-owned architectural layers, configuration Model consumption,
language references, awaited cluster access and declared identity/installation state. Declare
`nervix::layer` at documented ownership boundaries, `nervix::input(plans, ...)` on connector engines,
and exact `value`, `identity` and `state` roles at their semantic owners. The
[architecture contracts](./data-plane-concurrency.md#resolved-architecture-boundaries) and
[typed-state contracts](./typed-states.md#source-owned-identity-and-installation-contracts) state the
supported scope. `just test-typed-ratchet-contracts <test filter...>` runs focused pass/fail
compiler fixtures after preparing `just test-typed-ratchet-compiler`. `just test-ratchet-units`
also qualifies language provenance before resolution; `just ratchet` prints current
source/manifest violations. Calibration logs and complete matrix/coverage outputs
belong on the owning task, not in the source tree. Compilation under a modeled mode qualifies
recognition and supplies no concurrency execution evidence.

### Typed errors and reports

`just validate` rejects a `Result<_, String>` in product code and a signature that returns a Nervix
failure without an `error-stack` report. Run the distinct source check, the complete compiler gate,
its semantic fixtures and the structural scanner tests with:

```bash
just validate-typed-errors
just ratchet
just test-typed-ratchet-compiler
just test-typed-ratchet-contracts
just test-ratchet-units
```

[Errors And Diagnostics](./errors-and-diagnostics.md#adding-a-fallible-operation) holds the
checklist for a new fallible operation: which layer owns the failure, what its context carries,
where the report ends, how it is rendered and which evidence holds it.

### Capability doctests

[Execution Primitives](./execution-primitives.md#verification-contracts) distinguishes API
doctests, Cargo graph and target probes, compiler fixtures, adapter conformance and actual
production-owner model execution. Keep each verdict with the configuration and claim it checks.

`just test-capability-docs` checks runtime state handles, logical and physical deadlines,
subscription and VM predicates, the UDF execution context, consensus capabilities, DNS error
carriers, recovery outcomes and SIMD byte classes with `compile_fail` doctests beside their APIs.
Paired compiling examples check that the imports and current signatures remain valid. These
checks cover the specific rejected operations in each snippet. They run in `just test`, and CI
runs them for a pull request labeled `extra-doctests`; the runtime examples require the `testing`
feature, which the recipe enables.

### Deterministic concurrency checks

Run every registered Shuttle check of the execution, interconnect, Rust client and server crates
with:

```bash
just test-shuttle
```

Each check runs in its own process under the exploration it declares, then again under the
uncontrolled-nondeterminism detector. Checks run beside each other, one per CPU the command may use,
so restrict its CPUs, for example with `taskset -c 0-3 just test-shuttle`, to share a busy machine.
`crates/model-harness/shuttle-inventory.toml` registers every check by package and test name, and
the run fails when a registered check is missing, ignored or did not complete its exploration, and
when a `shuttle_` test is not registered; add a new check to its package's list, and rename a
renamed one there, in the same change. The command reports how many checks it discovered, selected,
executed and saw complete. A substring selects a focused check or protocol family in every package,
and a substring that selects nothing fails:

```bash
just test-shuttle force_flush
```

On failure, the runner keeps the schedule Shuttle persisted, the run's output and its metadata below
`target/shuttle-failures/<package>/<fully-qualified-test-name>/`. Pass the schedule file to the
replay recipe; its parent directories identify the exact package and check:

```bash
just test-shuttle-replay target/shuttle-failures/<package>/<fully-qualified-test-name>/<schedule-file>
```

Keep the schedule with the failure report while fixing the owning protocol, then run the focused
check and the full suite. `just test-shuttle-replay-check` proves persistence and replay without
changing a protocol: it fails one check deliberately after its invariant held, through
`SHUTTLE_FORCE_FAILURE=1`, and requires the one schedule it persisted to reproduce the failure in a
fresh process. Use `SHUTTLE_REPORT_STEPS=1` to inspect the highest explored step count when setting
a check's iteration and step budgets. [Data-Plane Concurrency](./data-plane-concurrency.md) defines
what these checks model, their limits, and the invariant held by each protocol.

CI runs the checks and the replay check only for a pull request labeled `shuttle`. Label a pull
request that changes a protocol a Shuttle check holds.

### Memory-ordering models

Explore every registered Loom model of a production owner to exhaustion, each in its own process:

```bash
just test-loom
```

A substring of a model's test name or invariant selects it, and a filter that selects nothing
fails:

```bash
just test-loom cancellation.publication
```

The run fails when a registered invariant is missing, ignored or did not complete its exploration,
and when a `loom_*` test is not registered in `crates/model-harness/loom-inventory.toml`. A failed
model leaves its Loom checkpoint, output and `metadata.json` below
`target/loom-failures/<package>/<invariant>/`; replay it with location tracking and tracing enabled:

```bash
just test-loom-replay target/loom-failures/<package>/<invariant>
```

The `loom` profile carries no debug information, so a backtrace in a failure names its functions
without their files and lines. A replay built with them runs the same execution:

```bash
CARGO_PROFILE_LOOM_DEBUG=line-tables-only just test-loom-replay target/loom-failures/<package>/<invariant>
```

`just test-loom-qualification` applies each registered weakening to a copy of the working tree and
requires its model to fail. The copy lives below `target/loom-qualification-build/` and builds into a
target directory of its own there, so a weakened build never stands in for the working tree's.
Every file the copy takes or restores gets a fresh modification time, so each weakening rebuilds only
what it changed, and qualifications that register the same weakening share one weakened build. The
server's models embed the built web console, which the copy links rather than copies; the Loom
recipes build it first. The copied sources are removed when the qualification ends, and the target
directory stays, so a later run reuses the dependencies it built. The copy compiles incrementally,
because its weakened builds serve that run alone, so a weakening recompiles what it changed rather
than the whole crate. `just test-loom-qualification NUMBER/COUNT` qualifies one shard of the distinct
weakenings, the ones at the inventory positions that leave `NUMBER - 1` when divided by `COUNT`; the
default, `1/1`, qualifies them all.

CI runs the models and their qualification only for a pull request labeled `loom`. Label a pull
request that changes an ordering a Loom model holds.

### Primitive boundary and execution modes

Every execution-sensitive primitive comes from `nervix-primitives`, and every mode is its own build.
`just validate` runs the checks that keep it that way: `just validate-primitive-boundary` for import
origin, permissions, manifests, global cfgs, the analysis cfg and release binaries, over every
authored source including the isolated analysis workspace,
`just validate-execution-mode-dependencies` for the ordinary and portable dependency graphs of the
workspace and of every package, and `just validate-execution-mode-conflicts` for the diagnostics of
combined modes, of a mode or the native capability requested for the browser's target, of the
diagnostic mode requested without the native capability, and of a product binary built in a mode it
does not declare. `just lint` lints each mode in its own build, including the Shuttle builds and
checks in `just cargo-clippy-shuttle`, the Loom builds in `just cargo-clippy-loom` and the
diagnostic builds in `just cargo-clippy-deloxide`.

`just test-primitives` builds `nervix-primitives` once per execution mode and runs its conformance
checks: which backend each mode selects, the same contract scripts of every family against the
ordinary libraries and against the Shuttle adapters, the Shuttle checks that a publication between
a read and a waiter's registration is reached, and the check that a Loom build takes the ordinary
libraries for the families Loom does not model. The timer checks measure every timer on a paused
clock in ordinary execution and show that Shuttle's timers are scheduling points whose timeouts a
check triggers, the Turmoil check shows that sockets, name lookup, timers and admitted CPU jobs
belong to the simulated host that uses them, and the Deloxide checks show that the tracked locks keep
the contracts of the locks they replace, including their non-blocking `Debug` and the exact count of
waiters a notification wakes. Run it after changing an adapter or the families a mode provides:

```bash
just test-primitives
```

It runs `just test-primitives-ordinary`, the checks in ordinary native execution, then
`just test-primitives-modeled`, the checks under each other mode's backend, then
`just test-primitives-compile`, the checks that compile rather than run; each also runs alone.
[Data-Plane Concurrency](./data-plane-concurrency.md) defines the primitive boundary, what each
mode observes, and every model's claim.

#### Integrated primitive qualification

At a release candidate revision, run the ordinary suite and the complete primitive, Shuttle,
Loom and Turmoil inventories. Keep the replay and weakening checks separate from successful model
exploration: they show that recorded failures reproduce and that the asserted ordering matters.
Run the applicable public Cucumber scenarios at the same revision. An empty selection, incomplete
inventory or timed-out exploration is a failed qualification, even if another mode passed.

The external smoke and soak suites use a fresh ordinary image built from that revision. The suite
resolves the image once and gives every scenario the same image identity; its `suite.json` and each
run's manifest prove which image, fault action, accepted events and recovery outcome were observed.
For pull-request CI, select both `chaos` and `chaos-soak` when qualifying the complete matrix; the
labels run the suites against that pull request's own image. A recorded replay reproduces the
external action plan, not the operating system's thread schedule.

Measure the ordinary, uninstrumented build on the same host and profile as its baseline:

```bash
just bench-primitives
just bench-relay-interaction
just bench-admitted-work
just bench-task-handles
```

`bench-primitives` times atomic access, publication loads and stores, an uncontended blocking
lock, and shared-reference cloning. The relay and admitted-work suites include their production
owners; `bench-task-handles` retains raw timing and allocation samples. Record the revisions,
host/load, toolchain, exact commands, raw results and comparison on the ClickUp task. Keep model
evidence, real-process Chaos evidence and performance measurements distinct; none establishes the
claim of another method. Generated qualification reports and logs belong on the task rather than
in the repository. A pull request labeled `benchmark` runs the product comparison and the ordinary
primitive probe on its benchmark worker and retains the probe output with the benchmark artifacts.

### Deadlock diagnostics

Diagnostic builds select `deloxide` for active cycles, `deloxide-order` for active and historical
order analysis, or `deloxide-stress` for active cycles under Deloxide's bounded scheduling
disturbance, which delays one in twenty of the acquisitions a thread makes while it holds a tracked
lock by 20µs to 200µs. Build and run one with an existing local evidence
directory:

```bash
just build-diagnostic-server deloxide-order
target/deloxide/debug/nervix-server --deadlock-evidence-directory /var/tmp/nervix-deadlocks ...
```

The order build's `--deadlock-active-only` option disables checking at runtime but keeps compiled
instrumentation and its cost. Ordinary product performance is measured separately. An active cycle
exits `3`; a potential cycle retains evidence and continues; lost evidence or failed diagnostics
exit `4`.

Run every selection of the diagnostic lane after any change that adds or alters thread-blocking
synchronization, the order of tracked acquisitions, or a shutdown, drain, restore, cancellation,
handoff or other lifecycle path that uses tracked locks:

```bash
just test-deloxide
just test-deloxide-order
just test-deloxide-stress
just test-deloxide-stress-restore
just deadlock-report inspect target/deloxide/test-deloxide/deloxide-order/run.XXXX/evidence/scenarios/deadlock-PID-TIME.rkyv --source potential
```

The lane runs every workload `tests/deloxide-inventory.toml` registers for its selection: the
disposable-process probes, the tracked locks' conformance checks, the diagnostic owner tests and the
tagged one- and three-node scenarios, without retries. The two stress selections compile one
build: `deloxide-stress` runs the probes, conformance checks, owner tests, lifecycle scenarios and
paced-driver scenarios under the disturbance, and `deloxide-stress-restore` its capture, restore
and checkpoint-transfer scenarios, one at a time in a lane of their own. A scenario that joins the
active-only selection also joins the stress selection of its family, tagged `@deloxide_stress` or
`@deloxide_stress_restore`, under a `stress.` identity. It fails when a registered workload is
missing or ignored, when a probe, conformance check, owner test or tagged scenario is not
registered, when a process deadlocks, fails its diagnostics, is killed by a signal, outlives its
bound or leaves a process behind, and when evidence is missing, partly written or does not qualify.
An active deadlock exits `3`, a diagnostic failure `4`, a timeout or the expired budget `124`, and
every other failure `1`. A potential cycle fails the lane until its order is corrected; the lane
keeps no list of approved cycles.

Each run keeps a fresh attempt under `target/deloxide/test-deloxide/<selection>/` with every log,
probe artifact, evidence file and finding description, and `lane.json` with the exact command,
environment, bound and ending of every launch. Replay one recorded launch in a fresh attempt, and
prove the lane's supervision on deliberately failing processes:

```bash
just test-deloxide-replay target/deloxide/test-deloxide/deloxide/run.XXXX/lane.json scenarios
just test-deloxide-qualification deloxide-order
```

A new probe, conformance check, owner test or tagged scenario joins the inventory with a stable
identity, the invariant it owns, its selections and the coverage it declares; a renamed one is
renamed there in the same change. A source file that starts acquiring tracked blocking locks needs
an `[[owner]]` record naming the workloads that reach them or the path the lane does not reach and
why: `just validate-deloxide-applicability`, part of `just validate`, holds the records to the
compiler's acquisition catalog. CI execution of every Deloxide selection is temporarily disabled. Locally,
`just coverage-native-extras test-deloxide test-deloxide-order test-deloxide-stress test-deloxide-stress-restore`
retains each attempt, completion record and diagnostic coverage report. The
ordinary report tool also exports selected artifacts, records explicit proofs in reviewed copies and
qualifies whole-process evidence. `just coverage-deadlock` measures the diagnostic implementation
and the ordinary report command in separate instrumented builds through the native collector.
For applicable work, record the tested revision and inventory digest, each selection's complete
workload accounting and artifact path, and the registered workloads that reach the changed owner
on the task and pull request. A green job from an earlier revision cannot qualify a changed
owner. For async-only or otherwise untracked changes, name the other checks that cover the changed
path; for documentation-only work, record why no diagnostic execution applies. Use the toolchain
files' declared `llvm-tools` for the compiler that produced each coverage profile, retaining the
configured kache wrapper. Registered product Bolero properties run as ordinary tests in the
ordinary suites, and the compiler-tooling ones in `just test-typed-ratchet`; sanitizer CI is temporarily disabled, and the randomized Bolero job runs only with
`bolero-random`, and a skipped run supplies no execution evidence. API rejections use paired
current `compile_fail` and compiling doctests, which `just test` runs and CI runs for a pull request
labeled `extra-doctests`.
[Data-Plane Concurrency](./data-plane-concurrency.md#diagnostic-deadlock-detection) has the lane's
classes, its record, proof requirements, current graph limits and the paths detection does not
cover, and [Integration Test Lifecycle](./integration-test-lifecycle.md#diagnostic-lane) its bounds.

### Deterministic network simulation

Run the interconnect's seeded Turmoil simulation, its library checks, and every scenario over its
committed seeds with:

```bash
just test-turmoil
```

Each seed runs twice in fresh processes and both runs must record the same semantic trace. To
iterate on one simulation test, pass its name to the simulation target alone:

```bash
just test-turmoil-simulation transport::relay::relay_reconciliation_and_cancellation_survive_lost_replies --exact
```

A failed seed leaves a JSON record below `target/turmoil-failures/` and prints the command that
replays it in a fresh process with exactly its recorded inputs:

```bash
just test-turmoil-replay target/turmoil-failures/<test>/<case>-seed-<seed>.json
```

The suite reports how many tests each of its invocations and the whole suite discovered, selected,
executed and completed, and keeps each invocation's output under `target/turmoil-suite`.
`tests/turmoil-inventory.toml` registers the tests each invocation runs and leaves ignored: the
suite fails when a registered test did not run or ran ignored, when a simulation test ran
unregistered, and when an invocation executed no test, and a `just test-turmoil-simulation`
selection that matches nothing fails too. `just test-turmoil-sweep` runs every scenario over
sixty-four seeds from 1000 in place of its committed seeds, and `just test-turmoil-replay-check`
proves the record and replay path end to end. [Deterministic Interconnect
Simulation](./interconnect-simulation.md) defines what the simulation controls, its fault model and
limits, the scenario matrix, and how to investigate a failure.

CI runs the suite and the replay check only for a pull request labeled `turmoil`. Label a pull
request that changes the interconnect or a seam the simulation plugs into.

### External cluster chaos

`just chaos` runs black-box cluster scenarios against an already built Nervix image through Docker
Compose, Pumba and the image's packaged CLI. It compiles nothing and needs no Rust toolchain. Two
suites run selections of those scenarios, each as its own `just chaos run` command:

```bash
just chaos suite list
just chaos suite smoke --image ghcr.io/nervix-io/nervix@sha256:<digest> --binding-image ghcr.io/nervix-io/nervix@sha256:<binding-digest>
just chaos suite soak --image ghcr.io/nervix-io/nervix@sha256:<digest> --binding-image ghcr.io/nervix-io/nervix@sha256:<binding-digest>
```

The smoke suite runs a baseline, a leader crash with its restart and a partition with its recovery;
the soak suite runs every delivered scenario with fixed and rotating mixed-instability seeds. CI
runs the smoke suite against a pull request's own images only for a pull request labeled `chaos`,
and the soak suite for one labeled `chaos-soak`. A manual run of the `Chaos` workflow takes a
suite, an immutable image digest and its kind.
Run the suite locally for a change to the chaos runner, or to the membership, failover, recovery or
delivery behavior its scenarios verify. The `chaos` label stays off by default, as
[CI labels](#ci-labels) says.

CI runs each selected suite against the release image. The temporary policy disables diagnostic
image builds and diagnostic Chaos execution, including reusable and manual calls. Locally,
`just build-chaos-diagnostic-image` overlays a release-mode diagnostic server of this checkout,
built in the Amazon Linux 2023 builder, on an available image:

```bash
just build-chaos-diagnostic-image nervix:diagnostic-local ghcr.io/nervix-io/nervix:al2023-latest deloxide-order
just chaos suite smoke --image nervix:diagnostic-local --binding-image nervix:chaos-client --image-kind deloxide-order
```

[External Cluster Chaos](./cluster-chaos.md) describes the runner, every scenario and its verdicts,
the suites, diagnostic images, their budgets and artifacts, and how to reproduce or replay a failed
run.

### Release evidence

`tests/release-evidence.toml` declares the evidence a revision needs before it qualifies for
release: the checks every pull request runs, the release images, and each label-gated method with
its label and checks, Bolero's randomized run and its sanitizer fuzzing, Loom and its weakening
qualification, Shuttle, Turmoil, the Kani proofs, every Deloxide lane selection, client
conformance, and the smoke and soak suites against both the release image and the diagnostic image
of the revision.

```bash
just release-evidence <pull-request>
```

The gate reads the pull request's head revision, its labels and every check run GitHub recorded on
that revision. It refuses the revision when a method's label is missing, so CI never ran it; when
the latest run of a required check, or of any shard of a sharded one, is missing, still running,
skipped, cancelled, timed out or failed. The register also lists every gap an owner of tracked
locks declares in `tests/deloxide-inventory.toml`, the path the diagnostic lane does not reach and
why. A declared gap is a reviewed declaration the Deloxide rule permits, so it does not refuse the
revision: `just validate-deloxide-applicability`, part of the required `checks` job, holds the
records to the compiler's acquisition catalog, and the register shows each declared limit of the
diagnostic evidence to whoever qualifies the release. A rerun of a failed job supersedes the run it
repeats; a passing rerun of a nondeterministic failure still needs the failure's own investigation,
which the gate cannot see. The register of every check's
verdict, run and time goes to `target/release-evidence/<revision>/` and belongs on the task that
qualifies the revision, not in the repository. `just test-release-evidence` exercises the gate on
recorded check runs and reads the Deloxide lane and release image matrices from the workflows, so
it fails when one of their jobs is missing from the inventory. A renamed CI job, or a value added to
the matrix of one the inventory names, is updated in the inventory in the same change.

### SIMD kernel development

[SIMD Kernels](./simd-kernels.md) owns the typed-buffer admission rule, caller catalog, dispatch
and build-target matrix, result guarantees, and recorded performance evidence. New kernels need
generated-instruction inspection, complete scalar/level differential checks including forced
fallback, and a measured caller. Use its [qualification recipes](./simd-kernels.md#qualification)
and [measurement recipes](./simd-kernels.md#measurement-and-recorded-evidence), retaining kache.
Registered product Bolero properties run as ordinary tests in the ordinary suites; sanitizer CI is temporarily disabled, and the randomized Bolero job requires the
`bolero-random` label, and a skip supplies no execution or coverage evidence. API-rejection checks use paired
current `compile_fail` and compiling doctests. Publish new benchmark and validation artifacts on
the corresponding ClickUp task; keep durable architectural conclusions in the chapter.

### Coverage reports and complexity

[Coverage Reports And The Complexity Gate](./coverage-reports.md) owns the ordinary producer
catalog, native collection, source mapping, report integrity, advisory patch coverage and CRAP,
the full workspace union, and their relationship to the deterministic complexity ratchet. Start
with its
[local reproduction commands](./coverage-reports.md#the-ordinary-workspace-report) or
[native collection commands](./coverage-reports.md#native-collection).
When adding execution, follow [producer registration](./coverage-reports.md#adding-or-changing-a-producer)
and keep [independent verification verdicts](./coverage-reports.md#verification-outside-collected-counters)
separate from collected counters. A complete report qualifies its recorded source and selection;
later targets need their own completed execution.

### The scenario suite's execution budget

The Cucumber suite bounds its own run. A step, a teardown diagnostic or a node stop that never
returns ends the whole run at the budget rather than leaving the process alive until CI cancels the
job, which kills it mid-scenario with no record of what each scenario was doing. When the budget
expires the suite prints every scenario still active with its attempt, its phase, how long it has
been in that phase and the cluster nodes it holds, asks every live node to stop, waits one bounded
cleanup window for them, and exits with status `124`. A passing run still exits `0` and a failing
one still panics, so a wedged suite is told apart from a failing one by the exit status alone.

The default budget leaves the workflow job time for the work that precedes the suite and for the
artifact upload that follows a timeout. Give a run a budget of its own with `--suite-budget` or the
`NERVIX_TEST_SUITE_BUDGET` environment variable, which is how the timeout path is exercised without
waiting out the suite's own budget:

```bash
just test-scenarios --input tests/features/cluster/rejoin.feature --suite-budget 5s
```

The focused regressions that hold the harness's startup, status, teardown and watchdog budgets run
in seconds:

```bash
just test-harness-liveness
```

[Integration Test Lifecycle](./integration-test-lifecycle.md) defines every harness deadline, the
phases a scenario reports, and how each failure reaches CI output.

## Building The Documentation

`just book <version>` renders this book, and `just book-pdf <version>` additionally produces
`nervix.pdf` through pandoc and XeLaTeX.

Both recipes accept stable mdBook patch releases in the major/minor series selected by
`MDBOOK_VERSION` in `scripts/build_book.py`: the current `0.5.3` pin accepts `0.5.x`, including
`0.5.4`. A different major or minor version, or a malformed version, fails with the supported series
in the message. CI installs the exact pinned release for reproducible publication. The series
requirement protects the theme's element IDs and mdBook's rewriting of print-page links into
in-document anchors, which the PDF uses for cross-chapter links.

Install the pinned release with:

```bash
cargo install mdbook --version <MDBOOK_VERSION> --locked
```

Building the PDF also needs `pandoc` and a XeLaTeX installation on `PATH`.

In CI, the Docker Build workflow's `build-book` job runs `just publish-book`: it renders the book,
its PDF and the Plexus agent index, uploads them under an immutable prefix, repoints the `snapshot`
alias that docs.nervix.io serves and comments the preview's links on the pull request. It runs for
a manual run of the workflow and, for a pull request from a branch of this repository, only when
the pull request carries the `book` label. The book needs no image, so adding the label builds it
at once, and each later push to the labeled pull request builds it again; a newer build of one pull
request replaces an older one before it publishes. Label a pull request `book` only when its task
requires the rendered book, such as a change to the book's build, theme, structure, screenshots or
generated chapters, or a preview a reviewer needs. The isolated book worker first removes unused
preinstalled .NET, Android and Haskell tools and unused Docker images to leave room for its Rust
builds and PDF dependencies; its preparation step and pre-build diagnostics report available space.
Every pull request's `checks` job runs
`just test-docs`, the script tests and docs worker tests that `just book` runs first, so a pull
request without the label still checks the book's structure and its tooling.

### Credential Storage Release Note

This revision requires the `raft_62d3e9979e15aefd_*` consensus namespace
and `ClusterState` encoding 92. A stored state with a different namespace or encoding fails with
`invalid consensus record storage; recreate the node's stored state` before user records or log
entries are decoded. Recreate the node's stored state; no credential conversion is performed.
User backup records require version 3 and contain the complete typed credential and the user's
labels. Nervix checks that version in the record header before decoding the payload. Protect
archives as secrets.
