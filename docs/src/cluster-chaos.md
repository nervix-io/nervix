# External Cluster Chaos

*Plexus, the Nervix graph definition language.*

The external chaos suite qualifies a packaged Nervix image by running it as a real cluster of
containers on one Docker host. It disturbs that cluster with real process, pause and network faults,
and it judges the outcome only from what the cluster shows through its public interfaces. The entry
point, `just chaos`, starts the runner in `scripts/chaos`. The runner is a set of Bash and jq
controllers that drive Docker Compose, the digest-pinned [Pumba](https://github.com/alexei-led/pumba)
fault injector, a Kafka broker and the image's own packaged `nervix-cli`. A run compiles nothing. It
needs no Rust toolchain, Cargo, local Nervix binary, repository test binary or Cucumber harness.

This chapter owns that suite:

- the entry point and its commands, the images a run qualifies and the host it needs
- the deployment, what a run observes and how it reads Kafka
- how each fault is injected and proven, every scenario and the verdicts it reaches
- seeded experiments and their replay
- how a task proves a correctness fix, and the harness its reproductions share
- failure categories and exit statuses, budgets, artifacts, cleanup and signal handling
- diagnostic images, the smoke and soak suites and their CI
- the limits of every claim

Four rules hold throughout.

- **Public observation only.** The runner reads the cluster through the packaged CLI over the
  session protocol, each node's own status route and `/readyz`, the observability metrics, the
  operator log lines a node writes at `info` level and above with the exit report of a process that
  ends, the Kafka topics and consumer groups, and Docker's inspection and event stream. It never
  reads a node's storage, attaches a debugger, links product code or adds a hook to the image.
- **A fault counts only once it is proven.** A verdict may depend on a fault only after the runner
  has verified that the fault took effect on the exact container or link the plan named. The runner
  also heals every fault, and verifies the healing, before it captures diagnostics.
- **Controller bounds never move product deadlines.** Every wait, probe and phase has a bound of its
  own inside the run's whole-run bound. These bounds are sized for a loaded worker and never change a
  product timeout. A run that reaches one ends as a controller or observation failure, never as a
  pass.
- **One immutable image.** A run resolves the image it is given to an immutable local image ID once.
  A suite resolves its image once for all its runs. Every manifest records the Nervix image and
  every tool image by identity.

The suite is test tooling outside the layer order: it names no product code, and no product code
names it. The contracts its scenarios verify stay with the chapters that own them:

- graceful stop, drain and the former-owner fence: [Shutdown And Recovery](./shutdown.md)
- Raft durability, log retention and snapshot catch-up:
  [Consensus Storage And Replication](./consensus-storage-and-replication.md)
- relay delivery, acknowledgement forwarding and application health:
  [Cluster Interconnect](./interconnect.md)
- domain time: [Domain Clock](./domain-clock.md)
- how much a node's graphs may hold, and what waits once they hold it:
  [Execution Primitives](./execution-primitives.md#data-admission)
- guest saves and their copies: [WASM State And Recovery](./wasm-state.md)
- scheduling, failover of lost runs and planned handoffs:
  [Control Plane](./control-plane.md#planned-ownership-handoffs-and-failover)
- backup cuts, archives and restore installation:
  [Backup And Restore Architecture](./backup-and-restore-architecture.md), and the statements and
  their reports: [Backup And Restore](./backup-and-restore.md)
- ingestor and emitter acknowledgement:
  [Connector Crates And The Connector Contract](./connector-contract.md)
- the deadlock detector:
  [Data-Plane Concurrency](./data-plane-concurrency.md#diagnostic-deadlock-detection)

## What The Suite Establishes

| Method | Runs | Establishes | Cannot establish |
| --- | --- | --- | --- |
| Cucumber scenarios ([Integration Test Lifecycle](./integration-test-lifecycle.md)) | Real nodes in a scenario binary or as local processes, with real sockets and time | Public behavior through Plexus, HTTP, the CLI and cluster state, including SIGKILL recovery of a local process | Behavior of the packaged image, kernel network faults, process pauses |
| Turmoil ([Deterministic Interconnect Simulation](./interconnect-simulation.md)) | The production transport on simulated hosts | Interconnect deadlines, reconciliation and fencing under scheduled link faults, with seeded replay | Whole nodes, consensus, storage, a real kernel |
| Shuttle and Loom ([Data-Plane Concurrency](./data-plane-concurrency.md)) | Production owners under a model checker | In-process interleavings and memory-ordering claims | Anything across processes or hosts |
| Deloxide lanes | Diagnostic nodes in the scenario harness | Active and potential deadlocks among tracked locks in the exercised workloads | The packaged image under real faults |
| External chaos on the release image | The packaged image as a Compose cluster under Pumba faults and storage stalls | That the image a release ships keeps delivery, ownership, consensus, state and domain time through real process, pause and network faults on a real kernel | Exhaustive fault timing, host power loss, storage corruption, a network of several hosts |
| External chaos on the diagnostic image | The same scenarios on the Deloxide image of the same revision | That no process the faults start, stop, pause or kill reports an active deadlock, an unreviewed potential cycle or lost evidence | An untracked path, an interleaving the run did not take |

No method substitutes for another. A passing suite discharges no Shuttle, Loom, Turmoil, Cucumber or
Bolero obligation, and none of those discharges a suite.

## Code Ownership

| Path | Owns |
| --- | --- |
| `justfile`: `chaos`, `test-chaos-*`, `coverage-chaos-*`, `verify-chaos-clock`, `chaos-wasm-fixture`, `build-chaos-local-image`, `build-chaos-diagnostic-image` | The entry point, the focused self-tests and their shell coverage, the clock verifier over retained transcripts, the WASM fixture generator, and two local image overlays |
| `scripts/chaos/chaos.sh` | The command surface: `list`, `run`, `replay`, `suite`, `cleanup`, `self-test`, `help` |
| `scripts/chaos/run-baseline.sh` | The controller of every scenario. It owns the arguments and their bounds, preflight, image and tool identity, TLS, the Compose deployment, graph installation, traffic, the final ledger, findings, diagnostics and the exit trap |
| `scripts/chaos/run-*.sh` | Scenario entry points that set each scenario's default fixture size and whole-run bound |
| `scripts/chaos/*-scenario.sh` | Each scenario's faults, observations and verdicts |
| `wasm-replica-graph.sh` | What the [wasm-replica-loss](#wasm-replica-loss), [wasm-reset-owner-loss](#wasm-reset-owner-loss) and [wasm-change-before-failover](#wasm-change-before-failover) scenarios share: a counting WASM processor on one server with the only copy of its state on another, the bursts of its two sources, what `DESCRIBE` and `SHOW ... STATE` say about it, and the strict delivery ledger of its output |
| `label-probe.sh` | The [label probe](#the-label-probe) of the restart, recovery and follower-partition scenarios: its owners, edits, reads through every node and verdict |
| `node-faults.sh`, `network-faults.sh`, `link-degradation.sh`, `link-ping-helper.sh`, `link-rate-helper.sh` | The fault primitives: process faults through Pumba and Docker, one netem effect on a container's egress toward chosen addresses, and one delay on every link between nodes; partition plans, rules, effect matrices, preflight and healing; link degradation and its ICMP and transfer probes |
| `storage-faults.sh` | The [storage stall](#storage-stalls): a filesystem of its own for each node's temporary files or node database, its freeze and thaw with their proofs, the preflight that proves the stall on the worker, and its healing and release |
| `held-volume.sh` | Fills and heals the size-limited volumes used by [database failure](#database-failure) and [node-owned file failure](#node-owned-file-failure) |
| `mixed-plan.sh`, `mixed-plan.jq` | Seeded plan generation, plan validation and default coverage |
| `relocate-leader-loss-plan.jq`, `verify-relocate-leader-loss-windows.jq` | The [relocate-leader-loss](#relocate-leader-loss) kill plan its seed draws, and its verdict of the window results |
| `verify-*.sh` | The external verifiers: ledgers, the strict delivery verdict, load pacing, Docker events, and crash, pause, partition, degraded-link, recovery, restart, drain, state, repartition, state inspection, clock, mixed, endpoint, lifetimes, graceful-stop, correlator-comparison, correlator-takeover, relocate-leader-loss, database-failure, outward TLS, node-settings and diagnostic evidence |
| `cluster-status-units.jq`, `ingestor-units.jq`, `parametrizer-description.jq` | The units `SHOW CLUSTER STATUS` reports, with their owners, replicas and ownership transitions, the units `DESCRIBE INGESTOR` reports, with their nodes, readiness and transient errors, and the partitions `DESCRIBE PARAMETRIZER` reports, with their owners and the keys a partition change still moves, as the [repartition](#repartition) scenario and its verifier read them. [moved-branch](#moved-branch), [missed-move](#missed-move), [missed-inherited-move](#missed-inherited-move), [missed-rows](#missed-rows) and [lost-list-owner](#lost-list-owner) read the first and the last |
| `state-inspection.sh`, `state-inspection-observation.jq` | The stateful scenario's [state inspection](#state-inspection-during-failover): the statement families it reads, its batches, its four read phases and the observation each typed answer becomes |
| `wasm-state-records.sh`, `wasm-state-records.jq` | The newest saves of a WASM processor, which the [stateful](#stateful), [repartition](#repartition), [database-failure](#database-failure), [restore](#restore-faults) and [slow-replica](#slow-replica) scenarios read from its `header` table |
| `burst-load.sh`, `negative-outcomes.sh`, `message-errors.sh`, `events-observer.sh`, `observe-events.sh`, `expected-failure.sh`, `expected-pairs.sh`, `verify-branch-lifetimes.jq` | The shared harness of [correctness reproductions](#correctness-reproductions): the burst load and its accepted-input ledger, the negative-outcome and message-error counters, over one window or over the lifetimes of each node's series, the error-event observers that run inside containers of the image and the restart of a killed node's observer, the expected failure of a red run, the expected pairs of a correlation, and the [verdict on when branches expired](#branch-lifetimes) |
| `outward-tls.sh`, `tls-probe.py`, `tls-probe-openssl.cnf` | The three-node leader crash's outward TLS observations, the restricted TLS probe that runs inside the pinned Python image, and the probe's OpenSSL configuration |
| `continuous-load.sh`, `observe-nodes.sh`, `observe-clock.sh` | The paced producer, the listener observer and the domain-clock observer, each running inside a container |
| `connector-metrics.sh`, `connector_metrics.py` | The held input boundary and maintained-parser evidence checks for fresh connector counters and progress after an owner crash |
| `endpoint-client.py` | The [endpoints](#endpoints) scenario's HTTP and WebSocket client, the posts of the [paused-endpoint](#paused-endpoint), [stopped-requests](#stopped-requests), [iceberg-commit-drop](#iceberg-commit-drop), [snowflake-appends](#snowflake-appends), [bigquery-renewal](#bigquery-renewal) and [hostname-handover](#hostname-handover) scenarios and the [kept-connections](#kept-connections) scenario's connections and posts, which run inside the pinned Python image and write their ledgers to their logs |
| `prometheus-answers.py` | The [stopped-poll](#stopped-poll) scenario's Prometheus server, which runs inside the pinned Python image, gives each answer to one poll and writes its ledger to its log |
| `iceberg-catalog.py` | The [iceberg-commit-drop](#iceberg-commit-drop) scenario's Iceberg REST catalog client, which runs inside the pinned Python image: the catalog's readiness, the namespace and table the run provisions, and what the table's current snapshot holds |
| `snowflake-front.py`, `snowflake-tables.py` | The [snowflake-appends](#snowflake-appends) scenario's HTTPS front, which independently verifies RS256 `KEYPAIR_JWT` signatures and access tokens, breaks the answers about inserts or slows inserts down on the run's word and writes its ledger to its log, and the client that creates that scenario's tables and reads their rows. Both run inside the pinned Python image |
| `google-identity.py`, `bigquery-tables.py` | The [bigquery-renewal](#bigquery-renewal) scenario's metadata server and IAM service, which decide about every token and write their ledger to their log, and the client that creates that scenario's tables and reads their rows. Both run inside the pinned Python image |
| `endpoint-statements.sh` | What the [paused-endpoint](#paused-endpoint), [stopped-requests](#stopped-requests), [snowflake-appends](#snowflake-appends), [kept-connections](#kept-connections) and [kept-records](#kept-records) scenarios share: a client's ledger and its end, one statement at a time with its record, when the domain began to stop, the restarts of an ingestor in the node logs and the output at rest |
| `endpoint-answers.jq` | What an HTTP endpoint's answer says about the request of a post, as the [stopped-requests](#stopped-requests) and [snowflake-appends](#snowflake-appends) scenarios read it |
| `kept-connections-frames.jq` | What became of every connection, frame and post of the [kept-connections](#kept-connections) scenario's client |
| `pause-limits.sh`, `pause-limits.jq` | How the alterations of the [kept-connections](#kept-connections) and [kept-records](#kept-records) scenarios outlast the limit of the pause they begin: the limit each one runs under, and when it paused an ingestor on each node, when its copy stopped and the next one started, and whether the limit ended the pause between the two, from the nodes' logs |
| `mqtt-load.sh`, `kept-records-pauses.jq`, `altered-instances-scenario.sh`, `verify-altered-instances.jq` | The [kept-records](#kept-records) and [altered-instances](#altered-instances) scenarios' load, which runs inside the pinned Mosquitto image and publishes one record after another, the records each pause that ended without a copy of the ingestor had kept, and the strict delivery verdict across repeated `ALTER ... INSTANCES` changes |
| `binding_client.py`, `binding_evidence.py`, `binding-scenario.sh`, `binding-image.sh`, `install_binding.py` | The binding endpoint scenario's Python-package producer/consumer, its exact effect and settlement verdict, fault coordination, source/wheel identity checks and offline image preparation |
| `crowded_links_client.py`, `verify-crowded-links.jq` | The [crowded-links](#crowded-links) scenario's client, which confirms deliveries and submits batches from inside the prepared client image and writes its ledger to its log, and the verdict over that ledger |
| `planned-graph.sh` | How the [many-rows](#many-rows) and [crowded-links](#crowded-links) scenarios place every part of their graph on the node their plan names, before its domain starts |
| `follow-relay.sh` | The [paused-subscriber](#paused-subscriber) scenario's client: the packaged CLI following one relay through one node, inside a container of the image, with the time of every line it prints |
| `docker-event-recording.sh` | The run's live Docker event recording and its marker windows |
| `output-boundary.sh`, `consumer-group.sh`, `startup-status.sh`, `image-package-check.sh`, `image-identity.sh`, `tool-images.sh`, `select-subnet.sh`, `require-jq.sh` | Kafka end-offset observations and the output boundary, the ingestor consumer group's members and the nodes that run them, startup status publication, the image-package check, image identity rules, the tool image pins, network selection and the jq requirement |
| `verifier-self-check.sh` | The verifier self-check's bound and session, the run labels its parts record and the removal of what they still own, the identity of the chaos scripts and the judgement of the record a suite hands its runs |
| `sessions.sh` | The sessions in which a controller starts its runs and its verifier self-check, and the end of what such a session leaves |
| `cleanup.sh` | Removal of one run's labeled resources, with optional evidence capture |
| `suite.sh`, `suites.json`, `suite-report.jq` | The suites: catalog, shard budgets, runs, verdict records, summaries and suite cleanup |
| `compose.yaml`, `compose.diagnostic.yaml`, `compose.outward-tls.yaml`, `compose.node-settings.yaml`, `compose.database-failure.yaml`, `compose.consensus-failure.yaml`, `compose.iceberg-commit-drop.yaml`, `compose.hourly-scan.yaml`, `compose.claimant-loss.yaml`, `compose.restarted-replica.yaml`, `compose.stopped-owner.yaml`, `compose.bound-group-stop.yaml`, `compose.full-staging.yaml` | The deployment, its diagnostic overlay, the outward TLS overlay of a three-node leader crash, the [node-settings](#node-setting-changes) overlay, which also gives a lifetimes run its [full node](#a-full-node) and sizes the small-Data nodes of [crowded-relays](#crowded-relays), [many-rows](#many-rows), [crowded-sender](#crowded-sender) and [crowded-links](#crowded-links), the two [database-failure](#database-failure) overlays, the [iceberg-commit-drop](#iceberg-commit-drop) overlay, which gives each node a staging filesystem of its own and starts the Iceberg destination, the overlay of [replaced-owner](#replaced-owner), [returned-replica](#returned-replica), [missed-move](#missed-move) and [lost-list-owner](#lost-list-owner), which spaces the branch expiration scans of every node an hour apart, the overlay of [moved-branch](#moved-branch) runs with `--fault claimant-loss`, whose new partitions tell their replicas of new branches at most once every ten minutes, the [restarted-replica](#restarted-replica) overlay, which has every node log what the replicas of its states answer to its offers, the [stopped-owner](#stopped-owner) overlay, which gives every stopping node 30 seconds to move its units and keeps the schedule revisions it publishes out of its log, the [bound-group-stop](#bound-group-stop) overlay, which tags each node with its own zone (`zone-1`, `zone-2`, `zone-3`) and gives every stopping node 30 seconds to move its units, and the [full-staging](#full-staging) overlay, which gives each node a small snapshot staging area |
| `compose.kept-records.yaml` | The overlay that starts the [kept-records](#kept-records) scenario's MQTT broker, its load and its observer |
| `compose.snowflake-appends.yaml` | The overlay that starts the [snowflake-appends](#snowflake-appends) scenario's Snowflake service, the HTTPS front before it, the client of its tables and its posts |
| `compose.bigquery.yaml`, `compose.bigquery-renewal.yaml` | The [BigQuery fixture](#bigquery-fixture), and the overlay that leads Google's host names to the [bigquery-renewal](#bigquery-renewal) scenario's identity services and the front before its local BigQuery service |
| `compose.elasticsearch.yaml` | The secured Elasticsearch fixture for [credential rotation](#elasticsearch-credential-rotation) and [data stream rollover](#elasticsearch-rollover), and the rollover scenario's HTTP producer |
| `compose.capability-roll.yaml` | The [capability-roll](#capability-roll) overlay, which limits the memory of every node's container |
| `compose.acknowledgements.yaml` | The overlay that gives node-2 1 GiB of node memory for [acknowledgements](#acknowledgements) |
| `compose.crowded-links.yaml` | The [crowded-links](#crowded-links) overlay, which starts the scenario's client container |
| `compose.slow-replica.yaml` | The [slow-replica](#slow-replica) overlay, which gives each node's node database a filesystem of its own and keeps its consensus database and resource store on ordinary volumes |
| `name-server.sh`, `compose.name-server.yaml`, `fixtures/name-server.corefile` | The [name server of its own](#network-and-addresses) that a [moved-branch](#moved-branch) run deploys when it crashes all three nodes: its overlay and its answers, the nodes it told that a name does not exist, and the [restart whose last node comes late](#process-faults) |
| `node-launch.sh` | The launcher used by node-settings runs, lifetimes runs with [a full node](#a-full-node), and the small-Data soak scenarios ([crowded-relays](#crowded-relays), [many-rows](#many-rows), [crowded-sender](#crowded-sender), [crowded-links](#crowded-links)), which applies the settings the controller chose for each node's next process |
| `lifetimes-fill.sh` | [A full node](#a-full-node) in the [lifetimes](#lifetimes) scenario: the load that fills it, what its metrics say about its memory, and its release |
| `compose.fresh-cluster.yaml`, `compose.fresh-cluster.diagnostic.yaml` | The second cluster that a [fresh-cluster restore](#restore-into-a-fresh-cluster) starts, and its diagnostic overlay |
| `fixtures/` | The Plexus graphs, record generators, the WASM guests, the ONNX model and an explicit mixed plan |
| `tests/` | The runner's self-tests and `check_product_references.py`, which refuses stale `NERVIX_*` settings, `nervix_*` metrics, `MemoryClass` labels and `DataKind` labels under `scripts/chaos/` |
| `.github/workflows/chaos.yaml`; the `chaos-*` and `build-diagnostic` jobs of `.github/workflows/docker-build.yaml` | CI |

## Images

### The Nervix Image Under Test

A run qualifies exactly one Nervix image, which `--image` names and which must already exist. The
name can be a published reference such as `ghcr.io/nervix-io/nervix@sha256:<digest>`, a local tag,
or a local image ID. Obtain one before the run:

```bash
# An image CI published, by digest
docker pull ghcr.io/nervix-io/nervix@sha256:<digest>
# The release image of this checkout, tagged nervix:al2023
just docker-build-al2023
# A debug server and CLI of this checkout, built in the Amazon Linux 2023 builder, layered over an
# available image
just build-chaos-local-image nervix:backup-local nervix:chaos-current
# The Deloxide diagnostic image of this checkout, or an overlay of one on an available image
just docker-build-diagnostic deloxide-order 23 nervix:diagnostic
just build-chaos-diagnostic-image nervix:diagnostic-local ghcr.io/nervix-io/nervix:al2023-latest deloxide-order
```

The build recipes are preparation, not part of a run. Before Compose starts, the controller
resolves the reference to its immutable local image ID. A reference that is not local gets one pull,
bounded to 180 seconds. A reference that still cannot be resolved fails the run in preflight with a
setup error.

Both local overlays compile their binaries in the Amazon Linux 2023 builder of `Dockerfile.al2023`,
with its kache, for the host's architecture, and never on the host: a binary the host compiles needs
the host's C library, newer than the image's glibc 2.34. They replace the base image's revision
label with the checkout supplying their binaries. A tracked modification adds `-dirty` to that
revision, so a suite requiring the clean commit refuses the image. A failed Git identity lookup
stops the build before Docker runs. The overlay identity controls exercise both build recipes with
inert tools, and refuse a recipe that compiles on the host; they run through
`just test-chaos-local-image` and the full self-test.

The Compose file has no build directive and no fallback tag. Every node and every disposable
container of the image runs the resolved ID: the CLI containers, the clock observers and the
deadlock report. The manifest records:

- the requested reference
- the resolved image ID
- the image's repository digests
- the revision its `org.opencontainers.image.revision` label declares

Before any node starts, the image-package check runs a run-labeled container of the image without
a network. It requires an executable `/usr/local/bin/nervix-server` and
`/usr/local/bin/nervix-cli`, and a diagnostic image must also package `nervix-deadlock-report`. Its
predicate has a 30-second bound and its inspection a separate 20-second bound. A Docker client
timeout is a failed observation, even when the helper's inspected exit is zero. It is never read as
missing binaries. `diagnostics/image-package/` keeps the command, both streams, the outcomes and the
inspected state.

After startup, the controller confirms that every node container runs the resolved image. Once the
event recording is closed, `results/container-images.json` attributes every run-owned container,
markers included, to the Nervix image or to a tool image the manifest records. A container created
from any other image fails a run that otherwise passed, as a controller failure.

### Tool Images

Every other container comes from a tool image that `tool-images.sh` pins by a registry-qualified
digest:

| Tool | Release | Pinned by | Runs |
| --- | --- | --- | --- |
| Apache Kafka | 3.9.1 | Multi-architecture index digest | The broker, and topic and consumer-group administration |
| kcat | 1.7.1 | Its single linux/amd64 manifest, the only one published | The continuous loads, the baseline producer and the topic readers |
| Alpine | 3.22.6 | Multi-architecture index digest | Listener, readiness and metrics probes, the listener observer, link probes and Docker event markers |
| Python | 3.13.18 on Alpine 3.24 | Multi-architecture index digest | The clients of the [endpoints](#endpoints), [paused-endpoint](#paused-endpoint), [stopped-requests](#stopped-requests), [iceberg-commit-drop](#iceberg-commit-drop), [snowflake-appends](#snowflake-appends), [bigquery-renewal](#bigquery-renewal), [hostname-handover](#hostname-handover) and [kept-connections](#kept-connections) scenarios, the [stopped-poll](#stopped-poll) scenario's Prometheus server, the three-node [leader crash](#crash-scenarios)'s TLS probe, the iceberg-commit-drop scenario's catalog client, the HTTPS front and the client of the tables of the snowflake-appends scenario, and the identity services and the client of the tables of the bigquery-renewal scenario. All of them use only the standard library |
| PostgreSQL | 17.11 on Alpine 3.24 | Multi-architecture index digest | The [lifetimes](#lifetimes) scenario's database for its table emitters, with its data on a tmpfs |
| CoreDNS | 1.14.1 | Multi-architecture index digest | The [name server](#network-and-addresses) of a [moved-branch](#moved-branch) run that crashes all three nodes |
| Eclipse Mosquitto | 2.0.23 | Multi-architecture index digest | The [kept-records](#kept-records) scenario's MQTT broker, the client that publishes its load and the observer that writes down what the broker took |
| Pumba | 1.2.1 | Multi-architecture index digest | Every process and network fault |
| Pumba nettools | The helper published with Pumba 1.2.1 | Multi-architecture index digest | `tc` and `iptables` inside a node's network namespace |
| RustFS | 1.1.0 | Multi-architecture index digest | The [iceberg-commit-drop](#iceberg-commit-drop) scenario's S3 object store, which holds its Iceberg table's files |
| AWS CLI | 2.17.65 | Multi-architecture index digest | The creation of that object store's bucket |
| Apache Iceberg REST catalog fixture | 1.10.1 | Multi-architecture index digest | The same scenario's Iceberg REST catalog |
| Fakesnow | 0.15.0 | Multi-architecture index digest | The [snowflake-appends](#snowflake-appends) scenario's Snowflake SQL API service, which keeps its tables in memory |
| grpcurl | 1.9.3 | Multi-architecture index digest | The request that opens a table's default stream in the [BigQuery fixture](#bigquery-fixture) |
| Ubuntu | 24.04 | Multi-architecture index digest | The privileged helper of the [storage stall](#storage-stalls), whose `mkfs.ext4`, `mount`, `fsfreeze` and `umount` prepare, freeze, thaw and release a node's staging filesystem |

Preflight makes each tool image the scenario uses local. It does so before it resolves the Nervix
image and before it creates any container, pulling a missing image once within a bound, and it
records each reference and image ID under `tool_images` in `manifest.json`. Every result file and
`results/finding.json` carry the same map.

A pin that cannot be pulled fails the run in preflight with exit status 2. The setup error names
the image on the console and in the manifest's `setup_error`, and Docker's output stays in
`diagnostics/tool-image-pull-<tool>.txt`. Moving a tool to another release means replacing its
digest in `tool-images.sh` and requalifying the scenarios that start it. The suite is qualified on
amd64 workers.

### Prepared Binding Image

The `binding-endpoints`, `crowded-links`, and `binding-rate-limit-pause` scenarios use a separate prepared test image. It
packages the `nervix_client` wheel and Amazon Linux 2023's Python 3.13 interpreter; it is independent
of the released product image and the Alpine Python image used by the HTTP/WebSocket client. Prepare
it before an experiment:

```bash
just build-chaos-client-image nervix:chaos-client
just chaos run binding-endpoints --image nervix:al2023 --binding-image nervix:chaos-client
just chaos suite smoke --image nervix:al2023 --binding-image nervix:chaos-client
```

Both preparations build the wheel in the Amazon Linux 2023 builder of the product image, from the
same checkout and with its kache: `build-chaos-client-image` a debug wheel for local runs, and the
CI `docker-build-chaos-client` target a release one. A wheel built on the host would need the host's
C library, newer than the image's. Both install it offline, with no dependency downloads, into the
same Amazon Linux 2023 interpreter. Neither preparation changes the released product targets. The
wheel's SHA-256, filename and source revision are stored inside the resulting image. A dirty
checkout declares `-dirty`, as the local product overlay does.

A suite resolves this source-derived tool image once, checks its Python-client kind and source
revision against the product image, and passes its immutable local ID to every selected entry of
these scenarios. A run checks those labels again and imports the installed wheel without a network
before starting nodes; its recorded wheel provenance must name the same revision. The manifest's
`tool_images.binding` retains the requested reference, resolved ID and installed-wheel provenance.
This source-derived image is the exception to the static tool-pin table: the prepared artifact's
immutable identity and matching source revision select it. In CI, the plan resolves its published
reference to one repository digest before shards start. A run builds and installs nothing.

### Fixtures And The WASM Guest

| Fixture | Use |
| --- | --- |
| `fixtures/baseline.plexus` | The graph every scenario installs. It is described in the list below the table |
| `fixtures/generate-baseline.jq` | The records: a run-scoped `event_id`, a `sequence`, the branches `alpha`, `beta` and `gamma` in turn, and content derived from the sequence |
| `fixtures/stateful.plexus`, `fixtures/generate-stateful.jq` | The stateful scenario's graph and its two interleaved branches |
| `fixtures/stateful-inference.plexus` | The stateful scenario's inferencer, its output relay and its emitter, installed after `fixtures/stateful.plexus` |
| `fixtures/stateful-inspection.plexus`, `fixtures/generate-inspection.jq` | The [state inspection](#state-inspection-during-failover) graph, a reorderer and a correlator that hold every row of their own input, installed after the inferencer, and its two batches on two branches |
| `fixtures/onnx/models/running_sum.onnx` | The stateful inferencer's model: it adds its input to the state it carries and scores the sum |
| `fixtures/binding-endpoints.plexus`, `fixtures/generate-endpoints.jq` | The binding client graph and its typed records |
| `fixtures/binding-rate-limit-pause.plexus` | The binding client graph with a `CLIENT PRODUCER` `RATE LIMIT … PAUSE` clause |
| `fixtures/paced.plexus`, `fixtures/generate-paced.jq` | The paced domain's graph and its two interleaved branches |
| `fixtures/graceful-stop.plexus`, `fixtures/generate-graceful-stop.jq` | The [graceful-stop](#graceful-stop) domain's graph and its burst payloads: one JSON array of records per lane and source, on two interleaved branches |
| `fixtures/stopped-intake.plexus`, `fixtures/generate-stopped-intake.jq` | The [stopped-intake](#stopped-intake) domain's graph, whose ingestor route takes tens of milliseconds per record, and its payloads: one JSON array of records per call, on two interleaved branches |
| `fixtures/stopped-rate-limit.plexus` | The [stopped-rate-limit](#stopped-rate-limit) graph and its measured Kafka `SKIP` limit |
| `fixtures/rate-limit-skip.plexus` | The [rate-limit-skip](#rate-limit-skip) graph with a Kafka `SKIP` clause and `ON THROTTLED ERROR` emitter |
| `fixtures/rate-limit-pause.plexus` | The [rate-limit-pause](#rate-limit-pause) graph with a Kafka `ACK PARALLEL` ingestor using counting and measured bytes `PAUSE` clauses |
| `fixtures/stopped-poll.plexus`, `fixtures/generate-stopped-poll.jq` | The [stopped-poll](#stopped-poll) domain's graph, whose ingestor polls one Prometheus query, and the answers its server gives out: eight samples each, on two interleaved branches |
| `fixtures/correlator-comparison.plexus`, `fixtures/generate-correlator-comparison.jq` | The [correlator-comparison](#correlator-comparison) domain's graph and its burst records: orders on two interleaved branches from a source that acknowledges and one without acknowledgements, and one payment for each order with a payment of zero units ahead of every fifth order's |
| `fixtures/correlator-takeover.plexus`, `fixtures/generate-correlator-takeover.jq` | The [correlator-takeover](#correlator-takeover) domain's graph and its burst records on two interleaved branches: orders from a source that acknowledges and one without acknowledgements, orders that nobody pays, and two installments for every other order |
| `fixtures/window-terminal.plexus`, `fixtures/generate-window-terminal.jq` | The [window-terminal](#window-terminal) domain's graph and its burst readings: two interleaved branches per source, an acknowledged and an unacknowledged one, five bursts that leave one uncounted reading in every window between two of them, and a zero-sum first window on each acknowledged branch |
| `fixtures/returning-branch.plexus`, `fixtures/generate-returning-branch.jq` | The [returning-branch](#returning-branch) domain's graph and its records: a window under a parametrizer that holds two branches, and the readings and the touch of three keys, each record naming its step, its key's lifetime and its sequence |
| `fixtures/drained-expiry.plexus`, `fixtures/generate-drained-expiry.jq` | The [drained-expiry](#drained-expiry) domain's graph and its payloads: one JSON array per source with the records of seven lanes, each lane on two interleaved branches of its own, and the state the parked records wait for |
| `fixtures/moved-branch.plexus`, `fixtures/generate-moved-branch.jq` | The [moved-branch](#moved-branch) domain's graph and its records: a materialized relay and a window under a parametrizer with four partitions, and the readings of five branches, four of which a change to eight partitions moves, with the touches that move a branch without giving its window a row |
| `fixtures/full-staging.plexus`, `fixtures/generate-full-staging.jq` | The [full-staging](#full-staging) domain's graph and its records: a materialized relay under a parametrizer with eight partitions, the junction that answers a lookup with the row of its branch, and the rows and lookups of 32 branches |
| `fixtures/replaced-owner.plexus`, `fixtures/generate-replaced-owner.jq` | The graph and the records of the domain that [replaced-owner](#replaced-owner) and [returned-replica](#returned-replica) install: a window under a parametrizer with one partition, and the readings of the branch both owners of the window serve and of the one that starts at the second owner |
| `fixtures/missed-move.plexus`, `fixtures/generate-missed-move.jq` | The [missed-move](#missed-move) domain's graph and its records: a window under a parametrizer with four partitions, and the readings of twelve branches, eight of which a change to eight partitions moves |
| `fixtures/missed-inherited-move.plexus`, `fixtures/generate-missed-inherited-move.jq` | The [missed-inherited-move](#missed-inherited-move) domain's graph and its records: a window under a parametrizer that inherits its partitions from the source's topic, and the readings and notes of twelve branches with the Kafka partition the producer writes each to |
| `fixtures/missed-rows.plexus`, `fixtures/generate-missed-rows.jq` | The [missed-rows](#missed-rows) and [lost-list-owner](#lost-list-owner) domains' graph and records: a materialized relay under a parametrizer that inherits its partitions from the source's topic, two relays that only steer the placement, and the readings of four branches with the Kafka partition the producer writes each to |
| `materialized-rows.jq` | The rows of a `SHOW RELAY ... MATERIALIZED STATE` answer, each with its partition and its branch, as [missed-rows](#missed-rows), [lost-list-owner](#lost-list-owner) and [moved-branch](#moved-branch) read them. A refused read is no answer, and an answer that leaves a row out ends the run |
| `fixtures/restarted-replica.plexus`, `fixtures/generate-restarted-replica.jq` | The [restarted-replica](#restarted-replica) domain's graph and its records: a window and a source whose position the domain keeps, both fed by one topic, and the readings of the branch that runs from the start and of the one that starts once the replica is back |
| `fixtures/blocked-replica.plexus`, `fixtures/generate-blocked-replica.jq` | The [blocked-replica](#blocked-replica) domain's graph and its records: a materialized relay remembering each customer's newest order and a junction recalling it, fed by one topic, with four sequential write steps and a final recall step for branches `alpha` and `beta` |
| `fixtures/stopped-owner.plexus`, `fixtures/generate-stopped-owner.jq` | The [stopped-owner](#stopped-owner) domain's graph and its records: a window and, behind it, two junctions a placement rule keeps on one node, the readings eight branches send in turn while a node stops, and the ones that complete every window afterwards |
| `fixtures/bound-group-stop.plexus`, `fixtures/generate-bound-group-stop.jq` | The [bound-group-stop](#bound-group-stop) domain's graph and its records: a window and, beside it, a hard colocation group whose first junction is bound to the stopped node's zone tag, the readings eight branches send in turn while that node stops, and the ones that complete every window afterwards |
| `fixtures/replaced-state.plexus`, `fixtures/generate-replaced-state.jq` | The [replaced-state](#replaced-state) domain's graph and its records: a window, a deduplicator, an inferencer and a WASM guest under a parametrizer with one partition, and the readings of two branches, which carry one more field while the window's schema has it |
| `fixtures/surviving-copy.plexus`, `fixtures/generate-surviving-copy.jq` | The graph of [surviving-copy](#surviving-copy), [missing-copy](#missing-copy) and [equal-copies](#equal-copies), which the judged domain and its control both install, and its input: a version is one profile for each of two branches, which a materialized relay keeps as the branch's row, and one numbered record, which an emitter delivers |
| `fixtures/replaced-replica.plexus`, `fixtures/generate-replaced-replica.jq` | The [replaced-replica](#replaced-replica) graph, which the judged domain and its control both install, and its numbered readings: a window that adds up three readings of each of two interleaved branches, and an emitter that delivers the results |
| `fixtures/wasm-replica-loss.plexus`, `fixtures/generate-wasm-replica-loss.jq` | The graph of the [wasm-replica-loss](#wasm-replica-loss) and [wasm-reset-owner-loss](#wasm-reset-owner-loss) scenarios and its burst records: an unacknowledged and an acknowledged source that each feed two interleaved branches of one counting WASM guest, and a placement rule that keeps the graph on one server |
| `fixtures/wasm-change-before-failover.plexus` | The graph of [wasm-change-before-failover](#wasm-change-before-failover): the same counting WASM graph as `wasm-replica-loss.plexus` without a colocation group, so the processor is planned as an ungrouped unit |
| `fixtures/held-rows.plexus`, `fixtures/generate-held-rows.jq` | The [held-rows](#held-rows) domain's graph and its burst notifications: a reorderer that holds what an acknowledged Kafka source and one without acknowledgements send it, and one burst per source whose notifications alternate between two branches out of order |
| `fixtures/resumed-owner.plexus`, `fixtures/generate-resumed-owner.jq` | The [resumed-owner](#resumed-owner) domain's graph and its burst orders: a junction whose route fails for every order and whose error arm collects them, and 250 branches in turn from one source without acknowledgements |
| `fixtures/lost-relay-owner.plexus`, `fixtures/generate-lost-relay-owner.jq` | The [lost-relay-owner](#lost-relay-owner) domain's graph and its burst orders: two chained junctions behind an unacknowledged Kafka source feeding a `CAPACITY 1` intermediate relay whose consumer and downstream output relay run on the killed server, plus 32 interleaved orders across two branches |
| `fixtures/stopped-requests.plexus`, `fixtures/generate-stopped-requests.jq` | The [stopped-requests](#stopped-requests) domain's graph, whose endpoint takes about two seconds to decode a request, and the records its clients post one after another |
| `fixtures/stopped-confirmations.plexus`, `fixtures/generate-stopped-confirmations.jq` | The [stopped-confirmations](#stopped-confirmations) domain's graph and its burst records: a Kafka source that waits for acknowledgements, one relay, and an emitter that holds its records until a `STOP` flushes them |
| `fixtures/stopped-retry.plexus`, `fixtures/generate-stopped-retry.jq`, `retry-destination.py` | The [stopped-retry](#stopped-retry) domain's graph, its burst records, and its external HTTP destination server: an acknowledged Kafka source, one relay, and an HTTP emitter retrying behind a 503 destination that recovers during `STOP` teardown |
| `fixtures/relocated-chain.plexus`, `fixtures/generate-relocated-chain.jq` | The [relocated-chain](#relocated-chain) domain's graph and its burst readings: a collecting junction that feeds a window from an acknowledged and an unacknowledged source, a second window with an unacknowledged source of its own, and six interleaved branches per source |
| `fixtures/relay-holds.plexus`, `fixtures/generate-relay-holds.jq` | The [relay-holds](#relay-holds) domain's graph and its burst records: a relay with eight partitions and room for one batch in each, fed by an acknowledged and an unacknowledged source, a deduplicator with a slow emitter behind it, and a second emitter that publishes what it reads from the relay itself |
| `fixtures/moved-timers.plexus`, `fixtures/generate-moved-timers.jq` | The [moved-timers](#moved-timers) domain's graph and its readings: a window three seconds wide behind a source without acknowledgements, and payloads that each hold the three readings of a branch of their own |
| `fixtures/claimed-timers.plexus`, `fixtures/generate-claimed-timers.jq` | The [claimed-timers](#claimed-timers) domain's graph and its readings: a 28-second tumbling window over a 4-partition parametrizer grown to 8 partitions, with 60 claimed moving branches, 12 silent moving branches, and 12 silent staying branches |
| `fixtures/stopped-timers.plexus`, `fixtures/generate-stopped-timers.jq` | The [stopped-timers](#stopped-timers) domain's graph and its readings: a window twelve seconds wide feeding a slow-flushing junction behind a source without acknowledgements, and bursts of twelve payloads that each hold the three readings of a branch of their own |
| `fixtures/unplaced-reader.plexus`, `fixtures/generate-unplaced-reader.jq` | The [unplaced-reader](#unplaced-reader) domain's graph and its records: acknowledged and unacknowledged Kafka sources feeding one relay whose emitter becomes unplaced when surviving nodes are cordoned and its owner stops |
| `fixtures/prometheus-exposition.plexus`, `fixtures/generate-prometheus-exposition.jq`, `prometheus_exposition_scraper.py`, `verify_prometheus_exposition.py` | The [prometheus-exposition](#prometheus-exposition) domain's graph, its Kafka rows, its 250 ms multi-node HTTP exposition scraper, and its strict verdict over scrape ledgers and negative outcomes |
| `fixtures/moved-relay-order.plexus`, `moved-relay-order-target.py` | The [moved-relay-order](#moved-relay-order) domain's graph and external HTTP target: a Kafka ingestor on node 2, an unpartitioned `CAPACITY 1` relay moving from node 1 to node 2, and a `MAX REQUESTS 1` HTTP emitter on node 3 whose target holds the first request open and then drains paced while the next owner's bursts arrive |
| `fixtures/observed-handoff.plexus`, `fixtures/generate-observed-handoff.jq` | The [observed-handoff](#observed-handoff) domain's graph and its burst records: a Kafka reader with one instance for each of its topic's 32 partitions, and one record for every partition in each burst |
| `fixtures/moved-partition.plexus`, `fixtures/generate-moved-partition.jq` | The [moved-partition](#moved-partition) domain's graph and its payments: a deduplicator behind an acknowledged and an unacknowledged source, and one payment for each new customer, every customer a branch of its own |
| `fixtures/moved-rows.plexus`, `fixtures/generate-moved-rows.jq` | The [moved-rows](#moved-rows) domain's graph and its orders: a materialized relay that remembers the first order of every customer, a junction that names each second order after it, and a first and a second order for each customer, every customer a branch of its own |
| `fixtures/interrupted-copy.plexus`, `fixtures/generate-interrupted-copy.jq` | The [interrupted-copy](#interrupted-copy) domain's graph and its payments: an acknowledged source, a deduplicator that remembers each payment by a key of 8 KiB, and an emitter, none of them with branches |
| `fixtures/stale-claim.plexus`, `fixtures/generate-stale-claim.jq` | The [stale-claim](#stale-claim) domain's graph and its payments: an acknowledged source, a partitioned deduplicator that remembers each payment of branch `beta` by a key of 8 KiB, and an emitter |
| `fixtures/interrupted-takeover.plexus`, `fixtures/generate-interrupted-copy.jq` | The [interrupted-takeover](#interrupted-takeover) domain's graph and its payments: an acknowledged source, a deduplicator that remembers each payment by a key of 8 KiB, and an emitter, none of them with branches |
| `fixtures/long-catalog.plexus`, `fixtures/generate-long-catalog.jq` | The [long-catalog](#long-catalog) domain's graph and its payments: an acknowledged source, a deduplicator with 64 customer branches whose keys are padded to 4,096 bytes so their catalog spans five pages, and an emitter |
| `fixtures/paused-subscriber.plexus`, `fixtures/generate-paused-subscriber.jq` | The [paused-subscriber](#paused-subscriber) domain's graph, a Kafka reader, the relay a client follows and an emitter of the same records, and its numbered records |
| `fixtures/traded-keys.plexus`, `fixtures/generate-traded-keys.jq` | The graph and the burst readings of [traded-keys](#traded-keys) and [new-keys](#new-keys): a window over two readings of each customer under a parametrizer of four partitions, an emitter that delivers each reading to the topic partition numbered like the parametrizer partition its key lies in, and 192 customers for each source whose keys take every way between four and six partitions and lie evenly in twelve, a quarter of them early and the others late |
| `fixtures/late-switch.plexus`, `fixtures/generate-late-switch.jq` | The graph and payments of [late-switch](#late-switch): an HTTP endpoint ingestor (`MODE NO ACK`, `ON QUIESCE BUFFER`) feeding a deduplicator under a parametrizer of four partitions and a Kafka emitter, with unique 1-based payment sequences per customer sent during the late switch and then repeated to verify that no branch was forgotten |
| `fixtures/failed-swap.plexus`, `verify-failed-swap.jq` | The graph and verdict of [failed-swap](#failed-swap): an HTTP endpoint ingestor (`MODE NO ACK`, `ON QUIESCE BUFFER`) feeding a 3-message window processor under a parametrizer shrunk from eight partitions to four and a `DETACHED` Kafka emitter, verifying that every moving branch completes its window after the claimant server's first swap fails and retries |
| `fixtures/grown-topic.plexus`, `fixtures/generate-grown-topic.jq`, `fixtures/generate-twice-grown-topic.jq` | The [grown-topic](#grown-topic) and [twice-grown-topic](#twice-grown-topic) domains' graph and orders: a parametrizer whose partitions follow a Kafka topic, a junction where a short order waits and a long one passes, a deduplicator that remembers every order of each customer, a row for each customer, and placed rounds of orders from 64 customers across one or two topic growths |
| `fixtures/grown-topic-timers.plexus`, `fixtures/generate-grown-topic-timers.jq` | The [grown-topic-timers](#grown-topic-timers) domain's graph and its orders: a parametrizer whose partitions follow a Kafka topic, a junction holding short orders back, a 30-second window processor, a downstream deduplicator, and two rounds of orders from 64 customers |
| `fixtures/grown-timers.plexus`, `fixtures/generate-grown-timers.jq` | The [grown-timers](#grown-timers) domain's graph and its orders: a parametrizer whose partitions follow a Kafka topic, a first deduplicator and a 40-second time window whose closing total passes a second deduplicator and writes a materialized row, and two rounds of orders from 64 customers (one before growth and one after the windows close) |
| `fixtures/generate-restarted-partition.jq`, `verify-restarted-partition.jq`, `restarted-partition-scenario.sh` | The [restarted-partition](#restarted-partition) scenario: reuses `fixtures/grown-topic.plexus` on domain `chaos_restarted_partition` with 64 customers and 4 quiet anchors across a topic growth, a rolling restart of every node, older orders in the former partitions, repeated orders in the new partitions, and transition retirement |
| `fixtures/reset-moving-keys.plexus` | The graph of [reset-moving-keys](#reset-moving-keys): a WASM processor that counts the readings of each customer under a parametrizer of four partitions, fed by an acknowledged and an unacknowledged Kafka source, and a relay beside it for greetings of the same customers |
| `fixtures/backup-moving-keys.plexus`, `fixtures/generate-backup-moving-keys.jq` | The [backup-moving-keys](#backup-moving-keys) domain's graph and its orders: a materialized relay that remembers the first order of each of 1,536 customers and a deduplicator that remembers every order of the 256 watched ones, under a parametrizer of four partitions, and three rounds of orders, of which the second repeats the first orders of the watched customers |
| `fixtures/state-defaults.plexus`, `state-defaults-expected.jq` | The [state-defaults](#state-defaults) domain's graph, whose two junctions take the defaults of a materialized state no record reaches, and the two results each accepted reading must make |
| `fixtures/slow-replica.plexus`, `slow-replica-expected.jq` | The [slow-replica](#slow-replica) domain's graph with the rules that place it and its one replica, and the result each accepted record must make. The records are those of `fixtures/generate-stateful.jq` |
| `fixtures/kept-records.plexus`, `fixtures/generate-kept-records.jq`, `fixtures/mosquitto.conf` | The [kept-records](#kept-records) domain's graph, whose ingestor reads an MQTT topic in a session that persists, its records on two branches in turn, and the configuration of its MQTT broker, which holds whatever a missing subscriber has not taken |
| `fixtures/crowded-relays.plexus`, `fixtures/generate-crowded-relays.jq` | The [crowded-relays](#crowded-relays) domain's graph and its burst records: sixteen relays that two Kafka sources write to and one emitter reads, and eight records of each source for every relay |
| `fixtures/many-rows.plexus`, `fixtures/generate-many-rows.jq` | The [many-rows](#many-rows) domain's graph and its burst records: three paths that each lead from a Kafka source over a relay on another node to an emitter, and 800,000, 260,000 and 16,000 small records for the three sources, a thousand in one Kafka message. The codec of the last source makes a list of 128 numbers of each |
| `fixtures/crowded-links.plexus` | The [crowded-links](#crowded-links) domain's graph: four paths that each lead from a client ingestor over a relay to a client emitter, and the crowd, six more client ingestors whose relays one client emitter reads |
| `fixtures/crowded-sender.plexus`, `fixtures/generate-crowded-sender.jq` | The [crowded-sender](#crowded-sender) domain's graph and its burst records: sixteen relays, eight that an acknowledged Kafka source writes to and eight that a source without acknowledgements writes to, one emitter that reads them all, and 600 records of 16,000 characters for every relay, in Kafka messages of 40 records each |
| `fixtures/hostname-handover.plexus`, `fixtures/generate-hostname-handover.jq` | The graph each [hostname-handover](#hostname-handover) domain installs with its own hostnames, path, node and output topic, and the records of one client, which take turns over its routes and each name the node, the hostname and the path they are posted to |
| `fixtures/wasm/processors/branch-counter.wat` | The prebuilt WASM guest of the stateful, [wasm-replica-loss](#wasm-replica-loss), [wasm-reset-owner-loss](#wasm-reset-owner-loss) and [wasm-change-before-failover](#wasm-change-before-failover) scenarios, in WebAssembly text |
| `fixtures/wasm/processors/row-holder.wat` | The [slow-replica](#slow-replica) scenario's prebuilt WASM guest, in WebAssembly text |
| `fixtures/restore-state.plexus` | The restore scenarios' padded guest: a Kafka ingestor with domain-owned offsets and a detached, parametrized WASM processor |
| `fixtures/wasm/padded-state-wat.sh` | Writes the padded guest in WebAssembly text for a save size: each branch saves exactly that many pseudo-random bytes, restores only a save of that size, and emits nothing |
| `fixtures/mixed-burst-loss-leader-peer.json` | An explicit one-step mixed-instability plan the soak suite runs |

The baseline graph has three parts:

- the Kafka ingestor `chaos_ingestor`, which reads `chaos_input` with
  `OFFSET BY CONSUMER GROUP 'chaos_baseline' START AT EARLIEST`, `MODE ACK SEQUENTIAL` and
  `ACK TIMEOUT 30s`
- the relay `chaos_records`, parametrized by `chaos_branch` with `TTL 5m MAX BRANCHES 16 EVICT LRU`
- the attached Kafka emitter `chaos_emitter`, which writes `chaos_output` with
  `MODE ACK PARALLEL MAX 16`

The packaged server loads a guest's WebAssembly text directly, so a run needs no guest toolchain.
The run uploads exactly its scenario's file with the packaged CLI's `UPLOAD RESOURCE` and records its
SHA-256 and size under `fixtures.wasm`. `just chaos-wasm-fixture` regenerates both modules from the
current guest ABI. The `nervix-wasm` package's `chaos_branch_counter` and `chaos_row_holder` tests,
part of `just test` and run alone by `just test-chaos-wasm-fixture`, fail while a checked-in module
differs from what its generator writes. The same tests drive the modules through the host. They prove
the counter's per-branch counts and its restore from saved state. They prove that the row holder
decides nothing in the callback that hands it a row, and lets each row go once, in order, in its
timeout callback or when it is flushed.

The inferencer's model is a checked-in ONNX file, written by `scripts/train_simple_onnx.py`. The
run uploads exactly that file as resource `chaos_running_model` and records its SHA-256 and size
under `fixtures.onnx`. `scripts/tests/test_train_simple_onnx.py`, part of `just test-docs`, fails
while the checked-in model differs from what the generator writes.

### Building Nothing

A run compiles nothing:

- the controller is shell and jq
- every Nervix process is the packaged image
- every tool is a pinned image
- the graphs are Plexus text
- the guest is WebAssembly text
- the model is a checked-in ONNX file

CI holds this to the letter. The job that runs a shard removes every Rust toolchain directory from
the `PATH` the suite runs with. The job fails if `cargo`, `rustc` or `rustup` is still reachable.

## Host Requirements

A run needs a Linux Docker host with the following.

- **Run tools.** Bash; Docker Engine with the Compose plugin; OpenSSL; a `timeout` that takes
  `--foreground` and `--kill-after`; `awk`, `sed`, `grep`, `sort`, `wc` and `date`. A run refuses
  to start without them, as a setup error. The runner's shared wait, `wait_for`, ends a run the same
  way when its condition calls any other program the host does not have, and names the program.
  Without that, the wait would time out and the run would report a product that never did what the
  condition looks for.
- **jq 1.8 or later.** The verifiers use jq 1.8's grammar, which jq 1.7 refuses to compile.
- **Prepared metric parser for `--connector-metrics`.** `just prepare-chaos-metrics` installs the
  hash-pinned official Prometheus Python client into `target/chaos-metrics` before execution.
  The selected run checks its verifier controls within 60 seconds before starting the cluster.
  `just chaos run`, `just chaos replay`, a suite run and `just chaos self-test` stop at once with a
  setup error that names an older jq. Listing, planning, reporting and cleaning up a suite work with
  jq 1.7.
- **Suite tools.** A suite also needs `setsid` from util-linux and a `tee` that takes `-p`, as GNU
  coreutils' does. Suite cleanup reads process state from `/proc` and `ps`.
- **The local Docker socket.** `/var/run/docker.sock` must exist. Every scenario except
  `baseline`, `backup`, `backup-cycles`, `restore-fresh-cluster`, `restore-volume`,
  `stopped-intake`, `stopped-rate-limit`, `rate-limit-skip`, `rate-limit-pause`, `stopped-poll`, `alteration-handover`, `key-failures`,
  `correlator-comparison`, `window-result`, `paused-endpoint`, `stopped-requests`,
  `kept-connections`, `crowded-relays`, `many-rows`, `crowded-links`, `parameter-live`,
  `acknowledgements`, `inferencer-errors`, `state-defaults`, `slow-replica` and `credential-renewal`
  mounts it into Pumba's container, after checking Pumba's version and its access with a dry run.
- **Network fault support.** The partition, degraded-link, former-owner, backup-fault,
  restore-fault, graceful-stop, relocated-chain, stopped-owner, bound-group-stop, stopped-confirmations, stopped-retry,
  observed-handoff, moved-partition, moved-rows, interrupted-copy, stale-claim,
  interrupted-takeover, missed-move, missed-inherited-move, missed-rows, lost-list-owner, hostname-handover, kept-records and
  crowded-sender scenarios, the `owner-partition` and `voter-partition` faults and mixed instability
  need a kernel that offers the `prio`, `sfq` and `netem` queueing disciplines and `iptables` inside
  container network namespaces. Each run proves this on the worker before it starts; see [Network
  Preflight](#network-preflight).
  - GitHub-hosted `ubuntu-24.04` workers qualify once the job has loaded `sch_prio`, `sch_sfq` and
    `sch_netem`. The repository's CI shards run on them, and their job loads those modules before it
    pulls the image and stops the shard there when the kernel cannot provide one.
  - A [drained-expiry](#drained-expiry) run needs the same support and proves it the same way.
- **Storage fault support.** The [iceberg-commit-drop](#iceberg-commit-drop) scenario keeps each
  node's temporary files on a filesystem of its own, and the [slow-replica](#slow-replica) scenario
  each node's node database. The filesystem is an ext4 image in the run directory that a
  privileged container mounts through a loop device. It needs loop devices, privileged containers
  and shared mount propagation on the filesystem that holds the run directory, so the mount appears
  on the host and in the node that binds it. Each run proves the stall on the worker before it
  creates a node; see [Storage Faults](#storage-faults).

A host may run several runs and suites at once. Each run owns its Compose project, network, volumes
and labels, and runs share nothing but the Docker daemon and the host's capacity. Concurrent runs
slow each other down, which the budgets allow for; see [Budgets And Timing](#budgets-and-timing).

## Deployment

Each run deploys its own Compose project, `nervix-chaos-<run>`, from `compose.yaml`, with the cluster
ID `chaos-<run>`.

### Network And Addresses

`select-subnet.sh` chooses a `10.213.N.0/24` network that overlaps no existing Docker network or
host route. Nodes take the fixed addresses `.11`, `.12` and `.13`, so a peer-side partition rule
keeps matching a node across its restart. Every other container draws its address from the upper
half of the range. The manifest records the subnet, the dynamic range and the node addresses.

Docker answers a container that asks for the name of a running one, and asks the name servers of the
host for any other name. What a node hears about a stopped peer therefore depends on the host. A
[moved-branch](#moved-branch) run that crashes all three nodes deploys a name server of its own at
`.10`, which its nodes reach through Docker in place of the host's. It always knows `nervix-1` and
`nervix-2`. Every other name does not exist, and its answer carries the record of the public DNS root,
which allows a resolver to keep it for a day. So `nervix-3` has an address exactly while its container
runs. The nodes take no search list from the host either. The run goes on only when the server answers
so. The manifest records its address as `network.name_server_address`, and its log, which holds every
question, who asked it and the answer, is captured with the logs of the other services.

### Services

| Service | Image | Role |
| --- | --- | --- |
| `broker` | Kafka | One KRaft broker and controller, with automatic topic creation disabled. The run creates every topic explicitly, with one partition and replication factor 1 |
| `nervix-1` | Nervix | The bootstrap node, the only one given the default user's password |
| `nervix-2`, `nervix-3` | Nervix | The other voters of a three-node run, joining through `nervix-1` |
| `admin` | Nervix | A run-owned container that executes a fresh packaged `nervix-cli` for each command against a node's session route; uploads with their own file mounts use disposable containers |
| `broker-admin` | Kafka | Disposable topic and consumer-group administration |
| `kcat` | kcat | Disposable producers and topic readers |
| `probe` | Alpine | A run-owned container that executes fresh listener, readiness and metrics probes; fault-specific probes may use disposable containers |
| `load`, `state-load`, `paced-load`, `life-load`, `subscribed-load` | kcat | The continuous loads |
| `endpoint-binding` | Prepared Python binding image | The [binding endpoints](#binding-endpoints) scenario's package client |
| `crowded-links-client` | Prepared Python binding image | The [crowded-links](#crowded-links) scenario's client |
| `endpoint-load`, `endpoint-websocket` | Python | The [endpoints](#endpoints) scenario's HTTP and WebSocket clients |
| `paused-endpoint-load`, `stopped-requests-load`, `hostname-handover-held-load`, `hostname-handover-connected-load`, `kept-connections-load` | Python | The clients of the [paused-endpoint](#paused-endpoint), [stopped-requests](#stopped-requests), [hostname-handover](#hostname-handover) and [kept-connections](#kept-connections) scenarios |
| `prometheus` | Python | The [stopped-poll](#stopped-poll) scenario's Prometheus server |
| `mqtt` | Eclipse Mosquitto | The [kept-records](#kept-records) scenario's MQTT broker |
| `kept-records-load`, `kept-records-observer` | Eclipse Mosquitto | The same scenario's load, and the subscriber that writes down each record as it reaches the broker |
| `tls-probe` | Python | The three-node [leader crash](#crash-scenarios)'s disposable TLS probes of the web console's HTTPS listeners |
| `postgres` | PostgreSQL | The [lifetimes](#lifetimes) scenario's database, with its data on a tmpfs |
| `observer` | Alpine | The independent listener observer |
| `name-server` | CoreDNS | The [name server](#network-and-addresses) that the nodes of a [moved-branch](#moved-branch) run ask when it crashes all three |
| `volume-holder` | Alpine | The [database-failure](#database-failure) scenario's holder of the tmpfs volume it isolates one of `nervix-3`'s databases on: it keeps the volume mounted while the node exits and restarts, and the run fills and empties the volume through it |
| `clock-observer` | Nervix | One domain-clock observer per node |
| `events-observer` | Nervix | One [error-event observer](#error-events) per node |
| `object-store` | RustFS | The [iceberg-commit-drop](#iceberg-commit-drop) scenario's S3 object store, which holds its Iceberg table's data and metadata files |
| `object-store-init` | AWS CLI | Creates that object store's bucket once it answers, then exits |
| `catalog` | Iceberg REST catalog fixture | The same scenario's Iceberg REST catalog, which writes the table's metadata to the object store |
| `iceberg-catalog-client` | Python | Disposable catalog requests: readiness, the table the run provisions and its current snapshot |
| `iceberg-commit-drop-load` | Python | The same scenario's posts, each record posted once |
| `snowflake-engine` | Fakesnow | The [snowflake-appends](#snowflake-appends) scenario's Snowflake SQL API service, which keeps its tables |
| `snowflake` | Python | The HTTPS front before that service, which the nodes connect to |
| `snowflake-tables` | Python | Disposable requests to the service and its front: readiness, the tables the run creates and the rows they hold |
| `snowflake-appends-load` | Python | The same scenario's posts, each record posted once |
| `google-identity` | Python | The [bigquery-renewal](#bigquery-renewal) scenario's metadata server and IAM service, under Google's host names |
| `google-bigquery` | nginx | The front of the same scenario's BigQuery service, under BigQuery's host names |
| `bigquery-tables` | Python | Disposable requests to that service: readiness, the tables the run creates and the rows they hold |
| `bigquery-streams` | grpcurl | Disposable requests to that service, each of which opens the default stream of one table |
| `relay-subscriber` | Nervix | The [paused-subscriber](#paused-subscriber) scenario's client, which follows one relay through the node the run freezes |

The shared `admin` and `probe` containers start with the broker and end in the run's labeled
cleanup. They hold no client sessions between commands. Every CLI and probe process has closed
standard input and runs without a TTY under the existing per-call and whole-run bounds. A failed
helper or request fails its observation; it does not cause a replacement helper to start. This
avoids paying container creation and attachment costs for every read without changing endpoints,
readiness assertions, control commands, delivery ledgers or product deadlines. The independent
listener observer remains a separate process and container.
The helper also applies that request's remaining bound inside the container, with a five-second
kill reserve, so ending a Docker client cannot leave an unbounded client process in a reused helper.
Without a TTY, Docker carries a request's stdout and stderr as two streams and keeps no order
between them. A CLI read whose typed answer the run parses therefore keeps the two apart, as `.txt`
and `.stderr`, and parses stdout alone, so a report on stderr cannot land inside the answer. The
request still fails when either stream reports an error.

### BigQuery Fixture

Packaged-image runs that need a BigQuery service can source `scripts/chaos/fixtures/bigquery.sh`,
call `prepare_bigquery_fixture` with the run's artifact directory, and add
`scripts/chaos/compose.bigquery.yaml` with the `bigquery` profile. The helper reads the same image
pins as the [Rust test dependency](./integration-test-lifecycle.md#bigquery) and creates a disposable
authority for the proxy. The Compose file starts the emulator with the same database settings as
that dependency. The proxy presents a certificate for `bigquery` and `127.0.0.1`. Nodes on
the run network use `https://bigquery:9050` for REST and `https://bigquery:9060` for Storage Write.
The authority also signs `google.pem`, a certificate for Google's own host names, with which a
[bigquery-renewal](#bigquery-renewal) run answers nodes that sign in to BigQuery.
Host probes get the loopback ports from Compose and use `bigquery-tls/ca.pem` to verify the proxy.
Only the proxy and the run's own clients can reach the emulator on its private network.

The scenario provisions and removes its own datasets in `nervix-test`. Its setup checks an
authenticated datasets read, `SELECT 1`, and `GetWriteStream` for the prepared table before appending
to `_default`. BigQuery always has that stream, but the emulator has it only after somebody asked for
it. Until then it refuses every append to the table with `UNKNOWN`, and one such append keeps it from
ever answering the request for the stream. The `bigquery-streams` service makes that request for a
scenario, which names the stream on the service's standard input. `fixtures/bigquery-streams.proto`
holds the fields of the call.

The fixture self-test validates the rendered images, network and port bindings, and certificate names
with `bash scripts/chaos/tests/bigquery-fixture-self-test.sh`.

### Elasticsearch Fixture

Packaged-image runs that need an Elasticsearch service can source
`scripts/chaos/fixtures/elasticsearch.sh`, call `prepare_elasticsearch_fixture` with the run's
artifact directory, and add `scripts/chaos/compose.elasticsearch.yaml` with the `elasticsearch`
profile. The helper reads the same image pin as the
[Rust test dependency](./integration-test-lifecycle.md#elasticsearch), generates a synthetic
bootstrap password in a mounted file, and creates a disposable certificate authority and server
certificate valid for `elasticsearch`, `localhost`, and `127.0.0.1`. The container runs single-node
Elasticsearch `9.6.0` with its built-in Basic license, a 1 GiB memory limit (`-Xms512m -Xmx512m`),
machine learning and GeoIP downloading disabled, and HTTP TLS and security enabled. Nodes on the
run network use `https://elasticsearch:9200` and trust `elasticsearch-tls/ca.pem`. Host probes get
the dynamic `127.0.0.1` loopback port for `9200` from Compose; transport port `9300` is not
published. The fixture self-test validates the rendered image, settings, memory limit, network and
port bindings, and certificate names with
`bash scripts/chaos/tests/elasticsearch-fixture-self-test.sh`.

### Elasticsearch credential rotation

```bash
just chaos run elasticsearch-rotation --image IMAGE
```

On three nodes, this scenario posts readings once through a Nervix HTTP endpoint. The caller
receives its acknowledgement when Elasticsearch confirms the corresponding write. While the
caller keeps posting, the run binds the writer to a new bearer token, revokes the first one,
moves the emitter to another node, and drains that node. It checks that the emitter is ready
and that deliveries advance after each change.

An independent read-only key reads the index after the graph stops. Elasticsearch assigns the
document IDs, so a replay leaves an extra copy. The verdict compares every stored reading to
the acknowledged posts, including values and count. The `elasticsearch-rotation/` directory
holds the command answers, post ledger, readback and verdict. The run removes the issuer's
bootstrap password, both tokens, the reader key and the fixture's private TLS key. It checks
the retained evidence for generated credentials. The fixture self-test exercises the verdict
with a duplicate and a missing reading and confirms that the evidence check catches a leaked token.

### Node Settings

Every node listens for:

- sessions on 47391
- the web console on 47420
- observability on 9090
- the interconnect on 47395, with the run's TLS material

A three-node `leader-crash` run also serves the web console over HTTPS on 47421, with the node's run
certificate, for its [outward TLS observations](#crash-scenarios).

Each node also has these container settings:

- `init: true`
- `restart: "no"`: no automatic restart, so every restart is the controller's own explicit
  `docker start`
- `stop_grace_period: 720s`: the node's ten-minute default shutdown timeout and two more minutes for
  its save and teardown, so Docker does not kill a node partway through a normal shutdown
- the `local` log driver, with two files of 2 MiB
- one named volume at `/var/lib/nervix`; a [database-failure](#database-failure) run also mounts
  `nervix-3`'s database directory and the databases inside it on volumes of their own
- `RUST_LOG=nervix=info`

The scenarios change only ordinary settings, and they read the deployed values back from Docker
inspection where a verdict depends on them:

| Setting | Default deployment | Changed for |
| --- | --- | --- |
| Raft heartbeat, and the election window derived from it | 250 ms, so 1.5 to 3 seconds | 1.5 seconds, so 9 to 18 seconds, for `pause-resume`, `replaced-owner`, `returned-replica`, `interrupted-copy`, `stale-claim`, `interrupted-takeover`, `resumed-owner`, `--fault owner-pause` and other `--fault voter-pause` deployments outside `domain-time`; 1 second for the one refused process of `prerequisite-refusal` |
| Node unavailability timeout | 10 seconds | 15 seconds for `pause-resume`, `replaced-owner`, `returned-replica`, `interrupted-copy`, `stale-claim`, `interrupted-takeover`, `resumed-owner`, `--fault owner-pause` and `--fault voter-pause`; 30 seconds for `paused-subscriber`, and for `relocate-leader-loss`, whose one-second delay of the destination's answers then stays inside the probe timeout, a tenth of it; 2 minutes for `moved-branch --fault holder-crash`, and for `surviving-copy` and `replaced-replica`, which lower it to 10 seconds before a node is to be recorded lost; 10 minutes for `restarted-replica`, which lowers it to 10 seconds before it loses the owner |
| Raft snapshot entry threshold, covered log entries retained | 10,000; 1,000 | 64; 16 for `stale-follower` |
| State snapshot interval, replica count | 30 seconds; 0 | 1 second, and on three nodes one replica, for `stateful`, `database-failure` and `lifetimes`; 1 second and one replica for `wasm-replica-loss`, `wasm-reset-owner-loss`, `wasm-change-before-failover`, `interrupted-copy`, `stale-claim` and `interrupted-takeover`; 1 second for `returning-branch`, `moved-branch` and `full-staging`, and one replica for `moved-branch` with `--fault claimant-loss` or `--fault row-claimant-loss`; 1 second and one replica for `replaced-state` and `restarted-replica`; 1 second and two replicas for `blocked-replica`; 1 hour and one replica for `replaced-owner`, `returned-replica` and `long-catalog`; 2 minutes for `missed-move`; 1 second and two replicas for `surviving-copy`, `missing-copy` and `equal-copies`; 1 second and one replica for `replaced-replica`; one replica for `restore-fault`, `restore-volume`, `relay-holds`, `stopped-owner` and `bound-group-stop` |
| Shutdown timeout | The option's default, 10 minutes | 30 seconds for `stopped-owner` and `bound-group-stop` |
| Forced recovery budget (`OWNERSHIP_FORCED_RECOVERY_BUDGET`) | 5 seconds | 90 seconds for `interrupted-takeover` |
| Branch expiration scan | The option's default, 30 seconds | 1 hour for `replaced-owner`, `returned-replica`, `missed-move` and `long-catalog` |
| Rows that close an ingest group | 1,024 | 16 for `relay-holds` |
| State replica catch-up pages per pass | 64 | 1 for `long-catalog` |
| Log filter, `RUST_LOG` | `nervix=info` | Also `debug` for the module that hears the replicas' answers, for `restarted-replica`; only `warn` for the module that publishes schedule revisions, for `stopped-owner` |
| Command retry validity | 15 minutes | 3 minutes for `restore-fault --fault reclamation-owner-crash` |
| Interconnect relay receive bound | The executor's encoded relay limit | 8,192 bytes, node by node, for `capability-roll` |
| Snapshot staging area | The smaller of 128 GiB and the temporary volume | 6 MiB for `full-staging` |
| Node memory | What the node detects | 1 GiB, on node-2 for `acknowledgements` |
| Memory limit of the node's container | None | 4 GiB on every node, for `capability-roll` |
| Data, the limit on what a node's graphs hold | 56% of the node's memory | 1 MiB on the ingestors' node for `lifetimes --fill-data` (with 64 KiB WebSocket frame/message bounds seeded on node-1); 64 MiB (with 11 MiB encoded, 11 MiB decoded, 5 MiB scratch relay bounds, 4 MiB HTTP body, 64 KiB HTTP/1 buffer, and 4 MiB WebSocket frame/message bounds on node-1) on node-3 for `crowded-relays` and `many-rows` and on node-2 and node-3 for `crowded-sender`; 8 MiB (with 1536 KiB encoded, 1536 KiB decoded, 768 KiB scratch relay bounds, 1 MiB HTTP body, 32 KiB HTTP/1 buffer, and 1 MiB WebSocket frame/message bounds on node-1) on node-3 for `crowded-links` |

The nodes of a [drained-expiry](#drained-expiry) run scan for expired branches every second, so the
moment a branch expires tells when its `TTL` began.

The [node-settings](#node-setting-changes) scenarios, a lifetimes run with [a full
node](#a-full-node), and the small-Data soak scenarios (`crowded-relays`, `many-rows`,
`crowded-sender`, `crowded-links`) add `compose.node-settings.yaml`, which starts every node through
`node-launch.sh` so the controller can choose the settings of each node's next process. A setting
chosen that way is not in Docker inspection: those runs read what each process runs from its own
public description or its metrics, and from the line the launcher logs for every setting it applies.

### Interconnect TLS

Each run generates its own certificate authority, RSA 2048 and valid for two days. A subject
attribute holds at most 64 characters while a run ID may have 96, so the authority's subject names
a digest of the run ID. Each node certificate names the node's host name and its
`nervix://cluster/<cluster>/node/<node>` identity, and a three-node `leader-crash` run also presents
it on the web console's HTTPS listener. The private keys exist only in the run directory.
The run removes them when it ends, and suite cleanup removes those of any run whose exit trap never
ran.

### Labels And Ownership

Every container, network and volume a run owns carries `io.nervix.chaos.run=<run-id>`. The parts
of a [verifier self-check](#the-verifier-self-check) label theirs with run IDs of their own, which
the check records for its controller.
`io.nervix.chaos.role` names each container's role, such as `node`, `broker`, `admin`, `load`,
`observer`, `destination`, `fault` or `deadlock-report`, and node containers also carry
`io.nervix.chaos.target=true`. The run label serves three purposes:

- Pumba's exact target selector
- the authority of cleanup
- the filter of the live event subscriber

## Commands

| Command | Does |
| --- | --- |
| `just chaos list` | Lists the scenarios with their topologies, cases, profiles and faults |
| `just chaos run SCENARIO --image IMAGE [OPTIONS]` | Runs one scenario. `--help` after the scenario prints its options |
| `just chaos replay RUN_DIRECTORY [--artifacts DIR] [--run-id ID] [--timeout SECONDS] [--verifier-self-check RECORD] [--keep]` | Replays a recorded mixed-instability run |
| `just chaos suite list` | Lists the suites, their shards, and each entry's command and budget |
| `just chaos suite SUITE --image IMAGE [--image-kind KIND] [--image-revision REVISION] [--shard N] [--entry ID]... [--artifacts DIR] [--suite-id ID]` | Runs a catalogued suite, one shard of it, or named entries |
| `just chaos suite shards SUITE` | Prints the suite's CI matrix as JSON: each shard's entries with its execution, preparation, step and job budgets |
| `just chaos suite cleanup [--wait SECONDS] SUITE_DIRECTORY` | Ends what a suite left behind |
| `just chaos suite report [--expect-shards N] SUITE_JSON...` | Renders one summary of several shards' records, and fails unless every one passed |
| `just chaos cleanup --run-id RUN_ID [--evidence DIR]` | Removes one run's labeled resources, first capturing them into `DIR` |
| `just chaos self-test` | Runs every verifier, pinned-image and Compose contract check, then the real network-fault refusal controls |
| `just chaos help` | Prints the command summary |

`just chaos run` takes these options. A scenario refuses, as a setup error, any option it does not
take. Besides the scenarios the table names for it, [held-rows](#held-rows),
[resumed-owner](#resumed-owner) and [lost-relay-owner](#lost-relay-owner) take `--expect-failure`
with the symptoms their verdicts name.

| Option | Applies to | Range and default |
| --- | --- | --- |
| `--image IMAGE` | Every scenario | Required |
| `--nodes 1\|3` | Every scenario. The scenarios whose [catalog](#scenario-catalog) row names one node accept `--nodes 1` | Default 3 |
| `--binding-image IMAGE` | Required by `binding-endpoints`, `crowded-links`, and `binding-rate-limit-pause`. On a suite, applies to the entries of these scenarios only | Already prepared image of the product source revision |
| `--records N` | Every scenario | 1 to 1,000; mixed instability 1 to 20,000. Defaults are in the [catalog](#scenario-catalog) |
| `--timeout SECONDS` | Every scenario | 120 to 3,600; mixed instability from its duration plus 600 through 21,600. Defaults are in the catalog |
| `--artifacts DIR` | Every scenario | Default `target/chaos` |
| `--run-id ID` | Every scenario | 1 to 96 letters, digits, dots, underscores or hyphens, starting with a letter or digit. Generated when omitted. A run ID whose directory already exists is refused |
| `--verifier-self-check RECORD` | Every scenario | The record of the verifier self-check a suite executed, which the run adopts instead of executing `tests/self-test.sh`. A record that did not pass on this worker, during this boot, for exactly the run's chaos scripts is refused as a setup error before the run creates anything. A suite passes it to every run; a standalone run omits it |
| `--keep` | Every scenario | Keeps the run's resources after diagnostics and prints their cleanup command |
| `--outage-seconds N` | The crash scenarios, `cluster-restart`, `stateful`, `endpoints`, `binding-endpoints`, `lifetimes`, `domain-time`, `backup-fault`, the crash faults of `restore-fault` and each leader kill of `relocate-leader-loss` | 5 to 120. Default 8; in `stateful`, 45 for `owner-pause` and `owner-partition`; in `endpoints` and `lifetimes`, 45 for `owner-partition`; 30 for `voter-pause` and `voter-partition`. The `owner-partition` fault of `backup-fault` holds a fixed 35-second isolation. In `restore-fault --fault reclamation-owner-crash` the killed owner stays down at least until the other target reclaims its staging |
| `--case CASE`, `--partition-seconds N` | `partition-recovery` | `all`, `follower`, `asymmetric`, `leader` or `quorum-loss`, default `all`; 20 to 600, default 45 |
| `--isolation-seconds N` | `former-owner-restart` | 20 to 600, default 45 |
| `--fault FAULT` | `stateful`, `repartition`, `moved-branch`, `database-failure`, `endpoints`, `binding-endpoints`, `lifetimes`, `domain-time`, `backup-fault`, `restore-fault` | See those scenarios. One node supports `none` and `cluster-restart`. Default `none`; `cluster-restart` for `moved-branch`, which accepts it, `holder-crash`, `claimant-loss` and `row-claimant-loss`; `node-volume` for `database-failure`; `backup-fault` requires `owner-crash`, `leader-crash`, `owner-partition` or `rolling-restart`, and `restore-fault` requires `leader-crash`, `leader-partition`, `owner-crash` or `reclamation-owner-crash` |
| `--fill-data` | `lifetimes` with three nodes and `--fault owner-crash` | Off. Fills the node of the scenario's ingestors before the crash and holds it full through it. See [A Full Node](#a-full-node) |
| `--replaces KIND` | `alteration-handover` | `deduplicator` or `error-arm`, default `deduplicator`. See [Alteration Handover](#alteration-handover) |
| `--state-partitions N` | `stateful` | 1 or 4; default 1. Smoke and soak include four partitions through an owner crash. |
| `--profile NAME` | `degraded-links` | `all`, `delay`, `jitter`, `random-loss`, `burst-loss`, `rate-limit` or `combined`, default `all` |
| `--load-interval-ms N` | `degraded-links` | 100 to 5,000, default 750 |
| `--baseline-seconds N`, `--degrade-seconds N`, `--drain-seconds N` | `degraded-links` | 10 to 120, default 15; 10 to 120, default 20; 10 to 180, default 90 |
| `--max-backlog N`, `--min-throughput-pct N` | `degraded-links` | 1 to 1,000, default 200; 1 to 100, default 50 |
| `--max-recovery-backlog N`, `--max-memory-bytes N`, `--max-pending N` | `degraded-links`, `mixed-instability` | 0 to `--max-backlog`, default 20; at least 1 MiB, default 1 GiB; at least 1, default 128 |
| `--seed N`, `--duration D`, `--policy POLICY`, `--coverage LIST`, `--plan FILE` | `mixed-instability` | See [Mixed Instability](#mixed-instability) |
| `--seed N` | `relocate-leader-loss` | 0 to 2,147,483,646, drawn and recorded when omitted; selects where each round's leader kill lands. See [Relocate Leader Loss](#relocate-leader-loss) |
| `--expect-failure SYMPTOM[,SYMPTOM...]` | A scenario whose verdict names symptoms: `graceful-stop`, `stopped-intake`, `stopped-rate-limit`, `rate-limit-skip`, `stopped-poll`, `alteration-handover`, `acknowledgements`, `key-failures`, `credential-renewal`, `correlator-comparison`, `correlator-takeover`, `inferencer-errors`, `window-result`, `cbor-decimal`, `window-terminal`, `relocate-leader-loss`, `returning-branch`, `moved-branch`, `full-staging`, `replaced-owner`, `returned-replica`, `missed-move`, `missed-inherited-move`, `missed-rows`, `lost-list-owner`, `surviving-copy`, `missing-copy`, `equal-copies`, `replaced-replica`, `replaced-state`, `relocated-chain`, `relay-holds`, `observed-handoff`, `moved-partition`, `moved-rows`, `interrupted-copy`, `stale-claim`, `long-catalog`, `traded-keys`, `new-keys`, `late-switch`, `failed-swap`, `grown-topic`, `twice-grown-topic`, `grown-timers`, `restarted-partition`, `reset-moving-keys`, `backup-moving-keys`, `paused-endpoint`, `stopped-requests`, `stopped-confirmations`, `stopped-retry`, `iceberg-commit-drop`, `snowflake-appends`, `elasticsearch-rollover`, `bigquery-renewal`, `paused-subscriber`, `state-defaults`, `slow-replica`, `kept-connections`, `kept-records`, `wasm-replica-loss`, `wasm-reset-owner-loss`, `wasm-change-before-failover`, `crowded-relays`, `many-rows`, `crowded-links` and `crowded-sender` | Repeatable. Records a run of an image that still has the defect as its expected failure; see [Expected Failures](#expected-failures) |

`hostname-handover`, `restarted-replica`, `blocked-replica`, `stopped-owner`, `bound-group-stop`,
`moved-timers`, `stopped-timers`, `unplaced-reader`, `prometheus-exposition`, `moved-relay-order`
and `drained-expiry` take `--expect-failure` as well. The sections [Hostname
Handover](#hostname-handover), [Restarted Replica](#restarted-replica), [Blocked
Replica](#blocked-replica), [Stopped Owner](#stopped-owner), [Bound Group Stop](#bound-group-stop),
[Moved Timers](#moved-timers), [Stopped Timers](#stopped-timers), [Unplaced
Reader](#unplaced-reader), [Prometheus Exposition](#prometheus-exposition), [Moved Relay
Order](#moved-relay-order) and [Drained Expiry](#drained-expiry) show the commands.

The focused checks run parts of the runner on their own:

| Recipe | Checks |
| --- | --- |
| `just test-chaos-network-preflight [CASE]` | The real network-fault preflight and its refusal controls; a case name runs one control with the live installation, effect and healing check |
| `just test-chaos-rate-probe` | The production link transfer and ICMP probes, with delayed Docker launches and starts, stalled, partial, lost and refused transfers, failed log reads and cleanup, and invalid clocks. A stalled launch keeps its helper's Docker events while other runs publish more events than the daemon's replay buffer holds |
| `just test-chaos-degraded-evidence` | The degraded-link controller, parser and effect limits at 40 and 400 packets |
| `just test-chaos-outward-tls` | The [outward TLS verdict](#crash-scenarios) against observations that pass and that contradict the policy: committed lists that name or omit the probed members, a stale, different or unreported running record, a revision that did not advance, a console target that answered against expectation, failed or is missing, an interconnect that admitted the probe or is missing, an unrestricted offer, and malformed descriptions. Also the probe against local servers that admit both members, exclude the suite, exclude the group or present another name's certificate, against a port that refuses the connection, and without its OpenSSL configuration |
| `just test-chaos-hold-quorum` | The mixed-instability hold check for a degraded link that leaves every voter in a quorum |
| `just test-chaos-pause-delivery` | A failover-length pause's emitter check on the retained leader and relay-owner pause timelines: the ingestor consumer group's handoff from a paused ingestor owner, read before the relocated consumer joins and after the handoff deadline; a handoff that never comes or comes after the unpause; a stalled emitter; the window that opens at placement when the consumer stayed in place; and emitter progress sampled after the unpause |
| `just test-chaos-output-boundary [SELECTION]` | The suite preparation and baseline execution budgets and the Kafka end-offset observations, without Docker |
| `just test-chaos-verifier-self-check` | The identity of the chaos scripts, every reason a verifier self-check record does not apply, and a run's refusal of such a record before it creates anything, without Docker |
| `just test-chaos-verifier-cancellation` | A [verifier self-check](#the-verifier-self-check) ended at its deadline and by its controller while the production rate probe holds its namespace owners: no process of the check remains, nothing carries the run label the probe recorded, the probe's records stay in the check's evidence directory, and the controller's cleanup evidence names exactly the owners and the network it removed |
| `just test-chaos-image-package` | The image-package check and its refused or invalid observations |
| `just test-chaos-startup-status` | Bounded startup status publication |
| `just test-chaos-node-stop` | What a planned [stop](#process-faults) records: nothing for a stop in order, moved or with nowhere to move, findings for one that ended out of order, after which the run goes on, and an injection failure for a node still running after its stop |
| `just test-chaos-observation-helpers` | The shared helper's CLI, readiness, listener and metrics requests: closed input, the selected endpoint, domain and command, refusals, an exhausted run, and a CLI read that keeps its stdout and stderr apart and still fails on an error either stream reports |
| `just test-chaos-backup-fixture` | Derivation of the backup graph from the baseline fixture |
| `just test-chaos-backup-fault` | The option rules of `backup-fault`, `restore-fresh-cluster` and `backup-cycles`. It also checks the [fault backup verdict](#backup-faults) against synthetic reports: a clean refusal; a refusal that left the destination or a `.nervix-backup-` staging file; a failure without a JSON report or without a backup failure reason; an uncertain failure that keeps its execution reference; a success without an archive; leader-crash archives whose cut was engaged before and after the crash; and an archive whose cut released while the acknowledgement gate held |
| `just test-chaos-restore` | The option rules of `restore-fault` and `restore-volume`; the padded guest generator's bounds and layout; the node sampler's records, the staging verdicts read from them, including a pair of samples across a restart; and the [restore verdict](#restore-faults) against synthetic reports: a completed restore, one without every step applied, an incomplete one with and without its one failed step, a refusal before and after its target exists, an uncertain failure and an end without a JSON report; the wait for the padded guest's saves, over a `header` table that shows every save copied, shows one in memory alone, left rows unread, was refused or cannot be read; and the archive, which has to hold all the bytes each padded branch saved |
| `just test-chaos-backup-state` | The [deduplicator and window verdict](#backup-cycles) over an exact set of outputs and one with replayed copies. It also checks the outputs that a restore which lost deduplicator keys, lost or doubled a window's retained rows, changed a record or dropped an output would produce, and malformed and missing inputs |
| `just test-chaos-stateful-verifiers` | The state, clock and window verdicts, with a guest that continues from an older copy accepted only after a fault and only when the copy holds every record before the milestone, with a branch's reported reset accepted only where its output shows it and every other loss silent, and the per-key order of a per-partition emitter across a branch's previous and current partitions; the milestone's wait for the guest saves, over a `header` table that shows every save copied, shows a replica or a disk behind, a replica missing, a branch without a save or a failed save, or both branches in one partition, left rows unread, was refused or cannot be read; the whole milestone of a healthy cluster with the evidence it keeps; the level of the milestone's `SYNC` with and without replicas, and one that did not reach it; and the stateful placement read from every entity's `DESCRIBE` answer, `DESCRIBE INFERENCER`'s unit lines included, unprefixed for a single unit and under each partition's label, on the state owner and off a faulted one |
| `just test-chaos-repartition-verifiers` | The option rules of [repartition](#repartition), its reader and window predicates, the level of the `SYNC` before its fault, and its recovery and transition verdicts against synthetic transcripts: a replicated holder crash that reported every forced recovery, a moved unit with no recovery report or still on the killed node, a replicated deployment that reset a holding unit, a fault whose node owned nothing, a holder crash without replicas that reported every reset and one whose holder lost a key without naming its component or reported a promotion; a killed leader that owned no stateful unit, one whose units reported their recovery and one whose moved unit reported none; a transition open at the fault that retired, one whose holder had already given its key away, one that never retired or had retired before the fault, a node still in the previous epoch or counting a pending key, a retirement logged before the fault, a change to another count and a materialized row lost while the transition retired; and a [sequential growth](#sequential-growth) whose fault and restart landed while the sources disagreed and whose agreed layout was published once, one whose fault came after the sources agreed or while a reader still read, one whose reader resumed or waited for something else before the second source grew or listed fewer units, one whose parametrizer left its previous layout before the second source grew, and one that logged a failed topology publication after the sources agreed. The stateful self-test judges the processors' reported resets and the partitioned emitter's order |
| `just test-chaos-inspection-verifiers` | The option rules of `--inspect-state`; its [reads](#state-inspection-during-failover) through the production CLI requests, which take the answer from stdout when the report of a refused read lands inside it or comes first, and when other output on stderr comes with a table or lands inside `DESCRIBE CLUSTER`; the observation normalizer; and the verdict on passing evidence and on each way an answer can be refused for a reason no outage gives, lose durable state, hold rows its input never carried, or resume a continuation that is refused, leaves out a key or returns one again |
| `just test-chaos-lifetimes-verifiers` | The option rules of `lifetimes`, and its [verdicts](#lifetimes) against synthetic ledgers: records enriched with their branch's profile, with an ignored lower or equal timestamp's version, or before a replacement applied; a lost parked record; repeats with and without a fault, before and past the milestone; generated rows of a state never held or going back; malformed and lost windows; a rotation that evicted nothing; an expiring branch that never expired or kept its first profile; a lost late record; buffered records that were not held or waited for their flush interval; and a [full node](#a-full-node) whose sources did not wait, waited without need, read on while it was full or did not read on after it, or that refused work |
| `just test-chaos-endpoint-verifiers` | The option rules of `endpoints`, and its [route and WebSocket verdicts](#endpoints) against synthetic ledgers: accepted records that reach the output; a lost, repeated, altered or unsent record; a record never accepted or abandoned; a client that stopped early; a route that answered 404; a retained connection that was refused with 1013, closed otherwise or not probed; a delivered probe; and a lost, repeated or altered frame |
| `just test-chaos-correctness-harness` | The [correctness harness](#correctness-reproductions) against stand-ins and synthetic evidence: the rules of `--expect-failure`; a burst's record and accepted ledger, including a producer that delivered part of it; negative-outcome counters that stayed, rose through ended waits, failed trees or unsent records, went back, are missing, or cannot be read; message-error counters that rose, went back or cannot be read, and only of the named node; the strict verdict on an exact delivery, on replay duplicates, a lost, changed or unexpected record, rising counters, an error event inside the window, thousands of error events and of lost records, an expected error event counted apart from them, a quiet window an observer did not follow throughout, and sources that share an event ID; its expected failures reported once and never delivered, delivered, reported short or over, beside another error event or a lost record, not accepted, or without their counters; and every outcome of an expected failure |
| `just test-chaos-relocate-leader-loss` | The option rules of [relocate-leader-loss](#relocate-leader-loss), its seed and its round count; its fixture generator, graph and kill plan; its schedule reading, its settle check, its wait for every record of the earlier rounds and its placement off the leader against stand-ins for the cluster; its window verdict on exact pairs, a lost held row, records taken twice or again, a repeated pair, an unknown record and a pair across two branches; and its round verdict on matched moves and failures, `relocated 0 of N` while the units moved, success while they stayed or split, failure while they moved, another node named, an outcome left unknown and a timeout, and evidence it cannot judge. Also the shared harness its kills need: negative-outcome counters summed over the lifetimes of each node's series, across a restart a single window cannot judge, through rises before and after the kill, a counter that went back within a lifetime, counters no node holds at the end and another domain; observer gaps a declared kill of their own node explains, and gaps of another node, outside the kill or of a node no kill held down that it does not; an error event inside a kill, a named control-plane notice beside a runtime one with the same words; and the restart of a killed node's observer, its kept segment and its collected transcript |
| `just test-chaos-acknowledgements` | What [acknowledgements](#acknowledgements) observes, with only the required run tools on the `PATH`: the refused oversized row in node 1's log, and not a log without it, one Docker could not read, or a refusal of another relay's row or for another node; both rows at the junction; the oversized source's replay; the healthy source's acknowledgement; and the output row. Also a wait that needs a program the host does not have, which ends as a setup error naming it, and one whose container lacks a program, which times out |
| `just test-chaos-key-failures` | The option rules of [key-failures](#key-failures), its fixture generator, its strict verdict with expected failures on the fixed deduplicator and reorderer and on one that gives every failing record the same empty key, and the one verdict it combines from both outputs, which fails with either and names the path of every symptom |
| `just test-chaos-credential-renewal` | The option rules of [credential-renewal](#credential-renewal), its in-place replacement of a mounted file, its certificate probe against local TLS 1.3 servers that ask for a client certificate, and its verdict over passing evidence, each symptom and evidence that cannot be judged |
| `just test-chaos-database-failure` | The option rules of [database-failure](#database-failure), the overlays that isolate one database of `nervix-3` on its held tmpfs volume, rendered by the Compose plugin without a daemon, the durable progress it reads from the guest's `header` table, one that left rows unread, was refused or cannot be read included, and the verdict of its storage fault over recorded observations, the expected failure of an image that keeps the failed node alive included |
| `just test-chaos-graceful-stop` | The option rules of [graceful-stop](#graceful-stop), its fixture generator, and the verdict of its `STOP` answer on a plain answer, one saying nothing was cut, a silent cut, a reported cut, an enforced stop and a refused one |
| `just test-chaos-stopped-intake` | The option rules of [stopped-intake](#stopped-intake), its payload generator, and its verdict on an exact delivery and on one that lost every record the ingestor held when the stop arrived |
| `just test-chaos-stopped-poll` | The option rules of [stopped-poll](#stopped-poll), its answer generator, its Prometheus server, which gives each answer to one query and records a reader that left early, the samples it counts as accepted, and its verdict on an exact delivery and on one that lost the answer the stop met |
| `just test-chaos-correlator-comparison` | The option rules of [correlator-comparison](#correlator-comparison), its fixture generator and the split of its orders between their two sources, the [expected pairs](#expected-pairs) of its sides, earliest first among twin orders, the strict verdict of pairs with the correlator's reports as expected error events, and its verdict over the reported comparison failures: every failure reported once, none, more than failed, and evidence that cannot be judged |
| `just test-chaos-correlator-takeover` | The option rules of [correlator-takeover](#correlator-takeover), its fixture generator and its verdict: an exact output, second matches of orders that were sent again, more of them than that, an order that waited twice without being sent again, lost orders, a pair that formed twice, a reminder in another branch, and evidence that cannot be judged |
| `just test-chaos-window-terminal` | The option rules of [window-terminal](#window-terminal), its burst generator, the results it expects from accepted readings, three at a time per branch with an incomplete window left out, and its verdict on an exact ledger, a result produced twice, a result whose total differs from its readings and negative outcomes before the restart |
| `just test-chaos-returning-branch` | The option rules of [returning-branch](#returning-branch), its record generator, the results it expects from accepted records, three readings at a time per lifetime of each branch with the touch and the windows of an ended lifetime left out, and its verdict on an exact ledger, a lost returning reading, a result produced twice and a result whose total differs from its readings |
| `just test-chaos-drained-expiry` | The option rules of [drained-expiry](#drained-expiry), its payload generator, and the [branch-lifetime verdict](#branch-lifetimes) on branches that expired one TTL after their last record was delivered, branches that expired while they held records, branches that never expired, and an outage that held records for less than one TTL |
| `just test-chaos-moved-branch` | The option rules of [moved-branch](#moved-branch), its record generator, the moves it waits for before the crash and at the end, the node it puts the former partitions on and the placement it requires, when a crash still comes before the former partitions save again, the node it loses with its volume, the replica that has to take over and when the loss still comes before the new partitions tell their replicas of a second branch or the replicas save the relay's rows by themselves, the order of the steps before and while that node is lost, the rows it requires of the relay after the loss, the losses it reads from the nodes' counters, the results it expects from accepted readings, three at a time per branch, the readings it names as lost, and its verdict on an exact ledger, readings lost because a window was taken over again or started from nothing, a result produced twice, a result whose total differs from its readings, branches that came back to a former partition, branches whose row the relay no longer shows, a run whose partitions did not say what they hold, a partition change that never finished and a node that was recorded lost beside the one the run lost itself |
| `just test-chaos-name-server` | The [name server](#network-and-addresses) of a [moved-branch](#moved-branch) run that crashes all three nodes: the deployment its overlay renders with the Compose plugin and without a daemon, the answers the run waits for, the questions it reads in the server's log, and the [late start](#process-faults) of the last node, its order, its delay and its failure when Docker was too slow |
| `just test-chaos-replaced-owner` | The option rules of [replaced-owner](#replaced-owner), its deployment, its record generator, the part it gives each node by who owns the parametrizer's partition, when the window lies on its planned nodes, the lead it requires of the former owner, the results it expects from accepted readings, and its verdict on an exact ledger, readings lost because the former owner took over without a branch, a missing result, a result produced twice and a result whose total differs from its readings |
| `just test-chaos-returned-replica` | The option rules of [returned-replica](#returned-replica), the records it sends, the part it gives each node, with the parametrizer's partition on the steady one, the place it requires of that partition before the second loss, the order of its steps, and its verdict on an exact ledger and on readings lost with a branch that began while the former owner was away |
| `just test-chaos-missed-move` | The option rules of [missed-move](#missed-move), its record generator, the part it gives each node, the moves it waits for, the cut it makes on each link and the order in which it ends them, the results it expects from accepted readings, and its verdict on an exact ledger, readings lost because the window's node deleted a branch that had moved, a missing result, a result produced twice, a result whose total differs from its readings and a partition change that never finished |
| `just test-chaos-missed-inherited-move` | The option rules of [missed-inherited-move](#missed-inherited-move), its record generator with the Kafka partition of every record, when it takes the records of a step for confirmed, what it waits for during the outage, the results it expects from accepted records, and its verdict on exact ledgers, readings lost because the window's node deleted a branch that had moved, a missing result, a note that did not leave or left twice, and a partition change that never finished |
| `just test-chaos-missed-rows` | The option rules of [missed-rows](#missed-rows), its record generator with the Kafka partition of every record, the nodes it gives the lists and the rows, the order of its two cuts and of its two statements, the runs it refuses because they would show nothing, the answers it reads and refuses, and its verdict on exact rows, rows a `SHOW` hid, showed twice or showed outdated, rows a `DELETE` left or counted wrongly, a refused `SHOW`, a failed `DELETE` and a partition change that never finished |
| `just test-chaos-lost-list-owner` | The option rules of [lost-list-owner](#lost-list-owner), the failover predicate requiring the replacement owner to lack the moved branch while the former partition still holds it as given away, the order of its cut check, kill, volume wipe, failover wait, `SHOW`, `DELETE` and node drop, the runs it refuses because they would show nothing, and its verdict on exact rows, rows hidden or changed by `SHOW`, rows left or miscounted by `DELETE`, a refused `SHOW`, a failed `DELETE` and an unfinished partition change |
| `just test-chaos-restarted-replica` | The option rules of [restarted-replica](#restarted-replica), its deployment, its record generator, the part it gives each node by who leads the cluster and owns the parametrizer's partition, when the window and the second source lie on their planned nodes, the statements that place the graph, the two answers it requires in the owner's log, the results it expects from accepted readings, and its verdict on exact ledgers, a replica that took over without the last readings, a source that waited for good, and a reading passed on twice, never, changed or from nowhere |
| `just test-chaos-blocked-replica` | The option rules of [blocked-replica](#blocked-replica), its record generator, the part it gives each node by who leads the cluster, its placement and failover predicates, the rows it expects from accepted writes and recalls, and its verdict on exact ledgers, a takeover that recalled stale rows, a stalled step, and missing, duplicate, changed or unexpected records |
| `just test-chaos-stopped-owner` | The option rules of [stopped-owner](#stopped-owner), its deployment, its record generator, the part it gives each node by who leads the cluster, when the window and the group lie on their planned nodes and when other nodes run them, the statements that place the graph, the link it slows, what it reads of a stopped node's report, the results it expects from accepted readings, and its verdict on an exact ledger, moves that were disrupted or had nowhere to go, readings lost because the replica node went on from its own copy, a result produced twice and a result whose total differs from its readings |
| `just test-chaos-bound-group-stop` | The option rules of [bound-group-stop](#bound-group-stop), its deployment, its record generator, the part it gives each node by who leads the cluster, when the window and the bound group lie on their planned nodes and when the window has moved while the bound group waits, what it reads of a stopped node's report, and its verdict on an exact ledger with `NowhereToMove`, a node that falsely reported `Moved` or `Disrupted`, readings lost because failover started from a stale copy, a result produced twice and a result whose total differs from its readings |
| `just test-chaos-replaced-state` | The option rules of [replaced-state](#replaced-state), its record generator, the part it gives each node by who owns the parametrizer's partition, when the four graph nodes lie on their planned nodes, the statements that place the graph and replace every state, the results it expects from accepted readings, and its verdict on exact ledgers, states that all started from nothing, a window that lost one branch or one reading, a total that differs from its readings, and for each other graph node a result that is missing, repeated or different |
| `just test-chaos-surviving-copy` | The option rules of [surviving-copy](#surviving-copy), its record generator, the two domains its graph is installed in, the checks its preconditions rest on (the owner and its replicas in place, a parametrizer's partition on the owner, exactly the planned node restarted or lost, a relay that answers a read of its rows), the cordons of the scenarios that build on it, and its verdict on complete evidence, a row at an earlier version, a missing row, a changed row, a record delivered twice and a control domain that lost something |
| `just test-chaos-missing-copy` | The option rules of [missing-copy](#missing-copy), the checks its preconditions rest on (a graph on its owner without any copy, both copies of the control, no lost node), what it records of the copies the cluster owes, and its verdict on complete evidence, a domain without copies whose rows are gone and whose records are read again, one copy of two, a record delivered twice in spite of both copies, and a control domain that lost something or lacked a copy |
| `just test-chaos-equal-copies` | The option rules of [equal-copies](#equal-copies), the part it gives each node, the order of its steps, a run that ends before the loss because its replicas joined together or the second one never came, and its verdict on complete evidence, a relay that came back empty, rows at an earlier version, a record delivered twice and a control domain that lost or repeated something |
| `just test-chaos-replaced-replica` | The option rules of [replaced-replica](#replaced-replica), its record generator, the two domains its graph is installed in, the checks its preconditions rest on (every unit and partition on the owner with the expected replica, the planned loss and no other, windows that hold exactly the readings sent), and its verdict on exact results, windows that started from nothing, a window that went on from an older copy, a repeated, missing or changed result, and a control domain that lost or repeated something |
| `just test-chaos-wasm-replica-loss` | The option rules of [wasm-replica-loss](#wasm-replica-loss), its record generator, how it sends a burst to both sources, what it reads from a placement answer and from its bursts, and its verdict on an exact ledger, records whose count was taken back, records read again, a record counted twice, records and a whole branch that never arrived, and records that waited for the lost replica |
| `just test-chaos-wasm-reset-owner-loss` | The option rules of [wasm-reset-owner-loss](#wasm-reset-owner-loss), its rounds, the resets it asks for, how it recognizes the server that took the processor over, and its verdict on an exact ledger, a new state that was lost with its owner, a reset state that came back, a branch nobody reset that lost its state, a record counted and delivered twice, a record that never arrived, and refusals before and after the loss |
| `just test-chaos-wasm-change-before-failover` | The option rules of [wasm-change-before-failover](#wasm-change-before-failover), its ungrouped fixture, its rounds, how it recognizes takeover, and its verdict on an exact ledger, a guest reset after an unrelated change, a run with no schema changes during the outage, and refusals before owner loss |
| `just test-chaos-held-rows` | The option rules of [held-rows](#held-rows), its burst generator, and its verdict on an exact ledger, notifications the acknowledged source sent again, notifications missing from either source, a notification without acknowledgements delivered twice, changed and unattributed records, and a branch whose order is broken |
| `just test-chaos-resumed-owner` | The option rules of [resumed-owner](#resumed-owner), its burst generator, the graph it installs, when the paused node counts as running the junction with its relays, as holding every order and as replaced, and its verdict on an exact ledger, the orders of one branch lost, orders delivered twice, a changed and an unattributed record and an empty output |
| `just test-chaos-lost-relay-owner` | The option rules of [lost-relay-owner](#lost-relay-owner), its burst generator, the graph it installs, its placement and failover predicates, and its verdict on an exact ledger, lost first orders, duplicates, changed records, unexpected records and an empty output |
| `just test-chaos-stopped-requests` | The option rules of [stopped-requests](#stopped-requests), its record generator, when a round makes its `STOP`, how the client's ledger is read, when a run exercised the stop, and its verdict on a run whose requests all completed and on one whose requests in hand were told that processing failed |
| `just test-chaos-stopped-confirmations` | The option rules of [stopped-confirmations](#stopped-confirmations), its record generator, which node gets which part, when a round's records count as at rest in the emitter, how a statement and the source's position are read, when a refused statement ends the rounds, and its verdict on a run whose source confirmed everything and on one whose `STOP`s left positions unconfirmed and records delivered twice |
| `just test-chaos-stopped-retry` | The option rules of [stopped-retry](#stopped-retry), its record generator, its placement and retrying checks, its reading of statements, and its verdict on a clean run and on a run where `STOP` delivered during teardown without telling the source |
| `just test-chaos-relocated-chain` | The option rules of [relocated-chain](#relocated-chain), its burst generator, the results it expects from accepted readings, three at a time per branch with an incomplete window left out, and its verdict on exact ledgers, readings either window passed over, a last result that is missing, a result produced twice, a window without results, negative outcomes and a refused move |
| `just test-chaos-relay-holds` | The option rules of [relay-holds](#relay-holds), its burst generator, its choice of two branches for each partition, when a burst has settled and when it runs low, the refusals it counts in a node's log, and its verdict on exact outputs, on a lost and on repeated records, each given to its step, and on an error event |
| `just test-chaos-moved-timers` | The option rules of [moved-timers](#moved-timers), its load generator, the width and the branch limit its graph declares, the results it expects from accepted readings, its count of the windows that fell due during a move, and its verdict on an exact ledger, a result both servers sent, a result neither sent, results of too many and too few readings, and a refused move |
| `just test-chaos-claimed-timers` | The option rules of [claimed-timers](#claimed-timers), its branch generator across partitions 0..7, expected results for claimed moving, silent moving, and silent staying branches, and its verdict on exact ledgers, stale partial duplicate results, missing unclaimed results, refused moves, and unexercised claim/move timing |
| `just test-chaos-stopped-timers` | The option rules of [stopped-timers](#stopped-timers), its load generator, its node assignment, its target `STOP` launch-time calculation, its cut-clause detection on `STOP` answers, its count of windows that fell due during round `STOP`s, and its verdict on an exact ledger, a cut and lost result, a duplicate result and refused statements |
| `just test-chaos-unplaced-reader` | The option rules of [unplaced-reader](#unplaced-reader), its fixture generator, and its strict verdict over exact and missing-record ledgers from both Kafka sources |
| `just test-chaos-prometheus-exposition` | The option rules of [prometheus-exposition](#prometheus-exposition), its fixture generator, its Prometheus exposition text parser, and its strict verdict over passing, duplicate-family, scrape-failure, stale-owner, and double-reset ledgers |
| `just test-chaos-moved-relay-order` | The option rules of [moved-relay-order](#moved-relay-order), its Compose overlay, its HTTP target hold and paced release controls, and its verdict (`verify-moved-relay-order.jq`) on an exact in-order delivery, out-of-order branches (`order-broken`), missing, duplicate, changed or unexpected records, and a move that did not finish while the reader stayed held |
| `just test-chaos-observed-handoff` | The option rules of [observed-handoff](#observed-handoff), its record generator, the transaction it makes, the changes that count as exercised, and its verdict on an exact ledger, a stalled reader whose change was reported as failed, a record delivered twice, a committed change reported as failed although its records arrived, and a change refused before its commit |
| `just test-chaos-moved-partition` | The option rules of [moved-partition](#moved-partition), its record generator, the node it reads from a drain's answer, the drains that count as exercised, and its verdict on an exact ledger, customers whose second payment passed after their first one or instead of it, a payment that never arrived, one delivered twice, one no source accepted, a refused drain and a negative answer to a source |
| `just test-chaos-moved-rows` | The option rules of [moved-rows](#moved-rows), its order generator and the orders its output must hold, where it places the graph, the statements of its change, the partitions it reads from a parametrizer's description, the drains that count as exercised, when the change counts as ended, and its verdict on an exact ledger, customers whose row was lost, a row another order replaced, a missing order, one delivered twice, a refused drain, a change that stays open and a negative answer to the source |
| `just test-chaos-interrupted-copy` | The option rules of [interrupted-copy](#interrupted-copy), its record generator, the part it gives each node by who leads the cluster, how it reads where the deduplicator runs and what a node received, the cuts that count, and its verdict on an exact ledger, a replica that gave its copy up, one that gave up while it already held a whole copy, payments that passed twice, and a payment that never arrived |
| `just test-chaos-stale-claim` | The option rules of [stale-claim](#stale-claim), its record generator, the part it gives each node by who leads the cluster, how it reads partition placement, and its verdict on an exact ledger, forgotten takeover payments that passed twice, and a missing fresh payment |
| `just test-chaos-long-catalog` | The option rules of [long-catalog](#long-catalog), its record generator, the part it gives each node by who leads the cluster, how it reads where the deduplicator runs and when the initial replica has rejoined while cordoned, and its verdict on an exact ledger, forgotten branches, a missing payment, a payment delivered twice, and negative outcomes |
| `just test-chaos-traded-keys` | The option rules of [traded-keys](#traded-keys), its record generator and the keys two partitions trade, the pairs it expects from accepted readings, when a described change counts as ended, the placement the run relies on, and its verdict on exact ledgers, partitions that wait for each other, a change that never ends, a reading delivered twice, a reading that left its former partition, and a window that lost its row |
| `just test-chaos-new-keys` | The option rules of [new-keys](#new-keys), the partitions its late customers lie in, how it reads from the cluster status which partitions a drain moved, the order of its steps and where they end, and its verdict on new customers who wait for good |
| `just test-chaos-late-switch` | The option rules of [late-switch](#late-switch), its record generator, its verdict on clean deduplication, forgotten branches, missing records, and failed or incomplete count changes without Docker |
| `just test-chaos-failed-swap` | The option rules of [failed-swap](#failed-swap) and its verdict on complete window summaries, missing moving branches, and unretired transitions without Docker |
| `just test-chaos-grown-topic` | The option rules of [grown-topic](#grown-topic), its deployment overlay, its record generator, how a [placed burst](#burst-loads) reaches the partitions its lines name, when a description of the parametrizer shows that it follows the topic, that the first orders wait and that the change ended, and its verdict on an exact ledger, customers who were forgotten one way round or both, customers whose row is lost or replaced, an order delivered twice, an order that left another partition, orders that never arrive and a change that never ends |
| `just test-chaos-twice-grown-topic` | The option rules of [twice-grown-topic](#twice-grown-topic), its record generator across three partitions, how it reads a parametrizer description across two growths (4 -> 8 -> 16), and its verdict on an exact ledger, stolen deduplicator state and rows, missing rows, misplaced records and a change that never ends |
| `just test-chaos-grown-timers` | The option rules of [grown-timers](#grown-timers), its record generator, and its verdict (`verify-grown-timers.jq`) on an exact ledger, moving customers whose repeated order passed the deduplicator (`forgotten-orders`), customers whose timer total row was lost (`forgotten-rows`), orders delivered from the wrong partition (`misplaced-records`), stalled orders (`records-stalled`), an unfinished partition change (`change-not-ended`), and duplicate or unexpected records |
| `just test-chaos-reset-moving-keys` | The option rules of [reset-moving-keys](#reset-moving-keys), its records and the customers a change moves, what it waits for, how it holds its readings until the reset begins, which resets and changes it takes for done, how its rounds correct the time of the reset, which rounds without a reset follow, and its verdict on customers who kept old state, lost new state, or began again once |
| `just test-chaos-iceberg-commit-drop` | The option rules of [iceberg-commit-drop](#iceberg-commit-drop), its record generator, where it places the emitter, its summaries of the endpoint's answers and of the drop's answer, when a run caught the commit, and its verdict on posts that were all answered 200 and on refused, unanswered, unrecorded and unexpected posts, missing and repeated records, a refused drop and a drop that discarded records. Also its catalog client against a stub catalog, and the argument rules of the storage stall, without Docker |
| `just test-chaos-snowflake-appends` | The option rules of [snowflake-appends](#snowflake-appends), its record generator, the certificates and access tokens it makes, how it records a planned step, what it reads from the ledgers of its front and its client, when a run exercised what it is for, what it measures, its search for access tokens, its comparison of the tables, and its verdict on clean evidence and on each of its symptoms. Also its HTTPS front and the client of its tables against a stub service |
| `just test-chaos-bigquery-renewal` | The option rules of [bigquery-renewal](#bigquery-renewal), the certificate and the deployment that lead Google's host names to the run, what it reads from the ledgers and from `DESCRIBE EMITTER`, its search for tokens, and its verdict on clean evidence and on each of its symptoms. Also its identity services, and the client of its tables against a stub service |
| `just test-chaos-full-staging` | The option rules of [full-staging](#full-staging), its record generator, the placement it waits for, its reader of the relay's rows, which refuses an answer it cannot judge, the rows and answers it expects from accepted records, and its verdict on exact ledgers, lost rows, unanswered lookups, a stale row and a stale, repeated or unexpected answer |
| `just test-chaos-backup-moving-keys` | The option rules of [backup-moving-keys](#backup-moving-keys), its record generator, the orders it expects from the domain and from a copy that reads the last two rounds itself, the placement and the archive the run relies on, when the change counts as ended, and its verdict on exact ledgers and on a copy that forgot a customer's order, its row, or both |
| `just test-chaos-paused-subscriber` | The option rules of [paused-subscriber](#paused-subscriber), its record generator, its client against a stand-in CLI, how the client's transcript splits into rows and gaps, the freezes that count as exercised, and its verdict on exact ledgers, rows the client never received, a row delivered twice, records the graph itself lost and a subscription that ended |
| `just test-chaos-state-defaults` | The option rules of [state-defaults](#state-defaults), the results it expects from accepted readings, and its verdict on an exact ledger, on a graph that refused every batch or only those of one default, on a default that lost its number and on a result delivered twice |
| `just test-chaos-slow-replica` | The option rules of [slow-replica](#slow-replica), its overlay, its graph and where each part runs, the results it expects, its readings of the saves and of the hold, answers it cannot read included, when a run held them as it means to, when the output has settled, and its verdict on an exact ledger and on rows the source sent again. Also the size rule of the storage stall |
| `just test-chaos-kept-connections` | The option rules of [kept-connections](#kept-connections), its record generator, its statements and alterations, its client against a stub endpoint that refuses an upgrade, answers a frame as failed, reads two frames before it answers the first, sends a ping, refuses a post or leaves it without an answer, and closes connections in every way the client tells apart, what it reads from the client's ledger and the node logs, how it limits the pause of its alterations, when a run exercised what it is for, and its verdict on connections that lasted, closed connections, a refused upgrade and post, untrue answers and refusals, frames the endpoint called off, a frame that failed, one without an answer, a lost, repeated and overtaking record, and a refused statement and alteration |
| `just test-chaos-kept-records` | The option rules of [kept-records](#kept-records), its record generator, its graph against the names the scenario uses, its deployment overlay, its load against a stub publisher, the node it slows and keeps the graph off, how it reads the pauses of an ingestor that runs on one node and the records they kept, when a run exercised what it is for, and its verdict on exact ledgers, lost, repeated and overtaking records, and a refused alteration. Rendering the overlay needs the Compose plugin but no daemon |
| `just test-chaos-crowded-relays` | The option rules of [crowded-relays](#crowded-relays), its record generator, its graph and where each part runs, its readings of the small server, when the output has settled, and its verdict on an exact delivery, on lost records with failed acknowledgements and on a record delivered twice |
| `just test-chaos-many-rows` | The option rules of [many-rows](#many-rows), that its baseline load outlasts the wait for the output, its record generator and that each burst has more rows than the small server can handle at once, but only the lists too many bytes, its graph, what its emitters write and where each part runs, what it reads about the batches each source handed on, when the output has settled, and its verdict on an exact delivery, on one or two lost bursts, on a list that went to another row, on every burst lost with failed acknowledgements and on a part delivered twice |
| `just test-chaos-crowded-links` | The client of [crowded-links](#crowded-links) against a cluster in memory: a run that loses nothing, a confirmation nobody answers and its repeated delivery, a memory that never fills and a reader that fails. Then the scenario's option rules, its graph and where each part runs, and its verdict on a run whose every answer came, on a lost confirmation with its repeated records, on a lost batch, and on a client that pressed too little to tell |
| `just test-chaos-crowded-sender` | The option rules of [crowded-sender](#crowded-sender), its record generator and the size of its messages and batches, its graph and where each part runs, its readings of the two small servers, that its slowed link crowds the receiver within the delivery bound, when the output has settled, and its verdict on an exact delivery, on lost records with failed acknowledgements and on a record delivered twice |
| `just test-chaos-hostname-handover` | The option rules of [hostname-handover](#hostname-handover), the graphs, plan, routes and records it derives, its client's routes mode against a stub endpoint, the revisions it reads from node logs, the runs that count as exercised, and its verdict on one clean switch, posts under way at the switch, a path of either owner outside its time, a gap, a release a connected node did not install, a record another domain took, a record lost, repeated or delivered although it was refused, an unanswered post and a refused statement |
| `just verify-chaos-clock ARGS` | The clock verifier over retained observer transcripts |
| `just coverage-chaos-*` | The same controls under kcov, keeping their shell coverage under `target/chaos-*-coverage/` |
| `just coverage-chaos-baseline IMAGE [NODES] [TIMEOUT] [RUN_ID]` | The complete baseline controller under kcov against a prebuilt image; use a fresh run ID for each collection |

These checks test the external runner. They make no claim about product recovery or model-checker
coverage.

## Anatomy Of A Run

### Phases

A run records each phase it enters in `phases.ndjson` and its final phase in `manifest.json`.

| Phase | Work |
| --- | --- |
| `action plan and fixtures` | Mixed instability only: it generates or copies the plan and validates it, then sizes and generates the fixture, before any container exists |
| `preflight` | Arguments and host tools; the tool images; the Nervix image; the live Docker event recording; the image-package check; a diagnostic image's evidence directories; Pumba's version and Docker access; the [network preflight](#network-preflight) |
| `verifier self-check` | `tests/self-test.sh`, bounded to 600 seconds, which proves the external verifiers on this worker before they judge the run. It leads a session of its own, and however it ends the run removes what it left; see [The Verifier Self-Check](#the-verifier-self-check). A run of a suite instead adopts the record of the check its suite executed once before its first run: it copies the record into `results/verifier-self-check.json` and the check's output into `results/verifier-self-test.txt`, and its manifest names the record under `verifier_self_check` |
| `TLS generation` | The run's certificate authority and node certificates |
| `Compose validation` | `docker compose config`, rendered into `compose.rendered.yaml`. Mixed instability also records the node settings and load interval Compose renders |
| `broker startup and provisioning` | The broker, within 90 seconds, and every topic the scenario uses |
| `Nervix startup` | `nervix-1`, then the other nodes. Each must answer `/readyz` and every listener within 120 seconds, and `SHOW CLUSTER STATUS` must name every node within 120 seconds |
| `startup status publication` | The validated public status, published by byte copy and atomic rename within 30 seconds |
| `image identity verification` | Every node container runs the resolved image |
| `Plexus graph installation` | The domain `chaos_baseline`, the graph through the packaged CLI, and `START` |
| `public placement evidence` | On three nodes, `RELOCATE` places the relay on `node-2` and the emitter on `node-3`, so traffic crosses nodes. The single-instance fixtures place the ingestor on `node-1`; the spread-instance fixture observes all three ready unit owners without relocating the logical ingestor. Each placement must read back through `DESCRIBE` within 60 seconds |
| The scenario's own phases | Traffic startup, then each fault and its recovery |
| `load pacing` | The pacing verdict of every continuous load |
| `offset and output boundaries` | Consumer offsets at the input boundary, then the output boundary |
| `external ledger verification` | The exact ledger |
| `public diagnostics` | Final status, descriptions, consumer groups and metrics |

The exit trap then runs:

1. It heals every fault and captures diagnostics.
2. It closes the event recording.
3. It attributes every container to a recorded image.
4. On a diagnostic image, it qualifies the deadlock evidence.
5. It writes the finding of a failed run.
6. It removes the run's resources and private keys.
7. It records the final status.

### What A Run Observes

A run reads only public surfaces:

- **The packaged CLI.** Disposable `admin` containers run `nervix-cli` against one node's session
  route, for example `SHOW CLUSTER STATUS`, `SHOW PLACEMENTS`, the `DESCRIBE` commands, `RELOCATE`,
  `CREATE RESOURCE` and the `backup` command.
- **Each node's own status route.** A status counts only when it names the node that answered.
- **`/readyz` and every listener.** A node can report no leader for a moment during an election,
  and loss on a leader's link can start one. So a check that a fault left a node reachable requires
  its listeners, not its readiness.
- **The observability metrics.** Examples are relay delivery totals,
  `nervix_consensus_log_last_index`, `nervix_consensus_log_purged_index`,
  `nervix_consensus_log_snapshot_index`, `nervix_interconnect_requests_total` and interconnect
  pending work.
- **Operator log lines at `info` level and above, and a process's exit report.** Examples are the
  shutdown phases, the drain-support outcome, `raft transition: state=Shutdown`, runtime admission
  after linearizable consensus catch-up, an installed cluster parameter revision, and a refusal at
  join with the exit report that names it.
- **The Kafka topics and consumer groups.** These are read by the broker's own CLI inside the
  running broker, and by kcat.
- **Docker inspection and the [live event recording](#the-live-docker-event-recording).**

### Traffic And Ledgers

The baseline produces its whole fixture with one kcat call and starts no continuous load. Every
other scenario takes its input from the `load` service, which runs `continuous-load.sh` in the
pinned kcat image. The load works like this:

- It produces one fixture record per interval to `chaos_input` until the runner writes its stop
  file or the fixture ends.
- Every record leaves through its own `kcat -P` call. kcat 1.7.1 reads standard input in 1,024-byte
  blocks, so one kcat fed a paced stream would deliver about nine records at once and then nothing
  for nine intervals. Once a call has returned, it has delivered its record, so no record waits
  inside the producer when the load stops or holds.
- A call that kcat reports as failed ends the load with a nonzero status and a message that names
  the record, and the runner's next check of the load fails the run.

Records fall due one interval apart on the kernel's uptime clock, which the load reads from
`/proc/uptime` to a hundredth of a second:

- A call that returns within half an interval of its due time keeps the schedule.
- A later call restarts the schedule from its return, so the load never catches up with a burst.

Two records are therefore at least half an interval apart, less the 10 ms the clock resolves.

The stateful, domain-time, [stopped-owner](#stopped-owner) and [bound-group-stop](#bound-group-stop) scenarios add a second load beside
the first:

- `state-load`, at one record a second, and at one every 50 ms in `stopped-owner` and `bound-group-stop`
- `paced-load`, at one record every 250 ms, in `domain-time`

Each runs the same script with its own fixture, topic and stop file. `manifest.json` lists every
load under `loads`, with its service, topic and interval.

After the load stops, the runner reconstructs the accepted-input ledger from the input topic
itself. A producer's own report is never the ledger: an ambiguous producer outcome is recorded, and
the broker decides what was accepted. The runner then checks two things:

- that the ingestor's consumer group has committed through the input boundary, within 120 seconds.
  The backup and restore scenarios have no consumer group to check: their ingestor keeps
  domain-owned offsets, which their archives record
- that the output topic holds at least the accepted input

`verify-ledger.sh` compares the outputs with the accepted inputs by event ID, exact content and
branch. It reports duplicate, missing, unexpected and corrupt records independently in
`results/ledger.json`. The baseline allows no duplicate. A fault scenario accepts identical replay
duplicates, which acknowledgement replay after a fault permits, and counts them separately; it still
fails on any missing, unexpected, corrupt or wrong-branch record. A [graceful stop](#graceful-stop)
touches only its own domain, so its baseline path keeps the baseline's strict ledger, and it judges
its own sources, whose loads are [bursts](#burst-loads), with the [strict
verdict](#the-strict-verdict). A [stopped intake](#stopped-intake), a [stopped poll](#stopped-poll),
an [observed handoff](#observed-handoff), a [moved partition](#moved-partition), [moved
rows](#moved-rows), [traded keys](#traded-keys), [new keys](#new-keys), [late switch](#late-switch), [failed swap](#failed-swap),
a [grown topic](#grown-topic), a [twice-grown topic](#twice-grown-topic), [grown timers](#grown-timers), a [reset of moving keys](#reset-moving-keys), a [backup of moving
keys](#backup-moving-keys), the [kept connections](#kept-connections), the [kept
records](#kept-records), the [crowded relays](#crowded-relays), the [many rows](#many-rows) and the
[crowded links](#crowded-links) do the same. Moved rows and new keys drain nodes, which moves the
baseline's graph nodes too, and a planned move repeats no record.

A [drained expiry](#drained-expiry) does the same: it faults no node, and it holds records only in
its own domain.

When a fault scenario's output stays short of the accepted input past its bound, the runner still
saves the available output and runs the exact verifier, so the ledger names the missing IDs. The
run then exits with status 124. A recovery scenario gives the final ingestor-boundary query, a
disposable Kafka administration command, 60 seconds of its own. That allows for JVM startup on a
loaded worker. A failed query is a controller failure and cannot qualify delivery.

### Kafka Offsets And The Output Boundary

Every end-offset read runs the pinned Kafka CLI inside the already running broker. It creates no
helper container within the observation's deadline. Each read keeps its own
`traffic/offsets/<topic>.<attempt>/` directory with:

- raw stdout and stderr
- `result.json`, which records the exact command, the requested and effective bounds, the start
  and elapsed time, the exit code, the parsed offset and the observation's outcome

A missing, malformed or ambiguous partition-zero offset is an observation refusal, even when the
command exited successfully.

The output boundary must stabilize within a 30-second window, which the whole-run budget also
caps. The window requires three consecutive successful, equal reads at or above the accepted-input
minimum, and a failed or below-minimum read resets the sequence. `traffic/output-boundary.ndjson`
keeps the polls, and `results/output-boundary.json` records the result. When the boundary is not
established, the result names one of these reasons:

- `overall-deadline`, which makes the run a controller failure
- `observations-failed`, `below-minimum` or `unstable-output`, which make it an observation failure

The result also records the overall time that remained and the count of valid observations. An
observation failure does not by itself establish a missing record. A failed final query stays
`observations-failed` even when an earlier query returned a valid offset. Broker administration runs
without a terminal or stdin attachment, so it cannot borrow an input stream that the controller's
caller holds open.

### Load Pacing

After a load stops, the runner reads the create time the broker stored for each of its records into
`traffic/<service>-timestamps.txt`. A producer stamps that time when it hands the record to its
client, so the gaps between consecutive records are the gaps between the load's kcat calls.
`verify-load-pacing.sh` writes them to `results/<service>-pacing.json`:

- the minimum, median, 95th percentile, maximum and mean gap
- the number of gaps longer than one and a half intervals
- the longest gap, with its offset

Two records closer together than a quarter of the interval fail the run as a controller failure,
after its ledger and results are written. Every timing such a run reports was measured under a load
other than the declared one. A longer gap never fails a run: a call that waited on the broker makes
one record late, a held load is late by its hold, and both are reported. A [burst
load](#burst-loads) declares no interval, so it has no pacing verdict.

## Fault Injection And Its Proof

### Common Rules

**Faults.** Every fault comes from a digest-pinned Pumba container, from the pinned storage helper
for a [storage stall](#storage-stalls), or from Docker itself for an explicit start or for a
[full volume](#full-volumes), which a Docker exec in the run's own volume-holder container fills.

**Targets.**

- A fault names its target by the exact labeled Compose container, which the controller resolves
  from a public role read immediately before the fault.
- A Pumba dry run must select exactly that container, or exactly the planned set for a
  whole-cluster fault.
- Immediately before each crash or pause, after the control canary and the dry run, the runner
  waits up to 30 seconds for a settled public role read: the nodes agree on leader, Raft term and
  last log index, and the selected role still belongs to the same node.
- A timeout, or a role that moved, is an injection failure before any fault.

**Lifecycle events.** From each fault through its recovery, the run's live event recording must
hold exactly the planned node lifecycle events. An unexpected exit, kill, start or pause of any
node fails the run.

**Control canaries.**

- `CREATE RESOURCE` canaries run before, during and after faults, and `DESCRIBE RESOURCE` confirms
  their effect.
- A canary is classified as acknowledged, refused or uncertain. An attempt stopped by its external
  bound counts as uncertain.
- After recovery, every node must agree whether each canary took effect. An acknowledged effect
  must exist, and a refused one must not.

**Healing and diagnostics.** A run heals every fault it owns before it captures diagnostics, on
every kind of exit, including `--keep` and an interrupted run.

### Process Faults

- **Graceful stop.** Pumba's `stop --time 720` gives a 720-second grace, the product's default
  ten-minute shutdown timeout and two more minutes for the save and the teardown. The proof has
  three parts:
  - The stop must produce Docker exit code 0 and the completed shutdown-phase log lines, with no
    `outcome=Disrupted`. A node that stopped any other way is a product finding, and the run goes
    on, so its verdict shows what the cluster kept. A node still running after its stop is an
    injection failure.
  - When every other node is a settled, uncordoned voter, the stopped node has a live
    replacement. Its log must then report `shutdown move phase finished outcome=Moved`: it handed
    every unit to the others through the leader before it exited, the leader included. A move that
    was refused, failed, never answered or not finished within the shutdown timeout is a product
    finding, because the unit would stay saved on the stopped node until it restarts.
  - A one-node stop has no replacement: it saves what it holds and reports
    `outcome=NowhereToMove`.

  A [stopped owner](#stopped-owner) or [bound group stop](#bound-group-stop) run judges itself how
  the moves ended. Its proof admits a stop that reports `outcome=Disrupted` (with exit code 1) or
  `outcome=NowhereToMove` (with exit code 0) for its moves, and still requires every completed phase
  line and no forced end.
- **Crash.** Pumba's `kill --signal SIGKILL`. The recording must hold a signal-9 kill event and a
  die event with exit code 137, and the container must stay stopped for the whole declared
  outage.
- **Pause.** Pumba's `pause`, which freezes the container through Docker. The proof has three
  parts:
  - Docker inspection must show the container paused, then running, without a process restart.
  - The target's pause and unpause events in the recording supply the actual interval. A short
    pause outside 0.8 to 2 seconds, a long pause outside 15 to 100 seconds, or the pause of a
    [paused subscriber](#paused-subscriber) outside 9 to 20 seconds, fails the experiment.
  - Recovery time is measured from the Docker unpause event, separately from the pause.
- **Restart.** Compose disables automatic restarts. The controller starts the same container ID
  explicitly and verifies its original image, named volume and address. It checks the final process
  start time against that explicit start, so a second crash cannot pass for recovery. After a kill
  of every node, one Docker call starts them all. A run with a [name server of its
  own](#network-and-addresses) starts `nervix-3` late instead: it asks Docker for it four seconds
  after the other two, and only once the server's log shows that it told both that `nervix-3` does
  not exist. The cluster gives a node up after ten silent seconds, so this restart may cost nothing.
  A run in which `nervix-3` started more than eight seconds after the others fails as an injection.
  The case directory keeps the server's log as `name-server.txt` and the measured delay as
  `late-start.json`.

### Network Faults

A partition writes a plan before anything is installed. The plan names the directed node links to
block and the Pumba rules that block exactly those links, and the runner checks that the rules
imply exactly the planned links. The plan takes one of three forms:

- **Isolation.** The rules sit on the other nodes: netem drops their packets to the isolated
  address, and iptables drops packets arriving from it. The isolation therefore still holds while
  the isolated container restarts.
- **One-way loss.** One netem rule on the sending node.
- **Quorum loss.** Each node gets one netem configuration that covers both of its peers.

A partition plan targets only node-to-node links. The broker, load, observer, CLI and probe
containers keep their routes. Seven scenarios install rules that are not a partition plan:

- [Backup Faults](#backup-faults) installs two netem rules, each on its own interface: an
  acknowledgement gate on the broker's egress to one node, and a rate limit on the leader's egress
  to the CLI's container.
- [Graceful Stop](#graceful-stop) installs the same acknowledgement gate on the broker's egress to
  the node that runs its emitters, as its slow destination, for at most about half a minute
  around a `STOP`.
- [Drained Expiry](#drained-expiry) installs that acknowledgement gate too, as a destination that
  is gone for about 70 seconds.
- [Restore Faults](#restore-faults) delays the leader's egress toward both followers with one netem
  rule. Its `leader-partition` fault then installs an ordinary isolation of the leader beside that
  delay, and an INPUT rule on the leader that drops what the CLI's container sends it. That is the
  one installation that keeps another fault on an interface, so the run checks the leader's
  interface itself: exactly the delay and the client rule.
- [Observed Handoff](#observed-handoff) and [Moved Partition](#moved-partition) delay every node's
  egress toward the two other nodes with one netem rule on each node. The broker and the CLI keep
  their speed.
- [Interrupted Copy](#interrupted-copy) delays the egress of one follower toward the other one with
  one netem rule while it copies a state there, and drops everything the other one sends back with a
  second rule, on that node's own interface, for 15 seconds at a time. The leader's links to both
  stay whole.
- [Stale Claim](#stale-claim) delays the egress of the holder toward the claimant by 1.2 s with
  one netem rule while a partition claim fetches state, and drops traffic both ways between the
  leader and the claimant with one netem rule on each of those two nodes so the leader takes over
  the claimant's partition while the slow fetch stays open.
- [Kept Records](#kept-records) delays the egress of one follower toward the two other nodes with one
  netem rule, while it alters its ingestor.

Installation follows a fixed sequence:

1. Every node interface must carry only its default qdisc and an empty INPUT chain, so faults are
   never stacked.
2. One Pumba container per node and rule kind, with its nettools helper, is dry-run against the
   exact node container and then started detached.
3. The runner reads each namespace's qdisc, u32 filters and INPUT rules until they match the plan
   exactly.

The runner then proves the effect with ICMP echo requests. For every directed node link, for the
verifier's route to each node, and for each node's route to the broker, it counts the requests the
receiving kernel accepted from one sender at a time. An intended link must accept none and every
other link must accept them. A Pumba exit without effective isolation therefore fails.

Healing also follows a fixed sequence:

1. The runner sends SIGTERM to every injector and requires exit code 0.
2. It requires every namespace back in its default state.
3. It measures the whole matrix open again.

### Link Degradation

A degradation profile applies one netem configuration to one directed link, the egress of the
sending node towards the fixed address of the receiver:

| Profile | Rule | Effect the run must measure |
| --- | --- | --- |
| `delay` | 180 ms | Average ICMP latency at least 100 ms above the healthy baseline, with at least 87.5% replies |
| `jitter` | 180 ms with 100 ms of normally distributed variation | Average latency at least 80 ms above the baseline and a spread of at least 70 ms, with at least 87.5% replies |
| `random-loss` | 30% independent loss | At least 7.5% loss and 12.5% replies, over 400 packets at 10 ms intervals |
| `burst-loss` | Pumba's four-state model, `p13=20`, `p31=15` | At least 7.5% loss, 12.5% replies, and at least two consecutive lost packets, over 400 packets at 10 ms intervals |
| `rate-limit` | 256 kbit/s | At least 75% replies, and a transfer at least twice as slow as healthy |
| `combined` | One `netem combine`: 180 ms delay, 60 ms jitter, 20% loss, 256 kbit/s | Average latency at least 80 ms above the baseline, at least 5% loss and 12.5% replies over 400 packets at 10 ms intervals, and a transfer at least twice as slow as healthy |

Before any fault, a run records a healthy ICMP and transfer baseline. Under a fault, it requires
the broker and every node's listeners to keep answering, but not their readiness. It also checks
two things against the plan: Pumba's exact selected container, and the single owned netem qdisc
and its peer filter. An installed qdisc alone cannot pass; the effect must be measured.

**ICMP samples.**

- The loss profiles, random, burst and combined loss, send 400 packets at 10 ms intervals. Every
  other profile, the healthy baseline and each healing check send 40 at 100 ms. Both send for about
  four seconds, and a sample that misses a reply waits one second more for it.
- The limits scale with the number sent. A large sample cannot turn four replies in forty into
  passing evidence, and a sample that is missing packets fails.
- Each ICMP sample runs in its own detached helper. Docker's start of the helper has a 60-second
  launch bound, and the sample then has its own 30-second bound, which a held start does not
  consume. Docker has been observed on GitHub-hosted workers holding a container's start for about
  30 seconds, which is why the two bounds are separate.
- The helper reports when its sample began and ended on the kernel uptime clock the controller also
  reads.
- `*.probe.json` keeps the launch, wait, ping, log and removal outcomes, with the launch and sample
  times. A failed observation names the stage that took the time and keeps the helper's raw
  streams, Docker's state for it and its Docker events from before its launch through its removal.
- Those events are a window of the run's [live event recording](#the-live-docker-event-recording),
  with its bounds in `*.helper-events.recording.json`. A launch can be held for its whole bound, and
  other runs sharing the daemon can meanwhile push the helper's creation out of the daemon's replay
  buffer.

**Sample size.** A loss floor is a claim about a random sample, so even a working fault misses it
with some probability. The larger sample keeps that probability negligible without lowering a
floor:

| Profile | Floor | Missed by a working fault, 40 packets | 400 packets |
| --- | --- | --- | --- |
| `combined` | 5% lost | 1.5 × 10⁻³, and 1.3 × 10⁻⁴ that it loses none | 1.1 × 10⁻¹⁸ |
| `random-loss` | 7.5% lost | 1.0 × 10⁻⁴ | 3.3 × 10⁻²⁹ |
| `burst-loss` | 7.5% lost | 9.6 × 10⁻⁴ | 4.8 × 10⁻²⁴ |
| `burst-loss` | 12.5% replies | 2.7 × 10⁻² | 1.3 × 10⁻¹⁰ |

Random and combined loss are independent per packet. Burst loss is Pumba's chain, which starts a
burst with probability 20% and ends one with 15%; its figures are for the less favorable of its two
states at the start of a sample. No other limit gives a working fault a comparable chance to fail:
a profile without loss need keep only 75% or 87.5% of its replies, and each latency limit sits far
below its rule's delay.

**The transfer.**

- The transfer sends 262,144 bytes through the pinned BusyBox netcat, with EOF half-close rather
  than an idle timeout. Sender and receiver share one 90-second deadline, which covers connection
  establishment, retransmissions, byte delivery and receiver completion.
- The receiver's launch, the Pumba dry run and the injector have the same 60-second launch bound as
  an ICMP helper.
- The sender records its kernel uptime just before connecting, and the receiver after counting the
  complete payload. Both must report the same boot identity and boot-time offset.
- `/proc/uptime` resolves 10 ms, so a duration's lower bound is its reported value less two clock
  ticks. The effect requires that lower bound under the fault to be at least twice the baseline's
  upper bound. This keeps the twofold contract under clock uncertainty, including a transfer inside
  one tick.
- A failed transfer is an observation failure that names both nodes and the receiver's address and
  port. Timing out the Docker client also removes its sender container.

**Healing.** SIGTERM heals each injector. The qdisc and ICMP latency must then return to their
healthy state.

These controller bounds never relax a product recovery deadline. Pumba parameters, hold times and
product deadlines do not change with the sample size. `just test-chaos-degraded-evidence` and
`just test-chaos-rate-probe` pin the counts, intervals and launch and sample bounds, and exercise
both sides of the inclusive thresholds.

The rate-probe self-test keeps its sender and receiver namespace owners alive until its cleanup
removes them. Their lifetime follows the whole control sequence, so a slow worker cannot expire a
namespace before a later control reaches it. Probe, sample and controller deadlines retain their
own bounds. Inside a verifier self-check it records its run label before it creates them and writes
its records into the check's evidence directory as it takes them, so when the check's deadline or
a signal ends it first, the check's controller still removes the owners and keeps the records; see
[The Verifier Self-Check](#the-verifier-self-check).

Like a run, the rate-probe self-test records its run label's Docker events live from before it
creates anything. While its stalled-launch control holds the helper's launch, volumes under a noise
label of their own publish 320 unrelated events, more than the daemon's replay buffer holds. The
control still requires the helper's creation and removal in the probe's record, from a covered
window of the recording, and it proves that a replay no longer holds that creation.

### Network Preflight

Before a network run creates its first node, the preflight proves the faults on this worker, within
120 seconds:

- A Pumba netem fault and an iptables fault must each block a throwaway canary container's gateway
  traffic.
- Each fault must heal on SIGTERM.

The pinned Pumba, nettools and probe images are already local from preflight, and Pumba's own helper
runs keep automatic pulling disabled. The rules inspection has a 30-second bound that includes the
Docker client and the helper's launch.

Netem installation is ready only after the inspection sees Pumba's `504d:` prio root, its
`5050:` leaf with 100% loss, and the destination classifier directing traffic to `504d:3`.
Pumba installs those parts separately. The existing 30-observation readiness loop waits for all
three before the blocked-traffic probe; a partial ruleset alone does not establish installation.

`diagnostics/network-preflight/` keeps the evidence:

- `result.json`, with the verdict, the failing stage, the original exit status, the elapsed time,
  helper identities and an independent cleanup outcome
- `operations.ndjson` and one numbered `operations/*.json` per command, written before the command
  starts, so an interrupted command stays identifiable beside its partial streams
- launch cidfiles, which keep a helper identifiable even when the Docker client fails after
  creating it

Cleanup removes only the run's canary, injector and the Pumba sidecars joined to run-owned
namespaces. It saves injector inspection and raw Pumba logs before removing a helper. A sidecar that
disappeared after enumeration is confirmed absent and recorded; a failed inspection of a
still-present sidecar fails cleanup.

The setup error reports the actual refusal. The runner does not infer that the worker lacks netem
or iptables from a Docker launch, inspection or timeout failure. Blocked traffic qualifies only
through BusyBox ping's missing-replies status. A Docker execution refusal or a command timeout is
no effect observation and fails with its own status. A helper that exited successfully does not
show that the Docker client finished within its bound.

`just test-chaos-network-preflight` qualifies the preflight itself with the pinned images. It works
in this order:

1. It prepares the pinned Pumba, nettools and probe images before it starts any fault.
   `image-preparation/<tool>/` records the reference, the inspection, any bounded pull and its
   confirmation, with native statuses and both streams. A preparation refusal ends the
   qualification before the first canary starts.
2. It verifies full-strength netem and iptables installation, blocked gateway traffic, SIGTERM
   healing and exact helper cleanup.
3. It runs its negative controls, each of which must fail with its own evidence:
   - an abrupt rules-inspection refusal
   - a real 30-second Docker-client timeout after the inspection helper exited
   - a failed injector-state inspection
   - a failed log retrieval and a failed cleanup
   - a Docker launch that created a canary before refusing
   - an injector that cannot start its nettools image
   - a sidecar that disappeared, as against one whose inspection failed while still present
   - a refused Docker execution of the blocked-traffic probe
   - a partial netem installation before its classifier, followed by the real injector's
     installation, blocked traffic and healing before the deliberate iptables inspection refusal

A control name, such as `probe-refusal`, runs that control with the live installation, effect and
healing check. `just chaos self-test` runs every control after the verifier checks, and CI runs them
once before each shard's timed suite, outside every scenario's budget. The recipe refuses an
existing evidence directory, so a stale launch cidfile can never become cleanup authority.
`just coverage-chaos-network-preflight IMAGE` adds the public runner's setup-error projection
against a built image, which ends before any node starts.

### Storage Faults

A storage fault breaks the storage under one node. A [storage stall](#storage-stalls) holds the
node's writes inside the kernel, and a [full volume](#full-volumes) refuses them.

#### Storage Stalls

A storage stall holds every write to a part of one node's storage inside the kernel. It touches
neither the node's process nor its image. `storage-faults.sh` owns it. The
[iceberg-commit-drop](#iceberg-commit-drop) scenario stalls a node's temporary files, and the
[slow-replica](#slow-replica) scenario a node's node database.

**The filesystem.** Before the nodes start, each node gets a filesystem of its own, an ext4 image in
the run directory's `storage/`. It holds 64 MiB unless the scenario asks for another size with
`--size-mib`; slow-replica asks for 256. A privileged helper of the pinned Ubuntu image mounts it
through a loop device with `noatime`. The helper binds `storage/` with shared propagation, so the
mount appears on the host. The scenario's overlay decides what the node keeps in the filesystem's
`node` directory:

- its temporary directory, `--node-temp-directory`, where an Iceberg emitter stages its rows;
- the directory of its node database, where a replica stores the checkpoints it receives. The
  consensus database and the resource store lie below that directory, and the overlay keeps both on
  ordinary volumes. While the filesystem is frozen, the node therefore still votes, answers and
  serves resources, and only its node database stands still.

The run reads the image's own user and gives it the `node` directory. The `probe` directory beside it
belongs to the runner.

**Freeze and thaw.** The helper freezes a node's filesystem with `fsfreeze`. From then on every
write to it, a file's removal included, waits in the kernel, while reads go on. The freeze is
proven when the kernel refuses a second freeze of the same filesystem as busy. The thaw is proven
when the kernel refuses a second thaw as invalid and the probe directory then takes a write and a
removal. A stall that is not proven fails the run as an injection failure.

**Preflight.** Before the run creates its first node, the preflight proves the stall on this
worker within 180 seconds. It prepares a filesystem, writes a file in it from a container of the
probe image, freezes it and starts a second container that removes the file. Three seconds later
that removal must still be waiting, with the file in place, and it must complete within ten seconds
of the thaw. `diagnostics/storage-preflight/` keeps each step's output and `result.json`. A worker
without loop devices, privileged containers or shared mount propagation fails there, with a setup
error.

**Healing.** On every kind of exit, the exit trap thaws every filesystem of the run before it reads
or stops a node, and records `diagnostics/storage-heal.txt`. Once the run's containers are gone,
`just chaos cleanup` thaws, unmounts and removes every filesystem of the run that the host still has
mounted, so a run interrupted before its own trap leaves none behind either.

#### Full Volumes

The [database-failure](#database-failure) scenario isolates one local database of `nervix-3` on a
size-limited tmpfs volume. [Node-owned file failure](#node-owned-file-failure) gives each node
separate volumes for resources and staging. The run-owned `volume-holder` container keeps the
volumes mounted across a node's exit and restart. Docker discards the contents of a tmpfs once
its last container releases it. These runs qualify recovery after a node process exits.

- **Fill.** A Docker exec in the holder writes one file into the volume with `dd` until the kernel
  refuses another byte. The fill must end with `No space left on device`, and the holder's
  filesystem statistics must then report no free block. The holder targets one run-owned volume
  by name.
- **Heal.** A Docker exec removes the file, and the volume must report free blocks again before
  the run starts the node. A run that ends any other way removes the file in its exit trap, before
  it starts a stopped node or captures diagnostics.
- **Proof of effect.** The fill holds until the run heals it. A node that keeps running is observed
  while the fill holds, and an observation in which the node's durable progress advances on the
  full volume means the fault did not take effect, which the verdict refuses to judge.

### The Live Docker Event Recording

Docker's buffer of recent events holds the daemon's most recent 256 events and is shared by every
container on the host. A replay through `docker events --since` returns only what remains of it, so
no verdict reads one.

Instead, before the run creates its first container, the controller starts a `docker events`
subscriber filtered to the run's label and places a labeled marker container. The recording starts
when the marker's creation appears in it. That proves the subscriber is live and that the daemon
stamps events on the controller's clock.

Each Docker-event check works on a window:

- The check closes its window with another marker and reads the window from the recording, for
  example a crash's kill and the node events through recovery, a pause interval, or a partition
  case's node events.
- Markers recorded in the stream must bracket the window, and `*.recording.json` keeps the bounds
  beside it.
- A recording that is missing, starts after a window opens, or ends before it closes fails the run
  as a controller failure. That includes a recording whose subscriber exited.

A failed link probe keeps its helper's Docker events the same way, as a window of the recording; see
[Link Degradation](#link-degradation). Its observation failure stands either way. When the
recording does not cover that window, the probe's record keeps the window's status instead of
events, and the window's bounds keep its verdict.

When diagnostics are captured, after every heal, a final marker closes the recording. The recording
must then cover the whole run within 64 MiB, and `diagnostics/docker-events.recording.json` keeps
its bounds. Because it holds the creation of every run-owned container, it is also the evidence of
[image attribution](#the-nervix-image-under-test). The subscriber of a controller killed before its
trap ran exits on its own, 15 minutes after the run's bound.

## Scenario Catalog

| Scenario | Nodes | Fault | Continuous load | Default records, bound |
| --- | --- | --- | --- | --- |
| `baseline` | 1 or 3 | None | None; one producer call | 24, 900 s |
| `backup` | 1 or 3 | A quiesced backup under load, verified offline and restored through the cluster as a stopped domain | 500 ms | 1,000, 1,800 s |
| `backup-cycles` | 1 or 3 | Eight quiesced backups under load, each verified offline, restored as a stopped domain and compared, with exact deduplicator and window verdicts | 500 ms | 1,000, 2,400 s |
| `backup-fault` | 3 | One fault against a quiesced backup: a SIGKILL of the state owner or the leader, or an isolation of the state owner, while an acknowledgement gate holds the cut; or a rolling restart while the archive streams | 1 s | 1,000, 2,400 s |
| `restore-fresh-cluster` | 3 | None; a quiesced backup restored with `RESUME` into a second three-node cluster | 1 s | 1,000, 2,400 s |
| `restore-fault` | 3 | One fault against a restore that a delay on the leader's links holds in staging: a SIGKILL of the leader, an isolation of the leader from its peers and the client, a SIGKILL of a state owner, or a SIGKILL of a state owner while a failed restore awaits reclamation | 1 s | 1,000, 2,400 s |
| `restore-volume` | 3 | Three concurrent restores of an archive holding 40 MiB guest saves, with every node's staging, storage and memory sampled | 1 s | 1,000, 2,400 s |
| `rolling-restart` | 1 or 3 | A graceful stop and restart of every node, leader first | 500 ms | 1,000, 1,200 s |
| `leader-crash` | 1 or 3 | SIGKILL of the leader | 500 ms | 1,000, 1,200 s |
| `follower-crash`, `ingestor-owner-crash`, `emitter-owner-crash` | 3 | SIGKILL of the role | 500 ms | 1,000, 1,200 s |
| `pause-resume` | 3 | Short and failover-length pauses of the leader and an execution owner | 1 s | 1,000, 1,800 s |
| `partition-recovery` | 3 | Follower, one-way, leader and quorum-loss partitions | 2 s | 1,000, 3,000 s |
| `degraded-links` | 3 | Six degradation profiles on one directed link | 750 ms, `--load-interval-ms` | 1,000, 2,400 s |
| `stale-follower` | 3 | An offline follower past log compaction | 1 s | 1,000, 1,800 s |
| `former-owner-restart` | 3 | A former owner restarted behind peer-side isolation | 1 s | 1,000, 1,800 s |
| `cluster-restart` | 1 or 3 | SIGKILL of every node | 1 s | 1,000, 1,800 s |
| `capability-roll` | 3 | A graceful stop and restart of every node, leader first, each starting with a lower interconnect relay receive bound in a container with a memory limit | 1 s | 1,000, 1,800 s |
| `parameter-return` | 3 | A graceful stop of a follower while `ALTER CLUSTER SET` commits a change, a start refused for naming the parameter as its own setting, and its return | 1 s | 1,000, 1,800 s |
| `parameter-live` | 3 | None; two `ALTER CLUSTER SET` changes applied live | 1 s | 1,000, 1,800 s |
| `prerequisite-refusal` | 3 | A graceful stop of a follower, a start with a Raft heartbeat outside the compatibility bound, and its return | 1 s | 1,000, 1,800 s |
| `credential-renewal` | 3 | None; four SIGHUP file reloads: unchanged files, interconnect credentials renewed from the run's authority, a key that does not match its certificate, and its correction | 1 s | 1,000, 1,800 s |
| `stateful` | 1 or 3; one node only with no fault or a cluster restart; `--inspect-state` three nodes with an owner crash | None, or a crash, pause or partition of the state owner, or a cluster restart | 1 s, and `state-load` at 1 s | 1,000, 2,700 s |
| `database-failure` | 3 | The stateful graph on `nervix-3` while its node database volume, or with `--fault consensus-volume` its consensus database volume, is filled; a node that keeps running is observed, then killed as planned | 1 s, and `state-load` at 1 s | 1,000, 2,700 s |
| `node-file-failure` | 3 | Full resource and staging volumes during a resource upload, a replica fetch and a restore upload, with one failed node at a time | 1 s | 1,000, 2,400 s |
| `repartition` | 3 | A change of the stateful parametrizer's partition count, declared or inherited, then none, or a crash of the node holding the moving keys or of the node claiming them before the change retires; or inherited sources grown one after the other, with a crash of that holder, that claimant or the leader while their counts disagree | 1 s, and `state-load` at 1 s | 1,000, 2,700 s |
| `endpoints` | 1 or 3; one node only with no fault or a cluster restart | None, or a crash or partition of the endpoint owner, or a cluster restart | 1 s, and HTTP endpoint intake at 250 ms | 1,000, 1,800 s |
| `binding-endpoints` | 1 or 3; one node only with no fault or a cluster restart | None, graceful owner stop/restart, owner crash/restart, or cluster restart | 1 s, and typed package submissions at 250 ms | 1,000 baseline records plus 400 binding records, 1,800 s |
| `binding-rate-limit-pause` | 3 | Graceful owner stop/restart, planned `RELOCATE` move, and owner `SIGKILL`/restart while multi-row batches exceed `RATE LIMIT 4 PER 1s BURST 4 PAUSE` | 1 s, and 16 eight-row batches (128 records) through the Python binding | 1,000 baseline records plus 128 binding records, 1,200 s |
| `lifetimes` | 1 or 3; one node only with no fault or a cluster restart; `--fill-data` three nodes with an owner crash | None, or a crash or partition of the state owner, or a cluster restart | 1 s, and `life-load` at 500 ms | 1,000, 2,700 s |
| `domain-time` | 1 or 3; one node only with no fault or a cluster restart | None, or each voter in turn crashed, paused, isolated or stopped, or a cluster restart | 1 s, and `paced-load` at 250 ms | 1,000, 2,700 s |
| `graceful-stop` | 3 | A domain `STOP` while records rest in every buffer and a slow destination holds a publish on the wire, then a `START` | 1 s, and two [burst loads](#burst-loads) of an acknowledged and an unacknowledged source | 1,000, 1,800 s |
| `stopped-intake` | 1 or 3 | None; a domain `STOP` while an ingestor without acknowledgements computes the route of 500 records it has read, and nothing else of the domain is in motion, then a `START` | 1 s, and three payloads of one unacknowledged source | 1,000, 1,800 s |
| `stopped-rate-limit` | 1 or 3 | None. A measured Kafka `SKIP` limit refuses a record at intake, and a domain `STOP` followed by `START` keeps the admitted orders. | 1 s, and three individual Kafka messages | 1,000, 1,800 s |
| `rate-limit-skip` | 3 | Owner `SIGKILL` after planned `STOP`/`START` and `ALTER`. A Kafka `SKIP` reader routes accepted records to output and excess records via `ON THROTTLED ERROR`; every record is strictly delivered or throttled. | 1 s, and 17 ordered Kafka messages across four phases | 1,000, 1,800 s |
| `rate-limit-pause` | 3 | Planned `STOP`/`START`, planned `RELOCATE`, `ALTER` (counting and bytes `PAUSE`), and owner `SIGKILL` while a Kafka `ACK PARALLEL` ingestor pauses and returns excess records. | 1 s, and 11 ordered Kafka messages across four phases | 1,000, 1,800 s |
| `stopped-poll` | 1 or 3 | None; a domain `STOP` while an ingestor without acknowledgements still reads the answer to a poll, and nothing else of the domain is in motion, then a `START` | 1 s, and three answers of one unacknowledged Prometheus source | 1,000, 1,800 s |
| `mixed-instability` | 3 | A seeded or explicit plan of the families above, alone and combined | 1 s | Twice the planned timeline plus 15 minutes of records, at most 20,000; the duration plus the larger of the duration and 20 minutes, at most 6 hours |
| `alteration-handover` | 1 or 3 | None; while a burst is in motion, an alteration replaces a deduplicator holding 6,000 branches, after `DOMAIN_DRAIN_TIMEOUT` is lowered to 1.5 s, or with `--replaces error-arm` a junction together with the reader of the relay its own error arm sends to | 1 s, and two burst loads per source | 1,000, 1,800 s |
| `acknowledgements` | 3 | Separate Kafka sources feed a small row and an oversized row into one junction collector; node 1 refuses the oversized row, which exceeds the receive bound node 2 announced, after the junction has handed the small row to its relay | 1 s, plus two scenario records | 24 baseline records, 900 s |
| `key-failures` | 3 | None; a deduplicator and a reorderer whose keys cannot be computed for every third record of the source without acknowledgements | 1 s, and one burst load per source | 1,000, 1,800 s |
| `correlator-comparison` | 1 or 3 | None; a correlator holds 60 orders while 72 payments arrive, 12 of whose keys cannot be computed | 1 s, and one burst load per source | 1,000, 1,800 s |
| `correlator-takeover` | 1 or 3 | SIGKILL of the node that runs two correlators while they hold 220 orders, whose payments arrive once another node, or the restarted one, runs them | 1 s, and one burst load per source | 1,000, 1,800 s |
| `relocate-leader-loss` | 3 | A SIGKILL of the leader at a seeded point of each of six moves of a deduplicator and a window processor between two followers | 3 s, and one burst load per source and round | 1,000, 2,400 s |
| `window-terminal` | 3 | `RELOCATE`, `DRAIN NODE`, a graceful restart and a quiesced backup and restore of an attached window, and results that fail downstream | 1 s, and five burst loads per source | 180, 1,800 s |
| `returning-branch` | 1 or 3 | SIGKILL of every node after a branch returned and its window saved a reading, while each processor's list of branches still names the key's former branch | 1 s, raised to 1 h and lowered again, and five burst steps of one source | 180, 1,200 s |
| `drained-expiry` | 3 | A destination that is gone for longer than the branches' TTL, while records rest in every kind of buffer, in a collector, in a reorderer and on `REQUIRED WAIT`; no node faults | 1 s, and one burst load of an acknowledged and of an unacknowledged source | 1,000, 1,800 s |
| `moved-branch` | 1 or 3 | SIGKILL of every node after new partitions took three window branches and four materialized rows over, while the next regular save of the window's lists of branches is an hour away and a fourth window branch still has to move; on three nodes the last one starts late, once the others were told that its name does not exist | 1 s, raised to 1 h and lowered again, and three burst steps of one source | 180, 1,200 s |
| `moved-branch --fault holder-crash` | 3 | The same moves, and SIGKILL of the node that holds every former partition before those save again, while the new ones run on the other two | 1 s, raised to 2 minutes, and three burst steps of one source | 180, 1,200 s |
| `moved-branch --fault claimant-loss` | 3 | SIGKILL of the node of a new partition that has just taken a second window branch over, and the loss of its volume, before that partition may tell its replica of the branch by itself. Its partitions go on from their replicas, and a new server takes the node's place | 1 s, raised to 1 h and lowered again, one state replica, and four burst steps of one source | 180, 1,200 s |
| `moved-branch --fault row-claimant-loss` | 3 | SIGKILL of the node of a new partition whose materialized rows the former partitions have just given up, and the loss of its volume, before the replica that confirmed those rows saves by itself. Its partitions go on from their replicas, and a new server takes the node's place | 1 s, raised to 1 h and lowered again, one state replica, and two burst steps of one source | 180, 1,200 s |
| `replaced-owner` | 3 | A pause of a window's owner that lasts until another node has replaced it, and SIGKILL of that node once the former owner is back as its replica | 1 s, and four burst steps of one source | 180, 1,200 s |
| `returned-replica` | 3 | The pause, return and SIGKILL of `replaced-owner`, while the node that owns the parametrizer's partition is touched by neither | 1 s, and four burst steps of one source | 180, 1,200 s |
| `missed-move` | 3 | A cut that separates the node of a window's partitions from both others while new partitions take four of its branches over | 1 s, and four burst steps of one source | 180, 1,200 s |
| `missed-inherited-move` | 3 | Cuts that separate the node of a window's partitions from each of the others while new partitions take four of its branches over, and that end one after the other | 1 s, and five steps of one source | 180, 1,200 s |
| `missed-rows` | 3 | A cut between the node of a relay's rows and the owner of one partition's list, within it a second one of some seconds between the first node and the third, and a `SHOW` and a `DELETE` of these rows before the first cut ends | 1 s, and three steps of one source | 180, 1,200 s |
| `lost-list-owner` | 3 | A cut keeping a moved branch off the new partition's replica, followed by SIGKILL and volume wipe of the new partition's owner so it fails over without that branch while periodic reconciliation is spaced apart, and a `SHOW` and a `DELETE` immediately after failover | 1 s, and three steps of one source | 180, 1,200 s |
| `restarted-replica` | 3 | SIGKILL of the node that keeps the copies of a window and of a source's position, twice, with its link from the leader cut in between, so that the first run can't take its owner's offers and the second can, and then SIGKILL of the owner, with one state replica | 1 s, and four burst steps of one topic | 180, 1,200 s |
| `blocked-replica` | 3 | A one-way cut from the materialized relay's owner to one of its two replicas while the leader reaches both and membership keeps all three nodes live, three new rows written per branch during the cut, and then SIGKILL of the owner, with two state replicas | 1 s, and five burst steps of one topic | 180, 1,200 s |
| `stopped-owner` | 3 | A graceful stop of the node that runs a window and a placement group whose copies another node keeps, 300 ms away, while readings go on arriving, with one state replica | 1 s, `state-load` at 50 ms, and one burst step of the same topic | 180, 1,200 s |
| `bound-group-stop` | 3 | A graceful stop of the node that runs both a node-rule-bound placement group (pinned to its unique zone tag) and an unrestricted window whose copy another node keeps, 300 ms away, while readings go on arriving, with one state replica | 1 s, `state-load` at 50 ms, and one burst step of the same topic | 180, 1,200 s |
| `replaced-state` | 3 | SIGKILL of the node of a window, a deduplicator, an inferencer and a WASM guest after the state of each was replaced while the domain ran, with one state replica: a schema change taken back, another key, another model version, a guest state reset | 1 s, and six burst steps of one source | 180, 1,200 s |
| `surviving-copy` | 3 | SIGKILL and restart of an owner and then of one of its two replicas; later that replica is down while the last version is saved, and the owner is killed and recorded lost once the replica is back | 1 s, and for each version a burst of two profiles and one of a record | 180, 1,800 s |
| `missing-copy` | 3 | SIGKILL of an owner, which is recorded lost, whose graph was installed while both other nodes were cordoned | 1 s, and for each version a burst of two profiles and one of a record | 180, 1,800 s |
| `equal-copies` | 3 | SIGKILL of an owner, which is recorded lost, whose graph was installed while one of the two other nodes was cordoned, so that its replicas joined one after the other | 1 s, and for each version a burst of two profiles and one of a record | 180, 1,800 s |
| `replaced-replica` | 3 | SIGKILL and restart of an owner; then SIGKILL of its only replica, which is recorded lost and replaced; then SIGKILL of the owner, which is recorded lost | 1 s, and two burst steps of one source | 180, 1,800 s |
| `wasm-replica-loss` | 3 | SIGKILL of the only node that holds a copy of a WASM processor's state, while no other node can take its place | 1 s, and four burst loads of an unacknowledged and an acknowledged source | 180, 1,200 s |
| `wasm-reset-owner-loss` | 3 | SIGKILL of the node that runs a WASM processor, ten seconds after an operator reset two of its branches and more records followed | 1 s, and eleven burst loads of an unacknowledged and an acknowledged source | 180, 1,200 s |
| `wasm-change-before-failover` | 3 | SIGKILL of the node that runs an ungrouped WASM processor while a tight loop commits unrelated schema changes before failover | 1 s, and three burst loads of an unacknowledged and an acknowledged source | 180, 1,200 s |
| `held-rows` | 3 | SIGKILL of the node that runs a reorderer while the reorderer holds 1,000 notifications that arrived out of order, with one state replica | 10 min, and one burst load per source | 1,000, 1,800 s |
| `resumed-owner` | 3 | A pause of the node that runs a junction and the relays around it, while the error arm of the junction's route holds 1,000 failed orders. The pause lasts until the other nodes have taken the four over, and the node then gives them up | 1 s, and one burst load of an unacknowledged source | 1,000, 1,800 s |
| `lost-relay-owner` | 3 | A SIGKILL of the node that owns the downstream output relay and a detached consumer of the `CAPACITY 1` upstream relay, followed immediately by single-record orders saturating the upstream relay behind a staying junction before failover commits | 1 s, and one burst load of an unacknowledged source | 1,000, 1,800 s |
| `relocated-chain` | 3 | Four rounds of `RELOCATE` while readings cross a slow link on their way to a window: a collecting junction together with the window it feeds, from two nodes, and a window alone | 1 s, and burst loads of one acknowledged and two unacknowledged sources | 180, 1,800 s |
| `relay-holds` | 3 | `RELOCATE` of a full partitioned relay to the node of its sources and away again, `DRAIN NODE` of its owner, a graceful stop and start of the node that keeps a state replica of its reader, and `ALTER DEDUPLICATOR` of that reader | 1 s, and burst loads of an acknowledged and an unacknowledged source | 1,000, 1,800 s |
| `moved-timers` | 3 | Six rounds of one `RELOCATE` of a window whose results fall due one after another while it moves | 1 s, and 900 payloads per round one by one from a source without acknowledgements | 180, 1,200 s |
| `stopped-timers` | 3 | None; 180 ms on the link from the leader to the window's node while eight rounds sweep `STOP` and `START` across the confirmation-to-teardown gap of a window behind a slow-flushing junction | 1 s, and 12 payloads per round at once from a source without acknowledgements | 180, 1,200 s |
| `unplaced-reader` | 3 | Surviving nodes are cordoned and the emitter's node stops so the emitter is unplaced (`owner=-`) while 50 records per source arrive; uncordoning the leader restores placement | 1 s, and warmup, paused and post-restore bursts from an acknowledged and an unacknowledged Kafka source | 180, 1,200 s |
| `prometheus-exposition` | 3 | Pumba `SIGKILL` and restart of the node owning a `PROMETHEUS EXPOSITION EMITTER` while an interval scraper queries every node's `/metrics` endpoint every 250 ms | 1 s baseline, plus warmup (40), post-failover probe (5), and post-failover confirmation (15) bursts to Kafka | 180, 1,200 s |
| `moved-relay-order` | 3 | `DRAIN NODE node-1` moves an unpartitioned `CAPACITY 1` relay from node 1 to node 2 while an HTTP emitter on node 3 is held on its first request; then paced draining races ten reverse-ordered bursts from node 2 | 1 s, and two 200-branch waves (400 records) from an unacknowledged Kafka source | 1,000, 1,800 s |
| `observed-handoff` | 3 | None; 25 ms on every link between two nodes while one transaction moves a Kafka reader's 32 instances and makes the leader observe their topic again, three times | 1 s, and a burst of one record per partition before and after every change | 180, 1,200 s |
| `moved-partition` | 3 | None; 25 ms on every link between two nodes while `DRAIN NODE` moves the partition that owns the branches of a parametrizer, three times | 1 s, and before every drain a burst of 400 new customers' payments per source, all of them sent again at the end | 180, 1,200 s |
| `moved-rows` | 3 | None; 180 ms on the link from the leader to a follower while a declared parametrizer goes from 4 to 12 partitions and `DRAIN NODE` moves the new partitions of a materialized relay from the leader to that follower | 1 s, and a burst of an order for each of 4,000 customers before the change and after it | 180, 1,800 s |
| `interrupted-copy` | 3 | The link between a deduplicator's node and its replica drops while the replica's first copy is on its way, and again under each further copy that starts, up to four times; then SIGKILL of the deduplicator's node, with one state replica | 1 s, and a burst of 4,000 payments before the first copy, all of them sent again after the loss with 200 new ones | 180, 1,200 s |
| `stale-claim` | 3 | A holder's egress toward a claiming follower is delayed by 1.2 s while a partition claim fetches state; the claimant is isolated from the leader until the leader takes over its partition and processes 200 new payments, returns as a replica to copy that newer state, the delay heals so any stale fetch finishes, and SIGKILL takes the leader | 1 s, and 6,000 payments before partition growth, 1 trigger payment, 200 takeover payments, and those 200 repeated with 50 fresh ones | 180, 1,200 s |
| `long-catalog` | 3 | SIGKILL of a quiet deduplicator's initial replica, replacement by the third server with `--state-replica-catch-up-pages-per-pass 1`, then SIGKILL of the owner, with one state replica | 1 h, and a burst of 64 customer branches before the first loss, all of them sent again after the owner loss with 8 new ones | 180, 1,200 s |
| `traded-keys` | 1 or 3 | None; a declared parametrizer goes from four to six partitions and back, so that two pairs of partitions take keys over from each other | 1 s, and bursts of one reading for each of 384 customers from an acknowledged and an unacknowledged source before and after each change | 180, 1,200 s |
| `new-keys` | 3 | None; a declared parametrizer goes from four to twelve partitions, and once the change ended `DRAIN NODE` empties the node with most of the first four | 1 s, and bursts from the same two sources: readings of 96 customers before the change, after it and after the drain, and then of 288 customers no partition knows | 180, 1,200 s |
| `late-switch` | 3 | 100% loss on `broker -> fast` during emitter drain, plus 7 s `netem` delay on `leader -> late` after entity hold engages so `late`'s 16 s hold expires before `late` installs `SET PARTITIONS 8` | 1 s baseline, plus new HTTP customers posted to `late` across the switch window, then every accepted customer posted a second time | 180, 1,200 s |
| `failed-swap` | 3 | 100% loss on `broker -> claimant` re-armed after the entity gate completes, while 11 s `netem` delay on `leader -> claimant` lets `claimant`'s entity hold expire so `swap_out` stalls and times out `DOMAIN_DRAIN_TIMEOUT` during the 8 → 4 shrink | 1 s baseline, plus 3-reading windows opened for 4 moving branches on `holder` before the shrink and completed after `claimant`'s retry commits | 180, 1,200 s |
| `grown-topic` | 1 or 3 | None; a Kafka topic goes from four to eight partitions, and an inherited parametrizer follows it while the orders of every customer arrive from two partitions | 1 s, and five bursts of an order for each of 64 customers, one before the topic grew and four after it | 180, 1,200 s |
| `twice-grown-topic` | 1 or 3 | None; a Kafka topic goes from four to eight and then to sixteen partitions, and an inherited parametrizer follows both growths while each customer's orders span three partitions | 1 s, and six bursts of an order for each of 64 customers, one before the growths and five after them | 180, 1,200 s |
| `grown-timers` | 1 or 3 | None; a Kafka topic goes from four to eight partitions, 40-second time windows close in the former partitions before any new order arrives, and half the customers then send a repeated and a new order in their new partitions | 1 s, and two bursts of orders for 64 customers, one before the topic grew and one after the windows close | 180, 1,200 s |
| `restarted-partition` | 1 or 3 | Rolling graceful restart of every node after 64 customers move to new partitions while 4 quiet anchors keep the transition open | 1 s, plus placed rounds before growth, after growth, after restart (older orders in former partitions, repeated and new orders in new partitions), and anchor move | 180, 1,200 s |
| `reset-moving-keys` | 1 or 3 | None; `DELETE WASM PROCESSOR ... STATE counters` while a declared parametrizer goes from four to six partitions and back and its customers move, in three to six rounds, and two or three more such changes without a delete | 1 s, and bursts of one reading for each of 384 customers from an acknowledged and an unacknowledged source, at each delete, after it, and after each change without one | 1,000, 1,200 s |
| `wasm-state-delete` | 1 or 3 | None; `DELETE WASM PROCESSOR ... STATE counters WHERE branch.branch_name = 'target'` clears one branch while part of its input is parked on `REQUIRED WAIT` and under steady concurrent `MODE NO ACK` and retrying `MODE ACK` load | 1 s, and steady bursts across two branches (`target` and `sibling`) from `MODE NO ACK` and `MODE ACK` Kafka sources | 1,000, 1,200 s |
| `backup-moving-keys` | 3 | None; 180 ms on the link from node 1 to node 3 while a declared parametrizer goes from four to six partitions and a quiesced backup is made, which is then restored as a running copy | 20 s, and two bursts of an order for each of 1,536 customers around one that repeats the first order of 256 of them | 180, 1,800 s |
| `paused-endpoint` | 1 or 3 | None; thirty statements, one at a time, that each pause the domain of an HTTP endpoint and rebuild it | 1 s, and HTTP posts at about 200 a second, each sent once | 180, 1,200 s |
| `stopped-requests` | 1 or 3 | None; twelve `STOP`s of the domain of an HTTP endpoint, each while every node decodes a request whose sender waits for its outcome, with a `START` after each but the last | 1 s, and one HTTP request after another from each of three senders | 1,000, 1,200 s |
| `stopped-confirmations` | 3 | None; four `STOP`s of a domain whose emitter delivers on one node while the Kafka source that waits for the outcome runs on another, with 180 ms on the link the acknowledgements return over | 1 s, and a burst of twelve records before each round | 180, 1,200 s |
| `stopped-retry` | 3 | None; four `STOP`s of a domain whose HTTP emitter retries behind a 503 destination on one node while the acknowledged Kafka source runs on another, with 280 ms from the leader to the emitter's node while the destination recovers during teardown | 1 s, and a burst of one record before each round | 180, 1,200 s |
| `iceberg-commit-drop` | 1 or 3 | A [storage stall](#storage-stalls) of the Iceberg emitter's node, during which the catalog applies the commit of every record and `DROP EMITTER` follows | 1 s, and eight HTTP posts at once, each sent once and waiting for the table | 300, 1,200 s |
| `snowflake-appends` | 1 or 3 | Lost, cut, refused and late answers about the inserts of two Snowflake emitters, and slow inserts, while the run moves and alters them, rotates their client's RSA signing key via `REBIND RESOURCE` during a pending write, makes three `STOP`s and, on three nodes, stops and starts their node in order | 1 s, and HTTP posts from sixteen senders, each sent once and waiting for both tables | 1,000, 1,200 s |
| `elasticsearch-rollover` | 3 | A planned move of an attached Elasticsearch stream emitter overlaps a rollover of its stream | 1 s, and 512 HTTP posts that each wait for their write to settle | 1,000, 1,200 s |
| `bigquery-renewal` | 3 | Two BigQuery emitters renew their access every fifteen seconds while the service that grants it is unavailable, the permission is withdrawn, the emitters move and their node drains | 1 s, and HTTP posts from four senders, each sent once and waiting for both tables | 1,000, 1,200 s |
| `full-staging` | 1 or 3 | An orderly stop and start of the node that owns a materialized relay, whose saved copies need more room than the node's snapshot staging area has | 1 s, and three steps of rows and lookups of 32 branches, the lookups from a source without acknowledgements | 180, 1,800 s |
| `paused-subscriber` | 3 | A ten-second pause of the node a client subscribes through, while the relay it follows runs on another node | 1 s, and `subscribed-load` at 200 ms | 180, 1,200 s |
| `state-defaults` | 3 | None; two junctions whose materialized-state defaults fill a `U8` and an `F32` field and leave a null, while no record of that state arrives | 1 s, and one burst load per source | 1,000, 1,200 s |
| `slow-replica` | 3 | A [storage stall](#storage-stalls) of the node database of the node that keeps the one replica of a WASM processor's state, for 45 seconds, three times the `ACK TIMEOUT` of the source | 1 s, and three bursts of one source: before, during and after the stall | 1,000, 1,200 s |
| `kept-connections` | 1 or 3 | None; on three nodes up to 200 alterations that replace the ingestors of three WebSocket endpoints and an HTTP endpoint and outlast their pause, then thirty statements, one at a time, that pause and rebuild the domain or drop one of the ingestors that answer | 1 s, and up to 80 WebSocket frames and 20 posts a second through each node, each sent once | 1,000, 1,800 s |
| `kept-records` | 3 | The packets of one follower reach the other nodes 500 ms late, while up to 200 alterations replace the ingestor that reads an MQTT topic and outlast its pause | 1 s, and an MQTT load of up to 100 records a second, each published once | 1,000, 1,800 s |
| `crowded-relays` | 3 | None; a server with 1 GiB of memory owns sixteen relays, and two sources on the other nodes send to all of them at once, while it has room for three deliveries at a time | 1 s, and one burst load of an acknowledged and an unacknowledged source | 180, 1,200 s |
| `many-rows` | 3 | None; a server with 1 GiB of memory hands on a batch of 800,000 small records, more than it can follow at once, and takes one of 260,000, longer to describe than it can read at once, and one of 16,000 records with lists, larger than it can take at once | 1 s, and one burst load of an acknowledged and two unacknowledged sources | 1,000, 1,200 s |
| `crowded-links` | 3 | None; a client confirms deliveries and submits batches through one server to another whose memory for what other servers send is full for five seconds | 1 s, and the client's own batches | 1,000, 1,200 s |
| `crowded-sender` | 3 | A link held to 32 Mbit/s, over which a server with 1 GiB of memory sends a large batch to each of sixteen relays on another server with 1 GiB at once, more than both servers' memory for deliveries holds | 1 s, and one burst load of an acknowledged and an unacknowledged source | 600, 1,200 s |
| `hostname-handover` | 3 | A follower isolated from the other nodes while two hostnames pass from one domain to another, one release and one claim each, and healed once both claims are answered | 1 s, and HTTP posts at up to 240 a second to the isolated node and 160 a second to the other two, each sent once | 1,000, 1,800 s |

A fixture runs out when the load has produced its last record, so its size bounds how long faults
can be observed:

- In the crash scenarios, a smaller `--records` can exhaust the load before the fault is verified,
  and the run then fails as a setup limit.
- Degraded links refuse, up front, a fixture too short for the healthy baseline and each selected
  profile's fault window. The check does not budget each profile's recovery, so a fixture that
  passes it can still run out during a slow recovery, which also fails as a setup limit.
- Mixed instability sizes its fixture from its plan.

### Baseline

```bash
just chaos run baseline --image nervix:al2023
just chaos run baseline --image nervix:al2023 --nodes 1
```

The baseline proves the deployment and the external verifiers before any fault is introduced. On
three nodes it places the ingestor, relay and emitter on three different nodes, so every record
crosses two node boundaries; on one node all three run on `node-1`. It produces its fixture,
reconstructs the accepted input from Kafka and requires an exact ledger with no duplicate. It
requires the consumer group to be committed through the input boundary. It also requires the
public metrics to count every record along the path:

- the ingestor's node, `node-1`, sent each record to the relay
- on three nodes, the relay's node received each one for the relay
- the emitter's node received each one for the emitter

`results/remote-path.json` records the owners and the metric evidence, and `results/baseline.json`
the verdict.

Before it deploys traffic, a standalone baseline executes its verifier self-check, which takes
minutes on a loaded worker. In a suite that check executes once, before the first run, within the
shard's [preparation budget](#shard-budgets), so a baseline entry's budget funds only its
execution: 180 seconds for the one-node baseline and 240 seconds for the three-node baseline, the
suite budgets of 3 and 4 minutes. Everything the baseline did after its verifier self-check,
teardown included, took 30 to 37 seconds on GitHub-hosted workers in the nightly soak of 22
October. These allowances change no product deadline, no output-stability window and no ledger
assertion.

### Backup Under Load

```bash
just chaos run backup --image nervix:al2023
just chaos run backup --image nervix:al2023 --nodes 1
```

This scenario installs the baseline graph with the Kafka ingestor's
`OFFSET BY CONSUMER GROUP 'chaos_baseline' START AT EARLIEST` replaced by `OFFSET BY DOMAIN`. The
run therefore uses domain-owned Kafka offsets, and the archive must hold those offsets as well as the branch lifecycle
state. A fixture without exactly one such clause stops the run with a setup error before the graph
is installed. Every verifier self-check derives the backup graph the same way, so a fixture change
that breaks this run fails every scenario's self-check.

The run proceeds in order:

1. It observes healthy ingestor and emitter progress.
2. While the load continues, the packaged CLI creates a quiesced archive of the domain. The report
   must show a completed quiesced cut.
3. The packaged CLI verifies the archive offline with `DESCRIBE BACKUP`. It must name the domain and
   its quiesced cut, and hold branch lifecycle state and the acknowledged Kafka domain offsets.
4. Through the cluster, the packaged CLI restores the archived domain as the new, stopped domain
   `chaos_restored`, backs that domain up and describes its archive offline. The run compares the
   two archives' public checkpoint identities, revisions, branch counts and exact Kafka positions.
   The run never starts the restored domain, while the input traffic continues.
5. After the cut, the runner requires renewed ingestor and emitter progress, stops the producer and
   checks the exact ledger, counting replay duplicates separately.

`results/backup-progress.json` records the cut's engagement and release times and its freeze
duration. `backup/` keeps both archives, both backup reports, the restore report, both archive
descriptions and the compared state inventories. This workload exercises one-node and three-node publication. The large guest-save and
post-`START` branch-isolation workloads run in the Cucumber and diagnostic suites.

### Backup Cycles

```bash
just chaos run backup-cycles --image nervix:al2023
just chaos run backup-cycles --image nervix:al2023 --nodes 1
```

This scenario alternates eight quiesced backups and restores with continuous acknowledged Kafka
traffic. Beside the [backup graph](#backup-under-load), it installs `fixtures/backup-state.plexus`: an
attached deduplicator and a detached window processor on the graph's parametrized relay, each with its
own output topic.

- **The deduplicator** keys each branch's records by their sequence modulo 30. Exactly the records
  below sequence 30 are therefore unique, and every later record repeats a key its branch has seen.
- **The window** closes over twelve consecutive records of a branch.

Each cycle proceeds in order:

1. It waits for new acknowledged output.
2. The packaged CLI takes a quiesced backup and verifies the archive offline.
3. It restores the archive as the stopped domain `chaos_cycle_N` and backs that domain up again.
   For every lifecycle, offset, deduplicator and window checkpoint, it compares the public
   checkpoint identity, revision, branch count and exact Kafka position with the cycle's own cut.
4. It requires the archive's acknowledged `chaos_input` offset to be at or past the previous
   cycle's, so a cut never moves the domain's committed position back.

After the final input boundary, `verify-backup-state.sh` judges the deduplicator and window outputs
against the accepted-input ledger:

- every unique record and every closed window must appear
- every copy must equal its expected value
- nothing else may appear

A cut that lost or doubled a key or a retained row therefore fails the run. The verdict goes to
`results/backup-state.json`. The run then checks renewed traffic and the exact accepted-input ledger,
counting identical replays separately.

`backup-cycles/cycles.ndjson` records each cycle's freeze, backup command time, restore-and-compare
time and archive size. `results/backup-cycles-progress.json` records the freeze's minimum, median
and maximum.

### Backup Faults

```bash
just chaos run backup-fault --image nervix:al2023 --fault owner-crash
just chaos run backup-fault --image nervix:al2023 --fault leader-crash
just chaos run backup-fault --image nervix:al2023 --fault owner-partition
just chaos run backup-fault --image nervix:al2023 --fault rolling-restart
```

This scenario injects one fault into a quiesced backup under acknowledged Kafka traffic. It places
the backup graph across the three nodes:

- the Raft leader coordinates the backup
- one follower owns the ingestor and its relay, the domain's Kafka offsets and the branch lifecycle
  state
- the other follower runs the emitter

Before injecting a fault, the controller waits for nine successful Kafka transport acknowledgements
from the placed ingestor, as shown in its metrics. Every successful archive must still contain a
next offset of at least nine. A row visible at the output broker can still be awaiting an
acknowledgement.

For the first three faults, an acknowledgement gate holds the cut open until the fault lands:

- **The gate.** Pumba netem on the broker drops every packet the broker sends to the emitter's
  node. The broker appends the batch the emitter publishes, but the emitter receives no
  acknowledgement. The ingestor's sequential acknowledgement then holds every later record behind
  it, and the cut's drain waits for that admitted publish.
- **Why it sits on the broker.** A node's interface carries only the fault itself, so a partition
  plan never overlaps the gate.
- **Injecting the fault.** The run first waits until the output stays unchanged across two
  observations while the ingestor runs at least two records ahead. It then starts the backup
  through the emitter's node with a 30-second quiesce timeout. Once `DESCRIBE INGESTOR` reports
  `status: quiesced` and `quiesce state: domain pause`, it injects the fault, so the fault always
  lands inside a held cut.
- **Lifting the gate.** While the fault holds, the run records the input and output boundaries
  and lifts the gate, leaving the fault as the only obstacle. A cut the gate holds past its quiesce
  timeout fails. A publish held past the graph's 30-second `ACK TIMEOUT` is retried, and the ledger
  admits the retry as a replay.

The faults:

- **`owner-crash`** SIGKILLs the state owner and starts the same container again after the
  outage.
- **`leader-crash`** SIGKILLs the leader, which is the backup's coordinator, and starts it again.
- **`owner-partition`** isolates the state owner from both peers for 35 seconds, longer than the
  quiesce timeout, with rules on the peers, and then heals it.
- **`rolling-restart`** sets up a long download, then restarts every node while it streams:
  - It uploads an incompressible 16 MiB resource, so the archive carries it.
  - Before the CLI starts, it rate-limits the leader's packets to the CLI's container to
    512 kbit/s. Each 256 KiB download frame then takes four seconds, and the stream lasts
    minutes.
  - While the archive streams, it stops each follower gracefully in turn, and requires the
    download to keep growing while each is down.
  - It then stops the leader, which holds the archive.
  - The rate limit lived in the network namespace that the stopped leader container released.
    The run therefore kills its injector instead of asking it to remove rules from a namespace
    that no longer exists, and requires the restarted leader's interface to be back in its default
    state.

The fault backup must end in an outcome the backup contract allows:

- **Refusal.** The CLI reports a `backup failed:` reason, and neither the destination nor the
  client's `.nervix-backup-` staging file is left behind.
- **Completed archive.** It must verify offline, restore and compare like the
  [plain backup run](#backup-under-load).
- **After a leader crash.** The cut must have been engaged after the crash. A leader-tenure change
  refuses the archive of the cut it interrupts, and the new leader runs the backup again under the
  same execution reference.
- **Cut released too early.** A completed archive whose cut released before the gate began to lift
  breaks the drain contract, because the gate still withheld an admitted publish.
- **Interrupted download.** The failure must carry the backup's execution reference, and recovering
  by that reference must report that the restarted holder no longer retains the archive.

Whatever the outcome, the cluster must settle, the ingestor and the emitter must move past the records
the fault found, and a fresh backup must verify offline, restore and compare. A product violation is
a recovery finding: the run still reaches the final exact ledger, then fails with every finding.

`results/backup-fault-progress.json` records:

- the placement, the outcome, the execution reference and any failure code
- the timings of the backup's start, the observed cut, the fault, the gate's lifting and the
  backup's end
- an isolation's installation, verification and heal, and the cluster's recovery
- the fresh backup's freeze, the time its command took to cut, assemble and download the archive,
  and the archive's size

For `rolling-restart` the archive carries the 16 MiB resource, so the download time measures the
archive's throughput to the client. `backup-fault/` keeps the fault's own evidence.

### Restore Into A Fresh Cluster

```bash
just chaos run restore-fresh-cluster --image nervix:al2023
```

After a quiesced backup under acknowledged Kafka traffic, the run stops the original domain and
waits until its output has not moved for five seconds. It then starts a second Compose project,
`compose.fresh-cluster.yaml`, on the run's network:

- three nodes, `fresh-1` to `fresh-3`, served by `nervix-fresh-1` to `nervix-fresh-3`
- its own cluster ID and volumes
- certificates issued by the run's CA

Through the packaged CLI, the run restores the archive into that cluster with `RESUME`. The restored
ingestor must run on a fresh node, and the fresh cluster must keep consuming the same topics. Two
verdicts follow:

- **Kafka continuity.** The first record the fresh cluster emits must be the source record at the
  archived offset, and the records it emits must be exactly the source records from that offset
  onward. The run's final ledger covers both clusters' output, counting identical replays
  separately.
- **Deduplicator and window continuity.** The domain carries the deduplicator and window of
  `fixtures/backup-state.plexus`. The restored keys must keep suppressing the keys seen before the
  backup. Each window the cut left partly filled must close in the fresh cluster over rows from
  both sides of the backup. The `verify-backup-state.sh` verdict of
  [Backup Cycles](#backup-cycles) judges both clusters' deduplicator and window outputs together.

`results/restore-fresh-cluster-progress.json` records:

- the archived offset and the original output boundary
- the fresh cluster's leader
- the startup, restore and restore-to-running times

`restore-fresh/` keeps the restore's own evidence. On a [diagnostic image](#diagnostic-images), the
fresh nodes record and qualify their deadlock evidence like the original nodes. The exit trap
captures the fresh project's Compose logs beside the original project's.

### Restore Faults

```bash
just chaos run restore-fault --image nervix:al2023 --fault leader-crash
just chaos run restore-fault --image nervix:al2023 --fault leader-partition
just chaos run restore-fault --image nervix:al2023 --fault owner-crash
just chaos run restore-fault --image nervix:al2023 --fault reclamation-owner-crash
```

This scenario injects one fault into a restore while the restore stages runtime state, and judges
the outcome against the restore contract of
[Backup And Restore Architecture](./backup-and-restore-architecture.md#failure-semantics-at-every-boundary).
The domain
carries the graph of [Backup Cycles](#backup-cycles) and `fixtures/restore-state.plexus`:

- a Kafka ingestor with domain-owned offsets, which reads `chaos_padded_input`
- the detached WASM processor `chaos_padded`, parametrized like the baseline relay, whose guest
  `fixtures/wasm/padded-state-wat.sh` writes for the run. The guest saves exactly 2 MiB of
  pseudo-random bytes for every branch and emits nothing

The deployment keeps one state replica, so every guest save stages on an owner and a replica.

The run prepares the restore in order:

1. It starts the load, publishes one record for each of the three branches to
   `chaos_padded_input`, and waits until `SHOW WASM PROCESSOR chaos_padded STATE header FORMAT JSON`
   lists every branch, with its newest save on its owner's disk and on its replica.
2. It takes a quiesced backup under the load and verifies it offline, as in
   [Backup Under Load](#backup-under-load). The archive must also hold the 2 MiB each branch's guest
   saved. A stored save is somewhat larger, because the server keeps the branch's lifetime and
   pending timers [with those bytes](./wasm-state.md#what-is-saved).
3. It starts the node sampler of [Restore Staging Volume](#restore-staging-volume) and reads the
   settled leader and followers.
4. It holds staging open with a delay. Pumba netem on the leader's egress toward both followers
   delays every packet by 100 ms, and the runner reads the leader's qdisc until it shows exactly
   that delay. The coordinator sends a checkpoint to a remote owner in ordered 64 KiB chunks, each
   awaited, so a guest save takes more than ten seconds to stage on a follower.
5. It starts the restore through the packaged CLI in the background, as the stopped domain
   `chaos_restored`. It injects the fault only once a follower's `nervix_restore_staging_bytes`
   reports staged bytes. A restore that ends first fails the run as an injection failure.

The faults:

- **`leader-crash`** restores through a follower and SIGKILLs the leader, the restore's coordinator,
  while it stages. The hold lived in the killed container's network namespace, so its injector is
  killed. The leader starts again after the outage. The CLI sends the archive again to the next
  leader under the same execution reference, and the next leader resumes the restore from its first
  step not recorded.
- **`owner-crash`** restores through the leader and SIGKILLs a follower that holds the restore's
  unpublished staging, then starts it again. The hold is lifted while the follower is down. The
  coordinator does not stage again on a node it lost, so a loss that interrupts a staging request
  fails the restore; when the follower's staging was already complete, the restore can publish once
  the follower is back. The verdicts below accept either end.
- **`reclamation-owner-crash`** reaches reclamation without a hook:
  - It cordons the leader, so both targets of every checkpoint are followers, and the deployment
    gives execution references a three-minute retry validity.
  - Once the restore stages on both followers, the run kills the CLI's container and then
    SIGKILLs the leader. No client sends the archive to the next leader, so the restore stays
    applying, and its staging retained, until the retry validity of its execution reference ends.
    The next leader then ends it as failed.
  - Before then, the run SIGKILLs the follower that did not become leader. It starts that follower
    again only once the new leader reads no staging in two consecutive samples. The
    restarted follower therefore learns of the failure as it catches up, and reclaims its staging
    after its restart.
- **`leader-partition`** stops the source domain and waits for its output to settle, cordons the
  leader and restores with `RESUME` through a follower. While the restore stages, the run isolates
  the leader:
  - The peers carry the rules of an ordinary [isolation](#network-faults).
  - An INPUT rule on the leader drops what the CLI's container sends it. Without that cut, the CLI
    would keep waiting on the isolated leader until the heal.
  - The leader keeps the hold beside them, which a plain partition would refuse as an overlapping
    fault, so the run checks this installation itself and then proves the effect matrix.

  The isolation holds until the CLI ends, at most 360 seconds. The CLI's reply wait ends after two
  minutes; it reconnects, is redirected to the next leader and sends the archive again under the
  same execution reference. The run then heals every rule, the hold included, and verifies each
  interface's default state and the open matrix.

The restore must end in an outcome the restore contract allows:

- **Completed.** The CLI exits 0 with a report that names the target and every step applied. After
  a leader crash or an isolation, the report is the resumed restore's. That proves the CLI sent the
  archive again under the same execution reference, since a new reference would be refused because
  the target already exists.
- **Failed.** The CLI reports `RESTORE_INCOMPLETE` with the one step that failed. `START` of the
  target must then be refused because its restore state installation is incomplete, and a restore of
  the same archive with the same options under a new name, `chaos_restored_2`, must complete.
- **Lost.** In `reclamation-owner-crash` no client waits for the outcome. `START` of the target must
  be refused in the same way, and a restore under a new name must complete.

Any other end is a recovery finding: a report without every step applied, a failure without exactly
one failed step, a refusal of a restore that created its target, or an end without a JSON report.
The run then judges what the fault left:

- **The restored domain equals the archive.** A completed, stopped restored domain is backed up
  again and described offline. Its checkpoint identities, revisions, branch counts and Kafka
  positions must equal the archive's, as in [Backup Cycles](#backup-cycles), and every guest save
  must have the archived length and BLAKE3 digest.
- **A resumed domain keeps running.** After `leader-partition` the restored domain runs, so its
  traffic is the verdict instead of a second archive. After the heal it must emit, consume past
  where the source domain stopped, and close two more windows of every branch. Its first record must
  be the source record at the archived offset, and it must emit exactly the source records from that
  offset onward. The stale coordinator's delayed staging or publication therefore neither replaced
  the generation the next leader completed nor cleared its runtime handles. The image exposes no
  publication generation and no count of refused requests, so the traffic is the only public
  evidence of that refusal.
- **Staging returns to zero.** On every node, two consecutive samples taken after the restores ended
  must report zero staging bytes and keys. A node sweeps when restore state changes, so staging a
  restore retained reads above zero until the sweep that follows the restore's end. A restart
  restarts the count of completed sweeps, so a pair whose count fell, across a restart, does not
  qualify.
- **The source domain is unaffected.** After a crash, the cluster must settle and the ingestor and emitter
  must move past the boundaries recorded at the fault. Every fault ends with the exact ledger.
- **Deduplicator and window outputs.** After `leader-partition`, which crashes no node, the
  deduplicator and window verdict of [Backup Cycles](#backup-cycles) judges the outputs of both
  domains together. The crash faults do not judge them. When a crash loses the source domain's
  window owner, the replica's snapshot of the detached window can predate rows that relay fan-out
  already acknowledged upstream, and those rows are not delivered again; see
  [Shutdown And Recovery](./shutdown.md#when-the-former-owner-is-gone).

A fault during publication itself is not reachable without a hook: publication is one short request
to each node once staging completes. The Cucumber scenarios that pause a restore before state
publication carry that boundary: `A stale restore coordinator cannot republish after a new leader
resumes the archived lifecycle`, `A delayed coordinator cannot replace resumed deduplicator keys and
windows` and `A delayed coordinator cannot replace a resumed materialized generation above
32 MiB`.

`results/restore-fault-progress.json` records:

- the placement, the fault's target and the hold
- each restore's outcome, execution reference and command time
- the restored domain and its comparison with the archive
- the times of the restore's start, the observed staging, the fault, the heal, the other target's
  reclamation and the settled staging

`restore-fault/` keeps the restore reports, the CLI's standard error, the staging observed at the
fault, the samples and the fault's own evidence.

The run's own bounds: 180 seconds for a follower to report staging, 900 seconds for each restore's
CLI to end, 300 seconds for staging to return to zero after the restores, and in
`reclamation-owner-crash` 420 seconds from the restore's start for the new leader to reclaim its
staging. None of them changes a product deadline.

### Restore Staging Volume

```bash
just chaos run restore-volume --image nervix:al2023
```

This measurement entry runs three restores of one archive at once and samples every node while they
stage and publish. Its graph is the one of [Restore Faults](#restore-faults), with guest saves of
40 MiB for every branch and one state replica. After the
quiesced backup, the archive holds three such saves. The run then:

1. Starts the node sampler. One probe container reads every node's `/metrics` every two seconds and
   records, stamped with its own clock:
   - `nervix_restore_staging_bytes`, `_keys` and `_limit_bytes`
   - `nervix_restore_staging_sweeps_total` and `nervix_restore_staging_reclaimed_bytes_total`
   - `nervix_restore_keyspaces_disk_bytes`
   - the `bulk` and Data classes of `nervix_execution_memory_reserved_bytes`
   - `nervix_jemalloc_resident_bytes`

   A node that does not answer within the interval is recorded as unavailable for that sample.
2. Waits for two answered samples of every node, then starts three restores at once through the
   three nodes in turn, as the stopped domains `chaos_volume_1` to `chaos_volume_3`.
3. Requires every restore to complete, records each command's time, and waits until staging reads
   zero on every node, as in [Restore Faults](#restore-faults).
4. Takes two more samples of every node, stops the sampler and compares every restored domain with
   the archive.

Restored domains cannot be dropped, so the run measures the return of staging after the restores
complete, rather than after their targets are removed. `results/restore-volume-progress.json`
records the image's reference, ID and digest; the archive's size, guest save size, branches and
replicas; each restore's outcome, execution reference and command time; the time staging took to
return to zero; and for each node the peak and last value of every series before, during and after
the restores. `restore-volume/samples/samples.ndjson` keeps every sample. The values are
measurements of the worker the run used, not product limits.

### Rolling Restart

```bash
just chaos run rolling-restart --image nervix:al2023
just chaos run rolling-restart --image nervix:al2023 --nodes 1
```

The load writes one record every 500 ms, an independent observer probes every listener, and Kafka
stays up throughout. The run stops the observed leader first and then each remaining node once,
each as a [graceful stop](#process-faults), and starts the same container again.

The observer probes each node's session and interconnect ports, `/livez`, `/readyz`, `/metrics`
and the web console every two seconds, and it reports a node unavailable when any probe fails.
While a node is stopped:

- within 20 seconds, the observer must report the node unavailable and the input broker must
  advance
- on three nodes, the survivors must agree on a caught-up leader within 90 seconds, and the emitter
  must then progress within 60 seconds

After the explicit start, the node's listeners must answer within 120 seconds and the observer must
report it ready within 30 seconds. Every node's listeners must then answer, within 30 seconds each.
Before the next stop, the run requires two things:

- within 150 seconds, agreed public leader and membership, caught-up applied Raft indexes, and
  settled ingestor and emitter state
- within 90 seconds after that, output progress

At the end the run stops the producer, waits for the consumer group and output boundaries, and runs
the exact ledger. A failed identity, stop, exit, deadline, listener or recovery check leaves the
manifest and the available evidence. `restarts/` keeps, for each target:

- its Pumba command and the Pumba image ID, beside the run's `pumba-version.txt`
- its before, stop and start inspections
- its stop and observer logs
- its measured stop and recovery times
- per-restart status, metrics and offsets

### Crash Scenarios

```bash
just chaos run leader-crash --image nervix:al2023
just chaos run leader-crash --image nervix:al2023 --nodes 1
just chaos run follower-crash --image nervix:al2023
just chaos run ingestor-owner-crash --image nervix:al2023
just chaos run emitter-owner-crash --image nervix:al2023
```

The controller reads the leader and the ingestor and emitter owners through the packaged CLI,
selects the corresponding Compose node, and checks its image, labels, restart policy and volume. It
then [kills](#process-faults) that node and holds it down for at least `--outage-seconds`. The
follower and owner variants need three nodes.

While the target is down, a three-node run requires three things, each waited for after the one
before:

- a caught-up survivor leader, within 90 seconds
- replacement owners for every graph node, within 120 seconds
- emitter progress, within 60 seconds

A one-node run requires listener, cluster and delivery recovery after the restart. In both
topologies, recovery proceeds in order after the explicit restart:

1. The target's listeners must answer within 120 seconds, and the observer must report it ready
   within 30 seconds.
2. Every node's listeners must answer, within 30 seconds each.
3. The cluster must settle within 150 seconds. The settlement time is measured from the restart.
4. Output must progress within 90 seconds.

Acknowledged control canaries from before and after the fault must stay visible, and the canary
after the fault must be acknowledged. A canary attempted during the outage records whether it was
acknowledged or uncertain, and its final effect. An acknowledged one whose effect is absent after
recovery fails the run.

A three-node `leader-crash` run also qualifies the committed [outward TLS
policy](cryptography.md#algorithm-policy) through its failover. It adds `compose.outward-tls.yaml`:
every node also serves the web console over HTTPS on 47421 with its run certificate, and
`tls-probe.py`, in the pinned Python image, offers each node only TLS 1.3 with
`TLS_CHACHA20_POLY1305_SHA256` and `X25519`, the members the `fips` alias excludes. The probe takes
its TLS 1.3 cipher suites from `tls-probe-openssl.cnf`, reads its offer back and refuses to judge
when the offer is anything else. `verify-outward-tls-evidence.sh` judges each observation: a public
`DESCRIBE CLUSTER`, and one probe of the web console and one of the interconnect, on 47395, of every
node it names. The interconnect's algorithms are fixed and never follow the outward policy, so every
observation requires it to refuse the probe with a `handshake_failure` alert, also while the
committed policy admits both members. The observations are:

1. Before the kill, every node refuses the probe with a `handshake_failure` alert under the
   bootstrap `fips` policy, within 60 seconds.
2. From the kill on, the controller commits `OUTWARD_TLS_CIPHER_SUITES = ('fips',
   'TLS13_CHACHA20_POLY1305_SHA256')` and `OUTWARD_TLS_KEY_EXCHANGE_GROUPS = ('fips', 'X25519')` through the
   first survivor. It retries each unacknowledged attempt for up to 90 seconds, in the background,
   so the statement crosses the election and re-placement without changing their measured times. A
   change must be acknowledged while the killed leader is still down.
3. Once delivery resumes, the survivors run the new committed revision and accept the probe, within
   60 seconds.
4. After the restart and settlement, every node, the restarted former leader included, runs the
   same revision and accepts the probe, within 90 seconds. The description is read through an
   authenticated session to the restarted node, whose stored PBKDF2 credential must verify after the
   restart.
5. The `fips` policy is committed again, and every node runs it and refuses the probe, within 60
   seconds.

Each observation also requires every named node's running record to equal the committed lists at
the committed revision. The observations stay in `crash/outward-tls/`, and
`results/outward-tls.json` summarizes the revisions, the nodes whose interconnect refused in each
observation, the commit attempts and how long after the kill the change was acknowledged. A one-node run and the other crash scenarios start no HTTPS listener
and make no TLS observation.

`results/crash-progress.json` measures election, placement, outage, listener and settlement times;
election and placement are `null` where the fault does not require them. The exact ledger accepts
replay duplicates.

#### Connector Metric Observations

The owner-crash cases also accept `--connector-metrics` on three nodes. Prepare their maintained
Prometheus parser before starting a run:

```bash
just test-chaos-connector-metrics
just chaos run ingestor-owner-crash --image nervix:al2023 --connector-metrics
just chaos run emitter-owner-crash --image nervix:al2023 --connector-metrics
```

This selection observes an idle initial owner, releases a bounded prefix of at most eight records,
and waits for its output and Kafka consumer-group confirmation before the fault. The existing load
gate holds further input. Once the proven crash has placed the connector on a survivor, its
process-local counters must exist at zero before the gate opens. The same physical owner's
counters must then advance: payloads, bytes and acknowledged trees for an ingestor; successful
publish attempts and duration observations for an emitter. The emitter check also requires every
bounded publish/commit outcome child to be registered. The Kafka fixture's one indexed ingestor
unit is attributed to `instance="0"`, and its default single emitter unit to `instance="-"`.
Samples of a numbered emitter instance cannot supply that single unit's counters.
The ordinary owner-crash cases retain their
continuous load throughout the fault.

The ingestor metric suite entry uses three records: one settled before the fault, one held until
the replacement's zero observation and one held until the restarted node and cluster have recovered.
Both metric cases retain this final input so the existing post-restart delivery check remains
meaningful and the producer stays active through recovery. This exercises the smallest supported
three-stage fixture. The emitter entry retains the default record count and its larger settled
prefix.

Each observation retains the raw `/metrics` scrape, the owner-routed `DESCRIBE` section and a
machine-readable verdict under `crash/connector-metrics/`. Missing children, duplicate samples,
another owner, expanded identity labels, invalid counter values, a nonzero fresh-owner counter,
another instance, counter resets and absent progress fail qualification. Totals from the
crashed process never supply the survivor's progress. The run manifest records
`connector_metrics: true`. Parser
preparation happens before execution; a run builds and installs nothing.

### Pause And Resume

```bash
just chaos run pause-resume --image nervix:al2023
```

The three-node pause deployment uses a 1.5-second heartbeat, from which consensus derives a 9 to 18
second election window, and a 15-second unavailability timeout. The run verifies these in each
target's Docker inspection. It then runs four cases:

1. a one-second pause of the leader
2. a one-second pause of an execution owner
3. a 75-second pause of the owner
4. a 75-second pause of the leader

The short pause sits below the election and health thresholds and the long pause exceeds them.
Gossip uses an adaptive detector, so the short case checks that the observed leader and placement
stayed put rather than assuming that the settings prevent failover. A long case requires, while the
target is still paused:

- the survivors to agree on a caught-up leader other than the paused node, within 35 seconds
- every graph node to be owned on a survivor, within 35 seconds
- when the paused node ran the ingestor, the ingestor consumer group to have members only on the
  relocated ingestor's node, one of which holds the partition, within 60 seconds of the pause
  request
- emitter progress, within 20 seconds of that handoff, or of the relocation when the paused node did not
  run the ingestor
- a control canary through a peer to finish before the unpause

A paused process neither leaves its consumer group nor answers for it, so the paused member keeps
its partition until its session expires. The relocated consumer joins the group at once, but Kafka's
group coordinator hands it the partition only after that expiry, `session.timeout.ms` after the
member's last heartbeat ([Kafka ingestors](./ingestors.md#kafka)). The baseline graph keeps
librdkafka's 45-second default. The 60-second bound adds 15 seconds for the rebalance and one read of
the group through the broker's CLI. Placement usually completes 22 to 26 seconds into a leader pause,
so an emitter window opened at placement would close before the partition can move.

After the long leader pause, the recovered leader must also differ from the paused one.

Broker load, listener observation, peer-side status and control canaries continue throughout. A
short pause can end before the listener observer samples it. The run records that limit and still
requires the leader and owners to stay put and every listener to recover. `pauses/` and
`results/pause-progress.json` keep per-case Docker, public, broker, observer and Pumba evidence.
Each round records its election, placement, group handoff and delivery times, and its
`group-handoff/` directory keeps the group read that showed the handoff.

### Partition And Recovery

```bash
just chaos run partition-recovery --image nervix:al2023
just chaos run partition-recovery --image nervix:al2023 --case leader
just chaos run partition-recovery --image nervix:al2023 --case quorum-loss --partition-seconds 90
```

`--case all`, the default, runs four cases in one cluster:

- `follower` isolates the observed follower that owns execution
- `asymmetric` drops only the packets the leader sends to that follower
- `leader` isolates the observed leader
- `quorum-loss` leaves no two nodes able to exchange a packet

`--partition-seconds` sets the minimum verified isolation window. The deployment keeps the standard
heartbeat and unavailability settings and records them.

**During each fault.**

- Right after a [verified isolation](#network-faults), the run records the highest applied log
  index any node reports. A node cut off from every quorum must never apply past it for the whole
  fault.
- In quorum loss, no node may advance its Raft term.
- An isolated former leader may keep reporting itself leader. That label is recorded, and the run
  requires the connected majority to do three things: elect a caught-up leader within 60 seconds,
  acknowledge a canary within 30 seconds, and apply past the isolation boundary.
- In the asymmetric case, a majority must agree on a leader that reports itself leader, and a
  canary through the node outside the one-way link must be acknowledged.
- A canary sent to the isolated former leader, or to any node during quorum loss, is bounded to 20
  seconds and must not be acknowledged.
- A canary through an isolated follower may be redirected to the majority leader, so its outcome is
  recorded as a cluster observation.

**Ownership.**

- In the follower and leader cases, the majority must move the isolated node's execution within 90
  seconds. With the follower isolated, Kafka output must keep flowing.
- An isolated node keeps running work it was already admitted to, and Kafka can leave the input
  partition with the isolated former owner's consumer. The leader case therefore does not require
  majority delivery; it records the consumer-group members during the isolation. Members are
  attributed to nodes by their fixed addresses.
- At the end of every held fault except quorum loss, work owned by a node whose links stayed healthy
  must still be where it was.
- The follower case also SIGKILLs and restarts the isolated follower inside the partition. It
  requires the same container, volume and address, and measures the unchanged isolation and the
  node's status route again.
- The follower case carries the [label probe](#the-label-probe). It installs the probe before it
  selects its roles. While the follower is isolated, the connected majority commits one label edit
  on every probed owner.

**After healing.**

- Within 150 seconds, every node must agree on a caught-up leader with every peer connected and no
  warnings.
- Within 90 seconds, Kafka membership must converge on the scheduled ingestor owner, and within
  another 90 seconds output must advance.
- A canary through the rejoined node must be acknowledged.
- In the follower case, every node, the rejoined follower included, must report the label probe's
  maps with every acknowledged edit. The verdict is `partitions/<ordinal>-follower/labels.json`.
- The node events of the case must be none at all, or exactly the planned kill and restart.

`partitions/` keeps each case's plan, rules, link matrices, injector commands and logs, status
samples, canaries, consumer groups, node events and timings. `results/partition-progress.json`
summarizes them.

### Degraded Links

```bash
just chaos run degraded-links --image nervix:al2023
just chaos run degraded-links --image nervix:al2023 --profile combined
```

The run degrades the directed relay-to-emitter link, from `nervix-2` to `nervix-3`. `--profile all`
runs the six [profiles](#link-degradation) one after another. The load runs at
`--load-interval-ms`. The runner refuses, up front, a fixture too short for the healthy baseline and
each selected profile's fault window. Before the first fault, it records the independently measured
healthy output rate and a healthy link. A rate below 0.5 records a second, or a healthy ICMP sample
missing any reply, fails the run as a setup error.

Repeated samples keep:

- all three nodes' public metrics
- Docker stats
- the broker's input and output boundaries and the estimated backlog
- interconnect pending work, relay attempts and resolved admissions
- TCP retransmissions in the sender's namespace
- reset and connection-failure retry indicators
- delivery latency sums and counts

`--max-backlog`, `--max-recovery-backlog`, `--max-memory-bytes`, `--max-pending` and
`--min-throughput-pct` are committed numeric inputs. A resource violation records the metric, limit,
profile, stage and time in `degraded/findings.ndjson`, and the run fails after the final
reconciliation.

Every healed profile must recover before its `--drain-seconds` deadline, in four ways:

- progress in each of three consecutive intervals
- reach the declared percentage of the healthy rate over their full window
- keep the backlog at or below the recovery limit
- return to a settled, connected cluster: an agreed caught-up leader, every peer connected and no
  warnings

A missed deadline fails at once. It leaves a profile-local `recovery-deadline.json` with the
baseline, the required and observed windows, the latest backlog, the sample timeline and the action
timeline, and its finding distinguishes a short observation window from stalled or slow output.
Input offsets and the exact ledger must reconcile after the load stops.

The run keeps:

- `degraded/worker.json`
- the image and load inputs in `manifest.json`
- `degraded/baseline.json`
- each profile's rule, effect and healing evidence
- the raw samples
- the action timelines in `phases.ndjson` and `degraded/actions.ndjson`
- `results/degraded-progress.json` and `results/degraded-links.json`

`--profile` repeats one effect on the same worker and image.

### Stale Follower

```bash
just chaos run stale-follower --image nervix:al2023
```

This deployment sets two ordinary retention options, a snapshot entry threshold of 64 and 16
covered log entries retained, and checks them in every node's Docker inspection. The run proceeds in
order:

1. It selects the observed follower that owns execution, acknowledges a canary, and installs the
   [label probe](#the-label-probe). Then it gracefully stops that follower. The drain must
   complete, because both survivors are live replacements. A drain that does not complete is a
   product finding, which fails the run after the catch-up checks.
2. The follower's own consensus metrics before the stop, and its `raft transition: state=Shutdown`
   line, record the last log index it held. The survivor leader's `nervix_consensus_log_last_index`
   bounds that index from above once the survivors agree on a leader.
3. While the follower is offline, the survivors must agree on a caught-up leader within 90 seconds,
   take over its execution within 120 seconds, and keep delivering.
4. Through the survivor leader, the packaged CLI makes five structural changes, and each must be
   acknowledged:
   - it creates the stopped domain `chaos_stale`
   - it creates the schemas `chaos_stale_kept` and `chaos_stale_dropped` in that domain
   - it drops `chaos_stale_dropped`
   - it relocates the relay onto the survivor that does not own it
5. Rounds of eight `CREATE RESOURCE` changes follow, one CLI session per change, until every
   survivor's `nervix_consensus_log_purged_index` exceeds the upper bound. The follower can then no
   longer catch up from the log. Each round also sets its own label key on every probed owner.
   Twelve rounds without that fail the run, and `stale/compaction.ndjson` keeps every round's
   positions.
6. The runner starts the same container. Within 120 seconds, the follower's
   `nervix_consensus_log_snapshot_index` must cover the survivors' purged index, and its
   `raft.last_applied` must reach the index the leader had applied at the restart. The survivors'
   `nervix_interconnect_requests_total{operation="snapshot",outcome="answered"}` must rise, which
   shows the snapshot transfer itself.
7. Every acknowledged change must then be visible through the restarted node's own route:
   - the domain line in `SHOW CLUSTER STATUS`
   - the kept schema's `SHOW CREATE` text, and the dropped schema's absence
   - the relay's new owner, in `DESCRIBE RELAY` and in the node's schedule
   - every created resource
   - all three voters

   A change whose outcome was uncertain must read the same through the restarted node as through the
   leader. Every node must then report the label probe's verdict.
8. Finally, the cluster must settle with every peer connected within 150 seconds, output must
   advance, and a canary through the restarted node must be acknowledged. The node events must be
   exactly the follower's signal-15 kill, its exit 0 and the explicit start. The survivors must keep
   their process incarnations and every volume its identity, and the exact ledger must pass.

`stale/applied.json` holds each change, its outcome and its effect as read through each node.
`stale/labels.json` holds the label probe's verdict and maps. `results/stale-follower-progress.json`
summarizes the policy, bounds, positions and timings.

### Former Owner Restart

```bash
just chaos run former-owner-restart --image nervix:al2023
just chaos run former-owner-restart --image nervix:al2023 --isolation-seconds 90
```

The run proceeds in order:

1. It creates a second domain, `chaos_registry`, with one relay, and labels that relay and the
   fixture's `chaos_records` with `registry_cut = 'before'`. It relocates the ingestor, relay and
   emitter onto the observed follower. That node must hold the input partition, which the consumer
   group shows by its fixed address, and must emit output.
2. After a settled read confirms the leader and all three owners, the run kills that former owner.
3. While the former owner is down, the survivors must take its work over. An acknowledged
   `RELOCATE` then moves each unit to the survivor that failover did not choose, and acknowledged
   label edits advance both domains to `registry_cut = 'after'`. The consumer group must run only on
   the new scheduled ingestor owner, while the former owner's stored schedule still names it the
   owner of everything.
4. Peer-side rules on both survivors drop the former owner's address in each direction. They are
   verified before the run starts the stopped container again from its image and volume, at the same
   address. The rules and the ICMP matrix then prove that the former owner reaches neither peer,
   while the verifier and broker routes stay open.
5. For at least `--isolation-seconds`, the run samples the former owner about every five seconds,
   with no gap over 20 seconds. Every sample must show:
   - its session, interconnect, console and observability listeners and its own status route
     answering
   - no consumer-group member at its address
   - no `nervix_messages_total` traffic
   - an applied index that never advances
   - no `runtime execution admitted after linearizable consensus catch-up` line in its log

   Its readiness and the schedule its own status reports are recorded. The survivors must keep
   delivering throughout the window. When the window opens, one `SHOW CREATE RELAY` of each domain
   goes to the former owner in the background. Neither may answer a graph definition before the
   node's admission: each is refused with the wait the node is in, such as `the node is waiting for
   a live cluster parameter publication`, or answers after the admission.
6. Healing must restore default rules and an open matrix. Within 90 seconds, the former owner must
   log runtime admission with its committed index, no earlier than the start of healing. The
   passing samples from step 5 show that the former owner waited for linearizable consensus
   catch-up through the isolation. Its first catch-up read can stay pending until the links
   reopen. The node logs a waiting warning when a read fails, and any warning must precede
   admission. `admission.json` records the evidence. [Recovered Ownership Is
   Fenced](./shutdown.md#recovered-ownership-is-fenced) Once admitted, the former owner must
   answer a second `SHOW CREATE RELAY` of each domain with `registry_cut = 'after'`, both from the
   revision it caught up to. Its log must hold no load of locally stored Models, and the publication
   of its registry view must follow its admission. `registry-reads.json` records the verdict. The
   image of a revision whose registry loads the Models it stored before it stopped fails these
   last two checks.
7. Within 150 seconds, every node must agree on a caught-up leader with every peer connected, and
   the former owner must report the changed owners through `DESCRIBE` and its own schedule. The
   consumer group must run only on the scheduled ingestor owner, output must advance, and a canary
   through the former owner must be acknowledged. The node events must be exactly its kill, exit
   and start.

`former-owner/` keeps the samples, admission timing, the registry reads, rules and matrices, and
`results/former-owner-restart-progress.json` summarizes them.

### Cluster Restart

```bash
just chaos run cluster-restart --image nervix:al2023
just chaos run cluster-restart --image nervix:al2023 --nodes 1
```

The run proceeds in order:

1. After the cluster settles, the run acknowledges a canary, installs the [label
   probe](#the-label-probe) and sets one more label key on every probed owner. Each of those edits
   must be acknowledged. It reads each node's committed configuration through that node's own
   route: its domains, its voting membership, the `SHOW CREATE` text of every model of the graph,
   labels included, and the canary. All nodes must agree.
2. One Pumba kill names every node container. The recording must hold one signal-9 kill and one exit
   137 for each. The broker keeps accepting the independent producer's records while no node runs.
3. After at least `--outage-seconds`, one `docker start` starts every original container, and each
   must keep its image and named volume. The volumes' names, creation times and mount points are
   compared. A sampler started before the restart reads every node's own `SHOW CLUSTER STATUS`
   several times a second for 40 seconds.
4. Listeners must return within 120 seconds, the cluster must settle within 150 seconds, and output
   must resume within 90 seconds.

Ownership is judged against the [recorded
verdicts](./control-plane.md#planned-ownership-handoffs-and-failover): failover moves the work of a
run the leader recorded lost, and of no other. Each owner must keep its work unless a status sample
reports its node's run lost in `raft.lost_nodes`, and the verdict lists each reported loss with when
it was first reported.

Each node must report the same committed configuration as before the crash, and the label probe's
verdict through every node, in `restart/labels.json`. The consumer group must run only on the
scheduled ingestor owner, and a canary after the restart must be acknowledged and visible through
every node. Each node's events must be exactly its kill, exit and start. The exact
ledger shows that every accepted record was delivered from the replayable ingestor.
`results/cluster-restart-progress.json` records:

- the Raft, liveness and retention settings read from Docker inspection
- the external bounds
- the start times and the ownership verdict

The stale-follower, former-owner and cluster-restart scenarios share one findings channel. A product
violation that leaves the run meaningful goes to `results/recovery-findings.ndjson`, and the run
continues through recovery and the final ledger before it exits nonzero. These are process crash and
restart experiments on one host. The host, its page cache and its disks survive, so they establish
nothing about host power loss or storage corruption.

#### The Label Probe

The stale-follower and cluster-restart scenarios and the follower case of partition recovery carry
the label probe of [Entity Labels](./entity-labels.md), in `label-probe.sh`. Before the fault, it creates the cluster
user `chaos_label_user` and the logical resource `chaos_label_resource` with labels. It labels the
baseline domain, the user, the resource and four models of the graph: the record schema, the relay,
the ingestor and the emitter. It sets a label key on every one of them in each later edit, one CLI
session per edit, and records each outcome beside the scenario's other changes. After recovery, it
reads `SHOW LABELS ... FORMAT JSON` for every probed owner through every node's own route. The
verdict requires three things:

- every node answered every owner with one committed inspection
- every node reports the same complete map for each owner
- every acknowledged edit is in that map

An uncertain edit is therefore in every node's map or in none.

After its other checks, the cluster restart also judges a domain backup's label scope:

1. The probe backs the baseline domain up and describes the archive offline.
2. It restores the archive beside the baseline as `chaos_label_copy`.
3. The copy must carry the domain's, its models' and its resource's labels exactly as they were
   at the cut.
4. The description must name a domain archive that lists no user, and the user must keep its own
   labels.

`restart/backup-scope/` keeps the archive, its description, the reads and the verdict. The probe
adds no traffic of its own.
The running graph's exact ledger, ownership and state checks show that dataflow and state continued
beside the label edits. A label edit never adds a metric series, so the probe reads no metric.

### Node Setting Changes

```bash
just chaos run capability-roll --image nervix:al2023
just chaos run parameter-return --image nervix:al2023
just chaos run parameter-live --image nervix:al2023
just chaos run prerequisite-refusal --image nervix:al2023
```

These four scenarios qualify the [rolling changes](./node-settings.md#rolling-changes) of node
settings with the packaged image, on three nodes, under the continuous load of one record a second.
Between them they judge every class of setting: a node capability whose value the peers negotiate,
a cluster parameter a returning node adopts, a cluster parameter applied live, and a prerequisite
that refuses a node. [Node Settings](./node-settings.md) owns the contracts they verify.

**The launcher.** The deployment adds `compose.node-settings.yaml`, and every node starts through
`node-launch.sh` instead of the image's own command:

- The launcher reads `node-launch/nervix-N/settings.env` of the run directory, which is mounted
  read-only into that node alone.
- Each line is one `NERVIX_NAME=VALUE` assignment that replaces the deployment's value of that
  setting for the process that starts. An empty file starts the deployment's own settings, and a
  malformed line ends the launch with status 2 before the server runs.
- The launcher logs every assignment it applies, then executes the packaged server, which receives
  the container's signals and gives the container its exit status.
- The controller rewrites a node's file only while that node is stopped, and records each change in
  `node-launch/changes.ndjson`.

A node therefore changes its settings through a [graceful stop](#process-faults) and an explicit
start of the same container. It keeps its image, named volume and address, and every restart and
Docker event check applies to it unchanged. The exit trap empties every file before it starts a
node that a case still held stopped, so neither a retained deployment nor its diagnostics keep a
setting the cluster refuses.

**What the four share.**

- Every graceful stop must complete its drain, because both other nodes are live replacements.
- After each start that rejoins the cluster, the run requires the recovery of a
  [rolling restart](#rolling-restart): the node's listeners within 120 seconds, the observer's ready
  report within 30, a settled and connected cluster within 150 and output progress within 90. A
  start meant to be refused must instead end by itself within 120 seconds.
- The ledger is strict. As in a rolling restart, a graceful stop hands its work over, and a
  parameter change discards no payload, so a replay duplicate is a violation.
- A product violation that leaves the run meaningful is a recovery finding: the run continues to
  the final ledger before it exits nonzero.
- `scripts/chaos/tests/node-settings-self-test.sh`, part of every verifier self-check, holds the
  option rules, the launcher against a stand-in server, and every verdict below against passing and
  contradicting descriptions, node listings, kernel figures, samples, logs and notice transcripts.

#### Capability Roll

The run rolls a lower interconnect relay receive bound across the cluster, starting each node with
`NERVIX_INTERCONNECT_RELAY_BATCH_BYTES=8192`. It also checks the
[memory each node shows](./sizing.md#how-much-room-a-server-has) against the kernel, through the
restart of every node. Each node claims its receive bounds in its committed
[node record](./node-settings.md#committed-node-capabilities), every sender adopts its receiver's
claim, and the cluster-effective bound is the componentwise minimum of the live claims. For most of
the roll the nodes therefore run two values of one negotiated bound. The deployment's own bound is
the executor's encoded relay limit, 32 MiB. One baseline row encodes to far less than 8,192 bytes,
so a batch above the lower bound slices into parts that fit and no row is refused.

`compose.capability-roll.yaml` gives every node's container a memory limit of 4 GiB. A node must
then size itself from its container, not from the worker, and the room it shows has a limit the run
can read as well. The run proceeds in order:

1. Every node's own `DESCRIBE CLUSTER` must, within 60 seconds, name every live node with a
   committed claim of its live incarnation at the deployment's bound, an adopted bound for each peer
   equal to that peer's claim, all four bounds included, and the componentwise minimum as the
   cluster-effective bound. A deployment bound not above 8,192 bytes is a setup error, because the
   roll would change nothing. Every node must also show every node's memory as the kernel gives it,
   as [below](#memory-against-the-kernel).
2. The run stops the observed leader first and then every other node once. Before each stop, the
   process about to stop must have counted no interconnect connection refused over a prerequisite.
   While the node is stopped, the survivors must agree on a caught-up leader within 90 seconds and
   keep delivering.
3. The node starts again with the lower bound. Once the cluster has settled, every node's own
   description must, within 60 seconds, name the restarted node at a new incarnation with the lower
   claim, every node already rolled with the lower claim, every other node with the deployment's,
   every peer's live claim adopted and the cluster-effective bound at the minimum.
4. A survivor is asked for `DESCRIBE CLUSTER` up to five times a second, from before the stop until
   it has shown the memory of the new process. Every memory reading in its answers must be one of the
   incarnation the same answer gives that node. The survivor must have shown a reading of the process
   that stopped and one of the process that replaced it. Every node must then show every node's
   memory as the kernel gives it again.
5. After the last restart every node claims the lower bound and adopts it from every peer: the
   change has taken full effect.

<a id="memory-against-the-kernel"></a>

**Memory against the kernel.** The run reads `memory.max`, `memory.current`, `memory.stat` and
`/proc/meminfo` inside every node's container, asks every node for `SHOW NODES FORMAT JSON`, and
reads the files again. Within 60 seconds one such round must agree for every node in every answer:

- The server's RAM is the first physical memory, with exactly the kernel's `MemTotal`.
- The node is sized for exactly the limit of its container, and its reading holds a control group
  with exactly that limit.
- The usage and the file cache are within 64 MiB and 16 MiB of the range between the two reads, and
  the room under the limit is the limit less the usage without its file cache.
- Available RAM is within a factor of two of `MemAvailable`, which every other process on the worker
  moves.
- The node's room is the smallest that any bound leaves, no figure is missing, and the reading is
  one of the process whose record the answer shows.

At the end, no process may have counted a refusal in
`nervix_interconnect_connection_failures_total{reason="prerequisite"}`, and no node's log since the
roll began may report a refused join, handshake or run. Each node's Docker events must be exactly
its signal-15 kill, its exit 0 and its explicit start. `capability-roll/` keeps every step's
descriptions and claims verdict, the survivor's answers through the restart, the kernel's files and
the answers they are compared with, both memory verdicts, the logs and the node events.
`results/capability-roll-progress.json` records the deployed and rolled bounds, the order, each
step's incarnations, timings and verdicts, and the refusal counts.

#### Parameter Return

The run proceeds in order:

1. On a settled cluster, every node must run one committed parameter record holding
   `NODE_UNAVAILABILITY_TIMEOUT = 10s` and `RUNTIME_STATE_SNAPSHOT_INTERVAL = 30s`, the harness's
   [committed policy](#committed-parameter-policy-in-the-harness), and a control canary must be
   acknowledged.
2. The observed follower that owns execution stops gracefully. The survivors must agree on a
   caught-up leader, and within 120 seconds neither may count the follower available: its
   interconnect entry reads `unavailable` or has left, and gossip no longer reports it live.
3. The survivor leader commits the change:

   ```plexus
   ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 20s;
   ```

   It must be acknowledged, and within 60 seconds both survivors must describe one later revision
   that holds exactly the change and run it, with the interconnect liveness 15 seconds derives.
4. The follower starts once with `NERVIX_NODE_UNAVAILABILITY_TIMEOUT=10s`, the previous value, as
   its own setting. The process must end by itself with status 1 and refuse
   `node-unavailability-timeout` as a first-bootstrap seed, so a node's own options never carry an
   existing cluster's policy.
5. The follower starts again with the deployment's settings, while a sampler reads its own
   `SHOW CLUSTER STATUS` five times a second. Within 60 seconds of its listeners it must describe
   the committed revision through its own route and run it, with the new liveness for every node.

Three verdicts judge the return:

- **Never the stale log.** Every answer of the returning node that reports a running record must
  report the committed revision with the committed values, and at least one answer must. An answer
  before its installation reports `cluster parameters running=not installed`, which runs no record.
- **Its first installation.** The first `cluster parameters committed and installed` line its
  process logs must name the committed revision, and no later line a lower one.
- **No drift.** Once the cluster settles, every node's own description must name the same committed
  revision, every node running it with the derived liveness.

A canary through the returned follower must then be acknowledged, and both canaries must be visible
through every node. The follower's Docker events must be exactly its signal-15 kill, its exit 0, the
refused start, its exit 1 and its explicit start, and no other node may have any.
`parameter-return/` keeps the change's answer, every description, the samples, the refused start's
log and every verdict, and `results/parameter-return-progress.json` summarizes them.

#### Live Parameter Change

While one [error-event observer](#error-events) per node follows that node's server notices, the
run commits two changes under load through the leader:

```plexus
ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 20s, REMOTE_ACK_ALIVE_INTERVAL = 200ms,
  REMOTE_RELAY_TOTAL_TIMEOUT = 10m;
ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 10s, REMOTE_ACK_ALIVE_INTERVAL = 100ms,
  REMOTE_RELAY_TOTAL_TIMEOUT = 5m;
```

The first raises the budget the liveness of every established connection derives from, and extends
the admission bound of every remote delivery. The second restores the deployment's values, which
the record must hold before the first change.

[Node Settings](./node-settings.md#committed-parameter-changes) applies a committed change live:
the liveness of every established connection follows the installed unavailability timeout, and
each remote delivery keeps the acknowledgement timings it started with while new deliveries take
the new ones. Each change is judged in turn:

- It must be acknowledged.
- Within 60 seconds, every node's own description must name one later revision holding exactly the
  change, every node running it, and every node's interconnect liveness derived from the new
  timeout: `ping-interval=10s ping-timeout=5s probe-timeout=2s`, then
  `ping-interval=5s ping-timeout=2s 500ms probe-timeout=1s`.
- Within 30 seconds each observer must print its node's notice of the revision, and output must
  advance. The second change starts once the first has been judged.

Nothing else may change: no node lifecycle event, container restart or new incarnation, the same
leader at the same Raft term, and the same ingestor, relay and emitter owners. Every observer must
have followed the whole window and seen exactly one `cluster parameters` notice of each revision,
in order, and no membership or leadership notice. After the final boundary the
[strict verdict](#the-strict-verdict) judges the baseline path, with the
[negative-outcome counters](#negative-acknowledgements) and the observers of the window as inputs:
no duplicate, missing or changed record, no negative acknowledgement or emitter failure, and no
error event. `parameter-live/` keeps each change's answer and descriptions, the notices verdict,
the counters, the transcripts and `delivery.json`, and `results/parameter-live-progress.json`
summarizes them.

#### Prerequisite Refusal

The run proceeds in order:

1. On a settled cluster with an acknowledged canary, the observed follower that owns execution stops
   gracefully, and the survivors agree on a caught-up leader.
2. The follower starts with `NERVIX_RAFT_HEARTBEAT_INTERVAL=1s`, four times the deployment's 250 ms
   and outside the factor of two within which the timings of two nodes may differ. Its process must
   end by itself within 120 seconds, with status 1. Its log must report
   `this node was refused at join and stops` with a refusal that names a survivor and exactly
   `raft-heartbeat-interval is 1s on this node and 250ms on the peer, not within a factor of 2`, its
   exit report must name the refusal, and it must never have admitted runtime execution.
3. Only that node is refused:
   - the survivors keep their Raft term and leader, agree on a caught-up leader and keep every voter
   - output advances across the refused run, and a canary through the survivor leader is
     acknowledged
   - each survivor describes both survivors at the incarnations they had before the refusal
   - at least one survivor's log reports refusing the node over `raft-heartbeat-interval`, at its
     interconnect handshake or as the leader's verdict on the node's run
4. The follower starts again with the deployment's heartbeat, and the cluster recovers. A canary
   through it must be acknowledged, every acknowledged canary must be visible through every node,
   and every node must describe `timing drift: none` and the follower's 250 ms heartbeat. The
   follower's Docker events must be exactly its signal-15 kill, its exit 0, the refused start, its
   exit 1 and its explicit start, and no other node may have any.

`prerequisite-refusal/` keeps the refused run's log, inspections and verdict, the survivors' logs
and descriptions, and the node events, and `results/prerequisite-refusal-progress.json` summarizes
them.

### Stateful

The stateful, lifetimes, [surviving-copy](#surviving-copy), [missing-copy](#missing-copy) and
[equal-copies](#equal-copies) scenarios read their materialized profiles through `SHOW RELAY ...
MATERIALIZED STATE FORMAT JSON`. Their shared `materialized-profile` reader accepts only a complete
page for the requested relay in the requested domain, which is `chaos_baseline` for the first two:
every execution unit must be present exactly once, section and complete row/branch counts must
agree, and no continuation or omitted rows may remain. It projects the schema's typed cells into the
existing key/payload observations, retaining every profile field and both ingestion watermark
columns. Empty partition units remain part of the completeness check. A complete empty page can
establish branch absence; missing or unreadable evidence cannot.

Each read keeps the CLI's stdout as `.txt`, its stderr as `.stderr`, the public envelope it read
from stdout as `.inspection.json`, and the verified key/payload rows as `.json`. A malformed or
incomplete successful reply ends the controller with a reader diagnostic in `.reader-error.txt`,
before a profile wait or absence predicate can mistake it for product state. A failed CLI attempt
remains retryable, restores the previous host and discards any prior projected rows at that path.
The canonical stateful and lifetimes verifier self-tests exercise both production readers with
complete single-unit and partitioned pages, exact profiles, empty state and unreadable
observations.

The stateful, [repartition](#repartition), [database-failure](#database-failure),
[restore](#restore-faults) and [slow-replica](#slow-replica) scenarios read a guest's saves from
`SHOW WASM PROCESSOR ... STATE header FORMAT JSON`, which has one row for each branch. Their shared
reader, `wasm-state-records.sh`, keeps the same files for each read. A refused read, and a table that
left branches unread, is no answer yet, and a wait reads again. Any other answer the reader cannot
use, such as a table without a column it needs, ends the run as a controller failure that says what
is wrong. A wait that went on would end at its bound and report a save the product never made.

The self-tests answer these reads from `tests/wasm-state-header-columns.json`, a copy of the
table's columns. The server's own unit test
`the_chaos_suite_knows_the_columns_of_a_wasm_header_table` compares the two, so a change to the table
fails there first, without a cluster.

```bash
just chaos run stateful --image nervix:al2023
just chaos run stateful --image nervix:al2023 --nodes 1
just chaos run stateful --image nervix:al2023 --fault owner-crash
just chaos run stateful --image nervix:al2023 --fault owner-restart-then-crash
just chaos run stateful --image nervix:al2023 --state-partitions 4 --fault owner-crash
just chaos run stateful --image nervix:al2023 --fault owner-pause
just chaos run stateful --image nervix:al2023 --fault owner-partition
just chaos run stateful --image nervix:al2023 --fault cluster-restart
just chaos run stateful --image nervix:al2023 --nodes 1 --fault cluster-restart
```

For an owner crash or partition, `--fault-node node-1`, `node-2` or `node-3` moves the
stateful work to that node before the fault. Run all three choices to check recovery when
each cluster node owns the affected work. The default still chooses a non-leader owner.

On three nodes, `owner-restart-then-crash` checks the copies a replica keeps across two losses of
the same owner. After two branches are saved, the run lengthens the owner's disk snapshot interval
and sends two bursts so the replica can receive newer copies. The first kill ends with the same
container returning before ownership moves. The returning owner takes new records and publishes
their state. The second kill stays in effect while the replica takes over. The run compares the
retained window rows in both branches with their contents before the second kill. It sends two
repeated keys and two fresh keys through the promoted deduplicator. Its output must contain only
the two fresh keys. The `stateful-3-owner-restart-then-crash` soak entry retains both fault records,
placement observations, branch rows and the deduplicator output.

**The graph.** `fixtures/stateful.plexus` runs in the baseline domain beside the baseline path, which
keeps its own traffic and exact ledger. A separate kcat container produces records to
`chaos_state_input`, one a second and one kcat call per record. Two branches, `alpha` and `beta`,
interleave strictly by sequence, and every record carries its branch index. An `ACK PARALLEL`
ingestor with its own consumer group feeds five processors, each with its own attached Kafka emitter
and output topic:

- **The deduplicator `chaos_dedup`.** Every fourth record of a branch repeats the key of a record 3,
  23 or 79 positions back. Both branches name keys after the same indexes, so equal keys of
  different branches must never deduplicate each other.
- **The detached window processor `chaos_window`.** It aggregates 12 rows of a branch. It reports
  the smallest and largest index, the sum of the sequences, and the sum of 4 raised to each index
  modulo 24. The base-4 digits of that last sum tell which rows the window held, and how often.
  Its `sequences` field is `COLLECT_ARRAY(input.sequence)`: twelve sequence numbers in retained
  order. Its `sequence_vector` is the same argument collected with `COLLECT_VEC`, and
  `first_sequence` and `last_sequence` use `FIRST` and `LAST`. The verifier compares the two
  collections at every position and checks those independent endpoint anchors, then requires
  exactly the values and multiplicities decoded from membership. Missing, changed, reordered and
  other-branch elements fail even when the count and sum match. Source order is also checked
  before the fault and outside the volatile interval. Inside that interval, a retained tail can
  precede a redelivered prefix across a window boundary; producer sequence alone cannot identify
  its admission order. The volatile-interval checks still constrain losses and repeated rows.
- **The junction `chaos_enrich`.** It reads the branch's row of the materialized relay
  `chaos_profiles`, which a second ingestor fills from `chaos_profile_input`. Its `DEFAULT` names no
  branch.
- **The WASM processor `chaos_counter`.** Each branch's guest counts the rows it has processed,
  saves that count as its state, and emits every row with all of its input fields and the count.
- **The stateful inferencer `chaos_running`.** `fixtures/stateful-inference.plexus` installs it
  after the rest of the graph. It runs the checked-in running-sum model from resource
  `chaos_running_model` on a constant `[1, 0]` input. Its `STATE` carries each branch's sum, so the
  one-element score it emits for every row counts the rows that branch's state reflects. Its
  emitter `chaos_inferred_emitter` writes `chaos_inferred_output` with `MODE ACK SEQUENTIAL`, so an
  output delivered twice arrives twice in a row.

The stateful graph declares its own `chaos_state_branch`. Its partitioned case uses four units:
`alpha` lands in partition 2 and `beta` in partition 0. Placement evidence records every unit, and
the durability milestone requires the copied guest saves in two distinct active units. The same
per-processor ledgers judge the owner crash and recovery. The one-partition cases remain in soak.

The deployment uses a one-second state snapshot interval and, on three nodes, one state replica, so
the loss of an owner promotes a replica of each processor's state instead of resetting it. A pause
fault also deploys the pause scenario's heartbeat and unavailability settings. On three nodes, one
acknowledged `RELOCATE` moves the stateful entities onto the observed follower that the faults
target, and both stateful ingestors onto another node. A fault on the state owner therefore leaves
the Kafka consumers in place.

**The milestone.**

1. The run loads profile version 1 for both branches and requires
   `SHOW RELAY chaos_profiles MATERIALIZED STATE` to show it before any record is produced. It
   publishes version 2 after 40 records.
2. At 80 records it asks the load to hold, and the load holds before its 101st record. At that
   point each branch has two rows in an open window.
3. The milestone requires all of these:
   - the stateful consumer group committed through all 100 records, and the profile group through
     its end
   - every stateful output unchanged
   - the materialized relay showing version 2 for both branches
4. The run then calls `SYNC DURABLE TO ALL REPLICAS`, which answers once the owner and every replica
   of each partition hold the state on their disks. One node keeps no replica, so there it calls
   `SYNC DURABLE TO OWNER`.
5. The guest's own `header` table has to agree with that answer.
   `SHOW WASM PROCESSOR chaos_counter STATE header FORMAT JSON` has to list both branches, each with
   its newest save on its owner's disk and on every assigned replica. The outputs have to be
   unchanged still.

The level is the strictest one because the milestone has to survive every fault, and
`cluster-restart` kills every node at once. A `SYNC` that does not reach its level within 60 seconds
fails the run as a product failure, and its answer names what each unfinished partition waited for.
`stateful/milestone.json` keeps the evidence of all these steps, with the level and how long the
answer took. `stateful/milestone/sync.txt` holds the answer.

The runner places every stateful entity from its `DESCRIBE` answer. For `chaos_running`,
`DESCRIBE INFERENCER` reports each execution unit's owner and replicas beside the state that owner
reports, a partition's under its label, as in `partition 2 owner: node-1`, so the inferencer's
placement reads back only once every unit's owner runs it.

**The fault.** The load resumes for four more records and holds again, and version 3 is published.
The runner reads the fault's boundaries while the load holds, which takes several broker round trips.
It releases the load as the fault begins, so the window rows open at the milestone are still open
when the fault strikes. `--fault` selects the fault:

- `none` holds no fault and allows no deviation at all
- `owner-crash` kills the state owner, requires the survivors to settle and the stateful work to
  leave it, holds the outage for `--outage-seconds` (default 8), and starts the same container
- `owner-pause` pauses the state owner for `--outage-seconds` (default 45, from 16 to 99), and
  requires the failover to happen during the pause
- `owner-partition` isolates the state owner with verified peer-side rules for at least
  `--outage-seconds` (default 45)
- `cluster-restart` kills every node and starts each from its own volume

Recovery requires a settled, connected cluster, an owner for every stateful entity and advancing
stateful output. The run continues until each branch has seen two things: the duplicates that refer
79 positions back to keys durable at the milestone, and at least 48 records after recovery. It then
stops the load and waits for the stateful group to commit through the final boundary.

**The verdicts.** Records are classified by sequence: before the milestone; in the volatile
interval from the milestone to the end of the fault's recovery; and after recovery.
`verify-state-evidence.sh` judges each processor against the accepted-input ledger, with four
expectations:

- **Replays.** An identical replay of a record after a fault is a replay duplicate, counted
  separately. Before a fault, or in a run without one, a replay is a violation.
- **Durable state.** State the milestone made durable must survive:
  - a later duplicate of a key first seen before the milestone must be dropped
  - the two rows each branch held open at the milestone must be aggregated exactly once, in a window
    that closes after the fault
  - a record after the milestone must carry at least profile version 2
  - every guest count after the fault must hold at least the branch's records before the milestone,
    the counted record and the branch's records since recovery before it, so the copy the guest
    continued from held everything the milestone made durable
  - every inferencer count after the fault must continue from a sum that holds at least the
    branch's records before the milestone, so no branch's state resets below the milestone
- **The volatile interval.** It permits what periodic checkpoints and replayed acknowledgements
  allow: a duplicate of a key first seen there may pass; a window row from it may be lost or
  aggregated twice; its profile version may fall back to version 2; and a guest may lose the counts
  of the records after its last copy, whose source was answered already, and count the same replayed
  record repeatedly. A restored copy may already reflect those inputs, including
  callbacks whose output was not observed. As the [WASM replay contract](wasm-state.md#replay-duplicates-and-exactly-once)
  permits repeated delivery, neither the number of distinct volatile inputs nor the observed output
  duplicates bounds the guest's count excess. The verdict records the observed duplicates apart from
  how far each branch counts above or below its branch index after recovery; it does not infer an
  unobserved callback count.
- **The inferencer's restored count.** An inferencer output carries no record identity, so an
  output equal to its branch's previous output is the replay. The inferencer acknowledges a row
  after it dispatches the row's output, and persists its state on the snapshot interval. A branch
  therefore continues after the fault from a restored count `C`: the updates after its last
  checkpoint are skipped, and a volatile row the source redelivers counts again. `C` must be at
  least the branch's records before the milestone. Redeliveries can already be reflected in that
  checkpoint, including callbacks whose output was not observed. In the partitioned owner crash,
  the survivor that promotes a branch's inferencer partition can route its output to the survivor
  that took over `chaos_inferred_emitter` before that survivor has started it. Each such output is
  refused, the source redelivers its row, and every refused attempt advances the count without an
  observed output, so the branch continues from a `C` above its records before recovery. Failover
  is at least once, as [Planned Ownership Handoffs And
  Failover](control-plane.md#planned-ownership-handoffs-and-failover) states, so the
  distinct-input ledger and observed output replays do not give an upper bound on `C`. The
  verifier's self-test replays that interleaving: it passes, while the same counts fail when the
  restored count drops below the milestone, when they occur without a fault, or when a delivery is
  refused after recovery. Every count after the
  fault that does not follow the branch's previous count by one,
  such as the first count `C + 1` of the restored branch or an output a former owner delivered
  before its fence took effect, must start again from such a `C`. The verdict records every
  restored count, the final counts and their excess over the accepted records.

Every verdict also requires:

- the records' own content and branch
- the first occurrence of every key of each branch
- every record in the enriched and counted outputs
- windows of 12 rows of one branch, with the sums they report and the complete collected sequence
  matching their smallest index, largest index and decoded membership, the vector projection at
  every position, and independent first/last anchors; source order outside the replay interval
- guest counts that equal the branch index before the fault and advance by one per record after
  recovery
- inferencer outputs that are each one whole count of an accepted branch, that count 1, 2, 3 and
  so on before the fault, through at least every record of the branch before the milestone, and
  that end with as many outputs advancing by one as the branch has records after recovery
- without a fault, inferencer counts that reach exactly each branch's accepted records
- never the profile default or another branch's profile
- before a fault, every window made of 12 consecutive rows

A durability verdict that its fault did not exercise fails as missing evidence. Examples are a run
that ended before a duplicate of a milestone key arrived after recovery, and a branch with no
inferencer count after the fault. `stateful/verdict-*.json`
keeps each processor's verdict. A failing verdict is a product finding, and the run continues to the
baseline ledger before it exits nonzero. `results/stateful-progress.json` records the deployment,
boundaries, milestone, timings and every verdict.

#### State Inspection During Failover

```bash
just chaos run stateful --image nervix:al2023 --fault owner-crash --inspect-state
just chaos run stateful --image nervix:al2023 --state-partitions 4 --fault owner-crash --inspect-state
```

`--inspect-state` reads every state inspection statement family through the packaged CLI while the
state owner is killed and recovers. It applies only to the three-node `owner-crash`.

**The graph.** `fixtures/stateful-inspection.plexus` adds the reorderer `chaos_reorderer` and the
correlator `chaos_correlator` beside the stateful graph, parametrized by `chaos_state_branch` and placed
with it. Their own ingestor reads `chaos_inspect_input` in `MODE NO ACK`, so the rows they hold never
hold back the stateful source. The reorderer orders by a key schema that inherits the sequence, and holds its
rows for an hour. The correlator waits for a right side that never arrives, so every left row stays
pending. Before the
stateful load starts, the run produces the `held` batch: sequences 3, 1, 4 and 2 of `alpha` and of
`beta`. After recovery it produces the `recovered` batch: sequences 6 and 5 of each.

**The reads.** Every read goes through a node the fault leaves running, with `FORMAT JSON`, every
branch selected and the serving node's default row bound, which the graph stays far below. Each
round reads seven statements:

- `SHOW RELAY chaos_profiles MATERIALIZED STATE record`
- `SHOW DEDUPLICATOR chaos_dedup STATE keys`
- `SHOW WINDOW PROCESSOR chaos_window STATE rows` (and `header`)
- `SHOW REORDERER chaos_reorderer STATE pending`
- `SHOW CORRELATOR chaos_correlator STATE left` (and `right`)
- `SHOW WASM PROCESSOR chaos_counter STATE header`
- `SHOW INFERENCER chaos_running STATE header` (and `state`)

A typed refusal is an observation, as a table is. Only an answer without the typed envelope is
unreadable. The observation keeps a row's own fields apart from a processor's key: it reads a
row's fields from the table's `state` columns, by their scope and never by name, so the reorderer's
`ordering_key.sequence` never stands in for the held row's `state.sequence`. Each read keeps the
CLI's stdout as `<family>.txt` and its stderr as `<family>.stderr`,
and reads the answer from stdout alone. A refused read exits nonzero and prints a report of the
failure on stderr, which repeats the answer, so in one merged transcript that report could land
inside the answer. `DESCRIBE CLUSTER` keeps its stdout and stderr apart the same way. The run reads in
four phases:

1. **The milestone.** With the stateful source drained and held, and once both processors report
   the `held` batch, the run reads every family. It also reads the `DESCRIBE` placement of every
   entity, the incarnations `DESCRIBE CLUSTER` names, which every live node must have, and a first
   page of two deduplicator keys, whose continuation it keeps.
2. **The outage.** As soon as the kill is proven, one read of every family starts in the
   background, beside the wait for the survivors to take the state over.
3. **The failover.** Once `DESCRIBE` names a survivor for every entity, and while the killed node is
   still down, each family is read until it answers a table: every 2 seconds, within 120 seconds for
   all of them. The run keeps every refused attempt, then reads the placement and the incarnations.
4. **The recovery.** After the killed node has restarted and the cluster has settled, the run
   produces the `recovered` batch and waits for both processors to report it. It then reads every
   family, the placement and the incarnations again, and resumes the milestone's continuation.

**The verdict.** `verify-inspection-evidence.sh` judges `stateful/inspection/` into
`stateful/verdict-inspection.json`:

- **Answers.** A state table carries as many rows as it counts, every branch in it is `alpha` or
  `beta`, and it leaves nothing it selected unread. A table does not name the node that answered, so
  the verdict says nothing about it.
- **The outage.** An outage read is answered, or is refused as `owner_unavailable`, `not_ready` or
  `deadline`. Each failover attempt before the table is refused for one of these reasons.
- **Durable state.** At the milestone the state is known exactly: both branches hold profile
  version 2, the deduplicator remembers keys and the window retains rows of both branches, the
  inferencer reports both branches, and the reorderer and the correlator hold exactly the `held`
  batch. After the fault, the relay still holds profile version 2 or later for both branches, the
  deduplicator still remembers every key read at the milestone, and the WASM processor lists the
  guest state of both branches.
- **Held rows.** The run's one state replica follows what the reorderer and the correlator hold, so
  the server that took either over still holds the whole `held` batch, in the failover read and
  after recovery. A planned move cuts these rows, so after recovery the verdict requires them only
  of the owner the failover left. After the fault, neither holds a row its input never carried.
  After recovery, both hold the `recovered` batch.
- **The continuation.** The milestone's continuation points at the last key its page returned.
  Resumed after recovery, the read goes on after that key and reaches the end, although another node
  has owned the deduplicator since and more keys have arrived. It returns every other key of the
  milestone, none of that page's keys again, and no key twice.

A failing verdict is a product finding. `results/stateful-progress.json` records the outage refusals
and failover refusals the verdict saw, and the answer to the resumed continuation.

### Repartition

```bash
just chaos run repartition --image nervix:al2023 --fault holder-crash
just chaos run repartition --image nervix:al2023 --fault holder-crash-after-claim
just chaos run repartition --image nervix:al2023 --fault claimant-crash
just chaos run repartition --image nervix:al2023 --fault holder-crash --state-replicas 0
just chaos run repartition --image nervix:al2023 --partitioning inherited --fault holder-crash
just chaos run repartition --image nervix:al2023 --partitioning inherited-group --fault claimant-crash
just chaos run repartition --image nervix:al2023
```

The scenario runs the [stateful](#stateful) graph, its traffic, its milestone and its processor
verdicts on three nodes, and changes the partition count of the graph's parametrizer
`chaos_state_branch` in the middle of the run, as [Changing the partition
count](relay.md#changing-the-partition-count) describes. The change begins while the load holds, so
every key it moves still lies in its previous partition. The fault then kills the node that holds
those keys or the node that claims them, and restarts it before the change retires.

**The change.** `--partitioning` selects how the partitions change:

- `declared` (the default) declares `PARTITIONS 4` and runs
  `ALTER PARAMETRIZER chaos_state_branch SET PARTITIONS 8`. A key lies in the first eight bytes of
  `blake3("nervix/branch-key" + its canonical key JSON)`, read little-endian, modulo the count, so
  `alpha` moves from partition 2 to 6 and `beta` from 0 to 4.
- `inherited` and `inherited-group` declare `PARTITIONS INHERITED` over sources of 12 partitions.
  The load and the profiles are keyed by branch with the consistent partitioner, the CRC32 of the
  key modulo the partition count, so `alpha` lies in partition 10 and `beta` in 7. `inherited` reads
  both sources with `OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION`, one reader instance with
  each partition, and `inherited-group` with their consumer groups, one reader each. With
  `--growth together`, the default, the run grows both topics to 16 partitions in one
  administration request,
  `kafka-topics.sh --alter --topic '^chaos_(state|profile)_input$' --partitions 16`, so the leader
  never observes the co-partitioned sources with different counts. `--growth sequential` grows them
  one after the other instead, as [Sequential Growth](#sequential-growth) describes. Under 16,
  `alpha` stays in 10 and `beta` moves to 3.

`fixtures/repartition.plexus` adds the emitter `chaos_partitioned_emitter`:
`INSTANCES PER PARTITION` over the counted relay, `MODE ACK SEQUENTIAL`, writing each parametrizer
partition `p` to partition `p` of the 16-partition topic `chaos_partitioned_output` with
`PARTITION FROM BRANCH`. Each branch's output there names the partition its key lay in.

**Placement.** The run names three roles. The leader runs both ingestors, except an `inherited`
reader, whose instances run with their partitions. The holder node, a follower, runs every unit of
the stateful graph. The claimant node, the other follower, runs the units of the partitions the
moving keys enter: for a declared change, one `RELOCATE ... PARTITION p` moves partitions 4 and 6 of
every entity, with the emitter's instances, onto it after the change began and the new profile
partitions claimed their rows; for inherited partitions, which exist before the change, partition 3
moves before the topics grow. An inherited run places nothing before `DESCRIBE PARAMETRIZER`
shows the 12 partitions the parametrizer observed and every entity runs 12 units. Units the change
creates for partitions no key enters may run anywhere. The parametrizer's own units, which the
scheduler places and `RELOCATE` cannot name, stay where they were placed.

**The timeline.**

1. Profile versions 1 and 2, the milestone at 100 records and the volatile records follow the
   stateful scenario. With `inherited`, whose offsets stay inside Nervix, the milestone counts the
   source as acknowledged once the counted output holds one row for each record; the consumer groups
   of the other variants must commit every partition.
2. With the load holding after the volatile records and profile version 3, the run requires the
   source acknowledged through them and every output stable, then begins the change.
3. `DESCRIBE PARAMETRIZER chaos_state_branch` must show the new count, `partition epoch: 2` and
   `previous partitions`. A declared change's new partitions claim the profile rows at once; the run
   waits until no unit of `chaos_profiles` holds or claims a row, checks that both rows still hold
   profile version 3, then places the claimants.
4. Every lazily claimed entity, the deduplicator, the window, the WASM processor and the
   inferencer, must still hold each moving key in its previous partition (`held=1`), and an
   inherited materialized relay its rows. No record has reached a claimant yet, so every processor
   key is pending. The run then calls `SYNC IN MEMORY TO ALL REPLICAS`, so the claimed rows are on
   their replicas before the fault. Nothing has to be on a disk: the fault kills one node, whose
   units continue from copies on nodes that keep running. With `--state-replicas 0` no such copy
   exists, and the run calls `SYNC DURABLE TO OWNER`. `repartition/change/sync.txt` holds the
   answer.

**The fault.** Immediately before it, the run reads `DESCRIBE PARAMETRIZER`, `SHOW CLUSTER STATUS`
and the boundaries, the partitioned output's end offset in each partition included. `--fault`
selects it:

- `holder-crash` kills the holder node.
- `holder-crash-after-claim` sends one record to a new partition and waits for every processor
  claimant to report the claim and every holder of that branch to report zero held keys. It then
  kills the holder node while the other branch still needs to move. It uses the declared partition
  layout with one state replica. The run uses the ordinary 30-second snapshot interval at the
  fault, after using a shorter interval to set up the starting checkpoints.
- `claimant-crash` kills the claimant node.
- `none` releases the load and kills nothing.

`leader-crash` applies only to a [sequential growth](#sequential-growth).

The `holder-crash` and `claimant-crash` faults release the load once Docker's events prove the
kill. After a holder crash, the claimants receive the next records and their claims wait while the
holder's units fail over, then claim each key from the unit that took its state over. After a
claimant crash, the next records wait for the claimants' failover, and the promoted claimants claim
every key from the live holders. With `holder-crash-after-claim`, the survivors must report that
the promoted holders have no copy of the moved branch before the run releases the remaining load.

While the node is down, the survivors must settle, every unit the node owned must run on a live node
and report `transition_from=<node>`, and the outputs must advance. The same container then restarts.
`--state-replicas 0`, accepted only with a declared `holder-crash`, deploys no state replica, so the
holder's units come back through forced recovery with their state reset. A claim then finds nothing,
and each key continues as a new branch from its first record after the fault.

**The verdicts.** Once the traffic ended, the run writes profile version 4. A relay owner keeps a
row for the TTL after the row's last write, so the rows the retirement is judged by are still
within their TTL, and an inherited relay moves a row only when the row is written again. The run
then waits up to 180 seconds for the transition to retire, and judges:

- **The processors.** `verify-state-evidence.sh` judges the stateful outputs as the stateful
  scenario does, with the fault's boundary and the resets the recovery report names. A branch whose
  holding unit reported resetting a component may lose what that component held when the fault
  began and must then behave as a new branch: each key seen before the fault passes the
  deduplicator on its first occurrence after it and never again, the window loses only the rows of
  the window open at the fault and aggregates from the first record after it, the guest counts
  again from one and never below the records since, and the inferencer continues from zero. A
  reported reset the output does not show fails, because the run did not exercise a genuine loss.
  Every other loss is silent and fails. Each verdict reports its branches' losses as
  `state_loss.reported` or `state_loss.silent`.
- **The partitioned emitter.** `verify-state-evidence.sh partitioned` reads every partition of
  `chaos_partitioned_output`, each record with its partition and offset. Every accepted record must
  be published, only to its branch's partitions, a moving branch through both, and each branch's
  first occurrences must follow its source order across them, its previous partition first. Replays
  are permitted only after the fault.
- **The recovery report.** `verify-repartition-evidence.sh recovery` compares `SHOW CLUSTER STATUS`
  before the fault and after recovery. Every unit the killed node owned must run on another node and
  report `transition_from=<node>`. With a replica, no unit that held a moving key's state may report
  `state_recovery=reset`. A unit that never held a branch wrote no checkpoint, so its promotion
  reports `reset`, with `branch_lifecycle:missing_checkpoint` among its resets, although it lost
  nothing; the verdict lists those apart. Without a replica, each unit holding a moving key's state
  must report `reset` and name that state's component among its resets; a unit that keeps no
  state, such as a relay that is not materialized, reports `unverified`, and an emitter reports
  `reset` naming only the state no replica keeps, `emitter_uncommitted_records:no_replica`; neither
  is judged. The branches those resets name are the resets the processor verdicts read.
- **The transition.** `verify-repartition-evidence.sh transition` requires the change to have begun
  the epoch with both counts and the expected held keys at the fault. With `holder-crash-after-claim`
  only the other branch remains held. A [sequential growth](#sequential-growth) judges its window.
  After retirement, `previous partitions` disappears. Every node reports
  `nervix_parametrizer_partition_epoch` at 2 and `nervix_parametrizer_partition_keys_pending` at 0.
  The sum of `nervix_parametrizer_partition_keys_claimed_total` is positive, a node logs
  `retired a partition transition` for epoch 2 after the fault begins, and
  `SHOW RELAY chaos_profiles MATERIALIZED STATE` returns profile version 4 for both branches.
  After a `holder-crash`, the verdict also fails if a relay fence or a processor waits until the
  entity gate deadline. It records those log lines even when the transition eventually retires.

`repartition/verdict-*.json` keeps each verdict. A failing verdict is a product finding, and the run
continues to the baseline ledger before it exits nonzero. `results/repartition-progress.json`
records the partitioning, the roles, the boundaries, the resets, the timings and every verdict.

#### Sequential Growth

```bash
just chaos run repartition --image nervix:al2023 --partitioning inherited --growth sequential --fault holder-crash
just chaos run repartition --image nervix:al2023 --partitioning inherited --growth sequential --fault leader-crash
just chaos run repartition --image nervix:al2023 --partitioning inherited-group --growth sequential --fault holder-crash
```

An operator grows co-producing topics one after the other, and between the two requests Nervix
observes them with different partition counts. `--growth sequential`, accepted only with
`--partitioning inherited` or `inherited-group`, runs the change that way and lands the fault and
its restart while the two counts disagree. The placement, the traffic, the milestone and the
volatile records are those of a change that grows both sources together.

1. **The first growth.** The run grows `chaos_state_input` alone to 16 partitions. The leader then
   observes the two sources with different counts: the parametrizer keeps its 12-partition layout
   in epoch 1, and every unit of both readers, read through `DESCRIBE INGESTOR`, reports
   `ready=false` with the transient error `waiting for a coherent external partition topology`.
   The run waits up to 120 seconds for both, then calls `SYNC IN MEMORY TO ALL REPLICAS`, so
   whatever the waiting readers' units kept is on their replicas.
2. **The fault.** Immediately before it the run reads `DESCRIBE PARAMETRIZER`,
   `SHOW CLUSTER STATUS`, the boundaries and `DESCRIBE INGESTOR` of both readers.
   - `holder-crash` kills the holder node, which runs the holding units and, with `inherited`,
     every reader instance except those of partition 3.
   - `claimant-crash` kills the claimant node.
   - `leader-crash`, accepted only with a sequential growth, kills the leader, which observes both
     topics and publishes their topology. With `inherited` it runs no stateful unit.
   - `none` kills nothing.

   The load is released once the kill is proven, and the records it offers wait in their source.
3. **The outage.** The survivors must settle on a leader, every unit the node owned must run on a
   live node and report `transition_from=<node>`, and every reader unit must keep waiting, on a
   live node. The same container then restarts.
4. **The whole cluster.** Once every node has settled and connected and every stateful unit and
   reader has a live owner, the load must have offered records since the fault began, and no
   stateful output may have advanced since then. The run reads `DESCRIBE PARAMETRIZER` and both
   readers again.
5. **The second growth.** The run grows `chaos_profile_input` to 16 partitions. The sources agree,
   epoch 2 must begin within 120 seconds, and the readers resume from their committed positions:
   the outputs advance with the records offered while the sources disagreed. The moving keys'
   claims, the retirement and the verdicts then proceed as for a change that grows both sources
   together.

The verdicts differ in two places:

- **The recovery report.** A killed leader need not own a stateful unit. When it owned none,
  nothing moved and the report is `not exercised`; a unit it did own is judged like any other.
- **The transition.** The fault lands before the change begins, so no key is held in a transition
  then. Instead, `DESCRIBE PARAMETRIZER` immediately before the fault and immediately before the
  second growth must still show epoch 1 with 12 partitions and no previous partitions.
  `DESCRIBE INGESTOR` at both moments must show every unit of both readers not ready and waiting
  for a coherent external partition topology: 12 instances each with `inherited`, one unit each
  with `inherited-group`. After the second growth no node may log a failed topology publication for
  the domain, `partition topology could not be published`, which a node reports to its sessions
  and logs: the agreed layout is published by its first attempt. The verdict also counts the
  nodes' reports of the disagreement and lists every failed publication.

`results/repartition-progress.json` also records the growth, how long the sources disagreed, the
records offered meanwhile and the window's reads.

The soak suite runs all three placements above. The leader crash and grouped-reader holder crash
reproduce [Partition moves: Keep a moving branch's open window when a node crashes and returns
while co-partitioned Kafka sources disagree](https://app.clickup.com/t/1k5v1m78pez). On revision
`e1a5018cf`, both lost the moving branch's open window without reporting a reset; the ordinary
per-partition holder crash kept it. A window that began on partition 7 must still emit every row
after its branch moves to partition 3. The window verdict checks its retained rows, and the
three-node Cucumber regression checks the result's destination partition. These two chaos
placements run on both the release and diagnostic images.

### Endpoints

```bash
just chaos run endpoints --image nervix:al2023
just chaos run endpoints --image nervix:al2023 --nodes 1
just chaos run endpoints --image nervix:al2023 --fault owner-crash
just chaos run endpoints --image nervix:al2023 --fault owner-partition
just chaos run endpoints --image nervix:al2023 --fault cluster-restart
just chaos run endpoints --image nervix:al2023 --nodes 1 --fault cluster-restart
```

**The graphs.** The baseline path keeps its own traffic and exact ledger in its domain. One more
domain, `chaos_edge_primary`, installs `fixtures/endpoints.plexus`, which declares the VHOST
`chaos-edge.example` and the HTTP endpoint `/events` on it. An `HTTP ENDPOINT` ingestor in `MODE ACK
MAX 64 ACK TIMEOUT 10s` feeds a relay and an attached Kafka emitter with its own output topic. The
domain also installs `fixtures/endpoints-websocket.plexus`: a `WEBSOCKETS ENDPOINT` ingestor in `MODE
NO ACK` on `/stream`, with its own relay, emitter and topic. Endpoint ingestors serve on every node.
On three nodes, one acknowledged `RELOCATE` moves the relays and emitters onto the observed follower
that the faults target.

**The client.** `endpoint-client.py` runs in the pinned Python image and sends its records through
every node's HTTP listener in turn, one record due every 250 ms. It finishes every attempt of a
record before it sends the next one. An attempt without HTTP 200 is attempted again through the
next node, since the sender owns retry. Every attempt is one line of its ledger, with its node, its
status, its retry delay and its outcome object, or the error that ended it. The runner holds and
releases the client at record numbers, and a record's sequence is its number, so each phase
boundary is a record.

**The phases.**

1. **Route.** Records 1 to 120 reach the domain.
2. **WebSocket.** While the HTTP client holds, a second client opens a WebSocket through a node
   other than the endpoint owner and sends 20 frames. The run then stops and starts the primary
   domain, which replaces the ingestor. The retained connection then sends one more frame, and
   the endpoint must close it with code 1013. The client then opens a new connection and sends
   20 more frames.
3. **The fault.** The HTTP client sends records 121 to 160, then the rest of its 400 records while
   the fault strikes. `--fault` selects the fault:
   - `none` holds no fault
   - `owner-crash` kills the endpoint owner, requires the endpoint work to leave it while it is
     down, holds the outage for `--outage-seconds` (default 8), and starts the same container
   - `owner-partition` isolates the endpoint owner with verified peer-side rules for at least
     `--outage-seconds` (default 45), and requires the endpoint work to leave it
   - `cluster-restart` kills every node and starts each from its own volume

   During the fault, a request through the faulted node, or one whose graph acknowledgement
   cannot complete, ends without HTTP 200. The client attempts it again through the next node
   until a node accepts it.

**The verdicts.** `verify-endpoint-evidence.sh` judges the HTTP output against the client's ledger,
and the WebSocket output against the WebSocket client's ledger.

- **Delivery.** Every record answered with HTTP 200 reaches the output, with its exact content.
- **Duplicates.** A record may reach the output more than once, or without a 200, only when one of
  its attempts ended without an answer, or with an answer that does not refuse admission. A 404,
  a 400 or a `not_admitted` outcome refuses admission.
- **Completion.** Every record is eventually answered with HTTP 200, none is abandoned at the
  client's four-minute deadline, the client reaches the end of its input, and the route never
  answers 404.
- **WebSocket.**
  - Both connections are accepted.
  - Every frame of the retained and the new connection reaches its output exactly once, with its
    exact content.
  - The frame sent after the replacement is refused with code 1013 and never delivered.

`endpoints/verdict-*.json` keeps each verdict. A failing verdict is a product finding, and the run
continues to the baseline ledger before it exits nonzero. `results/endpoints-progress.json` records
the placement, phases, fault, outputs and every verdict.

### Binding Endpoints

```bash
just chaos run binding-endpoints --image nervix:al2023 --binding-image nervix:chaos-client --nodes 1
just chaos run binding-endpoints --image nervix:al2023 --binding-image nervix:chaos-client --fault owner-stop
just chaos run binding-endpoints --image nervix:al2023 --binding-image nervix:chaos-client --fault owner-crash
just chaos run binding-endpoints --image nervix:al2023 --binding-image nervix:chaos-client --nodes 1 --fault cluster-restart
```

This variant installs `fixtures/binding-endpoints.plexus` in the independent `chaos_binding` domain:
a client producer ingestor, relay and client consumer emitter. It uses the endpoint scenario's
placement and log readers and the shared node fault primitives. It installs no HTTP routes.
Its relay and emitter are relocated to one observed owner, a follower on three nodes. The
Python package initially connects through that node, with every node as a recovery seed. Its
producer and consumer share one session; a Python thread can await the producer's outcome while
the consumer reads and acknowledges the output, through the package's GIL-releasing calls.

The client writes 400 typed batches, one record each, with STRING `event_id`, U64 `sequence` and
STRING `content`, paced at 250 ms. It completes 40 records and holds before the controller releases
it immediately before fault injection, retaining a second hold after record 320 until the
controller has verified the restart and cluster recovery. The final 80 records therefore exercise
the recovered cluster. `none` releases the hold without a fault; `owner-stop`
verifies the owner's graceful drain and shutdown before restarting it; `owner-crash` kills and
restarts it; `cluster-restart` kills every node and restarts each from its own volume. The owner
faults require three nodes and observed failover while the owner is down. The outage is held for
`--outage-seconds` (default 8). Every input record gets exactly one application `submit`; the SDK
keeps a batch the nodes hold nothing of through its declared backoff and through a lost session, and
sends it on the producer's next attachment. `ProcessingFailed` retains its typed rejection or
ACK-timeout cause and bounded server message; `OutcomeUnknown` remains uncertain. Neither outcome
authorizes this client to resubmit. `NotAdmitted` retains its typed refusal and message and fails
the run: the client keeps its producer until the last outcome, so no record may end unsent.
The consumer logs each delivery's stable identity, attempt reference and exact columns, applies
one idempotent effect per event ID, and logs the result of one ACK per received attempt. A lost ACK
answer remains unknown. An interrupted consumer keeps reading through the SDK's restoration and
never settles a replacement through a reference from another attachment.

`binding_evidence.py` requires one submission and one final result per input record, exact delivered
content, one effect for every Completed record, no duplicate effects and one settlement result per
received attempt. Admitted work may return `ProcessingFailed` during a fault, with zero or partial
effects; its separate count never joins Completed. This follows [P-5](./client-implementation-manual.md#producers)
and the [submission outcome contract](./client-session-protocol.md#outcomes-admission-and-ends).
A Completed producer outcome does not fabricate confirmation of a lost ACK reply;
that settlement stays unknown and only an actual Confirmed result joins the confirmed count.
Unknown submissions may have effects but are never assumed complete; the first and final records
must complete so an entirely uncertain run cannot pass as recovery. The verdict's
`carried_submissions` counts the records the client had submitted when it saw its session lost and
that completed later. Such a record was normally not sent before the loss, so the count tells
whether a run reached this case; it decides no verdict. The client must finish its complete input.
Malformed or truncated evidence is a controller failure, not a product verdict.
`endpoints/binding.ndjson`, `binding.stderr`, `verdict-binding.json` and
`diagnostics/binding-provenance.json` keep the evidence.
`results/binding-endpoints-progress.json` records its placement, fault, failover latency and verdict.

The client's whole lifetime is bounded to 900 seconds, including holds and producer waits;
connection establishment has 30 seconds, each consumer read one second, and each settlement up to
240 seconds within the remaining lifetime. The controller gives its pre-fault boundary 240 seconds
and its post-fault finish 300 seconds. These are harness bounds and change no product deadline.
`just test-chaos-binding` qualifies uncertainty, loss, duplicate effects, changed content,
settlements, truncated evidence and wheel identity with deterministic controls. Each run with a
binding image executes these Python controls, and those of the [crowded-links](#crowded-links)
client, before starting its nodes, under a 30-second bound, even when it adopts a suite's shared
verifier record. `diagnostics/binding-controls.txt` and `binding_verifier_self_check` in the manifest
retain that qualification. Other scenarios keep their existing host dependencies; only
`binding-endpoints` and `crowded-links` require host Python 3 for these controls.
`coverage-chaos-binding`, selected by `extra-runners`, exports their Python counters to the ordinary
coverage merge; external product processes supply no counters.

### Lifetimes

```bash
just chaos run lifetimes --image nervix:al2023
just chaos run lifetimes --image nervix:al2023 --nodes 1
just chaos run lifetimes --image nervix:al2023 --fault owner-crash
just chaos run lifetimes --image nervix:al2023 --fault owner-crash --fill-data
just chaos run lifetimes --image nervix:al2023 --fault owner-partition
just chaos run lifetimes --image nervix:al2023 --fault cluster-restart
just chaos run lifetimes --image nervix:al2023 --nodes 1 --fault cluster-restart
```

For an owner crash or partition, use `--fault-node node-1`, `node-2` and `node-3` in
separate runs to check recovery from each possible owner. The default chooses a
non-leader owner. `--fill-data` adds [a full node](#a-full-node) to the owner crash.

**The graph.** `fixtures/lifetimes.plexus` runs in the baseline domain beside the baseline path,
which keeps its own traffic and exact ledger. A separate kcat container produces records to
`chaos_life_input`, one every 500 ms. Four branches, red, blue, gold and green, interleave strictly,
and every record carries its index within its branch. Three parametrizers govern lifetimes:
one with a ten-minute TTL and a ceiling of 16 instances, which a parametrized window that computes
sketches requires and four branches never reach, one that expires after 20 seconds without
activity, and one bounded to two instances with `EVICT LRU`. The life ingestor's relay feeds four
paths, each with its own attached Kafka emitter and output topic:

- **The junction `chaos_life_enrich`.** It reads the branch's row of the materialized relay
  `chaos_life_profiles` with `REQUIRED WAIT`. A profile ingestor fills that relay from
  `chaos_life_profile_input` with `TIMESTAMP AT updated_at`, so the run chooses each row's
  timestamp, and `LAST BY TIMESTAMP` keeps a branch's row only for a strictly newer one. The
  JSON wire schema declares `updated_at string`; its codec declares
  `ENCODE updated_at AS RFC3339` to bind that text to the internal `DATETIME` field.
- **The generator `chaos_life_generator`.** It emits each branch's materialized row every second.
- **The detached window `chaos_life_window`.** It aggregates each branch's records in tumbling
  six-second windows: their count, bounds and sum, an `APPROX_COUNT_DISTINCT` of the index modulo 3,
  and an `APPROX_QUANTILE` median. A window that computes sketches takes duration bounds.
- **The reingestor `chaos_life_rotate`.** It moves every record onto the LRU-bounded branches, which
  four branches keep evicting. A second attached reingestor crosses from that relay to
  `chaos_life_rotation_delivery` under the existing sixteen-instance parametrizer before the
  external emitter. The exact delivery oracle thus tests the rotating relay while the emitter
  delivers what it received, since an emitter is not a part of any branch and no branch's removal
  discards its rows. This fixture retains its strict pre-fault exact-count, window, field and
  eviction assertions, its 500ms traffic cadence and its deadlines.

Four pipelines have their own ingestors, which the run produces to directly:

- **The expiring path.** A junction with `REQUIRED WAIT` reads the expiring relay's green row.
- **The late path.** Its emitter writes to `chaos_life_late_output`, which the run creates only
  after the emitter has reported its absence.
- **The buffered path.** Its route flushes every 300 seconds.
- **The pooled path.** Two attached Postgres table emitters write every record to their own table
  in the `postgres` container, with `ON CONFLICT ('event_id') DO NOTHING`. Both borrow from the
  client `chaos_life_pg`, whose pool holds one connection on each node. The run creates both tables
  before the graph starts.

On three nodes, one acknowledged `RELOCATE` moves every processor, relay and emitter of the
materialized, generated, window, rotating, expiring and pooled paths onto the observed follower that
the faults target, and a second moves their ingestors onto another node. The run reads every
entity's owner from `DESCRIBE RELOCATION ... ONTO NODE ... IGNORE PREFERENCES`, a dry run that moves
nothing, because `DESCRIBE` has no form for a generator. The deployment uses a one-second state
snapshot interval and, on three nodes, one state replica.

**The phases.** The run holds the life load after a record count, waits until the ingestor has
acknowledged every record before it, and only then moves the hold, so each record's expected
profile is exact.

1. **Loaded profiles.** Red, gold and green publish version 1 at second 10 of the run's base minute,
   and `SHOW RELAY chaos_life_profiles MATERIALIZED STATE` must show them and no blue row.
2. **Parked records.** Blue has no profile, so blue's first six records park on `REQUIRED WAIT`.
   The load holds after 24 records. The ingestor's committed offset stays below blue's first record.
   Blue then publishes version 1, and the ingestor acknowledges through record 24.
3. **Timestamps.** Red publishes four more versions, and the run requires the relay's state after
   each one:

   | Red version | Second of the base minute | Red holds | Records produced after it |
   | ---: | ---: | ---: | --- |
   | 2 | 20 | 2 | 25 to 40 |
   | 3 | 15, lower | 2 | 41 to 56 |
   | 4 | 20, equal | 2 | 57 to 72 |
   | 5 | 30 | 5 | 73 onward |

   The run waits until the profile ingestor has acknowledged each publication before it requires the
   state.
4. **A missing topic.** Five records reach the late path. Its emitter must report `status: ERROR`
   in `DESCRIBE EMITTER` while its topic is missing. The run then creates the topic, and the ingestor
   must acknowledge every record and the emitter return to `status: OK`.
5. **A force flush.** Six records reach the buffered path. Once the nodes' metrics count them
   received, the output must still be empty. `ALTER KAFKA TOPIC INGESTOR chaos_life_flush_ingestor
   ADD ON ANY ERROR DROP`, a change of the ingestor's own error arms, then holds the ingestor and
   force-flushes its buffer, and the records must arrive within 60 seconds. A second alteration,
   `DROP ON ERROR`, finds the pipeline idle.
6. **A full pool.** Four pooled records reach both tables. The run then locks both tables in one
   transaction and produces eight more. One emitter's insert must wait for its table lock while it
   holds the pool's one connection, and the other emitter must report `status: WAITING` with
   `waiting for a connection from client 'chaos_life_pg'` in `DESCRIBE EMITTER`. Meanwhile
   `pg_stat_activity` must show at most one connection of the client from each node. The locks
   hold through the fault.
7. **Expiry.** The expiring relay's green row publishes version 1, and eight green records carry it.
   The row must then disappear from `SHOW RELAY chaos_life_expiring_profiles MATERIALIZED STATE`
   within 150 seconds. Every entity that holds the branch releases it at its own scan, so the run
   then waits up to 150 more seconds for `nervix_branch_evictions_total`, summed over the nodes, to
   count a TTL eviction of that branch.

**The fault.** The load runs on while the fault strikes. `--fault` selects it:

- `none` holds no fault
- `owner-crash` kills the state owner, requires the work to leave it, holds the outage for
  `--outage-seconds` (default 8), and starts the same container
- `owner-partition` isolates the state owner with verified peer-side rules for at least
  `--outage-seconds` (default 45)
- `cluster-restart` kills every node and starts each from its own volume

After the fault, the materialized relay must hold red version 5 and version 1 of every other branch.
A pooled emitter must report its wait for the full pool again, now from the work's current owner,
so the fault ended the waits it interrupted without losing the records they held.

**Recreation.** The expired green row must still be absent, so neither restored nor replicated
state brought it back. Eight more green records then park until green publishes version 2, and they
must carry it. The run then ends the table locks, and both pooled emitters must write all twelve
records to their tables and return to `status: OK`. The run continues for 80 more life records,
then drains every path.

**The verdicts.** `verify-lifetimes-evidence.sh` judges each path against the accepted-input ledger
of its ingestor. Records past the milestone of record 88 may be replayed identically after a fault,
because a fault can interrupt an acknowledgement after its record was written. Every other
deviation is a violation.

| Path | Requires |
| --- | --- |
| `enrich` | Every record exactly once, with its own fields and its branch's profile. Blue's parked records carry version 1. Red carries version 1 through record 24, version 2 through record 72 and version 5 after it, never version 3 or 4 |
| `generator` | Only profiles their branch held, versions that never go back, and at least three rows of every branch |
| `window` | A contiguous run of one branch's records, with exact count, bounds and sum. The distinct count is between 1 and the smaller of 3 and the count, and the median lies within the window's bounds. The closed windows aggregate every record exactly once, without a gap. After a fault, a window that holds a record between the milestone and the recovery is exempt, with every record it holds |
| `rotation` | Every record exactly once through the LRU-bounded relay, which evicted at least one branch |
| `expiring` | Every record exactly once, version 1 before the expiry and version 2 after the recreation, and a TTL eviction of the branch |
| `late` | Every late record exactly once after the emitter recovered |
| `flush` | Every buffered record exactly once, held until the alteration and force-flushed long before its flush interval |
| `pool` | Every pooled record exactly once in each table. An emitter reported its wait for the full pool, and after a fault reported it again. No node held more than one connection of the client while the emitter waited |
| `fill`, with `--fill-data` only | See [A Full Node](#a-full-node) |

`lifetimes/verdict-*.json` keeps each verdict. A failing verdict is a product finding, and the run
continues to the baseline ledger before it exits nonzero. `results/lifetimes-progress.json` records
the placement, boundaries, fault, outputs and every verdict.

#### A Full Node

With `--fill-data`, the node that runs the ingestors is full while the state owner crashes. A full
node must hold its sources back, keep what it accepted, refuse nothing and read on once it has room
([Data Admission](./execution-primitives.md#data-admission)). Every path above keeps the verdict of
an ordinary owner crash, and one more verdict judges the full node.

**Its size.** The node starts through the [launcher](#node-setting-changes) with Data of 1 MiB. A
node starts only if its Data holds two of its largest relay operations, and two of its largest HTTP
request bodies with their read buffers. So this one also gets relay operations of 192 KiB encoded,
192 KiB decoded and 96 KiB of scratch, HTTP bodies of 64 KiB and listener buffers of 8 KiB. The
other two nodes keep the defaults. The lifetimes graph alone never fills that Data: in the run that
sized it, the node held at most 124 KB, 4 KB of it state.

**Its fill.** `fixtures/lifetimes-fill.plexus` adds a path to the graph, and the run moves all of it
onto the ingestors' node: an ingestor in `MODE ACK SEQUENTIAL`, an unparametrized relay and a
`DETACHED` Postgres table emitter with a client of its own. The table `chaos_life_fill` has no key, so
a record written twice shows as two rows. Once the green row has expired, the run locks that table
and produces six records of 320 KiB each. Three of them fill the node:

1. The emitter holds the first, whose insert waits for the lock.
2. The relay holds the second behind it.
3. The ingestor has read the third, and waits for room to decode it.

Sources are given room in the order they asked for it, so every other source of the node waits behind
the third record, however small its own record is.

**The steps.** The run waits until a source of the node waits for room, lets the life load go on until
eight more records lie behind the fill, and then kills the state owner. The lock lasts until the
killed node is back, the cluster has settled and the materialized relay holds red version 5 again.
When it ends, the node must write the whole fill, both sources must read everything that waited, and
no source may wait any longer. The scenario then goes on with the recreation.

**The verdict.** The run reads the node's metrics and the positions of the fill source and the life
source at five moments: before the fill, once the node is full, after the owner's work has moved,
after the recovery and after the release. The `fill` verdict requires:

- every fill record in the table exactly once, as the topic accepted it
- the Data the run gave the node, and state that alone never reaches it
- no waiting source before the fill, and at each of the three full moments at least one
  (`nervix_data_requests_waiting{kind="source"}`), on a node without room for one more fill record
- no request refused for want of memory (`nervix_data_rejections_total`)
- a fill source that confirms nothing more while the node is full, and a life source at least eight
  records behind its load
- after the release, no waiting source, waits that ended because the source was given room
  (`nervix_data_waits_total{kind="source"}`), and both sources confirmed through everything that had
  waited

The life source may still confirm a few records while the node is full. When the crash changes the
schedule, the ingestors pause, and the fill source gives up its place and asks again after the pause.
The small records that waited behind it fit into the room it leaves, and pass. Work that leaves the
killed node may also move onto the full one. The batches that other nodes then send there wait for
room as well, and get it before the sources do.

`lifetimes/fill-observations.ndjson` keeps the five observations and `lifetimes/fill-metrics-*.txt`
the metrics pages behind them. The accepted fill records are in
`traffic/life-fill-accepted-input.ndjson` and the rows of their table in
`traffic/chaos_life_fill.json`.

The life records wait at their source when the owner dies, so only the run without `--fill-data`
crashes the owner under a flowing life load. Each fill record is larger than half of Data, so the
run also verifies that a source admits a record once and never waits on room held by its own read.

### Domain Time

```bash
just chaos run domain-time --image nervix:al2023
just chaos run domain-time --image nervix:al2023 --nodes 1
just chaos run domain-time --image nervix:al2023 --fault voter-crash
just chaos run domain-time --image nervix:al2023 --fault voter-pause
just chaos run domain-time --image nervix:al2023 --fault voter-partition
just chaos run domain-time --image nervix:al2023 --fault voter-stop
just chaos run domain-time --image nervix:al2023 --fault cluster-restart
just chaos run domain-time --image nervix:al2023 --nodes 1 --fault cluster-restart
```

**The setup.**

- The runner creates the paced domain `chaos_paced` with `PERIOD 1s SKEW 1s`, installs
  `fixtures/paced.plexus`, and starts it with `START AT NOW TIME RATE 4.0`, so logical time runs four
  times faster than physical time.
- A separate kcat container produces two interleaved branches to `chaos_paced_input` every 250 ms.
  The ingestor stamps each record with `TIMESTAMP NOW` and `received_at = now()`.
- A detached window of `WIDTH 8s DURATION` closes on that logical clock and records when it opened
  and closed.
- One independent observer per node, a container of the image under test, follows the domain's
  clock through that node's session route with the packaged CLI's `domain-clock`. It stamps every
  line with the host's clock and attaches again when its follow ends. Its client keepalive interval
  is one day, the longest client deadline. The verdict attributes every tick to the node the
  observer follows, and with the default 30 s interval and 20 s timeout a pause longer than about
  50 s would end the session, after which the client attaches the clock again through another node
  it knows.

**The faults.** `--fault` selects the fault, and a voter fault runs one round per voter in node
order:

- `voter-crash` kills the voter and starts it again after `--outage-seconds` (default 8)
- `voter-pause` pauses it for `--outage-seconds` (default 30, from 16 to 99), under the pause
  deployment
- `voter-partition` isolates it with peer-side rules for at least `--outage-seconds` (default 30)
- `voter-stop` stops it gracefully and requires a completed drain, so the voter hands the paced graph
  to another node through the leader before it exits. It starts the voter again after
  `--outage-seconds` (default 8). A drain that does not complete is a product finding
- `cluster-restart` kills every node and starts each from its own volume
- `none` observes the healthy domain

Before a crash, pause or partition, the controller drains the target voter, moving the branch
ownership held by its parametrizer along with any other scheduled work. It uncordons the voter
before the fault and uses `RELOCATE` to put the paced graph's readers, relays, window and writer on
another node. A graceful stop starts with those components on the voter itself. The cluster must
be settled and connected before the fault. While a fault holds away from the graph, its windows
must keep closing. After each round, the cluster must settle, every observer must tick again, and
windows must close again.

**The clock verdict.** `verify-clock-evidence.sh` judges what the observers recorded, with these
requirements:

- **Generation and mapping.** Every attach and every state report after a reconnection must carry
  the first report's generation and mapping. No `START` follows the first, so the generation never
  changes.
- **Ticks.** Every tick must lie on the mapping's period grid, with its boundary at
  `logical origin + (id - 1) * period`, in that generation. The boundary must have been reached by
  the mapping at the authority's UTC observation. The serving-node logical reading must not
  precede the boundary and must lie between the mapping's projections at authority UTC and at the
  independent observer's receipt timestamp, with a ten-logical-millisecond measurement tolerance.
  The containers share the Docker host's UTC. Accepted progress and the serving reading are
  sampled separately: a pause between those samples can pair an earlier boundary with a current
  reading, and a delayed frame can carry an earlier reading. Every such tick is checked against
  this observation interval; its age does not supply a freshness bound. The interval cannot
  establish the exact snapshot time or distinguish projection errors that stay inside it. Tick
  IDs must increase within each attachment; the stall and handover checks separately establish
  progress and recovery.
- **Stalls.** A tick stall longer than two physical seconds, on an observer whose node stayed up,
  must fall inside a fault and end within 60 physical seconds. That is the authority bound the
  result records beside the deployed `NERVIX_NODE_UNAVAILABILITY_TIMEOUT`.
- **Handover.** From the start of each fault until recovery, a sampler reads every node's own
  `SHOW CLUSTER STATUS` several times a second. Once a surviving node no longer counts the faulted
  voter available, because its interconnect entry reads `unavailable` or has left the list, another
  voter must take the clock over within ten physical seconds. A node becomes unavailable only after
  its health probes have failed continuously for the deployed timeout, and a gossip warning alone
  does not end its availability, so a short fault can end before any replacement. The bound
  measures only the part of each continuous stall after that observation while the fault holds.
  Returning voters can change the eligible authority set and wait for runtime readiness, so gaps
  after healing keep the 60-second bound.
- **Authority rotation.** No public command, metric or `info` log names the clock authority, so a
  rotation covers every voter. The round whose fault stalls the ticks on every surviving observer is
  the one that removed the authority. A rotation without such a round fails as missing evidence.

**The window verdict.**

- Every paced window must close no earlier than eight logical seconds after it opened, which also
  shows that a graceful stop never emitted a partial window.
- Away from a relocation or an outage of its own node, a window must close no more than eight
  logical seconds late.
- A window must hold rows of one branch.
- Windows must keep closing on their logical deadlines while an authority stall withholds ticks. A
  stall caused by a graceful stop or a cluster restart is exempt, because that round also takes the
  graph's own node down.

Failover and shutdown bounds therefore stay physical, while windows follow logical time.
`domain-time/` keeps each round's fault evidence, the observers' transcripts, the window output with
Kafka timestamps, and both verdicts. `results/domain-time-progress.json` summarizes them, and each
round's availability samples sit in their own directory.

### Graceful Stop

```bash
just chaos run graceful-stop --image nervix:al2023
just chaos run graceful-stop --image <image of the base revision> \
    --expect-failure duplicate-records,missing-records,silent-cut
```

This scenario is the chaos reproduction of [Graceful Lifecycle
01](https://app.clickup.com/t/86bd1fxwd), which makes a domain `STOP` graceful: the stop ends
intake, lets every record in motion finish and only then ends the domain's tasks. A `STOP` arrives
while records sit at every stage of a domain, a `START` follows, and a [strict
verdict](#the-strict-verdict) judges what became of every record of two sources. The baseline path
keeps its own traffic in its own domain, and its ledger stays strict, since a stop of another domain
must not touch it.

**The graph.** `fixtures/graceful-stop.plexus` runs in its own domain, `chaos_stop`. A Kafka
ingestor that acknowledges, in `MODE ACK SEQUENTIAL` with an `ACK TIMEOUT` of five minutes, and one
in `MODE NO ACK` each read their own topic. A source's backlog is one Kafka payload, a JSON array of
the records of every lane, which a JAQ codec unfolds; every record names its source and its lane.
Route filters and emitter filters send each lane to one buffer, whose cadence of three minutes
outlasts the time from `START` to the stop:

| Lane | Records per source | Where the stop finds it |
| --- | ---: | --- |
| `deliver` | 8 | Delivered: it passes every stage after `START` |
| `ingestor` | 6 | In each ingestor's route buffer, `FLUSH EACH 3m`, on `node-1` |
| `collector` | 6 | In the input collector of the junction `chaos_stop_collector`, `COLLECT FOR 3m`, on `node-3` |
| `junction` | 6 | In a route buffer of the junction `chaos_stop_forward`, `FLUSH EACH 3m`, on `node-3` |
| `emitter` | 6 | In the buffer of the emitter `chaos_stop_holder`, `FLUSH EACH 3m`, on `node-2` |
| `publish` | 8 | A second payload. The source without acknowledgements reads it at once, and the emitter `chaos_stop_publisher` holds it on the wire, where the slow destination withholds the answer. The acknowledged source has not read it: it reads a payload only once the one before is confirmed |

The acknowledged source confirms its backlog only once every lane of it has been delivered. Its
deliver lane is therefore delivered but unconfirmed when the stop arrives: a stop that cuts the rest
leaves the source to send the whole backlog again after `START`, the delivered lane included.

Every record crosses two relays between nodes, from `node-1` to `node-3` and from `node-3` to
`node-2`, so finishing the stop moves the resting lanes across both. The records of each lane
alternate between two branch keys. The graph keeps out every kind a stop still cuts by design: it
has no reorderer, correlator, window or `REQUIRED WAIT`; its parametrizer has no instance limit; its
relays have room to spare, so no producer waits on a full relay and no relay holds a batch its
consumer cannot take; and its destination comes back. Every record in motion is therefore one the
stop must finish, which is what makes the strict verdict right.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node.
2. The graph is installed and placed while its domain is still stopped: the ingestors on `node-1`,
   the relays and junctions on `node-3`, and the emitters on `node-2`, the one node no other Kafka
   client of the run uses. Every entity must report its owner through `DESCRIBE` within 60 seconds.
   The [negative-outcome counters](#negative-acknowledgements) are read; before `START` the units
   have none.
3. Each source's backlog is produced as a [burst](#burst-loads) and waits in its topic. `START`
   follows.
4. Within 60 seconds, the nodes' public metrics must place every lane exactly where the table puts
   it: what each ingestor read and sent into each relay, what each junction received and sent, the
   `buffered` rows of the holding emitter and the rows the publishing emitter delivered. The deliver
   lanes must have reached the output, and the source without acknowledgements must have committed
   through its backlog, so it will not read those records again.
5. The acknowledged source's publish burst is produced; it waits in Kafka unread. The slow
   destination then closes: after a Pumba dry run that selects exactly the broker, netem on the
   broker drops every packet the broker sends to `node-2`, the [acknowledgement
   gate](#backup-faults) of the backup faults, and the broker's qdisc and filter are read back. The
   publish burst of the source without acknowledgements follows. Within 45 seconds, two metric
   observations in a row must agree that the publishing emitter holds records `in_flight` and has
   delivered nothing more, with every resting lane still in its buffer, and the output's end offset
   must then have grown past the deliver lanes by no more than the publish burst: the broker
   appended a publish whose answer it withholds. That proves the fault.
6. The stop must be requested within 120 seconds of `START`, well inside the three-minute cadences,
   or the run fails as an injection failure. `STOP;` goes through the packaged CLI in the
   background. Four seconds later the destination heals, and its default interface state is
   verified. On a developer worker, the gate has then held for 14 to 31 seconds in all, and the
   publish has waited on the wire for less than 20 seconds. Its answer arrives with the broker's
   next TCP retransmission, whose backoff doubles, so within twice that wait. The destination's
   producer is idempotent, so even a retry by the driver writes no record twice, and the CLI's
   120-second request timeout is never near. The answer, its exit status and its timing are
   recorded in `stop-answer.txt`, `stop.exit` and `stop-timing.json`.
7. `START` follows. Within the three-minute cadence and two minutes more, both sources must have
   confirmed every position they read and the output must stand still for three observations five
   seconds apart. Records a stop cut leave an acknowledged source to send them again, and those of
   the resting lanes rest once more before they arrive, which the bound allows for.
8. The counters are read again, the observers' transcripts are kept, and the verdict follows.

**The verdict.** `verify-graceful-stop.sh` takes the strict verdict of both sources, with the
counters and the observers as inputs, and adds the `STOP` answer, which brings three more symptoms:

- `stop-not-acknowledged`: the CLI did not exit 0 with an answer naming the stopped domain
- `stop-reported-cut`: the answer says the stop was enforced, or speaks of a cut and names an entity
  of the graph. The graph holds no kind a stop cuts by design, so a graceful stop has nothing to
  report; an answer that says nothing was cut names no entity and passes
- `silent-cut`: records were cut, which shows as duplicate or missing records, and the answer
  reports no cut

A failing verdict is a product finding. The run continues to the baseline ledger before it exits
nonzero, and `results/symptoms.json` names every symptom for an [expected
failure](#expected-failures). The `STOP`'s timing judges nothing: a stop that does not wait for a
publish on the wire cuts records, which the ledgers show.

`graceful-stop/` keeps the placement, the stage observations at rest and in motion, the gate's
rules, dry run and Pumba log, the answer and its timing, the settle observations, the counters
before and after, the observers' transcripts and both verdicts.
`results/graceful-stop-progress.json` summarizes them.

### Stopped Intake

```bash
just chaos run stopped-intake --image nervix:al2023
just chaos run stopped-intake --image nervix:al2023 --nodes 1
just chaos run stopped-intake --image <image of the base revision> \
    --expect-failure missing-records,error-events,silent-cut
```

This is the chaos reproduction of a loss that [Client Wire compliance: Measure held delivery in the
STOP and relocation scenarios](https://app.clickup.com/t/1k5v1m793x2) found. A `STOP` arrived while
an ingestor without acknowledgements still computed the route of records it had read. The stop
answered that every message in motion had finished, and the records never arrived. [Graceful
Stop](#graceful-stop) cannot show this: its stop first waits for a slow destination, and in that
time its ingestors hand on whatever they hold. Here nothing else of the domain is in motion.

**The graph.** `fixtures/stopped-intake.plexus` runs in its own domain, `chaos_intake`: a Kafka
ingestor in `MODE NO ACK`, a relay and an emitter that waits for its broker's acknowledgements. A JAQ
codec unfolds each Kafka payload, a JSON array, into its records. The ingestor's route keeps a
record when a regular expression captures a run of 800 characters from the record's text repeated 80
times. The capture always succeeds, so the filter drops nothing, but it takes about 36 ms for each
record on a developer worker. The route computes every record of a payload before it sends the first
one to the relay. The node settings stay at their defaults.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node, the graph is installed, and the
   [negative-outcome counters](#negative-acknowledgements) are read. `START` follows.
2. A payload of 8 records must be delivered, and its position committed, within 120 seconds. That
   shows that records pass the route.
3. A payload of 500 records follows, which the route computes for many seconds. Within 60 seconds,
   the nodes' public metrics must show that the ingestor took in every record of it and sent none.
   The source confirms what it reads at once, so nothing sends these records again.
4. `STOP;` goes through the packaged CLI in the background. Within 60 seconds, `DESCRIBE DOMAIN`
   must say that the domain is stopping or stopped, and metrics read after that must still show
   every record in the ingestor's hands. Otherwise the stop may have missed them, and the run
   fails as an injection failure.
5. `STOP` must answer. `START` and a last payload of 8 records follow, so a loss is not mistaken for
   a domain that no longer moves.
6. Within 180 seconds, the source must have confirmed every position it read, and the output must
   stand still for three observations five seconds apart. The counters are read again, the
   observers' transcripts are kept, and the verdict follows.

**The verdict.** `verify-graceful-stop.sh` judges the source and the `STOP` answer as it does for
[Graceful Stop](#graceful-stop), with the same symptoms. Every record must arrive exactly once, no
negative-outcome counter may rise, no error event may appear, and the answer must acknowledge the
stop without a cut.

**On the base revision.** The ingestor stopped counting a payload as work once it was decoded. The
stop therefore found nothing in motion, ended the domain's clock and answered `every message in
motion finished`. Once the route had been computed, the node reported an error event for each of the
two branches, `could not read the domain time of accepted input: domain 'chaos_intake' clock
generation 1 is stopped`, and all 500 records were gone. The verdict names `missing-records`,
`error-events` and `silent-cut`. The fixed image keeps the stop waiting until the relay holds the
records.

**Evidence.** `stopped-intake/` keeps the witnesses before and after the `STOP` request in
`in-hand.json` and `met.json`, the last domain description, the answer and its timing, the settle
observations, the counters, the observers' transcripts, `delivery.json` and `verdict.json`.
`results/stopped-intake-progress.json` summarizes them. `just test-chaos-stopped-intake` checks the
option rules, the payload generator and the verdict without Docker.

### Stopped Rate Limit

```sh
just chaos run stopped-rate-limit --image nervix:al2023
just chaos run stopped-rate-limit --image <base-image> --expect-failure unreported-throttle
```

Kafka sends two orders whose combined size is higher than the burst. The first fits and leaves room
for the source to read again. The second exceeds the remaining allowance. The scenario observes
two reads and one throttled refusal before issuing `STOP`. After `START` a third order arrives.
The output must contain exactly the first and third orders, in order and with their original
contents. The stop must report that all admitted work finished.

An image with the old intake wait records a pause and zero refusals by the time `STOP` runs. The
verdict names this `unreported-throttle`. The scenario also reports a failed stop or a differing
output ledger. `stopped-rate-limit/` keeps the metric snapshots, command replies and delivered
orders. `results/stopped-rate-limit-progress.json` holds the verdict and evidence paths.

### Rate Limit Skip

```sh
just chaos run rate-limit-skip --image nervix:al2023
```

A three-node Kafka `ACK PARALLEL` ingestor with `RATE LIMIT 1 PER 1h BURST 2 SKIP` and an
`ON THROTTLED ERROR` emitter runs through four phases: initial traffic (4 records: 2 delivered, 2
throttled), a planned `STOP` and `START` (4 records: 2 delivered, 2 throttled), an
`ALTER ... SET RATE LIMIT 1 PER 1h BURST 3 SKIP` (5 records: 3 delivered, 2 throttled), and an
ingestor owner `SIGKILL` crash followed by recovery on a surviving node (4 records: 3 delivered, 1
throttled). The verdict checks that every produced record is either delivered or counted throttled,
never both and never neither, with zero duplicates before the crash and zero rate-limit pauses.
`rate-limit-skip/` keeps metric snapshots, command replies and both Kafka ledgers, and
`results/rate-limit-skip-progress.json` records the verdict.

### Rate Limit Pause

```sh
just chaos run rate-limit-pause --image nervix:al2023
```

A three-node Kafka `ACK PARALLEL MAX 8` ingestor (`OFFSET BY CONSUMER GROUP`) with `PAUSE` rate
limits runs through four phases: initial counting `PAUSE` traffic (`RATE LIMIT 1 PER 1h BURST 2 PAUSE`)
with 4 records (2 delivered, 2 returned behind the pause), followed by a planned `STOP` and `START`
that preserves the exact rewound offset (`2`) and delivers records 3 and 4; a planned `RELOCATE` to
another node under a bytes `PAUSE` clause (`RATE LIMIT 100 OF payload.bytes PER 1h BURST 160 PAUSE`)
with records 5 through 8 pausing after record 5; an `ALTER ... SET RATE LIMIT 1 PER 1h BURST 3 PAUSE
RATE LIMIT 100 OF payload.bytes PER 1h BURST 1000 PAUSE` that ends the wait and delivers records 6
through 8; and an ingestor owner `SIGKILL` crash while paused on records 9 through 11, recovered on
a surviving node. The verdict checks that every produced record (1 through 11) is delivered with
zero missing records, zero duplicates across planned operations (`STOP`, `RELOCATE`, `ALTER`), zero
throttled records, at least one recorded pause and returned record, and exact offset preservation
across `STOP`/`START`. `rate-limit-pause/` keeps metric snapshots, command replies and the output
ledger, and `results/rate-limit-pause-progress.json` records the verdict.

### Stopped Poll

```bash
just chaos run stopped-poll --image nervix:al2023
just chaos run stopped-poll --image nervix:al2023 --nodes 1
just chaos run stopped-poll --image <image of the base revision> \
    --expect-failure missing-records,silent-cut
```

This is the chaos reproduction of [Graceful Lifecycle: Deliver a record that an ingestor reads just
as a STOP begins](https://app.clickup.com/t/1k5v1m794e5). An ingestor notices a `STOP` once it has
finished the step it is in, and what it reads in that step still comes in. A stop that did not wait
for that step found nothing in motion, ended the domain's clock and answered that every message in
motion had finished. The ingestor then dropped what it had read. In a [stopped
intake](#stopped-intake) the ingestor has already taken in the records the stop must wait for. Here
it is still reading them.

**The graph.** `fixtures/stopped-poll.plexus` runs in its own domain, `chaos_poll`: a Prometheus
ingestor in `MODE NO ACK` that runs one query every second, a relay and an emitter that waits for
its broker's acknowledgements. A JAQ codec makes a record of each sample's labels. The node settings
stay at their defaults.

**The server.** `prometheus-answers.py` answers Prometheus's query API. It gives every answer the
run prepares to one poll and never again, and any other poll an answer without samples. A sample the
ingestor took in therefore exists nowhere else, as with any source that sends a record once.

**What keeps the ingestor reading.** The Prometheus connector decodes a whole answer in one step of
the ingestor's own task. One answer takes that step three to six seconds on a developer worker: it
is 98 MB long, because its first sample writes 100,000 labels 80 times over. The server holds back
its last two bytes for a moment, so the ingestor has read everything else and decodes all of it in
the step that reads them. A connector that decodes its answers outside that task leaves the ingestor
free to notice the stop. The change that moves the decoding gives this scenario another way to keep
the ingestor reading. Until then the runs fail as injection failures, because they prove nothing.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node, the server starts, the graph is
   installed, and the [negative-outcome counters](#negative-acknowledgements) are read. `START`
   follows.
2. An answer of 8 samples must be delivered within 120 seconds. That shows that samples pass.
3. The long answer follows, with 8 samples of its own. As soon as the server has sent the whole of
   it, `STOP;` goes through the packaged CLI in the background.
4. Within 60 seconds, `DESCRIBE DOMAIN` must say that the domain is stopping or stopped. Metrics
   read after that must show that the ingestor has not taken the long answer in yet, so the stop
   found it reading. Otherwise the run fails as an injection failure.
5. `STOP` must answer. The metrics must then show that the ingestor took the long answer in after
   all. An ingestor may also give up a poll that a stop interrupts, and then it has taken nothing in
   that could be lost, so such a run fails as an injection failure too.
6. `START` and a last answer of 8 samples follow, so a loss is not mistaken for a domain that no
   longer moves.
7. Within 180 seconds, the output must hold the last answer's samples and stand still for three
   observations five seconds apart. The counters are read again, the observers' transcripts are
   kept, and the verdict follows.

**The verdict.** The samples the server gave out are the accepted input. `verify-graceful-stop.sh`
judges them and the `STOP` answer as it does for [Graceful Stop](#graceful-stop), with the same
symptoms. Every sample must arrive exactly once, no negative-outcome counter may rise, no error
event may appear, and the answer must acknowledge the stop without a cut.

**On the base revision.** The stop took an ingestor for closed as soon as the stop was published to
it. In four runs on a developer worker the domain was stopped 0.7 to 2.3 seconds after the request,
while the ingestor still decoded the long answer, and `STOP` answered `every message in motion
finished`. The ingestor then took its 8 samples in, found its domain stopped and dropped them. No
error event reports that, and no counter shows it, so only the missing samples do. The verdict names
`missing-records` and `silent-cut`. The fixed image keeps the stop waiting until the ingestor has
handed on what it read.

**Evidence.** `stopped-poll/` keeps the server's ledger in `answers.ndjson`, what the ingestor had
taken in when the stop met it and after the answer in `met.json` and `taken-in.json`, the last
domain description, the answer and its timing, the settle observations, the counters, the observers'
transcripts, `delivery.json` and `verdict.json`. `answers/` keeps the prepared answers.
`results/stopped-poll-progress.json` summarizes them. `just test-chaos-stopped-poll` checks the
option rules, the answer generator, the server and the verdict without Docker.

### Mixed Instability

```bash
just chaos run mixed-instability --image nervix:al2023 --seed 42 --duration 30m
just chaos run mixed-instability --image nervix:al2023 --seed 7 --duration 40m --policy temporary-quorum-loss
just chaos run mixed-instability --image nervix:al2023 --duration 10m --coverage kill:leader,degrade:follower
just chaos run mixed-instability --image nervix:al2023 --plan my-plan.json
```

A mixed-instability run executes a finite action plan on three nodes under continuous Kafka traffic.
The plan is a sequence of steps. Each step holds one fault or a combination of faults from these
families:

- `stop`: a graceful restart, as in the rolling restart
- `kill`: a crash
- `pause`: a pause of one or two seconds, or of 20 to 40 seconds
- `partition`: an isolation, one-way loss, or quorum loss
- `degrade`: one degradation profile on a directed link

A step can also combine faults:

- it can degrade the link between the two other nodes around a node's outage
- it can restart a node inside its own isolation
- under the temporary-quorum-loss policy, it can take a second voter out inside the first one's
  outage, partition every link, or crash every node

**Plans.**

- `--seed N`, from 0 to 2,147,483,646, selects the plan. With the same seed, `--duration` (60
  seconds to 4 hours, default 30 minutes), `--policy` and `--coverage`, `mixed-plan.sh` selects the
  same plan on every host, because it draws from its own arithmetic generator rather than the
  shell's. A seed omitted from the command is drawn and recorded.
- The generator first plans a step for every required coverage item that no earlier step covers.
  It then adds steps while the planned timeline still fits the duration, shuffles them, and lays
  them out with quiet gaps of 10 to 30 seconds.
- Each step records its earliest start and an estimate of how long it takes. A step starts no
  earlier than its offset and no earlier than the end of the step before it, so a slow recovery
  delays later steps instead of overlapping them.
- `--plan FILE` runs an explicit plan, which carries its own seed, duration, policy and coverage.
  Its estimates, from which the run sizes its fixture, are held to the generator's.
- The run writes the plan to `mixed/plan.json` and validates it before it creates a container, and
  the plan stays unchanged while it executes.

**Roles.** A plan never names a concrete node. Each step names a role: `leader`, `follower`,
`ingestor-owner`, `relay-owner`, `emitter-owner` or `cluster`. Its actions name logical references
that the step resolves from public observations when it runs:

- `target` is the node holding the role, choosing the follower that the step's pick selects in
  node order
- `peer` is the leader when the target is not, and otherwise the lowest-numbered follower
- `other` is the remaining node
- `cluster` is every node

Before the first fault, a step requires two settled observations in a row that resolve these
references identically. An observation reads every node's own `SHOW CLUSTER STATUS` and the owners
of the ingestor, relay and emitter through every node. It is settled when every node is connected
and free of warnings and all of them agree on leader, term, log position and owners.

A step that includes a pause also records the policy installed by all nodes before the first fault.
The pause verifier uses that record even if an earlier action has stopped a voter.

**Quorum policy.** A kill, stop, pause or isolation takes its node out of a quorum, quorum loss takes
every node, and a degraded link takes none. One-way loss takes out whichever of its two nodes is not
the leader, because the leader keeps leading and loses either its way to the receiver or the
sender's acknowledgements. Validation judges each step under every reference that can lead it. Two
policies apply:

- `preserve-quorum`, the default, never lets two of the three voters be out at once
- `temporary-quorum-loss` allows that for at most 120 seconds in a step

`mixed-plan.sh validate` refuses a plan in any of these cases:

- its faults break its policy
- its network faults overlap, since each interface carries at most one owned netem configuration
- a node fault targets a node that carries another fault's rules
- a network fault is installed or healed while a node is out of the link checks
- a hold leaves its bounds
- an action carries a field its family does not take, or an ID other than lowercase letters and
  digits
- a step is estimated shorter than its longest hold plus what the generator plans beyond that kind
  of hold
- its required coverage no action plans; `quorum-loss` counts as planned only when two voters are
  out at once

Such a run fails with exit status 2 in the phase `action plan and fixtures`, before preflight and
before any container exists, and `mixed/plan-validation.json` lists every reason. While the run
executes, each fault is judged again immediately before it is injected, against the current state:
the nodes Docker reports stopped or paused, the link faults the step installed, and the fault
itself. A fault that would break the policy is refused as an injection failure before it alters a
container.

**Holds.**

- Before each step, every node container must be running and not paused, no run-owned injector may
  exist, every node interface must carry its default state, and the public view must settle, all
  within 150 seconds.
- Each fault is injected and verified as in the scenario it comes from. A node restarted inside an
  isolation must come back still isolated.
- While the faults hold, a quorum that can still communicate must agree on a caught-up leader within
  90 seconds. It must also acknowledge a canary through that leader within 30 seconds, or 60 under a
  degraded link.
- Random or burst loss on the one link left between the remaining quorum can stall commits until the
  loss heals. Such a step records these checks without requiring them.
- When every voter is still in a quorum, either end of a randomly or burst-lossy link may fall
  behind the other two voters, because the loss can stall the append stream to it. The other two
  must then agree on the caught-up leader, and the hold's `settled_without` names the end left out.
  A voter off the lossy link is never left out.
- With no quorum able to communicate, a canary through every running node is bounded to 20 seconds
  and none may be acknowledged. A node cut off from every quorum may neither apply past the boundary
  recorded when the partition was verified nor, in quorum loss, advance its term.
- A pause bounds these checks by its own end.
- Each hold is a minimum: a fault heals once its hold has passed since it was verified and its
  checks have finished.

**Recovery.**

- After the last heal of a step, every node must settle within 150 seconds and output must advance
  within 90 seconds.
- Within 120 seconds, the ingestor may run at most `--max-recovery-backlog` records ahead of the emitter
  (default 20).
- A canary through every faulted node must be acknowledged.
- The public metrics may report at most `--max-pending` pending interconnect operations (default
  128).
- Each node's Docker lifecycle events from the step's start must be exactly those of its planned
  faults.
- At the end:
  - the events of the whole fault phase, which include the quiet gaps, must again be exactly the
    planned ones
  - every canary of the run must be present through every node when it was acknowledged, and absent
    when it was refused
  - the exact ledger must pass, with replay duplicates counted separately

**Sampling.**

- A background sampler records the ingestor and emitter end offsets and every node's Docker state, memory
  and CPU every 10 seconds for the whole fault phase, in `mixed/samples.ndjson`.
- A node whose memory exceeds `--max-memory-bytes` (default 1 GiB) is a product finding.
- Two samples more than 120 seconds apart fail the run, because the continuous observation had a
  gap.
- `results/mixed-resources.json` summarizes each node's first, last and peak memory, the peak
  backlog, and the longest ingestor and emitter stalls.
- `results/mixed-instability-progress.json` records every step's nodes, timings and recovery, with
  the distribution of settle, delivery and drain times across the run.

**The action trace.** `mixed/actions.ndjson` records, for each step:

- when it started and ended, and how late it started against its plan
- the nodes it selected, with the roles each held

For each action within the step, it records:

- what the action intended, and the node, container and roles it met
- the conditions its policy check judged: every node's Docker state, the faults already holding,
  and the voters left out of a quorum
- when it was started, verified and healed

The trace also holds every hold check and every moment two voters were out of a quorum.
`verify-mixed-evidence.sh trace` requires the trace to be complete and ordered, and the plan's
coverage to be met.

**Coverage.** `--coverage` lists `FAMILY:ROLE` items, where the family is `kill`, `stop`, `pause`,
`partition` or `degrade` and the role is one of the step roles, plus `quorum-loss`. The default is
every family against the leader and against a follower, plus `quorum-loss` under
temporary-quorum-loss. An item is covered by a verified action whose node held the role when its
step selected it, so one action can cover several items. `quorum-loss` is covered when a step left
two voters out of a quorum. A plan whose required coverage does not fit the duration is refused as a
setup error that names the duration it needs.

An incomplete trace, missing coverage or a gap in the samples fails the run as a controller failure
in `results/mixed-instability.json`. Product findings fail it as product failures after the final
ledger. A run that fails inside its fault phase still writes `results/mixed-trace.json`, whose
verdict is then incomplete and names the records it never reached, and `results/mixed-resources.json`
for the samples it took.

**Sizing.**

- The fixture holds twice the planned timeline plus 15 minutes of records, produced one a second,
  unless `--records` asks for more.
- The run is bounded by its duration plus the larger of that duration and 20 minutes, at most six
  hours, unless `--timeout` sets a bound from the duration plus 10 minutes through six hours.
- The deployment uses the standard heartbeat and unavailability settings, and the manifest records
  them as Compose renders them.

### Replay

```bash
just chaos replay target/chaos/<run-id>
```

`just chaos replay` reconstructs a mixed-instability experiment from what its run directory recorded.
It runs in a new Compose project, with a new run ID, network, TLS material and volumes, and resolves
every logical reference against the new cluster's own observations. The replay reuses these
recorded inputs:

- **The Nervix image.** The replay starts the recorded image by its image ID when the host holds
  it. Otherwise it uses a recorded repository digest, pulling it within a bound when it is not
  local.
- **The tool images.** It starts them by their recorded digest references rather than the pins
  checked in now. Each must have its recorded image ID or carry the repository digest its reference
  pins.
- **The plan, fixture and graph.** It copies the recorded plan, input fixture and Plexus graph, and
  each must still match the digest the manifest records.
- **The deployment and limits.** It deploys the recorded node settings and load interval, refuses to
  start when Compose renders anything else, and applies the recorded limits.

An image ID is the image store's own name for an image: the config digest in Docker's classic store,
and the manifest or index digest in the containerd store. A run recorded on a worker whose store is
of the other kind, such as a CI worker, is found through the repository digest, which names the same
content in every store. The replay's manifest records which of the two matched under
`replay_image_match`.

The replay refuses in two ways:

- A directory that is not a mixed-instability run, lacks any of these records, or holds a plan or
  fixture that no longer matches, fails before the replay creates anything.
- An unavailable image fails it in preflight with exit status 2, before it records a Docker event.

`--artifacts`, `--run-id`, `--timeout`, `--verifier-self-check` and `--keep` are the only options a
replay accepts, because none of them changes the recorded experiment, and its manifest names the run
it replays under `replay_of`.

Once a run's manifest records its deployment, a failure prints the replay command and records it as
the reproducer in `results/finding.json`. A run that fails earlier records the run command instead.
That command carries the plan when the run has one, and otherwise the seed, duration, policy and
coverage that select it, together with any `--records`, `--timeout` and limits it was given. A
replay that fails early records the replay of its source.

A replay reproduces the experiment's inputs and its sequence of actions, not its timing:

- **Identical:** the images, the deployment, the workload records and their pacing, the plan, the
  steps, the roles, the logical references, the parameters and the policy.
- **Not identical:** Linux scheduling, container start times, Raft elections, failure detection,
  Kafka rebalances, and the outcomes of random and burst packet loss.

So several things can differ between a run and its replay:

- which node holds a role when a step selects it
- how many records the producer has sent by then
- how long each recovery takes
- how a step's late start shifts the steps after it

Each run's trace records what it actually met.

### Alteration Handover

```bash
just chaos run alteration-handover --image nervix:al2023 --nodes 3
just chaos run alteration-handover --image <image of the base revision> --nodes 3 \
    --expect-failure domain-rebuilt,negative-acknowledgements
just chaos run alteration-handover --image nervix:al2023 --nodes 3 --replaces error-arm
just chaos run alteration-handover --image <image of the base revision> --nodes 3 \
    --replaces error-arm --expect-failure alteration-refused
```

`--replaces` selects what the alteration replaces: `deduplicator`, the default, or `error-arm`,
which [The error arm](#the-error-arm) describes.

The default is the chaos reproduction of [Graceful Lifecycle
18](https://app.clickup.com/t/86bd1knfh): a change that fails while it is applied never cuts the work
of a running domain. An alteration replaces a deduplicator through an entity swap, in which the
replaced deduplicator hands its branches over to its replacement one at a time, while records of two
sources are in motion, and a [strict verdict](#the-strict-verdict) judges what became of every record.
The baseline path keeps its own traffic in its own domain, and its ledger stays strict.

**The graph.** `fixtures/alteration-handover.plexus` runs in its own domain, `chaos_alter`. A Kafka
ingestor that acknowledges, in `MODE ACK SEQUENTIAL`, and one in `MODE NO ACK` each read their own
topic into one parametrized relay. A deduplicator keyed on the event ID, parametrized by the record's branch
name, feeds a Kafka emitter with an idempotent producer. Its parametrizer's `MAX BRANCHES 8192` is
above the 6,000 branches the backlog opens, so `START` removes no branch while its records are in
flight, and its relays have room to spare.

**The trigger.** Before the graph runs, `ALTER CLUSTER SET DOMAIN_DRAIN_TIMEOUT = 1500ms` lowers the
drain timeout. An image that still gives a stopping task a stop grace of its own, one fifteenth of
the drain timeout (100 ms here), and whose swap gives the whole handover only that grace, cannot
hand 6,000 branches over in time. Its swap fails, and the node
rebuilds the domain without a drain: it logs `entity-level schedule apply failed; rebuilding domain`
and aborts its ingestors' tasks, so the records in motion are cut. The acknowledged source reads one
payload at a time and is still reading its burst, so the payload it holds ends with a negative
outcome: a `shutdown` acknowledgement and an unconfirmed stop position. The change's hold suspends
both sources' intake before the swap, so the source without acknowledgements usually holds nothing
when its task is aborted; a record it reads during the swap itself is lost and shows as missing.
The red run therefore expects `domain-rebuilt` and `negative-acknowledgements`. An image whose swap
waits for every branch, as every image without a stop grace does, cuts nothing.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node, the drain timeout is lowered, the
   graph is installed and the [negative-outcome counters](#negative-acknowledgements) are read.
2. Each source's backlog of 3,000 records, each with a branch of its own, is produced as a
   [burst](#burst-loads) and waits in its topic. `START` follows. Within 300 seconds, the output
   must hold all 6,000 records and both consumer groups must have committed their backlog through its
   end: the deduplicator now holds 6,000 branches.
3. A second burst of 4,000 records per source, alternating between two branches, is produced, the
   source without acknowledgements last, and `ALTER DEDUPLICATOR chaos_alter_dedup SET DEDUPLICATE
   ON input.content;` follows at once through the packaged CLI. Every record's content is unique, so
   neither key drops a record. The output's end offset is read as the alteration is requested; if it
   already holds every record, nothing was in motion and the run fails as an injection failure. The
   answer, its exit status and its timing are recorded in `alter-answer.txt`, `alter.exit` and
   `alter-timing.json`, with the records still in motion at the request.
4. Within 300 seconds, both sources must have confirmed every position they read and the output must
   stand still for three observations five seconds apart.
5. The counters are read again, the observers' transcripts are collected, and every node's log since
   the scenario began is kept in `node-<host>.log`.

**The verdict.** `verify-alteration-handover.sh` keeps every symptom of the strict verdict over both
sources and adds two:

| Symptom | When |
| --- | --- |
| `alteration-refused` | The CLI did not exit 0 with an answer naming the altered deduplicator, or for `error-arm` with the `ENTITY_PAUSE` level a committed transaction reports |
| `domain-rebuilt` | A node logged `entity-level schedule apply failed; rebuilding domain`: a rebuild without a drain stood in for the failed swap |

How many processor branch tasks the nodes aborted at their stop grace is recorded beside the verdict
and judges nothing: only an image that still has a stop grace logs such an abort, an idle branch
whose state the alteration purges loses nothing when it is aborted, and a branch that held records
shows its loss in the strict verdict.

**Evidence.** `alteration-handover/` holds the backlog observation, the alteration's answer and
timing, the settle observations, both counter snapshots, the observers' transcripts, the node logs,
`delivery.json` and `verdict.json`. `results/alteration-handover-progress.json` summarizes them, and
`results/symptoms.json` names the symptoms an expected failure matches. `just
test-chaos-alteration-handover` runs the scenario's option checks, its fixture generator and its
verdict without Docker.

#### The error arm

`--replaces error-arm` is the chaos reproduction of [Loop-Free Graph
01](https://app.clickup.com/t/1k5v1m78kw2): an alteration that replaces a node together with the
reader of the relay the node's own error arm sends to finishes, and every failed row arrives once.

`fixtures/alteration-handover-error-arm.plexus` runs in `chaos_alter` with the same two sources. A
junction's own filter divides by zero for every third record, and its own error arm, written before
its route, sends those records to a relay that nothing else writes into. A second junction reads that
relay. The first junction's route and the second junction each feed an emitter with a topic of its
own, `chaos_alter_output` and `chaos_alter_failures`. `DOMAIN_DRAIN_TIMEOUT` keeps its default.

The first junction collects its input for 30 seconds, so it still holds the bursts when the
alteration arrives. Without that it handles each batch at once, rarely holds a failed record at the
moment a relay is held, and an image with the defect passes. It starts `DETACHED`, since an attached
junction would hold back the source that waits for each acknowledgement for a whole collection.

Each source's backlog is 120 records on two interleaved branches. Once both outputs hold it, the same
bursts of 4,000 records per source are produced. One transaction then drops the first junction's
collection, sets it `ATTACHED` and sets the second junction `DETACHED`, which replaces both. An image
that does not count the node's own arm among the relay's writers holds that relay while the first
junction still has failed records for it. The junction then waits for the hold and the alteration for
the junction, until the drain timeout refuses the alteration. The records arrive after the refusal,
so the red run expects `alteration-refused` alone. An alteration that succeeds has to be answered
within 30 seconds of the bursts. A later answer may have met an empty junction, and the run fails as
an injection failure. The output settles only once it has stood still for longer than a collection.

Two strict verdicts judge the delivery. `delivery.json` takes the failing records of both sources as
[expected failures](#key-failures): they never reach `chaos_alter_output`, and the junction counts
each once in `nervix_message_errors_total`. `failed-delivery.json` judges `chaos_alter_failures`,
which must hold each of those records exactly once. The soak suite runs this form as its
`alteration-handover-error-arm` entry.

### Acknowledgements

```bash
just chaos run acknowledgements --image nervix:al2023 --nodes 3
```

Two acknowledged Kafka sources send one small healthy row and one oversized row from different
topics. Kafka settles each source's read batch independently. Both rows reach the same junction
within its collection window. The junction sends the small row to the healthy relay and attempts
the oversized row's route.
The oversized relay runs on node 2 with a receive bound smaller than that row. The junction runs on
node 1, which knows the bound node 2 announced, so node 1 refuses the row before it asks for a
grant. The small row must reach the Kafka output once while the oversized source retries its row.
The sources' acknowledgement timeout exceeds the junction's collection window, so a healthy row
cannot replay merely because it is still waiting in the collector.

The scenario confirms the refusal, the oversized source's replay and the healthy source's
acknowledgement before judging the output. It reads the refusal from node 1's log.
`nervix_interconnect_relay_grant_refusals_total` counts only the grants a receiver refuses, so it
stays zero here and says nothing about this refusal. The scenario exercises the independent external
outcomes; the refusal does not by itself prove that the junction's failed-forward path ran in the
same dispatch. Its verdict names
`oversized-grant-not-refused`, `source-replay-not-observed`, `healthy-source-unacknowledged` and
`healthy-row-wrong-count`; the last symptom includes a missing row, a duplicate row or a row with
the wrong identity. The exact
rows and observations are in `acknowledgements/`, with the verdict copied to
`results/acknowledgements-progress.json` and `results/symptoms.json`.
The soak suite includes this scenario as its `acknowledgements` entry. `just
test-chaos-acknowledgements` runs the scenario's observations without Docker.

### Relocate Leader Loss

```bash
just chaos run relocate-leader-loss --image nervix:debian
just chaos run relocate-leader-loss --image <image of the base revision> --nodes 3 \
    --expect-failure relocation-answer-mismatch
```

This scenario is the chaos reproduction of [Desired Placement
02](https://app.clickup.com/t/86bd72dbk): every planned move of a unit is recorded when it begins,
when the unit switches to its new node and when the move ends, one executor on the leader runs it,
a new leader continues it, and no unit starts on its new node without its state. A deduplicator
and a window processor move from one follower to the other, round after round, while records of two
sources are in motion, and the runner kills the leader that executes each move at a point its seed
draws. A [strict verdict](#the-strict-verdict) judges what became of every record, every pair the
window made of them and every move's answer.

**The graph.** `fixtures/relocate-leader-loss.plexus` runs in its own domain, `chaos_move`. A Kafka
ingestor that acknowledges, in `MODE ACK SEQUENTIAL`, and one in `MODE NO ACK` each read their own
topic into one parametrized relay. The deduplicator `chaos_move_dedup`, keyed on the event ID and
parametrized by the record's branch name, feeds a Kafka emitter with an idempotent producer and the
window processor `chaos_move_window`. The window pairs each branch's records two by two, `WIDTH 2
MESSAGES STEP 2 MESSAGES`, and a second emitter writes each pair as one result, which names the
pair's first record as its content and its second as its event ID. The window is `DETACHED`, and a
window confirms each row as it admits it, attached or not, so the first row of a pair the window
holds lives only in its saved state, which every move must carry. The parametrizer allows 64
branches, and the run uses two.

**Nothing on the leader.** A leader that is killed fails over every unit it runs, which is at least
once by contract and beyond what a strict verdict can judge. No unit of any domain therefore runs on
the leader when it is killed: each round first relocates whatever runs on the current leader onto a
follower, without a fault, the baseline's units and the error-event observers' quiet relay included,
and confirms just before the kill that the node it kills still leads. The baseline path keeps its
own traffic in its own domain. Its ledger keeps the replay allowance of the scenarios that kill
nodes.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node. The graph is installed and started,
   and every entity of `chaos_move` is relocated onto one follower through that follower's CLI.
   Every node's [negative-outcome counters](#negative-acknowledgements) are read.
2. Each of six rounds:
   1. Within 240 seconds the cluster settles: every node answers with one agreed leader, term and
      applied log, every node is a live voter, the scenario's and the baseline's domains run, no
      unit's state is still being recovered and no move is recorded for a unit. A unit whose state
      recovery failed does not hold the round back; the round records it. The leader is the node
      the round kills. The follower that runs the deduplicator is the move's source, and the other
      follower its destination. Within the same 240 seconds every record of the earlier rounds has
      reached the output topic, with the window result of every pair, and both sources have
      committed through their topics' ends, so the relocations of the next step move relays and
      emitters with no record in flight: a relay that moves while a delivery to it is still on its
      way is not what this scenario judges.
   2. Whatever runs on the leader, and a deduplicator or window processor off the source, is
      relocated onto the source through the source's CLI, one `RELOCATE` per domain, each of which
      must succeed, and its units must report their new owners within 120 seconds.
   3. Every node's counters are read, which ends the lifetime of the leader's counters.
   4. A Pumba netem injector delays everything the destination sends the leader by one second. The
      move's switch commits with the leader and the source alone, while its answer waits for three
      answers of the destination: that it applied the switch, that it activated the copy and that it
      released its hold. The switch and the answer therefore lie about three seconds apart, wider
      than the second a kill takes to land. The leader runs no unit, so no record waits on the delay.
      The delay lasts only until the kill lands. The run deploys a 30-second unavailability timeout,
      whose probe timeout, a tenth of it, leaves the delayed answers in time, so the leader's probes
      never judge the destination lost and fail its units over, which a loaded host can otherwise
      bring about before the kill lands.
   5. After a Pumba dry run that selects exactly the leader, and a read through the source that it
      still leads, one [burst](#burst-loads) of 1,000 records per source is produced, on two
      alternating branches and with sequences that follow the round before, the source without
      acknowledgements last. `RELOCATE DEDUPLICATOR chaos_move_dedup, WINDOW PROCESSOR
      chaos_move_window ONTO NODE <destination> FOLLOW PREFERENCES;` follows at once through the
      destination's CLI, in the background, and the output's end offset is read as it is requested.
   6. Pumba kills the leader at the round's kill point. The delay is lifted at once, with the
      destination's interface verified back to its default state, and `--outage-seconds` later, 8
      by default, the same container starts again. Once its listeners answer, every node's counters
      are read, which begins the restarted node's next lifetime, and its error-event observer is
      restarted.
   7. The `RELOCATE` gets one terminal answer within 300 seconds. The CLI sends the same execution
      reference to the next leader after its session to the killed one is lost; a CLI that still
      leaves the outcome unknown prints that reference, and the statement is sent again under it,
      which returns the outcome the cluster recorded, up to five attempts in all. The answer, its
      exit status, its attempts and their timing are kept.
   8. Within 240 seconds the cluster settles again, the node lifecycle events since the kill must be
      the leader's own kill, exit and start, and the round records where the deduplicator and the
      window processor run. A cluster that does not settle is a finding, and the rounds end.
3. Within 300 seconds both sources must have confirmed every position they read and both outputs
   must stand still for three observations five seconds apart. The counters are read a last time,
   the observers' transcripts are collected, and every node's log since the scenario began is kept.

**Kill points.** `relocate-leader-loss-plan.jq` draws each round's kill point from the run's seed
with the Park-Miller minimal standard generator, so the same seed and round count always give the
same plan:

| Point | When the runner kills the leader |
| --- | --- |
| `switched` | It reads the schedule through the source until the deduplicator or the window processor runs on the destination: the move's schedule commit switched a unit, and its answer is still to come. It then kills at once |
| `delay` | 0 to 400 ms after the request, as the plan draws it |

A round draws `switched` two times in three, and at least half of a run's rounds are. `--seed N`,
0 to 2,147,483,646, selects the plan; without it the run draws a seed. The manifest records the
seed, the round count and the plan under `relocate_leader_loss`, and a failed run's reproducer
repeats them. Pumba starts a container to kill, so a kill lands about a second after the runner
decided it; each round records where its kill actually landed: the point it reached (`switched`,
`delay`, `answered-before-switch` when the move answered before its switch was seen, or
`switch-not-observed`), the moment of the Docker kill event relative to the request, and whether
the move had not answered yet. On the base revision, a kill between the move's schedule commit and
its answer leaves the next leader to run the command again from a schedule that has already moved
its units, which answers `relocated 0 of 2` while the units moved.

`CHAOS_RELOCATE_LEADER_LOSS_ROUNDS`, 1 to 20, chooses another round count for a local run, such as
`CHAOS_RELOCATE_LEADER_LOSS_ROUNDS=2 just chaos run relocate-leader-loss --image nervix:debian`; any
other value is refused as a setup error.

**The verdict.** `verify-relocate-leader-loss.sh` keeps every symptom of the strict verdict over
both sources and adds three:

| Symptom | When |
| --- | --- |
| `window-records-mismatch` | The window results do not name every record the sources accepted exactly once, in pairs of the branch they name that never repeat, or name a record no source accepted: a row the window held and a move lost, or one it held twice |
| `relocation-answer-mismatch` | A round's answer contradicts where its units ended. It matches when both units ended on the destination and it answered `relocated N of N`, N above zero, onto the destination, or when both stayed on the source and it answered a failure. `relocated 0 of N` while they moved, a success while they stayed or ended apart, and a failure while they moved do not |
| `relocation-unanswered` | A round's `RELOCATE` gave no terminal answer within its bound: the CLI timed out or left the outcome unknown |

The strict verdict judges the counters over the lifetimes of each node's series, because a killed
process starts its counters again: a lifetime runs from the start of the window, or from the restart
of the node, to just before its kill, or to the end of the window, and a lifetime of the leader also
ends where a scenario ingestor moved off it, since a node withdraws the series of an ingestor that
leaves it. Each node's observer gap inside its own declared kill, from the kill until its new
observer attached, is explained; any other gap still leaves the window unjudged, and an error event
inside a kill still counts. A leader loss of this graph is expected to produce no error event: the
scenario names the control-plane notices a leader loss produces by design, each by its text
beginning with `[events] control plane `, so that none can excuse a data-plane error, and it names
none today.

A pass establishes something only when a kill met a move that had not answered: a run whose verdict
passed while every round's `RELOCATE` answered before its kill fails as an injection failure.

**Evidence.** `relocate-leader-loss/` holds the kill plan, every round's directory, with its settled
status reads, placement relocations, counter snapshots, the reply delay's injector and interface
rules, kill evidence, polls of the switch, every answer attempt and the final schedule, and `rounds.ndjson`, one record per round: its leader, source
and destination, its kill point and where the kill landed, its answer and the owners before and
after. Beside them are the lifetimes of each node's counters in `lifetimes.ndjson`, the declared
kills in `events-kills.ndjson`, the settle observations, the observers' transcripts with the
segments of the observers each restart replaced, the node logs, `delivery.json` and
`verdict.json`. `results/relocate-leader-loss-progress.json` summarizes them, and
`results/symptoms.json` names the symptoms an expected failure matches. `just
test-chaos-relocate-leader-loss` runs the scenario's option checks, fixture generator, kill plan,
schedule reading, placement and verdicts, and the shared harness its kills need, without Docker.

### Key Failures

```bash
just chaos run key-failures --image nervix:al2023
just chaos run key-failures --image <image of the base revision> \
    --expect-failure failed-records-delivered,unreported-failures
```

This scenario is the chaos reproduction of [Error Handling
04](https://app.clickup.com/t/86bd54dyv): a row whose deduplication key cannot be computed is an
error of that row alone, never a key it shares with every other such row. The same holds for a
reorderer's ordering key. Two sources feed a deduplicator and a reorderer whose keys fail for a
known share of distinct records, and a [strict verdict](#the-strict-verdict) with expected failures
judges what became of every record on each one's output. The baseline path keeps its own traffic in
its own domain, and its ledger stays strict.

**The graph.** `fixtures/key-failures.plexus` runs in its own domain, `chaos_keys`. A Kafka ingestor
that acknowledges, in `MODE ACK SEQUENTIAL`, and one in `MODE NO ACK` each read their own topic into
one parametrized relay. Two processors read that relay, both parametrized by the record's branch
name and both keyed by the schema `chaos_evaluated_key`, whose one field is assigned
`input.sequence / input.divisor`: the deduplicator `chaos_keys_dedup` deduplicates on it and feeds
`chaos_keys_output`, and the reorderer `chaos_keys_order` orders by it and feeds
`chaos_keys_ordered_output`, each through a Kafka emitter with an idempotent producer. Every record
of the run has a sequence of its own, and each source's 72 records alternate between two branches.
Every third record of the source without acknowledgements, 24 records and 12 on each branch, has
the divisor 0, so neither key can be computed. The ingestors run on `node-1`, the relays and both
processors on `node-3` and the emitters on `node-2`, so every record reaches both processors from
another node.

A row whose key cannot be computed is reported and not acknowledged, as every row that fails before
a route is, so only the source without acknowledgements carries such records: an acknowledged source
would read the record again for as long as the statement stands. On the base revision every row
whose key fails gets the same empty key instead. The first of each branch passes as if it had a key,
and every later one is dropped as its repeat and acknowledged, reported nowhere. The red run
therefore expects `failed-records-delivered` and `unreported-failures`.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node, and the graph is installed and placed
   while its domain is still stopped: every entity must report its planned owner through `DESCRIBE`
   within 60 seconds. The [negative-outcome counters](#negative-acknowledgements) and each
   processor's [message-error counters](#message-errors) are read.
2. Each source's backlog is produced as a [burst](#burst-loads) and waits in its topic. `START`
   follows.
3. Within 300 seconds, both sources must have confirmed every position they read and both outputs
   must stand still for three observations five seconds apart.
4. The counters are read again and the observers' transcripts are collected.

**The verdict.** A strict verdict judges each output against both sources, with the records whose
key fails as the expected failures of the source without acknowledgements. On each output, every
other record must be delivered exactly once, none of the expected failures may reach it, and the
message errors of the processor that feeds it must rise by exactly 24. No negative-outcome counter
may rise, and the only error events allowed are the two processors' reports of those records,
`deduplicator 'chaos_keys_dedup' message error in domain 'chaos_keys': deduplicator
'chaos_keys_dedup' DEDUPLICATE ON side error …` and `reorderer 'chaos_keys_order' message error in
domain 'chaos_keys': reorderer 'chaos_keys_order' BY side error …`. The scenario passes only when
both verdicts pass, and each symptom names the path, `deduplicated` or `ordered`, whose verdict found
it.

**Evidence.** `key-failures/` holds the placement, the settle observations, both snapshots of each
kind of counter, the observers' transcripts, `delivery.json` for the deduplicator's output and
`delivery-ordered.json` for the reorderer's.
`results/key-failures-progress.json` summarizes them, and `results/symptoms.json` names the symptoms
an expected failure matches. `just test-chaos-key-failures` runs the scenario's option checks, its
fixture generator and its verdict without Docker.

### Password Rotation

See [Cluster User Management](./cluster-user-management.md) for the session cutoff and account
lifecycle invariants verified by `password-rotation`, `user-access`, and `user-deletion`.

The `password-rotation` scenario follows a domain clock from a follower with its own
account, then stops the leader while the Kafka workload continues. The new leader changes the
account's password. The original clock client must end with revoked authentication, the previous
password must be refused, and a new client must sign in with the replacement. After the stopped
node returns, the shared ledger checks every accepted record and allows zero duplicates. Run the
same scenario under the release and Deloxide diagnostic images.

### User Access

The `user-access` scenario creates a labeled operator account that follows a domain clock from a
follower while another user's Kafka workload runs continuously, then stops the leader. The new
leader disables the account (`ALTER USER sam DISABLE;`), verifying the open clock ends with revoked
authentication, new sign-ins receive the generic authentication refusal, and `DESCRIBE USER` reports
`disabled` with the retained labels. The new leader then re-enables the account (`ALTER USER sam
ENABLE;`), verifying a fresh sign-in succeeds with the original password and reports `enabled`.
After the stopped leader returns, the shared ledger checks every accepted record and allows zero
duplicates. Run the same scenario under the release and Deloxide diagnostic images.

### User Deletion

The `user-deletion` scenario creates a replacement administrator and a labeled operator account
(`sam`) that follows a domain clock from a follower while another user's Kafka workload runs
continuously, then stops the leader. On the elected successor, the replacement administrator deletes
both the initial bootstrap user (`DELETE USER default;`) and `sam` (`DELETE USER sam;`), verifying
the open clock ends with revoked authentication and deleted `sam` receives the generic
authentication refusal. It then recreates `sam` with the same password and new labels, confirming a
fresh sign-in succeeds without inheriting the former account's labels, and restarts the stopped
leader with its bootstrap secret still set, verifying the returning node rejects the deleted initial
user's credentials. After the returning node rejoins, the shared ledger checks every accepted record
and allows zero duplicates. Run the same scenario under the release and Deloxide diagnostic images.

### Credential Renewal

```bash
just chaos run credential-renewal --image nervix:al2023
```

A node reads the files it was started with again only when SIGHUP asks it to, as [Node File
Reload](node-file-reload.md) describes. This scenario qualifies, on three nodes and
under the continuous Kafka load, that a renewal of a node's interconnect credentials from the same
authority stays unread until the signal, is then applied and presented to new handshakes, that files
which do not form a node's credentials are refused while the node keeps every file it had, and that
the reloads lose or repeat no record while the renewals retire the connections the records cross.
The ingestor, the relay and the emitter run on `node-1`, `node-2` and `node-3`, so every node of the
cross-node path reloads.

Each node's credentials are mounted file by file, and a bind mount of a single file keeps the file it
was given, so every step writes the new contents over the mounted files in place. The run's
`certificate-probe` helper, in the pinned Python image, reads the certificate a node's interconnect
listener presents to a new TLS handshake, verified against the run's authority.

**The sequence.** Each step sends one node one SIGHUP with `docker kill --signal HUP`:

1. `unchanged`: `node-1`'s files stay as they were. Its reload must find no change, and its listener
   must keep presenting the certificate it was started with.
2. `renewal`: `node-2`'s key and certificate are renewed from the run's authority with the same
   identity. Five seconds later, five times the one-second poll with which a node used to read its
   files again, its listener must still present the previous certificate. After the signal the node
   must log `node file reload applied` naming its interconnect credentials and present the renewed
   certificate.
3. `refusal`: `node-3`'s key is replaced by a fresh key that does not match its certificate. After
   the signal the node must log `node file reload refused; the node keeps every file it had` naming
   its interconnect credentials, and keep presenting its certificate.
4. `correction`: `node-3` gets a renewed key and certificate, applies them on the signal and presents
   the renewed certificate.

**The verdict.** Every step must log exactly one outcome for its signal. Throughout, no node may stop
or restart, and the cluster must stay whole with its leader, its term and its owners. After the
final boundary the [strict verdict](#the-strict-verdict) admits no duplicate, missing or changed
record, no negative acknowledgement or emitter failure and no error event. The symptoms are
`reload-outcome-missing`, `reload-outcome-repeated`, `unchanged-reload-changed`,
`renewal-presented-early`, `renewal-not-applied`, `renewal-not-presented`,
`refused-reload-not-reported`, `refusal-changed-certificate`, `output-stalled`, `node-restarted`,
`cluster-not-whole`, `ownership-moved` and `leadership-changed`, beside the strict verdict's own.
Every symptom is a recovery finding.

**Evidence.** `credential-renewal/` holds each step's probes, the log lines of every outcome, the
cluster and owner observations and `delivery.json`; `results/credential-renewal-progress.json`
summarizes them and `results/symptoms.json` names the symptoms. The smoke suite runs this scenario
as its `credential-renewal` entry, and the soak suite repeats it. `just
test-chaos-credential-renewal` runs its option checks, its file replacement, its probe and its
verdict without Docker.

### Correlator Comparison

```bash
just chaos run correlator-comparison --image nervix:al2023 --nodes 3
just chaos run correlator-comparison --image <image of the base revision> --nodes 3 \
    --expect-failure missing-records,unexpected-records,unreported-failures
```

This scenario is the chaos reproduction of [Error Handling
06](https://app.clickup.com/t/86bd54e26) and of [Processor Keys
03](https://app.clickup.com/t/1k5v1m77hx5): when a correlator's key cannot be computed for an
incoming record, that record alone fails, and every record waiting on the other side stays for the
records that come after it. Orders wait in a correlator for their payments while payments arrive,
some of whose keys cannot be computed, and a [strict verdict](#the-strict-verdict)
judges every pair the correlator writes against the [expected pairs](#expected-pairs) of the records
its sources accepted. The baseline path keeps its own traffic in its own domain, and its ledger
stays strict.

**The graph.** `fixtures/correlator-comparison.plexus` runs in its own domain, `chaos_correlate`.
Two Kafka ingestors of orders, one that acknowledges, in `MODE ACK PARALLEL MAX 64`, and one in
`MODE NO ACK`, and a Kafka ingestor of payments in `MODE NO ACK` each read their own topic.
The fixture uses the record's `branch_name` field as its branch key. The correlator
`chaos_correlate_settle` pairs an order with a payment of its branch by the key
`chaos_correlate_key`: the order inherits its `order_id` and sets `payable = true`, and the payment
inherits its `order_id` and sets `payable = right.amount / right.units > 0`. It matches `EARLIEST`,
with a `MAX TIME` of 30 minutes that no record reaches. It writes each pair as one record whose
`event_id` names both of its records, and a Kafka emitter with an idempotent producer writes the
pairs to `chaos_correlate_output`.

**The trigger.** `fixtures/generate-correlator-comparison.jq` writes 30 orders on each of the
branches `alpha` and `beta`, alternating, under one numbering: the orders of even order numbers go
to the source that acknowledges and the others to the source without acknowledgements. It writes
one payment for every order, in the orders' order. Ahead of the payment of every fifth order of a
branch comes a payment of zero units: dividing its amount by its units fails, so its key cannot be
computed. Each of the twelve such payments arrives while the orders of its branch wait, and every
order still has a later payment of its own. An image whose correlator takes a failed key or
comparison for a match pairs the first such payment of a branch with the branch's earliest order,
and acknowledges every other waiting order of the branch as an extra match. The orders without
acknowledgements are lost with that, so their own payments find no order. That image also refuses the acknowledgement of every record it pairs, so the source
that acknowledges reads its orders again, which hides its own losses as Kafka always does, and its
orders read again wait without a partner, so it never confirms its positions. The red run therefore
expects `missing-records`, the pairs the lost orders never make, `unexpected-records`, the pair of
a payment that could not be compared, and `unreported-failures`; it also shows
`negative-acknowledgements` and `error-events` from the refused pairs. The failing payments come
from a source without acknowledgements, so a payment the correlator refuses is not read again.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node, the graph is installed, and the
   [negative-outcome counters](#negative-acknowledgements) of the orders ingestors and the emitter
   are read.
2. The orders of each order source are produced as a [burst](#burst-loads) and wait in their topic.
   `START` follows. Within 180 seconds, the nodes' public metrics must show that the correlator
   received every order, and the output must hold no pair yet.
3. The payments are produced as a burst.
4. Within 300 seconds, every source must have confirmed every position it read and the output must
   stand still for three observations five seconds apart.
5. The counters and every node's metrics are read again, and the observers' transcripts are kept.

**The verdict.** `expected-pairs.sh` derives the expected pairs, and the payments whose key fails,
from the accepted ledgers: both order sources' on the left, the payments' on the right.
`verify-correlator-comparison.sh` keeps every symptom of the strict verdict over the pairs, with the
counters and the observers as inputs. The correlator's report of each key failure is an expected
error event, so any other error event is a symptom. Two more symptoms join:

| Symptom | When |
| --- | --- |
| `unreported-failures` | `nervix_message_errors_total` counted fewer `evaluation` errors of the operation `correlate` on the correlator than there are payments whose key fails |
| `unexpected-message-errors` | It counted more of them than that |

**Evidence.** `correlator-comparison/` holds the observations of the waiting orders, the settle
observations, the expected pairs and the failing payments, both counter snapshots and metrics, the
observers' transcripts, `delivery.json` and `verdict.json`.
`results/correlator-comparison-progress.json` summarizes them, and `results/symptoms.json` names the
symptoms an expected failure matches. `just test-chaos-correlator-comparison` runs the scenario's
option checks, its fixture generator, its expected pairs and its verdict without Docker.

### Correlator Takeover

```bash
just chaos run correlator-takeover --image nervix:al2023 --nodes 3
just chaos run correlator-takeover --image <image of the base revision> --nodes 3 \
    --expect-failure missing-records
```

This scenario is the chaos reproduction of [State Replication
04](https://app.clickup.com/t/1k5v1m77hfz): the records a correlator holds while they wait for a
partner outlive the node that held them. Orders wait in a correlator, its node is killed, and the
payments arrive once another node runs the correlator. A [strict verdict](#the-strict-verdict)
then judges every pair, and every order that nobody pays. The baseline path keeps its own traffic
in its own domain.

**The graph.** `fixtures/correlator-takeover.plexus` runs in its own domain, `chaos_takeover`, on
the branches `alpha` and `beta`. Four Kafka ingestors each read their own topic: orders from a
source that acknowledges, orders from a source in `MODE NO ACK`, orders that nobody pays, and
payments, the last two in `MODE NO ACK` as well.

- The correlator `chaos_takeover_settle` pairs the orders of the first two sources with their
  payments by `order_id`. It matches `EARLIEST`, with a `MAX TIME` of 30 minutes that no record
  reaches.
- The correlator `chaos_takeover_remind` holds the orders that nobody pays. Its `MAX TIME` is three
  minutes, and its `ON CORRELATION TIMEOUT SEND TO` action forwards each order, unchanged, as a
  reminder.

One emitter writes the pairs and another the reminders, both to `chaos_takeover_output`.

**The placement.** On three nodes the ingestors, relays and emitters run on the leader and both
correlators on one follower, moved there with `RELOCATE` before `START`. Killing that follower
takes the correlators' node and nothing else, so what the verdict finds missing was lost with the
waiting records. `RUNTIME_STATE_REPLICA_COUNT` is 1 and `RUNTIME_STATE_SNAPSHOT_INTERVAL` ten
minutes, so no periodic save falls into the run, and the node that takes over has only what the
owner published to it. With `--nodes 1` the one node is killed and starts again from its own volume,
and the interval is one second.

**The sequence.**

1. 100 orders per branch, half from each of the two order sources, are produced as a [burst
   load](#burst-loads), and `START` follows. Once the correlator received them all, ten more per
   branch follow that nobody pays. The run goes on once both correlators received every order, and
   the sources without acknowledgements confirmed every position they read, so that they never read
   an order again.
2. The run holds for ten seconds, ten times the interval at which an owner publishes what its
   correlator holds.
3. The correlators' node is killed. Within 180 seconds another node must own both correlators and
   answer what they hold.
4. Two installments for every order arrive as a burst, all the first ones before any second one.
   Within 300 seconds every source must have confirmed every position it read, and the output must
   stand still for three observations five seconds apart.
5. The run waits for the reminders, at most a minute longer than the last one is due.
6. The killed node starts again and rejoins, and the output must stand still once more.

**The verdict.** `verify-correlator-takeover.sh` runs the strict verdict with one source for each
promise: `acked-pairs` and `unacked-pairs`, every order with its first installment, and
`unpaid-orders`, a reminder of every order that nobody pays. The crash itself fails acknowledgements
and raises error events, so neither joins this verdict.

The source that acknowledges reads its unconfirmed orders again after the crash. Such an order can
wait twice, as the record the correlator kept and as the one that was sent again, and the second
one meets the second installment. These second matches are the one tolerance of the verdict. They
are counted, and judged as the source `second-matches`, so none may repeat or change. An order whose
source never sends again has no second record, so its second installment must meet nothing. One more
symptom joins the strict verdict's:

| Symptom | When |
| --- | --- |
| `unexplained-second-matches` | There are more second matches than orders the source read again, by its `nervix_messages_total` |

An image that keeps the waiting records in their owner's memory alone loses all of them. The
source that acknowledges hides that, since it sends its orders again. The red run therefore expects
`missing-records`, the pairs of the orders without acknowledgements and the reminders.

**Evidence.** `correlator-takeover/` holds the placement, the observations of the waiting orders, the
takeover with how each correlator's state came through it, the correlators' descriptions before the
crash, after the takeover and at the end, the settle observations, the crash evidence, the expected
pairs of each source, `verdict-delivery.json` and `verdict.json`.
`results/correlator-takeover-progress.json` summarizes them, and `results/symptoms.json` names the
symptoms an expected failure matches. `just test-chaos-correlator-takeover` runs the scenario's
option checks, its fixture generator and its verdict without Docker.

## Correctness Reproductions

A correctness fix removes a way for Nervix to lose, repeat, reorder or change data it accepted, or
to tell a source something untrue about that data. [Correctness
fixes](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#correctness-fixes) in `AGENTS.md` is
the rule for such a fix. Its chaos reproduction fails on the image of the base revision with the
defect's own symptom and passes on the image of the fix. [Proving A Fix](#proving-a-fix) says how a
task shows both.

The other scenarios can pass although such a defect exists. A paced load leaves almost nothing
waiting in a buffer when something is taken away, a fault ledger accepts identical replay
duplicates, and a source that acknowledges sends a dropped record again. [Guarantees And
Limits](#guarantees-and-limits) states each of these limits. The pieces below give a reproduction
what it needs instead. They belong to the one harness under `scripts/chaos`: the first reproduction
to need a piece adds it, every later one reuses and extends it, and none copies it into a harness of
its own. [Graceful Stop](#graceful-stop) is the first.

### Proving A Fix

In the commands below, `SCENARIO` is the reproduction, and `TASK` is a prefix that keeps the images
and runs of one task apart from those of another.

**The scenario comes first.** Take the reproduction that already reaches the defect, or add one. Its
verdict names the defect's own symptom, and nothing in the scenario may hide it. That takes a
[burst](#burst-loads) where work has to be waiting, a [source without
acknowledgements](#sources-without-acknowledgements) where a record could be dropped, and the
[strict verdict](#the-strict-verdict) where nothing may arrive twice. Commit the scenario without
any of the fix: an image built from that commit holds the product of the base revision.

**Red.** Build that image and run the scenario on it, naming the symptoms the defect predicts:

```bash
just docker-build-al2023 23 nervix:TASK-base
just chaos run SCENARIO --image nervix:TASK-base --run-id TASK-red \
    --expect-failure SYMPTOM[,SYMPTOM...]
```

The defect's own symptom is what the defect does to the records of this load, named before the run.
A stop that cuts buffered records, for example, shows `missing-records` at the source without
acknowledgements and `duplicate-records` at the one that acknowledges. When a symptom does not
appear in every run, expect only those that do, as [Paused Endpoint](#paused-endpoint) does; the
verdict still names the others when they appear.

The run is red evidence only when it exits 0 with the outcome `reproduced`. A run that passed, or
that failed for another reason, shows nothing about the defect; see [Expected
Failures](#expected-failures). The red image may also be the overlay that
`just build-chaos-local-image` builds from the same commit, which compiles only a debug server and
CLI. The red run is recorded on the task before the fix is written.

**Green.** Build the release image and the diagnostic image of the fix. Run the same scenario
without `--expect-failure`, five times in a row on the first and once on the second:

```bash
just docker-build-al2023 23 nervix:TASK-fix
just docker-build-diagnostic deloxide-order 23 nervix:TASK-fix-diagnostic
for run in 1 2 3 4 5; do
    just chaos run SCENARIO --image nervix:TASK-fix --run-id "TASK-green-${run}" || break
done
just chaos run SCENARIO --image nervix:TASK-fix-diagnostic --run-id TASK-green-diagnostic
```

Images that CI built from the pull request serve as well. A run that does not pass ends the series,
whatever its [category](#verdicts-findings-and-failure-categories). Its evidence is kept and its
cause found, and a new series of five starts, under new run IDs because a run refuses one whose
directory exists.

**Unchanged.** Red and green judge the same scenario: its options, graph, load, expected results and
verdict. When one of them changes after the red run, the red run is repeated with the changed
scenario, and the green series starts over.

**Recorded.** A run directory stays on the machine that ran it, so the task carries the proof in its
ClickUp comments:

| Recorded | Where a run keeps it |
| --- | --- |
| The base and the fixed revision | `image_revision` in `manifest.json`, which names the commit an image was built from. For the red image, also the base revision that commit builds on |
| The image digests | `resolved_image_id` and `resolved_repo_digests` in `manifest.json` |
| The commands | The `just chaos run` lines as they ran, with their options and run IDs |
| The red result | `expected_failure` in `manifest.json`, and each symptom with its detail in `results/symptoms.json` |
| The green results | `status`, `started_at` and `finished_at` in the `manifest.json` of every run, in the order they ran, and the verdicts in `results/`. The diagnostic run adds `results/diagnostic-evidence.json` |
| The artifacts | An attached archive with each run's `manifest.json`, `phases.ndjson`, `results/`, `traffic/` and the scenario's own directory |

**In a suite.** An entry in `suites.json` keeps the defect from returning unnoticed. The `chaos`
label runs the `smoke` suite, and the `chaos-soak` label the `soak` suite. An entry names its shard,
its budget and its run, and may carry a note:

```json
{"id": "graceful-stop", "shard": 17, "budget_minutes": 12,
 "note": "the chaos reproduction of Graceful Lifecycle 01", "run": ["graceful-stop"]}
```

It joins the shard with the smallest execution budget, which `just chaos suite shards SUITE` prints.
Its own budget follows [Budgets And Timing](#budgets-and-timing). Until the CI worker has measured
the entry, that budget is an estimate, and the [catalog](#catalog) says what it rests on. An entry
never carries an expected failure. `just test-chaos-suites` checks the definitions, and the
catalog's tables change with them.

A new scenario is registered with the runner first: its options, bounds and symptoms in
`run-baseline.sh`, its usage and description in `chaos.sh`, and a self-test of its verdict that
`tests/self-test.sh` runs and a `just test-chaos-*` recipe starts alone. This chapter gets its row
in the [Scenario Catalog](#scenario-catalog), its recipe under [Commands](#commands) and its own
section.

**A change that is no fix.** A change that rewrites a path a reproduction covers runs that
reproduction without `--expect-failure` on the image before the change and on the image after it,
and both runs must pass.

**No reproduction.** A defect that chaos cannot reproduce needs the exception `AGENTS.md` describes,
approved on the task before the fix is accepted.

### Inferencer Input Failures

`just chaos run inferencer-errors --nodes 3 --image IMAGE` sends good and invalid model inputs
from two Kafka sources. One waits for acknowledgements and the other does not. A stateless
inferencer calculates a score for each good record and sends it to both score destinations. Its
own error rule sends a record that fails input preparation to the review topic once. Both output
routes also have review rules, so the review ledger shows exactly which rule handled each record.

The verdict compares both score ledgers and the review ledger to the inputs accepted by Kafka.
It requires the exact record IDs, scores, error class, operation and handler, and checks source
completion and negative-outcome counters. The broken image reports
`inferencer-error-duplicates` when the two route rules review the same failed input. The
`inferencer-errors/` directory keeps the ledgers, counters, model identity and verdict. The
scenario runs in the soak suite.

### Window Result Failures

`just chaos run window-result --nodes 3 --image IMAGE` sends two pairs of readings from
each of two Kafka sources. One source waits for acknowledgements and the other does not.
The window builds two outputs from each pair. The first acknowledged pair sums to zero,
so its ratio cannot be computed. The expected total for that pair is still zero.

The verifier calculates the expected totals and ratios from the accepted Kafka records, using
each result's first and last record IDs to check which readings contributed. It expects one
evaluation error in the error topic for the failed ratio. It also checks that the acknowledged
source read each payload once and that no negative-outcome counter increased.
`window-result/` holds the accepted inputs, observed results, and counter evidence.
The verdict in `results/symptoms.json` names the failed checks.

### CBOR Decimal And Float Values

`just chaos run cbor-decimal --nodes 1 --image IMAGE` sends a CBOR record through a Kafka ingestor
and emitter. The record holds an exact price, two float readings, and lists of both float types.
After the domain drains, the output topic must hold exactly one record with the expected CBOR bytes.
The scenario keeps the input and output payloads and a verdict under `cbor-decimal/`. An incorrect
count reports `cbor-record-count`, and changed bytes report `cbor-values-changed`.

### Window Terminal

`just chaos run window-terminal --nodes 3 --image IMAGE` reproduces the defect [Terminal
Windows 01](https://app.clickup.com/t/86bd6tdm1) repairs: an `ATTACHED` window that holds each
reading's acknowledgement until it steps past the reading, so every planned operation and every
failed result makes an acknowledged source send readings again while the window still holds them.
The domain `chaos_terminal` installs `fixtures/window-terminal.plexus`. An acknowledged and an
unacknowledged Kafka source each feed two branches of one window, which takes three readings per
branch and names the first and the last reading of each result. Five bursts
(`fixtures/generate-window-terminal.jq`) leave one uncounted reading in every branch's window
between two bursts, while the run performs, in turn, `RELOCATE` of the window, `DRAIN NODE` of the
node that runs it followed by `UNCORDON NODE`, a graceful restart of that node, and a quiesced
backup of the domain followed by `STOP` and a restore of the archive as `chaos_terminal_restored`
with `--resume`, which reads the last burst. The first window of each acknowledged branch sums to
zero, and a junction downstream divides by the total with no arm for the failure, so those results
fail after the window produced them.

The verdict is strict. `window-terminal-expected.jq` derives each branch's results from the
accepted readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly
those results, every field included: a reading counted twice or not at all changes a result, and a
result produced twice is a duplicate. The negative-outcome counters of the segment before the
restart must not increase; a process restart resets them, so later segments are not compared. The
verdict (`verify-window-terminal.jq`) names `window-results`, `negative-acknowledgements` and
`emitter-failures`. `window-terminal/` holds the accepted inputs, the expected and observed results,
the placements, each operation's answer and the counter evidence. `just test-chaos-window-terminal`
checks the option rules, the burst generator, the expected results and the verdict without Docker.

### Returning Branch

`just chaos run returning-branch --nodes 3 --image IMAGE` reproduces the defect [Branch Ownership
13](https://app.clickup.com/t/1k5v1m78nx1) repairs: a node that restarts from a list of a window
processor's branches older than the window a branch saved, and writes an empty window over the rows
of the key's present branch. `--nodes 1` runs it on one node. The domain `chaos_returning` installs
`fixtures/returning-branch.plexus`: an acknowledged Kafka source feeds a window that sums three
readings per branch, under a parametrizer that holds two branches. A record is a reading, a row for
the window, or a touch, which keeps its branch active and which the window's `WHERE` leaves out.

The run [keeps the two saves of a processor apart](#keeping-two-saves-apart) to leave every node a
stale list, one burst (`fixtures/generate-returning-branch.jq`) at a time. Which branch is the less
recently active decides which one a new key replaces, so every record that changes that order is a
burst of its own:

1. acme and then beta send one reading each, and the run holds while each processor saves its list
   of both branches and their windows on the one-second interval.
2. `ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h`, and a hold, so the next save of every
   list is an hour away.
3. gamma takes the place of acme, the less recently active branch, beta's touch leaves gamma the
   less recently active one, and acme returns in gamma's place, as a new branch whose window takes
   one reading.
4. The interval falls back to one second, and every window saves at once, acme's returning reading
   included, while each list still names the branch acme had before.
5. Every node is killed and started again from its own volume, as in [Cluster
   Restart](#cluster-restart).
6. acme and beta send the readings that complete their windows.

Each step waits until the source has confirmed its records; the last one also waits for both
results, and when they do not come it records that and goes on to the verdict. The verdict is
strict.
`returning-branch-expected.jq` derives the results from the accepted records: the readings of each
lifetime of each branch, three at a time in sequence order, so the window a lifetime leaves open when
its branch ends produces nothing. `verify-ledger.sh` requires exactly those results, every field
included. The verdict (`verify-returning-branch.jq`) names `window-results`, and
`returning-row-lost` with the event id of acme's returning reading when no result starts with it.
`returning-branch/` holds the accepted records, the expected and observed results, each interval
change with every node's installed parameters, the crash evidence, and the window's state and the
parametrizer's description after acme returned, before the crash, after the restart and after the
last step.
`just test-chaos-returning-branch` checks the option rules, the record generator, the expected
results and the verdict without Docker.

### Drained Expiry

```bash
just chaos run drained-expiry --image nervix:al2023
just chaos run drained-expiry --image <image of the base revision> \
    --expect-failure branches-expired-holding-work,missing-records,duplicate-records,negative-acknowledgements
```

This scenario is the chaos reproduction of [Graceful Lifecycle
12](https://app.clickup.com/t/86bd1jvtg), which counts a branch's `TTL` from the moment the branch
has finished everything it holds. Counted from the last input instead, the `TTL` passes while
records still wait in the branch, and the branch expires and drops them.

**The graph.** `fixtures/drained-expiry.plexus` runs in its own domain, `chaos_drained`, under a
parametrizer with a `TTL` of 15 seconds. A Kafka ingestor in `MODE ACK SEQUENTIAL` and one in
`MODE NO ACK` each read one payload, a JSON array that a JAQ codec unfolds, and nothing after it.
A payload holds eight records for each of seven lanes. Each lane of each source has two branches of
its own, so the records of one lane never keep a branch of another lane alive. Every node scans for
expired branches once a second. Six lanes rest for 45 seconds, three times the `TTL`, or longer:

| Lane | Where its records wait |
| --- | --- |
| `deliver` | Nowhere: they pass every stage and are delivered before the destination goes away |
| `ingestor` | In each ingestor's route buffer, `FLUSH EACH 45s`, on `node-1` |
| `collector` | In the input collector of the junction `chaos_drained_collector`, `COLLECT FOR 45s`, on `node-3` |
| `junction` | In a route buffer of the junction `chaos_drained_forward`, `FLUSH EACH 45s`, on `node-3` |
| `reorderer` | In the reorderer `chaos_drained_orderer`, `MAX TIME 45s`, on `node-3` |
| `emitter` | In the buffer of the emitter `chaos_drained_holder`, `FLUSH EACH 45s`, on `node-2` |
| `waiting` | On `REQUIRED WAIT` in the junction `chaos_drained_waiter`, on `node-3`, until their state arrives |

The source without acknowledgements shows a dropped record as missing. The acknowledged source
sends its whole payload again when one of its records is dropped, so its `deliver` lane, which the
destination has, arrives twice.

**The sequence.**

1. One [error-event observer](#error-events) attaches per node. The graph is installed and placed
   while its domain is stopped, and the [negative-outcome counters](#negative-acknowledgements) are
   read.
2. Each source's payload is produced as a [burst](#burst-loads) and waits in its topic. `START`
   follows. Within 60 seconds the nodes' public metrics must show the `deliver` lanes delivered and
   every other lane where the table puts it.
3. The destination goes away: netem on the broker drops every packet the broker sends to `node-2`,
   as in [Graceful Stop](#graceful-stop). It returns 70 seconds after the records came to rest.
   That is time for every lane but the waiting one to leave its place, reach the emitters and wait
   there for longer than another `TTL`.
4. The destination returns. Within 90 seconds only the four branches of the waiting lanes may be
   left.
5. Only now does the state arrive that the waiting records need. Within 120 seconds both sources
   must have confirmed everything they read, no branch may be left, and the output must stand still
   for three observations in a row.
6. The counters are read again, the observers' transcripts are kept, and the verdict follows.

An image whose branches expire while they hold records misses the bounds of steps 4 and 5. The run
goes on, and the verdict judges what it observed.

**The verdict.** The [strict verdict](#the-strict-verdict) judges both sources, with the counters
and the observers as inputs, and the [branch lifetimes](#branch-lifetimes) add when the branches
expired. The steps that free the branches' work are `START` for the `deliver` lanes, the
destination's return for five lanes, and the state's arrival for the waiting ones. A failing verdict
is a product finding, and `results/symptoms.json` names every symptom for an [expected
failure](#expected-failures). A run that would pass, but whose outage kept the records of the five
lanes from the destination for less than one `TTL`, did not test what it is for and ends as an
injection failure.

`drained-expiry/` keeps the placement, the outage's rules, dry run and Pumba log, every reading of
the metrics in `observations.ndjson`, the reading at rest, the plan of the steps, the settle
observations, the counters before and after, the observers' transcripts and both verdicts.
`results/drained-expiry-progress.json` summarizes them.

The scenario covers records that an attached path holds. Branches with a generator, windows and
session subscriptions are the subject of Cucumber scenarios.

### Database Failure

`just chaos run database-failure --image IMAGE` reproduces a node that keeps running after one of
its local databases can no longer write. It runs the [stateful](#stateful) graph, milestone,
recovery and processor verdicts on three nodes, places the stateful work on `nervix-3`, and replaces
the stateful fault with a [storage fault](#full-volumes) on `nervix-3`'s own volume. That node is
the one the deployment isolates, so the scenario takes no `--fault-node`.

- `--fault node-volume`, the default, fills the volume of the node database, where the state owner
  writes its runtime state checkpoints every second.
- `--fault consensus-volume` fills the volume of the consensus database instead. While it waits for
  `nervix-3` to end, and through the stall window, the run commits a resource canary through
  another node every five seconds, each bounded to five seconds, so `nervix-3` keeps having to
  append to its Raft log. A voter whose consensus stopped can leave a canary unanswered; only the
  appends matter. A consensus write that fails may still have reached the log, so the run never
  treats the failed write as absent: recovery reads the log back.

**The deployment.** `compose.database-failure.yaml` mounts `nervix-3`'s database directory on a
256 MiB tmpfs volume, with the consensus database and the resource store on ordinary volumes inside
it; `compose.consensus-failure.yaml` mounts the database directory on an ordinary volume and the
consensus database on the tmpfs volume. The holder gives the ordinary volumes to the image's user
before the node starts, because Docker creates a nested mount point as root. A node's database
volume must hold every resource quota, so for the node volume the bootstrapping node seeds
`RESOURCE_MAX_ARCHIVE_BYTES` and `RESOURCE_MAX_EXTRACTED_BYTES` of 64 MiB; the fixtures' resources
are far smaller. `manifest.json` records the volume size and the seeds under `deployment`.

**The fault.** The milestone and the volatile interval run as in the stateful scenario. While the
load holds, the run reads durable progress, then releases the load as the fault begins and fills the
volume, so the graph keeps advancing on a database that refuses writes. The first write that needs
a new page fails. A few writes may still fit the partly written last page of a file, so the failure
can follow the fill by a few seconds, and those writes are durable.

**The node must end at once.** The run waits 30 seconds for `nervix-3` to end by itself. Its
checkpoints and Raft appends follow the load and the canaries within seconds, so the bound leaves
room for a loaded worker. A node that ends must end with status 1 and the report
`fatal failure requires immediate process exit: cause=local node database`, or
`cause=local consensus database` for the consensus volume. Its die event without a kill, then the
explicit start, are the only node lifecycle events the run allows.

**A node still running at the bound is the defect.** The run observes its durable progress for
20 more seconds, in which 20 records arrive, while the fill holds:

- for the node volume, the stateful source's end, the stateful group's committed offset, the owner
  of `chaos_counter` and the persisted revision of every branch, which `SHOW WASM PROCESSOR
  chaos_counter STATE header` reports through another node
- for the consensus volume, `nervix-3`'s own Raft log and applied indexes and the other nodes' log

It then ends the node with a planned Pumba SIGKILL, proven as a [crash](#process-faults) is, so the
run still reaches its recovery and verdicts; the kill, its exit 137 and the explicit start are then
the allowed lifecycle events.

Either way the run reads durable progress again once the node has ended, runs the stateful
failover checks, holds the outage for `--outage-seconds`, heals the volume, starts the same container
and requires it to serve. The stateful recovery and every processor verdict then judge the rest: the
node recovers from what reached its volume, and the graph keeps the stateful delivery semantics.

**What the failed node answered.** The writes that fit the last page make the moment of the fill the
wrong boundary, so the run judges the state that recovery restores. A WASM processor answers an
input once its state is saved in memory, so the failed node can have answered records that no copy
of the state holds. The counter verdict therefore asks what it asks after every
[stateful](#stateful) fault: every guest count after recovery holds what the milestone made durable
and every record since recovery. On an image that keeps the node alive, the stall window also tells
whether the node went on answering input whose changes its disk did not take.

**The verdict.** `verify-database-failure.sh` names:

| Symptom | When |
| --- | --- |
| `node-kept-running` | `nervix-3` was still running when the 30-second bound expired |
| `durable-progress-stalled` | While it kept running and owned the work, the source advanced and neither the committed offset nor any persisted checkpoint revision did; for the consensus volume, the other nodes' log advanced while `nervix-3`'s log and applied indexes did not, or it no longer reported them |
| `acknowledged-after-failure` | The committed offset advanced while no persisted checkpoint revision did, so the node went on answering input whose changes its disk did not take |
| `fatal-exit-unreported` | The node ended by itself, but not with status 1 or without the report naming its database |

The verdict cannot be judged, and the run fails as an observation failure, when the fill did not
hold through the stall window, when the source or the other nodes' log did not advance during it,
or when the node kept making durable progress on the full volume. Work that left the node during
the window is not judged there. `stateful/database-failure/` keeps the fill and heal, the
observations, the node log and the planned kill; `stateful/verdict-database-failure.json` keeps the
verdict, and `results/database-failure-progress.json` the stateful progress with it.

A red run on the image of the base revision records
`--expect-failure node-kept-running,durable-progress-stalled`; the fix then passes without it. The
scenario is in no suite.

### Node-Owned File Failure

Run `just chaos run node-file-failure --image IMAGE` on the packaged release image and the matching
diagnostic image. The scenario fills one volume at a time while the other volumes hold their data.
It sends a resource upload to the leader, publishes a resource for a follower to fetch, and streams
a backup archive to the leader for restore. The controller chooses the current leader before each
operation, so a new election can change which server takes the next fault.

The run disables runtime state replicas so background checkpoint copies leave the restore's
staging volume alone. Resource replicas still fetch from the resource store.

The overlay gives each server a 32 MiB tmpfs for resources and a 256 MiB tmpfs for staging. The
larger staging volume leaves room for the healthy backup's snapshot reservations. Each volume
shares a mount with the holder container. At zero free blocks, the filesystem can still create
the empty staging file. The first write fails with
`No space left on device`. The verdict requires that write, the expected file family in the
`node-owned file failed` record, and one spontaneous exit with status 1. The controller records the
node's exit, logs and Docker events before it touches the filler or restarts the node.

While the failed node is down, the remaining nodes agree on a leader, commit a new domain and
deliver a record produced during the outage. After freeing the volume, the controller starts the
same container with the same volumes and waits for the cluster to settle. It verifies the resource
copies and runs a healthy backup and restore before the faults and again after recovery. Each
restore preserves the archived branch state and Kafka positions.

The `node-file-failure/` directory contains each operation's fill, exit, live traffic and recovery
evidence. `results/node-file-failure.json` includes the three outcomes and the traffic ledger.
`just test-chaos-node-file-failure` checks the mount wiring and verifies that the verdict rejects
the wrong operation, a killed process or an exit from a different process incarnation.

### Moved Branch

```bash
just chaos run moved-branch --image nervix:al2023
just chaos run moved-branch --image <image of the base revision> \
  --expect-failure window-results,readings-lost
just chaos run moved-branch --image <image of the base revision> \
  --expect-failure node-recorded-lost
just chaos run moved-branch --fault holder-crash --image nervix:al2023
just chaos run moved-branch --fault holder-crash --image <image of the base revision> \
  --expect-failure branches-returned,change-unfinished
just chaos run moved-branch --fault claimant-loss --image nervix:al2023
just chaos run moved-branch --fault claimant-loss --image <image of the base revision> \
  --expect-failure window-results,readings-lost
just chaos run moved-branch --fault row-claimant-loss --image nervix:al2023
just chaos run moved-branch --fault row-claimant-loss --image <image of the base revision> \
  --expect-failure rows-lost
```

When a parametrizer gets more partitions, some branches move: a new partition takes a branch over,
and the former partition gives its copy up. The run kills nodes right after such moves, before the
partitions' next regular save. `--fault` says which nodes, whether they come back, and so which
defects a run reproduces:

- **`cluster-restart`**, the default, crashes every node. It reproduces two defects:
  - The one [Partition moves: Ask the holder to forget a claimed key only after the claimant has
    persisted a lifecycle that names it](https://app.clickup.com/t/1k5v1m793x6) repairs. The new
    partition of a window used to go on with the window, and to have the former one give its copy up,
    before its saved list of branches named the branch. A node that crashed at that point came back
    without knowing that the partition had taken the branch over. The partition asked the former one
    again and got the window as it was before the move. The readings it had added itself were lost,
    although their source had been told that they were processed.
  - On three nodes, the one [Partition moves: Keep window readings from moved branches when every
    server restarts](https://app.clickup.com/t/1k5v1m799fp) repairs. A node that asked for a peer's
    address a moment before the peer started was told that the name does not exist. It kept that
    answer for thirty seconds and could not call the peer meanwhile, although the peer was up. After
    ten seconds the leader recorded the healthy peer lost and gave its partitions to other nodes,
    which had nothing to start from. This happens in every run, so `node-recorded-lost` is what a red
    run expects. Whether readings are lost as well depends on when the peer is reached again, which
    differs from run to run. The verdict then names `window-results` and `readings-lost` too.
- **`holder-crash`** crashes only the node of the former partitions. It reproduces the defect
  [Partition moves: Let a partition save that it gave a key away before it confirms the
  forget](https://app.clickup.com/t/1k5v1m7946v) repairs. The former partition used to confirm that it
  had given a branch up while what it had saved still held the branch: a window's list of branches
  still named it, and a relay's saved rows still had its row. A node that crashed at that point came
  back with an outdated copy. The new partition had settled the move and did not ask again, so the
  partition change stayed open for as long as the branch lived.
- **`claimant-loss`** kills the node of a new partition and empties its volume, as if the server
  were lost together with its disk. The cluster keeps one state replica. The run reproduces the
  defect [Partition moves: Let a holder forget a claimed key only once the claimant's replicas hold
  its state too](https://app.clickup.com/t/1k5v1m7944m) repairs. The new partition used to have the
  former one give its copy up once its own node had saved the branch, while its replica learned of
  the branch only later. A node that was lost in between took the only copy of the window with it.
  The partition went on from its replica, which did not know the branch, and the window began anew.
  Its earlier readings were lost, although there had been a second copy of them before the move.
- **`row-claimant-loss`** loses the node of a new partition of the materialized relay in the same way.
  It reproduces the defect [Partition moves: Keep a relay's row in its old partition until the new
  partition's replicas have saved it](https://app.clickup.com/t/1k5v1m79n05) repairs. A replica of a
  relay used to confirm a row as soon as it had the row in memory, and to store it only with its own
  next regular save. The former partition gave its row up on that confirmation. A partition whose
  node was lost before that save went on from what its replica had stored, where the row was missing.
  The branch had no row until it sent its next record.

`cluster-restart` runs on three nodes or, with `--nodes 1`, on one; the other faults need three. The
domain `chaos_moved` installs `fixtures/moved-branch.plexus`: an
acknowledged Kafka source feeds a materialized relay, which keeps the last reading of each branch,
and a window that sums three readings per branch and names them, under a parametrizer with four
partitions. Eight partitions place beta in partition 4 instead of 0, gamma and delta in 7 instead of
3 and alpha in 6 instead of 2, while acme stays in 1. A run sends its readings one burst
(`fixtures/generate-moved-branch.jq`) at a time:

1. Every branch sends one reading, and the run holds while every partition saves its list, its windows
   and its rows on the one-second interval.
2. `ALTER PARAMETRIZER by_moved_key SET PARTITIONS 8`. A new partition of the relay takes its rows
   over at once, alpha's included, and the former partition gives them up once the new one saved them.
   A new partition of the window takes a branch over when the branch's next reading arrives.
3. beta, gamma and delta send one reading each. Partitions 4 and 7 of the window take the three
   branches over and partitions 0 and 3 give them up. alpha stays silent in partition 2, so the change
   is still open. The run goes on when the source has confirmed the readings and `DESCRIBE
   PARAMETRIZER` shows that the windows and the rows moved.
4. The nodes the fault names are killed and started again from their own volumes, and the run waits
   until every partition says again what it holds. When all three nodes were killed, `nervix-3`, which
   holds partitions 4 and 7, [starts late](#process-faults), once the others were told that its name
   does not exist.
5. Every branch sends the readings that complete its window. alpha's window moves with its first one,
   and the run waits up to two minutes for the change to finish.

A `claimant-loss` run gives its windows no row between the change and the loss, because a reading
that a branch has processed is not promised to outlive a node before the replica has it. The
branches send touches instead: records that the window's `WHERE` leaves out. A touch still reaches
the branch's partition, which takes the window over first. The run judges only what the windows held
before the change. These steps take the place of 3, 4 and 5:

1. beta and gamma send a touch each. Partitions 4 and 7 of the window take the two branches over and
   tell their replicas of them at once. From then on each may tell its replicas of further branches
   only after a publication interval, which `compose.claimant-loss.yaml` sets to ten minutes on
   `node-2` and `node-3`, the nodes of the new partitions. The former ones on `node-1` keep the
   default of one second: a former partition gives a branch up only once its own replica has [heard
   that the branch left](data-plane-concurrency.md#confirming-a-forget), so with ten minutes there
   the change could not finish in time.
2. delta sends a touch. Partition 7 takes its window over as well, and the source hears that the
   touch was processed. The run describes what every partition holds now. A partition that had the
   former one give delta's window up without making sure of its replica holds the only copy at this
   point.
3. The node of partition 7 is killed and its volume emptied. The run fails as an injection failure
   when the node died ten minutes or more after the first touch was sent. `loss/timing.json` holds
   both times.
4. The lost node's partitions go on from their replicas, and every branch sends the readings that
   complete its window while the node is away.
5. `DROP NODE` takes the lost node out of the cluster. Its container starts again from the empty
   volume, and a new server joins in its place. The interval falls back to one second, the rows
   move, and the run waits for the change to finish.

A `row-claimant-loss` run sends nothing between the change and the loss, because a record gives its
branch a new row and would hide that the old one is gone. The windows stay in their former
partitions until the branches send again. These steps take the place of 3, 4 and 5:

1. The new partitions of the relay take every row over. The former ones keep theirs as well, because
   no partition saves by itself for an hour.
2. `SYNC DURABLE TO OWNER` has every owner save what it holds. A relay offers its replicas every save
   it makes, so they copy the rows now. The statement asks nothing of the replicas, and their own next
   save is an hour away. The former partitions give their rows up once the replicas have confirmed
   them, and the run goes on when `DESCRIBE PARAMETRIZER` shows that they did.
3. The node of partition 7 of the relay is killed and its volume emptied. The run fails as an
   injection failure when the node died an hour or more after the change began, because the replicas
   could have saved the rows by themselves by then. `loss/timing.json` holds both times.
4. The lost node's partitions go on from their replicas. `SHOW RELAY moved_input MATERIALIZED STATE`
   then has to show the row of every branch, which is the reading it sent before the change, every
   field included.
5. Every branch sends the readings that complete its window. The lost node is replaced and the change
   finishes as in a `claimant-loss` run.

beta, gamma and delta send more readings than their windows need, so a window that lost its earlier
readings completes as well and shows which ones it holds.

The partitions of the window start anew at the change, and save their lists one snapshot interval
after that. The interval therefore decides which saves lie between the moves and the crash:

- A `cluster-restart` run [keeps the two saves of a processor apart](#keeping-two-saves-apart). The
  interval is an hour while the partition count changes and the windows move, so the next regular save
  of every list is an hour away. It then falls back to one second, which saves every window and every
  row, and the rows move.
- A `holder-crash` run lets everything move between two saves of the former partitions. The interval
  is two minutes from shortly before the change on. Within two minutes of the change the former
  partitions save once more. The new ones save the rows they took over two minutes after it, and the
  former ones then give theirs up. Only when the description shows that do beta, gamma and delta send
  the readings that move their windows. The run fails as an injection failure when the node died four
  minutes or more after the interval changed, because its partitions could have saved again by then.
  `crash/timing.json` holds both times.
- A `claimant-loss` and a `row-claimant-loss` run keep the interval at an hour from shortly before
  the change until the new server has joined. No regular save tells a replica of a branch, or stores
  a row on one, meanwhile. A shorter interval would not show the loss of the rows reliably: a
  partition and its replica both count it from the change, so their saves fall together, and chance
  would decide which one comes first.

Every run but a `cluster-restart` one also keeps the former partitions and the new ones on different
nodes. The run chooses one node as the holder, cordons the other two while it installs the
graph, and cordons the holder while the partition count changes. It fails as an injection failure
unless `SHOW CLUSTER STATUS` puts the whole graph on the holder, and the owners
`DESCRIBE PARAMETRIZER` names put exactly the former partitions there before the crash.

- The holder of a `holder-crash` run is `node-3`, or `node-2` when `node-3` leads the cluster, so
  its crash moves no leadership and leaves the node the CLI talks to up. The unavailability timeout
  is two minutes, so no other node takes the former partitions over while the holder is down, and
  each of them starts again from its own volume. The run checks the placement after the crash too.
- The holder of a `claimant-loss` and of a `row-claimant-loss` run is `node-1`, the one node that
  would begin a cluster of its own from an empty volume, so one of the other two is lost. The holder
  is cordoned while the partitions change, so each new partition has its replica on the other one of
  the two. The run fails as an injection failure when a new partition of the window, or of the relay
  in a `row-claimant-loss` run, has none.

The verdict is strict. `window-readings-expected.jq` derives each branch's results from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those results,
every field included. `window-readings-lost.jq` names the readings a window passed over: no result
counted them, although one counted a later reading of the same branch. The verdict
(`verify-moved-branch.jq`) names:

| Symptom | When |
| --- | --- |
| `window-results` | The results are not exactly those the accepted readings produce |
| `readings-lost` | A window passed readings over. The symptom lists their event ids |
| `branches-returned` | A partition held more branches at any time after the crash than right before it. Its `held` counts only the branches the changed count places elsewhere, which it gives up and never takes back. The symptom lists those partitions with both counts |
| `rows-lost` | The relay does not show the row of a branch, or shows another one, a minute after the lost node's partitions went on from their replicas. Only a `row-claimant-loss` run looks, before any branch sends again. The symptom lists the branches |
| `change-unfinished` | The partition change did not finish within two minutes of the last readings |
| `node-recorded-lost` | A leader recorded a node lost that the run did not lose for good itself, as a `claimant-loss` and a `row-claimant-loss` run do with one. Every other killed node is back long before the cluster may give it up. The nodes count those records in `nervix_control_plane_node_loss_proposals_total`, which starts again with every process |

`moved-branch/` holds the accepted records, the expected and observed results, each interval change
with every node's installed parameters, the descriptions that showed the moves of the windows and
the rows, `holdings.ndjson` with what every partition held right before the crash and in every
description after it, the crash evidence, every node's metrics at the end, and the window's state
and the parametrizer's description after the moves, before the crash, after the restart and at the
end. Every run but a `cluster-restart` one adds `placement/` with the chosen nodes, the cordons and
the installed graph's owners. A run that loses a node also names it and its replica in
`placement/lost-nodes.json`. Its `loss/` holds the kill, how many files the emptied volume held, the
owners and the states they had to reset once the replicas took over, and the answer to `DROP NODE`.
A `row-claimant-loss` run adds the answer to the `SYNC` in `sync.txt`, the rows the relay showed
after the loss in `rows-replaced.json` and the branches whose row it lacked in `lost-rows.json`.
`just test-chaos-moved-branch` checks the option rules, the record generator, the moves the run
waits for, the placement, when a crash or a loss comes in time, the order of the steps before and
while a node is lost, the rows it requires after the loss, the losses it counts, the expected
results, the lost readings, the branches that came back and the verdict without starting a container.

### Replaced Owner

```bash
just chaos run replaced-owner --image nervix:al2023
just chaos run replaced-owner --image <image of the base revision> \
  --expect-failure window-results,readings-lost
```

The run reproduces the defect [State Replication: Keep a former owner's last list of branches in its
own time as owner](https://app.clickup.com/t/1k5v1m796fb) repairs. A cluster can take a node for lost
while that node still runs, and give its window to another one. The former owner learns of it once
the cluster hears it again, stops its window and saves the window's list of branches a last time.
That save used to name the owner history of the new owner. When the former owner then became the new
owner's replica, it compared the two lists by their numbers alone. It kept its own list whenever that
one was numbered higher, reported its copy as current, and refused the window of every branch its
list did not name. Once the new owner was lost, the former owner took over without the branches that
had started in the meantime.

The scenario runs on three nodes with one state replica. The domain `chaos_replaced` installs
`fixtures/replaced-owner.plexus`: an acknowledged Kafka source feeds a window that sums three readings
per branch and names them, under a parametrizer with one partition. The source has one reading under
way at a time, so the window takes each as a batch of its own, and each batch numbers its list one
higher.

Two conditions let the former owner's list be numbered higher than the new owner's, and the run
arranges both. A new branch lifts its window's list to the number its parametrizer's partition gives
it, and that partition counts every batch as well, so the new owner's numbers stay behind only when
the partition fails over together with the window. The run therefore makes the partition's owner the
window's *former owner*. The partition must also go on from an old save of its registry. The
deployment commits a state snapshot interval of an hour, and `compose.hourly-scan.yaml` spaces the
branch expiration scans of every node an hour apart, so within the run a window's list and a
partition's registry are saved only when a branch appears, or as their unit moves or stops. A replica
still follows the windows themselves, at the publication interval of one second.

The *new owner* holds the window's copy. The *steady node*, which no fault touches, runs the source,
its relay and the emitter and answers the CLI. The readings come one burst
(`fixtures/generate-replaced-owner.jq`) at a time:

1. alpha sends three readings. Its live branch in `nervix_branches` shows which node owns the
   partition.
2. `RELOCATE` places the window on the former owner with its copy on the new owner, and a placement
   that requires these two nodes keeps it from the steady one.
3. alpha sends thirty readings. The former owner's list is now numbered thirty higher than the copy
   at the new owner. The run requires thirty batches of the former owner's own metrics and the
   partition still in place, and then holds while the replica follows the window.
4. The former owner is paused, as in [Pause And Resume](#pause-and-resume), for 95 seconds. The
   cluster takes it for lost and gives the window to the new owner. beta, a new branch, sends two
   readings there, and the source hears that they were processed.
5. The former owner resumes, stops its window and saves its last list. The run goes on when every
   node is connected and `DESCRIBE WINDOW PROCESSOR` names the former owner as the window's replica,
   and holds again while that replica follows the window.
6. The new owner is killed and stays away. The former owner takes the window over, beta sends four
   readings and alpha three, and the run is judged. The new owner then starts again, so that the run
   ends on a whole cluster.

Every step but beta's completes the window it adds to, so the window of alpha continues exactly from
either node's copy. beta sends more than its first window needs, so a window that lost the first two
readings completes as well and shows which ones it holds.

**On the base revision.** The new owner holds both readings of beta, before and after the former owner
returns. The former owner takes over with none of them, beta's next result counts readings three to
five instead of one to three, and nothing reports the two that are missing.

The verdict is strict. `window-readings-expected.jq` derives each branch's results from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those results,
every field included. `window-readings-lost.jq` names the readings a window passed over. The verdict
(`verify-window-readings.jq`) names `window-results`, and `readings-lost` with the event ids of those
readings. `replaced-owner/` holds the parts of the nodes, the accepted records, the expected and
observed results, every description of the window's nodes, the metrics that chose the former owner and
showed its lead, the evidence of the pause and of the kill, and the window's state and the
parametrizer's description at each owner. `just test-chaos-replaced-owner` checks the option rules, the
deployment, the record generator, the nodes' parts, the lead, the expected results, the lost readings
and the verdict without a container.

### Returned Replica

```bash
just chaos run returned-replica --image nervix:al2023
just chaos run returned-replica --image <image of the base revision> \
  --expect-failure window-results,readings-lost
```

The run reproduces the defect [State Replication: Give a returned server the current list of branches
before it takes a graph node over](https://app.clickup.com/t/1k5v1m798da) repairs. The owner of a
parametrizer's partition tells its list of branches to the nodes it can reach. A node that is out of
reach while a branch begins hears nothing of it, and once it was back, nothing brought it the list
until the partition changed again or its maintenance was due. That node becomes the replica of the
window it used to own, so it holds the new branch's rows without knowing that the branch exists. When
it then took the window over, it compared its copies with the list it had before it went away, took
the new branch for one that had ended and dropped its rows, which the source believed were done.

The graph, the readings, the steps and the verdict are those of [Replaced Owner](#replaced-owner). The
parts of the nodes are not. There the partition fails over together with the window, and its new owner
tells every node its list anew. Here the partition's owner is the *steady node*, which no fault
touches, so the list itself is right from the first step to the last, and the run is about what the
former owner knows of it. The snapshot interval and the branch expiration scans of an hour keep the
partition's maintenance out of the run, so only the former owner's return can bring it the list.

The former owner needs no lead over the copy, so the run asks for none. It requires instead that the
steady node alone still owns the partition once the former owner is back as the window's replica. A
partition that moved would have told its list to every node, and such a run ends as a failed
observation, not as a verdict.

**On the base revision.** The new owner holds both readings of beta. The former owner becomes its
replica and receives them, takes the window over once the new owner is killed, and logs that the
window's branches ended because their parametrizer's list does not name them. beta's next result counts
readings three to five instead of one to three.

The verdict and its symptoms are those of Replaced Owner, and so is the evidence, in
`returned-replica/`, which also keeps the metrics that showed the partition in place.
`just test-chaos-returned-replica` checks what the two scenarios do not share.


### Missed Move

```bash
just chaos run missed-move --image nervix:al2023
just chaos run missed-move --image <image of the base revision> \
  --expect-failure window-results,readings-lost
```

The run reproduces the defect [Branch Ownership 19](https://app.clickup.com/t/1k5v1m796cx) repairs.
When a parametrizer gets more partitions, a new partition takes a branch over and then asks the
former one to give it up. The owner of each partition tells every node that runs the branch's parts
which branches it has, and a node deletes the state of a branch that no partition's list names. A
node that was out of reach while the branch moved can hear from the former partition first. The
branch is then in no list the node knows, although it goes on in the new partition. The node used to
delete the branch's only window then, and with it readings the source had been told were processed.

The scenario runs on three nodes without a state replica. The domain `chaos_missed` installs
`fixtures/missed-move.plexus`: an acknowledged Kafka source feeds a window that sums three readings
per branch and names them, under a parametrizer with four partitions. Eight partitions move two
branches of each former one. The *early* branch sends a reading right after the change, and the
*late* one stays silent. Each node has a part of its own:

- **The former node** owns the four former partitions and runs the source and the emitter. It leads
  the cluster when the run starts, so the outage takes no leader away.
- **The new node** owns the four partitions the change adds.
- **The window node** runs every partition of the window. A node rule admits no other node, so the
  windows wait for this one while it is away, as they would for the only node with a graphics card.
  Without the rule they would move to another node ten seconds into the outage.

A node deletes a window only when it knows the list of every partition. So the early branches move
before the outage, and every partition tells the window node its list. The late branches have to move
during the outage. A new partition takes over the branches that sent nothing since the change when it
looks for them, which it does once per state snapshot interval and when a node is back. The deployment
commits an interval of two minutes, which leaves time to cut the window node off first, and
`compose.hourly-scan.yaml` spaces the branch expiration scans, which come with the same look, an hour
apart. An owner tells a node what it missed as soon as it reaches the node again. So the window node
gets the former node back before the new one, and hears from the former partitions first. The readings
come one burst (`fixtures/generate-missed-move.jq`) at a time:

1. The eight branches that will move send one reading each.
2. `ALTER PARAMETRIZER by_missed_key SET PARTITIONS 8`. The early branches send a second reading and
   move.
3. The window node is cut off from both others, each link with a cut of its own, and the run waits
   until both take it for lost. A cut from one of them would show nothing: that one still learns
   through the other's gossip that the node is alive, and waits for it.
4. The new partitions look two minutes after the change and take the late branches over, as `DESCRIBE
   PARAMETRIZER` has to show. The run fails as an injection failure when a late branch moved before
   both others had lost the window node.
5. The cut between the window node and the former partitions' node ends. A new branch of each former
   partition sends a reading, so these partitions tell the window node their lists. The other cut has
   to hold until that is done, or the run fails as an injection failure.
6. That cut ends too. Every branch sends the readings that complete its window, and the run waits up
   to five minutes for the change to finish.

The branches that move send two readings more than their first window needs, so a window that lost
the first one completes as well and shows which ones it holds.

**On the base revision.** The former partitions give the late branches up in step 4, and the window
node deletes their four windows in step 5, before any further reading of theirs. The next result of
each counts readings two to four instead of one to three, and nothing reports the one that is
missing. The former partitions now keep a branch until the window node knows where it went, as
[Repartitioning](partitioned-branches.md#repartitioning) describes.

The verdict is strict. `window-readings-expected.jq` derives each branch's results from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those results,
every field included. `window-readings-lost.jq` names the readings a window passed over. The verdict
(`verify-missed-move.jq`) names `window-results`, `readings-lost` with the event ids of those
readings, and `change-unfinished` when the partition change did not finish in time.

`missed-move/` holds the parts of the nodes, the accepted records, the expected and observed
results, the descriptions that showed each move, `away/` with the evidence of both cuts and what the
others said about the lost node, and the window's state and the parametrizer's description between the
two cuts' ends and at the end. `just test-chaos-missed-move` checks the option rules, the record
generator, the nodes' parts, the moves the run waits for, the cuts and the order of their ends, the
expected results, the lost readings and the verdict without a container.

### Missed Inherited Move

```bash
just chaos run missed-inherited-move --image nervix:al2023
just chaos run missed-inherited-move --image <image of the base revision> \
  --expect-failure window-results,readings-lost
```

The run reproduces the other form of the defect [Branch Ownership
19](https://app.clickup.com/t/1k5v1m796cx) repairs. With `PARTITIONS INHERITED` the producer decides
where a branch lies, by the Kafka partition it writes to, and a branch moves with the first record
its new partition receives. As in [Missed Move](#missed-move), a node that comes back can find a
branch in no list it knows, while the branch goes on in a partition this node has not heard from yet.
It used to delete the branch's state then, and with it readings the source had been told were
processed. A former partition cannot wait for the node here, because every record its source reads
after an older one of the branch would wait as well. So the node has to ask where the branch went.

The scenario runs on three nodes without a state replica and gives them the parts Missed Move gives
them. The domain `chaos_grown` installs `fixtures/missed-inherited-move.plexus`: an acknowledged
Kafka source feeds a window that sums three readings per branch and names them, under a parametrizer
that inherits the four partitions of the source's topic. The source also takes *notes*. A note
passes the window by and leaves for a topic of its own, so a branch can move while the window's node
is away, and no record waits for that node. The records come one step
(`fixtures/generate-missed-inherited-move.jq`) at a time, each written to the Kafka partition its
producer chose:

1. The eight branches that will move send one reading each.
2. The topic grows to eight partitions, and the parametrizer follows it. From now on the producer
   writes two branches of each former partition to a new one. The *early* branch of the two sends a
   second reading and moves, so every partition tells the window node its list of branches.
3. The window node is cut off from both others, each link with a cut of its own, and the run waits
   until both take it for lost.
4. The *late* branches send a note. `DESCRIBE PARAMETRIZER` has to show that their new partitions took
   them over and that the former ones gave them up.
5. The cut between the window node and the former partitions' node ends. A new branch of each former
   partition sends a reading, so these partitions tell the window node their lists, which name no late
   branch any more. The other cut has to hold until that is done, or the run fails as an injection
   failure.
6. That cut ends too. Every branch sends the readings that complete its window, and the run waits up
   to two minutes for the change to finish.

**On the base revision.** The window node deletes the windows of the four late branches in step 5.
The next result of each counts readings two to four instead of one to three, and nothing reports the
one that is missing.

The verdict is strict. The results are judged as in Missed Move, and the notes that left have to be
exactly the accepted ones, each once. The verdict (`verify-missed-inherited-move.jq`) names
`window-results`, `readings-lost` with the event ids of those readings, `note-results`, and
`change-unfinished` when the partition change did not finish in time.

`missed-inherited-move/` holds the parts of the nodes, the accepted records, the expected and
observed results and notes, the descriptions that showed each move, `away/` with the evidence of
both cuts and what the others said about the lost node, and the window's state and the
parametrizer's description between the two cuts' ends and at the end.
`just test-chaos-missed-inherited-move` checks the option rules, the record generator, when a step
counts as confirmed, what the run waits for during the outage, the expected results, the lost
readings and the verdict without a container.

### Missed Rows

```bash
just chaos run missed-rows --image nervix:al2023
just chaos run missed-rows --image <image of the base revision> \
  --expect-failure rows-left,report-differs
```

The run reproduces the defect [State Tables 11](https://app.clickup.com/t/1k5v1m79buk) repairs. `DELETE
RELAY ... MATERIALIZED STATE record` removes the rows of every branch. The node with the rows finds the
branches in its copies of the partitions' lists. While it cannot reach the owner of a list, its copy
lacks the branches that moved into that partition. The `DELETE` passed over the row of such a branch
and reported that it was done.

The scenario runs on three nodes. The domain `chaos_missed_rows` installs
`fixtures/missed-rows.plexus`: an acknowledged Kafka source feeds a relay that keeps the last reading of
every branch as its row, under a parametrizer that inherits the partitions of the source's topic. The
topic starts with partitions 0 to 3 and gets partition 4 within the run. Each node has a part, which its
placement and the node rules give it:

- **The former node** runs the source and owns the lists of partitions 0 to 3. It leads the cluster when
  the run starts, so no cut takes a leader away.
- **The new node** owns the list of partition 4. A new list goes to the node with most relays of its
  partition. The former node is cordoned while the topic grows, and the new node has two relays that
  nothing uses, while the window node has only the one with the rows.
- **The window node**, as [Missed Move](#missed-move) calls it, keeps the rows of every partition. No
  other node may run the relay. It also keeps the state replica of the list of partition 4.

The scenario deploys with three settings of its own. With one state replica, the list a branch left
names it until the replica of its new list knows where the branch went. A node counts as lost only after
a minute without an answer, which leaves time for a cut of some seconds. A state snapshot every five
seconds lets a row that moved leave its former partition soon.

The records come one step (`fixtures/generate-missed-rows.jq`) at a time, each written to the Kafka
partition its producer chose:

1. Four branches send one reading each, one in each partition.
2. The topic gets partition 4, and the parametrizer follows it. The three *early* branches send a second
   reading there and move, and their rows with them. The window node has a copy of every list from then
   on.
3. The window node is cut off from the new node alone, and the run waits until the new node hears of it
   only through the former one.
4. The *late* branch sends its second reading in partition 4. The new node puts the branch on its list,
   and the former node tells the window node that the branch left partition 3. The new node still takes
   the window node for present, so it wants to tell it as well before it answers the source.
5. The window node is cut off from the former node too. Now nobody hears of it. The new node goes on
   without it and answers, and the source hands the reading over, as its metrics have to show. The run
   sets a label on the baseline domain meanwhile, and goes on as soon as the leader has committed it.
6. This second cut ends within the minute, and the former node still leads the cluster. The reading
   arrives, and the row of the late branch moves to partition 4.
7. `SHOW` runs, and then the `DELETE` starts. The cut to the new node holds until the `DELETE` has
   reached the window node.
8. That cut ends too. The run waits for the `DELETE` and for the end of the partition change, and reads
   the rows that are left.

The label keeps the lead where it is. A node that returns with everything the leader has committed can
win an election before the leader's next heartbeat reaches it, a known defect ([Consensus: a restarted
voter whose log is current deposes a healthy leader](https://app.clickup.com/t/86bd6rtt4)). The window
node would then lead the cluster, and would take the new node for lost, which it cannot reach yet. The
label is one committed entry that the window node lacks when it returns, so it cannot win. It belongs to
no schedule and leaves every list as it is. Its statement answers only once the window node has applied
the label too, so the run reads that answer after the return. The run can do without the label once that
defect is repaired.

The run fails as an injection failure when it would show nothing: when a list or a row lies on another
node than planned, when another node took the lead or the cluster took a node for lost, when `DESCRIBE
PARAMETRIZER` shows before the statements that partition 3 no longer names the late branch or that its
row has not moved, or when the cut to the new node ended too early.

**On the base revision.** While the statements run, the row of the late branch lies in partition 4, and
the window node's copy of that list does not name the branch. The list of partition 3 still says that
the branch left. So the window node knows of the move and has no reason to take its copies for outdated.
`SHOW` goes by the lists of all partitions and answers with all four rows. The `DELETE` goes by the list
of partition 4 alone there. It passes over the row, reports three deleted rows, and says that it is
done.

The verdict is strict. The accepted readings say which rows there are: the last reading of every branch.
The verdict (`verify-missed-rows.jq`) names

| Symptom | What it says |
| --- | --- |
| `rows-hidden` | `SHOW` left out the rows of the branches it names |
| `rows-changed` | `SHOW` showed a row of these branches that is outdated, repeated or of no accepted reading |
| `read-failed` | `SHOW` did not answer |
| `rows-left` | Rows of these branches are left after the `DELETE` |
| `report-differs` | The `DELETE` reported another number of rows than there were |
| `delete-failed` | The `DELETE` did not finish |
| `change-unfinished` | The partition change did not finish in time |

`missed-rows/` holds the parts of the nodes, the accepted records, both answers of `SHOW` with the rows
read from them, the report of the `DELETE` and whether it had answered while the cut held, the
parametrizer's description at each step, and `away/` with the evidence of both cuts, the answer to the
label, the metrics of the source around the late reading, and what the others said about the window node.
`just test-chaos-missed-rows` checks the option rules, the record generator, the placement, the order of
the cuts and of the statements, which runs count as injection failures, the answers and the verdict
without a container.

### Lost List Owner

```bash
just chaos run lost-list-owner --image nervix:al2023
just chaos run lost-list-owner --image <image of the base revision> \
  --expect-failure rows-left,report-differs
```

The run reproduces the defect [State Tables 12](https://app.clickup.com/t/1k5v1m79dzb) repairs. During
an inherited partition transition (`PARTITIONS INHERITED`), a branch moves from its former partition
to a new one. If the server keeping the new partition's branch list crashes for good before its
replica learns about the moved branch, the replacement owner starts without that branch on its list
while the former partition still remembers giving it away. Until the replacement owner's periodic
catalog reconciliation runs, a `DELETE RELAY ... MATERIALIZED STATE record;` passed over that branch's
row and reported success.

The scenario reuses the three-node cluster layout, `fixtures/missed-rows.plexus` graph, and record
steps of [Missed Rows](#missed-rows), with three settings tuned so the replacement owner cannot
reconcile the moved branch on a periodic tick before `DELETE` runs: one state replica, a 60-second
node unavailability timeout, a 60-second state snapshot interval (`CHAOS_STATE_SNAPSHOT_INTERVAL=60s`),
and `compose.hourly-scan.yaml` to space `--runtime-branch-expiration-scan` an hour apart.

1. Steps 1 through 6 follow [Missed Rows](#missed-rows): four branches populate partitions 0 to 3, the
   topic grows to partition 4, `alpha`, `beta` and `gamma` move and replicate, `window_node` is cut
   off from `new_node`, and `delta` moves from partition 3 to partition 4 while `window_node` is cut
   off from `new_node` so `delta`'s row settles in `kept_rows` partition 4 without reaching partition
   4's replica.
2. Before killing `new_node`, the run verifies the cut from `new_node` to `window_node` is still
   intact.
3. `new_node` is `SIGKILL`ed, the network cut is healed, and `new_node`'s data volume is emptied so
   the server is lost for good. The run waits until partition 4 fails over off `new_node` with
   `claimed=0`, while partition 3 still holds `delta` as given away (`held=1`) and `kept_rows`
   partition 4 holds all four rows (`claimed=4`).
4. `SHOW` runs and must return all four rows, then `DELETE RELAY kept_rows MATERIALIZED STATE record;`
   runs immediately while `new_node` is still down. The run then reads what remains, drops the lost
   node (`DROP NODE`), lets a fresh server join, lowers the snapshot interval to 5 seconds so the
   partition change finishes, and reads the final rows once settled.

The run fails as an injection failure if `new_node` may have reached `window_node` before the kill, or
if partition 4 does not fail over into the exact missing-branch state (`held=1` on partition 3,
`claimed=0` on partition 4, `claimed=4` on `kept_rows` partition 4).

**On the base revision.** `SHOW` reads all transition partitions' lists and returns all four rows.
`DELETE` goes by partition 4's own list alone, skips `delta`, reports three deleted rows, and leaves
`delta`'s row behind after the partition change finishes.

The verdict (`verify-lost-list-owner.jq`) uses the same strict symptoms as [Missed
Rows](#missed-rows): `rows-hidden`, `rows-changed`, `read-failed`, `rows-left`, `report-differs`,
`delete-failed`, and `change-unfinished`.

`lost-list-owner/` holds the placement, accepted records, both `SHOW` answers, the `DELETE` report,
the parametrizer descriptions at each step, `away/` with the cut verification and healing records, and
`loss/` with the kill, empty-volume, failover description (`replaced.txt`), `DROP NODE` output, and
cluster rejoin evidence. `just test-chaos-lost-list-owner` checks the option rules, failover
predicate, step ordering, injection-failure guards, and verdict without a container.

### Restarted Replica

```bash
just chaos run restarted-replica --image nervix:al2023
just chaos run restarted-replica --image <image of the base revision> \
  --expect-failure window-results,readings-lost,records-stalled
```

The run reproduces the defect [State Replication: Tell a replica about new copies again once it can
take them](https://app.clickup.com/t/1k5v1m79adn) repairs. The owner of a state offers each newer copy
to its replica once. A replica that can't take an offer says so, and says it again once it can. The
owner offers it nothing in between. A replica that had just started, and did not know yet what it was
meant to keep, could be restarted between the two answers. Its next run knew nothing of the first one,
so it had nothing to take back, and the owner held that answer against it for good. The copy stayed as
the next run had fetched it when it started. A source whose position the domain keeps waited for good
for the replica to confirm the next one, and once the owner was lost, the replica went on from the
outdated copy.

The scenario runs on three nodes with one state replica. The domain `chaos_restarted` installs
`fixtures/restarted-replica.plexus`: two Kafka sources read the same topic. The first feeds a window
that sums three readings per branch and names them. The domain keeps the position of the second
(`OFFSET BY DOMAIN`), which passes each reading on and takes the next one only once the replica has
confirmed the position after it.

The *owner* runs the window and the second source, and the *replica* keeps their copies. The *steady
node*, which no fault touches, leads the cluster, runs everything else and answers the CLI. A node that
starts installs the schedule only once it has caught up with the leader. A cut between those two alone
therefore holds the replica where the scenario needs it: its owner reaches it, and it does not know yet
what it keeps. The deployment commits a node unavailability timeout of ten minutes, so that neither of
the replica's absences changes the schedule, and `compose.restarted-replica.yaml` has every node log
the answers of its replicas. The readings come one burst (`fixtures/generate-restarted-replica.jq`) at
a time:

1. alpha sends three readings. `RELOCATE` places the window and the second source on the owner with
   their copies on the replica and everything else on the steady node. `SYNC IN MEMORY TO 1
   REPLICAS` confirms that the replica holds the initial window and source position.
2. Every packet from the leader to the replica is dropped. The replica is killed and starts again
   behind that cut.
3. alpha sends three more readings, and the owner offers what they changed. The run goes on only when
   the owner has logged that the replica can't take the offers of either state.
4. The replica is killed and starts once more while those answers stand, and the cut heals. The run
   waits until the replica has caught up with the leader and every node is connected, and holds while
   the new run fetches the copies of that moment.
5. alpha and beta, a new branch, send two readings each, and the run holds while the replica follows.
6. The run lowers the timeout to ten seconds and kills the owner, which stays away. The replica takes
   the window and the second source over, alpha and beta send four readings each, and the run is
   judged. The owner then starts again, so that the run ends on a whole cluster.

The first two steps complete every window they enter, so a window continues exactly from the copy the
replica fetched in step 4. The last step sends enough that a window which lost the two readings before
it completes as well and shows which ones it holds.

**On the base revision.** The owner offers the second run of the replica nothing. The second source
stops at the first position nobody confirms. The replica takes over without the four readings of step
5: the next result of alpha counts readings nine to eleven instead of seven to nine, that of beta three
to five instead of one to three, and nothing reports the ones that are missing. The second source goes
on from the position before the one it had stopped at, so it passes that reading on twice.

The verdict is strict. `window-readings-expected.jq` derives each branch's results from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those results,
every field included. `window-readings-lost.jq` names the readings a window passed over.
`verify-strict-delivery.sh` requires every reading the second source passed on exactly once and
unchanged, and the run records after each step whether that source had passed the step's readings on
within a minute. The verdict (`verify-restarted-replica.jq`) names `window-results`, `readings-lost`
with the event ids of those readings, `records-stalled` with the step whose readings did not come in
time, and `duplicate-records`, `missing-records`, `changed-records` and `unexpected-records` of the
second source. `restarted-replica/` holds the parts of the nodes, the accepted records, the expected
and observed results, the readings passed on, the cluster status at each placement, the evidence of the
cut and of the three kills, the owner's log with the replica's answers, the replica's log of its
return, and the window's state and the source's description before and after the loss. `just
test-chaos-restarted-replica` checks the option rules, the deployment, the record generator, the nodes'
parts, the placements, the replica's answers, the expected results and the verdict without a container.

### Blocked Replica

```bash
just chaos run blocked-replica --image nervix:al2023
just chaos run blocked-replica --image <image of the base revision> \
  --expect-failure stale-rows,changed-records
```

The run reproduces the defect [State Replication: Offer a new copy to each replica on its own](https://app.clickup.com/t/1k5v1m79b3p)
repairs. When a server owns a replicated state with multiple replicas, offering checkpoints in one
sequential loop causes a single unreachable replica that membership still lists as live to block
offers to every healthy replica behind it. When the owner is then lost, the healthy replica takes
over from an outdated copy and loses the newest state.

The scenario runs on three nodes with two state replicas and a one-second state snapshot interval.
The domain `chaos_blocked` installs `fixtures/blocked-replica.plexus`: a Kafka source feeds a
materialized relay (`blocked_latest`) that keeps the newest order for each customer (`alpha` and
`beta`), and a junction reads that relay and emits each recall record with the remembered order ID.

The *healthy replica* is the cluster leader so Raft quorum and membership gossip remain intact
across both the partial cut and the later owner crash. Between the two followers, the
lexicographically smaller node is the *blocked replica* (ordered ahead of or alongside the healthy
replica in replica sets) and the remaining follower is the *owner* of the materialized relay. All
three nodes stay live in membership during the cut because the leader still reaches both followers:

1. `RELOCATE` places `blocked_latest` on the owner with both other nodes as replicas, and everything
   else on the leader. `alpha` and `beta` write order `1`. `SYNC IN MEMORY TO 2 REPLICAS` confirms
   that both replicas hold it before the cut.
2. A one-way netem cut drops traffic from the owner to the blocked replica while keeping links to
   and from the leader open. The run waits 12 seconds so the owner's existing HTTP/2 connection to
   the blocked replica closes on ping timeout while all three nodes stay live in membership.
3. While the cut stays in place, `alpha` and `beta` write orders `2`, `3`, and `4`, spaced so
   snapshots advance on each write and the healthy replica has time to receive every offer.
4. The owner is killed with SIGKILL and stays down. Forced recovery promotes a surviving replica
   (querying all surviving replicas so the highest revision held by the healthy replica is
   preserved). `alpha` and `beta` then send recall records, which must observe order `4`, after
   which the cut heals and the former owner restarts so the cluster finishes settled.

**On the base revision.** While the owner-to-blocked link is cut and the blocked replica stays live
in membership, the owner's sequential checkpoint announcer blocks indefinitely waiting to deliver
an offer to the blocked replica and stops telling the healthy replica about orders `3` and `4`.
After the owner is killed, failover recovers order `2` instead of order `4` for both `alpha` and
`beta`, triggering `stale-rows` and `changed-records`.

The verdict is strict. `blocked-replica-expected.jq` derives the expected recall records from the
accepted input ledger (each branch's recall must observe its final written order `4`), and
`verify-blocked-replica.jq` combines `verify-strict-delivery.sh` with step-wait and stale-row
checks. It names `stale-rows`, `records-stalled`, `duplicate-records`, `missing-records`,
`changed-records` and `unexpected-records`. `blocked-replica/` holds the node roles (`nodes.json`),
the accepted, expected and observed ledgers, step waits, cluster status before and after owner
loss, and evidence of the one-way cut and owner kill. `just test-chaos-blocked-replica` checks the
option rules, the record generator, the node selection, the placement and failover predicates, the
expected rows and the verdict without a container.

### Stopped Owner

```bash
just chaos run stopped-owner --image nervix:al2023
just chaos run stopped-owner --image <image of the base revision> \
  --expect-failure stop-disrupted,window-results,readings-lost
```

The run reproduces the defect [Drain placement groups without looping when a drained node stays as a
replica](https://app.clickup.com/t/1k5v1m79dd3) repairs. A node that stops while another one can take
its units moves every one of them before it exits. A planned move leaves the node a unit came from as
the unit's replica. The drain took such a copy of a placement group for a group still to move. It
moved the group again and again, each time to where the group already was, and never came to the units
beside it. The shutdown timeout ended the drain with those units still on the node.

The scenario runs on three nodes with one state replica. The domain `chaos_stopped` installs
`fixtures/stopped-owner.plexus`: an acknowledged Kafka source, which has one reading under way at a
time, feeds a window that sums three readings per branch and names them. Behind the window, a
placement rule with `REQUIRE COLOCATION` keeps two junctions and the relay between them on one node.
The rule does not cover the window. The *steady node*, which the stop does not touch, leads the
cluster, runs the source, the other relays and the emitter, and answers the CLI. The *stopped node*
runs the window and the group, and the *replica node* keeps their copies.
`compose.stopped-owner.yaml` gives every stopping node 30 seconds for its moves instead of ten
minutes. The readings come from `fixtures/generate-stopped-owner.jq`:

1. `RELOCATE` moves the window and the group to the replica node and then to the stopped node, which
   leaves their copies on the replica node, and everything else to the steady node.
2. Pumba delays what the replica node sends to the stopped node by 300 ms, as between two regions.
3. Eight branches in turn send one reading every 50 ms. Some begin one or two readings later than the
   others, so at every moment the windows of some branches are open.
4. Once 16 results have left, Pumba stops the stopped node gracefully. The run fails as an
   observation when the load ends before the node does. Five seconds after the node has exited, the
   run ends the load and the delay.
5. The run waits until other nodes run the window and the group. Then every branch sends three more
   readings, and the run is judged. The stopped node starts again after that, so that the run ends on
   a whole cluster.

The window confirms each reading as it takes it in, so the source never sends one again. The last
readings complete a window that lost some as well, and it shows which ones it holds.

**On the base revision.** The group moves within the first second and the window never does. The
stopped node reports `outcome=Disrupted` for its moves after 30 seconds and exits with code 1. A
changed branch offers its replica a copy once a second, and a last one when the node saves it. The
node exits within a few hundredths of a second after that save. Over an instant link the copy of a
window this small can still arrive in time. The delay stands for the distance or the larger state
that keeps it from arriving. The replica node goes on from an earlier copy. The last readings the
stopped node confirmed are missing from it, so the next results of those branches count later
readings in their place. A copy from before a branch's last result still holds readings of that
result, so the next one counts them again. Nothing reports either.

The verdict is strict. `window-readings-expected.jq` derives each branch's results from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those results,
every field included. `window-readings-lost.jq` names the readings the window passed over. The verdict
(`verify-stopped-owner.jq`) names `stop-disrupted` when the node reports anything but
`outcome=Moved` for its moves, `window-results`, and `readings-lost` with the event ids of those
readings. `stopped-owner/` holds the parts of the nodes, the cluster status at each placement, how the
stop ended and how many readings arrived meanwhile, the accepted readings, the expected and observed
results, the window's state after the takeover and at the end, the delay's installation and removal,
and the evidence of the stop with the node's log. `just test-chaos-stopped-owner` checks the option
rules, the deployment, the record generator, the nodes' parts, the placements, the slow link, the
stopped node's report, the expected results and the verdict without a container.

### Bound Group Stop

```bash
just chaos run bound-group-stop --image nervix:al2023
just chaos run bound-group-stop --image <image of the base revision> \
  --expect-failure stop-outcome,window-results,readings-lost
```

The run reproduces the defect [Shutdown: Move the rest of a server's work when one group has nowhere
to go](https://app.clickup.com/t/1k5v1m79dkc) repairs. When a placement group on a stopping node has
no other live, schedulable node that satisfies its `REQUIRE NODES` placement rule, the drain
returned early on that group, skipped the rest of the domain, left unrelated movable units behind,
and still reported `outcome=Moved` with exit code 0. Failover later started those units from an
older replica copy (or from nothing without replicas), losing confirmed readings silently.

The scenario runs on three nodes with one state replica. `compose.bound-group-stop.yaml` tags each
node with its own zone (`zone=zone-1`, `zone=zone-2`, `zone=zone-3`) and gives every stopping node
30 seconds for its moves. The domain `chaos_bound_group` installs `fixtures/bound-group-stop.plexus`:
an acknowledged Kafka source feeds an unrestricted window (`bound_window`) summing three readings
per branch, and beside it a hard colocation group (`bound_first`, `bound_between`, `bound_second`)
joined by `REQUIRE COLOCATION`. Before `START`, the run adds `CREATE PLACEMENT bound_zone_only FOR
bound_first REQUIRE NODES WHERE tag('zone') = '<stopped-zone>'` so no other server may take the
group. The *steady node* (the leader) runs the source, relays, and emitter; the *stopped node* runs
the bound group and the window; and the *replica node* keeps the window's state replica. The
readings come from `fixtures/generate-bound-group-stop.jq`:

1. `RELOCATE` moves the window onto the replica node and then onto the stopped node (leaving its
   copy on the replica node), and moves the source, relays, and emitter onto the steady node.
2. Pumba delays what the replica node sends to the stopped node by 300 ms.
3. Eight branches in turn send one reading every 50 ms while the window stays open for some
   branches at every moment.
4. Once 16 results have left, Pumba stops the stopped node gracefully while load continues. Five
   seconds after the node exits, the run ends the load and the delay.
5. The run waits until another node runs the window while the bound group waits for the stopped
   node's zone. Every branch then sends three more readings, and the stopped node restarts and takes
   back the bound group.

**On the base revision.** Because the bound group sorts before the window and has no other eligible
node, the drain stops before reaching the window. The stopped node exits in a few seconds reporting
`outcome=Moved` with code 0 even though the window never moved. Failover then starts the window on
another node from an older replica copy, dropping confirmed readings and shifting totals.

The verdict (`verify-bound-group-stop.jq`) is strict: it requires `outcome=NowhereToMove` with exit
code 0 (flagging `stop-outcome` on `Moved`, `Disrupted`, or non-zero exit), an exact ledger of
window results (`window-results`), and zero dropped readings (`readings-lost`). `bound-group-stop/`
holds the nodes' parts, placement snapshots, stop report, accepted readings, expected and observed
totals, lost readings, and the stop evidence with the node's log. `just test-chaos-bound-group-stop`
checks the option rules, deployment, generator, placement predicates, stop parser, and verdict
without a container.

### Replaced State

```bash
just chaos run replaced-state --image nervix:al2023
just chaos run replaced-state --image <image of the base revision> \
  --expect-failure window-results,readings-lost,deduplicator-results,inferencer-results,guest-results
```

The run reproduces the defect [State Replication: Go on copying a graph node's list of branches
after a schema change is taken back](https://app.clickup.com/t/1k5v1m797qv) repairs, in every form
the task found. Some changes of a running domain are meant to end what a graph node remembers: it
then begins a new state, which its replica has to copy like the one before. The replica used to stop
copying at such a change, and nothing reported it. When the graph node's server was lost, the
replica took over without the new state. Four changes did this, for three reasons:

- **A schema that gets a field and loses it again.** A graph node's state belongs to the schemas the
  node uses, so it starts anew with each change. A node of the cluster used to keep one part of the
  former state: the list of the graph node's branches. When the change was taken back, the first
  schemas counted again and the owner found that list, already known, so it told the replica about
  no list it saved after that. The replica still held the list from before the change, whose number
  was higher than those of the new lists, and took none of them. It then copied nothing after its
  first look at the owner.
- **Another key for a deduplicator, or another order for a reorderer.** The graph node keeps its
  schemas and its place, so nothing on the replica started again, and its copying went on for the
  state that was gone.
- **Another version of an inferencer's model, or a reset of a WASM guest's state.** The list of
  branches stays as it is, and the saves of the new state are numbered from one again. The replica
  compared these numbers with the one it held of the former state. It took no copy until the new
  numbers were higher, and it told the owner that it had the guest's saves, so the owner confirmed
  their input to the source.

The scenario runs on three nodes with one state replica and a state snapshot interval of one second.
The domain `chaos_replaced_state` installs `fixtures/replaced-state.plexus` under a parametrizer with
one partition. An acknowledged Kafka source sends every reading along two routes. One leads to a
window that sums three readings per branch and names them, under the schema the run changes. The
other leads to three graph nodes under a schema that never changes: a deduplicator, which passes a
reading whose key is new to its branch, an inferencer, whose model adds up the readings of a branch,
and the `branch-counter` guest, which counts them. The *lost node* runs these four and nothing else
of the domain, and the *second node* keeps their copies. The *steady node*, which no fault touches,
owns the parametrizer's partition, runs the source, the relays and the emitters, and answers the CLI.
The readings come one burst (`fixtures/generate-replaced-state.jq`) at a time:

1. alpha and beta send three readings each. Their live branches in `nervix_branches` show which node
   owns the partition.
2. `RELOCATE` puts the graph on its nodes. The four graph nodes move to the second node and then to
   the lost one, because a planned move keeps the node it left as the replica.
3. Both branches send three readings. `SYNC IN MEMORY TO 1 REPLICAS` confirms that the second node
   holds the lists and copies from before the change.
4. One transaction adds an optional field to the wire schema and to the schema of the window's
   readings. Both branches send three readings that carry it, so the lost node ran the changed
   window.
5. Another transaction drops the field from both. Both branches send three readings. A second
   `SYNC IN MEMORY TO 1 REPLICAS` confirms those copies before the states are replaced.
6. The deduplicator's key changes from the reading's id to its sequence modulo three, the inferencer
   is bound to the second version of its model, which holds the same content, and the guest's state
   is reset for all branches. Both branches send two readings, the source hears that they were
   processed, and the run holds once more while the second node follows. The run requires the four
   graph nodes on their two nodes still, since a move would offer their state anew.
7. The lost node is killed and stays away. The second node takes the four over, both branches send
   three readings, and the run is judged. The lost node then starts again, so that the run ends on a
   whole cluster.

Each change ends what its graph node remembers, so every window is complete when the schema changes,
and no reading is lost to a change itself. The last step sends two readings more than each window
needs, so a window that lost the first two completes as well and shows which ones it holds.

**On the base revision.** Each graph node remembers both readings of the last change while its node
lives, and the second node takes over with none of them. A branch's next total counts readings
fifteen to seventeen instead of thirteen to fifteen, the deduplicator passes readings sixteen and
seventeen although it met their keys, and the sum and the count start again from nothing. Nothing
reports any of it.

The verdict is strict. `window-readings-expected.jq` derives each branch's totals from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those totals,
every field included. `window-readings-lost.jq` names the readings a window passed over, and
`window-readings-symptoms.jq` turns both into the symptoms `window-results` and `readings-lost`, the
latter with the event ids. `replaced-state-expected.jq` derives what the other three owe in each life
of their state, and `verify-replaced-state.jq` requires exactly these results, every field included
and each branch's in order. It names `deduplicator-results`, `inferencer-results` and
`guest-results`, with the expected and observed results of every branch that differs.
`replaced-state/` holds the parts of the nodes, the accepted records, the expected and observed
results, the answers to every placement and change, the cluster status before the changes, before
the loss and after it, the evidence of the kill, and each graph node's state and the parametrizer's
description at each step. `just test-chaos-replaced-state` checks the option rules, the record
generator, the nodes' parts, the statements, the expected results and the verdict without a
container.

### Surviving Copy

`just chaos run surviving-copy --nodes 3 --image IMAGE` reproduces a defect [Sync
01](https://app.clickup.com/t/1k5v1m78mnb) repairs: once an owner has restarted, a replica that
stayed up saves its new copies under the owner's earlier history, and a later failover passes over
them for an older copy.

Every saved copy names the owner history it was taken in and a number within that history. An owner
that restarts begins a later history and may count from a lower number again, so a recovery compares
the histories first, and the numbers only within one history; see [When The Former Owner Is
Gone](shutdown.md#when-the-former-owner-is-gone). A replica that restarts after the owner did saves
its copies under the owner's present history. With one replica of each kind, the older copy can name
the later history, and a recovery then continues from the older copy.

The cluster keeps two replicas and saves state every second, so a version soon reaches the disk of
every node that is up. Each node has one part for the whole run:

- The **owner**, a follower, runs the whole graph.
- The **absent** replica, the other follower, is down while the last version is sent.
- The **steady** replica, the leader, never restarts and saves every version.

The domain `chaos_copies` installs `fixtures/surviving-copy.plexus`, two paths over two branches:

- The ingestor `profile_reader` reads profiles through a consumer group. The materialized relay
  `copied_profiles` keeps the last profile of each branch as its row.
- The ingestor `record_reader` keeps its offsets in the domain, with `OFFSET BY DOMAIN`. The emitter
  `records_out` delivers its records.

No source hides a wrong choice. The consumer group has committed every profile at the broker before
the owner dies, so no profile is read again, and a lost row stays lost. The offsets of the other
source are part of the saved state, so a recovery from an older copy reads the last record again.

A version is one profile for each branch and one record. The run takes these steps:

1. Version 1 arrives, and the run holds for five snapshot intervals, in which every node saves it.
   It does not call `SYNC`, which the image with the defect does not know.
2. The owner is killed and started again within the unavailability timeout of two minutes, so it
   keeps its graph nodes and begins a later history. The absent replica is then killed and started
   again in the same way.
3. The domain `chaos_copies_control` installs the same graph over the same input.
4. Version 2 arrives, and the run holds while every node saves it.
5. The absent replica is killed. Version 3 arrives, and the run holds while the owner and the
   steady replica save it.
6. The owner is killed.
7. The absent replica starts again, and the unavailability timeout falls to 10 seconds. The cluster
   records the owner as lost, and both domains recover on the two replicas.
8. Record 4 shows that both domains run again. The run then reads their rows, starts the lost owner
   and judges what each domain showed and delivered.

**The control.** The control domain is installed after both restarts, so all its copies name one
history and only their age differs. It shares the input, the nodes and the faults with the judged
domain, and it must recover version 3 and deliver every record once. When it does not, the histories
are not the cause: the steady replica had not saved version 3, or the recovery fails in every
domain. The run then fails as a setup failure and names no symptom.

**The preconditions.** A run that misses one of them fails as an injection or setup failure, never
with a symptom:

- `SHOW NODES` shows that exactly the node a step restarted has started again. In the end it shows
  exactly the owner as lost.
- Around every fault, `SHOW CLUSTER STATUS` shows every graph node on the owner, both other nodes as
  replicas of the profiles and the offsets, and no lost node.
- The owner also runs the partition of each parametrizer, whose branches its `nervix_branches`
  counts. A source of a parametrized relay stands still while the node that owns this partition is
  down. No statement shows or moves the partition, so each domain prefers the owner through a
  `DOMAIN WIDE` placement policy that exists before its graph, and the first schedule puts
  everything there.
- The consumer group of each domain had committed every profile when the owner died.

**The verdict** is strict. After the recovery each relay must show the rows its owner showed at
version 3, every field included, and every record must be delivered exactly once.
`verify-surviving-copy.jq` names these symptoms:

| Symptom | Means |
| --- | --- |
| `saved-rows-lost` | A branch's row is gone or stands at an earlier version than the saved one. The symptom names the branch and both versions |
| `saved-rows-changed` | A row differs from the saved one in another way, or belongs to a branch the owner never showed |
| `duplicate-records`, `missing-records`, `changed-records`, `unexpected-records` | The [strict verdict](#the-strict-verdict) of the delivered records |

An image with the defect shows `saved-rows-lost` for both branches, with version 2 in place of
version 3, and `duplicate-records` for record 3, which the recovered source reads again.

`surviving-copy/` holds the part of each node, the node records and the placement around every
fault, the evidence of each kill and start, and the committed offsets when the owner died. For each
domain it holds the rows at every version and after the recovery, and the delivered records.
`verdict.json` judges `chaos_copies`, and `control.json` the control. `just
test-chaos-surviving-copy` checks the option rules, the record generator, the preconditions and the
verdict without Docker.

### Missing Copy

`just chaos run missing-copy --nodes 3 --image IMAGE` reproduces a defect [Sync
01](https://app.clickup.com/t/1k5v1m78mnb) repairs: a graph node placed while too few other nodes
could take copies of its state never gets the copies it lacks, and the loss of its owner then takes
everything it held.

[`RUNTIME_STATE_REPLICA_COUNT`](sizing.md#membership-and-replication) says how many nodes besides
its owner hold a replica of each piece of runtime state. While fewer nodes can take one, a graph
node runs with fewer copies. With the defect it goes on with them after other nodes join, return or
are uncordoned. The leader plans the placement again, but leaves a graph node whose assigned nodes
are all live as it is, however few they are.

The cluster asks for two replicas and saves state every second. The owner is a follower that runs
the whole graph. The leader and the other follower never restart. A cordon on both of them stands
for nodes that cannot take copies yet, so the cluster keeps its three members until the loss.

The domain `chaos_copies` installs the graph of [surviving-copy](#surviving-copy): a materialized
relay that keeps the last profile of each of two branches, fed by a consumer group, and a source
that keeps its offsets in the domain, whose records an emitter delivers. A version is one profile
for each branch and one record. The run takes these steps:

1. `CORDON NODE` takes the leader and the other follower out of placement.
2. `chaos_copies` is installed, and version 1 arrives. The owner runs every graph node, and no other
   node holds a copy.
3. `UNCORDON NODE` lets both other nodes take copies again.
4. The domain `chaos_copies_control` installs the same graph over the same input and has both copies
   from its start. Version 2 arrives.
5. The run gives the cluster up to 60 seconds to make the copies it owes `chaos_copies`, and goes on
   either way.
6. Version 3 arrives, and the run holds for five snapshot intervals, in which every node saves the
   copies it keeps.
7. The owner is killed. After 10 seconds the cluster records it as lost, and both domains recover on
   the other two nodes.
8. Record 4 shows that both domains run again. The run then reads their rows, starts the lost owner
   and judges what each domain showed and delivered.

**The control.** The two domains share the input, the nodes, the fault and its moment, and only the
moment of their installation differs. When the control loses or repeats something, or lacks a copy,
that moment is not the cause. The run then fails as a setup failure and names no symptom.

**The preconditions.** A run that misses one of them fails before its verdict and names no symptom:

- `SHOW CLUSTER STATUS` lists exactly the leader and the other follower as cordoned when
  `chaos_copies` is installed, and none of its graph nodes with a replica before the cordons are
  lifted.
- Right before the loss it shows every graph node on the owner, both other nodes as replicas of the
  profiles and the offsets of the control, and no lost node. As in
  [surviving-copy](#surviving-copy), the owner also runs the partition of each parametrizer.
- The consumer group of each domain had committed every profile when the owner died, so no lost row
  comes back from its source.
- `SHOW NODES` shows that no node restarted, and after the loss that only the owner is lost.

**The verdict** is strict. Right before the loss both other nodes must hold a copy of the relay and
of the source that keeps its offsets in the domain. After the recovery each relay must show the rows
its owner showed at version 3, every field included, and every record must be delivered exactly
once. `verify-missing-copy.jq` names these symptoms:

| Symptom | Means |
| --- | --- |
| `copies-missing` | A graph node had fewer copies than the cluster promises, although a node could take each of them. The symptom names the graph node, the nodes that could keep a copy and those that did |
| `saved-rows-lost`, `saved-rows-changed` | As in [surviving-copy](#surviving-copy) |
| `duplicate-records`, `missing-records`, `changed-records`, `unexpected-records` | The [strict verdict](#the-strict-verdict) of the delivered records |

An image with the defect shows `copies-missing` for both graph nodes, which have no copy at all. It
also shows `saved-rows-lost` for both branches, whose rows are gone, and `duplicate-records` for
records 1 to 3, because the recovered source reads its topic from the start.

`missing-copy/` holds the part of each node, the answers to the cordons, and the placement while the
nodes were cordoned, after the wait and right before the loss. `copies-awaited.json` says whether
the copies came and how long the run waited for them. For each domain the directory holds the rows
at every version and after the recovery, and the delivered records. It also holds the evidence of
the kill and the start, and the committed offsets when the owner died. `verdict.json` judges
`chaos_copies`, and `control.json` the control. `just test-chaos-missing-copy` checks the option
rules, the preconditions and the verdict without Docker.

### Equal Copies

`just chaos run equal-copies --nodes 3 --image IMAGE` reproduces a defect [Sync
01](https://app.clickup.com/t/1k5v1m78mnb) repairs: both replicas of a relay hold exactly its rows,
but one of them joined later than the other. After the loss of the owner the recovery takes the two
equal copies for contradicting ones, uses neither, and the relay comes back empty.

When a relay's owner is lost, the recovery asks every node that keeps a copy for the newest one it
has saved. Equal copies are all it needs, and it continues from one of them. Two copies that carry
the same number but different contents contradict each other. Nobody can say which is right, so it
uses neither; see [When The Former Owner Is
Gone](shutdown.md#when-the-former-owner-is-gone).

Every node counts how often it took up its part of a relay: once when it gets that part, and once
more whenever the replicas of the relay change. With the defect a node writes its own count into
the copy it saves. Two replicas with exactly the same rows then hold different copies as soon as
their counts differ. A cluster gets there by growing: two nodes keep one copy of everything, a third
node joins and gets a copy too, and from then on the two replicas count differently.

The cluster asks for two replicas and saves state every second. The owner is a follower that runs
the whole graph. The other follower is a replica from the start, and the leader becomes the second
one later. A cordon on the leader stands for a node that has not joined yet, so the cluster keeps
its three members until the loss. No node restarts before it.

The domain `chaos_copies` installs the graph of [surviving-copy](#surviving-copy): a materialized
relay that keeps the last profile of each of two branches, fed by a consumer group, and a source
that keeps its offsets in the domain, whose records an emitter delivers. A version is one profile
for each branch and one record. The run takes these steps:

1. `CORDON NODE` takes the leader out of placement.
2. `chaos_copies` is installed, and version 1 arrives. The owner runs every graph node, and the
   other follower holds the only copy.
3. `UNCORDON NODE` lets the leader take copies again, and it becomes the second replica.
4. The domain `chaos_copies_control` installs the same graph over the same input and has both
   replicas from its start.
5. Versions 2 and 3 arrive, and the run holds for five snapshot intervals, in which every node saves
   the copies it keeps.
6. The owner is killed. After 10 seconds the cluster records it as lost, and both domains recover on
   the other two nodes.
7. Record 4 shows that both domains run again. The run then reads their rows, starts the lost owner
   and judges what each domain showed and delivered.

Both domains also have a placement rule, `REQUIRE COLOCATION`, that keeps the graph nodes a record
passes on one node. An image that fails [missing-copy](#missing-copy) still gives such a group the
replica it lacks, so the defect this scenario judges never hides behind that one.

**The control.** The two domains share the input, the nodes, the loss and its moment, and only the
moment of their installation differs. The replicas of the control joined together, so they took its
relay up equally often. When the control loses or repeats something, the later replica is not the
cause. The run then fails as a setup failure and names no symptom.

**The preconditions.** A run that misses one of them fails before its verdict and names no symptom:

- `SHOW CLUSTER STATUS` lists exactly the leader as cordoned when `chaos_copies` is installed. With
  version 1 sent it shows every graph node on the owner, and the other follower as the only replica
  of the profiles and the offsets. Once the cordon is lifted, both other nodes are their replicas.
- Right before the loss it shows every graph node of both domains on the owner with both replicas,
  and no lost node. As in [surviving-copy](#surviving-copy), the owner also runs the partition of
  each parametrizer.
- The consumer group of each domain had committed every profile when the owner died, so no lost row
  comes back from its source.
- `SHOW NODES` shows that no node restarted, and after the loss that only the owner is lost.

**The verdict** is strict and names the symptoms of [surviving-copy](#surviving-copy). After the
recovery each relay must show the rows its owner showed at version 3, every field included, and
every record must be delivered exactly once.

An image with the defect shows `saved-rows-lost` for both branches, whose rows are gone, although
both replicas had saved them. Every record still arrives once, because the offsets of its source are
a state of their own. In `owner-loss/placement-after.txt` the relay of `chaos_copies` then carries
`resets=materialized_relay:conflicting_checkpoint`.

`equal-copies/` holds the part of each node, the answers to the cordons, and the placement with one
replica, with both and right before the loss. For each domain it holds the rows at every version and
after the recovery, and the delivered records. It also holds the evidence of the kill and the start,
and the committed offsets when the owner died. `verdict.json` judges `chaos_copies`, and
`control.json` the control. `just test-chaos-equal-copies` checks the option rules, the order of the
steps and the verdict without Docker.

### Replaced Replica

`just chaos run replaced-replica --nodes 3 --image IMAGE` reproduces a defect [Sync
01](https://app.clickup.com/t/1k5v1m78mnb) repairs: an owner that has restarted does not tell a new
replica which branches it has, so the replica takes no copy of them, and the loss of the owner then
takes what their windows had collected.

A processor that keeps state for its branches also keeps a list of those branches, and a replica
takes the copy of a branch only once the list it got from the owner names that branch. An owner that
starts again restores its list from its own storage. With the defect it neither answers a replica
that asks for the list nor offers it until the list changes: until a record reaches one of the
branches, or a branch appears or ends. A replica from before the restart still holds the list. A
node that becomes a replica while the branches are quiet gets none and holds no branch, although
`SHOW CLUSTER STATUS` names it as the replica.

The cluster asks for one replica and saves state every second. The owner is a follower that runs the
whole graph, the other follower is its first replica, and the leader is the spare that replaces it.
The leader never restarts.

The domain `chaos_replaced` installs `fixtures/replaced-replica.plexus`. A consumer group feeds a
window processor that adds up three readings of a branch and names them, and an emitter delivers the
result. The run sends five readings to each of two interleaved branches and takes these steps:

1. `CORDON NODE` takes the leader out of placement while `chaos_replaced` is installed, so the other
   follower becomes the replica. `UNCORDON NODE` then lets the leader take copies again.
2. Readings 1 and 2 arrive for each branch.
3. The owner is killed and started again within the unavailability timeout of two minutes, so it
   stays the owner and restores its list and both windows.
4. The unavailability timeout falls to 10 seconds, and the first replica is killed. The cluster
   records it as lost and makes the leader the replica in its place.
5. The domain `chaos_replaced_control` installs the same graph over the same input and takes both
   readings from the topic. The first replica starts again.
6. The owner is killed. The cluster records it as lost, and the leader takes over both windows.
7. Readings 3 to 5 arrive. The lost owner starts again, and the run judges the results of each
   domain.

Nothing reaches `chaos_replaced` between the restart of its owner and the loss. The next record
would change the list, and the owner would save and offer all of it again.

**The control.** The two domains share the input, the replica, the loss of the owner and its moment.
The control's owner has not restarted since it was installed, so it told its replica of every branch
as the branch appeared. When the control loses or repeats a reading, the restored list is not the
cause. The run then fails as a setup failure and names no symptom.

**The preconditions.** A run that misses one of them fails before its verdict and names no symptom:

- `SHOW CLUSTER STATUS` shows every graph node on the owner and exactly one replica of its state.
  That is the first replica before and after the restart of the owner, and the leader once the first
  replica was lost and right before the loss of the owner. As in
  [surviving-copy](#surviving-copy), the owner also runs the partition of each parametrizer.
- `SHOW WINDOW PROCESSOR replaced_window STATE` shows exactly readings 1 and 2 of each branch after
  the restart of the owner, and in both domains right before its loss.
- The consumer group of each domain had committed every reading when the owner died, so no lost
  reading comes back from its source.
- `SHOW NODES` shows after each kill that no node but the planned one restarted or was lost.
- Both windows recover on the leader, which was their replica.

**The verdict** is strict. As in [moved-branch](#moved-branch), the accepted readings call for exact
results, every field included. Each branch must produce one result, which adds up readings 1 to 3.
`verify-replaced-replica.jq` names these symptoms:

| Symptom | Means |
| --- | --- |
| `window-results` | A result is missing, differs from the one its readings call for, or was produced twice |
| `readings-lost` | No result counted a reading, although one counted a later reading of the same branch. The symptom names the readings |

An image with the defect shows both. The windows of `chaos_replaced` start again from nothing and
add up readings 3 to 5, so readings 1 and 2 of both branches are lost, although their source had
been told that they were processed.

`replaced-replica/` holds the part of each node, the answers to the cordons, and the evidence of
each kill and start with the placement and the node records around it. For each domain it holds the
window's state after every step, the accepted readings, and the expected and the observed results.
`verdict.json` judges `chaos_replaced`, and `control.json` the control. `just
test-chaos-replaced-replica` checks the option rules, the record generator, the preconditions and
the verdict without Docker.

### WASM Replica Loss

```bash
just chaos run wasm-replica-loss --image nervix:al2023
just chaos run wasm-replica-loss --image <image of the base revision> \
  --expect-failure guest-total-went-back,records-missing-from-total
```

The run reproduces the defect [State Replication 05](https://app.clickup.com/t/1k5v1m77hg0) repairs.
A WASM processor waited after every step until every replica had stored its state. When the only
node with a copy went away and no other could take its place, the processor refused the step that
waited and went back to its save before that step. A source without acknowledgements never sends the
refused records again, so its guest never counted them.

**The graph.** `fixtures/wasm-replica-loss.plexus` runs in its own domain, `chaos_replica_loss`. A
[source without acknowledgements](#sources-without-acknowledgements) and an acknowledged one each
feed two interleaved branches of one WASM processor. Its guest,
[`branch-counter.wat`](#fixtures-and-the-wasm-guest), counts the records of its branch and writes
the count beside every record, and one emitter delivers them.

**Placement.** The run cordons the node that leads the cluster before the graph exists, so that node
votes and answers the controller, while no unit of the graph may run there. A `DOMAIN WIDE REQUIRE
COLOCATION` rule puts the whole graph on one of the other two nodes, and the deployment's one state
replica puts the copy on the last. `DESCRIBE` must show both before the first record is sent.

**The loss.** Every burst holds 40 records for each branch:

1. A first burst gives every branch a count. `SYNC IN MEMORY TO 1 REPLICAS` confirms that the replica
   holds the guest state.
2. The node that holds only the copy is [killed](#process-faults), and stays down for at least 45
   seconds.
3. Two bursts follow while it is down, each sent to both sources at the same time. The first meets
   the lost copy, and the second arrives while a step that waits for that copy still waits.
4. The cluster takes the lost node out of the processor's placement and has nothing to put there.
5. The node starts again, a last burst arrives, and the run waits ten seconds for a late repetition.

A burst that has not settled within 120 seconds is recorded, and the run goes on to its verdict.

**The verdict.** The node that runs the graph is never touched, so nothing may happen to any record.
`verify-wasm-replica-loss.jq` joins the [strict verdict](#the-strict-verdict) of both sources, with
their [negative-outcome counters](#negative-acknowledgements), and four symptoms of its own. It reads
them from the output in the order the output holds it:

| Symptom | Means |
| --- | --- |
| `guest-total-went-back` | A record's count is not above the count of the record before it on its branch, so the guest continued from an earlier state |
| `records-missing-from-total` | The last count of a branch leaves out records the branch accepted: they never arrived, or a later record took their count again |
| `records-counted-twice` | The last count of a branch is above the records it accepted, or includes one of them twice |
| `processing-paused` | A record sent while the node was down reached the output more than ten seconds after the broker held its burst |

`wasm-replica-loss/` holds the placement, the crash evidence, the settlement observations, the
accepted records, the output with each record's count and publication time, the counter evidence and
the verdict. It also keeps what `SHOW WASM PROCESSOR ... STATE` answered before, during and after the
loss, as evidence that no verdict judges. `just test-chaos-wasm-replica-loss` checks the option
rules, the record generator, how a burst is sent, the scenario's own readers and the verdict without
Docker.

### WASM Reset Owner Loss

```bash
just chaos run wasm-reset-owner-loss --image nervix:al2023
just chaos run wasm-reset-owner-loss --image <image of the base revision> \
  --expect-failure guest-total-went-back
```

The run reproduces a second defect [State Replication 05](https://app.clickup.com/t/1k5v1m77hg0)
repairs. An operator reset a branch of a WASM processor, so its guest started again with an empty
state. The saves of a branch are numbered, and the numbers of the new state start at one again. The
replica compared only the numbers. It still held a later number of the old state, so it fetched none
of the new saves and told the owner that it had them. When the owner was lost, the replica took the
branch over with an empty state, and everything the guest had counted since the reset was gone.

**The graph and its placement** are those of [wasm-replica-loss](#wasm-replica-loss): one node runs
the whole graph, another holds the only copy, and the cordoned leader answers the controller.

**The run.** Every round holds four records for each branch and settles before the next one is sent:

1. Eight rounds give every branch at least eight saves, and ten seconds let the replica take them.
2. A guest-requested reset (triggered through the unledgered `replica_loss_reset_trigger` `MODE NO ACK`
   ingestor) resets one branch of each source. The other branch of each source keeps its state.
3. One more round follows. The new states now have at most five saves, fewer than the states they
   replaced, and ten seconds let the replica take them.
4. The node that runs the graph is [killed](#process-faults), and stays down for at least 45
   seconds.
   The node with the copy takes the graph over.
5. A round follows while the lost node is down, and a last one after it is back.

**The verdict.** Nothing is under way when the resets or the loss come, and every copy had time to
follow. So every count must be exact: the n-th record of a branch carries n, and in a branch that was
reset, the n-th record since its reset does. `verify-wasm-reset-owner-loss.jq` joins the [strict
verdict](#the-strict-verdict) of both sources with three symptoms of its own:

| Symptom | Means |
| --- | --- |
| `guest-total-went-back` | A record's count is below the exact one, so the guest went on from an earlier state or from an empty one |
| `reset-state-returned` | The count of a record after a reset is above the exact one, so the guest still counts what the reset ended |
| `records-counted-twice` | The count of any other record is above the exact one |

The killed node takes the [negative-outcome counters](#negative-acknowledgements) of its sources and
its emitter with it. The run reads them right before the loss, and they join the verdict beside those
of the node that took over.

`wasm-reset-owner-loss/` holds the same evidence as `wasm-replica-loss/`, the answers to the two
resets, the owner after the loss and the counters of the killed node. `just
test-chaos-wasm-reset-owner-loss` checks the option rules, the rounds, the resets, the scenario's own
readers and the verdict without Docker.

### WASM Change Before Failover

```bash
just chaos run wasm-change-before-failover --image nervix:al2023
just chaos run wasm-change-before-failover --image <image of the base revision> \
  --expect-failure guest-total-went-back
```

The run reproduces the defect repaired by [State Replication: Keep a WASM processor's state when the
graph changes before its lost server is replaced](https://app.clickup.com/t/1k5v1m79gen). When a
graph change was planned after an ungrouped WASM processor's owner was recorded lost and before
failover published the new owner, schedule merging speculatively relocated the unit with failure
semantics—advancing its guest-state generation—and `leave_lost_assignments_to_failover` then
restored the owner, replicas and transition without preserving the committed generation. Surviving
servers discarded their stored checkpoints for the superseded generation, so forced recovery reset
every branch (`resets=wasm_processor:missing_checkpoint`) and guest counts restarted at one.

**The graph and its placement** reuse the counting WASM guest and two Kafka sources of
[wasm-replica-loss](#wasm-replica-loss), without `REQUIRE COLOCATION` (`fixtures/wasm-change-before-failover.plexus`),
so the processor is planned as an ungrouped unit on one non-cordoned node with its one state replica
on the other while the cordoned leader answers the controller.

**The run.** Every round holds eight records for each of the four branches (`no_ack-a`, `no_ack-b`,
`ack-a`, `ack-b`) and settles before the next step:

1. A `before` round gives every branch count 8, followed by ten seconds for the replica to copy it.
2. The processor's owner is [killed](#process-faults) for at least 45 seconds. Immediately after the
   kill, a tight loop inside the `admin` helper continuously creates and drops unused schemas until
   failover moves the processor and its graph onto the replica.
3. A `promoted` round follows while the killed owner is still down, and a `returned` round follows
   after it is started again.

**The verdict.** `verify-wasm-change-before-failover.jq` joins the [strict verdict](#the-strict-verdict)
and the killed owner's pre-loss [negative-outcome counters](#negative-acknowledgements) with three
symptoms of its own:

| Symptom | Means |
| --- | --- |
| `guest-total-went-back` | A record's count is below `sequence + 1`, so the guest continued from an earlier or reset state |
| `records-counted-twice` | A record's count is above `sequence + 1` |
| `no-change-during-outage` | No unrelated schema change committed during the outage before failover |

`wasm-change-before-failover/` holds the placement, `schema-changes.ndjson`, `status-after-failover.txt`,
the delivery and state ledgers, and `verdict.json`. `just test-chaos-wasm-change-before-failover`
checks the option rules, the ungrouped fixture, the rounds, takeover recognition and the verdict
without Docker.

### Held Rows

`just chaos run held-rows --nodes 3 --image IMAGE` reproduces the defect [State Replication
03](https://app.clickup.com/t/1k5v1m77hfx) repairs: a reorderer keeps the rows it holds in the
memory of the one node that runs it, so they are gone when that node dies, although the cluster
keeps a replica of its state. A source that waits for acknowledgements sends such rows again. A
source without acknowledgements never does.

The domain `chaos_held` installs `fixtures/held-rows.plexus`. An acknowledged Kafka source and one
without acknowledgements feed one reorderer, which holds every notification for two minutes and
releases each branch's notifications in the order of their sequences. Each source sends one burst
of 250 notifications to each of two branches, out of order and alternating between the branches
(`fixtures/generate-held-rows.jq`). Even sequences come from the acknowledged source and odd ones
from the other, so a branch's order runs through both.

The sources and their relay run on node-1, the reorderer alone on node-3, and the output relay and
the emitter on node-2, so the kill takes nothing but what the reorderer holds. The cluster keeps
one state replica and saves runtime state only every ten minutes, so another node holds the
notifications only when it follows what the reorderer publishes about once a second. The run takes
these steps:

1. Both sources send their bursts at once, and the reorderer holds all 1,000 notifications.
2. `SYNC IN MEMORY TO 1 REPLICAS` confirms that the replica holds every notification.
3. node-3 is killed. Right before that, the run checks that the reorderer still holds every
   notification, that none has left, and that the first one is not due for another 15 seconds.
4. A surviving node takes the reorderer over, and node-3 returns from its own volume after 20
   seconds.
5. The notifications come due and leave. The run waits until the acknowledged source has confirmed
   everything it read and the output has stopped growing.

The verdict is strict. `verify-ledger.sh` requires every notification of both sources, every field
included, and those of the source without acknowledgements exactly once. The acknowledged source
sends again what the lost node had not confirmed, as [Reorderer](processors.md#reorderer)
documents, so only its notifications may arrive a second time, and the verdict counts each. The
first deliveries of each branch, whichever source they came from, must leave in the order of their
sequences. The verdict (`verify-held-rows.jq`) names `missing-records`, `duplicate-records` for the
source without acknowledgements, `changed-records`, `unexpected-records` and `order-broken`, each
with its source or branch and count. `held-rows/` holds the reorderer's descriptions before and
after the kill, the crash evidence, the accepted and delivered notifications of each source and the
settlement observations. `just test-chaos-held-rows` checks the option rules, the burst generator
and the verdict without Docker.

### Resumed Owner

```bash
just chaos run resumed-owner --image nervix:al2023
just chaos run resumed-owner --image <image of the base revision> --expect-failure missing-records
```

The run reproduces the loss that [Let a server hand over a junction together with the relay it
writes into while the junction still holds a record](https://app.clickup.com/t/1k5v1m797qr) repairs.
A cluster can take a node for lost while that node still runs, and give its work to the others. Once
the former owner hears of it, it gives up a junction and the relay behind it in one change, with all
the junction still holds. It used to close the relay before the junction's error arm had sent what
it had collected. Those rows then waited at the closed relay, the change gave the relay up, and they
were refused. No other node had them.

The scenario runs on three nodes. The domain `chaos_resumed` installs
`fixtures/resumed-owner.plexus`. A Kafka source without acknowledgements sends orders, and a
junction divides the total of each order by its parts. Every order of the run has zero parts, so the
division fails for each one, and the error arm of the junction's route sends it to a relay of its
own instead. The arm collects these orders, one branch apart from another, for as long as the route
may hold a row, which is an hour here. An emitter writes what the relay carries to Kafka.

The ingestor runs on node-1, which also answers the CLI, and the emitter on node-2. node-3 runs the
junction, its input relay and both relays it writes into. The cluster keeps one state replica, so
the parametrizer's list of branches outlasts any node. What an error arm collects has no replica, so
node-3 alone holds it. The run takes these steps:

1. The source sends one burst of 1,000 orders, four to each of 250 branches, in turn
   (`fixtures/generate-resumed-owner.jq`). node-3's own metrics have to show that all of them failed
   there, while none has left.
2. node-3 is paused for 90 seconds, as in [Pause And Resume](#pause-and-resume). The cluster takes
   it for lost and moves the junction and the three relays. The run requires that before node-3
   resumes, and that no order has left yet.
3. node-3 resumes, learns that it was replaced, and gives the four up in one change. The run waits
   until every node is connected and settled, and then up to two minutes for all the orders to
   arrive.
4. The domain stops, which sends whatever any node still holds. An order that is missing afterwards
   is lost, not late.

The number of branches decides whether a run on an image with the defect shows it. The error arm
sends what it collected a branch at a time, and the node hands the junction over a branch at a time.
With four orders in a branch the first rows are on their way to the relay at once, and with 250
branches they get there long before the last of them is handed over. With 250 orders in each of four
branches the change was done before the first rows were ready, and nothing was lost.

**On the base revision.** node-3 gives the junction up about a second after it resumes. The error
arm sends the four orders of its first branch, and they wait at the relay the change has already
closed. Then the change gives the relay up, node-3 logs `runtime node failed to flush message
errors`, and these four orders never arrive. The other 996 do. The arm sends one branch after
another, so it gets to them only after the change, when the way leads to the relay's new owner.

**As node-3 wakes.** For a few tenths of a second node-3 and node-2, where the emitter runs, do not
both list each other as live, and by then node-3 can already have the change. The logs show the
order: `cluster node left` and `published the registry view of an admitted revision` on node-3, and
`cluster node joined`, each node naming the other, on both. The owner of the relay behind the
junction then has orders for node-2 and must not give them up:

- While node-3 does not list node-2, the owner keeps the orders and sends them once node-2 is back
  ([Consumers That Leave The Receiver](./interconnect.md#consumers-that-leave-the-receiver)).
- While node-2 does not list node-3, node-2 holds the orders' grants back until it does ([Held
  Deliveries](./interconnect.md#held-deliveries)).

An owner that gave them up instead lost all the arm sent in that time: 940 and 552 of the 1,000
orders in two runs, where node-3 had the change about 175 ms before node-2 logged it as joined. In
most runs node-2 is the earlier one, so a run that passes need not have met this. The unit tests of
the swap force both cases.

The verdict is strict. [`verify-strict-delivery.sh`](#the-strict-verdict) requires every order
exactly once, with every field unchanged and no duplicate of any kind, and names `missing-records`,
`duplicate-records`, `changed-records` and `unexpected-records`. `resumed-owner/` holds the counters
that show the orders on node-3, the owners before and after the takeover, the evidence of the pause,
the accepted and delivered orders, and `branches.json`, which names each branch that misses orders.
`just test-chaos-resumed-owner` checks the option rules, the burst generator, the graph, when the
orders count as held and the junction as moved, and the verdict without Docker.

### Lost Relay Owner

```bash
just chaos run lost-relay-owner --image nervix:al2023
just chaos run lost-relay-owner --image <image of the base revision> --expect-failure missing-records
```

The run reproduces the loss that [Loop-Free Graph 11](https://app.clickup.com/t/1k5v1m79b1a)
repairs: a server applying a forced-recovery swap that moves an output relay off a server that died
while a graph node on the surviving server is blocked sending records to that dead owner and the
upstream relay behind it fills up. Without deferred lost-owner handoff, the swap stalls for 30
seconds (`ENTITY_GATE_DEADLINE`) trying to hold the upstream relay, fails the try, retires the
output relay's channel without publishing a replacement route, and refuses all waiting records —
losing them permanently for a `MODE NO ACK` source.

The scenario runs on three nodes. The domain `chaos_lost_owner` installs
`fixtures/lost-relay-owner.plexus`:

- `node-1` runs `INGESTOR lost_orders` (`MODE NO ACK`), `RELAY lost_incoming`, `JUNCTION lost_first`,
  `RELAY lost_between` (`CAPACITY 1`), and `JUNCTION lost_second`.
- `node-2` runs `EMITTER lost_out` and answers the CLI.
- `node-3` runs `RELAY lost_outgoing`, `JUNCTION lost_bystander` (reading `lost_between`), and
  `RELAY lost_side`.

The run takes these steps:

1. Two warm-up orders (one per branch) cross `node-3` to `chaos_lost_owner_output`, proving the
   Kafka consumer group is active and the pipeline is delivering.
2. `node-3` is killed with `SIGKILL` for 65 seconds (past node unavailability timeout plus the
   30-second entity gate deadline). Immediately after the kill, 30 more orders (15 per branch) are
   produced one-by-one so `lost_second` blocks on dead `node-3` and fills `lost_between` before
   failover commits.
3. Failover moves `lost_bystander`, `lost_outgoing`, and `lost_side` off `node-3` in one swap.
4. `node-3` restarts, the cluster settles, the run checks that all 32 orders arrive, and `STOP`
   flushes any remaining work.

The verdict is strict (`verify-strict-delivery.sh`), naming `missing-records`, `duplicate-records`,
`changed-records` and `unexpected-records`. `lost-relay-owner/` holds the placement and failover
snapshots, crash evidence, accepted and output ledgers, and `branches.json`.
`just test-chaos-lost-relay-owner` checks the option rules, burst generator, graph, placement and
failover predicates, and verdict without Docker.

### Relocated Chain

`just chaos run relocated-chain --nodes 3 --image IMAGE` reproduces the defect [Keep every row when
one RELOCATE moves two graph nodes that feed each other](https://app.clickup.com/t/1k5v1m78y2z)
repairs: a planned move that copies a window's rows while other readings are still on their way to
the window. The window's former owner takes the late readings in and confirms them to their source,
and the moved window never counts them. With more readings on their way than the halted window has
room for, the move waits for them until its deadline and is refused.

The domain `chaos_chain` installs `fixtures/relocated-chain.plexus`. An acknowledged and an
unacknowledged Kafka source each feed six branches of one relay. The junction `chain_collect` reads
that relay, collects for ten minutes and feeds the window `chain_window` through the relay
`chain_collected`. The window `direct_window` reads the relay of an unacknowledged source of its
own, again with six branches. Both windows take three readings per branch, and each result lists
the readings it counted.

The cluster's leader is the destination of every move, and it runs the result relays and emitters.
The sources, their relays and the junction run on one of the other nodes, and the windows on the
last one. The link from the first to the last carries the `delay` profile of [Link
Degradation](#link-degradation) through every round, so a reading arrives 180 ms after it was sent.
The run proves the delay with a ping before and after it installs the fault. The leader reaches both
nodes at full speed, so a move is under way while readings still cross that link. Over that link a
relay hands on one batch of each branch at a time and the batches of its branches at once, each in
about two crossings of the link, so a move that waits until the window's relay has handed on
everything it holds finishes within the default `ENTITY_GATE_DEADLINE` of 30 seconds, which the run
keeps. A window that takes none of those batches in still holds its move up past the deadline.

Each of four rounds starts there, with `chain_collected` beside the junction in the first and third
round and beside the window in the others. A round then takes five steps:

1. A burst of four readings per branch from every source. What the junction receives rests there,
   and the junction's acknowledged source waits for its confirmation.
2. A burst of 400 readings per branch from the junction's unacknowledged source.
3. One `RELOCATE` takes the junction and `chain_window` onto the leader while that burst still
   arrives, which makes the junction send on everything it holds.
4. 200 readings per branch arrive at `direct_window`'s source one after another, faster than the slow
   link passes their small batches on. The next step waits until the window's relay holds as many of
   them as it can.
5. A second `RELOCATE` takes `direct_window` onto the leader alone.

After the last round the link heals. A move of the junction alone then releases what it still holds,
and both windows come to rest.

The verdict is strict. `window-readings-expected.jq` derives each branch's results from the accepted
readings, three at a time in sequence order, and `verify-ledger.sh` requires exactly those results
from each window, every field included. `window-readings-lost.jq` names the readings a window passed
over: no result counted them, although one counted a later reading of the same branch. No node
restarts, so the negative-outcome counters compare across the whole scenario. A refused move is a
symptom of its own. Its round goes on without it, and a round that cannot start because of one is
the last. The verdict
(`verify-relocated-chain.jq`) names `chain-readings-lost` and `direct-readings-lost` with their
readings, `moves-refused` with the refused steps, `chain-results`, `direct-results`,
`negative-acknowledgements` and `emitter-failures`. `relocated-chain/` holds the nodes each part ran
on, the evidence of the slow link, the accepted readings, the expected and observed results, each
`RELOCATE` answer, the settlement observations and the counter evidence. `just
test-chaos-relocated-chain` checks the option rules, the burst generator, the expected results, the
lost readings and the verdict without Docker.

### Moved Timers

`just chaos run moved-timers --nodes 3 --image IMAGE` reproduces the defect [Send a result that falls
due while its processor moves to another server only once](https://app.clickup.com/t/1k5v1m797rk)
repairs: a planned move copies what a window holds and then ends the window on its former server.
When the time of a window runs out in between, the former server still sends its result, and the new
one, which starts from the copy, sends it again.

The domain `chaos_timers` installs `fixtures/moved-timers.plexus`. A Kafka source without
acknowledgements feeds `timer_window`, which is three seconds wide and lists the readings each result
counted. Every payload holds the three readings of a branch of its own, so a window holds all it will
count from the moment it opens, and falls due three seconds later. The cluster's leader runs the
source, both relays and the emitter, and the window runs on one of the other two nodes.

Each of six rounds uses the same 900 branches again:

1. The payloads arrive one after another, each with a producer of its own, which takes several
   seconds. The windows open one after another and fall due in the same way.
2. Once 20 results of the round have left, one `RELOCATE` takes the window to the node it does not
   run on.
3. The round ends when all its results have left and no other result followed for longer than the
   window is wide. So a branch never holds readings of two rounds.

The verdict is strict. `window-readings-expected.jq` derives the results from the accepted readings,
one for each branch and round, and [the strict verdict](#the-strict-verdict) requires exactly those,
every field included. A result that both servers sent is `duplicate-records`, and one that neither
sent is `missing-records`. The verdict (`verify-moved-timers.jq`) adds `moves-refused` with the rounds
of the refused moves. The run counts how many windows fell due between the start of each `RELOCATE`
and its answer (`moved-timers-due.jq`), and fails as an observation when a move met none, since its
ledger would say nothing about that move. `moved-timers/` holds the nodes, the accepted readings, the
expected and observed results, each `RELOCATE` answer with its times, those counts, the settlement
observations and the counter evidence. `just test-chaos-moved-timers` checks the option rules, the
load generator, the expected results, those counts and the verdict without Docker.

### Claimed Timers

`just chaos run claimed-timers --nodes 3 --image IMAGE` reproduces the defect [Partition moves: Send
a window's result only once when its key changes partition while the old partition is being moved to
another server](https://app.clickup.com/t/1k5v1m79bcn) repairs.

The domain `chaos_claimed_timers` installs `fixtures/claimed-timers.plexus` with a 28-second
tumbling window (`WIDTH 28s DURATION STEP 28s DURATION`) over a parametrizer `by_customer` that
starts at `PARTITIONS 4`. All four initial window partitions `0..3` are placed on `node-2`. The
run sends initial reading `0` (`v: 10`, padded with a 10 KiB note) for 84 branches: 60 moving
branches that will be claimed during the move, 12 silent moving branches that receive no second
record, and 12 silent staying branches. It then grows `by_customer` to `PARTITIONS 8` (placing
window partitions `4..7` on `node-1`), shapes `node-2` -> `node-3` to `1 Mbit` and adds `100 ms`
delay between `node-1` and `node-3`, starts `RELOCATE` of old window partitions `0..3` from `node-2`
to `node-3`, and while `node-2` is frozen and transferring its captured state, sends reading `1`
(`v: 20`) for the 60 moving branches so partitions `4..7` on `node-1` claim them and emit
`samples: 2, total: 30` before `RELOCATE` finishes on `node-3`.

`verify-claimed-timers.jq` checks the strict ledger against `claimed-timers-expected.jq` (all 60
claimed moving branches emit `samples: 2, total: 30` once; all 12 silent moving and 12 silent
staying branches emit `samples: 1, total: 10` once; zero `unexpected-records` or
`duplicate-records`), verifies `RELOCATE` succeeded, and asserts as an observation gate that the
claims committed before the 28-second window fell due and `RELOCATE` finished after it fell due.
It runs in soak shard 6 with a 12-minute budget. `just test-chaos-claimed-timers` verifies the
generator, expected results, and verdict logic without Docker.

### Stopped Timers

```bash
just chaos run stopped-timers --image nervix:al2023
just chaos run stopped-timers --image <image of the base revision> \
  --expect-failure stop-reported-cut,missing-records
```

`just chaos run stopped-timers --nodes 3 --image IMAGE` reproduces the defect [Keep a window's
result that falls due while a STOP is ending the domain](https://app.clickup.com/t/1k5v1m79ahp)
repairs: once a `STOP` confirms that nothing moves and commits `Stopped`, a window whose duration
runs out on a server before that server tears the domain down emits its result into a slow-flushing
junction and saves itself empty, and teardown then cuts the junction's batch so the result never
arrives after `START`.

The domain `chaos_stop_timers` installs `fixtures/stopped-timers.plexus`. A Kafka source without
acknowledgements feeds `timer_window` (`WIDTH 12s DURATION`), whose results pass through a
slow-flushing junction (`timer_buffer`, `FLUSH EACH 10s MAX BATCH SIZE 1MiB`) to `timer_totals_out`.
The leader runs the source, input/output relays and emitter; one follower runs the window, its
output relay and the junction; the third node forms a fast Raft quorum with the leader. A 180 ms
netem delay on the link from the leader to the window's node widens the confirmation-to-teardown
gap. After two idle `STOP`/`START` cycles calibrate the steady-state `STOP` duration, eight rounds
each produce twelve branch payloads and launch `STOP` at offsets sweeping outward in 90 ms steps
around the gap, followed by `START`.

The verdict (`verify-stopped-timers.jq` over [the strict verdict](#the-strict-verdict)) requires
every `STOP` and `START` to succeed, every `STOP` to answer that every message in motion finished
with no cut clause (`stop-reported-cut`), every expected window result to arrive exactly once with
no missing or duplicate records, no negative-outcome counter to rise, and no runtime error event to
occur. `stopped-timers-due.jq` counts how many windows fell due between each round's `STOP` request
and answer and fails the run as an observation if none did. `just test-chaos-stopped-timers` checks
the option rules, load generator, node assignment, launch-time calculation, cut-clause detection,
due-window counter and verdict without Docker.

### Unplaced Reader

`just chaos run unplaced-reader --nodes 3 --image IMAGE` reproduces the defect [Don't report a
record as delivered while no server runs the part that has to pass it
on](https://app.clickup.com/t/1k5v1m79bv8) repairs: while internal reconfiguration leaves a relay's
consumer assigned to no node (`owner=-`), the relay owner used to omit it from its remote-consumer
list and acknowledge arriving batches as delivered, permanently losing records from both
acknowledged and unacknowledged sources.

The domain `chaos_unplaced` installs `fixtures/unplaced-reader.plexus`: an acknowledged Kafka
ingestor (`unplaced_ack`) and an unacknowledged Kafka ingestor (`unplaced_no_ack`) on the leader
feeding relay `events` (also on the leader), which feeds Kafka emitter `published` placed on another
node. After 10 warmup records per source confirm delivery, the leader and third node are cordoned
and the emitter's node stops until `SHOW CLUSTER STATUS` reports `kind=emitter name=published
owner=- replicas=-`. While unplaced, 50 records per source arrive; the leader is then uncordoned so
`published` moves onto the leader, 10 post-restore records per source arrive, and the stopped node
rejoins.

[The strict verdict](#the-strict-verdict) (`verify-unplaced-reader.jq`) requires every warmup,
paused and post-restore record from both sources to arrive exactly once with no negative outcomes.
Without the fix, the 100 records sent while `published` is unplaced are reported as
`missing-records`. `just test-chaos-unplaced-reader` checks the option rules, fixture generator and
strict verdict without Docker.

### Prometheus Exposition

`just chaos run prometheus-exposition --nodes 3 --image IMAGE` verifies the lifecycle guarantees
of `PROMETHEUS EXPOSITION EMITTER` through an abrupt owner kill and restart under continuous
multi-node scraping.

The domain `chaos_prometheus_exposition` installs `fixtures/prometheus-exposition.plexus`: an
acknowledged Kafka ingestor (`chaos_prom_in`) and relay (`prom_events`) placed on the leader node
feeding `PROMETHEUS EXPOSITION EMITTER chaos_prom_orders` (`METRIC 'chaos_orders_total' COUNTER`,
`MAX SERIES 100`) placed on a non-leader node (`owner`), exposing `/metrics` on vhost
`chaos-prom.example`. An independent scraper (`prometheus_exposition_scraper.py`) scrapes every
node's `/metrics` endpoint every 250 ms throughout the run and writes an NDJSON ledger of every
round.

After 40 warmup rows reach `chaos_orders_total == 40` on `owner` (with non-owners serving empty
`200` exposition), Pumba `SIGKILL`s `owner`. Once placement moves `chaos_prom_orders` onto a
surviving node (`new_owner`), 5 probe rows confirm the family appears on `new_owner` with its
counter reset below the pre-crash total, followed by 15 confirmation rows proving monotonic counter
growth to at least `20`. `owner` is then restarted; it may return connection errors or `503` only
while booting and before routes install, and must then serve empty `200` exposition with no stale
family for at least 3 consecutive scrape rounds.

`verify_prometheus_exposition.py` judges the scrape ledger and negative-outcome snapshots strictly
with symptoms `scrape-failures`, `duplicate-family-exposure`, `family-not-moved`,
`counter-reset-count-mismatch`, `stale-owner-exposure`, `no-pre-crash-exposure`,
`negative-acknowledgements`, and `emitter-failures`: no scrape of any live node may fail, no node
may ever expose two copies of the family (and at most one node may expose it per round), the
counter must reset exactly once across failover, and the restarted former owner must never expose
stale series. `just test-chaos-prometheus-exposition` checks the option rules, fixture generator,
exposition parser, and strict verdict without Docker.

### Moved Relay Order

```bash
just chaos run moved-relay-order --image nervix:al2023
just chaos run moved-relay-order --image <image of the base revision> --expect-failure order-broken
```

`moved-relay-order` reproduces the defect [Keep a customer's records in order when a relay moves to
another server while a reader's queue is full](https://app.clickup.com/t/1k5v1m79c74) repairs: a
reader's node confirmed the former relay owner's batch before that batch took a place in the
reader's queue, so `DRAIN NODE` moved the relay while the former owner's batches still waited behind
the full queue, and the next owner's batches could overtake them.

The domain `chaos_moved_order` installs `fixtures/moved-relay-order.plexus` with a `KAFKA TOPIC
INGESTOR` on `node-2`, an unpartitioned `CAPACITY 1` relay `moved_orders` on `node-1`, and an
attached `HTTP REQUEST EMITTER` (`MAX REQUESTS 1`) on `node-3` posting to the auxiliary HTTP target
`moved-relay-order-target` (`moved-relay-order-target.py`):

1. While the target holds the first `POST /events` open, wave 1 sends sequence `0` for 200 branches
   (`k0`–`k199`) through `node-1`. `node-3` confirms each routed batch and parks it behind the full
   emitter queue.
2. With `node-3` cordoned and still held on its first request, `DRAIN NODE node-1` moves
   `moved_orders` to `node-2`. Because `node-3` runs only the staying emitter, the drain completes
   without waiting for the held target.
3. The target switches from full hold to 25 ms paced responses while wave 2 sends sequence `1` for
   the same 200 branches in ten reverse-ordered bursts of 20 through `node-2`, then switches to
   0 ms once wave 2 is ingested.

`verify-moved-relay-order.jq` checks exact-once delivery of all 400 records, verifies that the move
completed while the reader remained held (`move-waited-for-reader`), and reports every branch whose
sequence `1` arrived before sequence `0` under `order-broken`. `just test-chaos-moved-relay-order`
checks the scenario's options, Compose overlay, HTTP target and verdict without Docker.

### Observed Handoff

```bash
just chaos run observed-handoff --image nervix:al2023
just chaos run observed-handoff --image <image of the base revision> \
  --expect-failure change-reported-failed,records-stalled,missing-records
```

The run reproduces a move that never finished. The leader observes the topic of a Kafka reader that
keeps its offsets in the domain, and commits what it observed as a change of its own. When that
change committed between another statement's commit and the activation of the units the statement
moved, the units refused to activate: the statement reported a failure although it had committed,
and the moved reader stayed paused for as long as that leader led.

**The graph.** `fixtures/observed-handoff.plexus` runs in its own domain, `chaos_observed`. A reader
with `OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION` runs one instance for each of its topic's
32 partitions, each on the node of that partition of the relay it writes, and one emitter delivers
every record.

**The change.** After a first burst arrived, every node's egress toward the two other nodes is
delayed by 25 ms, as between servers of different regions. The run then makes the same change three
times, alternating between the two followers:

1. `RELOCATE` puts the relay, and with it every reader instance, on the follower, and `CORDON NODE`
   keeps new work off it.
2. One transaction sets the `client.id` of the reader's Kafka client and creates an emitter with
   `INSTANCES PER PARTITION`, whose instances each run on the node of one relay partition. The new
   emitter cannot run on the cordoned node, so the transaction moves all 32 relay partitions and all
   32 reader instances to the leader and the other follower. The leader activates the moved units
   one after another, one round trip for each unit of the other follower.
3. The changed client makes the topic a source the leader has not observed. The leader observes it
   as soon as the transaction commits, and publishes what it observed while most of the units still
   wait for their activation.
4. A burst of one record for every partition must arrive within 60 seconds. `UNCORDON NODE` and
   `DROP EMITTER` end the change.

A change that failed, or whose burst did not arrive, is the last one. The delays then heal, and the
run waits ten seconds for a late repetition.

**The verdict.** Every change must have been committed, planned to move at least 64 units, and been
followed by a newer observation, which `DESCRIBE INGESTOR` reports as a higher rebalance epoch. A run
without them did not exercise the move and fails as an observation failure. The verdict
(`verify-observed-handoff.jq`) is strict and names these symptoms:

- `change-reported-failed`, for a transaction that committed but answered with a failure.
- `records-stalled`, for a burst that did not arrive within its bound.
- The symptoms of the [strict verdict](#the-strict-verdict) over every record the topic accepted:
  `missing-records`, `duplicate-records`, `changed-records` and `unexpected-records`.

`observed-handoff/` holds every change's answers, its reader before and after it, the record of the
changes in `changes.ndjson`, the accepted and delivered ledgers, and the delays' evidence.
`just test-chaos-observed-handoff` checks the option rules, the record generator, the transaction and
the verdict without Docker.

### Moved Partition

```bash
just chaos run moved-partition --image nervix:al2023
just chaos run moved-partition --image <image of the base revision> \
  --expect-failure branches-forgotten
```

This is the chaos reproduction of [Branch Ownership 16: Keep a branch that begins while its
parametrizer partition moves to another node](https://app.clickup.com/t/1k5v1m794te). One node owns
a partition of a parametrizer: it alone keeps the list of the partition's branches and decides which
of them live. A planned move copies that list to another node first and lets the other node decide a
moment later. When the former owner went on deciding in between, the new owner never learned of the
branches that began there. What such a branch had seen was forgotten, and a record still on its way
to it was refused.

**The graph.** `fixtures/moved-partition.plexus` runs in its own domain, `chaos_moved`. An
acknowledged Kafka source and one without acknowledgements feed a deduplicator that drops a
customer's repeated payment. Every customer is a branch of its own, and their parametrizer has one
partition. The sources, the relays, the deduplicator and the emitter run on the cluster's leader,
which stays cordoned, and the partition runs on one of the two followers. A drain of that follower
moves the partition to the other one and nothing else of this domain, and every step of the move
crosses a link, because the leader drives it.

No statement relocates a partition, so the run creates the graph while only one follower takes new
units and then relocates everything else onto the leader. `SHOW CLUSTER STATUS` does not list a
parametrizer's partitions either: the answer of each drain names the node the partition moved to.

**The moves.** Every node's egress toward the two other nodes is delayed by 25 ms, as between
servers of different regions. The run then makes the same move three times, from one follower to the
other and back:

1. Each source takes the first payment of 400 customers no node has seen.
2. `DRAIN NODE` moves the partition while most of those customers still wait for their branches. A
   new branch takes a round trip or two over the delayed links, so branches begin at every moment of
   the move: before the list is copied, between the copy and the switch, and after it.
3. `UNCORDON NODE` lets the next round move the partition back.

The delays then heal. Once both sources have committed everything and the output stands still, every
payment is sent a second time, and the run waits for the same again.

**The verdict.** Every drain that succeeded must have moved the partition, first payments must have
been delivered while it ran, and some must still have been waiting when it answered. A run without
that did not exercise the move and fails as an observation failure. The verdict
(`verify-moved-partition.jq`) is strict:

| Symptom | When |
| --- | --- |
| `branches-forgotten` | A customer's second payment passed, so the branch that took the first one was gone. The verdict counts these customers and names up to twenty |
| `drains-refused` | A `DRAIN NODE` failed, which ends the rounds |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The first payment of a customer did not arrive exactly once with its content, or a payment no source accepted arrived |
| `negative-acknowledgements`, `emitter-failures` | A [negative-outcome counter](#negative-acknowledgements) of the scenario's sources or its emitter rose |

A payment that was refused on its way to a forgotten branch is missing at the source without
acknowledgements, which never sends it again, and a negative acknowledgement at the other source.
Whether a run shows either depends on how far those payments had come, so the red run expects only
`branches-forgotten`.

**On the base revision.** On a developer worker, the run against the image of the base revision
found 7 of its 2,400 customers forgotten, all of them at the source without acknowledgements: their
first payments never came out, and their second ones did. The source with acknowledgements lost
nothing, but one of its payments was refused and read again. The three moves took between 2.8 and
4.0 seconds.

`moved-partition/` holds the nodes each part ran on, each drain's answer, the record of the rounds
in `rounds.ndjson`, the settlement observations, the accepted and delivered ledgers, the counter
evidence and the delays' evidence. `just test-chaos-moved-partition` checks the option rules, the
record generator, how a drain's answer is read, the drains that count as exercised and the verdict
without Docker.

### Moved Rows

```bash
just chaos run moved-rows --image nervix:al2023
just chaos run moved-rows --image <image of the base revision> \
  --expect-failure forgotten-rows
```

This is the chaos reproduction of [Partition moves: Keep a relay row that arrives while its new
partition is itself being moved](https://app.clickup.com/t/1k5v1m797uw). A materialized relay keeps
the latest record of every customer. When its parametrizer gets more partitions, a customer's row
may have to move to a new one: the new partition asks the old one for the row, stores it, and then
has the old one forget it. An operator can move that new partition to another node at the same time.
Such a move copies what the partition holds, commits, and only then lets the next owner run the
partition. A row that the former owner took in between was in no partition afterwards. The copy did
not have it, and the old partition had been asked to forget it. When the former owner saved such a row
before the next owner had fetched the copy, the save replaced the copy instead, and the move was
refused. [A Planned Move Of A Claimant Takes No Key
In](./data-plane-concurrency.md#a-planned-move-of-a-claimant-takes-no-key-in) describes what a moving
partition does with such a row now.

**The graph.** `fixtures/moved-rows.plexus` runs in its own domain, `chaos_rows`. An acknowledged
Kafka source feeds the orders of 4,000 customers. The first order of a customer becomes that
customer's row in the materialized relay `rows_first_orders`. The second one passes a junction, which
names it after the first one from that row, and leaves through a Kafka emitter. Every customer is a
branch of its own, and their parametrizer starts with four partitions.

The relay's four partitions lie on one follower, the holder. Everything else of the domain runs on
the other follower. The leader is the taker and runs nothing yet. The run drains and cordons nodes
before it creates the graph, and two [node rules](./placement.md#node-rules) in the graph keep it that
way.

**The move.** What the taker sends to the holder takes 180 ms, as between servers of different
regions. Every other link keeps its speed, and every node saves its state every 400 ms. Then the run
makes two changes, one during the other:

1. `ALTER PARAMETRIZER` raises the count to twelve. The eight partitions this adds to the relay lie on
   the taker. They take the rows of about 2,700 customers over from the holder, each of them one row at
   a time, because the relay has `CAPACITY 1`. The parametrizer's own partitions all lie on one node,
   so their keys move much faster.
2. Once the parametrizer's own keys have moved and each of the eight is taking rows over, `DRAIN NODE`
   moves the eight from the taker to the holder, one after another. The rows go on arriving meanwhile.

The leader drives a move. Because it is also the node that gives the partition up, its request to
prepare the next owner crosses the slow link after the copy was made, and then the copy itself does.
That leaves more than a third of a second between the copy and the switch on a host of any speed, so
rows arrive in between.

The delay then heals, and the run waits for the change of the count to end. At last every customer
places its second order.

**The verdict.** The run looks at the partitions every second while the drain runs. Each partition
that moved must still have been taking rows over when the run last saw it on the taker, and a drain that
succeeded must have moved all eight. A run without that did not exercise the moves and fails as an
observation failure. The verdict (`verify-moved-rows.jq`) is strict:

| Symptom | When |
| --- | --- |
| `forgotten-rows` | A customer's second order left without the name of the first one, so the relay had lost that customer's row. The verdict counts these customers and names up to twenty |
| `drains-refused` | The `DRAIN NODE` failed. The verdict names the partitions that stayed |
| `change-not-ended` | The change of the count was still open three minutes after the delay healed |
| `records-stalled` | The second orders did not all come out within three minutes |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The second order of a customer did not arrive exactly once with the name of the first one, or an order no source accepted arrived |
| `negative-acknowledgements`, `emitter-failures` | A [negative-outcome counter](#negative-acknowledgements) of the scenario's source or its emitter rose |

A customer whose row was lost shows as a changed record too. On an image with the defect, the moves
that complete lose rows, and others are refused because a save replaced the copy before it was fetched.
How the eight moves divide differs from run to run, so the red run expects only `forgotten-rows`.

**On an image with the defect.** In three runs on images without the repair, the orders of 11 to 25
customers left with the name `forgotten`, and one to three of the eight moves were refused. The holder
refuses a move when the taker has saved a new row in the meantime and no longer has the copy that the
holder came to fetch. Both effects depend on when a save comes, so the numbers differ from run to run.

`moved-rows/` holds the nodes each part ran on, the link's evidence, the change's answer, the looks at
the partitions in `looks.ndjson`, the drain's answer and its record in `drain.json`, the settlement
observations, the accepted, expected and delivered ledgers and the counter evidence. `just
test-chaos-moved-rows` checks the option rules, the order generator, where the graph is placed, how
the partitions are read, the drains that count as exercised and the verdict without Docker.

### Interrupted Copy

```bash
just chaos run interrupted-copy --image nervix:al2023
just chaos run interrupted-copy --image <image of the base revision> \
  --expect-failure payments-forgotten,copy-abandoned
```

This is the chaos reproduction of [State Replication: Ask again for a copy or a moved branch's state
when the connection breaks on the way](https://app.clickup.com/t/1k5v1m79atb). A second node, the
replica, keeps a copy of what a deduplicator remembers, and takes over when the deduplicator's node
is lost. When the link between the two broke while the copy was on its way, the replica logged one
warning and waited for the owner's next offer. An owner offers what changed, so without new input no
offer came. Both nodes were connected again within seconds, and the replica still had nothing when
the owner was lost later on.

**The graph.** `fixtures/interrupted-copy.plexus` runs in its own domain, `chaos_interrupted`. An
acknowledged Kafka source feeds a deduplicator that drops repeated payments, and an emitter delivers
the others. Nothing in the domain has branches. The deduplicator remembers each payment by a key of
8,192 bytes, so 4,000 payments make a state of at least 32,768,000 bytes, about thirty times what a
node accepts ahead of a reader. The source, the relay it fills and the emitter run on the cluster's
leader throughout. The deduplicator runs on one of the followers, the owner, together with the relay
it fills, and a placement rule keeps these two together. One state replica is configured.

**The cuts.** At first only the owner takes new units, so the deduplicator has no replica:

1. The deduplicator sees all 4,000 payments. No payment comes in from here on until the owner is
   lost.
2. The owner's egress toward the other follower is delayed by 700 ms, which stretches a copy to about
   half a minute. Then `UNCORDON NODE` lets that follower take new units. Graph nodes that have to run
   together get a replica as soon as a node can take one, so it becomes the replica and starts to copy
   what the deduplicator remembers.
3. Once 262,144 bytes of a copy have arrived, the replica's egress toward the owner drops everything
   for 15 seconds. The nodes run with the 15-second unavailability timeout, so each gives a
   connection up after at most 11.25 silent seconds. The next copies that start are cut the same
   way, up to four in all, and the run goes on as soon as no copy starts within a minute.
4. The delay heals, and both nodes report each other connected. The run waits up to a minute for a
   whole copy.
5. SIGKILL takes the owner, and the replica takes the deduplicator over. Every payment is sent a
   second time, and 200 new ones with them. Then the owner starts again.

The leader reaches both followers throughout, so neither leaves the cluster while the link between
them is cut, and nothing moves. The run cuts more than one copy because an offer that arrives while a
copy is on its way makes the replica copy once more after it. A single cut could leave a replica
that gives up with a whole copy.

**The verdict.** Every cut must have ended a connection that carried a part of a copy, and no copy
may have arrived whole while the run cut them. A run without that did not exercise the transfer and
fails as an observation failure. The verdict (`verify-interrupted-copy.jq`) is strict:

| Symptom | When |
| --- | --- |
| `copy-abandoned` | Both nodes were connected again, and the replica still received no whole copy. The verdict names the cuts and the bytes that arrived after the last one |
| `payments-forgotten` | A payment's second one passed, so the replica took over without it. The verdict counts these payments and names up to twenty |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The first payment of a number, the new ones included, did not pass exactly once with its content, or a payment the source did not accept passed |
| `negative-acknowledgements`, `emitter-failures` | A [negative-outcome counter](#negative-acknowledgements) of the scenario's source or its emitter rose |

**On the base revision.** On a developer worker, the run against the image of the base revision cut
two copies: the first one, and the one that an offer still waiting for the replica made it start. Of
each, about 5 MB of the 32 MB had arrived. No third copy started, and no byte came within a minute
after both nodes were connected again. After the loss the deduplicator started from nothing, and all
4,000 payments passed a second time.

`interrupted-copy/` holds the nodes' parts, one record per cut in `cuts.ndjson` with the metrics it
was read from in `cut-N/`, what arrived after the last cut in `copy.json`, the deduplicator's
description and the cluster's status at each step, the evidence of the loss in `loss/`, the accepted
and delivered ledgers, the counter evidence and the faults' evidence. `just
test-chaos-interrupted-copy` checks the option rules, the record generator, the nodes' parts, what is
read from the status and the metrics, the cuts that count and the verdict without Docker.

### Stale Claim

```bash
just chaos run stale-claim --image nervix:al2023
just chaos run stale-claim --image <image of the base revision> \
  --expect-failure payments-forgotten
```

This is the chaos reproduction of the stale-install defect found in [Partition moves: Fetch a moved
branch's state from the server its old partition moved to](https://app.clickup.com/t/1k5v1m79bpm).
When a partition claim's checkpoint fetch is still in flight while a forced takeover moves the
claimant's own partition to another server and the old claimant returns as a replica of that
partition, the old claim task finished after its unit had already left and replaced the newer
replica copy with the older fetched snapshot.

**The graph.** `fixtures/stale-claim.plexus` runs in its own domain, `chaos_stale_claim`. An
acknowledged Kafka source feeds a partitioned deduplicator (`PARTITIONS 4`, later grown to `8`)
that remembers each payment of branch `beta` by an 8,192-byte key, so 6,000 payments build a state
of at least 48 MiB. Under four partitions `beta` lies in partition 1 (on the holder follower), and
under eight in partition 5 (initially on the claimant follower, with its one state replica on the
leader). The source, the emitter, partition 5's relays and the baseline relay run on the leader.

**The steps.**

1. Partition 1 on the holder sees 6,000 payments for `beta`. `SYNC DURABLE TO OWNER` saves them.
2. The holder is cordoned, `ALTER PARAMETRIZER` grows partitions from 4 to 8, and partition 5 is
   placed on the claimant with its replica on the leader.
3. The holder's egress toward the claimant is delayed by 1.2 s, and one trigger payment starts
   the claimant's fetch of `beta` from the holder. Once at least 256 KiB has arrived while the copy
   is still in flight, traffic between the leader and the claimant is dropped both ways.
4. After the 15-second unavailability timeout, the leader takes over partition 5, claims `beta` from
   the holder at full speed, and processes 200 new payments. The regular snapshot saves them while
   the claimant stays isolated. A domain-wide `SYNC` also waits for the older branch lists that are
   still unsettled during this fault.
5. The link between the leader and the claimant heals while the holder's delay stays in place.
   The claimant returns as partition 5's replica and copies the leader's newer state. Then the delay
   heals so any still-open stale fetch completes.
6. SIGKILL takes the leader, the claimant promotes partition 5 from its replica copy, and the 200
   takeover payments are sent a second time alongside 50 fresh ones.

**The verdict.** `verify-stale-claim.jq` is strict:

| Symptom | When |
| --- | --- |
| `payments-forgotten` | A takeover payment passed a second time after the leader died, because the stale claim overwrote the claimant's newer replica copy |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The first payment of each number did not pass exactly once with its content, or an unaccepted payment passed |
| `negative-acknowledgements`, `emitter-failures` | A [negative-outcome counter](#negative-acknowledgements) of the scenario's source or emitter rose |

`stale-claim/` holds the nodes' parts, transfer metrics in `transfers.json`, cluster status and
parametrizer descriptions at each step, the loss evidence in `loss/`, the accepted and delivered
ledgers, negative-outcome snapshots and `verdict.json`. `just test-chaos-stale-claim` checks the
option rules, the record generator, the nodes' parts, partition placement parsing and the verdict
without Docker.

### Interrupted Takeover

```bash
just chaos run interrupted-takeover --image nervix:al2023
just chaos run interrupted-takeover --image <image of the base revision> \
  --expect-failure payments-forgotten,takeover-reset
```

This is the four-node chaos reproduction of [State Replication: Ask a server again for its copy when
the connection breaks while a lost server's work is taken over](https://app.clickup.com/t/1k5v1m79bpk).
When an owner is lost and a taking-over server without a local copy fetches the newest copy from a
surviving replica, cutting the connection mid-transfer used to abandon that copy and reset the state
to empty (`state_recovery=reset`, `deduplicator:missing_checkpoint`), letting every repeated payment
pass a second time even though the surviving replica still held the full copy.

**The topology and graph.** Four nodes run through `compose.four-node.yaml` (and
`compose.diagnostic.four-node.yaml` for diagnostic images) so three survivors keep a three-of-four
Raft quorum and intact cluster membership across both the owner's loss and the link cut:

- `relaying` is the leader; it runs the Kafka source, source relay and emitter and reaches every
  surviving node throughout.
- `owner` runs `takeover_dedup` (from `fixtures/interrupted-takeover.plexus` in domain
  `chaos_takeover`) and its colocated relay `takeover_unique`, remembering each of 4,000 payments by
  an 8,192-byte key (~32 MiB total).
- `replica` receives the full ~32 MiB copy cleanly before any fault, and `SYNC DURABLE TO 1 REPLICAS`
  confirms it is stored. The run then cordons the replica so failover uses its copy without
  promoting it.
- `destination` stays cordoned until `replica` holds the full copy, holds no local copy, and is the
  only uncordoned survivor when `owner` dies, so forced recovery must transfer the copy from
  `replica` to `destination`.

**The cut.** After installing `OWNERSHIP_FORCED_RECOVERY_BUDGET = 90s` across all four nodes and
replicating the full ~32 MiB copy to `replica`:

1. `replica` is cordoned, `destination` is uncordoned, and `replica`'s egress toward `destination`
   is delayed by 700 ms so the takeover copy takes roughly half a minute.
2. SIGKILL kills `owner`. Once `destination` has received at least 262,144 bytes of the forced
   recovery copy, `destination`'s egress toward `replica` drops 100% of packets for 15 seconds
   (exceeding the 11.25-second silence timeout under the 15-second unavailability timeout) until the
   bulk connection closes.
3. Both faults heal, `destination` completes the takeover, and all 4,000 payments are sent again
   alongside 200 new payments. Then `owner` restarts and the four-node cluster settles.

**The verdict.** The cut must have ended a bulk connection while part of the takeover copy was in
flight and before the full state arrived; otherwise the run fails as an observation failure. The
verdict (`verify-interrupted-takeover.jq`) is strict:

| Symptom | When |
| --- | --- |
| `takeover-reset` | `SHOW CLUSTER STATUS` reported `state_recovery=reset` for `takeover_dedup` after `destination` took over |
| `payments-forgotten` | A repeated payment passed a second time; the verdict counts them and names up to twenty |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The first payment of each number (including the 200 new ones) did not pass exactly once with its content, or an unaccepted payment passed |
| `negative-acknowledgements`, `emitter-failures` | A [negative-outcome counter](#negative-acknowledgements) of `takeover_reader` or `takeover_writer` rose |

`just test-chaos-interrupted-takeover` checks the four-node option rules, record generator, role
selection, budget installation parser, status parser, cut exercise rules and strict verdict without
Docker.

### Long Catalog

```bash
just chaos run long-catalog --image nervix:al2023
just chaos run long-catalog --image <image of the base revision> \
  --expect-failure branches-forgotten
```

This is the chaos reproduction of [State Replication: Copy every branch of a quiet graph node to a
new replica, however many there are — today it stops after 64 pages of the owner's
list](https://app.clickup.com/t/1k5v1m79at8). A new replica that joined a quiet, branch-keyed graph
node read at most `--state-replica-catch-up-pages-per-pass` pages of the owner's branch catalog and
stopped to wait for the owner's next offer. Without new input, no offer came, so every branch past
that page limit stayed missing on the replica.

**The graph.** `fixtures/long-catalog.plexus` runs in its own domain, `chaos_long_catalog`, with
`SNAPSHOT INTERVAL 1h` and `REPLICAS 1`. An acknowledged Kafka source feeds a parametrized
deduplicator that drops repeated payments per customer, and an emitter delivers the others. Each
customer's branch key is padded to 4,096 bytes with `rpad(message.branch_name, 4096, '.')`, so 15
branches fill a 2 MiB catalog page and 64 customers span five pages. `compose.long-catalog.yaml`
sets `--state-replica-catch-up-pages-per-pass 1` and `--runtime-branch-expiration-scan 1h` on all
three nodes.

**The losses.** Before the graph is installed, one follower (`replacement`) is cordoned so the
deduplicator starts on the other two nodes (`owner` and `initial_replica`), while the source and
emitter stay on the leader:

1. One payment for each of the 64 customers arrives and passes once. `SYNC DURABLE TO OWNER` saves
   the catalog before the replacement replica has to catch up. No further input arrives until
   after the owner is lost.
2. SIGKILL takes `initial_replica`. While it is down, `initial_replica` is cordoned and
   `replacement` is uncordoned so `replacement` becomes the new replica of the quiet deduplicator.
3. Once `replacement` is assigned as the replica, `initial_replica` starts again (staying cordoned
   so the cluster keeps quorum through the next loss without moving the replica back) and the run
   waits for `replacement` to finish copying.
4. SIGKILL takes `owner`. `replacement` takes the deduplicator over, and all 64 payments are sent a
   second time alongside 8 new customers (`customer-0065`..`customer-0072`). Then `owner` starts
   again and `initial_replica` is uncordoned.

**The verdict.** The verdict (`verify-long-catalog.jq`) is strict:

| Symptom | When |
| --- | --- |
| `branches-forgotten` | A customer's repeated payment passed after `replacement` took over, so `replacement` lacked that branch's state. The verdict counts these customers and names up to twenty |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The first payment of a customer, the 8 new ones included, did not pass exactly once with its content, or an unaccepted payment passed |
| `negative-acknowledgements`, `emitter-failures` | A [negative-outcome counter](#negative-acknowledgements) of the scenario's source or its emitter rose |

**On the base revision.** On a developer worker, the run against the image of the base revision
reproduced `branches-forgotten (34)`: `replacement` copied pages 1 and 2 (30 branches) across its
initial round and the owner's join offer, stopped without reading pages 3 through 5, and let
`customer-0031` through `customer-0064` pass a second time after `owner` was lost.

`long-catalog/` holds the nodes' parts, the deduplicator's description and the cluster's status at
each step, the evidence of both losses in `loss-replica/` and `loss-owner/`, the accepted and
delivered ledgers, the counter evidence and the faults' evidence. `just test-chaos-long-catalog`
checks the option rules, the record generator, the nodes' parts, placement and rejoin parsing, and
the verdict without Docker.

### Traded Keys

```bash
just chaos run traded-keys --image nervix:al2023
just chaos run traded-keys --image nervix:al2023 --nodes 1
just chaos run traded-keys --image <image of the base revision> \
    --expect-failure records-stalled,change-not-ended,missing-records,window-results
```

This is the chaos reproduction of [Branch Ownership
14](https://app.clickup.com/t/1k5v1m793x5): a change of a partition count that never finished. When
two partitions take keys over from each other, each asks the other to release a key. Each kept hold
of its own branches while it waited for that answer, and needed them to answer the other. So both
waited for good, no later record of their keys arrived, and the change stayed open.

**The graph.** `fixtures/traded-keys.plexus` runs in its own domain, `chaos_traded`. A Kafka source
that acknowledges and one that does not each feed one relay, parametrized by customer with
`PARTITIONS 4`. A window pairs each customer's readings two at a time. One emitter delivers every
reading with `PARTITION FROM BRANCH` to a topic of six partitions, so a delivered reading shows which
partition its key lay in, and another emitter delivers the pairs.

**The customers.** A declared count places a key by its seed, in partition `seed mod n` of `n`. Each
source has 192 customers, sixteen for each remainder modulo 12, so its keys take every way there is
between four and six partitions:

| Keys of one source | From four to six partitions |
| ---: | --- |
| 64 | Stay where they are, sixteen in each partition |
| 32 | Partitions 0 and 2 take sixteen over from each other |
| 32 | Partitions 1 and 3 take sixteen over from each other |
| 64 | Move to partition 4 or 5, 32 to each |

**Two ways to move.** A key moves when its new partition takes it over, and there are two reasons to
do so. A record of the key arrives and waits for it. Or the partition looks for the keys that nobody
asked it for, which it does 30 seconds after the change reached it, together with every other
partition. Each change makes keys move in both ways. A quarter of the customers are early ones and
send their next reading right after the change. The late ones wait until 40 seconds after it. So for a
moment all partitions take over many keys at once, 24 in each direction between two that trade.

**The sequence.** The readings a step sends must arrive within 90 seconds, together with the pairs
they complete.

1. Every customer sends reading 0, which opens its window.
2. `ALTER PARAMETRIZER by_traded_key SET PARTITIONS 6`. The early customers send reading 1, which
   completes their windows, and the late ones follow after 40 seconds. Within 60 seconds of the last
   arrival the change must have ended: `DESCRIBE PARAMETRIZER` names no previous partitions any more.
3. Every customer sends reading 2, which opens its next window. The count goes back to four, reading 3
   completes the windows in the same two parts, and the second change must end too.

A change whose readings did not arrive, or that did not end, is the last one. Ten seconds later the
run reads its ledgers.

**The verdict.** Before its first change every key must lie in the partition the generator names. A
run without that trades other keys than it is about and fails as an observation failure. The verdict
(`verify-traded-keys.jq`) is strict:

| Symptom | When |
| --- | --- |
| `records-stalled` | The readings after a change did not arrive within their bound, with the pairs they complete |
| `change-not-ended` | A change still had previous partitions after its readings had their time to arrive |
| `misplaced-records` | A reading left a partition other than the one its key lies in under the count in force |
| `window-results` | A pair is missing, repeated or wrong. Each pair begins before a change and ends after it, so a window whose row did not follow its key shows here |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records`, `negative-acknowledgements`, `emitter-failures` | The [strict verdict](#the-strict-verdict) over every reading both sources accepted |

**On the base revision.** The change to six partitions brings the early customers' readings through
and then stands still. Thirty seconds after it, every partition begins to look for the keys that
nobody asked it for. Partitions 0 and 2 then wait for each other for good, and so do 1 and 3, while 4
and 5 wait for them. A partition that waits places no record, so no late reading arrives, not even
from a customer whose partition never changes. The change stays open, and nearly all of the 192 late
keys that have to move still lie in their former partition. The run ends there, with all four
symptoms the red run expects, and the change back to four is never made. Every run on a developer
worker went this way.

`traded-keys/` holds the record of each change in `steps.ndjson`, what the parametrizer reported
after it, the settle observations, the accepted and delivered readings with the partition each one
left, the expected and observed pairs, and the counter evidence. `just test-chaos-traded-keys` checks
the option rules, the record generator, the expected pairs, the end of a change and the verdict
without Docker.

### New Keys

```bash
just chaos run new-keys --image nervix:al2023
just chaos run new-keys --image <image of the base revision> \
    --expect-failure records-stalled,missing-records
```

This is the other chaos reproduction of [Branch Ownership
14](https://app.clickup.com/t/1k5v1m793x5): a customer who could never begin. When a change of a
partition count had ended, a partition that stayed on its node went on as if it were still running.
It asked for every new customer in the partition where the previous count placed that key. Once that
one ran on another node, it knew of no change and refused. The source kept the reading and asked
again for good.

**The run.** The graph, the sources and the customers are those of [traded keys](#traded-keys), on
three nodes and with twelve partitions in the topic of the readings. The early customers are known
before the change. The late ones send nothing until the run needs customers whom no partition knows.

1. The early customers send reading 0. `ALTER PARAMETRIZER by_traded_key SET PARTITIONS 12` follows,
   and they send reading 1. Four divides twelve, so a key stays where it is or moves to a partition
   that only the larger count has, and no two partitions take keys over from each other. The change
   must end within 120 seconds.
2. `DRAIN NODE` empties the node that runs most of the first four partitions, which start on the
   other nodes. A partition on another node stays where it is, even if it took its keys over from one
   that moved. `new-keys/drain.json` names those partitions. A drain that leaves none is an
   observation failure, because the run would show nothing.
3. The early customers send readings 2 and 3, which show that the moved partitions work.
4. The late customers send readings 4 and 5, the first ones they send. Of each source, twelve of them
   lie in every partition.

The readings a step sends must arrive within 90 seconds, together with the pairs they complete. The
first step that fails is the last one. The run uncordons the drained node before its verdict.

**The verdict.** It is the strict verdict of traded keys. `records-stalled` also names the step whose
readings did not arrive, so a failed run tells new customers from known ones.

**On the base revision.** The change ends, and every reading of the early customers arrives, before
the drain and after it. Then the new customers wait: in every run on a developer worker, 9 of their
288 first readings arrived within the bound. Many of the others belong to customers whom their
partition would take. A source places one key after another, so the first refused key holds back
every reading behind it. No pair is wrong, because none of these customers came to send a second
reading.

`new-keys/` holds the record of each step in `steps.ndjson`, where the units ran before and after the
drain, and the same ledgers and counter evidence as a traded-keys run. `just test-chaos-new-keys`
checks the option rules, the partitions the late customers lie in, how the drain is read, the order
of the steps and the verdict without Docker.

### Late Switch

```bash
just chaos run late-switch --image nervix:al2023
just chaos run late-switch --image <image of the base revision> \
    --expect-failure branches-forgotten
```

This is the chaos reproduction of [Branch Ownership 32](https://app.clickup.com/t/1k5v1m79cyn): a
server that switches to a new partition count after the partition owner has already switched.

**The run.** On a three-node cluster, `by_late_customer` (4 partitions) is placed on the leader
(`node-1`), `late_payments`, `late_dedup`, and `late_unique` on `late` (`node-2`), and the Kafka
emitter `late_out` on `fast` (`node-3`). With `NODE_UNAVAILABILITY_TIMEOUT` at 60 s and
`ENTITY_GATE_DEADLINE` at 16 s:

1. A warmup payment is held at `broker -> fast` (`loss 100%`) so `ALTER PARAMETRIZER
   by_late_customer SET PARTITIONS 8` engages the 16 s entity hold on all three nodes at 0 ms delay
   and waits for `late_out`'s drain.
2. Once `late` enters the hold, 7 s `netem` delay is installed on `leader -> late` (keeping `fast ->
   late` un-delayed), the broker fault heals right away (4 s into the hold), and `late-switch-load`
   begins posting new customers to `late`'s HTTP endpoint.
3. `leader` and `fast` commit and switch to 8 partitions well before the 16 s deadline, while the
   committed revision needs two 7 s trips to reach `late`; `late`'s 16 s hold expires first, so new
   customers hit `late` while `late` still runs epoch 1 and `leader` already runs epoch 2.
4. Once `late` switches and the first wave settles, `late-switch-repeat` posts every accepted
   customer a second time with the same sequence.

**The verdict.** Every first-wave accepted customer must appear exactly once on `chaos_late_output`
(no `missing-records`), and every repeated payment must be dropped by `late_dedup` (no
`branches-forgotten`).

**On the base revision.** `late` places customers arriving during the late-switch window against
`leader`'s epoch-1 owners while `leader` and `fast` already run epoch 2: customers whose keys stay
in partitions 0–3 emit once and are then forgotten when `late` switches (`branches-forgotten`), and
customers whose keys move to partitions 4–7 are rejected by `fast`'s epoch-2 emitter
(`missing-records`) and also forgotten on repeat.

`late-switch/` holds `holds-1.ndjson`, `change-1.txt`, `posts.ndjson`, `repeat-posts.ndjson`,
`delivered.ndjson`, `delivery.json`, and `verdict.json`. `just test-chaos-late-switch` checks the
option rules, generator, and verdict without Docker.

### Failed Swap

```bash
just chaos run failed-swap --image nervix:al2023
just chaos run failed-swap --image <image of the base revision> \
    --expect-failure window-results
```

This is the chaos reproduction of [Branch Ownership 33](https://app.clickup.com/t/1k5v1m79cz1): a
moving branch whose claimant server fails a later step of its partition-count swap, rolls back, and
retries.

**The run.** On a three-node cluster, `by_swap_customer` starts with 4 partitions on `claimant`
(`node-3`) together with the `DETACHED` Kafka emitter `swap_out`, and grows to 8 partitions with
partitions 4–7 placed on `holder` (`node-2`). After reading 1 (`amount: 100`) opens 3-message
windows on `holder` for four moving branches (`xi`, `beta`, `lambda`, `kappa`),
`NODE_UNAVAILABILITY_TIMEOUT` is set to 60 s, `ENTITY_GATE_DEADLINE` to 20 s, `DOMAIN_DRAIN_TIMEOUT`
to 10 s, and `RUNTIME_STATE_SNAPSHOT_INTERVAL` to 1 s:

1. A warmup summary (`eta`, partition 0 on `claimant`) is held at `broker -> claimant` (`loss 100%`)
   so `ALTER PARAMETRIZER by_swap_customer SET PARTITIONS 4` engages the 20 s entity hold on all
   three nodes at 0 ms delay.
2. Once `claimant` enters the hold, an 11 s `netem` delay is installed on `leader -> claimant` and
   the broker link heals 3 s into the hold, so `eta` finishes, the entity gate completes, and
   `leader` + `holder` commit and install epoch 3 while the commit is still delayed toward
   `claimant`. `broker -> claimant` is immediately blocked again.
3. `claimant`'s 20 s entity hold expires before epoch 3 arrives. A second local summary (`gamma`,
   partition 1 on `claimant`) stalls `swap_out` against the blocked broker link, and `leader ->
   claimant` heals so epoch 3 reaches `claimant`. `claimant` enters its swap, installs epoch-3
   partitions first, and then blocks for `DOMAIN_DRAIN_TIMEOUT` (10 s) trying to stop `swap_out`
   before failing and rolling back.
4. Once `claimant` logs the failed swap on `swap_out`, `broker -> claimant` heals, `claimant`
   retries and commits epoch 3, and readings 2 (`amount: 20`) and 3 (`amount: 3`) are posted for all
   four moving branches.

**The verdict.** Every moving branch (`xi`, `beta`, `lambda`, `kappa`) must emit exactly one window
summary `{count: 3, total: 123}` alongside staying `eta` (`{count: 3, total: 3}`) and `gamma`
(`{count: 3, total: 30}`), the transition must retire cleanly (`partitions: 4`, no previous
partitions), and `swap_http` must record zero negative outcomes.

**On the base revision.** During `claimant`'s 10 s `stop_swapped_emitter` stall, its prematurely
live epoch-3 partition maintenance ticks after 1 s, claims the moving branches from `holder`, and
has `holder` forget them; when `swap_out` fails its stop, `claimant` rolls back to epoch 2 and
drops those branches, so on retry no partition names them and their open windows are deleted
(`window-results`).

`failed-swap/` holds `window-wave1.txt`, `claimant-swap-fail.log`, `delivered.ndjson`,
`describe-final.txt`, and `verdict.json`. `just test-chaos-failed-swap` checks the option rules and
verdict without Docker.

### Grown Topic

```bash
just chaos run grown-topic --image nervix:al2023
just chaos run grown-topic --image nervix:al2023 --nodes 1
just chaos run grown-topic --image <image of the base revision> \
    --expect-failure forgotten-orders,forgotten-rows,unexpected-records
```

This is the chaos reproduction of [Branch Ownership
24](https://app.clickup.com/t/1k5v1m79ah9): customers whom Nervix forgot after a Kafka topic got more
partitions. Their older orders were still on the way from the former partition while newer ones
already came from the new one, and whichever partition lost a customer threw away what the other one
had yet to collect.

**The graph.** `fixtures/grown-topic.plexus` runs in its own domain, `chaos_grown`. A Kafka source
whose offsets belong to the domain runs an instance for each partition of its topic, and feeds a
parametrizer with `PARTITIONS INHERITED`. Nervix remembers two things of a customer. A deduplicator
remembers every order for an hour and drops one that comes again. A materialized relay keeps a row,
which names the order that wrote it last, and every delivered order carries the name it found there.
An emitter with an instance per partition delivers with `PARTITION FROM BRANCH` to a topic of eight
partitions, so a delivered order shows which partition its customer lay in.

In front of the deduplicator, a junction collects each customer's orders with a long `FLUSH EACH` and
a small `MAX BATCH SIZE`. A short order therefore waits there, and a long one fills the batch and
leaves at once. That is how an order overtakes one that Nervix read before it. The source reads in
`MODE NO ACK`, because one that waits for acknowledgements reads no further order of a partition
while an earlier one waits in the junction.

**The customers.** There are 64, sixteen in each of the four partitions the topic starts with. When
the topic has eight, a customer of partition `p` belongs to partition `p + 4`. Half of the customers
of every partition send their newer order first, and the other half their older one.

**The sequence.** Each round has one order from every customer.

1. Round 0 is the first order of every customer, in the former partitions. It writes the customer's
   row.
2. The topic gets eight partitions. The run waits until `DESCRIBE PARAMETRIZER` shows them.
3. Round 1 is a short order. A customer who sends the newer one first writes it to the new partition,
   which takes the customer over. The others write theirs to the former partition, which keeps them.
   The run waits until `DESCRIBE PARAMETRIZER` shows that every customer has been placed. Their orders
   wait in the junction then. No partition of the deduplicator or of the rows may have taken anything
   over by that time.
4. Round 2 is a long order in the customer's other partition, which begins the customer there anew. It
   passes the waiting one and is delivered. It writes a row as well.
5. Round 3 is the first order once more, in the partition of round 1. Round 4 is a new order behind
   it. Round 1 leaves the junction with them. The orders of the rounds 1 and 4 have to find the row
   that round 0 wrote.

The orders of a step must arrive within 90 seconds. The change of the partition count must end within
four minutes after that.

**What closes the window.** Once per branch expiration scan, a partition offers the customers it holds
for another partition to that one. What it remembers of them moves then, whether their orders came or
not. `compose.grown-topic.yaml` sets the scan to a minute, and round 2 must arrive before the first
one. A run that took longer, or in which a memory moved before round 2, proves nothing and fails as an
observation failure.

**The verdict** (`verify-grown-topic.jq`) is strict:

| Symptom | When |
| --- | --- |
| `forgotten-orders` | An order of round 3 passed the deduplicator. The verdict counts these customers by the order that came first, `newer` or `older` |
| `forgotten-rows` | An order of round 1 or 4 did not find the row of round 0. The verdict counts these customers the same way, and `without_row` says how many of them had no row at all. The others got the row of round 2 from their other partition |
| `records-stalled` | The orders of a step did not arrive within their bound |
| `change-not-ended` | The parametrizer still had previous partitions at the end |
| `misplaced-records` | An order left another partition than the one it was read from |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records`, `negative-acknowledgements`, `emitter-failures` | The [strict verdict](#the-strict-verdict) over the orders of the rounds 0, 1, 2 and 4. An order of round 3 is unexpected |

**On the base revision.** Every one of the 64 customers loses something, and what it loses depends on
the order that came first:

- *The newer one.* The deduplicator accepts the first order a second time, and the later orders find
  the row of round 2.
- *The older one.* The deduplicator still drops the first order. Its branch in the former partition
  went away without its stored checkpoint, and the same customer opens that one again. The later
  orders find the row of round 2 all the same.

No order gets lost, and the change of the partition count ends. A red run therefore reports
`forgotten-orders` for the 32 customers of the first kind, `forgotten-rows` for all 64, and 32
`unexpected-records`.

`grown-topic/` holds the record of each step in `steps.ndjson`, what the parametrizer reported before
round 2 in `waiting.txt` and at the end in `ended.txt`, how long the window took in `window.json`, the
accepted and delivered orders with their partitions, and the counter evidence. `just
test-chaos-grown-topic` checks the option rules, the record generator, the placed bursts, the
descriptions and the verdict without Docker.

### Grown Topic Timers

```bash
just chaos run grown-topic-timers --image nervix:al2023
just chaos run grown-topic-timers --image nervix:al2023 --nodes 1
just chaos run grown-topic-timers --image <image of the base revision> \
    --expect-failure lost-window-totals
```

This is the chaos reproduction of [Branch Ownership
27](https://app.clickup.com/t/1k5v1m79bcc): a window processor holds open 30-second windows for 64
customers when a Kafka topic grows from 4 to 8 partitions, and a short waiting order moves half of
the customers (`placed_first: "newer"`) to their new partitions before their windows close, with no
further customer orders sent.

**The graph.** `fixtures/grown-topic-timers.plexus` runs in domain `chaos_grown_timers`. It reuses
`compose.grown-topic.yaml` (`NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN=60s`, twice the 30-second window
width), puts a 512-byte junction in front of a 30-second `WINDOW PROCESSOR`, feeds its totals into a
downstream `DEDUPLICATOR`, and emits with `PARTITION FROM BRANCH` to an 8-partition output topic.

**The verdict** (`verify-grown-topic-timers.jq`) is strict: every one of the 64 customers' exact
window totals must arrive once from its expected partition before the 60-second expiration scan
(`lost-window-totals`, `late-window-totals`, `misplaced-records`, `records-stalled`,
`change-not-ended`, plus all strict delivery symptoms), and the partition-count change must end.
`just test-chaos-grown-topic-timers` checks the option rules, generator, and verdict without Docker.

### Twice Grown Topic

```bash
just chaos run twice-grown-topic --image nervix:al2023
just chaos run twice-grown-topic --image nervix:al2023 --nodes 1
just chaos run twice-grown-topic --image <image of the base revision> \
    --expect-failure forgotten-orders,forgotten-rows
```

This is the chaos reproduction of [Branch Ownership
34](https://app.clickup.com/t/1k5v1m79d51): customers whom Nervix forgot after a Kafka topic grew
twice in quick succession (4 -> 8 -> 16 partitions) so each customer's records spanned three
partitions. A second partition took over each customer's branch while its short order waited in a
junction, and a third partition began a fresh branch whose long order overtook it and stole or
deleted the first partition's held state before the second partition fetched it.

**The graph and customers.** Reuses `fixtures/grown-topic.plexus` and `compose.grown-topic.yaml`
with 64 customers (`p1 = c % 4`, `p2 = p1 + 4`, `p3 = p1 + 8`):

1. Round 0 writes every customer's first order in `p1` (4 partitions), creating deduplicator state
   and a materialized row.
2. The topic grows to 8 partitions and then to 16 partitions; the run waits for
   `DESCRIBE PARAMETRIZER` to follow each growth.
3. Round 1 writes a short order in `p2`, which takes over each customer's branch at the parametrizer
   while waiting in the junction (no deduplicator or relay claim has run yet).
4. Round 2 writes a long order in `p3`, which begins a fresh branch, overtakes round 1 before the
   first 60-second expiration scan, and writes a row in `p3`.
5. Round 3 repeats round 0's order in `p2` (which the deduplicator must drop) and round 4 sends a
   new order in `p2` that flushes round 1; both rounds 1 and 4 must observe round 0's row. Round 5
   writes a new row in `p2` so the transition retires cleanly.

**The verdict** (`verify-twice-grown-topic.jq`) reports `forgotten-orders`, `forgotten-rows` (with
`without_row`), `records-stalled`, `change-not-ended`, `misplaced-records`, and the strict delivery
symptoms. On the base revision (`49bdaa044e`), all 64 customers report `forgotten-orders`,
`forgotten-rows` (seeing round 2's row instead of round 0's), and 64 `unexpected-records`.

`twice-grown-topic/` holds `steps.ndjson`, `grown-1.txt`, `grown-2.txt`, `waiting.txt`, `ended.txt`,
`window.json`, the accepted and delivered orders, and the counter evidence. `just
test-chaos-twice-grown-topic` checks the option rules, record generator, parametrizer descriptions,
and verdict without Docker.

### Grown Timers

```bash
just chaos run grown-timers --image nervix:al2023
just chaos run grown-timers --image nervix:al2023 --nodes 1
just chaos run grown-timers --image <image of the base revision> \
    --expect-failure forgotten-orders,unexpected-records
```

This is the chaos reproduction of [Branch Ownership
25](https://app.clickup.com/t/1k5v1m79bca): customers whom Nervix forgot after a Kafka topic grew
because their old partition still sent a result on its own timer before any new order arrived.

**The graph.** `fixtures/grown-timers.plexus` runs in its own domain, `chaos_grown_timers`. A Kafka
source whose offsets belong to the domain runs an instance for each partition of its topic and feeds
a parametrizer with `PARTITIONS INHERITED`. Each order passes a first deduplicator (remembering
orders for an hour), opens a 40-second tumbling window per customer, and is enriched from a
materialized relay (`timer_totals`) before leaving through an emitter with `PARTITION FROM BRANCH`
to an eight-partition topic. When a customer's window closes on its own timer, its total passes a
second deduplicator and updates the customer's row in `timer_totals`.

**The customers.** There are 64 customers, sixteen in each of the four initial partitions (0–3).
After the topic grows to eight partitions, half of the customers in each partition (32 moving
customers) send their subsequent orders to partition `p + 4`, while the other 32 stay in partition
`p`.

**The sequence.**

1. Round 0 sends order 0 for all 64 customers to partitions 0–3. Each customer passes the first
   deduplicator and opens a 40-second window.
2. The topic grows from four to eight partitions. The run waits until `DESCRIBE PARAMETRIZER` shows
   eight partitions and an active transition (`previous partitions`). No new orders are sent yet.
3. The 40-second windows close on their own timers in partitions 0–3, sending 64 window totals
   through the second deduplicator and writing each customer's row in `timer_totals`.
4. Round 1 sends a repeated order 0 and a new order 2 for each customer: to partition `p + 4` for
   the 32 moving customers, and to partition `p` for the 32 staying customers. Every repeated order 0
   must be dropped by the first deduplicator, and every order 2 must find the customer's window-total
   row and leave from its current partition.
5. The run waits until `DESCRIBE PARAMETRIZER` shows that the partition transition has ended.

**The verdict** (`verify-grown-timers.jq`) is strict:

| Symptom | When |
| --- | --- |
| `forgotten-orders` | A repeated order 0 in round 1 passed the first deduplicator (counted for moving and staying customers) |
| `forgotten-rows` | An order 2 in round 1 did not observe the customer's window-total row written when the window closed |
| `records-stalled` | Orders or window totals did not arrive within their bound |
| `change-not-ended` | The parametrizer still reported previous partitions at the end |
| `misplaced-records` | A delivered order left a different partition than the one it was read from |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records`, `negative-acknowledgements`, `emitter-failures` | The [strict verdict](#the-strict-verdict) over round 0 and round 1's order 2 (repeated order 0 is unexpected) |

**On the base revision.** When the 40-second windows close in partitions 0–3 after the topic grows,
the downstream activity report carries the pre-growth epoch but still confirms every customer in
its old partition and drops it from the holdings catalog. When the 32 moving customers then send a
repeated order 0 and order 2 in partitions 4–7, the new partition starts a fresh lifetime from
nothing and lets all 32 repeated order 0s through (`forgotten-orders` for all 32 moving customers
and 32 `unexpected-records`).

`grown-timers/` holds the step log in `steps.ndjson`, the parametrizer descriptions in `grown.txt`
and `ended.txt`, the accepted and delivered orders with their partitions, and the counter evidence.
`just test-chaos-grown-timers` checks the option rules, the record generator, and the verdict
without Docker.

### Restarted Partition

```bash
just chaos run restarted-partition --image nervix:al2023
just chaos run restarted-partition --image nervix:al2023 --nodes 1
just chaos run restarted-partition --image <image of the base revision> \
    --expect-failure forgotten-orders
```

This is the chaos reproduction of [Branch Ownership
28](https://app.clickup.com/t/1k5v1m79bd1): after a Kafka topic grows and customers move to their new
partitions, restarting the servers while quiet anchor customers keep the partition transition open
must not make the new partitions publish settled customers as pending again or let older orders in
the former partitions take those customers back.

**The graph and sequence.** The scenario reuses `fixtures/grown-topic.plexus` in domain
`chaos_restarted_partition` (with round 5 also updating `grown_rows` so the quiet anchors retire the
transition). Round 0 places 64 customers and 4 quiet anchors in partitions 0..3. The Kafka topic
grows to 8 partitions, and round 1 moves all 64 customers into partitions 4..7 while the 4 anchors
stay quiet. Every node then performs a graceful rolling restart. After the restart, `DESCRIBE
PARAMETRIZER` checks that partitions 4..7 still report `held=0`, round 2 sends older orders for all
64 customers to former partitions 0..3, round 3 repeats order 0 in partitions 4..7 (must be dropped),
round 4 sends a new order in partitions 4..7 (must see the round 0 row), and round 5 moves the 4
anchors so the transition retires.

**The verdict** (`verify-restarted-partition.jq`) is strict: zero `forgotten-orders`, zero
`forgotten-rows`, zero `held-after-restart`, zero `records-stalled`, zero `change-not-ended`, zero
`misplaced-records`, and a clean [strict verdict](#the-strict-verdict) over all expected orders.

`restarted-partition/` holds the step record (`steps.ndjson`), `DESCRIBE PARAMETRIZER` snapshots
(`grown.txt`, `before-restart.txt`, `after-restart.txt`, `ended.txt`), per-node restart logs, and
the delivery and verdict evidence. `scripts/chaos/tests/restarted-partition-self-test.sh` checks the
option rules, generator, description predicates, and verdict without Docker.

### Reset Moving Keys

```bash
just chaos run reset-moving-keys --image nervix:al2023
just chaos run reset-moving-keys --image nervix:al2023 --nodes 1
just chaos run reset-moving-keys --image <image of the base revision> \
    --expect-failure kept-state,lost-state,records-stalled,missing-records
```

This is the chaos reproduction of [Branch Ownership
21](https://app.clickup.com/t/1k5v1m797fq): a reset of a WASM processor's state that reported success
and missed the customers who were on their way to another partition at that moment. Some went on from
their old state. Others began again, and what the guest did for them after the reset was thrown away.
Records that waited in front of the processor were refused, so a source without acknowledgements lost
them.

**The graph.** `fixtures/reset-moving-keys.plexus` runs in its own domain, `chaos_reset`. A Kafka
source that acknowledges and one that does not each feed one relay, parametrized by customer with
`PARTITIONS 4`. The stateful scenario's `branch-counter` guest counts the readings of every customer
and hands each one on with its count. A third source sends greetings of the same customers through a
relay of their own, past the guest. The customers are those of [traded keys](#traded-keys), 192 for
each source, so a change between four and six partitions moves two of three.

**A round.** Every customer has sent one reading before the first round. The readings and greetings a
step sends must arrive within two minutes.

1. `ALTER PARAMETRIZER by_counter_key SET PARTITIONS` changes the count to six, or back to four.
2. Every customer sends a greeting. The first record of a moved customer waits for two partitions: the
   parametrizer's new one takes the customer over, one after another, and then the counter's. The
   greetings settle the first half, so in the next step the counter's partitions are the ones that are
   behind.
3. Every customer sends a reading, all of them at once, and `DELETE WASM PROCESSOR reading_counter
   STATE counters` runs at about the same moment. The producers and the CLI are up before either
   begins: the bursts are [held](#burst-loads) until the CLI is about to start.
4. Every customer sends one more reading, and the change must end within 60 seconds.

A round whose reset failed, whose readings did not all arrive or whose change did not end is the last
one.

**Meeting the customers on their way.** How long the partitions need for their new customers depends
on the host. So each round looks at the customers it moved. If all their readings were counted before
the reset, the next reset begins 300 ms earlier, and if none was, 300 ms later. The resets end after
three that came while customers moved, or after six rounds. A run in which no reset did shows nothing
and fails as an observation failure.

**Customers who come back.** Rounds without a reset follow. The count changes to six, to four and to
six again, without a change to the count that is already in force, and every customer sends one reading
after each change. Partitions 4 and 5 exist only under the larger count, and each change to six adds
them anew. So a third of the customers go to a partition that is younger than the one they leave, come
back to an older one and go to a younger one again. What they count on the way has to go along.

**The verdict** (`judge-reset-rounds.jq`, `verify-reset-moving-keys.jq`) is strict. In every round with
a reset the count of every customer begins again at one exactly once, with the reading of step 3 or of
step 4, and otherwise goes up by one. In a round without a reset it only goes up by one:

| Symptom | When |
| --- | --- |
| `kept-state` | A customer's count did not begin again, although a reading sent after the reset was counted, or it fell back to an older count |
| `lost-state` | A customer's count began again, and later did so once more or fell back, so what was counted after the reset is gone. Or it did one of the two in a round without a reset |
| `reset-failed` | A reset did not report success |
| `records-stalled` | The readings of a round were not all counted within their bound |
| `change-not-ended` | A change still had previous partitions after its readings had arrived |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records`, `negative-acknowledgements`, `emitter-failures` | The [strict verdict](#the-strict-verdict) over every reading and greeting the three sources accepted |

**Without the fix.** The first reset that meets customers on their way breaks its round, on one node
and on three. A few customers go on from their old count, more of them lose what was counted after the
reset, and the source without acknowledgements loses readings.

An image whose resets are right, but which keeps the state of a customer who came back in [the history
of the younger partition](./data-plane-concurrency.md#checkpoint-replication), stores nothing of what
that customer counts afterwards. The last round ends with `lost-state` for these customers. The rounds
with a reset show it only by chance: a customer has to come back after one reset and leave again
before the next.

`reset-moving-keys/` holds the record of each round in `rounds.ndjson`, every customer's counts around
its reset in `judged-rounds.json`, what the reset and the parametrizer reported, the accepted and
delivered records, and the counter evidence. `just test-chaos-reset-moving-keys` checks the option
rules, the records, the timing of a round, the judge and the verdict without Docker.

### Backup Moving Keys

```bash
just chaos run backup-moving-keys --image nervix:al2023
just chaos run backup-moving-keys --image <image of the base revision> \
    --expect-failure forgotten-orders,forgotten-rows,forgotten-rows-only
```

This is the chaos reproduction of [Branch Ownership
20](https://app.clickup.com/t/1k5v1m7974u): a backup that forgot customers. It was made while the
partitions of a parametrizer took keys over from each other. Each node copies its state in its own
time. One node copied before it took a customer over, and the node the customer came from copied
after it had dropped the customer. So no copy held the customer, and a domain restored from the
backup began the customer anew.

**The graph.** `fixtures/backup-moving-keys.plexus` runs in its own domain, `chaos_moving`. One Kafka
source, whose offsets belong to the domain, feeds the orders of 1,536 customers into relays
parametrized by customer with `PARTITIONS 4`. Nervix remembers two things. The first order of every
customer is the customer's row in a materialized relay. Every order of the 256 watched customers is
in a deduplicator. Only some are watched because a backup keeps two sections for each branch of a
deduplicator, and the list of what one node holds for a backup has to fit into one bounded answer.

**How the copies come apart.** A partition looks for the keys it has to take over once per branch
scan and takes them one after another. The controller makes three things certain:

- Node 1 scans every 5 seconds and the other nodes every 20, so the partitions of node 1 begin alone.
- The link from node 1 to node 3 is slow, so its partitions need long for their keys.
- The rows all lie on node 1 at first, and the partitions that the change adds lie on node 3, because
  the other two nodes are cordoned until the backup ended. So hundreds of rows have yet to cross the
  slow link when the backup begins.

The backup begins between the first scan of node 1 and the first scan of the others. A node whose
copy waited until its partitions had taken all their keys over would copy long after node 3, and
node 3 would take customers from it in between.

**The sequence.**

1. Every customer sends its first order.
2. `ALTER PARAMETRIZER by_moving_key SET PARTITIONS 6`. As soon as a partition of node 1 took a key
   over, the backup begins, with a pause and a time of 180 seconds. The link heals when the backup
   ended, or 30 seconds after it began.
3. The watched customers send their first order once more. The deduplicator must drop it.
4. Every customer sends another order. It must leave with the name of the customer's first one, read
   from the customer's row.
5. The change must end within 120 seconds of the last arrival, and the domain stops.
6. The backup is restored as `chaos_moving_copy` with `--resume`. The copy reads the orders of
   steps 3 and 4 itself, from where the pause cut, and must answer them exactly as the domain did.

A run whose partitions lie or begin otherwise than this needs fails as an observation failure, and so
does one whose archive already holds keys in the partitions the change adds.

**The verdict** (`verify-backup-moving-keys.jq`) is strict, for the domain and for its copy:

| Symptom | When |
| --- | --- |
| `forgotten-orders` | A watched customer's repeated order passed the deduplicator |
| `forgotten-rows` | A customer's last order left without the name of the first one |
| `forgotten-rows-only` | Both were remembered of a watched customer except the row, so rows go missing on their own |
| `records-stalled` | The orders of steps 3 and 4 did not arrive within 180 seconds |
| `change-not-ended` | The change still had previous partitions after its time |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records`, `negative-acknowledgements`, `emitter-failures` | The [strict verdict](#the-strict-verdict) over every order the source accepted |

**On the base revision.** Node 1 copies its state 30 seconds after the others, because the copy waits
until its partitions have taken all their keys over, and the domain stays paused for as long. In that
time node 3 takes customers and rows from it. In the recorded run the copy delivered the repeated
orders of 59 of the 256 watched customers and had lost the rows of 556 of the 1,536. The row alone
was missing for 38 watched customers, whose repeated order was dropped. The restore reported no
warning, and the original domain stayed correct.

`backup-moving-keys/` holds what the parametrizer reported at the backup, after it and at the end of
the change, the proof that the link was slow, the archive with its description and both reports in
`backup/`, the accepted, delivered and expected orders of each domain, and the counter evidence.
`just test-chaos-backup-moving-keys` checks the option rules, the generator, the expected orders and
the verdict without Docker.

### Paused Endpoint

```bash
just chaos run paused-endpoint --image nervix:al2023
just chaos run paused-endpoint --image nervix:al2023 --nodes 1
just chaos run paused-endpoint --image <image of the base revision> --nodes 3 \
    --expect-failure refused-unavailable
```

This is the chaos reproduction of [Graceful Lifecycle: Keep every HTTP record while a statement
pauses its domain](https://app.clickup.com/t/1k5v1m78y5u): an HTTP endpoint whose ingestor keeps
its records during a pause must not notice that a statement pauses its domain. Every record it
answers with 202 must arrive exactly once, and no sender may hear 404 for an endpoint that exists or
503 while the pause buffer has room.

**The graph.** `fixtures/paused-endpoint.plexus` runs in its own domain, `chaos_paused`. An `HTTP
ENDPOINT` ingestor in `MODE NO ACK` with `ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE` sends
each post into a relay parametrized by branch, with two partitions, and an emitter delivers every
record to `chaos_paused_output`. Endpoint ingestors serve on every node.

**The client.** `endpoint-client.py posts` runs in the pinned Python image. Four workers each post
at most one record every 20 ms through every node's HTTP listener in turn, two of them on the branch
`alpha` and two on `beta`; on a developer worker they posted about 200 records a second. A record is
posted once and never again, whatever its answer, so the answer is the endpoint's verdict on it.
Every post is one line of the client's ledger, with its node, its status, its retry delay and its
times, or the error that ended it. The pause buffer never fills: a second of posts is about 200
records of about 110 bytes each, some 22 KB of its 1 MiB.

**The sequence.**

1. The graph is installed and `START` follows. The client starts, and within 60 seconds the endpoint
   must take 100 posts, at least one through every node.
2. Thirty statements follow, one at a time through the packaged CLI, with a second of running
   domain between them: `ALTER PARAMETRIZER chaos_paused_branch SET MAX BRANCHES`, alternately 1025
   and 1024. Each must answer `quiesce level: DOMAIN_PAUSE`: the change pauses the domain while its
   execution is rebuilt around the new shares, and the rebuild stops the endpoint's ingestor on
   every node and starts it again once the domain resumes. The posts go on throughout.
3. Three seconds after the last answer the client stops. Within 180 seconds, the output must stand
   still for three observations five seconds apart once it holds as many records as the endpoint
   took, or for six while it holds fewer.
4. Every node's log since the scenario began is kept, and the stops and starts of the endpoint's
   ingestor in it are counted.

A run judges nothing unless it exercised the pause: every statement that succeeded answered
`DOMAIN_PAUSE`, a post was in motion during every statement, and a node logged a stop of the
endpoint's ingestor. A run without them fails as an injection failure.

**The verdict.** `verify-paused-endpoint.jq` judges every answer in the client's ledger, every
statement, and the [strict verdict](#the-strict-verdict) of the output over the records the endpoint
took with 202:

| Symptom | When |
| --- | --- |
| `refused-not-found` | A post was answered 404, although the endpoint exists throughout |
| `refused-unavailable` | A post was answered 503, although the pause buffer had room |
| `unanswered-posts` | A post ended without an answer |
| `unexpected-answers` | A post was answered with any other status |
| `statement-refused` | A statement that pauses the domain failed |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | A record taken with 202 did not arrive exactly once with its content, or a record the endpoint did not take arrived |

A post that ended without an answer may or may not have been taken, so the strict verdict leaves its
record out; its own symptom judges it.

**On the base revision.** The rebuild stops the endpoint's ingestor, which leaves the route without
an intake, so a post is answered 503. It then withdraws the domain's routes until the rebuilt
execution publishes them again, so a post is answered 404. The routes then return without an intake,
and posts are answered 503 until the ingestor starts once the domain resumes. Installing the paused
domain also stops its clock before the ingestor's quiesce engages, so a post the ingestor let in just
before the pause can be answered 202 and lost: its node logs `failed to dispatch endpoint message`
with `domain 'chaos_paused' is paused`. On a developer worker, three runs against the image of the
base revision answered 37, 5 and 51 posts with 503 and 3, 7 and 4 posts with 404, and two of them
each lost one record they had answered 202. Only the 503 appears often enough in every run to be
expected, so the red run expects `refused-unavailable`; the other symptoms join it when they appear.

**Evidence.** `paused-endpoint/` keeps the ledger of posts, each statement's answer and
`statements.ndjson`, and the answers by status in `answers.json`, which counts apart the posts made
and refused while a statement ran. It also keeps the restarts of the ingestor, the settle
observations, the node logs, the accepted and delivered ledgers, `delivery.json` and `verdict.json`.
`results/paused-endpoint-progress.json` summarizes them. `just test-chaos-paused-endpoint` checks the
option rules, the record generator, the statement, the client's posts mode against a stub endpoint,
the answers by status, when a run exercised the pause, the count of restarts and the verdict, without
Docker.

### Relay Holds

```bash
just chaos run relay-holds --image nervix:al2023
just chaos run relay-holds --image <image of the base revision> \
    --expect-failure missing-records,error-events
```

This is the chaos reproduction of [Relay Capacity 02](https://app.clickup.com/t/86bd1z226). While a
planned operation holds or moves a full relay, the batches that wait for room in it have to go on
waiting, and all of them have to arrive once the operation is over. No source may hear that a batch
failed.

**The graph.** `fixtures/relay-holds.plexus` runs in its own domain, `chaos_holds`. Two Kafka
sources feed the relay `chaos_holds_incoming` on sixteen interleaved branches, two in each of its
eight partitions: one source waits for acknowledgements and reads up to 256 records together, the
other runs in `MODE NO ACK`. A deduplicator reads the relay, and a slow emitter publishes what it
lets through, one record at a time. A second emitter publishes what it reads from the relay itself,
so a record its source sent twice shows there twice, while the deduplicator drops the second one.
Each partition of the relay has room for one batch, and the run closes an ingest group at sixteen
rows, so every batch holds one record. A burst soon fills everything behind the relay, and the rest
of it waits in front.

**The nodes.** The leader runs both sources, both emitters and the deduplicator's output relay for
the whole run, so no step waits for an election and their counters compare across all of it. A
second node starts with the busy relay and keeps the one replica of the deduplicator's state. It is
the node the run drains and stops. The third node runs the deduplicator, so everything the
deduplicator reads comes from another node.

**The steps.** A first burst of 32 records from each source creates the branches. Every other burst
holds 600 records from each source, produced at the same time, and takes the slow emitter more than
ten seconds. A step performs its operation while its burst is on the way. It ends once both sources
have confirmed everything and both outputs hold every record or, where a record is lost, stand
still:

1. **`relocate`.** `RELOCATE` takes the relay to the leader, beside its sources. After another
   burst, a second `RELOCATE` takes it back to where it came from.
2. **`drain`.** `DRAIN NODE` of the relay's node moves the relay's partitions one after another.
3. **`maintenance`.** The relay moves to the leader. After two bursts the drained node stops
   gracefully. When the cluster has noticed, it places the replica of the deduplicator's state on
   the leader, which changes the schedule of the deduplicator's node while records are on their way
   there. Further bursts keep the relay full until that has happened. The node then starts again,
   and `UNCORDON NODE` follows.
4. **`alter`.** `ALTER DEDUPLICATOR` gives the deduplicator another key, which pauses the relay.

**The verdict.** Each output gets its own [strict verdict](#the-strict-verdict) over the records
both sources accepted. The negative-outcome counters of the sources and the emitters join it, and so
do the error-event observers on the two nodes that never stop. `verify-relay-holds.jq` makes one
verdict of both. What a refused batch leads to depends on its source:

| Symptom | What a refused batch does |
| --- | --- |
| `missing-records` | The source without acknowledgements never learns of it, and the record is lost |
| `negative-acknowledgements` | The other source is told that its record failed |
| `duplicate-records` | That source then sends everything it had read together again. Whatever the second emitter had already published of it arrives twice |
| `error-events` | Its node reports the failure |

For each step the verdict also lists the records it lost and repeated, by source, how often each
node logged each kind of refusal, and for each operation the records that were on their way when it
was requested: those produced before and published after. These lists explain a failure and change
no verdict. An operation that met no record on its way proves nothing, so a run without a symptom
then fails as an injection failure.

**On the base revision.** Three of the four steps refuse batches, each in its own way:

| Step | Counted as | What is refused |
| --- | --- | --- |
| `relocate` | `owner_moved` | Batches that wait on the relay's own node when `RELOCATE` takes the relay away from it |
| `drain` | `delivery_evicted` | Batches from another node that wait at the relay's owner when the first partition moves, on every partition that stays |
| `drain` | `channel_retired` | Batches that wait on their source's node for their turn behind one of those |
| `maintenance` | `routed_delivery` | Batches the relay has handed on to the deduplicator's node while that node takes over the new placement of the replica |

A move of the relay to the node of its sources and the alteration lost nothing there. They stay in
the scenario because they hold the same full relay. The verdict also counts batches that the relay's
own task still held when a change ended it, as `owner_fan_out`. No run has shown one.

Every operation that refuses batches meets some of the source without acknowledgements, so each red
run expects `missing-records` and `error-events`. The other source has no more than one read on the
way. Where its records stand when an operation begins differs from run to run, and so does the step
that refuses them. `duplicate-records` joins `negative-acknowledgements` only when part of that read
has already been published. The verdict names both when they appear.

**Evidence.** `relay-holds/` keeps the node each part ran on, the partition of every candidate
branch, each operation's answer and times in `operations.ndjson`, the node logs of every step, the
settle observations, `steps.ndjson`, the times of the slow output, the transcripts of the observers,
the strict verdict of each output and `verdict.json`. `results/relay-holds-progress.json` summarizes
them. `just test-chaos-relay-holds` checks the option rules, the burst generator, the choice of
branches, when a burst has settled, when an operation met records on their way, the counted refusals
and the verdict, without Docker.

### Hostname Handover

```bash
just chaos run hostname-handover --image nervix:al2023
just chaos run hostname-handover --image <image of the base revision> \
    --expect-failure mixed-routes,hostname-gap,released-routes-kept
```

This is the chaos reproduction of [Raft Admission 02: Publish a hostname's complete set of routes
together when domains change](https://app.clickup.com/t/1k5v1m78qnw). Two hostnames pass from one
domain to another while a node is cut off from the cluster, so that node learns of each release and
its claim at once. Until it switches it must serve every path of the former owner, from then on every
path of the next one, and never a mix or nothing in between. A node that installs the release on its
own must show the hostname gone.

**The graphs.** Four domains each install `fixtures/hostname-handover.plexus` with their own
hostnames, path, node and output topic. A hostname belongs to one domain, so a next owner installs
its graph only once the former owner released the hostname:

| Hostname | Given up by | Taken over by |
| --- | --- | --- |
| `chaos-shop.example` | `chaos_handover_orders` | `chaos_handover_billing`, whose name sorts first |
| `chaos-depot.example` | `chaos_handover_catalog` | `chaos_handover_parcels`, whose name sorts last |

Each hostname has an alias. The former owner serves `/shared` and `/given`, the next owner `/shared`
and `/claimed`, each path through an `HTTP ENDPOINT` ingestor in `MODE ACK` with `ON QUIESCE REJECT`,
so an answer of 200 says the record reached the domain's Kafka topic. A domain-wide node rule keeps
the relay and the emitter of each former owner on the follower that will be cut off, and those of
each next owner on the leader, so the isolation moves no work.

**The clients.** `endpoint-client.py routes` runs in the pinned Python image, once for the node that
will be cut off and once for the two others. A record names the node, the hostname and the path it is
posted to, and is posted once and never again, whatever its answer. Every post is one line of the
client's ledger, with its route, its status and its times. 24 workers ask the held node on eight
routes, so each route is asked by three of them, and 16 workers ask the other nodes, one to a route.
A worker posts at most one record every 100 ms.

**The sequence.**

1. The two former owners install their graphs and `START` follows in each, and the two next owners
   are created without a graph. The first client starts, and within 90 seconds every route of the
   held node must have answered ten times as the former owner's set does: 200 on its own paths, and
   404 on `/claimed`.
2. Peer-side rules isolate the held node. It keeps its clients and the broker, and every packet
   between it and the other nodes is dropped. Its posts go on.
3. Once the leader records the node as lost, each former owner drops its ingestors, endpoints and
   VHOST in one transaction, which finishes without the isolated node. The second client starts, and
   three seconds later each next owner installs its graph and `START` runs in it. The connected nodes
   therefore install the release and the claim one after the other.
   The second client asks nothing earlier, because a request a connected node took for a former owner
   would wait for the relay on the isolated node.
4. Three seconds after the connected nodes serve both next owners, the isolation heals, and the held
   node catches up. Five seconds after it serves both next owners, the clients stop.
5. The cluster settles, the output topics must stand still for three observations five seconds
   apart, and every node's log since the scenario began is kept.

A run judges nothing unless it exercised the switch:

- The held node had applied neither release while it was isolated, and its log shows that its first
  installation after the isolation held both claims. A node that catches up in two steps really
  installs the release on its own.
- Every route was asked within two seconds of the switch on either side of it, and the answers leave
  a window of at most 500 ms for the switch, or a post was refused inside it. A wider window could
  hide a gap no post met.
- Every route of the connected nodes was asked between the release and the claim.

A run that misses one of these fails as an injection failure.

**The verdict.** `verify-hostname-handover.jq` looks for one instant for each hostname that explains
every answer the held node gave: the former owner's set before it, the next owner's after it. A post
under way at that instant may meet either owner, or be refused with 503 because it reached the former
owner as its intake ended; the verdict records how many were. The strict verdict judges the four
output topics over the records answered 200:

| Symptom | When |
| --- | --- |
| `mixed-routes` | The held node answered from a path of the former owner after the switch, or of the next owner before it |
| `hostname-gap` | A post to a path that one of the owners serves was refused, although no switch was under way |
| `released-routes-kept` | A connected node answered anything but 404 on a path of a hostname that no domain held, or on `/given` after the claim |
| `hostname-not-taken-over` | The held node never answered from the next owner |
| `cross-delivery` | A record arrived in the topic of a domain that does not serve its path |
| `unanswered-posts`, `unexpected-answers` | A post ended without an answer, or with a status other than 200, 404 and 503 |
| `statement-refused` | A release or a claim failed |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | A record answered 200 did not arrive exactly once with its content, or a refused record arrived |

A post that ended without an answer may or may not have been taken, so the strict verdict leaves its
record out; its own symptom judges it.

**On the base revision.** The held node installs one domain after the other. The former owners'
ingestors end as their domains are installed, and the next owners' start only once every node has
prepared the revision, so both hostnames refuse every post for about a second. Dropping an endpoint
rebuilds nothing, so its route is never taken off: `/given` answers 503 instead of 404 for as long as
the run asks it, on every node, which is `mixed-routes` on the held node and `released-routes-kept` on
the connected ones.

**Evidence.** `hostname-handover/` keeps the plan and the routes of both clients, both ledgers of
posts, every statement's answer and `statements.ndjson`, the statuses before the releases and after
the claims, `catch-up.json` with the revisions the held node installed, the settle observations, the
node logs, the accepted and delivered ledgers, `delivery.json` and `verdict.json`. For every hostname
the verdict records the window its answers leave for the switch, the instant it judged with, the posts
refused around it and how close to it each route was asked.
`results/hostname-handover-progress.json` summarizes them. `just test-chaos-hostname-handover` checks
the option rules, the graphs, the records, the client's routes mode against a stub endpoint, when a
run counts and the verdict, without Docker.

### Stopped Requests

```bash
just chaos run stopped-requests --image nervix:al2023
just chaos run stopped-requests --image nervix:al2023 --nodes 1
just chaos run stopped-requests --image <image of the base revision> --nodes 3 \
    --expect-failure failed-answers
```

This is the chaos reproduction of [Graceful Lifecycle: Give an HTTP request admitted before a STOP
its real answer](https://app.clickup.com/t/1k5v1m7944f): a domain's `STOP` must wait for every HTTP
request its endpoint has already let in. The sender of such a request must hear what became of its
record, never that processing failed only because the domain stopped.

**The graph.** `fixtures/stopped-requests.plexus` runs in its own domain, `chaos_requests`. An `HTTP
ENDPOINT` ingestor in `MODE ACK` with `ON QUIESCE REJECT` decodes each body with a JAQ program that
counts to a large number and hands the record on unchanged, which takes about two seconds on a
developer worker. The record then goes into a relay parametrized by branch, with two partitions, and
an emitter delivers it to `chaos_requests_output`. The request is answered once Kafka has confirmed
the record, so for most of the time an endpoint has a request in hand, nothing of it has reached the
relay.

**The client.** `endpoint-client.py posts` runs in the pinned Python image. Three workers each post
one record after another and wait for each answer, at most ten records a second while the domain
refuses them. On three nodes each worker posts to a node of its own, so every node has a request in
hand nearly all the time. A record is posted once and never again, so its answer is the endpoint's
verdict on it. Every request is one line of the client's ledger, with its node, its answer and its
times, or the error that ended it.

**The sequence.**

1. The graph is installed and `START` follows. The client starts.
2. Twelve rounds follow. Each waits, for at most 60 seconds, until every node has completed a
   request since the domain started. It then waits until a request has completed within the last
   300 milliseconds, whose worker posts its next one a tenth of a second after the answer, and makes
   a `STOP` through the packaged CLI at once. The domain begins to stop a few tenths of a second
   later, while that next request is being decoded. A `START` follows every `STOP` but the last.
3. The client stops. The domain is stopped as well, so nothing can reach the output any more, and
   the run reads it as it stands.

A run judges nothing unless every `STOP` met a request in hand: one the endpoint let in, posted
before the domain began to stop and answered after that. The answer of a `STOP` names the time the
leader recorded the stop, which is a fraction of a second after the CLI was started, so a request
that ended in between does not count. A run in which a `STOP` met none fails as an injection
failure.

**The verdict.** `verify-stopped-requests.jq` judges every answer in the client's ledger, every
statement, and the [strict verdict](#the-strict-verdict) of the output over the records whose
requests were answered `completed`:

| Symptom | When |
| --- | --- |
| `failed-answers` | A request was answered `processing_failed`, although nothing is wrong with any record |
| `unknown-answers` | A request was answered `outcome_unknown`, although nothing cut it |
| `unanswered-requests` | A request ended without an answer |
| `unexpected-answers` | A request was answered in any other way |
| `statement-refused` | A `STOP` or a `START` failed |
| `stop-reported-cut` | A `STOP` did not answer that every message in motion finished |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The record of a completed request did not arrive exactly once with its content, or the record of a refused or failed request arrived |

A request that arrives while its domain is stopping or stopped is refused, with 404 or with 503 and
`not_admitted`, which is no symptom. Neither is a 503 without a body: that is how a node refuses a
request on a route no ingestor serves yet, such as while a `START` brings the ingestor up. Every
answer to a request the endpoint let in has a body, and the record of a refused one that arrives all
the same is an unexpected record. The record of a request that ended without an answer, or with an
unknown outcome, may or may not have arrived, so the strict verdict leaves it out; its own symptom
judges it.

**On the base revision.** The stop does not count an acknowledged request as work until its rows
reach a relay. While every node decodes one, it finds nothing in motion and ends the domain. Each of
these requests is then answered `processing_failed` with the cause `rejected`, and the `STOP` still
answers that every message in motion finished. On a developer worker, the twelve `STOP`s of a run
against the image of the base revision met 36 such requests, on one node and on three, and every one
was answered so. Every other request the endpoint let in was completed, and its record was delivered
exactly once.

**Evidence.** `stopped-requests/` keeps the ledger of requests, each statement's answer and
`statements.ndjson`, and the answers in `answers.json`, which lists the requests each `STOP` met in
hand. It also keeps the accepted, delivered and judged ledgers, `delivery.json` and `verdict.json`.
`results/stopped-requests-progress.json` summarizes them. `just test-chaos-stopped-requests` checks
the option rules, the record generator, when a round makes its `STOP`, the reading of the answers,
when a run exercised the stop, and the verdict, without Docker.

### Stopped Confirmations

```bash
just chaos run stopped-confirmations --image nervix:al2023
just chaos run stopped-confirmations --image <image of the base revision> \
    --expect-failure unconfirmed-positions,duplicate-records,negative-acknowledgements
```

This is the chaos reproduction of [Graceful stop: Kafka consumer group had no committed offset 10s
after STOP delivered every payload](https://app.clickup.com/t/1k5v1m797b5): a domain's `STOP` must
last until the source has heard that its records were delivered. A source that is stopped before that
never confirms them to its transport, which hands them out again after the next `START`.

**The graph.** `fixtures/stopped-confirmations.plexus` runs in its own domain, `chaos_confirm`. A
Kafka ingestor in `MODE ACK PARALLEL MAX 64` reads `chaos_confirm_input` and commits an offset only
once the record was delivered. One relay hands its records to an emitter with `FLUSH EACH 1h`, so
they rest there until a `STOP` flushes them to `chaos_confirm_output`. The scenario places the
ingestor and the relay on one node and the emitter on another with `RELOCATE`. The cluster's leader
runs nothing of the domain.

**The slow way back.** Everything the emitter's node sends to the source's node arrives 180 ms later,
by the `delay` profile of [Link Degradation](#link-degradation). Every acknowledgement takes that
way. The leader reaches both nodes at full speed, so a stop learns that no node holds a record any
more long before the source has heard the outcome. The run measures the link before the first round
and after the last, and fails as an injection failure when it was not slow at either.

**The sequence.** The domain is installed and never started before the first round. Each of the four
rounds then runs in this order:

1. Twelve records are produced while the domain is stopped.
2. A `START` follows. The round waits until everything the source has not confirmed rests in the
   emitter: the source sent on as many records as its topic holds, and the emitter holds as many as
   the source still waits for. The source's node and the emitter's node each report their own number,
   which also proves that both parts run where the scenario put them.
3. A `STOP` follows. Once it has answered, the round records the end of the topic and the offset the
   consumer group committed. The domain is stopped, so nothing commits any more and the numbers are
   final.

A statement that is refused ends the rounds, and the verdict judges what came before it.

**The verdict.** `verify-stopped-confirmations.jq` judges every statement, the source's position
after every `STOP`, and the [strict verdict](#the-strict-verdict) of the whole run:

| Symptom | When |
| --- | --- |
| `unconfirmed-positions` | A `STOP` answered and the consumer group had not committed its topic to the end |
| `statement-refused` | A `STOP` or a `START` failed |
| `stop-reported-cut` | A `STOP` did not answer that every message in motion finished |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | A record did not arrive exactly once with its content |
| `negative-acknowledgements`, `emitter-failures`, `error-events` | A negative-outcome counter rose, among them the count of positions a source left unconfirmed as it stopped, or an error event was seen |

**On the base revision.** All four `STOP`s of a run answered that every message in motion finished,
0.7 to 1.5 seconds after they were made, and the consumer group had committed nothing after any of
them. Each `START` then read every earlier record again, so the 48 records produced arrived 120
times. A run against an image that waits for its acknowledgements sees none of this.

**Evidence.** `stopped-confirmations/` keeps the node of each part in `nodes.json`, the answers of the
placements and the statements with `statements.ndjson`, what was at rest before each `STOP` in
`rest.ndjson`, the source's position after each in `positions.ndjson`, the link's probes in `link/`,
the accepted and delivered ledgers, `delivery.json` and `verdict.json`.
`results/stopped-confirmations-progress.json` summarizes them. `just
test-chaos-stopped-confirmations` checks the option rules, the record generator, the placement, when a
round's records are at rest, the reading of statements and positions, and the verdict, without
Docker.

### Stopped Retry

```bash
just chaos run stopped-retry --image nervix:al2023
just chaos run stopped-retry --image <image of the base revision> \
    --expect-failure duplicate-records,unconfirmed-stop-delivery
```

This is the chaos reproduction of [Graceful Lifecycle: Tell the source about a record that a retry
delivers while a STOP is ending the domain — today the source can send it again after
START](https://app.clickup.com/t/1k5v1m797q3): once a domain `STOP` begins confirming that nothing is
in motion, a retrying emitter must not begin a new retry attempt during teardown after the source's
node has already closed its ingestor.

**The graph.** `fixtures/stopped-retry.plexus` runs in its own domain, `chaos_stop_retry`. A Kafka
ingestor in `MODE ACK PARALLEL MAX 64` reads `chaos_stop_retry_input` and feeds one relay to an HTTP
emitter targeting the run-owned `retry-destination` service (`retry-destination.py`) with `RETRY
POLICY BACKOFF 100ms MAX 100ms`. The scenario places the ingestor and relay on one follower and the
emitter on the other follower with `RELOCATE`; the leader runs nothing of the domain.

**The delayed teardown window.** A 280 ms one-way netem delay from the leader to the emitter's node
keeps health probes under the 400 ms interconnect probe timeout while delaying the committed
`Stopped` revision to the emitter's node. Once the source's node admits the `Stopped` revision and
closes its Kafka consumer, the scenario flips `retry-destination` from `503` to `204` while `Stopped`
is still in transit to the emitter's node.

**The verdict.** `verify-stopped-retry.jq` judges every statement, each round's retry-`STOP` and
post-`START` positions, and the [strict verdict](#the-strict-verdict):

| Symptom | When |
| --- | --- |
| `unconfirmed-stop-delivery` | A retry-`STOP` delivered a record during teardown or reported nothing cut while the source's committed offset had not reached the round's end |
| `unconfirmed-positions` | After `START` following recovery, the consumer group did not commit to the round's end |
| `statement-refused` | A `STOP` or `START` failed |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | A record did not arrive exactly once with its content |

**Evidence.** `stopped-retry/` keeps `nodes.json`, `statements.ndjson`, `rounds.ndjson`,
`destination-events.ndjson`, `accepted.ndjson`, `delivered.ndjson`, `delivery.json`, and
`verdict.json`. `results/stopped-retry-progress.json` summarizes them. `just test-chaos-stopped-retry`
checks the option rules, generator, placement and retrying checks, statement recording, and verdict
without Docker.

### Iceberg Commit Drop

```bash
just chaos run iceberg-commit-drop --image nervix:al2023
just chaos run iceberg-commit-drop --image nervix:al2023 --nodes 1
just chaos run iceberg-commit-drop --image <image of the base revision> --nodes 3 \
    --expect-failure committed-records-refused
```

This is the chaos reproduction of [Graceful Lifecycle: Settle Iceberg acknowledgements after the
outcome is known when an emitter is dropped](https://app.clickup.com/t/1k5v1m7901n). Once the
Iceberg catalog has applied a commit, its rows belong to the table. Every sender waiting for them
must hear that they arrived, even when `DROP EMITTER` lands while the emitter still removes the
local staging file of that commit.

**The graph.** `fixtures/iceberg-commit-drop.plexus` runs in its own domain, `chaos_iceberg_drop`.
An `HTTP ENDPOINT` ingestor in `MODE ACK` answers each post once its records' graph acknowledgement
completes: 200 once the table holds them, and 503 when anything downstream answered that they
failed. Its relay is parametrized by branch. An Iceberg table emitter in `MODE ACK` stages every
record in a file of its node's temporary directory, and commits what it staged 20 seconds after the
first of it, with `COMMIT EACH 20s`.

**The destination.** The destination runs beside the cluster: a RustFS object store, the bucket the
AWS CLI creates in it and an Iceberg REST catalog. Nervix creates no external entity, so the run
provisions the namespace `chaos_iceberg_drop` and the table `records` in the catalog before it
installs the graph.

**Placement.** On three nodes, `RELOCATE` places the emitter on `node-3` while the posts reach
`node-1`, so the records cross nodes. On one node everything runs on `node-1`.

**The client.** `endpoint-client.py posts` runs in the pinned Python image. It posts all eight
records at once, one worker each, and each record once and never again, so each answer is the
endpoint's verdict on its record. A post waits up to ten minutes for its answer.

**The sequence.**

1. The destination starts within 180 seconds, and the table is provisioned. The graph is installed
   and `START` follows. Within 60 seconds `DESCRIBE EMITTER` names the emitter's owner and reports
   its status `OK`.
2. The client posts the eight records. Within 60 seconds the owner's
   `nervix_emitter_work_messages{state="staged"}` reports all of them staged.
3. The [storage stall](#storage-stalls) freezes the owner's staging filesystem, and the table must
   still be empty.
4. Within 90 seconds the table's current snapshot must hold every record. The catalog has applied
   the commit, whose removal of its staging file now waits in the kernel.
5. `DROP EMITTER` begins at once, and the run waits up to 180 seconds for every post to end.
6. The staging is thawed. The drop must answer within 300 seconds, and every post must end within
   180 seconds of the thaw.

A run judges nothing unless it caught the commit. Every record was staged before the freeze, the
freeze and the thaw were proven, the table was empty once the freeze held and full while it held,
and the drop began while it held. A run that misses any of them fails as an injection failure.

**The verdict.** `verify-iceberg-commit-drop.jq` judges the answer to every post, what the table
holds after the drop and the drop's own answer:

| Symptom | When |
| --- | --- |
| `committed-records-refused` | A post was answered 503 with the outcome `processing_failed`, although the table holds every record |
| `unanswered-posts` | A post ended without an answer, or the client recorded no end for it |
| `unexpected-answers` | A post was answered with any other status or outcome |
| `missing-records`, `duplicate-records` | The table holds fewer or more records than were posted |
| `drop-refused` | `DROP EMITTER` failed |
| `committed-records-discarded` | The drop reported undelivered records the emitter discarded, although the catalog had applied them |

The table's count is the only reading of its records; see [Guarantees And
Limits](#guarantees-and-limits).

**On the base revision.** The emitter answered the acknowledgements of a committed batch only after
it had removed the batch's staging file. The drop ends the emitter's commit at that removal, which
the freeze holds, so the acknowledgements were dropped unanswered. About a second after `DROP
EMITTER`, the endpoint answered every post 503, `{"outcome":"processing_failed","cause":"rejected"}`,
while the table held all eight records and the drop reported that it discarded nothing. On a
developer worker, a run against the image of the base revision on three nodes and one on one node
both refused every post this way, so the red run expects `committed-records-refused`.

**Evidence.** `iceberg-commit-drop/` keeps the following:

- the table's provisioning, the graph's installation and the emitter's description
- the owner's metric scrapes in `staged.ndjson`, and the storage stall's records
- the table's snapshots at the freeze, while the freeze held and after the drop
- the drop's answer in `drop.txt` and `drop.json`
- the ledger of posts and the answers by status in `answers.json`
- `exercise.json` and `verdict.json`

`results/iceberg-commit-drop-progress.json` summarizes them. `just test-chaos-iceberg-commit-drop`
checks the option rules, the record generator, where the emitter is placed, the answers by status,
the drop's answer, when a run caught the commit, the verdict, the catalog client against a stub
catalog and the storage stall's argument rules, without Docker.

### Elasticsearch Rollover

`just chaos run elasticsearch-rollover --image IMAGE --nodes 3` runs Nervix against the pinned
secured Elasticsearch fixture. The fixture creates a standard data stream and grants the Nervix
writer only `create_doc` and `view_index_metadata` on the stream. The same run sends baseline
traffic through Kafka and checks that path with its existing ledger.

The HTTP producer sends each event once and waits for the attached emitter's answer. After the
first successful write, the runner moves the emitter from node 3 to node 1 and rolls over the
stream. The verdict requires an in-flight request during both operations and documents in both
backing indices. It compares the entire input and reply ledger with independent Elasticsearch
readback, including the IDs, contents, nanosecond timestamps and total document count.
`elasticsearch-rollover/verdict.json` records the comparison. The fixture's operator credentials
stay in the run's private directory and are removed during cleanup.

### Snowflake Appends

```bash
just chaos run snowflake-appends --image nervix:al2023
just chaos run snowflake-appends --image nervix:al2023 --nodes 1
```

This scenario qualifies the [Snowflake table emitter](./emitters.md#snowflake) of the packaged
image. Its Snowflake loses, cuts, refuses and delays answers and takes its time over inserts, while
the run moves, alters, stops and restarts the emitters. Every sender waits until its record is in
both tables. It may notice a longer wait, and a refusal while the domain is stopped. It must notice
nothing else, and each table must hold its record once.

**The graph.** `fixtures/snowflake-appends.plexus` runs in its own domain, `chaos_appends`. An
`HTTP ENDPOINT` ingestor in `MODE ACK` answers each post once its record's graph acknowledgement
completes: 200 once both tables hold the record. Its `ON QUIESCE BUFFER` mode answers the requests
that arrive during a pause after the pause, so their senders see only a longer wait. Its relay is
parametrized by branch. Two attached emitters read the relay and append the same records to the
tables `Readings` and `Archive`. They share one `SNOWFLAKE CLIENT`, which starts with
`MAX REQUESTS 1`, so their inserts take turns.

**The destination.** The destination runs beside the cluster. Fakesnow keeps the tables and carries
out every statement. `snowflake-front.py` stands before it, as the HTTPS address the nodes connect
to, with a certificate of the run's own CA. It accepts the run's two access tokens and writes a line
about each request to its log. It passes requests and answers on unchanged, unless the run asks it
for broken answers or slow inserts. It adds one row itself: Fakesnow does not know the parameter
`AUTOCOMMIT`, so the front says that it has the value every account starts with, `true`. Nervix
creates no external entity, so `snowflake-tables.py` creates the database, its schema and both
tables before the graph is installed.

**Placement.** On three nodes, `RELOCATE` places both emitters on `node-3` and the relay on
`node-2`, and the posts reach `node-1` and `node-2`. On one node everything runs on `node-1`.

**The limits.** Before it installs the graph, the run raises `ENTITY_GATE_DEADLINE` and
`DOMAIN_DRAIN_TIMEOUT` to 120 seconds. A move or another change waits until the records in motion
are in both tables. Up to sixteen records are in motion, and each `overdue` insert holds the only
request place for five seconds, so this can take longer than the 30 seconds that both limits have by
default. A change that reaches its limit fails and changes nothing, and the run would report that as
`statement-refused`. A `STOP` waits without a limit.

**The client.** `endpoint-client.py posts` runs in the pinned Python image, with sixteen workers. A
worker posts one record, waits up to ten minutes for the answer, pauses for 50 ms and posts the next
one. No record is posted twice, so each answer is the endpoint's verdict on its record, and a second
row of a record is one that Nervix wrote again.

**The broken answers.** An emitter gets two answers about an insert. The one to its submission names
the statement, and the one to a later status read states how many rows it appended. While the run
asks for it, the front breaks the answers about new inserts in this order, for each table on its
own. It leaves the insert after the second and the one after the fourth break alone, and begins
again after the last one:

| Break | What the emitter sees | What became of the insert |
| --- | --- | --- |
| `lost` | The connection ends without an answer to the submission | It was applied |
| `cut` | The connection ends halfway through the answer that states the rows | It was applied |
| `throttled` | 429 with `Retry-After: 1` to the submission | It never reached the service |
| `unavailable` | A proxy's 503 with a page of HTML to the submission | It never reached the service |
| `pending` | Three status reads that say the insert still runs | It was applied |
| `overdue` | Status reads that say so until the emitter cancels the insert, after its `timeout_ms` of five seconds | It was applied long before the cancellation |

**The sequence.**

1. The service and its front start within 120 seconds each, and the tables are created. The graph is
   installed and `START` follows. Within 60 seconds `DESCRIBE EMITTER` reports both emitters `OK` on
   the intended node.
2. The client starts. Within 60 seconds every node it posts to completes a request. A steady window
   of 20 seconds is measured, with one request place.
3. The front begins to break answers. Within 180 seconds each break has to happen to both tables.
4. The run makes its planned changes, each while an `overdue` insert is open that began at most two
   seconds before. On three nodes both emitters move to `node-1` and back to `node-3`, and the node
   they moved to has to append to both tables within 180 seconds. `ALTER SNOWFLAKE TABLE EMITTER`
   then gives one emitter smaller batches, `ALTER SNOWFLAKE CLIENT` gives the client a second
   request place, and `REBIND RESOURCE` gives it new files with the second access token. Once that
   statement has answered, the front refuses the first token with 401.
5. The front gives every answer whole again. The emitters get 90 seconds to learn how each broken
   insert ended. A second steady window of 20 seconds is measured, with two request places.
6. From now on every insert takes two seconds, as in a busy warehouse: the front says for that long
   that it still runs. Three times the run makes a `STOP` while such an insert runs that began at
   most half a second before, then a `START`, and waits up to 60 seconds until every node the client
   posts to completes requests again.
7. On three nodes the run places both emitters on `node-3` again and stops that node in order, while
   one of its inserts runs. Another node has to append to both tables within 180 seconds. The node
   starts again, and the cluster settles within 180 seconds.
8. The posts end and a last `STOP` follows, so nothing writes any more when the tables are read.

The run deliberately loses no answer during a stop. A stop does not wait for a retry, so an emitter
whose insert loses its answer at that moment cannot learn what became of it. Its sender hears that
the record failed, whether the table holds it or not; see [Lost Snowflake
answers](./emitters.md#lost-snowflake-answers). The inserts are only slow then, so each stop meets
one on the wire and has to wait for it.

A run judges nothing unless it exercised what it is for. Every break happened to both tables. Every
change met an insert with a broken answer. Every `STOP` met an insert on the wire, and the stopped
node met one of its own. An insert is on the wire from its submission until its emitter has read how
many rows it appended. Requests waited at every one of these steps, and the run's own service never
failed. A run that misses any of them fails as an injection failure.

**The verdict.** `verify-snowflake-appends.jq` judges the answer to every post, the rows of both
tables, the front's ledger of requests, every planned step and the search for access tokens:

| Symptom | When |
| --- | --- |
| `statement-refused` | A planned change, a `STOP` or a `START` failed |
| `stop-reported-cut` | A `STOP` did not say that every message in motion finished |
| `node-stop-failed` | The node that was stopped in order ended with another status than 0 |
| `failed-answers`, `unknown-answers` | A post was answered that its record failed, or that nobody knows what became of it |
| `unanswered-requests`, `unexpected-answers` | A post ended without an answer, or with any other status or outcome |
| `refused-outside-stop` | A post was refused although no `STOP` explains it: it was refused before a `STOP` was requested, or it began after its node had completed a post sent since the `START` |
| `missing-rows`, `duplicate-rows`, `changed-rows` | A table does not hold the record of a completed post, holds a record more than once, or holds it with other values |
| `unexpected-rows` | A table holds a record whose post was refused, or one that was never posted |
| `unsettled-writes` | An emitter never learned how one of its inserts ended |
| `request-id-reused` | A request ID was sent with other content, or a second time without `retry=true` |
| `revoked-token-used` | A request came with a token the front no longer accepted |
| `unexpected-statements` | A request was none of the reads and inserts the emitter is documented to send |
| `leaked-tokens` | The log of a node, an answer of the CLI or a metric shows an access token |

**What it measures.** No verdict judges these numbers. `snowflake-appends-measures.jq` writes them
to `measures.json`. For each steady window they are the completed posts and the inserts, how long
each of them took, how often and how long the emitters waited for a request place, and what each
node held in memory. For each planned step they are how long it took and the longest wait of a post
it met.

**The access tokens.** The run makes its CA, the front's key and both tokens in its own
`tls/snowflake/`, and removes that directory when it ends. The tokens are random, and nothing but
this run's front accepts them. `tokens.ndjson` keeps how many lines of each searched source show
one, not the lines themselves.

**Evidence.** `snowflake-appends/` keeps the following:

- the start of the destination, the raised limits, the graph's installation, and the descriptions of
  the emitters and the client
- the front's ledger of requests in `front.ndjson` and its summary in `writes.json`
- the client's ledger of posts in `posts.ndjson` and its summary in `answers.json`
- every planned step in `steps.ndjson`, with the answers of the CLI in `statements/` and the node's
  stop and start in `restart/`
- the rows of each table in `rows-Readings.ndjson` and `rows-Archive.ndjson`, and their comparison
  with the posts in `rows.json`
- the steady windows in `windows.ndjson`, the nodes' metrics at their borders in `samples/`, and
  `measures.json`
- the result of the search for tokens in `tokens.ndjson`
- `exercise.json` and `verdict.json`

`results/snowflake-appends-progress.json` summarizes them. `just test-chaos-snowflake-appends`
checks the option rules, the record generator, the certificates and tokens, the reading of both
ledgers and of the planned steps, when a run exercised what it is for, the measurements, the search
for tokens, the comparison of the tables and the verdict. It also runs the front and the client of
the tables against a stub service. None of this needs Docker.

### BigQuery Renewal

```bash
just chaos run bigquery-renewal --image nervix:al2023
```

This three-node scenario qualifies the [sign-in with a Google service
account](./emitters.md#signing-in-to-bigquery) of the packaged image. Two emitters append to
BigQuery with access that has to be renewed every fifteen seconds. A caller posts readings all the
while and waits until both tables hold each one. It may notice a longer wait, and nothing else.

**The graph.** `fixtures/bigquery-renewal.plexus` runs in its own domain, `chaos_bigquery`. An
`HTTP ENDPOINT` ingestor in `MODE ACK` answers a post with 200 once its reading is in both tables.
Two attached emitters read the relay and append the same readings to `Readings` and `Archive`. They
share one `BIGQUERY CLIENT` with `MAX REQUESTS 4`, which names the service account. Its settings are
the ones a real Google Cloud needs, so the packaged nodes ask for Google's own host names.

**Google's services.** The run's network leads those names to two containers.
`google-identity.py` is the metadata server of every node's machine, told apart by the node's
address, and the IAM service. nginx presents BigQuery's two host names, asks `google-identity.py`
about the token of every request, and passes what it admits on to the local BigQuery service. Every
node trusts the run's authority through its `SSL_CERT_FILE`, as it would trust its machine's store.
The access of the service account lives 240 seconds, and Nervix renews it once less than 225 seconds
are left. The machine's own token lives 330 seconds, and a metadata server gives it out again while
more than 300 are left, so a machine gets a new one about every thirty seconds. Before it installs
the graph, the run creates both tables and opens their default streams.

**The sequence.** Four senders post readings, each waiting for its answer before the next post.
Meanwhile the run

1. waits for four sign-ins of `node-2`, which runs both emitters
2. lets the IAM service answer 503 until it has refused four renewals and `DESCRIBE EMITTER` names
   the unavailable service
3. withdraws the machines' permission to act as the service account until `DESCRIBE EMITTER` says
   that access was refused
4. moves both emitters to `node-3` and waits for two sign-ins there
5. drains `node-3`

After each step, posts have to be answered again within 60 seconds. Then the posts end, the domain
stops, and the run reads both tables from the local service itself.

**The verdict.** `verify-bigquery-renewal.jq` judges the answers, both tables, and the ledgers of
the identity services and of the front:

| Symptom | When |
| --- | --- |
| `failed-answers` | A post was answered with anything but 200, or not at all |
| `missing-rows`, `duplicate-rows`, `changed-rows` | A table does not hold an answered reading, holds it more than once, or holds another value for it |
| `unexpected-rows` | A table holds a reading whose post was not answered with 200 |
| `misdirected-tokens` | A service got a request Google does not document, or a token that is not for it or that another machine was given. The machine's own token may reach only the IAM service, and the account's only BigQuery |
| `refused-tokens` | A request reached BigQuery after its token had ended |
| `overdue-streams` | An append stream stayed open for longer than its token lived |
| `crowded-sign-ins` | A node signed in twice within ten seconds, so its two emitters did not share one renewal |
| `leaked-tokens` | The log of a node, its metrics or an answer of the CLI shows a token |

**The tokens.** Every token holds a random mark that the run makes for itself in `tls/google/`.
`leaks.json` names the files that show it. The run removes that directory and the keys of its
certificates when it ends, and the ledgers number the tokens instead of holding them.

**Evidence.** `bigquery-renewal/` keeps the answers of the CLI, the posts in `posts.ndjson`, the
ledgers in `identity.ndjson` and `requests.ndjson`, both tables in `rows-Readings.ndjson` and
`rows-Archive.ndjson`, the nodes' metrics, `leaks.json` and `verdict.json`.
`just test-chaos-bigquery-renewal` checks the scenario's parts without a container.

### Full Staging

```bash
just chaos run full-staging --image nervix:al2023
just chaos run full-staging --image nervix:al2023 --nodes 1
just chaos run full-staging --image <image of the base revision> --nodes 3 \
    --expect-failure rows-lost,lookups-lost
```

This is the chaos reproduction of [Primitives: Decide whether the snapshot staging quota,
interconnect request subquotas, a peer's incoming queue and the client producer budget wait or
refuse when full](https://app.clickup.com/t/86bd5y0r2). A node writes a large file it is about to
save or to send, such as the rows one partition of a materialized relay holds, into its snapshot
staging area first. When the area had no room for another file, the node gave up the save, the read
or the move that needed it, although the room comes back once other files are gone.

**The deployment.** `compose.full-staging.yaml` gives every node a staging area of 6 MiB. Each file
takes at least 1 MiB of it, so it holds six files. The state snapshot interval is one second, and
there is no state replica.

**The graph.** `fixtures/full-staging.plexus` runs in its own domain, `chaos_staging`. A
materialized relay keeps the newest row of each of 32 branches, under a parametrizer with eight
partitions. An acknowledged Kafka source feeds it. A junction reads lookups from a second source,
which has no acknowledgements, and answers each with the event id of the row the relay holds for
the lookup's branch.

**Placement.** On three nodes, `RELOCATE` places every partition of the relay on `node-2` and the
junction on `node-1`, so each lookup reads its row from another node. On one node everything runs on
`node-1`.

**The sequence.**

1. Every branch gets a row, which the source must confirm within 120 seconds, and then a lookup.
   The run waits up to 60 seconds for the answers. A step whose lookups stay unanswered is recorded,
   and the run goes on.
2. The run holds for five seconds, in which every partition saves its rows several times.
3. Every branch gets a newer row and then another lookup, with the same waits.
4. The node that owns the relay [stops in order](#process-faults) and starts again five seconds
   later. On three nodes, its units have moved to the other two.
5. One branch gets a newer row, and every branch gets a lookup.

**The verdict.** No node fails and nothing is cut off, so a full staging area may only hold work
back. `full-staging-expected.jq` derives from the accepted records what must be there at the end,
and `verify-ledger.sh` compares every field of it, once for the relay and once for the answers. The
relay must hold exactly the newest accepted row of every branch, read with `SHOW RELAY …
MATERIALIZED STATE`. The output must hold exactly one answer for every accepted lookup, with the
newest row its branch had when the lookup was sent. The verdict (`verify-full-staging.jq`) names
these symptoms:

| Symptom | When |
| --- | --- |
| `rows-lost` | Accepted rows the relay should hold and does not, with their event ids |
| `lookups-lost` | Accepted lookups that were never answered, with their event ids |
| `relay-rows`, `lookup-answers` | The rows or the answers differ from the expected ones in any way: missing, changed, repeated or unexpected |

**On the base revision.** A save wrote each piece of a partition's rows as a file of its own and
then copied them all into another, so a partition with rows needed the whole area at once. The area
also kept the last saved copy of each partition, so it never had that much room. The node logged
every refused save and went on, and at its stop it gave up the last ones. On three nodes, a lookup
needed such a copy to read its row and was refused with it, and the stop reported that it could not
move the relay. On a developer worker, a run against the image of the base revision on three nodes
and one on one node both lost the newest row of every branch that got none after the restart, 31 of
32. On three nodes, all 96 lookups went unanswered, and on one node the 31 that asked for a lost
row.

**Evidence.** `full-staging/` keeps the accepted rows and lookups, the expected and observed rows and
answers with the comparison of each, `settle.ndjson` and `unanswered.ndjson` with what each step
waited for, the relay's description before and after each step, the evidence of the restart in
`restart/`, and `verdict.json`. `just test-chaos-full-staging` checks the option rules, the record
generator, the placement, the reader of the relay's rows, the expected rows and answers and the
verdict, without Docker.

### Paused Subscriber

```bash
just chaos run paused-subscriber --image nervix:al2023
just chaos run paused-subscriber --image <image of the base revision> \
  --expect-failure missing-records
```

This is a chaos reproduction for [Graceful Lifecycle: Find why a rebuilt domain did not deliver one
branch's row](https://app.clickup.com/t/1k5v1m796cd). A client that follows a relay through a node
of the cluster must receive every row of the relay for as long as that node belongs to the cluster.
A node that is silent for a few seconds, as a busy or frozen server is, still belongs to it: what is
sent to it waits until the node answers, or until it has been silent for
`NODE_UNAVAILABILITY_TIMEOUT` and the cluster finds it unavailable.

**The graph.** `fixtures/paused-subscriber.plexus` runs in its own domain, `chaos_subscribed`: a Kafka
reader, the unparametrized relay `subscribed_records`, and an emitter that delivers every record of
the relay to `chaos_subscribed_output`. The run cordons the last follower before it creates the
domain, so none of the graph runs there, and `DESCRIBE` confirms that before and after the pause.

**The client.** `follow-relay.sh` runs the packaged CLI's `subscribe ... --blocking` through the
cordoned follower, in a container of the image, and stamps every line it prints. The subscription is
opened once and never again, because a relay's rows are not replayed: what the client printed is
everything it received.

**The sequence.**

1. The client's subscription opens, and `subscribed-load` sends one numbered record every 200 ms.
2. Once the client has received 25 rows, Pumba pauses the follower for ten seconds. The cluster's
   node unavailability timeout is 30 seconds, so the follower stays a member throughout. Gossip
   judges a node by its silence alone, so a few seconds into the pause the relay's owner logs
   `cluster node left`, and `cluster node joined` once it hears the follower again.
3. The load goes on until the source has taken another 50 records, and then stops. The emitter's
   topic and the client's rows must each reach the source's count within 90 seconds. Five more
   seconds pass for a late repetition.

A run judges nothing unless it exercised the silence: the owner's log must show the follower leave
gossip inside the pause that Docker recorded, and the source must have taken at least five records
between that moment and the end of the pause. A run without them fails as an injection failure. One
whose client reports that it dropped lines before it printed them fails as an observation failure.

**The verdict.** `verify-paused-subscriber.jq` joins two [strict verdicts](#the-strict-verdict) over
the source's records, one of the rows the client received and one of the records the emitter
delivered, and names these symptoms:

| Symptom | When |
| --- | --- |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | The client did not receive a record exactly once with its content, or received a row the source did not take |
| `subscription-notices` | The client was told of a gap in its subscription, or the subscription ended |
| `emitter-missing-records`, `emitter-duplicate-records`, `emitter-changed-records`, `emitter-unexpected-records` | The emitter did not deliver a record exactly once, so the graph itself failed and not only the way to the client |

The paused follower may also run part of the baseline graph. The pause ends well before the cluster
would give the follower up, so the baseline path keeps its strict ledger too.

**On the base revision.** The relay's owner sent a relay's rows only to the nodes gossip called live at
that moment. On a developer worker gossip gave the follower up 2.8 seconds into the pause. The owner
had held the pause's first record back for the follower until then. It gave that delivery up and
sent every later record of the pause to the emitter alone, until gossip heard the follower again
a third of a second after the pause. The client never received those 52 records, no notice told it, and no
node logged a loss. The emitter delivered all 144 records of the run.

**Evidence.** `paused-subscriber/` keeps the client's stamped transcript in `subscriber.log`, its rows
and notices, the accepted and emitted ledgers, the placement before and after the pause, the pause's
Docker evidence in `pause/`, the owner's log since the pause, the strict verdicts and
`verdict.json`. `exercise.json` sets the pause, the moment the follower left gossip and the records
the source took after it side by side. `results/paused-subscriber-progress.json` summarizes them.
`just test-chaos-paused-subscriber` checks the option rules, the record generator, the client against a
stand-in CLI, the split of its transcript, the pauses that count as exercised and the verdict,
without Docker.

### Kept Connections

```bash
just chaos run kept-connections --image nervix:al2023
just chaos run kept-connections --image nervix:al2023 --nodes 1
just chaos run kept-connections --image <image of the base revision> --nodes 3 \
    --expect-failure connection-closed,failed-but-delivered,refused-but-delivered,missing-records
just chaos run kept-connections --image <image of the base revision> --nodes 1 \
    --expect-failure connection-closed,failed-but-delivered
```

This is the chaos reproduction of [Graceful Lifecycle: Keep a WebSocket endpoint's connections
through a statement that pauses and rebuilds its domain](https://app.clickup.com/t/1k5v1m7943w). The
clients of an endpoint must not notice that a statement replaces the ingestor they send to, nor that
one of several ingestors reading the endpoint is dropped. Their connections must stay open, every
frame and post must be taken once and in order, and no answer may be untrue: a record that arrived
was not refused and did not fail, and a record the endpoint took is not lost.

**The graph.** `fixtures/kept-connections.plexus` runs in its own domain, `chaos_kept`, with four
endpoints on one host. All their ingestors keep what arrives during a pause, `ON QUIESCE BUFFER MAX
SIZE 1MiB`:

| Endpoint | Its ingestors |
| --- | --- |
| `/answered`, WebSocket | `chaos_kept_answered_source` in `MODE ACK` with `RESPOND AFTER RESUME` answers a frame once its record has reached the output. Six more, `chaos_kept_extra_1` to `chaos_kept_extra_6`, take and answer every frame too, and write their copies into a relay nothing reads |
| `/streamed`, WebSocket | `chaos_kept_streamed_source` in `MODE NO ACK` with `RESPOND IMMEDIATE` answers nothing |
| `/ahead`, WebSocket | `chaos_kept_ahead_source` in `MODE NO ACK` with `RESPOND IMMEDIATE` delivers every frame, and `chaos_kept_ahead_answers` in `MODE ACK` with `RESPOND AFTER RESUME` answers it and writes its copy into the relay nothing reads |
| `/posted`, HTTP | `chaos_kept_posted_source` in `MODE NO ACK` with `RESPOND IMMEDIATE` answers a post 202 as soon as it has it |

The records of each endpoint go through a relay parametrized by branch, with two partitions, and an
emitter in `MODE ACK SEQUENTIAL`, all of them to `chaos_kept_output`. So the output keeps the order
of each branch of an endpoint. Endpoint ingestors serve on every node.

**The client.** `endpoint-client.py connections` runs in the pinned Python image, with five workers
for every node. Each sends at most twenty records a second and none twice, on the branches `alpha`
and `beta` in turn:

- The `answered` worker keeps one connection to `/answered` and waits for the answer to each frame.
- The `streamed` worker keeps one connection to `/streamed` and only sends.
- The `reopened` worker opens a connection to `/answered` for every record, waits for its answer and
  closes the connection.
- The `ahead` worker keeps one connection to `/ahead`. It sends two frames, one right after the
  other, and then waits for their answers.
- The `posted` worker posts every record to `/posted`.

A worker whose connection the endpoint ended records that and opens another one. Every upgrade,
every frame with its answer, every end of a connection and every post with its status is one line of
the client's ledger. The endpoint reads the frames of a connection in order, so once it ends a
connection that its client closed, it has read every frame sent on it.

**The sequence.**

1. The graph is installed and `START` follows. The client starts, and within 60 seconds the
   endpoints must have taken ten records from each worker.
2. On three nodes, alterations follow whose pause ends too early. Each is one transaction that names
   another codec, which decodes alike, for the five ingestors that deliver or answer what the
   clients send, and so replaces their copies on every node. `ENTITY_GATE_DEADLINE` limits how long
   such an alteration may pause them. The first one runs under the default of 30 seconds. From the
   node logs, the runner reads how long into the pause each node had stopped its copies and not
   started the next ones. It sets the parameter to the middle of that gap, the median over the
   nodes, for the next alteration. That was mostly 12 to 52 milliseconds on a developer worker. A
   pause that its limit ends there ends while the node has no copy that could deliver what the pause
   kept. The alteration itself ends a pause only after every node has started its next copies, so
   the runner counts a pause that ended after its node stopped the copy and before any node started
   one. When the limit passes before the domain has drained, the alteration is refused, and the next
   one runs under the default again. The alterations go on until the pauses that count had kept five
   posts, and at most 200 times. The parameter then gets its default back. One node starts the next
   copies within two milliseconds, too soon to aim at, so a run on one node leaves this step out.
3. Thirty statements follow, one at a time through the packaged CLI, with a second between them.
   Most are `ALTER PARAMETRIZER chaos_kept_branch SET MAX BRANCHES` with a value of its own, as in
   [Paused Endpoint](#paused-endpoint): each must answer `quiesce level: DOMAIN_PAUSE`, and the
   rebuild stops every endpoint ingestor on every node and starts it again once the domain resumes.
   Statements 5, 15 and 25 are a plain `DROP INGESTOR` of one extra ingestor. Statements 10, 20 and
   30 drop one in a transaction that also changes `MAX BRANCHES`, so the drop falls inside the
   pause.
4. Three seconds after the last answer the client closes its connections and stops. The output must
   then come to rest as in [Paused Endpoint](#paused-endpoint).
5. Every node's log since the first of the thirty statements is kept, and the stops and starts of
   `chaos_kept_answered_source` in it are counted.

A run that shows no symptom passes only if it exercised what it is for. On three nodes, pauses that
ended while the node had no copy of the ingestor must have kept five posts. Every change of
`MAX BRANCHES` that succeeded must have answered `DOMAIN_PAUSE`, records of every kind of worker
must have been in motion during every statement, every drop must have met a connection that was open
before it, which its client went on with or the endpoint ended, and a node must have logged a stop
of the answering ingestor. A run without all of that and without a symptom fails as an injection
failure. A symptom needs none of it: it fails the run as the product's.

**The verdict.** `verify-kept-connections.jq` judges the client's ledger, as
`kept-connections-frames.jq` summarizes it, every statement and alteration, the order of the output,
and the [strict verdict](#the-strict-verdict) of the output over the records the endpoints took.
Those are the frames answered `completed`, the posts answered 202, and the frames sent to
`/streamed` on a connection the client closed:

| Symptom | When |
| --- | --- |
| `connection-closed` | The endpoint ended a connection before its client closed it |
| `upgrade-refused` | A new connection was refused, although the pause buffer had room |
| `post-refused` | A post was refused, although the pause buffer had room |
| `failed-but-delivered` | A frame was answered as failed, although its record arrived |
| `failed-frames` | A frame was answered as failed, and its record did not arrive |
| `refused-but-delivered` | A record arrived although the endpoint refused it: it closed the connection with 1013 instead of answering the frame, or it refused the post |
| `unanswered-frames` | Another frame whose connection to `/answered` or `/ahead` ended before its answer |
| `unanswered-posts` | A post ended without an answer |
| `reordered-records` | A record arrived before an earlier one of the same branch that the same connection or posting worker sent |
| `statement-refused` | One of the thirty statements failed |
| `alteration-refused` | An alteration failed for another reason than its limit |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | A record the endpoints took did not arrive exactly once with its content, or a record nobody sent arrived |

The record of a frame that failed, stayed without an answer or was sent on a connection that
`/streamed` ended may or may not arrive, as may that of a post that was not answered 202. Its own
symptom judges it, and if it arrives, it must arrive once and unchanged like every other record.

Two outcomes are no symptoms. A client that sends a frame before the answer to its last one may have
to send both again: while every ingestor of the endpoint lets the first one wait, the second one
ends the connection with 1013 and
[neither is taken](ingestors.md#http-endpoint-and-websockets-endpoint). So the end of a connection
that left both frames of a pair without an answer during a statement counts only when one of the two
arrived. And an alteration may be refused because its limit passed while the domain still drained,
which changes nothing.

**On the base revision.** A connection keeps the copies of the ingestors it opened with. Once a
rebuild has stopped all of them, the connection's next frame is refused and the connection closes
with 1013. When an alteration replaces only one of them, the connection stays open without it: the
next copy never sees another frame of the connection, and its client is told `processing_failed` for
each. An upgrade or a post between the end of the pause and the start of the next copy is answered
503. After a plain `DROP INGESTOR`, the connections that were open before it are told
`processing_failed` for every further frame, although the remaining ingestors take the frame and
deliver its record. A frame that waits out a pause at an ingestor the statement drops inside that
pause gets no answer at all, although the others deliver it, and its connection ends after a minute
without a close.

The ingestors of `/ahead` treat a frame differently in a pause: one keeps it at once, the other lets
it wait. The second frame of a pair then ends the connection with 1013, although the first one is
delivered. A pause that ends while its node has no copy of the ingestor discards what it kept, so
posts that were answered 202 are lost. A connection that opens after such a pause and before the
next copy starts never reaches that ingestor. The others still answer its frames `completed`, so the
records are lost as well. A copy that stops after its pause ended leaves the frames it had taken
without their acknowledgement, so their clients are told `outcome_unknown`. The window for the 503
is short, and on one node so is the pause that meets a pair, so the red runs expect only the
symptoms named above.

**Evidence.** `kept-connections/` keeps the client's ledger, its summary in `frames.json`, each
statement's answer and `statements.ndjson`, the restarts of the ingestor, the settle observations,
the node logs, the accepted and delivered ledgers, `delivery.json` and `verdict.json`. The
alterations are in `alterations.ndjson` with their limits, the pauses of each node in
`holds.ndjson`, and their answers and node logs in `alterations/`.
`results/kept-connections-progress.json` summarizes them. `just test-chaos-kept-connections` checks
the scenario without Docker.

### Kept Records

```bash
just chaos run kept-records --image nervix:al2023
just chaos run kept-records --image <image of the base revision> --expect-failure missing-records
just chaos run kept-records --kept-records-session clean --image nervix:al2023
```

This is the chaos reproduction of [Graceful Lifecycle: Deliver the records an ingestor kept during
an ALTER that outlasts its time limit](https://app.clickup.com/t/1k5v1m797qj). While a statement
changes an ingestor, a source that goes on sending must not notice. What arrives meanwhile waits in
the ingestor's pause buffer, and its next copy delivers it, also when the pause ends before that
copy starts. [Kept Connections](#kept-connections) makes endpoint ingestors go through the same
moment. This scenario does it for an ingestor that reads a broker, which runs on one node only.

Use `--kept-records-session clean` to check that a decoder change keeps the subscription itself
reading between graph copies. This uses a clean MQTT session at QoS 0 and applies the same strict
delivery verdict. The broker keeps no backlog for the ingestor during a disconnect.

**The graph.** `fixtures/kept-records.plexus` runs in its own domain, `chaos_kept_records`:

- The MQTT ingestor `chaos_kept_records_source` reads the topic `chaos/kept-records` with `SESSION
  PERSISTENT QOS 1 MODE ACK SEQUENTIAL` and `ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP
  OLDEST`. It acknowledges a record as soon as its pause buffer has it, so the broker never sends
  that record again: one the buffer loses is gone.
- The clean-session run starts the same graph with `SESSION CLEAN QOS 0 MODE NO ACK` on that
  ingestor. The broker observer and publisher use the same ledger and delivery checks.
- Its records go through a relay parametrized by branch, with two partitions, to an emitter in `MODE
  ACK SEQUENTIAL`, which writes `chaos_kept_records_output`. So the output keeps the order of each
  branch.

**The broker, the load and its observer.** `compose.kept-records.yaml` adds three containers of the
pinned Mosquitto image. `mqtt` is the broker. Its queues have no limit, so it never drops a message
that waits for a subscriber. `kept-records-load` runs `mqtt-load.sh`: one client publishes one
record after another at QoS 1, on the branches `alpha` and `beta` in turn, with ten milliseconds
between two records, so the ingestor catches up after a pause. `kept-records-observer` has a
subscription of its own and writes down when each record reached the broker.

**The slow node.** An ingestor's next copy starts only once every node has prepared the change. So a
node that answers late leaves the ingestor without a copy for as long, whatever that node runs
itself. The run has one on purpose. It chooses a follower and cordons it before it creates the
domain, so the scheduler puts nothing of the graph there; the schedule lines of `SHOW CLUSTER
STATUS` must confirm that. While the ingestor is altered, one netem rule delays every packet from
that node to the two others by 500 milliseconds. The two nodes that run the graph, the broker and
the load keep their speed.

**The sequence.**

1. The run chooses and cordons the slow node, the broker starts, the graph is installed and `START`
   follows. Once the broker's log shows the subscriptions of the ingestor and of the observer, the
   load starts, and within 60 seconds 100 records must have reached the output.
2. The delay is installed, and the alterations follow, as in [Kept Connections](#kept-connections):
   each names another codec, which decodes alike, so it replaces the ingestor's copy, and
   `ENTITY_GATE_DEADLINE` limits its pause to the middle of the gap the one before it showed between
   the stop of the old copy and the start of the next one. Only the node that runs the ingestor logs
   the two, so its gap alone sets the limit. A pause that ends inside the gap ends while no node has
   a copy that could deliver what it kept. The alterations go on until three such pauses had kept 20
   records each, and at most 200 times. The parameter then gets its default back, the delay ends and
   the node is uncordoned.
3. The load stops and says how many records it published. The observer must have written down
   exactly those, in their order.
4. The output must come to rest as in [Paused Endpoint](#paused-endpoint).

`kept-records-pauses.jq` counts what a pause kept from outside the product: the records that reached
the broker after the pause began and more than five milliseconds before the node logged the stop of
its copy. A pause also takes in what the ingestor had not read yet when it began, which this count
leaves out. A run that shows no symptom passes only if three such pauses had kept 20 records each. A
run without them and without a symptom fails as an injection failure. A symptom needs none of it: it
fails the run as the product's. A single node has no other to wait for and starts the next copy
within two milliseconds, too soon to aim at, so the scenario takes three.

The clean-session run requires three pauses with at least 20 publications between graph copies,
with a five millisecond margin at each end. Its verdict reports how many of those messages were
delivered or missing.

The delay also keeps the limit away from the moment the old copy stops. When a limit passes before
that, the copy reads again and is then replaced with a record in hand. The broker has no
acknowledgement of that record and sends it again, and it arrives twice. [Graceful Lifecycle
32](https://app.clickup.com/t/86bd6m1yb) takes such limits away from alterations. Here the pause may
begin a quarter of a second later or earlier than the limit expects, and the verdict still allows no
repeated record.

**The verdict.** `verify-kept-records.jq` judges every alteration, the order of the output, and the
[strict verdict](#the-strict-verdict) of the output over the records the broker took:

| Symptom | When |
| --- | --- |
| `alteration-refused` | An alteration failed for another reason than its limit |
| `reordered-records` | A record arrived after a later one of its branch |
| `missing-records`, `duplicate-records`, `changed-records`, `unexpected-records` | A record the broker took did not arrive exactly once with its content, or a record nobody published arrived |

An alteration may be refused because its limit passed while the domain still drained, which changes
nothing.

**On the base revision.** A pause that ends while its node has no copy of the ingestor discards what
it kept, and no counter shows it. On a developer worker, three such pauses of one run lost
everything they had kept, 503 of the 3,081 records it published. No record arrived twice or out of
order.

**Evidence.** `kept-records/` keeps the observer's ledger in `arrivals.ndjson`, the accepted and
delivered ledgers, `delivery.json` and `verdict.json`, the broker's log and the settle observations.
`placement/` keeps the choice of the slow node and the owners of the graph, and `slow-node/` the
delay. The alterations are in `alterations.ndjson` with their limits, the pauses of each node in
`holds.ndjson`, those that ended without a copy with the records they had kept in `pauses.json`, and
the answers and node logs in `alterations/`. `results/kept-records-progress.json` summarizes them.
`just test-chaos-kept-records` checks the scenario without a cluster.

### Altered Instances

```bash
just chaos run altered-instances --image nervix:al2023
just chaos run altered-instances --image <image of the base revision> \
    --expect-failure missing-records
```

This is the chaos reproduction of [Graceful Lifecycle: Deliver the messages that arrive while an
ALTER changes an ingestor's INSTANCES](https://app.clickup.com/t/1k5v1m799f4). While a steady
stream of QoS 0 messages arrives on a clean-session `MQTT TOPIC` ingestor configured with
`ON QUIESCE BUFFER`, repeated `ALTER` statements lower and raise `INSTANCES` across `3 -> 2 -> 1 ->
2 -> 3 -> 2 -> 1 -> 3` on a three-node cluster. Every published record must reach the output
exactly once, with no missing records and no duplicates, while every `ALTER` succeeds.

**The graph.** `fixtures/altered-instances.plexus` runs in its own domain,
`chaos_altered_instances`, reusing `compose.kept-records.yaml` (the pinned Mosquitto broker,
`mqtt-load.sh`, and observer):

- `chaos_altered_instances_source` reads `chaos/kept-records` with `INSTANCES 3 SESSION CLEAN QOS 0
  MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST`.
- Records flow through an unparametrized relay to an emitter in `MODE ACK SEQUENTIAL`, writing
  `chaos_altered_instances_output`.

**On the base revision.** Because `ALTER ... INSTANCES` planned a suspending `ownership handoff`
hold on all instances and closed listeners across layout swaps, all 7 `ALTER` statements succeeded
while dropping records arriving during the alterations (83 missing records on a developer worker).

**Evidence.** `altered-instances/` keeps the observer ledger (`arrivals.ndjson`), accepted and
delivered ledgers, `alterations.ndjson`, per-alteration outputs, `delivery.json`, and
`verdict.json`. `scripts/chaos/tests/altered-instances-self-test.sh` checks the verifier without a
cluster.

### Crowded Relays

```bash
just chaos run crowded-relays --image nervix:al2023
just chaos run crowded-relays --image <image of the base revision> \
    --expect-failure missing-records
```

This is the chaos reproduction of [Branch Ownership 15](https://app.clickup.com/t/1k5v1m794td). A
small server that many deliveries reach at once must take them in turns. Before the fix it let in as
many as its memory for deliveries holds, and each of them then waited for a little more of that same
memory before it could finish. None of it came free, so the server took nothing more, and every
delivery failed once its time was over.

**The small server.** `compose.node-settings.yaml` and `node-launch.sh` set node-3's Data limit
(`--execution-data-memory-bytes`) to 64 MiB, with 11 MiB encoded, 11 MiB decoded and 5 MiB scratch
relay operation bounds, a 4 MiB HTTP request body bound and a 64 KiB HTTP/1 buffer bound so Data's
startup checks hold. An arriving delivery reserves its encoded, decoded and scratch bounds from
Data before its rows are sent (up to 27 MiB), so two fit at a time and every other one waits. The
run reads `nervix_data_limit_bytes` from node-3's metrics, and more than 64 MiB (or no limit) fails
it as an injection failure.

**The graph.** `fixtures/crowded-relays.plexus` runs in its own domain, `chaos_crowded`. Node-3 owns
its sixteen unparametrized relays and the emitter that reads them all. An acknowledged Kafka source
on node-1 and a [source without acknowledgements](#sources-without-acknowledgements) on node-2 each
write to every relay. The run places every part with `RELOCATE` before `START`, and reads its owner
from `DESCRIBE`.

**The sequence.**

1. The baseline emitter moves to node-2, so that node-3 carries nothing but the crowd.
   `REMOTE_RELAY_TOTAL_TIMEOUT`, the longest a delivery may stay undecided, is lowered from five
   minutes to 20 seconds. The burst needs a small part of that, and a server that stops taking
   deliveries loses records while the run still watches.
2. While the domain is stopped, each source gets a [burst](#burst-loads) of 128 records, eight for
   every relay. `START` follows, so 32 deliveries ask node-3 for memory at the same moment.
3. Within 120 seconds the output must hold all 256 records and stand still for three observations
   about five seconds apart. Each observation also keeps what node-3 reports: its Data limit and
   held bytes, how many arriving batches are waiting (`nervix_data_requests_waiting{kind="arriving"}`),
   how many waited (`nervix_data_waits_total{kind="arriving"}`), how often it refused an inbound
   grant for memory, and how many deliveries it admitted.

**The verdict.** The [strict verdict](#the-strict-verdict) covers both sources and their
[negative-outcome counters](#negative-acknowledgements): every record arrives exactly once, and no
source is told that a record failed. A run that delivered everything must also have been crowded:
node-3 admitted at least 32 deliveries from the other nodes, one from each source for every relay,
and its metrics show at least one arriving Data wait or inbound memory grant refusal during the
burst. A run without that fails as an observation failure.

**On the base revision.** Two runs lost records of the source without acknowledgements, 104 of its
128 in one and all 128 in the other. Node-3's 64 MiB were full from the first observation after
`START`, for the whole two minutes in the first run and through two rounds of 20 seconds in the
second. Three deliveries at most came through in a round, and node-3 turned the others away for want
of room, 196 and 109 times. Records of the acknowledged source were sent again: 24 and 8 of them
arrived twice, and the source was told that records failed. How many of each depends on which
deliveries node-3 lets in first, so the red run expects `missing-records`, which both show.

**Evidence.** `crowded-relays/` keeps every owner in `placement.json`, the observations in
`settle.ndjson`, every node's metrics before and after the burst, the negative-outcome counters and
`delivery.json`. `results/crowded-relays-progress.json` summarizes them. `just
test-chaos-crowded-relays` checks the option rules, the record generator, the graph and its
placement, the readings of the small server, when the output has settled and the verdict, without
Docker.

### Many Rows

```bash
just chaos run many-rows --image nervix:al2023
just chaos run many-rows --image <image of the base revision> \
    --expect-failure missing-records
```

This is the chaos reproduction of [Node Memory 38](https://app.clickup.com/t/1k5v1m797f0) and [Node
Memory 39](https://app.clickup.com/t/1k5v1m79a6m). A batch can have more rows than a node can handle
at once, and then has to travel in parts. Three limits make it so, and before the fix of each such a
batch did not travel at all:

- **The description.** Before a node sends a batch to another one, it describes every row of it in
  at least 48 bytes: when the row was ingested, and where its acknowledgement goes. Neither node
  takes a description that is longer than its encoded relay operation bound.
- **The records.** The node that sends a batch keeps a record of every row until the row's outcome
  is reported. A record takes 88 bytes and the name of the other node, from Data.
- **The rows.** The node that takes a batch holds the rows themselves, and takes no more of them at
  once than fit into its decoded relay operation bound. The sending node cuts the batch until a part
  fits. It counted the lists of the whole batch in every part, so a batch with lists that was too
  large to be taken at once had no part that was small enough.

**The small server.** `compose.node-settings.yaml` and `node-launch.sh` set node-3's Data limit to
64 MiB, with 11 MiB encoded, 11 MiB decoded and 5 MiB scratch relay operation bounds, a 4 MiB HTTP
request body bound and a 64 KiB HTTP/1 buffer bound. So it can describe 240,298 rows at once
(`11 MiB / 48`), follow 713,924 rows that it sent to node-1 (`64 MiB / 94`), and take 11,220 rows
that hold a list of 128 numbers each (`11 MiB / 1028`). The run reads `nervix_data_limit_bytes`
from node-3's metrics, and more than 64 MiB (or no limit) fails it as an injection failure. Node-3
sends one large batch and takes two others in the same seconds, and each observation records Data
held bytes, arriving waits and inbound memory grant refusals.

**The graph.** `fixtures/many-rows.plexus` runs in its own domain, `chaos_many_rows`, and holds three
paths, one for each limit:

- A [source without acknowledgements](#sources-without-acknowledgements) on node-3 sends to a relay
  on node-1, so the small server has to write the description and to follow the rows. It collects
  only the number of each record, so that more rows than the server can follow still make a batch of
  6.4 MB. Its emitter writes the whole record from that number.
- An acknowledged source on node-2 sends to a relay on node-3, so the small server has to take the
  description. The source reads on only once the records of its last read are answered, so one read
  takes its whole burst and ends with the last message of it.
- Another source without acknowledgements on node-2 sends to a second relay on node-3. A row is a
  list of 128 numbers, counted up from the number of its record, so the small server has to take
  16.4 MB of lists. The emitter writes the record from the first and the last number of its list, so
  a list that lost its end or went to another row shows as a changed record.

Each relay's emitter runs beside it. Each source collects for 20 seconds, up to 10 MiB, or up to
24 MiB of lists. The run places every part with `RELOCATE` before `START`, and reads the owners from
`SHOW CLUSTER STATUS`.

**The sequence.**

1. The baseline emitter moves to node-2, so that node-3 carries nothing but the scenario.
2. While the domain is stopped, each source gets a [burst](#burst-loads), a thousand records in each
   Kafka message: 800,000 records for the source on node-3, 260,000 for the acknowledged one, and
   16,000 for the one with lists. `START` follows, and each source collects its whole burst into one
   batch.
3. Within 300 seconds the output must hold all 1,076,000 records and stand still for three
   observations about five seconds apart.

**The verdict.** The [strict verdict](#the-strict-verdict) covers the three sources and their
[negative-outcome counters](#negative-acknowledgements): every record arrives exactly once, and no
source is told that a record failed. A run that delivered everything must also have been exercised:
by their own metrics, each source handed on batches of more rows on average than node-3 can handle
at once. That is 713,924 rows for the source it sends for, the most it can follow, 240,298 rows for
the acknowledged source, the most it can describe, and 11,220 rows for the source with lists, the
most it can take. A run without them fails as an observation failure.

**On the base revision.** The defects fail the run in the same way, `missing-records`, and hit
different records.

- Without the fix of Node Memory 38, neither batch arrived. That run used two bursts of 260,000
  records. Node-3 gave its own batch up as soon as it had to describe it, so the source without
  acknowledgements lost its whole burst at once. The other batch never got further than its
  description. Node-3 refused it, and node-2 asked again and again until the run stopped waiting.
  The acknowledged source learned nothing until then, because a delivery may stay undecided for five
  minutes.
- Without the fix of Node Memory 39, both sources without acknowledgements lost their whole bursts.
  For the 800,000 small records, node-3 needed 92,784,994 bytes: for the records of the batch, its
  body and its question. That is more than all of its 67,108,864, so it gave the batch up before it
  sent anything, and logged both sizes. Node-2 had to cut the 16,000 records with lists for node-3.
  It counted all 16.4 MB of lists in every part, down to a single row, so it logged that one row was
  more than node-3 takes, and gave the batch up. The 260,000 records of the acknowledged source all
  arrived, because that batch only has to be described.

**Evidence.** `many-rows/` keeps the owners in `placement.txt`, the observations in `settle.ndjson`,
every node's metrics before and after the burst, the negative-outcome counters and `delivery.json`.
`results/many-rows-progress.json` summarizes them. `just test-chaos-many-rows` checks the option
rules, that the baseline load outlasts the wait for the output, the record generator, the graph and
its placement, how the run reads what each source handed on, when the output has settled and the
verdict, without Docker.

### Crowded Links

```bash
just chaos run crowded-links --image nervix:al2023 --binding-image nervix:chaos-client
just chaos run crowded-links --image <image of the base revision> \
    --binding-image <client image of the base revision> \
    --expect-failure lost-confirmations,lost-submissions,duplicate-records,missing-records
```

This is the chaos reproduction of [a server that forgets a message while it waits for
memory](https://app.clickup.com/t/1k5v1m79aw6). A client may confirm a delivery or submit a batch
through any server. When another server runs the emitter or the ingestor, the confirmation or the
batch crosses to it on a link that stays open. That server has to charge it to the memory it keeps
for what other servers send, and waits while that memory is full. Before the fix, it forgot what had
arrived whenever the link had something else to do during the wait, such as its heartbeat. A client
whose confirmation was forgotten got no answer, and a minute later the emitter handed out the records
it had confirmed once more. A forgotten batch was neither answered nor delivered.

**The small server.** `compose.node-settings.yaml` and `node-launch.sh` set node-3's Data limit to
8 MiB, with 1536 KiB encoded, 1536 KiB decoded and 768 KiB scratch relay operation bounds, a 1 MiB
HTTP request body bound and a 32 KiB HTTP/1 buffer bound. `compose.crowded-links.yaml` starts the
scenario's client container. The run checks `nervix_data_limit_bytes <= 8 MiB` on node-3 before
starting the client, and more than that (or no limit) fails it as an injection failure.

**The graph.** `fixtures/crowded-links.plexus` runs in its own domain, `chaos_links`. Node-3 runs four
observed paths. Each leads from a client ingestor over a relay to a client emitter, which hands out
every record on its own and waits a minute for its confirmation. The crowd is six more client
ingestors, on node-2. Their relays, which hold one batch each, and the one client emitter that reads
them all are on node-3. The run places every part with `RELOCATE` before `START`, and reads the
owners from `SHOW CLUSTER STATUS`.

**The client.** `crowded_links_client.py` runs in the [prepared binding
image](#prepared-binding-image), outside the nodes. Its session for the observed paths is with node-1,
so each of their confirmations and batches crosses to node-3.

**The sequence.**

1. The baseline emitter moves to node-2, so that node-3 carries nothing but the scenario.
2. The client submits 14 records to each observed path and holds their deliveries.
3. It sends the crowd, five batches of 1 MiB to each of its six ingestors, and holds the first
   delivery of it. A relay of the crowd, its owner and the emitter take in three or four of its
   batches. The others wait on node-3 for room in Data (`nervix_data_requests_waiting{kind="arriving"} > 0`).
   The client goes on once node-3's metrics have shown Data crowded three times in a row.
4. For five seconds it confirms one held delivery and submits one more record on every path each
   350 ms, and looks at node-3's Data metrics each time. Forwarded submissions reserve producer
   credit as `DataKind::Source` and wait behind arriving batches while Data is crowded; forwarded
   confirmations travel on `DataKind::Transfer` (with Transfer Extra) so acknowledgements keep
   moving on a full server. The links send a heartbeat every two seconds and end after ten without
   one, so the press outlasts a heartbeat and stays far below that end. All 56 confirmations fit
   into the 64 requests a session may have in flight, even while none is answered.
5. It releases the crowd. It waits up to two minutes for every answer, and reads on until nothing has
   arrived for five seconds. An answer that never came therefore outlasts the emitter's minute, and
   the client sees what is handed out again.

**The verdict.** Waiting for memory costs time and nothing else. Every confirmation must be answered
as confirmed, or it counts as `lost-confirmations`. Every batch must be answered as completed, or it
counts as `lost-submissions`. The [strict verdict](#the-strict-verdict) covers every record the client
submitted: it arrives exactly once. A run in which every answer came must also have pressed:
node-3's Data memory was crowded (`waiting > 0` or `held >= data_limit`) in at least half of the
looks at it, confirmations were sent during the press, and a forwarded submission waited two
seconds or longer for its answer, across a heartbeat of its link. A run without that fails as an
observation failure.

**On the base revision.** Two runs on a developer worker, one against a debug build and one against
CI's release image, showed all four symptoms. Node-3's memory was full at every look, and no node,
connection or container failed. Of the 56 confirmations, 6 and 8 got no answer before the emitters'
minute ended their consumers, and exactly those records were handed out again. Of the 56 batches
sent during the press, 5 and 3 got no answer within two minutes, and their records never arrived.
Every path had lost at least one confirmation, and none handed out a record of the press before that
minute was over.

**Evidence.** `crowded-links/` keeps the owners in `placement.txt`, everything the client sent and
received with every answer and every look at node-3's memory in `client.ndjson`, every node's metrics,
`delivery.json` and `verdict.json`. `results/crowded-links-progress.json` summarizes them. `just
test-chaos-crowded-links` checks the client, the option rules, the graph and its placement and the
verdict, without Docker.

### Crowded Sender

```bash
just chaos run crowded-sender --image nervix:al2023
just chaos run crowded-sender --image <image of the base revision> \
    --expect-failure missing-records
```

This is the chaos reproduction of [Node Memory 37](https://app.clickup.com/t/1k5v1m797ez). A small
server whose deliveries another server held back must ask again once that server has room. Before
the fix every delivery it held back kept its encoded batch, and each question it asked again needed a
few more KiB of the same memory, behind a batch that waited for more than was free. None of it came
free, so the server never asked again, and every delivery it held failed once its time was over.

**The two small servers.** `compose.node-settings.yaml` and `node-launch.sh` set both node-2's and
node-3's Data limit to 64 MiB, with 11 MiB encoded, 11 MiB decoded and 5 MiB scratch relay
operation bounds, a 4 MiB HTTP request body bound and a 64 KiB HTTP/1 buffer bound. Node-2, the
sender, takes one charge for each delivery it has on its way, for its encoded body of about 9.6 MB,
the records of its rows and its question to the receiver, and keeps it until the receiver takes the
delivery, so it has about six of the scenario's batches on their way at a time. Node-3, the
receiver, charges each delivery its body, the largest batch it decodes and the room to decode it,
up to 27 MiB, from its grant until the delivery's rows are in, so it has room for two at a time. A
delivery that waits for room longer than its sender waits between two asks at most, 2.5 seconds, is
turned away and held back. The run reads both 64 MiB `nervix_data_limit_bytes` figures from the
nodes' metrics, and more than that (or no limit) fails it as an injection failure, as does a burst
that node-2's Data limit could hold at once.

**The slowed link.** Over a link at full speed a delivery's rows are in within milliseconds of its
grant, so node-3 never keeps a delivery waiting for 2.5 seconds. While the burst crosses it, the run
holds the link from node-2 to node-3 to 32 Mbit/s with a Pumba netem rate on node-2's interface,
toward node-3's address alone. Two batches on their way at once then take about 4.8 seconds to
arrive, so node-3 turns every other delivery away, and the whole burst crosses in about 40 seconds.
The run requires the installed netem to show that rate before `START`, and node-2's interface back
in its default state once it heals the link. A rate at which two batches arrive within 2.5 seconds,
or at which the burst would need more than a third of a delivery's bound, fails the run as an
injection failure.

**The graph.** `fixtures/crowded-sender.plexus` runs in its own domain, `chaos_sender`. Node-3 owns
its sixteen unparametrized relays and the emitter that reads them all, which writes what it holds
every five seconds. Node-2 runs both sources: an acknowledged Kafka source writes to relays 1 to 8,
and a [source without acknowledgements](#sources-without-acknowledgements) to relays 9 to 16. A Kafka
message holds 40 records as a JSON array, which both sources' JAQ codec unfolds. Every route holds
what it reads for ten seconds, up to 10 MiB, so each relay gets its records in one batch. The run
places every part with `RELOCATE` before `START`, and reads its owner from `DESCRIBE`.

**The sequence.**

1. The baseline relay and emitter move to node-1, where the baseline ingestor runs, so that node-2
   and node-3 carry nothing but this scenario. `REMOTE_RELAY_TOTAL_TIMEOUT`, the longest a delivery
   may stay undecided, is lowered from five minutes to two minutes. The burst needs about a third of
   that to cross the slowed link, and a sender that stops asking loses records while the run still
   watches.
2. While the domain is stopped, each source gets a [burst](#burst-loads) of 4,800 records, 600 of
   16,000 characters for each of its relays, in Kafka messages of 40 records. The link from node-2
   to node-3 is slowed. `START` follows, and ten seconds later node-2 has sixteen batches to deliver
   at once, 155 MB: more than its 64 MiB and node-3's together hold.
3. Within 180 seconds the output must hold all 9,600 records and stand still for three observations
   about five seconds apart. Each observation also keeps what both servers report: the memory their
   deliveries hold, how often node-3 turned a delivery away for want of room, and how often node-2
   was turned away. The link then heals.

**The verdict.** The [strict verdict](#the-strict-verdict) covers both sources and their
[negative-outcome counters](#negative-acknowledgements): every record arrives exactly once, and no
source is told that a record failed. A run that delivered everything must also have been crowded:
node-3 turned at least one of node-2's deliveries away for want of room. A run without that fails as
an observation failure.

**On the base revision.** Node-2's 64 MiB for deliveries was full 16 seconds after `START` and stayed
full until its deliveries were given up. In those two minutes node-2 asked node-3 nothing, so node-3
turned nothing away: the deliveries held their encoded batches and waited for the few KiB of their
first question behind the next delivery, which waited for room for its batch. At the two-minute
bound node-2 gave its deliveries up, and the source without acknowledgements lost its 4,800 records.
The verdict names `missing-records`, and `negative-acknowledgements` as well when deliveries of the
acknowledged source are among those given up, which depends on which deliveries take the memory
first. The fixed image takes each delivery's batch, records and question as one charge, so a
delivery that holds its batch always asks again, and on the fixed image node-3 turned node-2's
deliveries away 15 to 23 times in each run while every record arrived once.

**Evidence.** `crowded-sender/` keeps every owner in `placement.json`, the observations in
`settle.ndjson`, every node's metrics before and after the burst, the negative-outcome counters and
`delivery.json`. `crowded-sender/link/` keeps node-2's interface state before, under and after the
slowed link, the injector's dry run, arguments and log, and node-3's address.
`results/crowded-sender-progress.json` summarizes them. `just test-chaos-crowded-sender` checks the
option rules, the record generator and the size of its messages and batches, the graph and its
placement, the readings of the two small servers, that the slowed link crowds the receiver within
the delivery bound, when the output has settled and the verdict, without Docker.

### Keeping Two Saves Apart

A processor saves the list of its branches one `RUNTIME_STATE_SNAPSHOT_INTERVAL` after its last save
or its start, as the interval stood then, while each branch's window saves on the interval in force. A run that
raises the interval to an hour once the lists are saved, and lowers it again after its branches
changed, therefore has every node save the newest windows while the next regular save of every list
is still an hour away. A crash then finds the windows of after the change beside the lists of before
it, unless the product saved a list for a reason of its own. A deployment that starts with the hour
goes further: no list is saved on a cadence within the run, so the list a node takes over is the one
its last new branch or its last move saved.

`branch-saves.sh` holds what such a scenario does in every run: installing the domain, sending the
records of a step and waiting until their source has confirmed them, changing the interval and
holding while the saves it starts or ends are made, a crash of every node, reading the window's
state and the parametrizer's description as evidence, and comparing the accepted records with the
results. [Returning Branch](#returning-branch) and [Moved Branch](#moved-branch) move the interval
and crash the cluster, or one node of it. [Replaced Owner](#replaced-owner) and
[Returned Replica](#returned-replica) deploy with the hour and lose one owner after the other.
[Replaced State](#replaced-state) keeps one steady interval and loses one node. The file also holds
the steps these three share: finding the owner of a parametrizer's partition, moving graph nodes,
reading a topic's results, and judging the window by its results alone. [Replaced
Replica](#replaced-replica) uses the same records, observations and comparison for the results of
its window, without the interval and the crash of every node. [Missed Move](#missed-move)
and [Missed Inherited Move](#missed-inherited-move) keep one steady interval as well and cut one
node off. `partition-moves.sh` holds what they share with Moved Branch: reading what a parametrizer
says about its partitions and their moves, and placing the partitions of a change on chosen nodes.
Missed Inherited Move runs on the functions of `missed-move-scenario.sh` for the parts of the nodes,
the moves it waits for and the outage. Its source topic has several partitions, so it has its own
ways to send the records of a step and to see that their source has confirmed them.
[Missed Rows](#missed-rows) runs on both, with a relay's rows in place of the window and cuts of its
own.

### State Defaults

```bash
just chaos run state-defaults --image nervix:al2023
just chaos run state-defaults --image <image of the base revision> \
    --expect-failure missing-records,negative-acknowledgements,error-events
```

This is the chaos reproduction of the defect [Conversions
04](https://app.clickup.com/t/1k5v1m78hhd) repairs. A junction that joins a materialized state says
in its `DEFAULT` what to use until the state's first record arrives. When the statement was created,
`level = 5` took the type of its field, `U8`. When a record needed the default, the running node
worked out the type from the number alone, which made it an `I64`. It also took a default that
leaves an optional field null for a failure. So Nervix accepted such a statement and then refused
every batch that needed the default.

**The graph.** `fixtures/state-defaults.plexus` runs in its own domain, `chaos_defaults`. An
acknowledged Kafka source, in `MODE ACK PARALLEL`, and one [without
acknowledgements](#sources-without-acknowledgements) each read their own topic into one relay on
three branches. Two junctions read that relay and join the state of the relay
`chaos_defaults_profiles` to every reading. No record ever reaches that relay, so every reading takes
the default of each junction:

| Junction | Default | Field it fills | What its result holds |
| --- | --- | --- | --- |
| `chaos_defaults_numbers` | `level = 5` | `U8 OPTIONAL` | 5 |
| `chaos_defaults_numbers` | `ratio = -0.5` | `F32 OPTIONAL` | -0.5 |
| `chaos_defaults_nothing` | `unread = TRY_PARSE('not a number')` | `I64 OPTIONAL` | -1, which the route writes for the null this leaves |

Each kind of default has a junction of its own, because a node that refuses a batch reports only the
first field it could not fill. In one junction, one kind would hide the other. A junction ends the
`event_id` of its results with `-numbers` or `-nothing`, which tells the two results of a reading
apart.

**The sequence.** The [error-event observers](#error-events) attach and the graph is installed. Each
source then receives one [burst](#burst-loads) of 48 records before `START`, so the defaults have to
fill whole batches. After `START` the run waits, for at most 180 seconds, until both sources have
confirmed their whole backlog and the output has stood still for three observations at least five
seconds apart. The baseline's load outlasts that wait, which an image with the defect uses up.

**The verdict.** `state-defaults-expected.jq` makes the two results each accepted reading owes, one
from each junction: the reading with that junction's default values. The [strict
verdict](#the-strict-verdict) requires each of them exactly once, no increase of a negative-outcome
counter and no error event, so any of its symptoms can appear.

**Evidence.** `state-defaults/` keeps the accepted, expected and observed records, the settle
observations, the counters before and after the run, the observers' transcripts and `verdict.json`.
`results/state-defaults-progress.json` summarizes them. `just test-chaos-state-defaults` checks the
option rules, the expected results and the verdict without Docker.

### Slow Replica

```bash
just chaos run slow-replica --image nervix:al2023
```

A replica that is slow to store a copy costs nothing but the age of that copy. A guest may keep a row
for a while before it decides about it. The callback that handed it the row ends with a
[save](wasm-state.md#the-save), and its next callback runs without waiting for any copy of it. If a
processor waited for the replica, its guest could not decide the row meanwhile. The source's `ACK
TIMEOUT` would run out, the source would send the row again, and the row would arrive twice. [WASM
State 2](https://app.clickup.com/t/1k5v1m7969m) records that defect of an earlier contract.

**The graph.** `fixtures/slow-replica.plexus` runs in its own domain, `chaos_slow_replica`: a Kafka
source in `MODE ACK PARALLEL` with an `ACK TIMEOUT` of 15 seconds, a relay, the WASM processor
`chaos_slow_holder` and a Kafka emitter, all acknowledged. Two placement rules put every part on
node-1 and the one replica of the processor's state on node-3. The guest,
`fixtures/wasm/processors/row-holder.wat`, decides nothing about a row in the callback that hands it
the row. It keeps the row, asks for a timeout after 200 milliseconds and lets the row go in that
callback, with the number of rows its branch has let go so far.

**The frozen node runs nothing.** Before the freeze the run moves the baseline's emitter from node-3
to node-2 and waits until it runs there. A node saves the state of what it runs from the threads that
serve its network, so a node that runs part of a graph falls silent while its database hangs, and the
cluster loses it. [Node Memory 2: Save the list of branches and the running
totals](https://app.clickup.com/t/1k5v1m7989v) records that defect. This scenario judges another one,
so its frozen node only keeps copies.

**The sequence.** The records of two branches alternate. Each branch first receives one row, and the
run waits until both arrived and the replica holds the newest save of both branches. It then
[freezes](#storage-stalls) the node database of node-3 and sends one more row to each branch. Both
rows must arrive within 90 seconds, while the replica stores nothing. The run then reads the saves
about every five seconds for 45 seconds, thaws the database, sends the remaining 20 rows and waits,
for at most 180 seconds, until the source has confirmed every record and the output has stood still
for three observations at least five seconds apart.

**When a run judges something.** Every look at the hold must find both branches ahead of the replica,
and the replica still at the revision it held before the freeze. The processor's `header` table says
of each branch whether the replica holds its newest save. Only `DESCRIBE WASM PROCESSOR` names the
revision the replica holds, the newest one of any branch. Both branches must therefore stand at that
one revision before the freeze, so that a later copy of either would raise it. The looks must span
the whole 45 seconds. The owner and the replica must be the same before and after, every node must
count every other as a live member while the database is frozen, and node-3 must answer on all its
listeners. A run that misses any of this ends as an observation failure and says nothing about the
product.

**The verdict.** `slow-replica-expected.jq` makes the one result each accepted record owes: the record
with its own place in its branch as the count. A row that was sent twice raises the count of every
later row, so a resend shows even where its duplicate does not. The [strict
verdict](#the-strict-verdict) requires each result exactly once and no increase of a negative-outcome
counter.

**Evidence.** `slow-replica/` keeps where every part ran before and after, what the saves were read
from as `checkpoints-*`, the looks at the hold in `held.ndjson`, what each node said about the
cluster in `members.ndjson`, the proofs of the freeze and the thaw, `exercise.json` with what the run
did to the replica, the accepted, expected and observed records, the counters and `verdict.json`.
`results/slow-replica-progress.json` summarizes them. `just test-chaos-slow-replica` checks the
scenario without a cluster; it needs the Docker CLI's Compose plugin to render the overlay.

### Second Growth

```bash
just chaos run second-growth --image nervix:al2023
```

When a Kafka topic grows a first time, a customer whose older orders still arrive in its former
partition while newer orders reach its new partition ends up with two live branches carrying the
same partition epoch. When the topic grows a second time and an order reaches a third partition,
Nervix must continue immediately from the new-partitioning branch of the first growth instead of
waiting for one of the two branches to expire. [Branch Ownership
26](https://app.clickup.com/t/1k5v1m79bcb) records that defect and the 3-tier standing rule
(`Claimed > Begun > Retained`).

**The graph.** `fixtures/second-growth.plexus` runs in its own domain, `chaos_second_growth`: a
Kafka ingestor with `INSTANCES PER TRANSPORT PARTITION`, a parametrizer with `PARTITIONS INHERITED`
and `TTL 1h`, a deduplicator on `order_name`, a materialized relay updated by the first three
rounds, a junction reading each customer's materialized row (defaulting to `'forgotten'`), and a
Kafka emitter with `INSTANCES PER PARTITION` and `PARTITION FROM BRANCH`.

**The sequence.** The input topic starts with 4 partitions and 64 customers. Round 0 writes one
initial order per customer. The topic then grows to 8 partitions. Half of the customers (`newer`)
send round 1 to their new partition (claiming the epoch-1 branch) and round 2 to their former
partition (beginning a fresh epoch-2 branch). The other half (`older`) send round 1 to their former
partition (retaining the epoch-1 branch in place) and round 2 to their new partition (beginning a
fresh epoch-2 branch). Once the first growth retires, the topic grows to 12 partitions. Round 3
repeats an order that each customer's new-partitioning branch from the first growth remembers
(`order 0` for `newer`, `order 2` for `older`) on a third partition, and round 4 sends a probe
order on that same third partition. Once round 4 settles, round 5 writes a fresh row on the third
partition so the materialized relay also claims the winning copy, forgets the outdated copy, and
lets the second growth retire.

**The verdict.** `verify-second-growth.jq` checks that round 4 delivers within the settle bound
without stalling, that the second growth retires cleanly without waiting for the 1-hour `TTL`, that
the strict delivery ledger accepts every non-repeated order once and drops every round-3 repeat
(`forgotten-orders`), that every round-4 probe reads the materialized row of the new-partitioning
branch from the first growth (`forgotten-rows`), and that every emitted record lands on its
expected destination partition (`misplaced-records`).

**Evidence.** `second-growth/` keeps the step records (`steps.ndjson`), parametrizer descriptions
before and after each growth, the accepted, expected and delivered ledgers, negative-outcome
counters and `verdict.json`. `results/second-growth-progress.json` summarizes them.
`just test-chaos-second-growth` checks the scenario's option validation, fixture generator, delivery
projection and verdict without a cluster.

### Burst Loads

`burst-load.sh` produces a backlog: every line of a fixture as one Kafka message, with one kcat
call, so the payloads wait in the broker together and the ingestor reads them at once. A burst can
also arrive one payload after another, with a kcat call for each, when a scenario needs a steady
flow of small batches. A held burst starts its producer first and sends the payloads once the
scenario creates the burst's release file, so several bursts and a statement can meet without the
second or more a container takes to start. A line is one record, or a JSON array of records that the
ingestor's codec unfolds. In a placed burst the producer chooses the partition of the topic for every
record: a line holds that partition and the record, and each partition gets its records in the
fixture's order. The topic's end offset must advance by exactly the fixture's lines, and a producer
that failed fails the burst. Each burst appends its record to `traffic/<load>-bursts.ndjson`: how its
payloads arrived, the payloads and records it held, the end offsets before and after it, the
producer's exit status and its times. The load's first burst declares it in `manifest.json` under
`loads` with `shape: "burst"`, beside the paced loads, which declare `shape: "paced"`. A burst has no
interval, so it has no pacing verdict.

`burst_load_committed GROUP TOPIC` reads the offset a consumer group committed on the topic: a
source has confirmed everything it read once that reaches the topic's end offset. A group that
committed nothing reads as such, also once its last reader has left and the broker names no partition
of it any more.

A burst source's accepted-input ledger is rebuilt from its topic, never from the producer's report:
every payload the topic holds through its end offset, kept in `traffic/<load>-payloads.ndjson`, and
unfolded into one record per line. `burst_load_placed_read` reads a topic of several partitions, an
input or an output, with the partition of every record.

### Sources Without Acknowledgements

A reproduction runs a Kafka ingestor in `MODE NO ACK` beside the acknowledged one, each on its own
topic and consumer group with its own accepted-input ledger. Its consumer group commits the
positions it reads, so a record it read and then lost is never read again: the loss shows as a
missing record, where the acknowledged source would hide it by sending the record again.

### The Strict Verdict

`verify-strict-delivery.sh` judges several sources against one output, each by its own exact
ledger: `verify-ledger.sh` without `--allow-replay-duplicates`, over the output records whose
`event_id` that source accepted. It admits no duplicate of any kind, replay duplicates included,
and no missing, changed or unexpected record; an output record no source accepted is unexpected. The
[negative-outcome counters](#negative-acknowledgements) and the [error-event
observers](#error-events) join it as inputs. An error event whose text contains a text
`--expected-error-event` names is one the scenario provokes on purpose, such as the report of a
failure it injects: it is counted apart, and every other one still counts. Every violation is a
named symptom:

| Symptom | Means |
| --- | --- |
| `duplicate-records` | A source's record reached the output more than once; the count is per source |
| `missing-records` | A source's record never reached the output |
| `changed-records` | A record reached the output with other content or branch |
| `unexpected-records` | The output holds a record no source accepted |
| `negative-acknowledgements` | An ingestor's negative-outcome counter increased |
| `emitter-failures` | An emitter's undelivered-record counter increased |
| `error-events` | An observer saw an error event inside its window |

A reproduction whose graph must fail some of the records it accepted names them with
`--expected-failures SOURCE=FAILING_NDJSON`: records of that source's accepted ledger, which its
exact ledger then leaves out. `--message-errors BEFORE AFTER` takes the [message-error
counters](#message-errors) of the nodes that must fail them, whose rise must equal the number of
expected failures, and `--expected-error-event TEXT` names the text of their reports: an error event
that contains it is expected, and every other one still counts. Three more symptoms join the verdict:

| Symptom | Means |
| --- | --- |
| `failed-records-delivered` | A record expected to fail reached the output; the count is per source |
| `unreported-failures` | The message-error counters rose by less than the number of expected failures |
| `unexpected-message-errors` | The message-error counters rose by more than the number of expected failures |

A reproduction that kills nodes gives the counters as the lifetimes of each node's series,
`--negative-outcome-lifetime NODE FIRST LAST`, instead of one before and after pair, and declares
every node it killed with `--declared-kill HOST START_NS END_NS`, from the kill until that node's
observer attached again; see [Negative Acknowledgements](#negative-acknowledgements) and [Error
Events](#error-events).

The verifier judges a run however much damage it holds. Thousands of error events or lost records
still name their symptoms, and the scenario verdicts built on this one keep them.

Evidence the verifier cannot judge exits 2 and establishes nothing: sources that share an event ID,
an empty accepted ledger, a counter that went back or is missing after the run, or that went back
within one lifetime of a node's series, an expected failure its source did not accept or that comes
without its message-error counters, a declared kill that ends before it starts, and a window an
observer did not follow throughout, apart from what a declared kill of its own node explains, while
no unexpected error event was seen.

### Branch Lifetimes

`verify-branch-lifetimes.jq` judges when branches expired, for a scenario whose branches hold work
for longer than their `TTL`. A branch's `TTL` counts from the moment it has nothing left in motion.
The scenario reads every node's public metrics every few seconds and keeps, with the time each
reading took, how many branches are live, how many the `TTL` ended, how many records are on their
way to the destination, and how many the emitters have delivered. Its plan names the steps of the
run in order. Each step frees the work of its own branches, at a moment before which none of their
records could be answered, and its work is done once the emitters have delivered as many records as
the step names.

| Symptom | Means |
| --- | --- |
| `branches-expired-holding-work` | More branches had expired than had been free of work for one `TTL` |
| `drained-branches-not-expired` | A step's branches had not all expired one `TTL`, one expiry scan and the scenario's reading slack after its work was done |

The verdict also reports how long an outage kept every record it was to keep from the destination.
[Drained Expiry](#drained-expiry) is the first scenario to use it.

### Expected Pairs

A correlator writes pairs, not the records its sources accepted, so a strict verdict of its output
needs the pairs those records make. `expected-pairs.sh` derives them from the accepted ledgers of
both sides, in the record shape the ledgers have: a pair's `event_id` is the left record's, `+` and
the right record's; its `branch_name` and `sequence` are the left record's; and its `content` names
both records. Every left record must wait before the first right record arrives. Each right record
then takes, as `MATCH EARLIEST` does, the earliest waiting left record of its branch whose `--key`
fields equal its own and that no earlier right record took. A right record whose field holds the
value `--fails-when` names cannot be compared at all: it pairs with nothing and is listed apart, so
a scenario can count the failures the correlator must report. The pairs then pass to
`verify-strict-delivery.sh` as one source.

### Negative Acknowledgements

`negative-outcomes.sh snapshot` reads the public counters of a domain's named ingestors and emitters
from every node's retained `/metrics` scrape, summing each over the nodes:

- for an ingestor, `nervix_ingestor_ack_outcomes_total` with `outcome` `failed`, `timed_out` or
  `shutdown`: a tree the graph failed, a payload that made no progress for its `ACK TIMEOUT`, and a
  wait the ingestor's stop ended; `nervix_ingestor_transport_acknowledgements_total` with
  `operation="reject"`; and `nervix_ingestor_unconfirmed_stop_positions_total`, the positions it
  stopped before its transport confirmed them
- for an emitter, `nervix_emitter_records_failed_total`, `nervix_emitter_unsent_records_total` and
  `nervix_emitter_records_rejected_total`

An absent series reads as no series and zero: a unit not yet started has no counters, and every
counter of a started unit exists at zero. `negative-outcomes.sh compare` requires every counter to
be present after the run and none to have increased. The counters are process-local, so a comparison
holds only across a window in which no node restarts; a counter that went back shows a restart, and
the comparison then cannot judge.

A reproduction that kills nodes snapshots every node on its own instead, right before each kill and
right after the node is back, and `negative-outcomes.sh compare-lifetimes` judges the lifetimes of
each node's series: `--lifetime NODE FIRST LAST`, two snapshots of that node, from the start of the
window or the node's restart to just before its kill or the end of the window. A lifetime also ends
where an ingestor moves off its node, which withdraws the ingestor's series there; emitter counters
stay for the life of the process. A counter's increase is the sum of its increases within every
lifetime, so a restarted process starting again from zero is never read as a counter going back,
while a counter that goes back within one lifetime still cannot be judged. Every counter must be
present on some node at the end of its node's last lifetime, and none may have increased. The
result has the shape of `compare`'s, with each lifetime's own increases beside it.

### Message Errors

`message-errors.sh snapshot` reads `nervix_message_errors_total` of a domain's named graph nodes,
each named `--node KIND=NAME` as the counter labels it, from every node's retained `/metrics` scrape,
summing each class and operation over the nodes. A node exposes a series only once it has counted an
error of that class and operation, so an absent series reads as no series and zero.
`message-errors.sh compare` refuses a counter that went back, which a process restart would cause,
and reports how much each node's counters rose. The [strict verdict](#the-strict-verdict) judges the
rise against the failures it expects.

### Error Events

A node reports a failure it recovered from as a runtime error event, which reaches every session of
the cluster as a server notice of kind `runtime`. `events-observer.sh` starts one observer per node:
a container of the image under test that runs `observe-events.sh`, the packaged CLI's `subscribe`
mode, which prints the server notices of its session while it follows a subscription. Each observer
subscribes to the one relay of its own quiet domain, `chaos_observer`, which no record reaches and
no scenario stops, and stamps every line with the host's clock. The window opens once every observer
has attached and closes when the transcripts are read. Inside it, every `runtime` notice, and every
`control plane` notice at `WARN` or `ERROR`, is an error event. A seen event is conclusive. Seeing
none needs complete observation: every observer attached before the window opened and followed it to
its end, without its follow ending or its CLI reporting notices it lost. The transcripts stay in the
scenario's directory as `events-<host>.log`, with the window in `events-window.json`. The observers
are the Compose service `events-observer` under the profile `events`, which a scenario that uses
them enables in `run-baseline.sh`.

A node the scenario kills ends its observer's follow with it. Once the node serves again,
`events_observer_restart` replaces that observer: it ends the old container, keeps everything it
printed as the next segment of the node's transcript, `events-<host>.segment-<n>.log`, starts a new
observer and waits until it attaches. It records the node's declared kill in `events-kills.ndjson`,
from the Docker kill event until the new observer attached, and the scenario passes each one to the
strict verdict, which explains a gap of that node's transcript inside it and no other.
`events_observer_collect` writes each node's segments first, in order, and the current observer's
transcript after them. A notice a leader loss produces by design is expected only by name, with the
`[events] control plane ` text it begins with, so that it can never excuse a data-plane error.

### Expected Failures

A reproduction's red run records an image that still has the defect. `--expect-failure` lists
symptoms the scenario's verdict names, and `expected-failure.sh` judges the run once everything else
about it is known, after the finding of a failed run is written:

| Outcome | When | Exit status, manifest status |
| --- | --- | --- |
| `reproduced` | The scenario's verdict failed as a product failure, in the phase in which the scenario judges its findings, naming every expected symptom | 0, `expected-failure` |
| `not-reproduced` | The run passed, so the image did not show the defect | 1, `failed`, as `unclassified` in the phase `expected failure` |
| `other-failure` | Any other failure: setup, controller, observation, injection or diagnostic, a product failure in another phase, or one without every expected symptom | The run's own |
| `interrupted` | A signal ended the run | The run's own |

`manifest.json` records the judgement under `expected_failure`: the outcome, the expected, observed
and missing symptoms, and the failure the run reached. `results/symptoms.json` keeps every symptom
of the verdict with its detail, and `results/finding.json` the failure's evidence. The same scenario
then runs without `--expect-failure` against the image of the fix. A suite never carries an expected
failure: an entry passes only on a passing run.

A scenario takes `--expect-failure` once it does three things. Its entry in the table
`scenario_verdict_symptoms` of `run-baseline.sh` lists the symptoms its verdict can name, which the
option is checked against before anything starts; a scenario without an entry refuses the option as
a setup error. Its verdict writes
`results/symptoms.json` as `{scenario, verdict, symptoms: [{name, ...}]}`. And it records each
symptom as a [recovery finding](#verdicts-findings-and-failure-categories), so a failing verdict
ends the run as a product failure in the phase `<scenario> product findings`.

## Verdicts, Findings And Failure Categories

A run passes when it exits 0 and its manifest records `status: passed`. A run started with
`--expect-failure` that reproduced its defect also exits 0, and its manifest records
`status: expected-failure` instead; see [Expected Failures](#expected-failures). A failed run
records its category, which separates product defects from problems of the experiment itself:

| Category | Meaning |
| --- | --- |
| `setup` | The run refused before it could start. Causes include an invalid option, a missing host tool, jq older than 1.8, an unresolvable image, a tool image that cannot be pulled, a Docker socket Pumba cannot use, a failed network preflight, an invalid plan, or a fixture too short for its plan. Exit status 2, and no product verdict |
| `controller` | The runner itself failed. Causes include an exhausted bound of its own, an incomplete event recording, a container from an unrecorded image, an incomplete action trace or a sampling gap, a load that broke its declared pacing, and a reporting failure |
| `observation` | An observation the verdict needs could not be made, such as an output boundary that never stabilized or a link probe that failed. It establishes no product failure |
| `injection` | A fault did not take effect as planned, could not be verified, or would have broken its policy. Examples are a dry run that selected another container, rules that do not match their plan, an ineffective or unhealable network fault, a pause outside its interval, and a role that moved before the fault |
| `product` | Nervix violated a contract the scenario verifies |
| `diagnostic` | On a diagnostic image: a deadlock finding, missing, partial, invalid or unbounded evidence, or evidence of another selection; see [Diagnostic Images](#diagnostic-images) |
| `unclassified` | A failure outside every classified check. An example is a bound reached during graph installation or placement, after startup and before the scenario's own checks begin; another is a run expected to fail that passed. It establishes no product failure |

A failed run keeps `results/finding.json` when it is one of these scenarios:

- a crash, pause, partition or degraded-link run
- a recovery, backup-fault or fresh-cluster restore run
- a stateful, domain-time, mixed, graceful-stop, stopped-intake, stopped-poll, stopped-requests,
  stopped-confirmations, stopped-retry, paused-subscriber, kept-connections, kept-records, crowded-relays, many-rows,
  crowded-links or crowded-sender run
- a [node-settings](#node-setting-changes) run
- a [drained-expiry](#drained-expiry) run

Every diagnostic failure keeps one too. It holds:

- the category and the phase
- the exit status
- the image ID and the image reference, pinned by digest when one is available
- the tool images
- a reproducer command
- the evidence paths that explain the failure

A failed baseline, backup, backup-cycles or rolling-restart run writes no finding yet, so a suite
also lists it as unclassified. [Cluster Chaos 33](https://app.clickup.com/t/86bc9dkk2) owns classifying them.

Two kinds of violation are handled differently:

- **Findings.** A violation that leaves the experiment meaningful is recorded as a finding, and the
  run continues through healing, recovery and the final ledger, so that it keeps every violation it
  can observe. It then exits nonzero with the findings listed. Examples are a quorum that does not
  commit, an unexpected acknowledgement, an applied entry past an isolation boundary, a failover
  away from a healthy node, a missing effect, and a resource limit exceeded. Findings are written
  to one file per family of scenarios:
  - partitions: `results/partition-findings.ndjson`
  - the recovery, backup-fault, fresh-cluster restore, stateful, domain-time, mixed, graceful-stop,
    stopped-intake, stopped-poll, stopped-requests, stopped-confirmations, stopped-retry,
    observed-handoff, moved-partition, moved-rows, interrupted-copy, stale-claim, long-catalog,
    paused-subscriber, state-defaults, slow-replica, kept-connections, kept-records, crowded-relays,
    many-rows, crowded-links, crowded-sender and node-settings scenarios:
    `results/recovery-findings.ndjson`
  - the hostname-handover and drained-expiry scenarios: `results/recovery-findings.ndjson` too
  - degraded links: `degraded/findings.ndjson`
- **Stopping failures.** A failure that makes the later steps meaningless stops the run at once,
  after it records every node's own status. Examples are an ineffective or unremovable fault, no
  majority leader, and no convergence after healing.

| Exit status | Meaning |
| --- | --- |
| 0 | Passed, or failed as the expected failure `--expect-failure` named |
| 1 | Failed, with the category above |
| 2 | Setup error before any product verdict |
| 124 | A bounded command or wait, or the whole-run bound, ran out before the verdict. Also used when emitter output stayed short of the accepted input past its bound, after the exact ledger was written |
| 129, 130, 143 | Interrupted by HUP, INT or TERM. The exit trap still heals, captures and cleans up |

## Budgets And Timing

Every run has a whole-run bound, `--timeout`, and every bounded command and wait is clipped to what
remains of it. A suite passes each entry's budget as that entry's `--timeout`, so a run that
overruns fails by its own bound, with its own diagnostics. An entry's budget funds only its
execution: the suite executes the verifier self-check once, before its first run, within the
preparation its shard's step budget funds, and every run of the suite adopts that check's record.

After the bound, the teardown has a reserve of 15 minutes. Every teardown step is bounded on its own
and together they fit the reserve, which the live event subscriber also outlives the bound by. The
manifest records `timeout_seconds`, `teardown_reserve_seconds` and the measured `teardown_seconds`.

The controller's own bounds:

| Operation | Bound |
| --- | --- |
| Nervix image pull, when not local | 180 s, once |
| Image-package predicate, its inspection | 30 s, 20 s |
| Pumba version and Docker access dry run | 30 s each |
| Network preflight; its rules inspection | 120 s; 30 s |
| Verifier self-check, once for a suite or a standalone run | 600 s |
| Broker readiness | 90 s |
| Each node's readiness and listeners; every node in `SHOW CLUSTER STATUS` | 120 s; 120 s |
| Startup status publication | 30 s |
| Each owner after placement | 60 s |
| Settled public role before a crash or pause | 30 s |
| Consumer offsets at the input boundary | 120 s |
| Output containing the accepted input | 120 s; `--drain-seconds` for degraded links |
| Output stability window | 30 s |
| Final ingestor-boundary query of a recovery scenario | 60 s |
| Docker launch of an ICMP helper, transfer receiver, Pumba dry run or injector | 60 s |
| ICMP sample; link transfer; helper log read and removal | 30 s; 90 s; 20 s each |
| Deadlock evidence qualification | 300 s in all, at most 60 s per file |
| Exit-trap network healing; exit-trap cleanup | 180 s; 90 s |

The product bounds a scenario requires are listed with each scenario: survivor election, owner
relocation, delivery during an outage, returning listeners, settlement, catch-up and clock
replacement. None of the controller's bounds widens them.

Runtime timing is not deterministic. Linux scheduling, Docker's container starts, Raft elections,
gossip's failure detection, Kafka rebalances and the outcomes of random packet loss all vary from
run to run, and a loaded worker stretches all of them at once. The suite applies three rules:

- A wait for something to happen is bounded generously, because the wait ends as soon as the
  condition holds.
- An assertion that something did not happen measures a delay from a recorded event rather than
  gating on a window.
- A suite budget is about two and a half times the duration first measured on the CI worker, rounded
  up and at least three minutes. A 30-minute mixed run gets 60 minutes, its own default bound.

A run that ends on the runner's own budget is never a product verdict. [Cluster Chaos
53](https://app.clickup.com/t/86bcdkckc) owns sizing those budgets for loaded workers.
Measurements on a diagnostic image are not product performance evidence.

When every run still executed its own verifier self-check, the check took 139 to 164 seconds of
each run on GitHub-hosted workers in the nightly soak of 22 October. That is about two thirds of
the four-minute `stale-follower` entry, which then reached its bound in its last phase on both
images, although its recovery had already passed. A suite therefore proves the verifiers once
and keeps that preparation out of every entry's budget.

Suite budgets are sized for one suite on a dedicated CI worker. A standalone `just chaos run` still
executes its own check within its whole-run bound. On a shared or loaded host the check and the
run's own work both stretch, so a standalone run given a short `--timeout` can reach its bound and
fail with exit status 124. Such a failure is a limit of the host, not a verdict. There are three
remedies:

- run one suite per host
- run the entry through its suite, or alone with `just chaos run` under its larger default bound
- pass a larger `--timeout` to the run

## Artifacts

Each run writes bounded evidence under `ARTIFACTS/RUN_ID/`, by default `target/chaos/<run-id>/`.

| Path | Holds |
| --- | --- |
| `manifest.json` | The run's identity, status, final phase, exit status, image and tool identities, revision, diagnostic selection, network and addresses, loads, scenario settings, artifact limits, timeout and teardown, and any setup error or signal |
| `phases.ndjson` | Every phase entered, with its time |
| `compose.rendered.yaml`, `docker-compose-version.txt`, `pumba-version.txt` | The deployment as Compose rendered it, and the tool versions |
| `fixtures/` | The generated records and every graph and guest the run installed |
| `public/` | Every packaged-CLI command and its output: domain and graph creation, placements, descriptions, cluster status and metrics |
| `traffic/` | Accepted input, observed output, every Kafka end-offset read, the output-boundary polls, consumer groups, load timestamps and producer results |
| `results/` | The verdicts: the scenario's result and progress, the ledger, the output boundary, load pacing, container images, a diagnostic run's evidence verdict, `finding.json`, and the symptoms of a scenario whose verdict names them, `symptoms.json`. Also the verifier self-check's output, `verifier-self-test.txt`, and in a run of a suite the record it adopted, `verifier-self-check.json` |
| `diagnostics/` | The live event recording and its bounds, container inspection, Compose logs (a fresh-cluster restore adds `fresh-compose-ps.json` and `fresh-compose.log` for its second project), the image-package and startup-status records, preflight and healing records, cleanup output. Also `verifier-self-test/`, the evidence of a [verifier self-check](#the-verifier-self-check) that did not pass or left something behind |
| `backup/`, `backup-cycles/`, `backup-fault/`, `restore-fresh/`, `restore-fault/`, `restore-volume/`, `restarts/`, `crash/`, `pauses/`, `partitions/`, `degraded/`, `stale/`, `former-owner/`, `restart/`, `capability-roll/`, `parameter-return/`, `parameter-live/`, `prerequisite-refusal/`, `credential-renewal/`, `stateful/`, `domain-time/`, `graceful-stop/`, `stopped-intake/`, `stopped-poll/`, `replaced-owner/`, `returned-replica/`, `missed-move/`, `missed-inherited-move/`, `missed-rows/`, `lost-list-owner/`, `surviving-copy/`, `missing-copy/`, `equal-copies/`, `replaced-replica/`, `restarted-replica/`, `blocked-replica/`, `stopped-owner/`, `bound-group-stop/`, `replaced-state/`, `resumed-owner/`, `lost-relay-owner/`, `observed-handoff/`, `moved-partition/`, `moved-rows/`, `interrupted-copy/`, `stale-claim/`, `long-catalog/`, `traded-keys/`, `new-keys/`, `grown-topic/`, `twice-grown-topic/`, `grown-timers/`, `restarted-partition/`, `reset-moving-keys/`, `backup-moving-keys/`, `stopped-requests/`, `stopped-confirmations/`, `stopped-retry/`, `iceberg-commit-drop/`, `snowflake-appends/`, `bigquery-renewal/`, `paused-subscriber/`, `state-defaults/`, `slow-replica/`, `kept-connections/`, `kept-records/`, `altered-instances/`, `wasm-replica-loss/`, `wasm-reset-owner-loss/`, `wasm-change-before-failover/`, `crowded-relays/`, `many-rows/`, `crowded-links/`, `crowded-sender/`, `mixed/` | Each scenario's own evidence, in catalog order: `restarts/` belongs to rolling restarts and `restart/` to cluster restarts |
| `node-launch/` | A node-settings run's launch settings: each node's `settings.env` and every change to them in `changes.ndjson` |
| `hostname-handover/` | A [hostname-handover](#hostname-handover) run's plan, routes, posts, answers, installed revisions and verdict |
| `drained-expiry/` | A [drained-expiry](#drained-expiry) run's placement, outage, plan of the steps, readings, counters, observer transcripts and verdicts |
| `deadlock/` | A diagnostic run's per-node evidence files, their inspections and qualifications, in `node-N/` for the run's nodes and `fresh-N/` for a fresh-cluster restore's |
| `tls/` | The run's certificates. The private keys are removed when the run ends, and with them the access tokens of a [snowflake-appends](#snowflake-appends) run and the mark of a [bigquery-renewal](#bigquery-renewal) run's tokens |
| `storage/` | The nodes' own filesystems of an [iceberg-commit-drop](#iceberg-commit-drop) or [slow-replica](#slow-replica) run, which cleanup unmounts and removes |

The manifest's `artifact_limits` record the bounds that keep a run directory small:

- 1,000 fixture records; 20,000 for mixed instability
- 2 MiB of Compose log per container file, two files each
- 64 MiB of Docker events
- 1 MiB of metrics per node
- 2 MiB of restart log and 1 MiB of observer log per restart

A suite writes one directory per run inside its own directory; see [Suites](#suites).

## Cleanup, Signals And Interruption

On a normal exit, a failure, a timeout or a catchable signal, the exit trap first ends every fault
the run still holds:

- **Pauses.** It unpauses every paused run-owned container, including when Pumba failed.
- **Network faults.** It stops the injectors and removes any Pumba-owned qdisc or INPUT rule left on
  a node, within 180 seconds. Stopping the injector of a graceful stop's acknowledgement gate
  removes the gate from the broker.
- **Stopped nodes.** It starts every node container a restart or recovery case still held stopped.
- **Mixed runs.** A mixed run first stops its sampler and every pause it still waits for, then
  unpauses every node, heals every network fault and starts every stopped node.

The trap then captures diagnostics, removes the labeled resources within 90 seconds, and removes the
private keys. `--keep` retains the resources for interactive diagnosis and prints the cleanup
command:

```bash
just chaos cleanup --run-id <run-id>
just chaos cleanup --run-id <run-id> --evidence target/chaos/<run-id>-leftovers
```

A controller killed before its trap ran leaves its resources behind, and its event subscriber exits
on its own 15 minutes after the run's bound. `just chaos cleanup` removes those resources, including
Pumba sidecars left joined to run-owned containers. With `--evidence DIR`, it works in this order:

1. It captures what the run left behind: the listing and inspection of every container, network and
   volume carrying the run's label, and the last 2 MiB of each container's log.
2. It removes them.
3. It lists the label again to confirm that nothing survived.

A container that was exiting while its removal ran can still hold its network. Cleanup therefore
removes whatever the listing still finds, in at most three rounds two seconds apart, and fails only
when the last listing still finds something. `cleanup.json` in `DIR` records what was removed, the
rounds taken and what remained. A run that left nothing gets no evidence directory.

### The Verifier Self-Check

A standalone run executes its verifier self-check the way a suite executes the one check of all its
runs. The check leads a session of its own in the background. Its 600-second bound, or the run's
remaining timeout when that is shorter, ends it with one TERM to the check's process group and
kills `tests/self-test.sh` five seconds later if it still executes. A signal to the controller while
the check executes reaches the check as one TERM through the same bound. The bound exits with
`tests/self-test.sh`, which ends at once on TERM, while the parts of the check still run their own
exit work, and a part can leave the group. The controller therefore kills whatever is left of the
check's session once the bound has exited. No bound changed.

The parts of the check give Docker resources run labels of their own, such as the network and
namespace owners of the rate-probe self-test, `rate-probe-check-<pid>-<n>`, and the noise volumes of
its stalled-launch control, `rate-probe-check-<pid>-<n>-noise`. Each part records its
label in `run-ids.txt` of the check's evidence directory before it creates anything under it, and
the rate-probe self-test writes its records into `rate-probe/` there as it takes them. However the
check ends, by itself, at its deadline or by a signal, its controller then cleans up every recorded
label as `just chaos cleanup --evidence` does, keeping what it found under `cleanup/<run-id>/`
beside the records, before anything else:

- **A check that did not pass** keeps the records its parts took, the labels and what cleanup found
  under them. A run lists them in its finding.
- **A check that passed** and whose labels owned nothing leaves no evidence directory.
- **A check that passed but left what cleanup cannot remove** fails the run, or the suite, as a
  controller failure in the `verifier self-check` phase, before any other phase or run starts.

The evidence directory is `diagnostics/verifier-self-test/` in a run and `verifier-self-test/` in a
suite. `just test-chaos-verifier-cancellation` holds the production rate probe once its owners exist
and ends the check both ways.

## Diagnostic Images

Every scenario and suite also runs against a Deloxide diagnostic image. That image is a test
artifact built from the same revision as a release image and never published as one. Its server
tracks thread-blocking locks with the detector of [Data-Plane
Concurrency](./data-plane-concurrency.md#diagnostic-deadlock-detection). Build one, or overlay a
diagnostic server of this checkout, built in the Amazon Linux 2023 builder, on an available image,
and run it like any other image:

```bash
just docker-build-diagnostic deloxide-order 23 nervix:diagnostic
just build-chaos-diagnostic-image nervix:diagnostic-local ghcr.io/nervix-io/nervix:al2023-latest deloxide-order
just chaos run leader-crash --image nervix:diagnostic-local
just chaos suite smoke --image nervix:diagnostic-local --binding-image nervix:chaos-client --image-kind deloxide-order
```

A diagnostic image declares its selection, `deloxide`, `deloxide-order` or `deloxide-stress`, in its
`io.nervix.diagnostic.selection` label. Both kinds of image declare their revision in
`org.opencontainers.image.revision`. After resolving the image, the run reads the label and records
the selection and revision in `manifest.json`. It requires the image to package
`nervix-deadlock-report`, and it adds `compose.diagnostic.yaml` to the deployment. Every node then
records its evidence in `deadlock/node-N/` of the run directory, mounted at
`/var/lib/nervix-deadlock` and named by `NERVIX_DEADLOCK_EVIDENCE_DIRECTORY`, so the evidence outlives the
node's container and volume. A fresh-cluster restore adds `compose.fresh-cluster.diagnostic.yaml`
to its second project in the same way. Its nodes record their evidence in `deadlock/fresh-N/`, and
the verdict below counts them beside the run's own nodes. Nothing else of the deployment, the
workload, the faults or the verdicts changes. Fault injection stays external, and no scenario adds a
deadlock hook.

Each process a diagnostic node starts writes one evidence file, `deadlock-PID-TIME.rkyv`, when its
diagnostic run starts, and replaces it after each finding. The run then proceeds in order:

1. Once the event recording is closed, the controller freezes every node that still runs, so no
   process records a finding after its evidence is read.
2. It qualifies each file with the image's own `nervix-deadlock-report`, in a container without a
   network whose only mount is the node's evidence directory, read-only. Each file gets its
   `.inspect.txt` and `.qualify.txt`, and `deadlock/qualification.ndjson` lists every file with its
   size, the tool's exit status and the selection it records.
3. The nodes run again before cleanup.
4. `verify-diagnostic-evidence.sh` writes `results/diagnostic-evidence.json`.

The verdict passes only when all of these hold:

- each node holds exactly one complete evidence file for each start of its container in the
  recording, and no partially written one
- every file is valid evidence of the declared selection and qualifies: it holds no active cycle, no
  unreviewed potential cycle and no loss
- no node container ended with status 3, the end of a process whose detector reported an active
  deadlock, or 4, the end of a failed diagnostic execution
- a node keeps at most 64 files and the run at most 64 MiB of evidence, and the report tool judges
  every file within the 300-second qualification budget, inside the teardown reserve

The result counts the process starts, files and bytes, and the active, potential, unreviewed and
lost findings. A run that otherwise passed fails in phase `diagnostic evidence`, with one of two
categories:

- `diagnostic` for a finding; for missing, partial, invalid or unbounded evidence; or for another
  selection
- `controller` when the recording is incomplete or the tool could not run

An active deadlock or a failed diagnostic execution also classifies an otherwise failed run as
`diagnostic`, because the node it ended explains what the run observed afterwards. A potential cycle
is never approved here: a correction removes the order from the workload, as in the diagnostic lane.

The evidence observes each process up to its end or the freeze:

- A kill, a pause and a graceful stop each end a process without a flush barrier, so a finding the
  detector had not yet delivered is not in the evidence.
- The detector observes only Nervix's tracked thread-blocking locks. Tokio's locks and channels,
  atomic protocols and network waits keep their own Shuttle, Loom, Turmoil and chaos evidence.
- A qualifying run proves no untracked path free of deadlocks.

## Suites

A suite is a named selection of runs from `suites.json`. CI and a developer start it with the same
command, against an already built image.

```bash
just chaos suite list
just chaos suite smoke --image ghcr.io/nervix-io/nervix@sha256:<digest> --binding-image ghcr.io/nervix-io/nervix@sha256:<binding-digest>
just chaos suite soak --image ghcr.io/nervix-io/nervix@sha256:<digest> --shard 6
just chaos suite soak --image nervix:al2023 --entry partition-leader --entry stale-follower
just chaos suite smoke --image nervix:diagnostic --binding-image nervix:chaos-client --image-kind deloxide-order --image-revision "$(git rev-parse HEAD)"
```

### Catalog

Each entry is one `just chaos run` command with its arguments, a budget in minutes and a shard,
which is the unit one CI job runs. An entry may also carry a note. The suite's `ci_reserve_minutes`
is 21.

The `smoke` suite runs in seven shards:

| Shard | Entry | Command | Budget (min) |
| ---: | --- | --- | ---: |
| 1 | `baseline-3` | `baseline --nodes 3` | 4 |
| 1 | `leader-crash-3` | `leader-crash --nodes 3` | 7 |
| 1 | `partition-follower` | `partition-recovery --case follower` | 9 |
| 1 | `relocate-leader-loss` | `relocate-leader-loss` | 30 |
| 1 | `credential-renewal` | `credential-renewal` | 8 |
| 1 | `repartition-holder-crash-after-claim` | `repartition --fault holder-crash-after-claim` | 20 |
| 1 | `lifetimes-fill-3-owner-crash` | `lifetimes --nodes 3 --fault owner-crash --fill-data` | 25 |
| 2 | `endpoints-1` | `endpoints --nodes 1` | 10 |
| 2 | `cbor-decimal-1` | `cbor-decimal --nodes 1 --records 15` | 6 |
| 2 | `endpoints-3-owner-crash` | `endpoints --nodes 3 --fault owner-crash` | 12 |
| 2 | `prometheus-exposition` | `prometheus-exposition --nodes 3` | 10 |
| 3 | `lifetimes-3-owner-crash` | `lifetimes --nodes 3 --fault owner-crash` | 25 |
| 3 | `window-result` | `window-result --nodes 3` | 8 |
| 3 | `window-terminal` | `window-terminal --nodes 3` | 20 |
| 4 | `stateful-partitions-3-owner-crash` | `stateful --nodes 3 --state-partitions 4 --fault owner-crash` | 25 |
| 4 | `repartition-holder-crash` | `repartition --fault holder-crash` | 20 |
| 5 | `binding-endpoints-1` | `binding-endpoints --nodes 1 --fault none` | 10 |
| 5 | `binding-endpoints-3-owner-stop` | `binding-endpoints --nodes 3 --fault owner-stop` | 12 |
| 5 | `binding-endpoints-3-owner-crash` | `binding-endpoints --nodes 3 --fault owner-crash` | 12 |
| 5 | `binding-endpoints-1-cluster-restart` | `binding-endpoints --nodes 1 --fault cluster-restart` | 12 |
| 6 | `ingestor-metrics-owner-crash` | `ingestor-owner-crash --connector-metrics --nodes 3 --records 3` | 10 |
| 6 | `emitter-metrics-owner-crash` | `emitter-owner-crash --connector-metrics --nodes 3` | 10 |
| 6 | `inspection-partitions-3-owner-crash` | `stateful --nodes 3 --state-partitions 4 --fault owner-crash --inspect-state` | 30 |
| 7 | `capability-roll` | `capability-roll` | 10 |
| 7 | `parameter-return` | `parameter-return` | 9 |
| 7 | `parameter-live` | `parameter-live` | 7 |
| 7 | `prerequisite-refusal` | `prerequisite-refusal` | 10 |

`relocate-leader-loss`, the chaos reproduction of [Desired Placement
02](https://app.clickup.com/t/86bd72dbk), joins shard 1 with an estimated 30 minutes: six rounds,
each a placement, two bursts, a move, a leader kill with its eight-second outage and restart, and
two settlements, followed by the settlement of both sources. Its note says the budget awaits its
first CI measurement, which replaces it with two and a half times the measured duration.

Shard 7 is the rolling-change qualification of [node settings](#node-setting-changes). Its budgets
are estimates made before the first CI run, scaled from the measured `rolling-restart-3` and
`stale-follower` entries whose graceful stops, starts and settlements they repeat; each entry's note
says so. The first runs on the CI worker replace them with two and a half times the measured
durations.

The `intake-recovery` suite selects two existing recovery entries on one shard. It checks spread
ingestor ownership after a node crash and persisted state after a single-node cluster restart.
It keeps each scenario's assertions and budget and runs the same controller and verifier checks
as the larger suites. Select `intake-recovery` in a manual Chaos workflow run, or run
`just chaos suite intake-recovery --image REPOSITORY@sha256:DIGEST`.

| Shard | Entry | Command | Budget (min) |
| ---: | --- | --- | ---: |
| 1 | `ingestor-instances-owner-crash` | `ingestor-instances-owner-crash` | 7 |
| 1 | `stateful-1-cluster-restart` | `stateful --nodes 1 --fault cluster-restart` | 22 |

The `soak` suite runs every delivered scenario, topology, case, profile and fault, in eighteen
shards:

| Shard | Entries, with budgets in minutes |
| ---: | --- |
| 1 | `mixed-seed-42` (seed 42, `preserve-quorum`, 30 minutes) 60; `baseline-1` 3; `baseline-3` 4; `cluster-restart-1` 6; `cluster-restart-3` 7; `drained-expiry` 12; `correlator-takeover` 15; `stopped-intake-1` 10; `moved-branch` 15; `wasm-replica-loss` 15 |
| 2 | `mixed-seed-45` (seed 45, `temporary-quorum-loss`) 60; `relocated-chain` 15; `leader-crash-1` 6; `leader-crash-3` 7; `follower-crash` 5; `relocate-leader-loss` 30; `grown-topic` 12; `second-growth` 12; `twice-grown-topic` 12; `grown-timers`, `restarted-partition` 12; `observed-handoff` 12; `kept-records` 12; `reset-moving-keys` 12 |
| 3 | `mixed-seed-136` (seed 136, `temporary-quorum-loss`) 60; `ingestor-owner-crash` 6; `ingestor-instances-owner-crash` 7; `emitter-owner-crash` 5; `stale-follower` 4; `former-owner-restart` 10; `kept-connections-3` 15; `wasm-reset-owner-loss` 15; `wasm-change-before-failover` 12 |
| 4 | `mixed-rotating-preserve` 60; `rolling-restart-1` 5; `rolling-restart-3` 7; `backup-1` 4; `backup-3` 4; `paused-endpoint-1` 12; `kept-connections-1` 12; `moved-branch-holder-crash` (`--fault holder-crash`) 15; `lifetimes-fill-3-owner-crash` (`--fault owner-crash --fill-data`) 25 |
| 5 | `mixed-rotating-temporary` 60; `mixed-burst-loss-leader-peer` 15; `pause-resume` 14; `database-failure-node-volume` (`--fault node-volume`) 20; `equal-copies` 10; `moved-timers` 12; `kept-records-clean` (`--kept-records-session clean`) 12; `altered-instances` 10 |
| 6 | `partition-follower` 9; `partition-asymmetric` 7; `partition-leader` 7; `partition-quorum-loss` 8; `degraded-delay`, `degraded-jitter`, `degraded-random-loss`, `degraded-burst-loss`, `degraded-rate-limit`, `degraded-combined` 10 each; `paused-subscriber` 12; `state-defaults` 8; `stopped-rate-limit` 10; `stopped-poll-1` 10 |
| 7 | `domain-time-1` 7; `domain-time-1-cluster-restart` 8; `domain-time-3` 7; `domain-time-3-cluster-restart` 10; `domain-time-3-voter-crash` 12; `domain-time-3-voter-pause` 20; `domain-time-3-voter-stop` 15; `paused-endpoint-3` 12; `stopped-poll-3` 12; `stopped-confirmations` 12; `stale-claim` 15; `missed-inherited-move` 15 |
| 8 | `stateful-1` 20; `stateful-1-cluster-restart` 22; `stateful-3` 20; `stateful-3-owner-crash` 20; `stopped-intake-3` 12; `hostname-handover` 12; `moved-partition` 12; `long-catalog` 10; `snowflake-appends-1` 12 |
| 9 | `stateful-3-owner-pause` 20; `stateful-3-owner-partition` 25; `stateful-3-cluster-restart` 22; `domain-time-3-voter-partition` 25; `crowded-relays` 12; `many-rows` 12; `lost-relay-owner` 12; `prometheus-exposition` 10; `missed-move` 15 |
| 10 | `backup-cycles-1` 10; `backup-cycles-3` 12; `restore-into-fresh-cluster` 12; `backup-under-owner-crash` 14; `restore-under-leader-crash` 12; `restore-under-owner-crash` 11; `restore-staging-volume` 11; `traded-keys` 12; `stopped-requests-3` 12; `crowded-links` 12; `surviving-copy` 10; `blocked-replica` 12 |
| 11 | `backup-under-leader-crash` 14; `backup-under-partition` 15; `rolling-restart-during-backup-stream` 20; `restore-under-leader-partition` 20; `restore-reclamation-under-owner-crash` 19; `iceberg-commit-drop-3` 8; `replaced-owner` 15; `slow-replica` 12; `snowflake-appends-3` 15; `elasticsearch-rollover` 8 |
| 12 | `endpoints-1` 10; `endpoints-1-cluster-restart` 12; `endpoints-3` 10; `endpoints-3-owner-crash`, `endpoints-3-owner-partition`, `endpoints-3-cluster-restart` 12 each; `repartition-group-claimant-crash` (`--partitioning inherited-group --fault claimant-crash`) 21; `database-failure-consensus-volume` (`--fault consensus-volume`) 20; `relay-holds` 20; `resumed-owner` 12; `stopped-timers` 12; `unplaced-reader` 10 |
| 13 | `lifetimes-1` 20; `lifetimes-1-cluster-restart` 22; `lifetimes-3` 22; `repartition-inherited-holder-crash` (`--partitioning inherited --fault holder-crash`) 20; `returning-branch` 15; `replaced-state` 12; `crowded-sender` 15 |
| 14 | `lifetimes-3-owner-crash`, `lifetimes-3-owner-partition`, `lifetimes-3-cluster-restart` 25 each; `repartition-sequential-group-holder-crash` (`--partitioning inherited-group --growth sequential --fault holder-crash`) 23; `moved-rows` 12; `credential-renewal` 8; `missing-copy` 10; `moved-branch-claimant-loss` (`--fault claimant-loss`) 15; `restarted-replica` 12; `rate-limit-skip` 10; `rate-limit-pause` 10; `full-staging-3` 12 |
| 15 | `stateful-partitions-3-owner-crash` 25; `inspection-partitions-3-owner-crash` 30; `alteration-handover` 12; `repartition-holder-crash` 20; `iceberg-commit-drop-1` 8; `held-rows` 12; `replaced-replica` 10; `interrupted-copy` 15; `full-staging-1` 12 |
| 16 | `binding-endpoints-1` 10; `binding-endpoints-3-owner-stop`, `binding-endpoints-3-owner-crash`, `binding-endpoints-1-cluster-restart` 12 each; `key-failures` 10; `repartition-claimant-crash` 21; `repartition-sequential-leader-crash` (`--partitioning inherited --growth sequential --fault leader-crash`) 20; `backup-moving-keys` 12; `node-file-failure` 12; `missed-rows` 15; `bound-group-stop` 12 |
| 17 | `ingestor-metrics-owner-crash`, `emitter-metrics-owner-crash` 10 each; `graceful-stop` 12; `correlator-comparison` 12; `alteration-handover-error-arm` (`--replaces error-arm`) 12; `inspection-3-owner-crash` 30; `repartition-sequential-holder-crash` (`--partitioning inherited --growth sequential --fault holder-crash`) 22; `stateful-3-owner-restart-then-crash` 12; `stopped-owner` 12; `moved-branch-row-claimant-loss` (`--fault row-claimant-loss`) 15 |
| 18 | `capability-roll` 10; `parameter-return` 9; `parameter-live` 7; `prerequisite-refusal` 10; `acknowledgements` 15; `inferencer-errors` 8; `repartition-holder-loss` (`--fault holder-crash --state-replicas 0`) 24; `new-keys` 12; `stopped-requests-1` 12; `returned-replica` 15; `lost-list-owner` 15; `bigquery-renewal` 15 |

A few soak entries need explanation:

- **The rotating entries.** The two rotating mixed entries draw a new seed for every run, one per
  policy, and record it.
- **Seed 136.** It crashes a voter inside the crash of the bootstrap node. That exercises the
  recovered-peer contact path when the bootstrap name no longer resolves.
- **`mixed-burst-loss-leader-peer`.** It runs the one-step plan in
  `fixtures/mixed-burst-loss-leader-peer.json`: burst loss from the leader to one follower, which
  moved leadership to that follower and left the old leader behind the quorum in seed 993081495.
- **`graceful-stop`.** The chaos reproduction of [Graceful Lifecycle
  01](https://app.clickup.com/t/86bd1fxwd), so a stop that cuts records cannot return unnoticed.
  It joins the lightest shard with 12 minutes. On a developer worker, runs against the image of
  the base revision took under six and a half minutes without the verifier self-check, which a
  suite runs once for every entry. Nearly four of them went to the wait for the records the stop
  cut to rest once more and arrive, which an image whose stop is graceful does not need, so the
  budget holds either image with room to spare. The first runs on the CI worker against the image
  of the fix measure it again.
- **`stopped-intake-1` and `stopped-intake-3`.** The chaos reproduction of [records lost by a
  `STOP` while their ingestor held them](https://app.clickup.com/t/1k5v1m793x2), on one node and on
  three, so a stop that leaves them behind cannot return unnoticed. They join shards 1 and 8, two
  of the lightest, with 10 and 12 minutes. On a loaded developer worker, runs against an image with
  the defect took under three minutes each and runs against the image of the fix under four, both
  without the verifier self-check, which a suite runs once for every entry. About twenty seconds of
  that is the route's own computing, which a CI worker does more slowly, so the budgets hold a
  worker about three times slower. The first runs on the CI worker against the image of the fix
  measure them again.
- **`stopped-poll-1` and `stopped-poll-3`.** The chaos reproduction of [records lost by a `STOP`
  while their ingestor still read them](https://app.clickup.com/t/1k5v1m794e5), on one node and on
  three, so a stop that leaves them behind cannot return unnoticed. They join shards 6 and 7, two of
  the lightest, with 10 and 12 minutes. On a developer worker, a run on one node against an image
  with the defect took under three minutes without the verifier self-check, which a suite runs once
  for every entry. About six seconds of that is the ingestor's own decoding, which a CI worker
  does more slowly, so the budgets hold a worker several times slower. The first runs on the CI
  worker against the image of the fix measure them again.
- **`correlator-comparison`.** The chaos reproduction of [Error Handling
  06](https://app.clickup.com/t/86bd54e26), so a correlator that loses its waiting records or
  refuses its pairs cannot return unnoticed. It joins shard 17 with 12 minutes. On a developer
  worker, runs against the image of the fix took under eight minutes, of which about three and a
  half went to the verifier self-check that a suite runs once for every entry. Runs against the
  image of the base revision took under ten, more than five of them the wait for sources that never
  settle there, so the budget holds either image. The first runs on the CI worker against the image
  of the fix measure it again.
- **`relocate-leader-loss`.** The chaos reproduction of [Desired Placement
  02](https://app.clickup.com/t/86bd72dbk), so a move that a leader loss leaves half done, or
  answers wrongly, cannot return unnoticed. It joins the lightest soak shard, 2, with the 30
  minutes its smoke entry estimates, until the first runs on the CI worker measure it.
- **`replaced-state`.** The chaos reproduction of [State Replication: Go on copying a graph node's
  list of branches after a schema change is taken back](https://app.clickup.com/t/1k5v1m797qv), so a
  copy that stops when a graph node's state is replaced cannot return unnoticed. It joins shard 13,
  the lightest, with 12 minutes. On a loaded developer worker, a run against an image with the defect
  took under seven minutes without the verifier self-check, which a suite runs once for every entry. A
  run against the image of the fix takes the same steps. The first runs on the CI worker measure it
  again.
- **`correlator-takeover`.** The chaos reproduction of [State Replication
  04](https://app.clickup.com/t/1k5v1m77hfz), so a correlator that loses its waiting records with
  its node cannot return unnoticed. It joins the lightest shard with 15 minutes. The first runs on
  the CI worker against the image of the fix measure it again.
- **`held-rows`.** The chaos reproduction of [State Replication
  03](https://app.clickup.com/t/1k5v1m77hfx), so a lost node that takes a reorderer's rows with it
  cannot return unnoticed. It joins soak shard 15, one of the lightest, with 12 minutes. On a
  developer worker, a run against the image of the base revision took under four and a half minutes
  without the verifier self-check, which a suite runs once for every entry. More than two of them
  went to the time the reorderer holds its rows, which no image shortens. The first runs on the CI
  worker measure it again.
- **`resumed-owner`.** The chaos reproduction of [Let a server hand over a junction together with
  the relay it writes into while the junction still holds a
  record](https://app.clickup.com/t/1k5v1m797qr), so a node that closes a relay before the rows
  meant for it have left cannot return unnoticed. It joins soak shard 12, the lightest, with 12
  minutes. On a loaded developer worker, runs against images with the defect took five and a half
  to six and a quarter minutes without the verifier self-check, which a suite runs once for every
  entry. Two of them went to the wait for orders that never arrive there. The first runs on the CI
  worker against the image of the fix measure it again.
- **`lost-relay-owner`.** The chaos reproduction of [Loop-Free Graph
  11](https://app.clickup.com/t/1k5v1m79b1a), so a forced-recovery swap that stalls behind a dead
  relay owner and refuses waiting records cannot return unnoticed. It joins soak shard 9 with 12
  minutes; the first runs on the CI worker measure it again.
- **`relocated-chain`.** The chaos reproduction of [Keep every row when one RELOCATE moves two graph
  nodes that feed each other](https://app.clickup.com/t/1k5v1m78y2z), so a planned move that leaves
  rows behind cannot return unnoticed. It joins the lightest shard with 15 minutes. On a developer
  worker, runs against an image that still has the defect took under eleven minutes without the
  verifier self-check, which a suite runs once for every entry. About two of them went to moves that
  wait for their 30-second limit there. The first runs on the CI worker measure it again.
- **`drained-expiry`.** The chaos reproduction of [Graceful Lifecycle
  12](https://app.clickup.com/t/86bd1jvtg), so a branch that expires while it holds records cannot
  return unnoticed. It joins the lightest shard, 1, with 12 minutes. On a developer worker, a run
  against the image of the base revision took under seven and a half minutes without the verifier
  self-check, which a suite runs once for every entry. Nearly four of them went to waits for
  branches and sources that never settle there, so the budget holds either image. The first runs on
  the CI worker against the image of the fix measure it again.
- **`moved-partition`.** The chaos reproduction of [Branch Ownership
  16](https://app.clickup.com/t/1k5v1m794te), so a planned move that forgets the branches beginning
  meanwhile cannot return unnoticed. It joins shard 8, the lightest, with 12 minutes. On a busy
  developer worker, a run against an image that still has the defect took under four minutes
  without the verifier self-check, which a suite runs once for every entry. The first runs on the CI
  worker against the image of the fix measure it again.
- **`moved-rows`.** The chaos reproduction of [Partition moves: Keep a relay row that arrives while
  its new partition is itself being moved](https://app.clickup.com/t/1k5v1m797uw), so a drain that
  loses a relay's rows during a partition count change cannot return unnoticed. It joins shard 14,
  one of the lightest, with 12 minutes. On a busy developer worker, runs took about four minutes
  without the verifier self-check, which a suite runs once for every entry. The first runs on the CI
  worker measure it again.
- **`interrupted-copy`.** The chaos reproduction of [State Replication: Ask again for a copy or a
  moved branch's state when the connection breaks on the
  way](https://app.clickup.com/t/1k5v1m79atb), so a replica that gives its copy up when the link
  breaks cannot return unnoticed. It joins shard 15, one of the lightest, with 15 minutes. On a busy
  developer worker, a run against the image of the base revision took twelve and a half minutes, six
  and a half of them for the verifier self-check that a suite runs once for every entry, and two for
  copies that never come there. The first runs on the CI worker against the image of the fix measure
  it again.
- **`stale-claim`.** The chaos reproduction of [Partition moves: Fetch a moved branch's state from
  the server its old partition moved to](https://app.clickup.com/t/1k5v1m79bpm), so a stale
  partition claim that finishes after its own partition left cannot overwrite a newer replica copy.
  It joins shard 7, the lightest, with an estimated 15-minute budget until measured on CI.
- **`long-catalog`.** The chaos reproduction of [State Replication: Copy every branch of a quiet
  graph node to a new replica, however many there are — today it stops after 64 pages of the owner's
  list](https://app.clickup.com/t/1k5v1m79at8), so a replacement replica that stops after its first
  catalog page limit on a quiet graph node cannot return unnoticed. It joins shard 8, one of the
  lightest, with 10 minutes. On a developer worker, runs took under eight minutes against the image
  of the fix and under nine and a half against the base revision, about five to six of those minutes
  for the standalone verifier self-check that a suite runs once for every entry. The first runs on
  the CI worker measure it again.
- **`moved-branch`.** The chaos reproduction of [Partition moves: Ask the holder to forget a claimed
  key only after the claimant has persisted a lifecycle that names
  it](https://app.clickup.com/t/1k5v1m793x6), so a partition change that loses readings when a node
  crashes right after a move cannot return unnoticed. It is also the one of [Partition moves: Keep
  window readings from moved branches when every server
  restarts](https://app.clickup.com/t/1k5v1m799fp), so a healthy node that its peers cannot call
  because its name was missing a moment ago cannot either. It joins shard 1 with 15 minutes. On a
  developer worker, runs against the image of the base revision took up to 7 minutes 8 seconds, about
  four of them for the verifier self-check that a suite runs once for every entry. The first runs on
  the CI worker against the image of the fix measure it again.
- **`moved-branch-holder-crash`.** The chaos reproduction of [Partition moves: Let a partition save
  that it gave a key away before it confirms the forget](https://app.clickup.com/t/1k5v1m7946v), so a
  partition that brings a moved branch back when its server restarts cannot return unnoticed. It
  joins shard 4, one of the lightest, with 15 minutes. On a loaded developer worker, a run against
  an image that still has the defect takes about twelve minutes, more than four of them for the
  verifier self-check that a suite runs once for every entry, and two for a partition change that
  cannot finish there. The first runs on the CI worker against the image of the fix measure it
  again.
- **`moved-branch-claimant-loss`.** The chaos reproduction of [Partition moves: Let a holder forget
  a claimed key only once the claimant's replicas hold its state
  too](https://app.clickup.com/t/1k5v1m7944m), so a branch that has just moved cannot be lost
  unnoticed together with the one server that has it. It joins shard 14, one of the lightest, with
  15 minutes. On a loaded developer worker, a run against an image that still has the defect takes
  under four minutes, and the verifier self-check that a suite runs once for every entry another
  five. The first runs on the CI worker against the image of the fix measure it again.
- **`moved-branch-row-claimant-loss`.** The chaos reproduction of [Partition moves: Keep a relay's
  row in its old partition until the new partition's replicas have saved
  it](https://app.clickup.com/t/1k5v1m79n05), so a relay's row that its replica has only in memory
  cannot be lost unnoticed together with the server of its new partition. It joins shard 17, the
  lightest, with 15 minutes. On a loaded developer worker, a run against an image that still has the
  defect takes about three minutes, and the verifier self-check that a suite runs once for every
  entry another six. The first runs on the CI worker against the image of the fix measure it again.
- **`replaced-owner`.** The chaos reproduction of [Keep a former owner's last list of branches in its
  own time as owner](https://app.clickup.com/t/1k5v1m796fb), so a node that returns as a replica and
  takes its own outdated list of branches for the newest one cannot return unnoticed. It joins shard
  11, the lightest, with 15 minutes. On a developer worker, the run against the image of the base
  revision took twelve minutes. Five of them went to the verifier self-check, which a suite runs
  once for every entry, and two to the wait for a result that never arrives there. The first runs on
  the CI worker against the image of the fix measure it again.
- **`relay-holds`.** The chaos reproduction of [Relay Capacity
  02](https://app.clickup.com/t/86bd1z226), so a relay that refuses the batches waiting for it
  during a planned operation cannot return unnoticed. It joins soak shard 12, the lightest one,
  with 20 minutes. On a developer worker, a run against the image of the base revision took eight
  minutes without the verifier self-check, which a suite runs once for every entry. The first runs
  on the CI worker measure it again.
- **`returned-replica`.** The chaos reproduction of [State Replication: Give a returned server the
  current list of branches before it takes a graph node
  over](https://app.clickup.com/t/1k5v1m798da), so a node that takes a window over again and drops
  the rows of a branch that began while it was away cannot return unnoticed. It joins shard 18, one
  of the lightest, with the 15 minutes of `replaced-owner`, whose steps it repeats.
- **`surviving-copy`, `missing-copy`, `replaced-replica` and `equal-copies`.** The chaos
  reproductions of the defects [Sync 01](https://app.clickup.com/t/1k5v1m78mnb) repairs. With them,
  neither a replica that saves its copies under an earlier history of their owner, nor a graph node
  that stays without the copies the cluster promises, nor an owner that restarted and leaves a new
  replica without its branches, nor a recovery that takes two equal copies for contradicting ones
  can return unnoticed. They join shards 5, 10, 14 and 15 with 10 minutes each. On a developer
  worker, runs against the image of the base revision took about four minutes without the verifier
  self-check, which a suite runs once for every entry. An image of the fix goes through the same
  steps. The first runs on the CI worker measure them again.
- **`missed-move`.** The chaos reproduction of [Branch Ownership
  19](https://app.clickup.com/t/1k5v1m796cx), so a partition change that deletes a moved branch's
  state on a node that was out of reach cannot return unnoticed. It joins shard 9, the lightest,
  with 15 minutes. On a developer worker, a run against an image that still has the defect
  took eight minutes, more than four of them for the verifier self-check that a suite runs once for
  every entry. The first runs on the CI worker against the image of the fix measure it again.
- **`missed-inherited-move`.** The other chaos reproduction of [Branch Ownership
  19](https://app.clickup.com/t/1k5v1m796cx), so a node that deletes the state of a branch it finds
  in no list, before it has heard from every partition, cannot return unnoticed. It joins shard 7,
  one of the lightest, with 15 minutes. On a developer worker, a run against an image that has the
  defect took eight minutes, more than five of them for the verifier self-check that a suite runs
  once for every entry. The first runs on the CI worker against the image of the fix measure it
  again.
- **`missed-rows`.** The chaos reproduction of [State Tables
  11](https://app.clickup.com/t/1k5v1m79buk), so a `DELETE` that passes over the rows of a branch that
  moved, and still says that it is done, cannot return unnoticed. It joins shard 16, the lightest,
  with 15 minutes. On a developer worker, a run took four to five minutes, and the verifier self-check
  that a suite runs once for every entry took six to eight more. The first runs on the CI worker
  against the image of the fix measure it again.
- **`lost-list-owner`.** The chaos reproduction of [State Tables
  12](https://app.clickup.com/t/1k5v1m79dzb), so a `DELETE` that passes over the row of a moved branch
  after the server keeping its new partition's branch list crashes for good cannot return unnoticed.
  It joins shard 18 with 15 minutes. On a developer worker, runs against the image of the fix took
  about ten minutes each without the verifier self-check, which a suite runs once for every entry.
  The first runs on the CI worker against the image of the fix measure it again.
- **`restarted-replica`.** The chaos reproduction of [Tell a replica about new copies again once it can
  take them](https://app.clickup.com/t/1k5v1m79adn), so a replica that restarts between its two answers
  and then keeps an outdated copy for good cannot return unnoticed. It joins shard 14, one of the
  lightest, with 12 minutes. On a developer worker, a run against an image with the defect took eight
  minutes without the verifier self-check, which a suite runs once for every entry. Three of them went to
  waits for readings and results that never arrive there. The first runs on the CI worker against the
  image of the fix measure it again.
- **`blocked-replica`.** The chaos reproduction of [Offer a new copy to each replica on its
  own](https://app.clickup.com/t/1k5v1m79b3p), so one unreachable replica still listed in membership
  can never again starve checkpoint offers to a healthy replica. It joins shard 10, the lightest
  soak shard (bringing its total from 118 to 130 minutes), with a 12-minute budget. The first runs
  on the CI worker against the image of the fix measure it again.
- **`stopped-owner`.** The chaos reproduction of [Drain placement groups without looping when a drained
  node stays as a replica](https://app.clickup.com/t/1k5v1m79dd3), so a stopping node that leaves a
  window behind and loses the readings it confirmed cannot return unnoticed. It joins soak shard 17,
  the lightest, with 12 minutes. On a developer worker, a run against the image of the base revision
  took three and a half minutes without the verifier self-check, which a suite runs once for every
  entry. The first runs on the CI worker against the image of the fix measure it again.
- **`bound-group-stop`.** The chaos reproduction of [Shutdown: Move the rest of a server's work
  when one group has nowhere to go](https://app.clickup.com/t/1k5v1m79dkc), ensuring that an
  unmovable placement group bound by `REQUIRE NODES` never causes a drain or graceful stop to skip
  unrelated movable units, report `Moved`, and lose confirmed readings on failover. It joins soak
  shard 16 (bringing its total from 121 to 133 minutes) with a 12-minute budget. The first runs on
  the CI worker against the image of the fix measure it again.
- **`traded-keys` and `new-keys`.** The chaos reproductions of [Branch Ownership
  14](https://app.clickup.com/t/1k5v1m793x5). With them, neither a count change that never ends
  because two partitions wait for each other nor a new customer whom a partition refuses for good
  can return unnoticed. They join soak shards 10 and 18, the lightest, with 12 minutes each. On a
  developer worker, runs against the image of the base revision took under six minutes without the
  verifier self-check, which a suite runs once for every entry. In a traded-keys run two and a half
  of them went to waits for readings and an end that never come there. The first runs on the CI
  worker against the image of the fix measure them again.
- **`late-switch`.** The chaos reproduction of [Branch Ownership
  32](https://app.clickup.com/t/1k5v1m79cyn), ensuring that a server switching late to a new
  partition count neither drops first-wave records nor forgets branches created during the switch.
  It joins soak shard 7 with a 12-minute budget.
- **`failed-swap`.** The chaos reproduction of [Branch Ownership
  33](https://app.clickup.com/t/1k5v1m79cz1), ensuring that a moving branch keeps its window when
  its claimant server fails a later step of a partition-count swap, rolls back, and retries. It
  joins soak shard 7 with a 12-minute budget.
- **`grown-topic`.** The chaos reproduction of [Branch Ownership
  24](https://app.clickup.com/t/1k5v1m79ah9), so customers who are forgotten while a Kafka topic grows
  cannot return unnoticed. It joins shard 2 with 12 minutes. The first runs on the CI worker against
  the image of the fix measure it.
- **`twice-grown-topic`, `restarted-partition`.** The chaos reproduction of [Branch Ownership
  34](https://app.clickup.com/t/1k5v1m79d51), so customers whose held branches or materialized rows
  belong to a second partition after two rapid Kafka topic growths cannot be stolen or erased by an
  overtaking third partition. It joins shard 2 with 12 minutes. The first runs on the CI worker
  against the image of the fix measure it.
- **`grown-timers`.** The chaos reproduction of [Branch Ownership
  25](https://app.clickup.com/t/1k5v1m79bca), so timer-driven results from a former partition after a
  Kafka topic grows cannot pin customers there and make their new partition start from nothing. It
  joins shard 2 with 12 minutes. The first runs on the CI worker against the image of the fix measure
  it.
- **`reset-moving-keys`.** The chaos reproduction of [Branch Ownership
  21](https://app.clickup.com/t/1k5v1m797fq), so neither a reset of a WASM processor's state that
  misses customers on their way to another partition, nor the loss of what customers count after they
  came back to a partition, can return unnoticed. It joins shard 2, one of the lightest, with
  12 minutes. On a busy developer worker, a run takes about five and a half minutes without the
  verifier self-check, which a suite runs once for every entry. The first runs on the CI worker
  against the image of the fix measure it again.
- **`backup-moving-keys`.** The chaos reproduction of [Branch Ownership
  20](https://app.clickup.com/t/1k5v1m7974u), so a backup that misses keys on their way between two
  nodes cannot return unnoticed. It joins shard 16, the lightest, with 12 minutes. On a
  developer worker, runs against the image of the base revision took about four and a half minutes
  without the verifier self-check, which a suite runs once for every entry. The first runs on the CI
  worker against the image of the fix measure it again.
- **`paused-endpoint-1` and `paused-endpoint-3`.** The chaos reproduction of [Keep every HTTP
  record while a statement pauses its domain](https://app.clickup.com/t/1k5v1m78y5u), on one node
  and on three, so an endpoint that drops or refuses posts during a pause cannot return unnoticed.
  They join soak shards 4 and 7, the lightest, with 12 minutes each. On a developer worker, runs
  against the image of the base revision took under six minutes, the verifier self-check included.
  The first runs on the CI worker against the image of the fix measure them again.
- **`database-failure-node-volume` and `database-failure-consensus-volume`.** The chaos
  reproduction of [Fatal Stops 02](https://app.clickup.com/t/1k5v1m770mz), on the node database and
  on the consensus database, so a node that keeps running on a local database that refuses writes
  cannot return unnoticed. They join soak shards 5 and 12, the lightest, with 20 minutes each. On a
  developer worker, runs against the image of the fix took 11 to 14 minutes, the verifier self-check
  included. On the CI worker, against the image of the fix, they took 7 minutes 32 seconds and
  6 minutes 52 seconds.
- **`wasm-replica-loss`.** The chaos reproduction of [State Replication
  05](https://app.clickup.com/t/1k5v1m77hg0), so a WASM processor that waits for a replica, and
  loses records with it, cannot return unnoticed. It joins soak shard 1 with 15 minutes. On a
  heavily loaded developer worker, the run against the image of the base revision took ten and a
  half minutes, almost seven of them the verifier self-check, which a suite runs once for every
  entry. The first runs on the CI worker against the image of the fix measure it again.
- **`wasm-reset-owner-loss`.** The chaos reproduction of the second defect [State Replication
  05](https://app.clickup.com/t/1k5v1m77hg0) repairs, so a replica that takes the saves of a reset
  state for ones it already holds, and loses that state with its owner, cannot return unnoticed. It
  joins soak shard 3, one of the lightest, with 15 minutes. On a heavily loaded developer worker,
  the run against the image of the base revision took twelve minutes, about six of them the verifier
  self-check. The first runs on the CI worker against the image of the fix measure it again.
- **`wasm-change-before-failover`.** The chaos reproduction of [State Replication: Keep a WASM
  processor's state when the graph changes before its lost server is
  replaced](https://app.clickup.com/t/1k5v1m79gen), so an unrelated change committed before failover
  cannot advance a lost owner's WASM guest-state generation and discard its replica's checkpoints
  unnoticed. It joins soak shard 3, one of the lightest, with 12 minutes. On a developer worker, the
  red run against the image of the base revision took 8 minutes 40 seconds including the verifier
  self-check.
- **`stopped-requests-1` and `stopped-requests-3`.** The chaos reproduction of [Give an HTTP request
  admitted before a STOP its real answer](https://app.clickup.com/t/1k5v1m7944f), on one node and on
  three, so a stop that cuts a request its endpoint let in cannot return unnoticed. They join soak
  shards 18 and 10, the lightest, with 12 minutes each. On a developer worker, runs against the image
  of the base revision took five to six minutes, about four of them the verifier self-check, which a
  suite runs once for every entry. The first runs on the CI worker against the image of the fix
  measure them again.
- **`iceberg-commit-drop-1` and `iceberg-commit-drop-3`.** The chaos reproduction of [Graceful
  Lifecycle: Settle Iceberg acknowledgements after the outcome is known when an emitter is
  dropped](https://app.clickup.com/t/1k5v1m7901n), on one node and on three, so a sender told that
  records the table holds failed cannot return unnoticed. They join soak shards 15 and 11, the
  lightest, with 8 minutes each. On a developer worker, runs against the release image of the fix
  took about two minutes without the verifier self-check, which a suite runs once for every entry.
  The budget leaves room for a slower CI worker, and the first runs on the CI worker measure them
  again.
- **`snowflake-appends-1` and `snowflake-appends-3`.** The qualification of [Snowflake 02: Connect
  with an access token and append checked batches to an existing
  table](https://app.clickup.com/t/1k5v1m79dcg), on one node and on three, so an emitter that loses,
  repeats or misreports a record while Snowflake's answers break and its graph changes cannot return
  unnoticed. They join soak shards 8 and 11 with 12 and 15 minutes. On a developer worker, runs
  against a release image of the emitter took three to four minutes on one node and about seven on
  three, without the verifier self-check, which a suite runs once for every entry. The first runs on
  the CI worker measure them again.
- **`full-staging-1` and `full-staging-3`.** The chaos reproduction of [Primitives: Decide whether
  the snapshot staging quota, interconnect request subquotas, a peer's incoming queue and the client
  producer budget wait or refuse when full](https://app.clickup.com/t/86bd5y0r2), on one node and on
  three, so a full staging area that costs rows, lookups or a move cannot return unnoticed. They
  join soak shards 15 and 14 with 12 minutes each. On a developer worker, runs against the image of
  the base revision took under eight and under eleven minutes, more than four of them the verifier
  self-check, which a suite runs once for every entry. The first runs on the CI worker against the
  image of the fix measure them again.
- **`paused-subscriber`.** The chaos reproduction for [Find why a rebuilt domain did not deliver one
  branch's row](https://app.clickup.com/t/1k5v1m796cd), so a client that silently misses rows while
  its node is not heard cannot return unnoticed. It joins shard 6, the lightest, with 12 minutes. On a
  developer worker, a run against an image that still has the defect took seven and a half minutes.
  About four of them went to the verifier self-check, which a suite runs once for every entry, and
  one and a half to the wait for rows that never arrive there. The first runs on the CI worker
  against the image of the fix measure it again.
- **`state-defaults`.** The chaos reproduction of [Conversions
  04](https://app.clickup.com/t/1k5v1m78hhd), so a materialized-state default that `CREATE` accepts
  and the run time then refuses cannot return unnoticed. It joins shard 6 with 8 minutes. On a
  developer worker shared with other builds, five runs against the image of the fix took between two
  and a half and just over four minutes without the verifier self-check, which a suite runs once for
  every entry. The run against the image of the base revision took just over five, about three and a
  half of them the wait for sources that never settle there, so the budget holds either image. The
  first runs on the CI worker against the image of the fix measure it again.
- **`slow-replica`.** The chaos reproduction of [WASM State
  2](https://app.clickup.com/t/1k5v1m7969m), so a source that sends a row again while a WASM guest
  still holds it cannot return unnoticed. It joins shard 11 with 12 minutes. On a developer worker
  shared with other builds, the run against the image of the base revision took about three and a half
  minutes without the verifier self-check, which a suite runs once for every entry. The first runs on
  the CI worker against the image of the fix measure it again.
- **`kept-connections-1` and `kept-connections-3`.** The chaos reproduction of [Graceful Lifecycle:
  Keep a WebSocket endpoint's connections through a statement that pauses and rebuilds its
  domain](https://app.clickup.com/t/1k5v1m7943w), on one node and on three, so a statement that cuts
  a WebSocket connection, fails a delivered message or loses one it had accepted cannot return
  unnoticed. They join soak shards 4 and 3, the lightest, with 12 and 15 minutes. On a developer
  worker, runs against the image of the base revision took 2 minutes 37 seconds on one node and
  3 minutes 45 seconds on three, without the verifier self-check. The first runs on the CI worker
  against the image of the fix measure them again.
- **`kept-records`.** The chaos reproduction of [Graceful Lifecycle: Deliver the records an ingestor
  kept during an ALTER that outlasts its time limit](https://app.clickup.com/t/1k5v1m797qj), so a
  pause that throws away what it kept cannot return unnoticed. It joins soak shard 2, one of the
  lightest, with 12 minutes. On a developer worker, a run against the image of the base revision took
  under four minutes without the verifier self-check, which a suite runs once for every entry. The
  first runs on the CI worker against the image of the fix measure it again.
- **`altered-instances`.** The chaos reproduction of [Graceful Lifecycle: Deliver the messages that
  arrive while an ALTER changes an ingestor's INSTANCES](https://app.clickup.com/t/1k5v1m799f4), so
  changing `INSTANCES` on a `BUFFER` ingestor cannot silently lose arriving messages again. It
  joins soak shard 5 with 10 minutes.
- **`crowded-relays`.** The chaos reproduction of [Branch Ownership
  15](https://app.clickup.com/t/1k5v1m794td), so a small server whose deliveries wait for each other
  for good cannot return unnoticed. It joins shard 9, one of the lightest, with 12 minutes. On a
  developer worker, runs against the image of the base revision took under five minutes without the
  verifier self-check, which a suite runs once for every entry. Two of them went to the wait for
  records that never arrive there. The first runs on the CI worker against the image of the fix
  measure it again.
- **`many-rows`.** The chaos reproduction of [Node Memory
  38](https://app.clickup.com/t/1k5v1m797f0) and [Node Memory
  39](https://app.clickup.com/t/1k5v1m79a6m), so a node that gives a batch up because the batch has
  too many rows to describe, to follow or to take at once cannot return unnoticed. It joins shard
  9, one of the lightest, with 12 minutes. On a developer worker shared with other builds, five
  runs against the image of the fix took between four and just over five minutes without the
  verifier self-check, which a suite runs once for every entry. The run against the image of the
  base revision took just over eight, five of them the wait for records that never arrive there, so
  the budget holds either image. The first runs on the CI worker against the image of the fix
  measure it again.
- **`crowded-links`.** The chaos reproduction of [a server that forgets a message while it waits for
  memory](https://app.clickup.com/t/1k5v1m79aw6), so a confirmation or a batch that gets no answer
  cannot return unnoticed. It joins shard 10, one of the lightest, with 12 minutes. On a loaded
  developer worker, a run against the image of the base revision took under four minutes without the
  verifier self-check, which a suite runs once for every entry. Two of them went to the wait for
  answers that never come there. The first runs on the CI worker against the image of the fix
  measure it again.
- **`crowded-sender`.** The chaos reproduction of [Node Memory
  37](https://app.clickup.com/t/1k5v1m797ez), so a small server that stops asking for the deliveries
  it holds back cannot return unnoticed. It joins shard 13, the lightest, with 15 minutes. Its
  budget is an estimate until the first runs on the CI worker against the image of the fix measure
  it.
- **`stopped-confirmations`.** The chaos reproduction of [Graceful stop: Kafka consumer group had no
  committed offset 10s after STOP delivered every payload](https://app.clickup.com/t/1k5v1m797b5),
  so a stop that ends before the source heard of its records cannot return unnoticed. It joins soak
  shard 7 with 12 minutes. On a loaded developer worker, a run against the image of the base
  revision took just over seven minutes without the verifier self-check, which a suite runs once for
  every entry. Its four rounds took about two and a half of them. The first runs on the CI worker
  against the image of the fix measure it again.
- **`stopped-retry`.** The chaos reproduction of [Graceful Lifecycle: Tell the source about a record
  that a retry delivers while a STOP is ending the domain — today the source can send it again after
  START](https://app.clickup.com/t/1k5v1m797q3), so a retrying emitter that fires during `STOP`
  teardown after its source closed cannot return unnoticed. It joins soak shard 7 with 12 minutes.
- **`moved-timers`.** The chaos reproduction of [Send a result that falls due while its processor
  moves to another server only once](https://app.clickup.com/t/1k5v1m797rk), so a window that two
  servers finish cannot return unnoticed. It joins one of the lightest shards with 12 minutes. On a
  loaded developer worker, a run against the image of the base revision took just over seven minutes
  without the verifier self-check, which a suite runs once for every entry. Its six rounds took
  about five and a half of them. The first runs on the CI worker against the image of the fix
  measure it again.
- **`stopped-timers`.** The chaos reproduction of [Keep a window's result that falls due while a
  STOP is ending the domain](https://app.clickup.com/t/1k5v1m79ahp), so a window result cut between
  `STOP` confirmation and teardown cannot return unnoticed. It joins soak shard 12 with 12 minutes.
  On a developer worker, a red run against the base image took about six minutes without the
  verifier self-check (stopping at round 5 when the cut reproduced). The first runs on the CI worker
  against the image of the fix measure it again.
- **`unplaced-reader`.** The chaos reproduction of [Don't report a record as delivered while no
  server runs the part that has to pass it on](https://app.clickup.com/t/1k5v1m79bv8), so a relay
  whose consumer is temporarily unplaced cannot silently lose records again. It joins soak shard 12
  (the lightest soak shard) with an estimated budget of 10 minutes before the first CI measurement.
- **`prometheus-exposition`.** Verifies `PROMETHEUS EXPOSITION EMITTER` failover, single counter
  reset, duplicate-family absence, and live multi-node scraping across an owner `SIGKILL` and
  restart. It joins smoke shard 2 (the endpoint shard) and soak shard 9 (the lightest soak shard)
  with an estimated budget of 10 minutes before the first CI measurement.
- **`hostname-handover`.** The chaos reproduction of [Publish a hostname's complete set of routes
  together when domains change](https://app.clickup.com/t/1k5v1m78qnw), so a node that shows two
  owners of a hostname, or neither, while it catches up cannot return unnoticed. It joins soak shard
  8 with 12 minutes. On a developer worker, runs against the image of the base revision took under
  four minutes without the verifier self-check, which a suite runs once for every entry. The first
  runs on the CI worker against the image of the fix measure it again.
- **`lifetimes-fill-3-owner-crash`.** The [lifetimes](#lifetimes) run whose owner crash strikes while
  the node of the sources is [full](#a-full-node), so a full node that loses what it accepted, or never
  reads again, cannot go unnoticed. It joins smoke shard 1 and soak shard 4, the lightest of each
  suite, with an estimated budget of 25 minutes before the first CI measurement. On a loaded developer
  worker, a run took about nine minutes without the verifier self-check, which a suite runs once for
  every entry.
- **The repartition entries.** The [repartition](#repartition) runs join smoke shards 1 and 4 and soak
  shards 12, 13 and 15 to 18 with about two and a half times their duration.
  `repartition-holder-crash-after-claim` keeps the promoted-holder regression in smoke shard 1
  with a 20-minute budget estimated from the other holder crash until its first CI measurement.
  `repartition-holder-crash` first took 7 minutes 58 seconds on the CI worker, so it has 20
  minutes. On a developer worker, where it took 3 percent less, `repartition-inherited-holder-crash`
  took as long and has 20 minutes, `repartition-group-claimant-crash` and
  `repartition-claimant-crash` took up to 8 minutes and have 21, and `repartition-holder-loss`,
  whose holders come back without a replica, took 9 minutes 19 seconds and has 24.
  `repartition-sequential-holder-crash`, the [sequential growth](#sequential-growth), took up to
  8 minutes 43 seconds on a developer worker, on the release and diagnostic images, and joins the
  lightest shard, 17, with 22. The leader crash took about 7 minutes 36 seconds and the
  grouped-reader holder crash about 9 minutes 2 seconds in their retained reproductions. Their
  budgets of 20 and 23 minutes are about two and a half times those durations. They join shards
  16 and 14, respectively; the first soak runs on the CI worker measure them again.
- **Shard 18.** The [node-settings](#node-setting-changes) entries of smoke shard 7, with the same
  estimated budgets, so the soak still runs every delivered scenario.

### Running A Suite

- **Order.** The entries of a selection run one after another, every one of them even after another
  fails. A suite never retries a failed run.
- **Selection.** `--shard` selects one shard and `--entry` selects named entries. Together they
  select both.
- **Before the first run.** The suite checks its own verdict logic with `tests/suite-self-test.sh`,
  which `just chaos self-test` also runs. After it has resolved the image, it executes the full
  verifier self-check, `tests/self-test.sh`, once and within its 600-second bound. The check leads
  a session of its own, as a run does, and the suite removes what it leaves as a run does; see
  [The Verifier Self-Check](#the-verifier-self-check). It passes only when it exits 0, the chaos
  scripts were the same when it ended as when it began, and cleanup removed whatever its run labels
  still owned. The suite then writes `verifier-self-check.json`: the
  check's outcome and timing, the digest of its output, the identity of the chaos scripts it
  checked and the boot identity of the worker. Every run receives that record with
  `--verifier-self-check` and adopts it instead of executing its own check. A run refuses a record
  that did not pass on its worker, during its boot, for exactly its scripts, as a setup error
  before it creates anything.
- **A failed verifier self-check.** A check that fails, whose scripts change while it executes, or
  whose leftovers cleanup cannot remove, starts no run and leaves no record a run could adopt. The suite fails as a controller failure,
  with exit status 1, and records every entry as not started.
- **Image resolution.** The suite resolves the image once. A digest reference stays as given, and
  any other reference runs as the local image ID it resolves to, so every run of the suite uses one
  immutable image. It records the revision and diagnostic selection that the image's labels
  declare.
- **Kind and revision.** `--image-kind ordinary`, or a diagnostic selection, refuses an image whose
  labels declare another kind. `--image-revision REVISION` refuses an image whose labels declare
  another revision. Both refuse as a setup error before any run, so the suites of a release image and
  a diagnostic image show that both came from one revision.
- **Diagnostic entries.** On a diagnostic image, an entry passes only when its run recorded its nodes
  as diagnostic nodes of the image's selection and a passing evidence verdict.
- **Suite ID.** `--suite-id` takes 1 to 48 letters, digits, dots, underscores or hyphens. A suite
  whose directory already exists is refused.

A suite writes `ARTIFACTS/SUITE_ID/`, by default `target/chaos/<suite>-<time>-<pid>/`:

- **Run directories.** One per entry, named `<suite-id>-<entry>`, exactly as `just chaos run` writes
  it.
- **`logs/<entry>.log`.** Each run's console.
- **`suite.json`.** The machine-readable record. It names the suite and shard. It records the image:
  the requested reference, the resolved ID, the repository digests, the revision and the diagnostic
  selection. It records the worker: its kernel, Docker and Compose versions, CPUs and memory. For
  every entry it records:
  - the command, run ID, verdict, exit status, failure category, final phase, duration, timeout and
    teardown
  - the seed and policy
  - the reproducer
  - the delivery ledger: expected, observed, duplicate, missing, unexpected and incorrect records
  - the headline recovery timings
  - a mixed run's peak memory, backlog and output stall
  - a diagnostic run's evidence verdict and counts
  - the result files
- **`verifier-self-test.txt`, `verifier-self-check.json` and `verifier-self-test/`.** The verifier
  self-check's whole output, the record every run adopts, and the evidence of a check that did not
  pass or left something behind: the run labels its parts recorded, the records a failed or
  interrupted rate-probe self-test took and what cleanup found under the labels. `suite.json` records the check under `verifier_self_check`: its status, exit
  status, start, end, duration, bound, process, output and record.
- **`summary.md`.** The same verdicts rendered for a reader, with the verifier self-check's outcome.
  The suite also prints it at the end.
- **`suite.log`.** The suite's whole console, which it keeps writing after its caller stops reading.

An entry passes only when its command exits 0 and its manifest records a passing run of the suite's
image. The suite fails an entry as a controller failure in three cases: the run left no manifest,
the manifest's exit status contradicts the command's, or the run resolved another image. A failed
entry takes the category of its `results/finding.json`. It is `setup` when the run refused before
creating its directory or recorded a setup error, and it is listed as unclassified otherwise. An
interrupted entry carries no category, because the category a run held when a signal ended it names
no cause. Its reproducer is the run's own when it recorded one, and otherwise the entry's command.

| Suite exit status | Meaning |
| --- | --- |
| 0 | Every entry passed |
| 1 | An entry failed or did not run |
| 2 | Setup error before any run, such as an unknown entry or an image that is neither local nor pullable |
| 128 plus the signal number | A signal ended the suite |

### Signals And Suite Cleanup

Each run executes in the background and leads a session of its own. The suite owns an interrupt,
termination or hangup, which reaches the run only through the suite, even when a terminal signals
the suite's whole process group. Each atomic record publication runs in a subprocess that ignores
INT, TERM and HUP through temporary-file creation, JSON rendering and rename. The controller handles
the pending signal after that publication finishes, preserving the child's identity before it
passes one TERM to the run. The verifier controls hold both JSON rendering and the completed rename
while sending a group hangup, then verify the interrupted record, one TERM and complete log output.
The run's
own exit trap then heals, captures and cleans up as on any exit, and records the run as interrupted.
The suite starts no later entry. The verifier self-check executes the same way: a signal while it
executes reaches it as the suite's one TERM, the suite records the check as interrupted, and no
entry starts. Its console reaches its caller through a tee that ignores a terminal's interrupts and
hangups and keeps writing `suite.log` when the caller stops reading, so the suite outlives its
console and still records every verdict.

`just chaos suite cleanup [--wait SECONDS] SUITE_DIRECTORY` ends what a suite left behind. The suite
records the process of its controller, of its verifier self-check and of every run it starts, and
cleanup works in this order:

1. A controller that still executes receives one TERM, which it passes to its run or verifier
   self-check as on any signal. A run or verifier self-check whose controller is gone receives one
   TERM itself.
2. Each has `--wait` seconds, 300 by default, to finish its exit work.
3. Cleanup then kills the controller if it still executes, and every process left in each run's
   session and in the session of a verifier self-check that still executed.
4. For every run the suite started, cleanup runs `just chaos cleanup --evidence` into
   `cleanup/<run-id>/`, and removes the private keys of any run whose exit trap never ran. It does
   the same for every run label the verifier self-check recorded and still keeps, into
   `cleanup/<run-id>/` of that label.
5. It keeps the verdict of a run that finished before its controller ended. It records entries that
   never reported an exit status as interrupted, and entries never started as not-started.
6. It records how the controller ended, which runs it signalled or killed, and under
   `cleanup.verifier_self_check` whether it signalled a verifier self-check that still executed and
   how many of its processes it killed, and under `cleanup.verifier_runs` what it removed for the
   check's run labels. A check that still executed is recorded as interrupted.
   Cleanup then renders the summary again.

### Shard Budgets

`just chaos suite shards SUITE` prints the budgets CI applies to each shard:

- **Execution budget.** The sum of the shard's entry budgets.
- **Preparation budget.** 10 minutes, the verifier self-check's 600-second bound in whole minutes.
  The suite executes that check once, before its first run, so no entry's budget funds it.
- **Step budget.** The execution budget plus the preparation budget plus one 15-minute run teardown
  reserve, within which a run that reached its own bound finishes its teardown.
- **Job budget.** The step budget plus the suite's 21-minute CI reserve. The reserve funds the
  separate network-control qualification, with its 600-second cap and 10-second termination grace,
  and the steps after the suite: cleanup, which has its own 8-minute bound holding its five-minute
  wait, plus the summary and the uploads.

The binding smoke shard, for example, holds 46 minutes of entries, giving it a 71-minute step
and a 92-minute job. The generated plan supplies each smoke or soak shard's current budgets.

`just chaos suite report [--expect-shards N] SUITE_JSON...` renders one summary of several shards.
It fails unless each shard passed and `N` of them are present.

## CI

### When Suites Run

The `Docker Build` workflow builds the images a suite needs and calls the `Chaos` workflow,
`.github/workflows/chaos.yaml`, twice for each suite it runs:

- with the release image its build job published,
  `ghcr.io/nervix-io/nervix:<build-id>-al2023-amd64`, as kind `ordinary`
- with the diagnostic image its `build-diagnostic` job published from the same checkout,
  `ghcr.io/nervix-io/nervix:<build-id>-al2023-amd64-deloxide-order`, as kind `deloxide-order`

Both calls pass the revision the build checked out. The diagnostic image is pushed under that tag
only and never enters a published manifest, and its build runs only when a chaos suite needs it.

Both image build jobs record the shared short CPU, memory-access and filesystem calibrations.
The builder also probes its mounted Cargo target filesystem before compilation, retaining raw
results in the plain BuildKit log. These are host/build diagnostics, not chaos execution evidence
or a sustained SSD benchmark; [Integration Test Lifecycle](integration-test-lifecycle.md) owns
their bounds and interpretation. They do not alter image identity, suite budgets or verdicts.
The triggers are:

| Trigger | Suite |
| --- | --- |
| A pull request from a branch of this repository, labeled `chaos` | Smoke, against both images built from it |
| A pull request from a branch of this repository, labeled `chaos-soak` | Soak, against both images |
| A manual run of the `Chaos` workflow | The named suite against a named immutable image `REPOSITORY@sha256:DIGEST`, of a named kind and optionally a revision. It builds nothing |

A pull request labeled `no-docker` builds no image and so runs no suite. A label that builds no
image runs its Docker Build in a concurrency group of its own, so a pull request that adds `chaos`
beside other labels in one request keeps the build that `chaos` started. The other labels select
other methods, which a chaos run never substitutes for:

- `fuzz` runs only the Bolero sanitizer job, and `bolero-random` only the Bolero randomized job;
  see [Property Testing And Fuzzing](./property-testing-and-fuzzing.md)
- `book` builds and publishes only the book; see
  [Developing Nervix](./developing-nervix.md#building-the-documentation)
- `deloxide`, `shuttle`, `loom`, `turmoil` and `client-conformance` run their own lanes

### The Chaos Workflow

The `plan` job reads the shards and their budgets from `just chaos suite shards`. It resolves the
image to its digest, so every shard runs the same immutable image. A manual run must name a digest.

Each shard then runs on its own GitHub-hosted `ubuntu-24.04` Docker worker, with the 4 CPUs and 16
GB the suite was qualified on. With a prior runner placement, a container's run, inspection or stop
took 8 to 29 seconds against the 30-second bound of a fault operation: in Docker Build run
40987706437 three of fourteen soak shards failed their network
qualification, two at the 600-second cap of the controls and one whose control outlived its own
120-second bound while cleaning up. The job works in this order:

1. It loads the `sch_prio`, `sch_sfq` and `sch_netem` modules, and fails when the kernel cannot
   provide one.
2. It installs `just`, and jq 1.8.1 from its release, checked against the release's SHA-256,
   because the worker's own jq is Ubuntu's 1.7.
3. It removes every Rust toolchain directory from the `PATH` the suite runs with, and fails if
   `cargo`, `rustc` or `rustup` is still reachable.
4. It pulls the image and logs out of the registry.
5. It runs the real network refusal controls once, with `just test-chaos-network-preflight`, under
   their 600-second cap in an 11-minute step, outside every scenario's budget. Their raw evidence is
   kept beside the suite's.
6. It runs the suite:

   ```bash
   just chaos suite <suite> --shard <n> --image <digest> --image-kind <kind> \
       --image-revision <revision> --artifacts <dir> --suite-id ci-<run>-<attempt>-<suite>-<n>
   ```

   For a diagnostic image, the suite ID adds `-diagnostic` before the shard. The suite executes
   the verifier self-check once, inside the step's preparation budget, before its first run. The
   suite step ends at the shard's step budget, and the job ends at its job budget.
7. It always runs `just chaos suite cleanup` next. Cleanup waits up to five minutes for a
   controller that is still finishing its run's exit work, kills whatever still executes, and, as a
   second witness after the runs' own traps, captures and removes what any run left behind.
8. It publishes the shard summary and uploads two artifacts, kept for 14 days:
   - `chaos-verdict-<suite>-<n>-<kind>-<run>-<attempt>`, holding `suite.json` and `summary.md`
   - `chaos-<suite>-<n>-<kind>-<run>-<attempt>`, holding the whole suite directory, with every run
     directory and a diagnostic run's evidence files

   Because the run attempt is part of each name, a rerun never replaces the artifacts of the attempt
   it repeats. Because the kind sits between the shard and the run, one kind's verdicts are never
   read as another's.

The `verdict` job of each kind renders `just chaos suite report` over the latest attempt of every
shard of that kind. It fails when a shard did not pass or recorded no verdict, and it lists each
attempt that was rerun.

### Cancellation

When a suite step is cancelled or reaches its budget, the runner signals in sequence:

1. SIGINT to the step's process, `just`, which does not pass it on
2. 7.5 seconds later, SIGTERM, which `just` passes to the suite its recipe `exec`s
3. 2.5 seconds after that, SIGKILL to `just` alone

Shortly afterwards the runner stops reading the step's output. The suite and its run outlive the
step: the run heals, captures and tears down on the TERM and records its interruption, and the suite
writes its verdict into `suite.log` after its console has closed. The cleanup step that always
follows finds a controller still finishing and waits for it. A rerun attempt lists the cancelled
attempt in its verdict.

### Labels And Release Evidence

Run the suite locally for a change to either of these:

- the chaos runner
- the membership, failover, recovery or delivery behavior its scenarios verify

The `chaos` and `chaos-soak` labels stay off by default, and a pull request carries one only for
the need [CI labels](./developing-nervix.md#ci-labels) describes.

Use `chaos-soak` to run the whole matrix against the pull request's own images, and select both
labels when qualifying the complete matrix. A change to the diagnostic image, its evidence
collection, or a path its scenarios exercise under tracked locks keeps both kinds of image green.

`tests/release-evidence.toml` lists the smoke and soak suites against both images as release
evidence, and `just release-evidence <pull-request>` holds a pull request's head revision to it; see
[Developing Nervix](./developing-nervix.md#release-evidence).

## Investigating A Failure

To investigate a CI failure:

1. Download the shard's evidence artifact and read its `summary.md`. Each failed entry names its
   category, phase, reproducer, finding and run directory.
2. Open the run directory's `results/finding.json`, `phases.ndjson` and the console in
   `logs/<entry>.log`.
3. Read the evidence the finding lists.

A reproducer pins the image by digest, so it runs on any qualifying host:

```bash
# Reproduce a single scenario with the recorded options
just chaos run partition-recovery --image ghcr.io/nervix-io/nervix@sha256:<digest> --case follower
# Replay a mixed-instability run from its downloaded directory, with its recorded images
just chaos replay <downloaded-directory>/<suite-id>-<entry>
# Keep a run's containers for interactive inspection, then remove them
just chaos run leader-crash --image ghcr.io/nervix-io/nervix@sha256:<digest> --keep
just chaos cleanup --run-id <run-id> --evidence target/chaos/<run-id>-leftovers
```

An observation, injection, controller or setup failure is a defect of the experiment or its worker,
not a product verdict. It belongs to this suite's owners, and the product claims of that run stay
unestablished until it is repaired. Keep a failed attempt's evidence beside any later passing one:
a passing rerun never converts a failure into a pass.

## Guarantees And Limits

For an image that passes a scenario, the suite guarantees these things about the faults that run
injected and verified, on that worker:

- **Delivery.** Every record the ingestor accepted was delivered with its exact content and branch,
  and no duplicate appeared beyond the identical replays its fault permits. A scenario judged by
  the [strict verdict](#the-strict-verdict) permits none, and no negative-outcome counter of its
  units rose and no error event was seen while it ran.
- **Ownership and consensus.** They recovered within the scenario's bounds, as observed through
  public interfaces.
- **Control-plane effects.** Every acknowledged effect exists, every refused one does not, and
  every node agrees on both.
- **Process faults.** Each one was exactly the planned process fault, on the planned container,
  proven by Docker's own events.
- **Network faults.** Each one blocked or degraded exactly the planned links, and nothing else, for
  at least its planned hold, and healed completely.

Its limits:

- **One host.** A whole-cluster crash keeps the host's kernel, page cache and disks. The suite
  establishes nothing about host power loss, torn writes or storage corruption, or about networks
  of several hosts or zones.
- **Timing.** Fault timing comes from real scheduling, not from a model, so a passing run proves the
  timings it met, not every timing. A replay reproduces the plan and inputs, not the schedule.
- **Paced loads.** A paced load sends one record per interval, by default 250 ms to 2 s apart
  depending on the load, and a run whose records come closer together than a quarter of the interval
  fails as a controller failure; see [Load Pacing](#load-pacing). The graphs these loads feed flush
  every record at once, so almost nothing waits in a buffer when a fault takes something away, and a
  passing run establishes little about buffered work. A [burst load](#burst-loads) puts work there.
- **Replay duplicates.** The ledger of a fault scenario accepts identical replay duplicates and only
  counts them; see [Traffic And Ledgers](#traffic-and-ledgers). A record that was delivered but
  answered "not processed" is sent again and looks exactly like one, so a passing run does not
  establish that Nervix confirmed what it delivered. The [strict verdict](#the-strict-verdict)
  accepts none.
- **Sources that send again.** Every paced load reaches Nervix through a Kafka ingestor in
  `MODE ACK`, and the HTTP client of [Endpoints](#endpoints) attempts a record again until it is
  answered 200. A record that Nervix drops without confirming it is therefore sent again and
  arrives, and the loss never shows as a missing record. A [source without
  acknowledgements](#sources-without-acknowledgements) shows it.
- **Network faults.** Partitions and link degradations touch only node-to-node links. The broker,
  the CLI path and the tools keep their routes, and the single Kafka broker is never crashed, paused
  or partitioned. [Backup Faults](#backup-faults) adds two rules off those links: an
  acknowledgement gate on the broker's egress, and a rate limit on the leader's egress to the CLI.
  Each only holds a cut or a download open; no verdict judges the broker or the CLI under them.
  [Graceful Stop](#graceful-stop) closes the same acknowledgement gate toward the emitters' node
  for at most about half a minute, only to hold a publish on the wire when the stop arrives, and
  [Drained Expiry](#drained-expiry) closes it for about 70 seconds, so that records wait at the
  emitters for longer than their branches' `TTL`.
  [Restore Faults](#restore-faults) cuts the CLI off the isolated leader only so the CLI reaches the
  next leader before the heal.
- **Graceful stop.** Its verdict covers the records a stop must finish. The kinds a stop still
  cuts by design, a reorderer, correlator, window or `REQUIRED WAIT`, a branch at its instance
  limit, a relay its producer waits on and a destination that never comes back, are kept out of
  its graph, so a passing run establishes nothing about them.
- **Restore faults.** The faults land while a restore stages, which a delay makes last. A fault
  during state publication needs a hook, so the Cucumber scenarios that pause a restore before
  publication carry that boundary. The release image exposes no publication generation and no count
  of refused stale requests, so the refusal of a stale coordinator is judged only by the resumed
  domain's traffic.
- **Pause.** A pause is Docker's freeze of a container's processes; it is not a signal the process
  observes.
- **Storage stalls.** A [storage stall](#storage-stalls) holds the writes to one node's temporary
  files in the kernel until the thaw. It is neither a slow nor a failing disk, and it holds no
  other storage of the node.
- **Iceberg tables.** No pinned tool reads an Iceberg table's Parquet files, so the
  [iceberg-commit-drop](#iceberg-commit-drop) verdict counts the records the table's current
  snapshot reports. It finds a missing or repeated record by that count alone, so a loss and a
  repeat in one table would hide each other.
- **Snowflake.** The [snowflake-appends](#snowflake-appends) scenario writes to a local service that
  stands in for Snowflake. That service knows no roles, grants, warehouses or network policies, and
  its speed says nothing about Snowflake's. The run also never loses an answer while the domain or a
  node stops, so a passing run establishes nothing about that moment.
- **Google Cloud.** The [bigquery-renewal](#bigquery-renewal) scenario writes to a local service and
  signs in to stand-ins of Google's metadata server and IAM service. They check the requests Google
  documents. Whether Google's own services grant access to an account depends on its roles, which no
  run reads.
- **State publication.** The stateful and repartition runs take the answer of a `SYNC` for the
  moment their state is safe. Regular snapshots continue between that answer and the fault, so
  these runs would not notice a `SYNC` that answered too early.
- **Repartition.** The holder and claimant crash variants kill a node before a claim begins, so
  the claims run during and after the outage. The holder crash after a claim instead promotes a
  replica after one branch moved and its claim settled. The claim protocol's Cucumber and Shuttle
  checks exercise a kill during release, installation and forget. The parametrizer's own units,
  which the scheduler places and `RELOCATE` cannot name, stay where they were first placed and are
  absent from `SHOW CLUSTER STATUS`. The verdict uses the graph nodes the status lists. The
  inherited variants grow both co-partitioned sources in one administration request,
  so the leader never observes them with different counts; sources grown one after the other leave
  their readers stopped ([Inherited partitions: publish the grown epoch once co-partitioned sources
  agree again](https://app.clickup.com/t/1k5v1m772ur)).
- **The clock authority.** It is unobservable, so the domain-time verdict identifies it by the round
  whose fault stalled every surviving observer.
- **Node settings.** A node-settings run starts every node through `node-launch.sh` instead of the
  image's own command; the server binary, its image and its volume are unchanged. The capability
  roll lowers a bound every baseline row fits. A batch above it slices into parts that fit, but no
  public observation says whether a batch was sliced, so the roll establishes the adoption of mixed
  receive bounds and delivery through them, not the slicing itself, which the relay-capability
  Cucumber scenarios carry. The parameter scenarios change the unavailability timeout, the state
  snapshot interval and the remote acknowledgement timings, each installed live; every other
  parameter stays with its Cucumber scenarios. The refusal is that of a returning voter's Raft
  heartbeat; identity, trust-root and newcomer refusals stay with the prerequisite Cucumber
  scenarios. The return's sampler answers five times a second, so a stale installation shorter than
  its interval would show only in the process's installation log line.
- **A full node.** The [full node](#a-full-node) of a lifetimes run is one node, held full for about a
  minute by a few large records of one acknowledged source. Its extras keep their default sizes, which
  that work never reaches, so a passing run establishes nothing about a node whose extras are full as
  well.
- **Diagnostic images.** A diagnostic run proves nothing about untracked waits or an interleaving it
  did not take.
- **Workers and timing.** The suite is qualified on the workers recorded below. Timings measured on
  a loaded worker or a diagnostic image are not product performance evidence.

These limits are tracked as open work:

| Limit | Owner |
| --- | --- |
| A failed baseline, backup, backup-cycles or rolling-restart run keeps no finding | [Cluster Chaos 33](https://app.clickup.com/t/86bc9dkk2) |
| Degraded-link verdicts depend on the worker's load | [Cluster Chaos 37](https://app.clickup.com/t/86bc9vuff) |
| A graceful stop hands the paced graph over but not the clock authority | [Cluster Chaos 51](https://app.clickup.com/t/86bcdh3cz) |
| The runner's own budgets and fixtures for a loaded worker | [Cluster Chaos 53](https://app.clickup.com/t/86bcdkckc) |
| A leader spins more than one CPU while a voter is unreachable | [Cluster Chaos 54](https://app.clickup.com/t/86bcdkcm8) |
| Every load record opens its own broker connection | [Cluster Chaos 55](https://app.clickup.com/t/86bcdkcpu) |

## Qualification Evidence

Each delivering task recorded its runs, worker and images on its own ClickUp task. The full
qualification record, with every run, timing table and image, is on [Cluster Chaos
11](https://app.clickup.com/t/86bc85w03). This section summarizes what those runs established.

**Workers.** The suite was qualified on two kinds of worker:

- GitHub-hosted `ubuntu-24.04` CI workers: Linux 6.17, Docker 28.0.4 with Compose 2.38.2, 4 CPUs
  and 15.6 GiB
- Ubuntu 26.04.1 developer workers: Linux 7.0, Docker 29.8 and 29.9 with Compose 5.5 and 5.6,
  16 to 32 CPUs and 62 to 67 GB, often shared with unrelated builds at load averages up to 85

**Images.** Qualifications used official AMD64 images that CI built from recorded revisions of
`main` and that the runs pulled by digest, together with diagnostic images of the same revisions.
Where a fix had to be qualified before its official image existed, the run layered a server built
from the fixed source tree onto the same official image, and then requalified on the official image.

**Deliveries.** These tasks built the suite:

| Task | Delivered |
| --- | --- |
| [Cluster Chaos 01](https://app.clickup.com/t/86bc85vvz) | The external entry point, the Compose deployment, image and tool identity, and the baseline with its exact ledger |
| [Cluster Chaos 02](https://app.clickup.com/t/86bc85vw2) | Graceful rolling restarts under continuous traffic |
| [Cluster Chaos 03](https://app.clickup.com/t/86bc85vw6) | Leader, follower and execution-owner crashes |
| [Cluster Chaos 04](https://app.clickup.com/t/86bc85vwb) | Short and failover-length pauses |
| [Cluster Chaos 05](https://app.clickup.com/t/86bc85vyc) | Verified partitions, healing and quorum recovery |
| [Cluster Chaos 06](https://app.clickup.com/t/86bc85vyh) | Measured link degradation and bounded recovery |
| [Cluster Chaos 07](https://app.clickup.com/t/86bc85vyn) | Stale-follower snapshot catch-up, former-owner admission and whole-cluster restart |
| [Cluster Chaos 08](https://app.clickup.com/t/86bc85vyq) | Branch-local state and domain time through faults |
| [Cluster Chaos 09](https://app.clickup.com/t/86bc85vzz) | Seeded mixed-instability experiments and their replay |
| [Cluster Chaos 10](https://app.clickup.com/t/86bc85w01) | The smoke and soak suites in CI, against both images |
| [Backup 07](https://app.clickup.com/t/86bc8dbxv) | Backup cycles with exact deduplicator and window verdicts; quiesced backups under an owner crash, a leader crash, an owner partition and a rolling restart of the download; a restore into a fresh three-node cluster; and soak shards 10 and 11, which run them |
| [Backup: Qualify restores through a leader crash, a partitioned coordinator, an owner restart and concurrent staging volume](https://app.clickup.com/t/86bckvq84) | Restores held in staging through a leader crash, an isolation of the coordinating leader from its peers and the client, a state owner's crash, and a state owner's crash while a failed restore awaits reclamation; the measured staging volume of three concurrent restores; and their entries in soak shards 10 and 11 |
| [Typed Ratchet 10](https://app.clickup.com/t/86bc9etg7) | The [endpoints](#endpoints) and [lifetimes](#lifetimes) scenarios, which run the workloads that Typed Ratchet 04, 09, 11 and 12 handed to external qualification, and their smoke shards 2 and 3 and soak shards 12 to 14 |
| [FIPS Prep 08](https://app.clickup.com/t/86bcwmb4r) | The outward TLS observations of the three-node [leader crash](#crash-scenarios): a policy change committed while the killed leader is down, judged by real handshakes on every node's console and fixed interconnect before the fault, during the outage, after the restart and after the `fips` policy returns |
| [Settings 12](https://app.clickup.com/t/86bck6jqp) | The [node-settings](#node-setting-changes) scenarios, the rolling-change qualification of node settings: a relay receive bound rolled across every node, a parameter change a returning node adopts from the live cluster, two parameter changes applied live under load and a node refused over its Raft heartbeat, with their launcher, smoke shard 7 and soak shard 18 |
| [Node Memory 35](https://app.clickup.com/t/1k5v1m770hu) | The [full node](#a-full-node) of the three-node `lifetimes` owner crash: the node of the sources held at its Data before the crash, through it and through the recovery, judged from its own metrics and from the table its load writes, with an entry in smoke shard 1 and in soak shard 4 |

**Product defects.** The suite found these product defects. Each was fixed through its own task
and requalified with the scenario that found it:

| Task | Defect and fix |
| --- | --- |
| [Cluster Chaos 12](https://app.clickup.com/t/86bc87uqe) | After a crash or a graceful restart, the former bootstrap leader restored its listeners but kept no live peers and its old Raft term, so the cluster never converged. A restarted node now seeds gossip from its recovered Raft membership |
| [Cluster Chaos 13](https://app.clickup.com/t/86bc8az2d) | A Kafka seek that failed during the rewind after a relay-owner crash could skip an accepted record. The ingestor now retries the seek before its next poll |
| [Cluster Chaos 14](https://app.clickup.com/t/86bc8dqzu) | Attributed the historical relay-owner crash that accepted 226 records and emitted 225 to a defect separate from the rewind of task 13. A receiver had admitted a routed batch and acknowledged its own share after forced recovery removed its emitter, so the ingestor committed past a record no emitter wrote. A routed batch that carries record acknowledgements now fails them when no attached consumer of its relay runs on the receiving node, and the ingestor redelivers the record |
| [Cluster Chaos 15](https://app.clickup.com/t/86bc8fh8k) | After a partition healed, an isolated node could stay alone in gossip, or keep a failed outbound interconnect session, so the cluster never converged. Retained gossip routes are restored, and blackholed sessions are retired by HTTP/2 pings |
| [Cluster Chaos 16](https://app.clickup.com/t/86bc8fhah) | While one node was partitioned, the connected peers dropped each other from gossip, and the leader moved work off healthy nodes |
| [Cluster Chaos 20](https://app.clickup.com/t/86bc8py55) | Under one-way loss from the leader to one follower, control commands through the connected quorum went unacknowledged, because completion barriers waited for the unreachable follower. The barriers now use the leader's term-fenced application-health view |
| [Cluster Chaos 21](https://app.clickup.com/t/86bc9479z) | A relay owner could acknowledge a batch that it fanned out while a schedule swap moved an attached consumer, though no consumer processed the batch |
| [Cluster Chaos 22](https://app.clickup.com/t/86bc947an) | A resolution addressed to an earlier incarnation of a node could resolve an unrelated pending acknowledgement or admission of its new process. The IDs are now bound to the registering incarnation |
| [Cluster Chaos 23](https://app.clickup.com/t/86bc947b1) | In consumer-group mode, a rewind could stall on a partition that a rebalance had moved away, which left the ingestor stalled after the rejection that triggered the rewind |
| [Cluster Chaos 24](https://app.clickup.com/t/86bc947bp) | The leader re-added a restarted voter at its new interconnect address on every one-second pass, instead of recording the address once |
| [Cluster Chaos 32](https://app.clickup.com/t/86bc95vz6) | A forwarded record acknowledgement lost during burst loss stalled an `ACK SEQUENTIAL` ingestor. A receiver now sends a forwarded acknowledgement until it is delivered, and a node fails one only when its receiver leaves the cluster or the receiver run that admitted it ends, as [Cluster Interconnect](./interconnect.md#record-acknowledgements-follow-the-receiver-run) describes |
| [Cluster Chaos 39](https://app.clickup.com/t/86bcd4hzv) | A restarted voter lost its work when gossip heard of it before observing it live |
| [Cluster Chaos 40](https://app.clickup.com/t/86bcd8q49) | A stopping follower's drain needed a user password. It now uses the node's own certificate |
| [Cluster Chaos 43](https://app.clickup.com/t/86bcdg30p) and [58](https://app.clickup.com/t/86bcdknqt) | A restarted window owner discarded its open windows. The restore was then requalified on an official image |
| [Cluster Chaos 50](https://app.clickup.com/t/86bcdg8uu) | A forced recovery prepared before the destination installed its schedule recreated a promoted replica's state |
| [Cluster Chaos 52](https://app.clickup.com/t/86bcdkcf1) and [60](https://app.clickup.com/t/86bcdwr9y) | A stopping node's drain was abandoned, through its one-second cordon release and through a Kafka ingestor held quiesced until the drain timeout |
| [Cluster Chaos 56](https://app.clickup.com/t/86bcdk4tn) | A restarting voter required a bootstrap host that no longer resolved, instead of using its recovered Raft members |
| [Cluster Chaos 67](https://app.clickup.com/t/86bcghajy) | The destination of a forced failover held its graph installation, and every later revision, for the deliveries in flight to a paused former owner, up to the 60-second entity gate deadline |
| [Backup: Qualify restores through a leader crash, a partitioned coordinator, an owner restart and concurrent staging volume](https://app.clickup.com/t/86bckvq84) | When forced recovery moved the replica of a Kafka ingestor's domain offsets while the ingestor kept running, the schedule rebound the offsets but left the ingestor committing through the originator of the superseded binding. Every commit was refused, and the ingestor replayed from its last commit for as long as it ran. A reassignment now hands the kept ingestor the originator its offsets' new binding issued |

**Harness corrections.** These tasks corrected the suite itself:

| Task | Correction |
| --- | --- |
| [Cluster Chaos 28](https://app.clickup.com/t/86bc94a1j) | A settled public role read immediately before every crash and pause |
| [Cluster Chaos 29](https://app.clickup.com/t/86bc94a2q) | The live Docker event recording that every event verdict reads |
| [Cluster Chaos 30](https://app.clickup.com/t/86bc94a3d) | Kafka, kcat and probe images pinned by digest, and every tool identity recorded |
| [Cluster Chaos 44](https://app.clickup.com/t/86bcdg36a) | The load produced one record per interval, instead of in kcat's read-block bursts, with a pacing verdict |
| [Cluster Chaos 61](https://app.clickup.com/t/86bcdxk5q) | The rate probe no longer abandons a transfer that loss stalls for over a second |
| [Keep a caught-up leader during directed burst loss](https://app.clickup.com/t/86bcjn14h) | A hold no longer requires the lagging end of a randomly or burst-lossy link to join a connected quorum's leader agreement. `mixed-burst-loss-leader-peer` replays the step that found it |
| [Restore backup soak setup](https://app.clickup.com/t/86bcjn14f) | The backup graph derived again after the Kafka ingestor statement gained its connector and entity kind |
| [A combined degradation's sample that lost nothing](https://app.clickup.com/t/86bcm0fq2) | Random and combined loss judge their floors over 400 packets, as burst loss already did. Forty packets of a working 20% loss missed the combined floor about once in 700 samples |
| [Finish stale-follower inside its controller budget](https://app.clickup.com/t/86bcpkw1q) | Every run executed the full verifier self-check, 139 to 164 seconds on CI workers, inside its own entry budget, so the four-minute `stale-follower` entry reached its bound in its last phase on both images. A suite now executes the check once, before its first run, within its shard's preparation budget, and every run adopts the record. The baseline entries no longer fund the check, so their budgets are their 3- and 4-minute execution allowances |

The suite also corrected defects of its own that surfaced in its qualification runs:

- a certificate subject too long for suite run IDs
- a verifier self-check bound too short for a loaded worker
- verdicts that blamed the clock for a graph's own outage
- Docker launch time charged to a probe's sample

**Negative controls.** These showed that the verdicts fail when they should:

- an impossible 1 MiB memory limit failed both a degraded-link run and a mixed run with one finding
  per node, while their ledgers matched
- the replay of the mixed run failed the same way, with the same findings
- plans that break their policy or overlap their network faults were refused in under a second,
  before any container existed
- replays of tampered or unavailable run directories were refused before they created anything

**Cancellation.** It was qualified against the CI runner's own signal sequence, locally and in CI:

- the interrupted run healed, captured and tore down in seconds and recorded its interruption
- the suite wrote its verdict after its console closed
- the cleanup that followed found nothing left
- a rerun attempt listed the cancelled attempt in its verdict

**The backup entries.** Backup 07 ran the seven entries of soak shards 10 and 11, each on its own
GitHub-hosted worker. They ran against the release and diagnostic images of tested merge
`65b68fe8`, in runs [38933653759](https://github.com/nervix-io/nervix/actions/runs/38933653759) and
[38933658072](https://github.com/nervix-io/nervix/actions/runs/38933658072). All 14 runs passed.
On the diagnostic image, every process start left qualifying evidence with no active, potential or
lost finding. The task records each entry's ledger, outcome and timings.

**The restore entries.** [Backup: Qualify restores through a leader crash, a partitioned
coordinator, an owner restart and concurrent staging
volume](https://app.clickup.com/t/86bckvq84) ran the five restore entries, one per GitHub-hosted
worker, against the release and diagnostic images of tested merge `4a37b26e`, in runs
[39388139905](https://github.com/nervix-io/nervix/actions/runs/39388139905) and
[39387247054](https://github.com/nervix-io/nervix/actions/runs/39387247054). All 10 runs passed with
no missing record, in 4.3 to 7.9 minutes each, and the soak budgets are about two and a half times
those durations. The owner crash ended the restore it interrupted as incomplete on one image and
completed it on the other, so both ends the contract allows were judged. Before that campaign, the
owner crash found the defect in which a Kafka ingestor kept through a replica move stopped
committing its domain offsets. The task records each entry's ledger, outcome and timings, and the
staging volume's samples.

**The current suites.** The current suites ran nightly against both images of `main` until CI
stopped scheduling runs on 29 October 2026:

- In Docker Build run [38861733263](https://github.com/nervix-io/nervix/actions/runs/38861733263),
  of revision `8bc67c9a`, every shard of the soak suite passed on both the release and the
  diagnostic image.
- In run [39009603191](https://github.com/nervix-io/nervix/actions/runs/39009603191), of revision
  `ac67de6d`, 17 of 18 shards passed. The 18th failed in seed 42 because a combined degradation's
  40-packet ICMP sample lost no packet under an installed 20% loss.
  [Cluster Chaos: Find why a combined link degradation's 40-packet ICMP sample lost nothing under an
  installed 20% netem loss](https://app.clickup.com/t/86bcm0fq2) found the fault working. The 103
  combined samples of the 13 nightly soaks from 7 to 19 October, on both images, lost 18.7% of
  4,120 packets with the variance of independent loss, and their 134 random-loss samples lost
  29.1% of 5,360. The seeded netem generator of the failed qdisc, replayed from the seed the kernel
  reported, draws 20.0% losses. Forty packets of a working 20% loss miss the 5% floor about once in
  700 samples, so the loss profiles now sample 400 packets. Chaos run
  [39330398655](https://github.com/nervix-io/nervix/actions/runs/39330398655) qualified the larger
  samples on GitHub-hosted workers, with Linux 6.17 and 7.0, against the release image of
  `e69c0801`. Twelve combined runs lost 20.2% of 4,800 packets, at least 64 of 400 against the
  floor of 20, and four random-loss runs lost 30.3% of 1,600, at least 99 against 30. All 16 runs
  passed, and each sample took 5.0 seconds, against 4.9 for 40 lossy packets.


### Committed Parameter Policy In The Harness

The baseline and fresh-restore Compose projects launch every node with local prerequisites and
capabilities. After the cluster is ready, the controller applies its requested replica count,
snapshot interval, node-unavailability timeout and command retry validity through one Plexus
`ALTER CLUSTER SET` command and retains its transcript. Before graph installation, the controller
waits for a public `DESCRIBE CLUSTER` observation in which every expected node has installed the
complete committed record at the same positive revision. It keeps the description and its checked
projection as `public/cluster-parameters.txt` and `public/cluster-parameters.json`; the fresh cluster
has its own capture. The projection preserves revision identities as decimal strings and retains
every parameter value, including compound duration text. An incomplete, repeated or inconsistent
publication fails the observation.

Each pause round captures that policy before selecting its fault target. The pause verifier checks
the selected node's installed unavailability timeout against the experiment and checks its local
heartbeat in the Docker inspection. Domain-time and whole-cluster restart reports capture the
installed policy after recovery. A mixed run records requested cluster parameters separately from
node-local Raft prerequisites in its replay deployment. Restarts and later joins retain the
committed record and pass no parameter seeds; the one exception is the deliberately refused start of
[parameter return](#parameter-return), which names a parameter as its own setting. Stateful
checkpoint observations use the installed snapshot interval. The
[node-settings](#node-setting-changes) scenarios commit their changes through the same statement and
judge every node's installation through its own `DESCRIBE CLUSTER`, the same committed and running
lines.
[Node Settings](node-settings.md#committed-parameter-changes) owns the seed and parameter-change
contract.

## Spread Ingestor Owner Loss

`just chaos run ingestor-instances-owner-crash --image <immutable-image>` installs the dedicated
`fixtures/instances.plexus` graph with three globally indexed Kafka consumers on three nodes. The
existing crash controller SIGKILLs the observed owner of instance 0, verifies the outage, checks
continued ingestor and emitter progress, restarts the same container and checks recovery and the final
delivery ledger. The public description must show all three units running and ready on distinct
owners before the fault. During the outage every unit remains running and ready, only the failed
owner's unit changes owner, and each sibling keeps its exact owner. The before/after index-to-owner
JSON maps are retained beside the ordinary fault evidence. The case joins the soak inventory and
runs locally against release and diagnostic images of the same source revision.

The input topic has one partition, so Kafka may assign traffic to any one of the three consumers.
The initial ingestor metric must be positive on an observed intake node; the relay and emitter
metrics must also be positive on their distinct, explicitly placed nodes. The setup retains every
instance owner in `public/instance-owners.json` and `results/remote-path.json`.
