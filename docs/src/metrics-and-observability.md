# Metrics And Observability

Nervix exposes runtime graph metrics in two forms:

- raw Prometheus metrics at the observability server's `/metrics` endpoint
- owner-routed summarized metrics in `DESCRIBE` command output

The two surfaces use the same semantic labels where they overlap. The Prometheus registry exports
raw values for external aggregation. `DESCRIBE` reads retained runtime observations, including
derived rates and recent percentiles. The scheduled relay owner maintains and reports relay metrics.

[Errors And Diagnostics](./errors-and-diagnostics.md) defines the error information that may be
reported and its sensitivity and log-level rules. This chapter defines metric surfaces and labels.

## Observability Server

The observability listener exposes:

- `/livez`: process liveness
- `/readyz`: readiness, described below
- `/metrics`: Prometheus text output for graph, connector, command history, interconnection and allocator metrics

Use the node's observability address, not the data-plane HTTP listener:

```bash
curl http://127.0.0.1:<observability-port>/metrics
```

`/readyz` answers 200 with `ready` once all of these hold, and 503 with the first one that does not:

| What the node needs | The body of its 503 answer |
| --- | --- |
| It has installed the cluster's committed parameters and finished initializing | `waiting for live cluster parameters` |
| It knows a Raft leader | `leader unknown` |
| It has loaded the committed graphs once since it started | `no graph loaded; SHOW CLUSTER STATUS on this node says why` |

A node that starts from a graph its own version refuses therefore stays unready until every
committed graph builds on it, so a rolling update stops at it. Once a node has loaded the graphs,
only losing its leader makes it unready: a later revision it cannot load leaves its graphs running,
and leaves it ready. [The Registry View](control-plane.md#the-registry-view) says when a node loads
the graphs. The answer names no domain and gives no reason, because the endpoint asks for no
credentials.

Prometheus metrics are intentionally branch-aggregated. They aggregate across concrete relay
branches and do not include a branch key label. This keeps Prometheus cardinality bounded when a
relay is parametrized by high-cardinality values such as tenant, user, account, or device id. Branch
lifecycle metrics identify the parametrizer, not the concrete key. A partitioned relay or processor's series
carry its partition, whose cardinality is bounded by the partition count its parametrizer declares.

## The Node's Own Traces

A node provisioned with a collector exports the spans its `tracing` instrumentation records to that
collector over OTLP gRPC. Each span's resource names the configured service and the
OpenTelemetry SDK's own identity, and nothing else. [Trace Export](node-settings.md#trace-export)
lists the endpoint, the service name and the sampling, timeout, interval, queue and batch
capabilities, all shown on each node's `DESCRIBE CLUSTER` capability line. No `OTEL_*`
environment variable applies: none of them adds a resource attribute or a request header, sets a
span limit, sampler or batch, or names another collector. A span that finds the export queue full
is dropped, and export failures never reach connector retries or acknowledgements.

## Metric Labels

Graph metric series use these labels:

- `domain`: owning domain
- `target_kind`: runtime target kind, such as `RELAY`, `INGESTOR`, `JUNCTION`, `DEDUPLICATOR`, `REINGESTOR`, `WINDOW_PROCESSOR`, `EMITTER`, or `LOOKUP`
- `target`: relay or node name
- `physical_node_id`: Nervix cluster node where the metric was observed
- `direction`: `received` or `sent` for traffic, `state` for inferencer state
- `relay`: logical relay associated with the observation, or `-` when no relay applies
- `peer_kind` and `peer`: relay peer labels for node-to-relay observations, or `-` when no peer applies
- `partition`: the partition of a partitioned relay or processor recording the series, or `-`
  for a unit without partitions
- `instance`: the global index of an ingestor or emitter instance, or `-` for a non-instance unit
- `parametrizer`: the parametrizer on branch lifecycle metrics
- `reason`: branch eviction reason, either `lru` or `ttl`
- `le`: Prometheus histogram bucket boundary

For a single-input emitter, sent metrics retain that input relay as `relay`. A multi-input
emitter's received metrics identify the actual source relay, while its sent metrics aggregate the
shared emitter pipeline with `relay="-"` because one flush may contain work from several sources.

An emitter's sent metrics count the records its destination delivered, each once, however many
attempts it took: a flush that completes after retries counts its delivered records once, and a
record the destination refused is offered to the emitter's error arms and is not sent. When a flush
fails for good, the records its emitter delivered before the failure are counted as its other
records are offered to their error arms. An emitter that publishes on its own commit, such as
Iceberg, counts what each commit publishes. Sent bytes measure a delivered record's payload as the
emitter's buffer measures it; an HTTP request's method, target and headers are not payload, and a
request without a body carries none. See [HTTP inspection and
metrics](./emitters.md#http-inspection-and-metrics).

`DESCRIBE` output uses the same concepts but renders `physical_node_id` as `physical_node` for readability.

Example Prometheus series:

```text
nervix_messages_total{domain="prod",target_kind="RELAY",target="notifications",physical_node_id="node-1",direction="received",relay="notifications",peer_kind="-",peer="-",partition="-",instance="-"} 42
nervix_messages_total{domain="prod",target_kind="RELAY",target="tenant_events",physical_node_id="node-2",direction="received",relay="tenant_events",peer_kind="-",peer="-",partition="1",instance="-"} 17
```

`DESCRIBE` metric lines of a partitioned relay name the partition after the relay, for example
`messages_total received relay=tenant_events partition=1 physical_node=node-2 total=17 ...`.
Every `RELAY` series a partitioned relay records names one of its partitions, so such a relay has no
`RELAY` series with `partition="-"`. A partition's series exist on the node that owns it and are
withdrawn when that owner ends, as when the partition moves to another node. The two families about
[waiting senders](#waiting-senders) exist on every node that sends into the partition as well.

Processor input, output, latency and branch-aggregated series carry the processor unit's partition.
`DESCRIBE` gathers those series from each unit's execution owner; state replicas do not repeat a
sibling owner's series. Branch keys remain outside the Prometheus label set.

Example `DESCRIBE INGESTOR` edge metric section:

```text
metrics:
  outgoing_edges:
    messages_total sent relay=notifications physical_node=node-1 total=42 wall_rate_per_sec=12.5 domain_rate_per_sec=10 wall_rate_ema_1m_per_sec=11.2 wall_rate_ema_15m_per_sec=8.7 domain_rate_ema_1m_per_sec=9.8 domain_rate_ema_15m_per_sec=7.4
```

## Domain Prometheus Endpoints

To give Prometheus an address to scrape in a running domain, declare a VHOST and an endpoint in
that domain.

```plexus
CREATE VHOST telemetry telemetry.example.com;
CREATE PROMETHEUS ENDPOINT order_metrics ON telemetry PATH '/metrics';
```

Every live node that runs the domain serves the address. `GET` succeeds with `200` and the
Prometheus text media type `text/plain; version=0.0.4; charset=utf-8`, encoded through the
`prometheus` crate's `TextEncoder` from the route's lock-free `PrometheusExpositionRegistry`. An
endpoint with no registered measurements serves an empty body. `PROMETHEUS EXPOSITION EMITTER`s
publish `COUNTER`, `GAUGE`, and `HISTOGRAM` families onto the endpoint on the node that owns the
emitter; other live nodes serve an empty exposition for that emitter. Every exposed series carries
Nervix's `domain` and `emitter` labels alongside any user-declared `LABELS`, and two emitters in
one domain may share a metric family name when their kind, `HELP`, label names, and (for
histograms) bucket upper bounds agree.

Exposition series live in memory on the owning node only and are not persisted across failover,
drain, `ALTER`, `DROP`, or domain `STOP`/`START`. When the owning node stops or is killed, the
family disappears from its exposition and starts empty on the new owner (counters reset to zero,
which Prometheus `rate()` and `increase()` handle); no node ever exposes duplicate or stale
families. A restarted non-owner answers `503` before its route table installs and an empty `200`
exposition once routes install. The host still records delivered and rejected rows for exposition
emitters through the standard [connector interaction metrics](#connector-interaction-metrics)
(`nervix_messages_total` and `nervix_emitter_records_rejected_total`), and `DESCRIBE EMITTER`
reports the emitter's live series count against `MAX SERIES` as
`exposition_series: <active>/<max_series>`.

The node's own `nervix_*` metrics stay separate on its observability listener at `/metrics` and
never appear on a domain `PROMETHEUS ENDPOINT`. A VHOST configured for TLS uses the HTTPS listener.
Other HTTP methods receive `405` with `Allow: GET`. A withdrawn route returns `404` once the node
has installed its route table.

## Raw Metrics

The [Connector Interaction Metrics](#connector-interaction-metrics) section lists the raw
families for ingestors and emitters. Nervix also records these raw metric families:

- `nervix_messages_total`: total messages received or sent
- `nervix_batches_total`: total batches received or sent
- `nervix_bytes_total`: total bytes received or sent
- `nervix_messages_per_batch`: histogram of message count per batch. Its finite Prometheus bucket
  boundaries are `1`, `2`, `5`, `10`, `50`, `100`, `500`, `1000`, `1024`, `2048`, `4096`,
  `8192`, `16384`, `32768`, and `65536`, followed by `+Inf`. The rolling HDR histograms used by
  `DESCRIBE` track batch sizes through 65,536 messages.
- `nervix_delivery_latency_seconds`: histogram of delivery latency between graph nodes
- `nervix_relay_buffer_len`: histogram of how many batches one branch's part of a relay holds on the
  relay's owner
- `nervix_relay_wait_seconds`: histogram of how long senders on the physical node waited for their
  place in a relay, described under [Waiting Senders](#waiting-senders)
- `nervix_relay_waiting_senders`: senders on the physical node that wait for their place in a relay
  now
- `nervix_branches`: live branches with at least one runtime part on the physical node
- `nervix_entrypoint_branches`: branches currently retained by each parametrized ingestor or
  reingestor route on the physical node, labelled by `domain`, `target_kind`, `target`,
  `physical_node_id`, `relay`, `partition`, and `instance`
- `nervix_branch_evictions_total`: total branches evicted on the physical node, split by
  `reason="lru"` or `reason="ttl"`
- `nervix_message_errors_total{domain,node_kind,node,class,operation}`: total message errors each
  graph node handled, every record offered to a route's or a node's own error arms and every
  payload an ingestor's codec, connector or `RATE LIMIT` rejected, whatever was done with them. A
  batch failure, which ends a node's work without a record and is always reported, is not counted
  here. `class` is one of the eleven [error
  classes](./errors-and-diagnostics.md#the-message-error-record) (`codec`, `validation`,
  `evaluation`, `limit`, `destination_limit`, `refused`, `unavailable`, `throttled`, `timeout`,
  `interrupted`, `internal`), `node_kind` the node's kind in its snake_case name (`junction`,
  `emitter`, `window_processor`) and `operation` the work that failed (`set`, `parametrization`,
  `publish`, `decode`, `rate_limit`, `window`, ...). A node exposes a series only for a class and
  operation it has produced, and its series leave with the node. Decode and `RATE LIMIT`
  rejections count here under their ingestor beside their own families. No label carries a branch
  key or a payload value.
- `nervix_state_rows_changed_total{domain,node_kind,node,table,operation,outcome}`: total rows of a
  graph node's state that statements changed on the physical node, described under [Changed State
  Rows](#changed-state-rows)
- `nervix_placement_violating_units{domain}`: units of the domain whose live owner a winning
  `REQUIRE NODES` rule does not admit, as the physical node observes the committed schedule and
  node records
- `nervix_placement_waiting_units{domain}`: units of the domain with no live owner their node rules
  admit and no cluster node that satisfies them, as the physical node observes them
- `nervix_placement_under_replicated_units{domain}`: stateful units of the domain that keep
  replicated state and currently have fewer assigned replicas than the committed
  `RUNTIME_STATE_REPLICA_COUNT`, computed from the same source as `SHOW CLUSTER STATUS`
- `nervix_parametrizer_partition_epoch`: the partition epoch a parametrizer executes in on the
  physical node
- `nervix_parametrizer_partition_keys_pending`: concrete keys the physical node's units still have
  to move while their parametrizer changes its partition count
- `nervix_parametrizer_partition_keys_claimed_total`: total concrete keys the physical node's units claimed
  from the unit a previous partition count placed them in
- `nervix_inferencer_state_bytes`: declared native tensor bytes held by active stateful branches
- `nervix_inferencer_sessions`: loaded model sessions the unit's branches run, each once
- `nervix_inferencer_session_bytes`: native memory those sessions hold: the model, its graph and
  kernels and the working memory its pool keeps
- `nervix_inferencer_run_bytes`: working memory of those branches' model runs in progress
- `nervix_inferencer_snapshot_failures_total`: failed inferencer snapshot publication or persistence
  attempts
- `nervix_inferencer_restored_branches_total`: branches initialized from a matching published
  tensor generation
- `nervix_inferencer_reset_branches_total`: branches initialized from their declared `INITIALIZE`,
  including their first start
- `nervix_window_state_recoveries_total{domain,window,physical_node_id}`: restores of a window
  processor's branches in which some continued from a running copy and lost the rows the window
  confirmed after it, described under [Window State Recoveries](#window-state-recoveries)
- `nervix_window_dropped_rows_total{domain,window,physical_node_id}`: rows that rested in a window
  when their branch was removed, by its `TTL`, by `MAX BRANCHES` or because it was [lost with its
  list](#lost-branches). The window had confirmed them as it took them in, and no result will
  include them
- `nervix_graph_node_lost_branches_total{domain,kind,node,physical_node_id}`: branches of a graph
  node that ended with everything the graph node kept of them, because their parametrizer's list of
  branches came back from an older copy that does not name them, described under [Lost
  Branches](#lost-branches)
- `nervix_session_subscriptions`: open session subscriptions the node delivers from a relay. The
  node advertises interest in the relay to the cluster exactly while this is above zero, and the
  series stays at `0` once the relay's last subscription on the node closes
- `nervix_session_subscription_dropped_rows_total`: rows session subscriptions on the node
  discarded because their session could not take them in time: a `DROPPING` subscription when its
  queue was full, a `BLOCKING` one when the branch of the rows ended first
- `nervix_client_ingestor_producers`: producers attached to a client ingestor the node executes
- `nervix_client_ingestor_forwarded_producers`: those of them whose sessions another node serves
- `nervix_client_ingestor_outstanding_batches`: batches those producers submitted that have no
  outcome yet
- `nervix_client_ingestor_outstanding_bytes`: the Arrow IPC bytes of those batches
- `nervix_client_ingestor_admitted_batches`: batches holding a slot of the ingestor's
  acknowledgement window
- `nervix_client_ingestor_submissions_total`: batches the ingestor answered, by `outcome` and
  `cause`
- `nervix_sessions`: client sessions the node serves now
- `nervix_sessions_opened_total`: client sessions the node has served
- `nervix_session_requests_total`: requests the node's client sessions decoded, by `request`
- `nervix_session_rejections_total`: requests those sessions answered with a rejection, by
  `rejection`
- `nervix_session_cancellations_total`: requests a cancellation ended, by `stage`
- `nervix_session_transfer_parts_total`: transfer parts those sessions queued for replies larger
  than one frame
- `nervix_client_authentications_total`: calls the node's client listeners authenticated or
  refused, by `outcome`
- `nervix_jemalloc_active_bytes`: bytes in active allocator pages
- `nervix_jemalloc_allocated_bytes`: bytes allocated by the process, the C libraries it runs
  included, such as ONNX Runtime with the models it loads
- `nervix_jemalloc_mapped_bytes`: bytes mapped by active allocator extents
- `nervix_jemalloc_metadata_bytes`: bytes dedicated to allocator metadata
- `nervix_jemalloc_resident_bytes`: resident data-page bytes mapped by the allocator
- `nervix_jemalloc_retained_bytes`: retained virtual-memory mapping bytes

Histograms follow Prometheus conventions and include `_bucket`, `_sum`, and `_count` series.
Delivery latency, relay buffer occupancy and the waits of senders use these bucket boundaries:

- delivery latency seconds: `0.001`, `0.005`, `0.01`, `0.05`, `0.1`, `0.5`, `1`, `5`, `30`, `+Inf`
- relay buffer length: `1`, `2`, `4`, `8`, `16`, `32`, `64`, `128`, `256`, `512`, `1024`, `2048`, `+Inf`
- relay wait seconds: `0`, `0.001`, `0.005`, `0.01`, `0.05`, `0.1`, `0.5`, `1`, `5`, `30`, `120`,
  `600`, `3600`, `+Inf`

Prometheus receives raw values only. The `/metrics` endpoint is encoded by the Prometheus client registry, not by Nervix internal summary state. Prometheus should compute external queries, alerts, and dashboards with normal PromQL aggregation.

The two session-subscription families use `domain` and `relay` labels and describe the node that
exports them: the subscriptions its sessions hold and the rows those sessions lost. A client is told
of its own losses directly, as described in [Sessions](sessions.md). The rest of a node's session
traffic, and the authentication attempts its client listeners judge, are described under
[Client Traffic](#client-traffic).

Client-ingestor outcome children are registered when their endpoint starts, and subscription
loss counters when delivery starts. These series can appear at zero before their first observation.

## Client Traffic

Seven families describe the traffic the node's two client listeners carry, the native gRPC listener
and the web console listener, which the `transport` label names as `grpc` or `console`. They
describe the node that exports them: a session counts on the node its client connected to, and a
call counts on the node that judged its credentials. Every other label is drawn from a set fixed at
compile time. No label carries a user name, a session, request or execution identity, a domain, or
a payload value, and every child is registered at zero when the node starts, so each series appears
before its first observation.

| Family | Kind | Labels | Counts |
| --- | --- | --- | --- |
| `nervix_sessions` | gauge | `transport` | Sessions the node serves now, from the moment a session's call is authenticated until the session has released its subscriptions and its transaction binding. |
| `nervix_sessions_opened_total` | counter | `transport` | Sessions the node has served. |
| `nervix_session_requests_total` | counter | `transport`, `request` | Requests the sessions decoded, by kind: `command`, `suggest`, `choice`, `list_domains`, `select_domain`, `attach_transaction`, `inspect_transaction`, `subscribe`, `unsubscribe`, `cancel`, `attach_domain_clock`, `detach_domain_clock`, `open_ingestor`, `producer_credit`, `submit_batch`, `close_ingestor`, `open_emitter`, `read_emitter_batch`, `settle_emitter_batch` or `close_emitter`. A frame that does not decode names no kind and counts only as a rejection. |
| `nervix_session_rejections_total` | counter | `transport`, `rejection` | Requests answered with a rejection, by its reason: `invalid_request`, `unsupported_request`, `unsupported_value`, `duplicate_request_id`, `reply_too_large`, `too_many_requests_in_flight` or `server_busy`. A reply replaced by a rejection because it could not be encoded counts under the replacement's reason. |
| `nervix_session_cancellations_total` | counter | `transport`, `stage` | Requests a cancellation ended, by whether it found them `before_admission` or `after_admission`. A cancellation whose target was already answered ended nothing and is not counted here; the cancel request itself counts under `request="cancel"`. |
| `nervix_session_transfer_parts_total` | counter | `transport` | Transfer parts queued for replies larger than one frame. |
| `nervix_client_authentications_total` | counter | `transport`, `outcome` | Calls whose authentication ended `authenticated`, `missing` (no readable Basic credentials), `rejected` (an unknown user, a wrong password, or a stored hash the node could not verify) or `unavailable` (the node could not judge the credentials now). Every call counts: a session, an upload, a download and a restore, and on the console a `/console/auth` check and a resource upload. |

`rejected` deliberately does not tell an unknown user from a wrong password. The observability
listener is unauthenticated, and that distinction is what enumerating the cluster's users would
look for; an unknown user also costs the node the same credentials work, as
[Authentication](./client-session-protocol.md#authentication) describes. A rate of `rejected`
attempts is the sign of a client guessing passwords, and the `warn` record of each names the address
it came from.

## Command Execution History

Every node exposes its applied command history through these bounded metric families:

| Family | Kind and labels | Meaning |
| --- | --- | --- |
| `nervix_command_execution_records` | Gauge, `state` is `applying`, `finished` or `expired` | Retained executions in each state, including compact expiry tombstones. |
| `nervix_command_execution_retry_fence_timestamp_seconds` | Gauge, no labels | The durable retry fence as Unix seconds, absent until a fence has been committed. |
| `nervix_command_execution_admission_refusals_total` | Counter, `reason` is `expired`, `future`, `missing_timestamp` or `capacity` | Definitive admission refusals handled by this node process. |

The record counts and fence come from one applied revision at scrape time. Reading the three
existing history indexes takes constant time and does not scan executions or advance the fence.
Followers expose their own applied revision, so they may briefly trail the leader. These gauges
describe replicated state: use the leader's values for a cluster total rather than summing copies
across nodes. A restart restores them from the recovered history and fence. `time() -
nervix_command_execution_retry_fence_timestamp_seconds` shows the fence's age against the scraper's
clock, including an unexpectedly advanced fence.

Refusal counters are process-local and start at zero for all four reasons. They count refused
attempts, including a retry whose compact tombstone is still retained, rather than unique execution
references. `future` means the UUIDv7 creation time exceeds the accepted five-minute clock skew or
the timestamp range; `missing_timestamp` means the reference carries no UUIDv7 creation time.
Follower application of a refused proposal adds no event, and a leadership change neither copies
nor resets counters on either live process. Sum their rates across nodes to follow refusals as
leadership moves; a process restart resets its counters. Completion and background recovery add no
admission event, including when history maintenance has expired the completed outcome. Recovered
successful outcomes, reference content conflicts, redirects and uncertain admission outcomes add
no refusal event to these four reasons. No execution identity, domain or user appears in their labels.

See [Bounded History And Expired Identities](./client-session-protocol.md#bounded-history-and-expired-identities)
for retention and admission semantics.

## Waiting Operations

A `STOP` or a `SYNC` that an operator requested waits with no time limit of its own. Every node
exposes the `STOP` requests its applied state holds, and the leader also the `SYNC`s it runs, which
no record shows:

| Family | Kind and labels | Meaning |
| --- | --- | --- |
| `nervix_waiting_operations` | Gauge, `domain` and `kind` (`stop`, `sync`) | Requests that still wait. |
| `nervix_waiting_operations_oldest_seconds` | Gauge, `domain` and `kind` | How long the oldest of them has waited, on the observing node's clock. |

A domain without a waiting request has no series. Every node counts the same `STOP` requests, and
the leader alone counts a `SYNC`, so use the leader's values rather than summing copies across
nodes. Alert on the second when a forgotten wait should be noticed; no operation id, request or user
appears in a label. `SHOW OPERATIONS` names the ids, and [Ending A Waiting Operation By
Hand](./domains-and-time.md#ending-a-waiting-operation-by-hand) ends them.

The leader logs each `SYNC` it ran, at `info` as it ends: `a SYNC of a domain ended`, with the
`domain`, the `operation` id, the `level`, the `outcome` (`reached`, `cancelled` or `failed`), the
`cause` of a cancelled one, how many `partitions` it covered, how many of them had `reached` the
level or were `cancelled` or `failed`, and in `unsaved_nodes` how many graph nodes keep a state that
has no saved form. A save that fails is logged at `warn` by the server that could not write it, with
its cause.

## Licensing Metrics

The `nervix_licensing_` families expose the published policy and the leader's licensing requests.
Label values come from fixed declarations, with every applicable labelled child initialized to
zero. Replicated gauges describe the exporting node's applied state; use the leader's values for
a cluster total. A process restart resets its counters.

| Suffix | Kind and labels | Free policy |
| --- | --- | --- |
| `state` | Gauge, `state`: `free`, `licensed_fresh`, `licensed_due`, `licensed_overdue`, `lapsed`, `stopped`, `releasing`, `degraded` | `free` is 1; the other states are 0. |
| `decision_revision` | Gauge | Absent until a committed decision exists. |
| `deadline_timestamp_seconds` | Gauge, `deadline`: `refresh_after`, `overdue_at`, `valid_until`, `term_ends_at`, `ephemeral_expires_at`, `next_grant` | A sample is absent when its deadline does not exist. |
| `licensing_time_seconds` | Gauge | The committed licensing timestamp as Unix seconds, present after first installation. |
| `requests_total` | Counter, `operation` and `outcome` | On the leader, every operation/outcome pair starts at 0. |
| `stream_connected` | Gauge | On the leader, 0. |
| `transitions_active` | Gauge | Number of committed transitions whose effective deadline is after committed licensing time, including pending acknowledgements; 0 in free mode. |

Request operations are `activation.create`, `activation.refresh`, `activation.release`,
`activation.rotate_key` and `events.subscribe`. Outcomes are `committed`, `rejected_by_cluster`,
`refused_by_service`, `unreachable` and `timeout`. Connectivity and request families are
leader-local. Free mode supplies no decision or deadline and makes no licensing request. Licensing
limits no base feature, so no family counts nodes or domains. An activated record supplies its
committed revision and existing signed deadlines. Deadline ticks change the state gauge without rewriting those deadlines.
Released mode keeps its decision revision, reports `releasing` and exposes `next_grant` until the
last grant ends. Confirmation and local key rotation never extend those deadlines.
Activated mode also exposes `next_grant`. An unacknowledged grant uses the earlier of its committed
grace deadline and the original introducing decision's offline deadline. A refresh cannot renew
that bound. A signed acknowledgement replaces the grant; an administrator extension can move its
deadline. No metric or licensing deadline removes existing domains or cluster members.
An invalid or unverifiable response increments `rejected_by_cluster`; typed service refusals increment
`refused_by_service`, and failed transport attempts record `unreachable` or `timeout`. A request is
`committed` after its verified decision applies. When an operator's release supersedes a refresh,
before or after its answer arrives, that ending counts no outcome; its earlier failed attempts
keep theirs. An answer the leader could not write, because leadership moved or it could not confirm
its lease, counts no outcome either, and neither does one the cluster refused after the tenure its
request was decided in had ended: the cluster decided nothing about it. The connectivity
observation still records that the service answered, and the repeated or resumed operation counts
the outcome it reaches. Counters describe attempts on this process and supply no licensing authority.

See [Cluster Licensing](node-settings.md#cluster-licensing) for `DESCRIBE LICENSE` and the
committed node/domain usage definitions.

For an activated leader, `stream_connected` is 1 while an admitted licensing SSE response is held
and returns to 0 when that exact response ends or is cancelled. Followers expose no leader-local
stream sample. A healthy stream grants nothing and does not alter any signed deadline. Setup
refusals and transport failures use the existing `events.subscribe` outcome counters; successful
stream admission is observed by the gauge, without claiming a decision was committed.


## Storage Key Metrics

`nervix_storage_keys_state`, `nervix_storage_keys_entries`, `nervix_storage_keys_generations`,
`nervix_storage_keys_reload_failures_total` and
`nervix_storage_keys_last_adoption_timestamp_seconds` report what a node's storage key source
provides and how its checks went, with fixed label sets and no key name.
[Storage Keys](storage-keys.md#what-a-node-reports) owns their meaning.

## Node File Reloads

A node file reload has no metric of its own. Each attempt's outcome is a line of the node's log, and
what a node uses is read from the node, as [Verifying What A Node
Uses](node-file-reload.md#verifying-what-a-node-uses) describes. Its effects show in the families of
what it changed: the storage key metrics above, and
`nervix_interconnect_connections_established_total`, which counts the connections a node dials
again, and its peers dial to it, after it applied renewed interconnect credentials. A reload that
found no change dials nothing.

## Client Ingestors

The six client-ingestor families describe the node that executes the ingestor and use `domain` and
`ingestor` labels. The first five are gauges, rewritten whenever the ingestor's endpoint changes
them, and they are `0` once the endpoint ends. `admitted_batches` never exceeds the window the
ingestor declares, however many producers are attached.

`nervix_client_ingestor_submissions_total` is a counter with two more labels drawn from fixed sets.
`outcome` is `not_admitted`, `completed`, `processing_failed`, or `outcome_unknown`. `cause` is the
refusal of a batch that was not admitted (`invalid_batch`, `suspended`, `busy`, `draining`,
`producer_ended`, `credit_exceeded`), the first definitive row failure in submission order
(`ack_timeout`, `rejected`), the uncertainty of a batch with interrupted rows or a lost owner
(`interrupted`, `owner_lost`), or `none` for a completed batch. The counter counts submissions.
The client receives each noncompleted row through its submission outcome. No label carries a
payload value, a producer, or an attachment identity. A batch
the serving session refused before it reached the node that executes the ingestor, such as one
beyond its producer's credit, is answered by the session and not counted here. So is every batch the
node that forwards a producer answers itself once it lost the node that executes the ingestor: a
batch it never cleared for admission as `not_admitted` with `producer_ended`, and a cleared one as
`outcome_unknown` with `owner_lost`.
[Ingestors](ingestors.md#observing-client-ingestors) describes the same counts in `SHOW INGESTORS`
and `DESCRIBE INGESTOR`.

## Client Emitters

Client emitter metrics use `domain` and `emitter` labels on the executing node. The gauges
`nervix_client_emitter_consumers`, `nervix_client_emitter_forwarded_consumers`,
`nervix_client_emitter_retained_batches`, and `nervix_client_emitter_retained_bytes` describe
current in-memory attachments and prepared Arrow IPC awaiting an application decision.
`nervix_client_emitter_forwarded_retained_batches` and
`nervix_client_emitter_forwarded_retained_bytes` count the subset assigned to consumers served on
another node. `nervix_client_emitter_incomplete_batches` counts assigned batches whose application
decision is still pending. These gauges return to zero when that endpoint ends. The counters
`nervix_client_emitter_retries_total`, `nervix_client_emitter_acks_total`, and
`nervix_client_emitter_rejections_total` retain results across endpoint restarts on the same node.
Retries include explicit application retry, ACK timeout, and consumer loss; a repeated confirmed ACK
does not increment the ACK counter. `DESCRIBE EMITTER` reports the same values for the scheduled
owner.

Restoring a client producer or consumer creates a new server attachment. The attachment gauges
fall when the prior session detaches and rise only after the replacement open succeeds; retained
batch and incomplete-attempt gauges remain bounded by the existing endpoint budgets. None uses a
session, producer, consumer, delivery or attempt identity as a metric label. Applications can sample
the Rust handles' `connection()` states to distinguish an active, interrupted, restoring or
reopen-required handle. An uncertain producer result and an uncertain consumer settlement remain
typed call outcomes; these gauges do not imply replay or a confirmed ACK.

## Delivery Latency

Every processor, reingestor, and emitter input records the delivery latency of each batch it
accepts. A row's latency runs from its ingestion high watermark to the instant the input accepts the
batch. Processors and reingestors read that instant from the domain clock, so in a paced domain
their latency is measured in domain time; emitters read the wall clock. A row whose high watermark
is later than that instant has no latency and adds nothing to the histograms, although it still
counts as a received message.

A batch is recorded as a whole. Each row's ingestion watermarks travel with the batch in Arrow
buffers of Unix-nanosecond timestamps, and one pass over the high watermarks finds the batch's
latest watermark and folds every row's latency into buckets. Each latency series then takes the whole batch
in one update: the rolling histograms behind `DESCRIBE` merge the buckets under one lock with one
wall-clock reading, and the Prometheus histogram takes the batch in one flush.

- The batch's latest high watermark is its domain timestamp. It stamps the batch's traffic counters
  and places its latencies in the domain-clock windows. A batch older than a window's current step
  lands in its own step only while that step is still retained; an older step is never reopened.
- The rolling histograms record each latency to the nearest millisecond, halves rounding up, and
  record anything above 30 seconds as 30 seconds, so a slow tail is never dropped from the
  percentiles.
- The Prometheus histogram receives every latency in seconds and counts it in the boundaries
  listed under [Raw Metrics](#raw-metrics); a latency above 30 seconds counts only in `+Inf`.

## Waiting Senders

When the reader of a branch is slow, whoever sends into that branch has to wait. Two figures show
this for each relay:

| Family | Kind | Meaning |
| --- | --- | --- |
| `nervix_relay_waiting_senders` | Gauge | The senders that wait for their place in the relay now. |
| `nervix_relay_wait_seconds` | Histogram | How long each send waited for its place. A send that found it free counts as zero. |

For example, relay `orders` has 50 branches, and the reader of one of them is stuck. The sender of
that branch waits, so the gauge goes to `1` and stays there until the reader moves again. The other
49 branches flow, so nearly every send of the last minute waited zero seconds. Once the reader moves,
the gauge falls to `0`, and the histogram gains one long wait.

A sender waits, and counts, while

- its branch has no free place in the relay, or other batches of the branch go first;
- a planned change holds the relay, such as an `ALTER`, a move to another node or a new partition
  count;
- the relay's owner does not run the relay yet, or an active reader of it has no node.

Waits for memory, for the network and for acknowledgements do not count here. [Memory Room Of The
Server](#memory-room-of-the-server) and [Interconnection Metrics](#interconnection-metrics) show
those.

Both families carry the [labels](#metric-labels) of a relay's own series, with
`direction="concrete"`. A partitioned relay has a series for each partition. No label names a branch.

**Across nodes.** Each node reports the senders that wait on it, and a sender waits on one node at a
time, so the sum of the gauge over all nodes is the number of waiting senders in the cluster. The
producers of a branch on another node take turns in the owner's line: the one whose turn it is
counts on the owner's node, and those behind it count on their own. The histogram counts a batch that
goes to an owner on another node once on each of the two nodes, and a batch that travels in several
parts once for each part.

**When a wait counts.** The gauge counts a wait while it lasts, and the histogram counts it when it
ends. Any end counts: the sender got its place, gave up or was cancelled, or the relay stopped. Only
the gauge therefore shows a sender that is stuck for good. The bucket `le="0"` holds exactly the
sends that found their place free, so this is the share of the sends that had to wait:

```text
1 - sum(rate(nervix_relay_wait_seconds_bucket{relay="orders",le="0"}[5m]))
  / sum(rate(nervix_relay_wait_seconds_count{relay="orders"}[5m]))
```

**Where the series exist.** The relay's owner has both series from the moment it owns the relay, so
they are there before the first batch. Any other node has them from its first send into the relay.
They leave a node when the relay stops running there, and a restarted node counts from zero. A node
that gives a relay to another one keeps the series of its own senders, so the waits that a move
caused can still be read there. A partition that a smaller partition count leaves behind keeps its
series too, with no waiting sender, until the relay stops. Nothing replicates them.

`DESCRIBE RELAY` shows both figures of every node under [`relay_waits`](#describe-metrics).

## Interconnection Metrics

Every node also exposes its own interconnection: the authenticated HTTP/2 pools it carries internal
traffic over, the execution admission every variable-size operation passes through, its consensus
retention, the reactor delay they share, and the timing drift it sees between its peers and the
leader. These series describe the exporting node only, so they carry no node label, and they are
aggregated by dimensions whose value sets are fixed: `class`, `semaphore`, `direction`,
`operation`, `reason`, and `outcome`. None of them carries a branch key, a peer identity, a domain, or an operation
identifier.

`class` is the traffic class on transport series — `management`, `commands`, `replication`, `relay`,
or `bulk` — and the execution class on admission series — `management`, `commands`, `state_read`, `state_read_cache` and `credentials` for memory.
`semaphore` names a CPU semaphore: `data_path`, `password` or `control`. Execution byte-limit
series use `operation` values `relay_encoded`, `relay_decoded`, `relay_scratch` and `bulk_chunk`.
On transport series, `operation` is the reserved request subquota: `shared`, `append`, `transfer`,
`snapshot`, `consensus`, `discovery`, `liveness`, `progress`, `drain`, `admission`,
`cancellation`, `acknowledgements`, `state_claim`, `state_forget`, `branch_claim`,
`branch_publication`, `branch_table` or `staging_room`.

Transport pools:

- `nervix_interconnect_connections`: physical connections held, by `class` and `direction`
- `nervix_interconnect_streams`: HTTP/2 stream slots leased on outbound connections, by `class`
- `nervix_interconnect_pending_operations`: requests admitted and not yet resolved, by `direction`
  and `operation`
- `nervix_interconnect_connections_established_total`: connections established, by `class`
- `nervix_interconnect_connection_failures_total`: connections that failed to establish or ended,
  by `class` and `reason`, where `reason` is `setup`, `handshake`, `capacity`, `closed`,
  `resolution` for an attempt whose peer's advertised host did not resolve, or `prerequisite` for
  one that ended because one node cannot run beside the other: a prerequisite they must share
  differs, or a timing is outside the bound two nodes may hold apart
- `nervix_interconnect_stream_resets_total`: streams that ended without a result, by `class` and
  `reason`, where `reason` is `deadline`, `capacity`, `peer`, `shutdown`, or `malformed`
- `nervix_interconnect_requests_total` and `nervix_interconnect_request_seconds_total`: typed
  requests answered at once that completed and the round trip they took, by `operation`. Divide
  the seconds by the count for average latency; `operation="liveness"` is the peer health probe, so
  that ratio is health RTT, and `operation="progress"` is replaceable fenced domain-clock progress
  and the progress reports and queries answered at once
- `nervix_interconnect_held_requests_total` and `nervix_interconnect_held_request_seconds_total`:
  typed requests whose answer the answering node holds until it would change, by `operation` and,
  for the count, `outcome`: the [completion exchanges](./interconnect.md#application-progress) a
  node keeps open for its waiting barriers, and, as `staging_room`, a backup's waits for [staging
  room](./backup-and-restore-architecture.md#how-a-backup-takes-room) on another node. Their round
  trip includes the hold, so they never enter
  the latency series above; the seconds are how long the exchanges were open
- `nervix_interconnect_bulk_bytes_total`: bytes carried by streamed bodies, by `class` and
  `direction`. This rises while a transfer is running, so it reads as bulk progress

Relay admission:

- `nervix_interconnect_relay_channels`, `nervix_interconnect_relay_attempts`,
  `nervix_interconnect_relay_grants`: logical channels with unresolved work, attempts whose outcome
  has not been retired, and transfer grants issued and not yet spent. These aggregate bounded
  authenticated peer owners. Ending a peer releases its protocol capacity immediately, including
  when the application still borrows an admitted intake; that intake's retained metadata stays
  reserved in the node's total until its last borrow ends. A delivery whose grant waits for room in
  Data has no attempt here yet. It counts below as a grant refused for `memory` once that wait ends,
  with `nervix_held_memory_bytes` near `nervix_data_limit_bytes`
- `nervix_interconnect_relay_grant_refusals_total`: relay grants refused, by `direction` and
  `reason`. `direction="inbound"` counts the grants this node refused other nodes and
  `direction="outbound"` the refusals this node received for its own deliveries. The capacity
  reasons, `memory`, `queue_item`, `terminal_outcome` and `channel_busy`, hold the delivery back,
  and its sender asks again; a count of them that keeps rising on a sender means its deliveries are
  waiting for the receiver's room, and its ingestors are held with them. A stopping node also refuses
  with `queue_item`, from the end of its relay intake until its interconnect stops. `receive_bounds`
  asks the sender for the batch in smaller parts, because it exceeds the receiver's receive bounds.
  `row_descriptions` asks for smaller parts too, because the batch has more rows than the receiver
  reads about in one message or has relay memory for, less what the batches it sends in parts itself
  hold of it. A sender that cannot describe so many rows itself cuts the batch before it asks, which
  counts nothing here. Every other reason
  fails the delivery at once. See [Held Deliveries](./interconnect.md#held-deliveries)
- `nervix_interconnect_relay_admissions_total` and
  `nervix_interconnect_relay_admission_wait_seconds_total`: attempts resolved, by `outcome`
  (`admitted`, `rejected`, `cancelled`), and the time they spent between an accepted reservation
  and their resolution
- `nervix_interconnect_unresolved_outcome_age_seconds`: how long the oldest unacknowledged relay
  outcome has been waiting. A rising value means acknowledgements are not coming back
- `nervix_interconnect_relay_channel_watermarks`: the relay channel watermarks this node retains for
  the channels its peers opened, across every peer. Each is reserved in the node's total while
  it is retained and is forgotten only once its own retention has passed; see
  [Bounded Correlation And Peer Owners](./interconnect.md#bounded-correlation-and-peer-owners)

Execution admission:

Startup logs and `DESCRIBE CLUSTER` report the configured connector blocking permits and derived
blocking-thread ceiling. Connector interaction metrics describe the outcomes of the external calls.
See [Kafka client retirement](./connector-contract.md#kafka-client-retirement) for the native
lifetimes when a broker stops answering.

- `nervix_held_memory_bytes`: the bytes this node's graphs hold, in motion and at rest, with
  every Arrow buffer that batches share counted once: the batches in relays, route and collect
  buffers, ingest groups and their payloads before decoding (for an answer read as it arrives,
  the bytes it has not decoded yet), the credit of each batch a client producer sends, on the node
  serving the producer and on the node running its ingestor, until the batch's outcome, batches
  waiting for room in a relay and a forwarder's pending batch, deliveries between nodes (the
  sender's encoded body, and on the receiver the body, the room to decode it and the decoded
  batch), emitters' buffered records and what they prepared from them, a client consumer's
  deliveries included until its application settles them, the copy of such a delivery that the node
  serving the consumer keeps until the client has it when another node runs the emitter, the buffers a
  connector [measures itself](connector-contract.md#counting-what-a-buffer-holds), and generators'
  output. While a write to an external system is out, an emitter's payloads count twice: the ones it
  keeps to send again and the copies it handed to its connector. A buffer counts from the moment its
  batch is made or reaches its first counted holder until the buffer is freed, so memory that work
  outside these holders still keeps alive, such as a processor working on a batch, stays in it.
  The total also covers resident state, every reservation of work in motion, by its kind, in
  the node's total, which [Data](execution-primitives.md#data-admission) limits (including the
  temporary reservation for a lookup's long line), the copies the host makes of a WASM guest's
  buffers (the input it hands the guest, reserved as accepted work until the guest call ends, and
  what it reads back, each emitted envelope under `buffers` until the last batch built from its
  bytes is dropped, and a saved state, a state description or an error reason under `state` while
  the host reads it), the inferencers' loaded model sessions, each once on the node, the working
  memory of their runs in progress, the linear memory and tables of WASM guests, and the retained
  per-branch bookkeeping and metric series of live parametrized branches.
- `nervix_held_memory_by_holder_bytes`: what the holders of one kind hold now, by `holder`
  (`ingest`, `buffers`, `relays`, `waiting_for_room`, `deliveries`, `emitters`, `generators`,
  `state`, `sessions`, `runs`, `guests`, `branches`). A line counts the bytes a batch's columns carry, the visible part of each column and its
  watermark columns; a delivery counts the memory charge it holds, and a client producer's batch
  the credit it holds. A batch that two kinds hold counts in both lines, and memory only other work
  keeps alive counts in none, so the lines need not add up to `nervix_held_memory_bytes`. No label
  names a branch.
  The `state` holder covers stateful processors, the saves of WASM guests, materialized relay
  records, retained publications and loaded lookup tables. It includes distinct Arrow backing
  allocations held by state on this server and a lookup reader's long-line reservation while the
  reader holds it. The `sessions` holder covers each loaded model session once, however many
  branches run it, its retained working memory included; `runs` the working memory each model run is
  admitted with, while it runs; `guests` what every live WASM guest's linear memory and table
  are charged, scratch guests included; and `branches` the retained runtime parts, partition
  bookkeeping and per-branch metric series of live parametrized branches. The state tensors a session that keeps its working memory
  returns to a branch live in its pool, so they count in the `state` line and in the total through
  the session. [What A Model Session Holds](capacity-planning.md#what-a-model-session-holds) and
  [Guest Memory On A Node](wasm-processor-guests.md#guest-memory-on-a-node) say how they are
  measured.
- `nervix_graph_node_private_state_bytes` and `nervix_graph_node_shared_state_input_bytes`:
  resident state of a graph node on this server, with `domain`, `kind` and `node` labels.
  Shared input includes the full capacity of each backing allocation once across the live
  units of that graph node on the server. Each graph node retaining part of the same input
  reports that allocation independently. The server reports its physical bytes once in
  `nervix_held_memory_bytes`.
- `nervix_domain_memory_measured_bytes`, `nervix_graph_node_measured_memory_bytes` and the families
  beside them: [what each domain and each of its graph nodes holds](#measured-memory-of-a-graph) of
  `nervix_held_memory_bytes`, the limits its statements set, and the connector buffers that nobody
  measures.
- `nervix_graph_node_memory_request_bytes`, `nervix_graph_node_planned_branches`,
  `nervix_graph_node_planned_memory_bytes`, `nervix_graph_node_maximum_memory_bytes` and
  `nervix_domain_memory_planned_bytes`: what the units on this server are
  [planned to hold](#planned-memory), before and beside what they hold.
- `nervix_data_limit_bytes`: Data, the limit on `nervix_held_memory_bytes` for every request
  without an extra. What it leaves is one bound of the server's
  [memory room](#memory-room-of-the-server).
- `nervix_data_extra_bytes` and `nervix_data_extra_used_bytes`: how far each extra lets its kind of
  work take the total above Data, and how much of that its work holds now, by `extra`
  (`completion`, `transfer`, `emitting`, `quiesce`). A reservation gives back to its extra exactly
  what the extra let it take when it ends, and whenever memory frees and the extras' use adds up to
  more than the total holds above Data, the use leaks back into Data, the extra taken first first,
  so every use returns to zero once the total is back within Data.
- `nervix_data_extra_grants_total`: reservations an extra let past Data, by `extra`.
- `nervix_data_requests_waiting`: requests that wait in line for room in the total, holding
  nothing, by `kind`: `completion`, `transfer`, `emitting` and `quiesce` for work the node has
  accepted, `arriving` for a batch arriving from another node and `source` for what a source brings
  in. Nothing bounds how many wait, so a nonzero value is backpressure, never loss: accepted work is
  served first, in the order each kind asked, then arriving batches, then sources.
- `nervix_data_waits_total` and `nervix_data_wait_seconds_total`: requests granted after waiting
  for room, and how long they waited, by `kind`. A request given up while it waits counts in
  neither.
- `nervix_data_reservations_total` and `nervix_data_rejections_total`: reservations granted, and
  requests refused at once because they were larger than everything their kind may ever hold:
  Data, and for accepted work its own extra beside it.
- `nervix_execution_memory_capacity_bytes` and `nervix_execution_memory_reserved_bytes`: the
  transient memory reserved for one class, and what it is currently holding
- `nervix_execution_memory_reservations_total` and `nervix_execution_memory_rejections_total`:
  charges granted, and charges refused because they were larger than their whole class or their
  class was closed. A charge that waits for room is not refused, and an optional charge that finds
  no room, such as a retained read view, is not counted.
- `nervix_execution_operation_limit_bytes` and `nervix_execution_resident_replication_batches`: resolved relay/bulk byte ceilings and replication window.

For `state_read_cache`, an optional retained view that finds no room is not retained, and the
generator still returns a complete uncached read using `state_read` admission. Active decoded
snapshots hold that class until a state is built from them, or through source evaluation and
dispatch, and a reopened window until its rows are the running window's. Both read
classes default to 1/16 of the node's memory and accept independent overrides.

- `nervix_execution_permits` and `nervix_execution_permit_jobs_running`: how many jobs one CPU
  semaphore lets run on the blocking pool at once, and how many permits are held now, by running
  jobs or by jobs granted one that their task has not taken yet. The permits and memory capacities
  report the actual [resolved execution settings](node-settings.md#execution-capabilities), such as
  `nervix_execution_permits{semaphore="control"}`, one by default.
- `nervix_execution_permit_jobs_waiting`: jobs that found every permit of their semaphore held and
  wait for one, until their task takes the permit granted to them. Every job waits this way,
  requests included, and nothing bounds how many wait, so a nonzero value is
  backpressure, never loss: permits go to the waiting jobs in the order they asked, and a caller
  that stops waiting gives up its place
- `nervix_execution_permit_jobs_total` and `nervix_execution_permit_jobs_completed_total`: jobs a
  semaphore granted a permit, and jobs that gave theirs back. No job is refused for held permits
- `nervix_execution_permit_wait_seconds_total` and `nervix_execution_permit_work_seconds_total`:
  time admitted jobs spent waiting for a permit, and time jobs spent running while they held one

Node scheduling:

- `nervix_node_scheduler_delay_seconds_total`, `nervix_node_scheduler_delay_peak_seconds`, and
  `nervix_node_scheduler_samples_total`: how late the node's reactor has been polling work that was
  already runnable. A timer asks to be woken every 250 milliseconds; the excess it is woken by is
  the delay every other task on that worker paid

Control-plane configuration:

- `nervix_control_plane_cadence_seconds{operation="..."}` is a gauge of the scraped node's
  configured reconcile cadence or failure retry delay. Its fixed `operation` values are
  `scheduling`, `health`, and `runtime_state_retry`. The default
  values are respectively 1, 1, 0.5 and 1 seconds. Membership reconciliation, resource replication, leader maintenance, archive retention
  and restore staging maintenance follow changes and due instants. When an operation has a failure
  retry delay, it arms that delay only while a retry is owed. Resource replication has a separate
  setting for its retry delay.
  These immutable local capabilities
  change on restart; they do not describe the duration of a pass or its observed frequency. A post-work delay starts after the
  pass completes. [Node Settings](node-settings.md#control-plane-and-session-capabilities)
  lists the options and the matching incarnation claim in `DESCRIBE CLUSTER`.
- `nervix_control_plane_maintenance_passes_total{loop="..."}` counts the passes each of the scraped
  node's control-plane maintenance loops ran since it started. Its fixed `loop` values are `leader`
  (leadership, resumption, recovery and expiry), `membership`,
  `archive_retention`, `restore_staging` and `runtime_installation` (each attempt to install the
  committed runtime state). A loop runs a pass only when an event changed what it would do or
  something it keeps became due. Once an idle node has settled, the counts stay steady. While one
  node cannot apply a revision, its `runtime_installation` count grows with every retry, and the
  counts of the nodes that wait for it stay steady. A node whose graphs of the revision do not build
  does not retry, so its count stays steady as well.
- `nervix_control_plane_node_loss_proposals_total{ruling="...",outcome="..."}` counts the changes
  to the recorded node loss verdicts that the scraped node's loss judge proposed while it led, since
  it started. `ruling` is `record` (a member's recorded run is lost) or `withdraw` (that verdict),
  and `outcome` is `applied`, or `refused` when consensus took nothing of the proposal. After a
  refusal for a lease the leader could not confirm or a full retained log, the judge proposes
  nothing more until that clears or leadership or membership changes, so a leader cut off from the
  majority counts one `refused` proposal however long the cut lasts.
  [Judging A Run Lost](./interconnect.md#judging-a-run-lost) describes the judge.

Consensus retention:

- `nervix_consensus_log_last_index`, `nervix_consensus_log_snapshot_index`,
  `nervix_consensus_log_purged_index`: the highest Raft index the log holds, the highest the
  current snapshot covers, and the highest already removed. A position that does not exist yet
  reports `-1`
- `nervix_consensus_log_retained_bytes`: encoded bytes held by the node's current Raft log entries
- `nervix_consensus_snapshot_pinned_generations`, `nervix_consensus_snapshot_pinned_readers`,
  `nervix_consensus_snapshot_unreferenced_generations`: snapshot generations an outgoing transfer
  holds against deletion, the readers those pins are held for, and generations waiting to be
  deleted

Cluster prerequisites:

- `nervix_cluster_timing_drift_nodes`: the live nodes whose Raft heartbeat, gossip interval or
  clock-skew tolerance differs from the leader's, as this node's gossip sees them. It reads `-1`
  while this node knows no leader or no record the leader published, rather than a zero that would
  claim every node agrees. A difference within the bound two nodes may hold apart is counted too,
  so the series shows a rolling change in progress; `DESCRIBE CLUSTER` names the nodes and the
  values, as [Node Settings](./node-settings.md#prerequisites-at-join) describes

These series answer two operational questions directly. A class that is saturated shows a reserved
byte count at its capacity, or running jobs at its worker count with waiting jobs behind them,
while the other classes stay free — that is the isolation the pools exist for. A control answer
arriving late while bulk work runs shows up as reactor delay and as request seconds rising for the
`shared` or `liveness` operation, not as a connection failure.

## Memory Room Of The Server

A node reads these figures for each scrape and keeps none of them, so they are as old as the scrape,
and a bound, a coverage or a run that one scrape named is absent from the next one that does not have
it. Each scrape shows its own server alone: `physical_node_id` is the scraped node. `memory_class` is
`host` or `gpu`, and `memory` is the identity the
[node record](node-settings.md#physical-memory) gives the memory, such as `host` or
`GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77`.
[How Much Room A Server Has](sizing.md#how-much-room-a-server-has) explains the figures and shows
them in `DESCRIBE CLUSTER` and `SHOW NODES`.

- `nervix_physical_memory_capacity_bytes`: all of one memory, as the node found it when it started.
  A memory whose size was not reported has no sample.
- `nervix_physical_memory_room_bytes`: how much more of the server's RAM the node can take, under
  the tightest bound that is known. `bound` names that bound, `data`, `available_ram` or
  `control_group`, and `coverage` is `complete`, or `partial` while another bound could not be read.
  A scrape has one sample, whose labels change with the bound, so aggregate them away to follow a
  server: `min by (physical_node_id) (nervix_physical_memory_room_bytes)`.
- `nervix_physical_memory_bound_room_bytes`: what each known bound leaves, by `bound`. For
  `control_group` it is what the tightest control-group limit leaves, with file cache counted as
  room. The bound has no sample while no limit is set or while what is left under it is unknown.
- `nervix_physical_memory_measurement_state`: 1 for the state of each bound, by `bound` and `state`:
  `measured`, or `unknown` while a figure it needs could not be read. A `control_group` bound that is
  `measured` and has no room sample means that no limit is set. A GPU's bound is `device`, and its
  state is `unknown`: nothing on a node reads how much of a GPU's memory is free.
- `nervix_physical_memory_file_cache_bytes`: the file cache that the group with the tightest limit
  counts as used and its room counts as free. It has no sample without such a limit, or while the
  size of the cache could not be read.
- `nervix_physical_memory_reading_timestamp_seconds`: when the node began to read the figures of this
  scrape, in Unix seconds, with `incarnation`, the run of the node that read them.

No label carries a control group's path or the reason a figure is missing. `DESCRIBE CLUSTER` and
`SHOW NODES` give both.

## Planned Memory

Each server exposes what is [planned](memory-planning.md) for the units it runs. The figures follow
from the committed statements and the placement, never from what a unit holds: a stopped domain keeps
its series, and a branch that starts or ends changes none. They are worked out for each scrape, so a
unit that left the server is absent from its next one. `physical_node_id` is the scraped node, and
`memory_class` is `host`, because no figure of another class is planned yet.

- `nervix_graph_node_memory_request_bytes{domain,kind,node,physical_node_id,memory_class}`: the
  `MEMORY REQUEST` of one running copy. A graph node that writes none has no sample.
- `nervix_graph_node_planned_branches{domain,kind,node,partition,instance,physical_node_id,parametrizer}`:
  how many branches of `parametrizer` the unit is planned for, its share of `MAX BRANCHES`. A graph
  node that holds nothing for a branch has no sample, such as an emitter that only collects its input.
- `nervix_graph_node_planned_memory_bytes{domain,kind,node,partition,instance,physical_node_id,memory_class,basis,coverage}`:
  what is planned for the unit. `basis` is `request` where a `MEMORY REQUEST` gives the figure and
  `maximum` where it is the most the unit can hold.
- `nervix_graph_node_maximum_memory_bytes{domain,kind,node,partition,instance,physical_node_id,memory_class,coverage}`:
  the most the unit can hold, also where a request replaces it in the plan.
- `nervix_domain_memory_planned_bytes{domain,physical_node_id,memory_class,coverage}`: what is planned
  for all units of the domain on the server.

`kind` and `node` name the graph node, and `partition` and `instance` the unit, with `-` where a unit
has none. `coverage` is `complete`, or `partial` where something the figure should cover has no size
limit. `DESCRIBE DOMAIN` names what that is. A graph node whose input has not reported its partitions
yet has no units and so no series.

To compare a server's plans with its room, add up the domains and leave the labels that can change
aside:

```text
sum by (physical_node_id) (nervix_domain_memory_planned_bytes)
min by (physical_node_id) (nervix_physical_memory_room_bytes)
```

The room already lacks what the graphs hold now, so the two are no before and after of one figure: the
planned bytes say what the server's graphs may come to hold in all, and the room how much more the
server can take today.

## Measured Memory Of A Graph

Each server exposes what the graph of each domain holds there. [Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds) explains the figures and shows them for the whole
cluster in `DESCRIBE DOMAIN`. A scrape shows its own server alone: `physical_node_id` is the scraped node.
It reads the counts when it is asked and keeps none, so a unit that left the server, a domain that holds
nothing there any more and a coverage that no longer applies are absent from the next scrape.

What a domain holds:

- `nervix_domain_memory_measured_bytes{domain,physical_node_id,memory_class,coverage}`: what the domain
  holds on the server. A buffer that several graph nodes keep counts once. A domain that runs a unit here
  and holds nothing has a sample of zero.
- `nervix_domain_physical_memory_measured_bytes{domain,physical_node_id,memory_class,memory,coverage}`:
  the same for each physical memory. `memory` names it as in
  [`nervix_physical_memory_capacity_bytes`](#memory-room-of-the-server). A GPU without memory of its own
  uses the server's RAM, so what it holds counts there.

What a unit holds:

- `nervix_graph_node_measured_memory_bytes{domain,kind,node,partition,instance,physical_node_id,memory_class,coverage}`:
  everything the unit holds, alone or by reference. A buffer that two units keep counts for both, so the
  units of a domain can add up to more than the domain holds.
- `nervix_graph_node_shared_memory_bytes{domain,kind,node,partition,instance,physical_node_id,memory_class}`:
  the part of it that the unit keeps by reference. It stays in this series when the unit is the last one
  that keeps it.
- `nervix_graph_node_memory_limit_bytes{domain,kind,node,physical_node_id,memory_class,resource}`: the most
  one running copy may take of a resource its statement limits. `resource` is `state` for the `MAX STATE
  SIZE` of a window and for the state an inferencer carries, and `guest_memory` or `guest_tables` for a
  WASM guest. A graph node without such a limit has no sample.
- `nervix_graph_node_memory_limit_used_bytes{domain,kind,node,partition,instance,physical_node_id,memory_class,resource}`:
  what the fullest running copy of the unit takes of the same resource. For a window it is the figure that
  the window compares with [`MAX STATE SIZE`](processors.md#window-processor) before it takes a row in,
  which can be more than the unit holds.

What the connector of an ingestor keeps, with corresponding families under `nervix_emitter_…` and `emitter`
for an emitter:

- `nervix_ingestor_buffer_measurement_state{domain,physical_node_id,ingestor,connector,entity,buffer,memory_class,state}`:
  1 for the buffer's accounting state. `measured` has its own observed bytes. `unknown` makes the
  subtotal partial. `included_in_node` counts with the graph node. `shared_listener` belongs to the
  physical server. `no_graph_data` holds control or durable data outside the domain reading.
- `nervix_ingestor_buffer_measured_bytes{domain,physical_node_id,ingestor,connector,entity,buffer,memory_class}`:
  what a measured buffer holds, and zero while it is empty. An `unknown` buffer has no sample here.
- `nervix_ingestor_buffer_limit{domain,physical_node_id,ingestor,connector,entity,buffer,memory_class,unit,scope}`:
  a configured quantity in its original unit. For example, `unit="messages",scope="per_owner"`
  gives the receive queue size, and `unit="bytes",scope="per_frame"` gives the frame size limit.
- `nervix_ingestor_buffer_owners{domain,physical_node_id,ingestor,connector,entity,buffer,memory_class,owner}`:
  the observed number of independent owners on this server. A driver with no count exposes no sample.
- `nervix_connector_pool_owners{domain,physical_node_id,client,connector}` and
  `nervix_connector_pool_limit{domain,physical_node_id,client,connector,unit,scope}`:
  the owner count and configured connection ceiling of a named client pool. Each appears once per
  client and physical server even when several graph nodes reference it.

`kind` and `node` name the graph node, and `partition` and `instance` the unit, with `-` where a unit has
none. What a graph node with partitions keeps for no single one of them shows under `-` too, such as the
rows an error route holds until its next flush, so add a graph node's samples up to get all it holds.
`memory_class` is `host` today, because nothing a graph runs uses a GPU yet.

`coverage` is `complete`, or `partial` while a connector that belongs to the figure keeps a buffer nobody
measures. A partial figure is what is known to be held, and the real one is at least as large. Each figure
has one sample at a time, whose `coverage` can change, so aggregate that label away to follow a figure over
time.

For example, a server has 24 MiB of the domain `orders` in its relays, and the domain also reads from
Pulsar, whose client library keeps received messages in a queue of its own:

```text
nervix_domain_memory_measured_bytes{coverage="partial",domain="orders",memory_class="host",physical_node_id="n1"} 25165824
nervix_ingestor_buffer_measurement_state{buffer="receive_queue",connector="PULSAR",domain="orders",entity="TOPIC",ingestor="events_in",memory_class="host",physical_node_id="n1",state="unknown"} 1
nervix_ingestor_buffer_limit{buffer="receive_queue",connector="PULSAR",domain="orders",entity="TOPIC",ingestor="events_in",memory_class="host",physical_node_id="n1",scope="per_owner",unit="messages"} 1000
nervix_ingestor_buffer_owners{buffer="receive_queue",connector="PULSAR",domain="orders",entity="TOPIC",ingestor="events_in",memory_class="host",owner="topic_partition_consumer",physical_node_id="n1"} 2
```

To compare what the domains of a server hold with what is planned for them, and to find the buffers behind
a partial figure:

```text
sum by (domain, physical_node_id) (nervix_domain_memory_measured_bytes)
sum by (domain, physical_node_id) (nervix_domain_memory_planned_bytes)
nervix_ingestor_buffer_measurement_state{state="unknown"} or nervix_emitter_buffer_measurement_state{state="unknown"}
```

The domains of a server can add up to less than `nervix_held_memory_bytes`. That total also covers what
the server holds for no single domain, such as a batch that is still on its way between two servers, a copy
of state that servers exchange, and the work of a statement or a backup.

## Restore Staging Metrics

Every node publishes its restore checkpoint maintenance as it runs. After each sweep that completes,
`nervix_restore_staging_bytes`, `nervix_restore_staging_keys` and
`nervix_restore_staging_limit_bytes` are gauges of the unpublished restored checkpoint key and value
bytes, their key count and the allowance the node configured or derived from its database volume,
`nervix_restore_keyspaces_disk_bytes` is the disk allocation of the shared checkpoint keyspaces, and
`nervix_restore_staging_sweeps_total` counts those sweeps; these read zero until the node's first
sweep completes. `nervix_restore_staging_reclaimed_bytes_total` counts every byte the maintenance
reclaimed: what completed sweeps removed, the released and purged chunk sets it reclaimed outside a
sweep, and the chunk sets a newer checkpoint replaced, which its header switch removed. Archive
retention publishes `nervix_restore_archive_bytes`, the staged bytes of the restore archives this
node retains for a restore to read or resume, at its last pass. Backups have no metric family of
their own. Their transfers appear in the interconnection series, and their memory appears in
`nervix_held_memory_bytes` and the Data admission series. [Backup And
Restore](backup-and-restore.md#restore-checkpoint-storage-quota-and-metrics) defines each series.

<a id="connector-interactions"></a>

## Connector Interaction Metrics

An interaction measures work at the host's connector boundary. For example, one emitter publish
attempt may make several driver calls and settle many records. It contributes one attempt outcome.
Graph `messages_total sent` measures the records delivered at the entity's declared delivery
boundary. Graph edges keep the `relay` label in `/metrics` and render it as `relay=<name>` in the
`incoming_edges` and `outgoing_edges` sections of `DESCRIBE`.

Every interaction family carries six identity labels:

| Label | Meaning |
| --- | --- |
| `domain` | Domain that owns the ingestor or emitter. |
| `ingestor` or `emitter` | Logical entity name for that side of the connector. |
| `physical_node_id` | Node that recorded the observation. |
| `instance` | Global ingestor or emitter instance index, or `-` for a `Single` unit. |
| `connector` | Vocabulary connector name, such as `KAFKA`. |
| `entity` | Entity name from its declaration, such as `TOPIC`. |

Family-specific labels in the tables below use closed sets. A partitioned graph still reports
these observations per connector instance. The partition labels on graph metrics describe those
graph units. Branch keys, external locators, payloads and error text stay out of metric labels.

The host resolves the bounded metric children for each running unit at startup. The applicable
children appear at zero before their first observation. Counters are process-local and the same
series can accumulate across task or connection restarts. Retiring an ingestor unit withdraws its
read, acknowledgement, request and intake series for that assignment. Declared event histories
and emitter counters are retained for the lifetime of the process. A new node or process starts
its own series at zero. Gauges describe current work or current failure, and task teardown clears
that task's contribution. Durable branch-aggregated graph metrics have their own [checkpoint
contract](#ingestor-unit-metrics-and-recovery).

`DESCRIBE INGESTOR` puts connector observations under `source:`. `DESCRIBE EMITTER` puts them
under `destination:`. The scheduled owners supply both sections, with the receiving node answering
for its own instance of an endpoint ingestor. Where projected with a selector, a line starts with
the full family name and its Prometheus labels. Counts use `total=<n>` and gauges use `value=<n>`.
Publish attempts, reads, endpoint requests and declared events also include the lifetime wall rate
and the one- and fifteen-minute wall EMA rates. Their domain-rate fields are `-` because these
observations have no domain timestamp. Duration histograms print `count` and `sum_seconds`.
The emitter preparation summaries and the ingestor's scalar lines are described below.

Publish, commit, sign-in, poll and transport-settlement durations share finite buckets of `0.001`,
`0.005`, `0.01`, `0.05`, `0.1`, `0.5`, `1`, `5` and `30` seconds, followed by `+Inf`.

### Connector-declared events

An entity's generated [capability reference](connector-capabilities.md) names its closed set of
connector events. At task start the host registers one zero-valued counter per declared event
under `nervix_emitter_connector_events_total` or `nervix_ingestor_connector_events_total`. Both
families carry the six identity labels and the declared `event` value.

The connector resolves a typed counter from its host during construction and retains it while
recording. Event counters appear with their wall rates under `destination:` or `source:` in
owner-routed inspection. They retain process-local history across task restarts with the same
labels; a new process starts at zero. They are not replicated or restored.

Recording performs one retained counter increment. Inspection computes the lifetime wall average
and samples the cumulative total into one-minute and fifteen-minute wall EMA estimates. Their
sampling interval is the time between inspections; an unchanged total contributes no further
events. The first inspection establishes the EMA time baseline; a later inspection with elapsed
wall time supplies its first rate sample. Domain rates are unavailable. No clock read or rate
update is added to publication.

`REDIS PUBSUB` emission declares `published_without_subscribers`. It counts each successful
`PUBLISH` whose receiver count is zero. Such a record is still delivered: Redis accepted it, as
`MODE NO ACK` promises. A positive receiver count leaves the event counter unchanged and does not
prove subscriber processing. An unanswered or failed publish does not count this event.

### Publish attempts

Both publish families add `operation="publish"` or `operation="commit"`. Each starting emitter
registers every operation and outcome counter and both histograms at zero. The commit children for
an entity without a separate commit stay at zero.

`nervix_emitter_publish_attempts_total` records one outcome per nonempty host publish attempt or
due staged commit, including each retry. It never counts one attempt per record. Its bounded
`outcome` label projects the typed result the host already handles:

- `succeeded`: the operation completed, including settled per-record rejections that do not fail
  the operation
- `transient`: an existing retryable publish failure, a stop deadline or shutdown while stalled,
  or cancellation of an attempt before it has a definitive answer
- `misconfigured`: the destination refused the write as the emitter is configured, which the host
  retries from the emitter's `BACKOFF`, growing to `MAX`, while `DESCRIBE EMITTER` shows the
  refusal on its `misconfigured:` line
- `violation`: a terminal preparation or connector-contract failure, including an unknown or
  repeated record answer

For a completed attempt that settled record rejections, use `nervix_emitter_records_rejected_total`
to see how many records reached each rejection code.

`nervix_emitter_publish_duration_seconds` observes elapsed wall time once per started attempt,
including failed and cancelled attempts. An empty flush or a commit that is still waiting for its
cadence leaves both families at their prior values.

These two lines show two successful publish attempts on the node running `notifications_out`.

```text
destination:
  nervix_emitter_publish_attempts_total{domain="prod",emitter="notifications_out",physical_node_id="node-1",instance="-",connector="REDIS",entity="PUBSUB",operation="publish",outcome="succeeded"} total=2 wall_rate_per_sec=0.5 domain_rate_per_sec=- wall_rate_ema_1m_per_sec=0.4 wall_rate_ema_15m_per_sec=0.1 domain_rate_ema_1m_per_sec=- domain_rate_ema_15m_per_sec=-
  nervix_emitter_publish_duration_seconds{domain="prod",emitter="notifications_out",physical_node_id="node-1",instance="-",connector="REDIS",entity="PUBSUB",operation="publish"} count=2 sum_seconds=0.003
```

### Sign-in attempts

Some clients name an identity instead of a secret, and the node obtains their credential itself. A
BigQuery client with `workload_service_account` is the only one today: it first asks for the
machine's own token and then for one of the service account
([Signing in to BigQuery](./emitters.md#signing-in-to-bigquery)). Only an emitter of such a client
has these two families. Their children appear at zero when it starts.

| Family | Additional labels | Meaning |
| --- | --- | --- |
| `nervix_emitter_sign_in_attempts_total` | `step="machine_identity\|service_account"`, `outcome="succeeded\|transient\|misconfigured"` | Requests sent to sign in, one for each step that started. `misconfigured` is a refusal that someone has to repair, such as a missing permission to act as the service account. Everything that can pass by itself is `transient`: no answer in time, an unusable answer, a request to slow down, or an attempt that a stop or a move cut off. |
| `nervix_emitter_sign_in_duration_seconds` | `step` | Elapsed wall seconds of each of those requests, including the failed ones. |

Emitters of one client on a node share a token, so the emitter that signed in counts the requests
and the others count none. The publish attempt that waits for a sign-in counts the wait in its own
duration. In this example, the emitter has signed in three times and was refused once:

```text
destination:
  nervix_emitter_sign_in_attempts_total{domain="prod",emitter="archive_readings",physical_node_id="node-1",instance="-",connector="BIGQUERY",entity="TABLE",step="service_account",outcome="succeeded"} total=3
  nervix_emitter_sign_in_attempts_total{domain="prod",emitter="archive_readings",physical_node_id="node-1",instance="-",connector="BIGQUERY",entity="TABLE",step="service_account",outcome="misconfigured"} total=1
  nervix_emitter_sign_in_duration_seconds{domain="prod",emitter="archive_readings",physical_node_id="node-1",instance="-",connector="BIGQUERY",entity="TABLE",step="service_account"} count=4 sum_seconds=0.52
```

### Emitter outcomes and lifecycle

These host observations carry the same six identity labels as destination attempts. Every
bounded child exists at zero when its emitter starts. Counters retain their process-local history
across task restarts; the failure gauge describes the current task. `DESCRIBE EMITTER` includes
every family in `destination:`, with its full selector and `total`, or `value` for the gauge.
The two wait counters preserve fractional seconds.

| Family | Additional label | Meaning |
| --- | --- | --- |
| `nervix_emitter_records_rejected_total` | `code="refused\|limit\|destination_limit\|validation\|evaluation\|codec"` | Source rows definitively rejected: refused by the destination, over a limit Nervix declares such as `MAX SIZE`, larger than the destination can take, holding a value that does not fit, whose expression could not be computed, or that the codec could not encode. `code` is the [error class](./errors-and-diagnostics.md#the-message-error-record) of the row's own message error, the one its error route reads as `error.class`, so the two never disagree; a rejection is always of the `REJECTED` group. The host counts a row when its message-error handling settles its rejection. |
| `nervix_emitter_records_failed_total` | None | Previously unresolved source rows whose message-error handling completed after a terminal publish failure, after the emitter gave them up, or after a broken transfer that had written them under `ON LOST IN FLIGHT FAIL`. Delivered, rejected and connector-staged rows are excluded. |
| `nervix_emitter_records_lost_in_flight_total` | `action="resend\|assume_delivered\|fail"` | Source rows a transfer that broke had at least partly written, counted once per occurrence under the [`ON LOST IN FLIGHT`](./emitters.md#lost-in-flight) action the host settled them with. A row `RESEND` keeps counts again each time a later transfer that wrote it breaks. |
| `nervix_emitter_records_retried_total` | None | Unresolved source rows selected by each retried host publish attempt, after transport acquisition. Drain retries count too. A staged commit alone presents no source rows again. |
| `nervix_emitter_records_unanswered_total` | None | Source rows of [row writes](./emitter-batching.md#row-writes-that-are-repeated-whole) whose attempt ended without an answer, counted once per attempt that ended so. Only an emitter whose store recognizes a repeated write has such writes; every other emitter keeps the family at zero. The rows are neither confirmed nor failed, and the count is no count of duplicates. A write the emitter reports as never made is not counted here. |
| `nervix_emitter_retries_total` | `cause="publish\|connect\|commit"` | Successfully scheduled retry deferrals and inline retry waits, classified by the typed operation being retried. |
| `nervix_emitter_retry_wait_seconds_total` | None | Sum of the delays actually scheduled for those retries, rather than elapsed time or a suggested backoff. |
| `nervix_emitter_give_ups_total` | None | Units of work the host stopped retrying because the emitter's [`GIVE UP AFTER`](./emitters.md#giving-up) passed since their first failed attempt: each buffered batch whose remaining rows failed as `unavailable`, and each staged commit whose rows the emitter dropped. A unit given up together with another because they share a retained payload counts once of its own. |
| `nervix_emitter_opens_total` | `outcome="succeeded\|failed\|misconfigured"` | Initial transport acquisition and every retained transport reacquisition. Failed local preparation counts once; successful local preparation delegates the outcome to acquisition. A ready instance requires no new acquisition. A cancelled acquisition counts as failed. A typed refusal of the setup counts as misconfigured. |
| `nervix_emitter_pool_waits_total` | None | Pending pooled-connection borrows that ended by success, failure or cancellation, attributed to the borrowing emitter. A borrow ready on its first poll contributes zero. |
| `nervix_emitter_pool_wait_seconds_total` | None | Elapsed monotonic wall seconds of those pending borrows, including failed and cancelled waits. |
| `nervix_emitter_confirmation_timeouts_total` | None | Host publish or commit attempts whose typed report contains `ConfirmationWindowError::AnswerTimedOut`, counted once per attempt. |
| `nervix_emitter_finishes_total` | `outcome="nothing_held\|flushed\|unsent\|failed"` | Each transport finish's typed outcome. Cancellation before an answer counts as failed. |
| `nervix_emitter_unsent_records_total` | None | Exact record counts reported by `EmitterFinishError::Unsent`, summed across finishes. |
| `nervix_emitter_transient_failure` | None | `1` while the current task has a published host or connector failure, otherwise `0`. Ending the task resets the observation to `0`; an ending predecessor cannot clear its replacement. |

Beside the lost-in-flight counts, `DESCRIBE EMITTER` shows the latest occurrence on a
`lost_in_flight_last{<selector>}` line: `action=<action> messages=<rows> at=<time>`, where `at` is
the execution time of the batch the first of those rows came from, in RFC 3339, or `-` before the
first occurrence. Like the counters, it keeps its process-local history across task restarts, and
each occurrence is also logged at `debug` with the emitter, the action and the number of rows.

These counters describe host attempts and source membership. Retrying an unresolved record can
duplicate its external delivery. Once its outcome is resolved, its retry count stops increasing.
A forced flush or live drain inherits an already pending retry's classification on its first
attempt, without scheduling another delay.

The gauge samples the existing coherent failure publication. Clearing the host failure leaves a
connector-owned failure visible, and clearing the connector failure leaves a host-owned failure
visible. A successful reacquisition can therefore coexist with a failure while publication or
commit still has unresolved work. Use the gauge with the retry families to distinguish current
unavailability from historical failures and recovery attempts.

### Emitter payload preparation

The [Emitter Batching](./emitter-batching.md#inspection-and-tuning) architecture chapter connects
these observations to packing boundaries, retry ownership and scoped performance measurements.

Payload observations use the six identity labels. The `destination:` section groups their totals
in `payloads:`, `payload_splits:`, `messages_per_payload:` and `work:` lines with the selector for
the emitting unit.

| Family | Unit and meaning |
| --- | --- |
| `nervix_emitter_payloads_total` | Successfully encoded or sized logical payload preparations. |
| `nervix_emitter_payload_source_messages_total` | Source-record memberships in those preparations. |
| `nervix_emitter_payload_encoded_bytes_total` | Exact encoded bytes at the payload's documented measurement boundary. |
| `nervix_emitter_payload_size_bound_bytes_total` | The corresponding exact size bounds; these equal measured encoded bytes because Nervix measures rather than estimates. |
| `nervix_emitter_prepared_bytes_total` | Prepared content bytes, including connector preparation such as a Sentry envelope, counted once per preparation. |
| `nervix_emitter_messages_per_payload` | Histogram of source records per prepared payload. It uses the published messages-per-batch buckets above. |
| `nervix_emitter_payload_splits_total` | Candidate halvings caused by an encoded-size limit, excluding count and metadata boundaries. |
| `nervix_emitter_work_messages` | Current source rows by `state="buffered"`, `prepared`, `in_flight` or `staged`. |
| `nervix_emitter_prepared_payloads` | Logical payloads whose membership the host retains for an answer, with their bytes or, for a row write, with its mapped columns. |
| `nervix_emitter_prepared_bytes` | Bytes of the prepared content the host currently retains. A row write keeps no encoded bytes and adds nothing here; the columns its `VALUES` computed count in `nervix_held_memory_by_holder_bytes{holder="emitters"}`. |

For codec emitters, encoded bytes mean the codec's completed record or container before connector
preparation. Keys, headers and transport framing are excluded, as they are from `MAX SIZE`.
HTTP measures its codec body, or zero for `WITHOUT BODY`; native client emitters measure Arrow IPC;
OTEL measures the prepared export request. Database emitters use the exact insert or document
boundary in [Database writes](emitters.md#database-writes). Iceberg counts the rows and physical
Parquet bytes of each prepared data file. These quantities keep their own units: the existing
`nervix_bytes_total` remains the emitter's Arrow and metadata estimate of delivered source records.
Prepared content is measured before a driver's framing or compression. A Sentry envelope can
therefore increase prepared bytes beyond the codec bytes bounded by `MAX SIZE`, while most codec
emitters prepare their bytes unchanged. Native row emitters use their documented measured request
boundary for both quantities.

A preparation is observed before its destination outcome. It can subsequently succeed, be rejected
or remain uncertain, and therefore does not mean delivery. A retained record, HTTP request, OTEL
export or client IPC payload is observed once: resending its bytes does not increase preparation
totals or the membership histogram. A native row emitter that reconstructs a request on retry
observes that new preparation. Driver request grouping and row isolation do not turn a logical
payload into several observations; these families describe the sized candidates, rather than
protocol calls or bytes on a socket. Use destination attempt outcomes alongside sent source-record
totals to distinguish retries and confirmed progress.

A native row publish loop observes each sized request when it visits that request for submission.
Requests left unvisited by an interrupted loop add no preparation observation.

A row refused before a bounded payload is produced adds no successful payload preparation.
A later destination rejection can follow a successful preparation and does not decrement
that measurement. Structured message errors and existing error-relay traffic remain the rejection
evidence; payload counters do not define a second error classification or count those rows as sent.

Work states overlap. `buffered` counts rows of Arrow carriers the host still holds, including rows
already prepared or partly answered until those carriers leave the buffer, so a [stop's
report](./domains-and-time.md#stopping-a-domain), which counts only the rows among them that are not
delivered, can name fewer. `prepared` counts the source members of retained payloads. `in_flight`
counts source rows handed to a connector in an active write, which is one request for an HTTP
emitter; a native row write can have in-flight rows without host-retained prepared bytes. `staged`
counts rows waiting for a separate commit. Do not sum these states. Owner destruction withdraws its
gauge contribution, including cancellation and terminal teardown, while counters keep their
process-local history across task restarts.

### Ingestor Source Interactions

| Family | Kind and additional labels | Meaning |
| --- | --- | --- |
| `nervix_ingestor_reads_total` | Counter, `outcome="delivered\|empty\|failed\|interrupted"` | Completed broker reads and scheduled polls by outcome. |
| `nervix_ingestor_read_payloads_total` | Counter | Raw payloads returned by reads and polls before decoding and admission. |
| `nervix_ingestor_read_bytes_total` | Counter | Bytes of those raw payloads. |
| `nervix_ingestor_poll_duration_seconds` | Histogram | Elapsed wall seconds of scheduled polls, including failed and interrupted polls. |
| `nervix_ingestor_endpoint_requests_total` | Counter, `outcome` as listed below | Requests and data frames answered by each bound endpoint ingestor. |
| `nervix_ingestor_endpoint_pause_waiting_requests` | Gauge | Requests whose senders are waiting for the body to enter the graph. |
| `nervix_ingestor_endpoint_pause_waiting_bytes` | Gauge | Bytes in those waiting request bodies. |
| `nervix_ingestor_endpoint_pause_refusals_total` | Counter, `cause="buffer_full\|deadline\|intake_ended"` | Requests refused by the pause buffer, grouped by the reason they could not proceed. |

A returned nonempty message batch is `delivered`; a successful answer carrying no payload, including
an oversized-only answer, a resume request or end of input, is `empty`. A read returning an error is
`failed`. A broker's interrupted answer is `interrupted` even when it returns a gathered prefix;
that prefix still contributes its raw payloads and bytes and follows the existing intake path. A
broker read is interrupted by a stop, by a quiesce change, and, where the loop has to drive the
transport's session, by a flush that waits for a relay whose readers are behind.
A paced poll cancelled by a quiesce change or stop is `interrupted`. A message a poll read that its
connector cannot decode is a [decode rejection](ingestors.md#when-the-codec-refuses-a-payload)
rather than a failed poll, and the payloads the poll returned beside it decide whether it is
`delivered` or `empty`. A driver error that prevents a poll is `failed`.

Raw payload and byte totals measure the batches a broker read or paced poll returned, before
decoding, filtering, timestamp admission or waiting for unfolding capacity. Replaying a retained
buffer does not increment them; a transport redelivery is a new read and does. Request-scoped
endpoints and client producers perform no transport read or scheduled poll, so their read counters
stay zero. Their intake and refusal counters keep their own meaning. Only paced polls contribute
duration samples: a broker read waits for arrivals, so its elapsed time is not measured.

An `HTTP ENDPOINT` or `WEBSOCKETS ENDPOINT` unit follows its read/poll lines with one
`nervix_ingestor_endpoint_requests_total` line for each outcome, with its total and wall rates.
These ingestors execute on every live node, so `DESCRIBE INGESTOR` reports the counts of the node
that answers it, as it does their quiesce counters, and each node's `/metrics` reports its own.
Every request, and every WebSocket data frame, is counted once for each ingestor bound to its
route, under the outcome that ingestor reached:

| `outcome` | The ingestor |
| --- | --- |
| `accepted` | took it in: in `MODE NO ACK` it dispatched it into its graph or its endpoint `BUFFER` retained it (HTTP 202); in `MODE ACK` its acknowledgement root completed (HTTP 200, `completed`). |
| `busy` | had no free slot in its `MODE ACK MAX` response window or could not fit an acknowledged request in the pause buffer (HTTP 503, `not_admitted` with `busy`). |
| `refused` | refused new intake under quiesce, overflowed or ended a waiting `MODE NO ACK` request (HTTP 503), or in `MODE ACK` one of its routes refused the decoded input (HTTP 400). |
| `not_admitted` | could not unfold an HTTP body at all, because the node is stopping or the unfolding needs a charge larger than its whole memory class, or removed a waiting acknowledged body when its deadline or intake ended (HTTP 503). The first also counts in `nervix_ingestor_unfolding_refused_total`. Otherwise a body waits for a data-path permit while its request lasts, as a WebSocket frame in `MODE NO ACK` does. |
| `decode_rejected` | consumed it as a decode rejection because its codec refused the payload, which `nervix_ingestor_decode_rejections_total` counts too (HTTP 202 in `MODE NO ACK`, 400 in `MODE ACK`). |
| `processing_failed` | admitted it without completing it: its `MODE NO ACK` dispatch into the graph failed (HTTP 202), or its `MODE ACK` acknowledgement root failed, its `ACK TIMEOUT` expired or its intake stopped while the response was held (HTTP 503). |

The pause metrics appear under `source:` in `DESCRIBE INGESTOR` and in the node's `/metrics`.
The waiting gauges count requests still waiting for admission. The quiesce buffer gauges also
count bodies already answered with `RESPOND IMMEDIATE`. Each `cause` has its own refusal counter.

A route refuses a request before reading its body, or a WebSocket upgrade, only when none of its
ingestors can take it, and counts that refusal once for each of them there. Otherwise every
ingestor counts the request when it is dispatched to it, so an ingestor whose quiesce refuses the
requests of a route it shares with an available ingestor counts each of them once, in this family
and in `nervix_ingestor_quiesce_rejected_total` alike. A request the listener answers before it
consults any ingestor, such as one for an unknown route, with a method other than `POST`, whose body
could not be read or that arrives while the node shuts down, is counted by none.

The read line below counts three completed Kafka reads that returned data, on instance 0. Inspect
the raw payload count and graph traffic separately to see how much each read returned and how much
input entered the graph.

```text
source:
  nervix_ingestor_reads_total{domain="prod",ingestor="notifications_in",physical_node_id="node-1",instance="0",connector="KAFKA",entity="TOPIC",outcome="delivered"} total=3 wall_rate_per_sec=0.5 domain_rate_per_sec=- wall_rate_ema_1m_per_sec=0.4 wall_rate_ema_15m_per_sec=0.1 domain_rate_ema_1m_per_sec=- domain_rate_ema_15m_per_sec=-
```

### Ingestor intake and payload handling

`source:` begins with seven scalar `family: value` lines. An ingestor with a rate limit prints its
four counters next, followed by the selector-based observations for the running unit. The last
decode rejection is also available separately as a diagnostic.

| Family | Kind | Meaning |
| --- | --- | --- |
| `nervix_ingestor_quiesce_buffered_records` | Gauge | Raw payloads held in the unit's quiesce buffers, including a draining payload until its messages enter their ingest group. What one run of the ingestor leaves there stays counted until the next run delivers it. |
| `nervix_ingestor_quiesce_buffered_bytes` | Gauge | Raw payload bytes held in those buffers. |
| `nervix_ingestor_quiesce_dropped_total` | Counter | Payloads discarded by `DROP`, buffer overflow, memory-pressure zero capacity or an interrupting termination. |
| `nervix_ingestor_quiesce_rejected_total` | Counter | Endpoint requests or connections quiesce refused, once per request for each refusing ingestor. |
| `nervix_ingestor_transport_redeliveries_total` | Counter | Pending settlement positions discarded after a RabbitMQ, SQS or MQTT ingestor reconnects because its broker will redeliver the unconfirmed positions. |
| `nervix_ingestor_decode_rejections_total` | Counter | Payloads consumed after the codec refused them, and messages of a paced poll its connector could not decode, each offered to the ingestor's own error arms. |
| `nervix_ingestor_oversized_payloads_total` | Counter | Payloads dropped because they exceeded the entity's message-size bound, such as a Syslog UDP datagram above `max_message_size`. |

These three additional counters are available in `/metrics`:

| Family | Meaning |
| --- | --- |
| `nervix_ingestor_unfolding_refused_total` | Endpoint request bodies answered as refused because the node could not unfold them at all: it is stopping, or the unfolding needs a charge larger than its whole memory class. Their senders send them again. Every payload, endpoint bodies included, otherwise waits for a data-path permit, and waiting leaves the count unchanged. [When Every Data-Path Permit Is Held](ingestors.md#when-every-data-path-permit-is-held) explains the admission paths. |
| `nervix_ingestor_header_values_dropped_total` | Invalid UTF-8 header values skipped while retaining their valid siblings and the payload. Applies to `HTTP REQUEST` responses, `HTTP ENDPOINT` requests and `WEBSOCKETS ENDPOINT` upgrades. Requests and upgrades count once per invalid value for each bound ingestor. |

### Ingestor Acknowledgement And Lifecycle

These host observations carry the same six identity labels as the read families. Every bounded
child exists at zero when the unit is registered. Counters retain their process-local history
across task restarts of the same unit; the failure gauge describes the current task. `DESCRIBE
INGESTOR` lists every family in `source:` after the read lines, and an endpoint's request lines,
with its full selector and `total`, `count` and `sum_seconds` for the duration histogram, or
`value` for the gauge.

| Family | Additional labels | Meaning |
| --- | --- | --- |
| `nervix_ingestor_ack_outcomes_total` | `outcome="acknowledged\|failed\|timed_out\|shutdown"` | One per acknowledgement wait the ingestor settled: a batch under batch settlement, or each delivery a RabbitMQ `ACK PARALLEL` ingestor settles individually. `failed` is a tree the graph failed, such as an emitter that refused a record; `timed_out` is a tree that reported no progress for the ingestor's `ACK TIMEOUT`; `shutdown` is a wait that the ingestor's stop ended. |
| `nervix_ingestor_transport_acknowledgements_total` | `operation="acknowledge\|reject"`, `outcome="succeeded\|failed\|misconfigured"` | Every acknowledgement or rejection of read positions the ingestor's transport completed, including a rejection the host retries after resuming. |
| `nervix_ingestor_transport_acknowledgement_duration_seconds` | `operation="acknowledge\|reject"` | Elapsed wall seconds of each of those transport operations, such as a Kafka consumer-group commit or an SQS deletion, failed operations included. |
| `nervix_ingestor_resumes_total` | `outcome="ready\|waiting\|failed\|misconfigured"` | Every completed resume of the ingestor's connector. It can become ready, wait for an external assignment, fail, or receive a typed refusal of the setup. A resume that was cancelled before completion does not count. |
| `nervix_ingestor_suspends_total` | `cause="quiesce\|read_failure\|rejection"` | Every suspension of a ready connector: by a quiesce that suspends intake, by a read that failed and left the connector needing a resume, or because a rejection failed and the transport must be reopened before the same positions are read again. A connector asking for a resume without a failed read, such as after a Kafka domain-offset reassignment, counts only its resume. |
| `nervix_ingestor_unconfirmed_stop_positions_total` | None | Positions the ingestor read whose acknowledgement trees had not all resolved when it stopped, including a batch that still waited for a data-path permit. A transport that keeps positions presents them again by its own redelivery contract. |
| `nervix_ingestor_transient_failure` | None | `1` while the current task has a published failure, otherwise `0`. `DESCRIBE INGESTOR` shows its cause on the corresponding status line. Ending the task resets the observation to `0`; an ending predecessor cannot clear its replacement. |

Broker ingestors record every family. Paced ingestors acknowledge nothing on a transport, so they
record resumes, suspensions and the transient failure. An endpoint answers its sender and a client
producer its batch's outcome instead, so their acknowledgement, transport, lifecycle and stop
counters stay at zero. Endpoints count their requests in `nervix_ingestor_endpoint_requests_total`,
and client producers keep the outcomes of [Client Ingestors](#client-ingestors).

A tree that has already resolved keeps its outcome when the ingestor observes a stop at the same
poll. A domain's graceful `STOP` ends intake and lets the work in motion finish before any node
tears the domain down, so a tree in motion resolves as it would have without the stop. What the
stop cuts, held work and work an `ENFORCE` ends, ends as each node's teardown reaches it,
independently on each node: a remote emitter can drop its held tree before the ingestor stops,
producing a `failed` wait and a transport rejection instead of a `shutdown` wait and an unconfirmed
stop position. Only a tree still unresolved when the stop ends its wait contributes to the
unconfirmed-stop counter.

An ACK timeout is not a failed tree. The tree that went silent is not resolved by the timeout: the
ingestor rejects the batch, its transport presents the positions again, and the earlier delivery
may still complete. The ingestor's error event names the expired `ACK TIMEOUT` as a timeout, and a
failed tree's event keeps the reason its failing branch gave. Transport durations start when the
ingestor asks its transport to acknowledge or reject and end when the transport answered, as far as
its [acknowledgement confirmation](./connector-contract.md#confirmed-acknowledgements) reaches, so
they exclude the graph wait. A broker ingestor's transient failure clears once its transport
confirms an acknowledgement again; a paced ingestor's clears once a poll or resume succeeds.
Recording touches retained atomic children, with no label resolution or registry access, and
changes no delivery, retry or error policy.

### Ingestor Rate Limits

An execution unit whose ingestor writes [`RATE LIMIT`](./ingestors.md#rate-limits) resolves six
families with the six identity labels of the read families when it starts, so each series exists at
zero before the first hold, return, or rejection, and withdraws them with the unit's other series. A
unit whose ingestor writes no `RATE LIMIT` has none of them.

| Family | Type | Meaning |
| --- | --- | --- |
| `nervix_ingestor_rate_limit_paused_total` | Counter | Every time the unit paused its source (or suspended client-producer admission) because a `RATE LIMIT … PAUSE` allowance had no room, either before a read or after returning excess read messages or answering rows not taken. A pause counts as it starts, so a long one is visible while it lasts. |
| `nervix_ingestor_rate_limit_returned_total` | Counter | Read messages returned unconsumed to the transport, or client-producer rows answered `NotTaken`, after a `RATE LIMIT … PAUSE` clause refused a message or row in the batch. |
| `nervix_ingestor_rate_limit_throttled_total` | Counter | Already-read payloads and client-producer rows consumed as `THROTTLED` errors when a `RATE LIMIT … SKIP` allowance had no room. |
| `nervix_ingestor_rate_limit_pause_seconds_total` | Counter | The seconds those pauses lasted on the node's physical clock, added as each ends, a pause that a quiesce change or a stop ended included. |
| `nervix_ingestor_rate_limit_rejected_total` | Counter | Payloads or client-producer rows consumed because they cost more than a clause's `BURST`, each offered with operation `rate_limit` to the ingestor's own error arms. |
| `nervix_ingestor_rate_limit_program_rejections_total` | Counter | Payloads or client-producer rows consumed because a clause's measure failed on them, reported the same way. |

`DESCRIBE INGESTOR` writes each of the unit's clauses as a `rate limit:` line after its `mode:`
line with its `PAUSE` or `SKIP` word, and, in its `source:` section, the six values under their
family names, the pause seconds
to the millisecond. Like the other ingestor families they are process-local: an allowance starts
full in a unit's next task or on another node, and its counters start where that node's series
stand.

## DESCRIBE Metrics

`DESCRIBE` commands include metric summaries for the described target when metrics exist. For a
scheduled target, the request is answered from its owner. An ingestor that runs on every live node,
such as an `HTTP ENDPOINT` ingestor, has no single owner, so the node that receives `DESCRIBE
INGESTOR` answers for its own instance. The `source:` and `destination:` sections report [connector
interactions](#connector-interaction-metrics). Node traffic is grouped under `incoming_edges` and
`outgoing_edges`. Relay descriptions keep how full the places of the relay's branches are under
`relay_buffers`, and how its senders wait under `relay_waits`, rather than mixing relay traffic into
the relay node:

```plexus
DESCRIBE RELAY notifications WHERE (user_id = 42);
DESCRIBE INGESTOR kafka_notifications;
DESCRIBE JUNCTION route_notifications;
DESCRIBE DEDUPLICATOR dedup_txns;
DESCRIBE REINGESTOR repartition_notifications;
DESCRIBE WINDOW PROCESSOR latency_window;
DESCRIBE EMITTER kafka_notifications_out;
DESCRIBE HASH MAP user_profiles;
DESCRIBE DOMAIN;
```

`DESCRIBE DOMAIN` is answered by the node that receives it and summarizes active-domain traffic
from that node's own metric state. Traffic is counted on the node that observed it, under that
node's `physical_node`, so the traffic another node observed is in that node's answer: run
`DESCRIBE DOMAIN` on each node to see the traffic of the whole cluster. Its
`input_output` section aggregates ingestor and emitter metrics. Its `processed`
section aggregates metrics for all runtime nodes in the domain, including
processing nodes.

Its memory sections cover the whole cluster, whichever node answers. `memory plan:` lists what each
graph node is planned to hold. `memory now:` lists the live branches of each parametrizer, what each
graph node holds beside its plan and its limits, and what each server and the whole cluster hold for the
domain. [Read The Plan](memory-planning.md#read-the-plan) and [Read What A Graph
Holds](memory-planning.md#read-what-a-graph-holds) explain them.

`DESCRIBE EMITTER` reports a `status:` of `OK`, `WAITING`, or `ERROR`, with a `detail:` line
explaining anything other than ordinary operation. `WAITING` means the emitter is healthy but holds
no connection because it has asked a shared client's pool for one and has not been given it yet;
see [Database Client Connection Pools](database-client-pools.md). A full pool is a waiting state,
not a failure, so an acquisition timeout or a lost connection is reported as `ERROR` instead.

Below it, `transient error:` shows the failure the emitter is retrying, and `reconnect backoff:` and
`reconnect wait:` show the retry's delay and what remains of it. `server back-off:` shows the delay
the destination asked for with that failure and the field it stated it in, such as
`Retry-After 1h` or `gRPC RetryInfo 2s`, or `-`; the retry waits it only up to its `MAX`, so
`reconnect backoff:` can read shorter. `misconfigured:` shows why the external setup prevents
the operation. The first retry waits `BACKOFF`. Further failures grow the delay up to `MAX`, and
success resets it to `BACKOFF`. The status line that does not apply reads `-`. `give up in:` shows
how many milliseconds remain before the emitter's [`GIVE UP AFTER`](./emitters.md#giving-up) gives up
the oldest unit it retries, or `-` when no unit's clock runs.

`DESCRIBE INGESTOR` reports transient transport errors and setup refusals on the corresponding
`transient error:` and `misconfigured:` lines. `reconnect backoff:` shows the length of the wait
before the next attempt, which the ingestor's [retry cadence](ingestors.md#retry-cadence) gives, and
`reconnect wait:` what remains of it. Both keep their last values while the next attempt runs, the
remaining wait at `0s`, and read `-` once the failure clears.

`DESCRIBE INGESTOR` also reports the declared `quiesce:` policy, current `quiesce state:`, all
four quiesce values and the node's `nervix_ingestor_transport_redeliveries_total`,
`nervix_ingestor_decode_rejections_total` and `nervix_ingestor_oversized_payloads_total`, using
their Prometheus family names, and
`last decode rejection:`, the latest decode rejection on that node or `-`. A connected ingestor in
any active mode is reported as `status: quiesced`, not `stopped`. Per-payload activity remains at
debug or trace log levels and payload values are never logged.

Counter summaries include:

- `total`: accumulated raw counter value
- `wall_rate_per_sec`: total divided by wall-clock elapsed time since the local series started
- `domain_rate_per_sec`: total divided by the observed domain-time span, when records carry domain timestamps
- `wall_rate_ema_1m_per_sec` and `wall_rate_ema_15m_per_sec`: exponentially decayed wall-clock rates
- `domain_rate_ema_1m_per_sec` and `domain_rate_ema_15m_per_sec`: exponentially decayed domain-clock rates

Histogram summaries include:

- `p50_1m`, `p90_1m`, `p99_1m`: one-minute wall-clock decayed percentiles
- `p50_15m`, `p90_15m`, `p99_15m`: fifteen-minute wall-clock decayed percentiles
- `domain_p50_1m`, `domain_p90_1m`, `domain_p99_1m`: one-minute domain-clock decayed percentiles
- `domain_p50_15m`, `domain_p90_15m`, `domain_p99_15m`: fifteen-minute domain-clock decayed percentiles

Graph-edge histogram `DESCRIBE` lines do not include raw `count` / `sum` values or rates. For `messages_per_batch`, the raw observation count is the batch count and the raw sum is the message count; those are already reported clearly by `batches_total` and `messages_total`. The histogram answers distribution questions such as typical and tail batch size. Percentiles are rendered as decimal estimates interpolated within the configured histogram bucket range rather than as raw bucket boundary labels. The same rule applies to delivery latency: `messages_total` and `batches_total` answer throughput questions, while `delivery_latency_seconds` answers latency distribution questions. Connector-interaction durations use the separate `count` and `sum_seconds` summary described above.

Relay buffer summaries use `relay_buffer_len`. Each time a batch enters the relay, its owner
observes how many batches the batch's branch holds there with it, and `capacity=<n>` shows how many
places each branch has. `DESCRIBE RELAY` reports the observed lengths of all branches as percentiles
instead of rendering a separate current depth per branch. Batches on their way between two nodes,
and those that another node holds for its own consumers, are not part of the metric.

Relay wait summaries use `relay_wait_seconds`. Senders wait on the relay's owner and on every node
that sends to it, so `DESCRIBE RELAY` asks every live node. This relay runs on `node-1`, a producer
on `node-2` sends into it too, and one branch is stuck:

```text
  relay_waits:
    relay_wait_seconds concrete relay=orders physical_node=node-1 waiting_senders=1 p50_1m=0.0 p90_1m=0.0 p99_1m=0.012 p50_15m=0.0 p90_15m=0.0 p99_15m=0.004
    relay_wait_seconds concrete relay=orders physical_node=node-2 waiting_senders=0 p50_1m=0.0 p90_1m=0.0 p99_1m=0.0 p50_15m=0.0 p90_15m=0.0 p99_15m=0.0
```

Each line belongs to one node, and to one partition of a partitioned relay. `waiting_senders=<n>` is
how many senders wait there now. The percentiles are how many seconds its sends waited, recorded to
the nearest millisecond, and a wait of more than an hour as one hour. A node has a line for what it
owns, and for what it had a sender for in the last fifteen minutes. A node that gives no answer has a
line with the reason instead, `node-3 did not answer: <reason>`, and the command still succeeds.
`DESCRIBE RELAY ... WHERE (...)` has no such lines, because no wait is recorded for one branch.
[Waiting Senders](#waiting-senders) explains what counts as a wait.

A `-` value means the derived value is not available. This is common for domain-clock values when no domain timestamp has been observed or when the observed domain-time span is zero.

## Inferencer State

Every inferencer execution unit registers its four state families and its two session families at
zero when it starts, including a stateless unit. They use the processor label set with
`target_kind="INFERENCER"`, `direction="state"`, and `relay`, `peer_kind` and `peer` set to `-`. The
unit supplies `partition` and `instance`; branch keys are never labels. State replicas do not
register another execution owner's series. The series are withdrawn when their unit and retained
reporting handles end.

`nervix_inferencer_state_bytes` counts declared native `F32` bytes once for each active branch's
state session. Ending that session releases its count. It excludes ONNX session allocations, which
`nervix_inferencer_session_bytes` counts, snapshot framing, temporary encoding buffers and stored
replica snapshots. The initialization counters distinguish a branch restored from a matching
generation from one started from `INITIALIZE`; the latter includes a fresh branch and a branch whose
previous incarnation cannot be reused.

`nervix_inferencer_sessions` counts the ONNX Runtime sessions the unit's branches run, each once,
and `nervix_inferencer_session_bytes` the native memory they hold: the model, its graph and kernels
and, under `WORKING MEMORY RETAINED`, what the session's pool has taken for its runs. A node loads
one session of a model for every branch that runs it, so a session that several units or
inferencers run shows in each of their figures and once in the node's held memory, and each unit's
figure grows with the runs of any of them. `nervix_inferencer_run_bytes` counts the working memory
each run of the unit's branches is admitted with, while it runs. A branch binds to its model's
session on its first batch, so a unit without input reports zero. A session leaves a unit's figures
when the unit's last branch that runs it ends. `DESCRIBE INFERENCER` reports the same figures. [What A Model Session
Holds](capacity-planning.md#what-a-model-session-holds) says how the bytes are measured and what
they leave out.

`nervix_inferencer_snapshot_failures_total` counts failed snapshot publication and persistence
attempts, including a failed final write. Failures log at `warn` at most once per unit per
snapshot interval, including during shutdown. Every failure increments the counter even when
its warning is suppressed. Input rows do not trigger snapshot-failure logs.

`DESCRIBE INFERENCER` keeps the static model declarations and each unit's published-state counts,
bytes and revision progress in typed fields before rendering text. Its counts read the published
generations and can lag the live session until publication. Each revision summary is a maximum
over independent branch-local sequences at that stage. It is not a common checkpoint or a
readiness verdict. Replica progress is the owner's latest confirmed observation; unavailable
progress stays unavailable, and a known revision zero stays zero. No tensor or branch-key value
is read to produce the summary.

## Window State Recoveries

A window confirms each row as it admits it, so a window branch that continues from a running copy
of its window, after a crash, a forced recovery, an enforced stop, a power loss or a restore from a
`WITHOUT PAUSE` backup, has lost the rows it confirmed after that copy, and no source sends them
again ([Window Acknowledgements And
Recovery](processors.md#window-acknowledgements-and-recovery)).
`nervix_window_state_recoveries_total{domain,window,physical_node_id}` counts such restores on the
physical node: one increment for each restore of a window processor's branches, and for each branch
a partition move installs, in which a branch continued from a running copy. Each increment matches
one `info` event, `window branches continued from running copies; rows the window confirmed after a
copy are lost`, whose `branches`, `oldest_copy_published_at` and `oldest_copy_age` fields say how
many branches continued from a running copy and how old the oldest copy was in domain time. No label
or field carries a branch key. A restore whose every branch continues from a final copy, the copy a
planned ending or a quiesced backup cut leaves, counts nothing.

Such a restore can bring back a branch that the recovered list of branches of its parametrizer's
partition does not name. That branch ends, and [counts as lost](#lost-branches) if the list is older
than the branch. The `branches` of the recovery event includes it, because its window did come back
from a copy.

## Lost Branches

When the node that keeps a parametrizer partition's list of branches is lost, the copy that takes
over can lack the branches that began last. They end on every node, with whatever its graph nodes
kept of them ([Branches Lost With Their List](processors.md#branches-lost-with-their-list)).
`nervix_graph_node_lost_branches_total{domain,kind,node,physical_node_id}` counts them on each
physical node that kept something of them, once for each graph node. `kind` is the kind of the graph
node in its snake_case name: `window_processor`, `deduplicator`, `reorderer`, `correlator`,
`inferencer` or `wasm_processor`. An inferencer counts only when it declares `STATE`.

Each increase matches one `info` event of a partition of that graph node, `branches ended because
their parametrizer's list of branches came back from an older copy that does not name them`. Its
`branches` field says how many ended, and its `lost` field what was lost with them. No label or
field carries a branch key. A branch that its partition ended by its `TTL` or by `MAX BRANCHES` does
not count here; [`nervix_branch_evictions_total`](#branch-lifecycle-signals) counts those. A graph
node without a sample has lost no branch on that physical node since the physical node started.

## Changed State Rows

`DELETE ... STATE` removes rows of a deduplicator's keys or of a materialized relay's records, and
`UPDATE ... STATE` corrects a materialized relay's records in place ([Changing
State](state-inspection.md#changing-state)).
`nervix_state_rows_changed_total{domain,node_kind,node,table,operation,outcome}` counts those rows
on the physical node that ran the partition when they changed. `node_kind` is the kind of the graph
node in its snake_case name (`deduplicator`, `relay`), `table` the table the statement named (`keys`,
`record`) and `operation` what it did (`delete`, `update`). `outcome` says how the statement's part on
that physical node ended:

- `applied`: it reached every branch it was asked for, or its partition moved to another physical
  node, which went on with the rest;
- `cancelled`: the client, the statement's `CANCEL AFTER` or a change of the graph node ended it
  early;
- `failed`: at least one branch could not be changed, or the physical node refused the change.

Rows count under `cancelled` and `failed` as well, because what a statement changed before it ended
stays changed. A graph node exposes a series only for an outcome that changed a row, and its series
leave with the graph node. They stay when the graph node is altered, and rows that a physical node
changed before a partition left it stay in the count of that physical node. No label carries a branch
key or a value of a row.

`DESCRIBE DEDUPLICATOR` and `DESCRIBE RELAY` show the same counts as each physical node that runs
the graph node reports them:

```text
state_changes:
  state_rows_changed_total table=keys operation=delete outcome=applied physical_node=node-1 total=17
```

Each statement also writes one `info` event on the node that served it, with the target, the table,
the counts and how the statement ended. The event carries neither the condition, nor the `SET` list
of an `UPDATE`, nor a value of a row, because each of them can be sensitive.

## Branch Lifecycle Signals

Prometheus exposes branch lifecycle state without a branch-key label:

- `nervix_branches{domain,parametrizer,physical_node_id}` is a gauge of live branch
  keys owned by parametrizer partitions on that physical node. Entry points, processors and
  generators do not add another count for the same key. Neither does the partition a key leaves
  under a new partition count: from the moment it gives the key away, the key counts in its new
  partition alone.
- `nervix_entrypoint_branches{domain,target_kind,target,physical_node_id,relay,partition,instance}`
  is a gauge of branches currently retained by each parametrized ingestor or reingestor route on
  that physical node (`partition` and `instance` are empty strings when the execution unit does not
  carry them). The same count appears under `entrypoint_branches:` in `DESCRIBE INGESTOR` and
  `DESCRIBE REINGESTOR` as
  `nervix_entrypoint_branches relay=<relay>[ partition=<p>| instance=<i>] retained_branches=<n>`.
  It carries no branch-key label and drops back to `0` as the parametrizer's partitions retire
  branches, with the series removed when the route stops.
- `nervix_branch_evictions_total{domain,parametrizer,physical_node_id,reason}` counts each concrete key
  once when its parametrizer partition decides to evict it, even if multiple local graph nodes
  hold the key. `reason="lru"` is a `MAX BRANCHES ... EVICT LRU` capacity eviction of a branch
  whose partition held more than its share of `MAX BRANCHES`; `reason="ttl"` is idle expiration,
  counted when the [drained](relay.md#ttl) branch is removed. A branch whose records cannot be
  finished stays in `nervix_branches`, and neither metric says why. A branch that was [lost with its
  list](#lost-branches) was not evicted and does not count here.
- `nervix_parametrizer_partition_epoch{domain,parametrizer,physical_node_id}` is the partition epoch
  the parametrizer executes in on that physical node: `1` until its first partition count change,
  then one more for each committed change.
- `nervix_parametrizer_partition_keys_pending{domain,parametrizer,physical_node_id}` is a gauge of the concrete
  keys the physical node's units of the parametrizer's deduplicators, window and WASM processors,
  inferencers that declare state and materialized relays still have to move while the parametrizer
  changes its partition count: the keys
  each holds that the current count places in another unit, and the keys each is claiming. It is
  `0` once every key lies in its partition; the summed value across the cluster is what
  `DESCRIBE PARAMETRIZER` reports as `keys pending`.
- `nervix_parametrizer_partition_keys_claimed_total{domain,parametrizer,physical_node_id}` counts each key the
  physical node's units claimed from the unit the previous count placed it in; within one epoch,
  the summed value across the cluster is what `DESCRIBE PARAMETRIZER` reports as `keys claimed`.

Normal shutdown, schedule replacement, and runtime detachment reduce the live gauge but do not
increment the eviction counter. A parametrizer partition's lifecycle checkpoint restores its
branch identities and activity order on failover. A schedule replacement reduces
state only for runtime nodes whose assignment changed; a drain, failover, or colocation
consolidation leaves unaffected owners continuous. Lifecycle metrics are live process-local
Prometheus state and are not persisted or replicated.

Branch-local inspection remains available through `DESCRIBE RELAY <relay> WHERE (...)`.
`DESCRIBE` does not provide a common branch inventory or eviction history. Prometheus deliberately
has no branch-key label. See
[Capacity Planning For Parametrized Graphs](capacity-planning.md) for the cost model.

## Wall Clock And Domain Clock

Nervix reports two time bases because they answer different questions:

- wall-clock rates describe actual handled load per second of real process time
- domain-clock rates describe records per second of event/domain time

For unpaced domains or records without usable timestamps, domain-clock values may be unavailable. For paced domains, domain-clock values follow the event timestamps and domain pace rather than the speed of test execution or wall-clock ingestion.

The moving rates are online exponential summaries. The percentile windows keep one bounded HDR
histogram per step, 10 seconds for the one-minute windows and one minute for the fifteen-minute
windows, rather than every observation. Both keep memory bounded and let metric state be
snapshotted and replicated without retaining the observations themselves.

## Replication And Drain Behavior

Nervix maintains internal metric state for `DESCRIBE`, edge statistics, and runtime recovery.
Stateful processor summaries may use their node-owned snapshot path. Relay metrics are different:
the relay owner is their sole authority, and buffer, traffic and branch-local relay summaries are
neither persisted nor replicated. How senders wait is the one exception: each node knows that of its
own senders alone. Whether a branch exists is the parametrizer partition's table,
which the partition persists and replicates itself.

`DESCRIBE RELAY` and `DESCRIBE RELAY ... WHERE (...)` are routed to that authority. A planned move
fences the moved subgraph, drains admitted work, and activates the committed revision before the
gate opens. Relay metrics start fresh on the new owner because they do not travel with materialized
state. When a state-replica slot exists, a live former primary becomes the first replica candidate
after the move.

Only moved runtime nodes cross that boundary. Internal `DESCRIBE` and edge metrics for unaffected
nodes and branches remain continuous during drain, graceful-shutdown drain, and placement
consolidation. There is no shutdown-specific metric family: a draining node is identified by its
phase log records and by `terminating: true` in its status, as described in
[Shutdown And Recovery](shutdown.md#observability). A timed-out precommit handoff leaves the schedule and metric authority unchanged.
Unexpected owner loss continues through failover immediately and starts fresh relay metrics on the
new owner.

The two placement gauges carry only the domain: no label names a node, a rule or a tag value. A
domain's series is removed once it has no node rule or no longer exists. Every node exports them
from its own view of the committed schedule and records, and the leader logs at `info` each unit
that starts or stops breaking a node rule, naming the domain, the unit and the rules. The schedule
line of such a unit in `SHOW CLUSTER STATUS` adds `violates=<rule>` or `waiting_for=<rule>`, the
rules comma-separated; see [Node Rules](placement.md#observing-node-rules).

The schedule line `SHOW CLUSTER STATUS` prints for a unit whose owner changed names that
transition as `transition_from=<former owner> state_recovery=<outcome>`. A planned handoff reports
`complete`. A forced recovery reports `unverified` when it staged the checkpoints that survived, and
`reset` when it recreated state, followed by `resets=` and each reset as `<component>:<cause>`. A
branch that is moving between partitions and that no surviving node has a copy of is no reset: its
new owner [takes it over again](shutdown.md#when-the-former-owner-is-gone) from the partition that
still holds it, and logs the number of such branches. The
components a replica keeps are `branch_aggregated`, `branch_lifecycle`, `deduplicator`,
`kafka_offsets`, `materialized_relay`, `wasm_processor`, `window_processor`, `inferencer`,
`reorderer_rows` and `correlator_records`. The components only an owner holds are
`required_wait_messages`, `emitter_uncommitted_records`, `iceberg_staged_rows` and
`rate_limit_allowances`; [What Each Graph Node Keeps](control-plane.md#what-each-graph-node-keeps)
lists them by kind. The causes are `missing_checkpoint`, `invalid_checkpoint`,
`conflicting_checkpoint`, `expired_branch_metadata`, naming branch-local state whose branch
lifecycle no surviving node held, and `no_replica`, naming state no replica keeps, which every
forced recovery of a graph node that keeps it reports. See [When The Former Owner Is
Gone](shutdown.md#when-the-former-owner-is-gone).

Prometheus export is a separate, live process-local registry. Traffic metrics ignore branch
identity, while lifecycle metrics retain only the bounded parametrizer name. Prometheus
registry values are not snapshotted into Nervix internal metric state and do not migrate during a
planned handoff or failover.

## Ingestor Unit Metrics And Recovery

`DESCRIBE INGESTOR` queries each unit's current owner and reports its global index, owner, running
state and readiness. Its edge metric lines render `instance=<i>`. Its connector families use the
identity labels in [Connector Interaction Metrics](#connector-interaction-metrics).

A `BranchAggregated` checkpoint belongs to an exact execution unit. Capture includes that unit's
series with each series' physical-node attribution intact. Installation replaces only that unit's
namespace, preserving a colocated sibling's live counters. After a move, later checkpoints retain
both the predecessor's and the new owner's contributions. A final snapshot selects its bytes
before a departing owner withdraws the unit's live series. The checkpoint restores the durable
summaries. The new assignment registers its raw intake and graph series in its own process.
Inspection discovers the current units through a key-only checkpoint listing, including before a
stopped ingestor is restarted, and never substitutes one sibling's measurements for another's.

## Listener Capacity Observations

Startup logs and each node's committed `DESCRIBE CLUSTER` claim expose every
[Listener Bound](node-settings.md#listener-bounds). Retained HTTP input and body-assembly workers
reserve in Data as a source's new work, which `nervix_held_memory_bytes`,
`nervix_data_requests_waiting{kind="source"}` and the Data counters show. A refused oversize body
leaves no retained reservation or admitted relay payload. `nervix_sessions` returns to
its preceding value when HTTP/2 keepalive reaps an unresponsive gRPC session.
