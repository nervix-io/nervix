# Name Resolution

Nervix turns host names into addresses when a node connects to its peers, when a connector opens a
connection to an external system, and when a native client opens a session. Wherever Nervix decides
how a host is resolved, it asks one resolver owned by the `nervix-dns` crate: Hickory's
asynchronous DNS client, configured from a `resolv.conf`-format file and a hosts file and held to
the cache, time and concurrency bounds this chapter describes. A lookup through it never occupies
Tokio's blocking pool and never calls the C library resolver. Some external drivers resolve hosts
inside code that accepts no resolver from its caller; they keep the operating system's resolver,
and [Residual Resolution](#residual-resolution) names every one of them.

This chapter owns the resolver itself: its ownership and lifetime, its configuration, the order in
which it answers, its cache, its bounds and cancellation, the outcomes of a lookup, the hooks that
hand it to client libraries, the dependency features that select it, the paths that resolve
elsewhere, the simulation boundary, and the evidence behind each claim. The boundaries that
resolve through it keep their own facts, and this chapter links to them rather than restating them:

- [Cluster Interconnect](./interconnect.md#where-the-interconnect-resolves) owns when a node
  resolves its own endpoint, its bootstrap seeds and its peers, and how a failed peer lookup is
  classified and counted.
- [Connector Crates And The Connector Contract](./connector-contract.md#dns-for-http-and-iceberg)
  owns how each integration installs the resolver, dials, completes TLS, and reports a connection
  it could not open.
- [Cluster Licensing](./node-settings.md#cluster-licensing) owns the leader's outbound HTTPS
  requests and SSE stream. Both use the node resolver through the shared HTTP client and the
  committed request budget; a notification connection introduces no separate resolver.
- [Client Session Protocol](./client-session-protocol.md#leader-discovery-redirect-and-reconnect)
  owns native session connections, their seeds, redirects and reconnection.
- [Storage Keys](./storage-keys.md#protecting-the-metadata-secret) owns how `nervix-cli
  storage-keys metadata` reaches a key service, as the paragraph below on offline commands
  summarizes.
- [Errors And Diagnostics](./errors-and-diagnostics.md) owns the error types that carry a failed
  lookup through each owner.
- [Shutdown And Recovery](./shutdown.md#stopping-intake) owns how a stopping node ends a pending
  connection attempt.
- [Integration Test Lifecycle](./integration-test-lifecycle.md#dns-authorities) owns the DNS
  fixtures of the scenario harness, and
  [Deterministic Interconnect Simulation](./interconnect-simulation.md#sockets-and-dns) owns the
  simulated names of the Turmoil build.

Transport selection retains pool-slot handles in immutable target publications. A changed dial
address for the same advertised endpoint preserves those lifetimes. Established leases retain the
authenticated connection; only its reconnect worker reads the current dial policy and resolves the
endpoint again. Publication changes do not add DNS lookups to established leasing or change the
resolver, setup budget, address-attempt order, TLS name or HTTP authority.

## Ownership

`nervix-dns` sits in the engines and infrastructure layer. It owns one resolver's configuration
reading, hosts-file snapshot, answer cache and TTL bounds, the bound on concurrent lookups, the
typed outcome of every lookup, the physical connection budget that a lookup shares with the address
attempts after it, and the hooks that hand the resolver to the client libraries a node connects
with: both Reqwest versions, `hyper-util`'s `HttpConnector`, and Smithy's HTTP client. It must not
know Models, peers, connectors, graphs, or any protocol's retry policy. A caller gives it a host, a
port and a time budget, and receives addresses or a typed failure.

| Owner | What it owns about name resolution |
| --- | --- |
| `nervix-dns` | The resolver, its policy and bounds, its failures, its client-library hooks, and the connection budget and ordered address attempts |
| The server, as composition root | Loading the node's resolver once, in its startup preflight, from the node's DNS options, and handing clones to the runtime, the interconnect, and the node's own trace exporter |
| `nervix-interconnect` | When and where a peer endpoint is resolved, the TLS and HTTP/2 identity of the connection, and peer failure classification |
| `nervix-connector` | The shared HTTP client configuration that installs the resolver on the Reqwest clients of HTTP polling, Prometheus, Sentry, OTEL HTTP, Elasticsearch, Snowflake and BigQuery's sign-in |
| Each connector crate | Installing the resolver it takes from its host handle at its driver's hook, or resolving and dialling itself; its TLS, framing, protocol handshake, and the error it reports |
| The host data plane | Retry, acknowledgement, intake, quiesce and shutdown decisions around a connection that could not be opened |
| `nervix-client-core` | The native session client's resolver and the Tonic connector that dials through it |
| `nervix-storage-keys` | The resolver of one offline `storage-keys metadata` command, loaded when the first key of a key service needs it, its installation on the AWS KMS Smithy HTTP client and credentials chain, and the Tonic and metadata-token connectors a Cloud KMS key dials through |

Connector crates take the resolver from their
[host handle](./connector-contract.md#host-handles-and-declared-services), so a connector never
loads configuration or chooses a resolver itself, and the registry, which names no connector crate,
never sees DNS at all. The interconnect receives it wrapped in its `PeerResolver`, the one
seam where the Turmoil build substitutes simulated names, as
[Build Modes](#build-modes-and-the-simulation-boundary) describes.

## Resolver Lifetime

Resolver construction takes the file-source configuration and the resolved DNS policy as separate
inputs. The server supplies its node settings; native clients and test fixtures explicitly
select the declaration defaults. File-source configuration remains a small value in client
connection options, with no added handle allocation or enlarged shared handle slot.

A node loads its resolver once, at startup, as the last check of its
[startup preflight](./node-settings.md#the-startup-preflight): after the TLS material of its client
listeners, and before it binds any listener, reads its interconnect credentials or opens a store.
Loading reads the resolver configuration and the hosts file on the blocking pool, so a slow
filesystem never stalls a reactor thread, and then builds Hickory's resolver on the node's Tokio
runtime. The read is one of the declared owners of the blocking pool outside the bounded executor,
because the Rust client and the CLI load the same resolver without an executor; see
[Blocking work outside the executor](./execution-primitives.md#blocking-work-outside-the-executor).
A node reads both files again only when SIGHUP asks it to [reload its
files](./node-file-reload.md). The reload reads them with the same grammar and
settings, the explicit `--dns-name-server` list included, and builds the resolver they configure
without changing the one in use; once every file of the reload passed its check, the new
configuration is published. Every clone of the resolver, the ones the node handed to its ingestors,
emitters, interconnect and trace export included, resolves through it from its next lookup on, and a
lookup already under way finishes with the configuration it began with. The concurrency bound and
the hook budget are the node's settings, not the files', so a reload keeps them. Files that hold
what the resolver uses already change nothing and keep its answer cache; a changed configuration
starts with an empty cache. A reload that cannot read or build the configuration refuses the whole
reload, with one of the causes below, and the node keeps resolving as before.

Clones of the resolver share its configuration, hosts snapshot, answer cache and concurrency bound.
The node hands one clone to the runtime, which hands it to every ingestor and emitter that
resolves through it as a service of its
[host handle](./connector-contract.md#host-handles-and-declared-services), one to the interconnect,
and one to its own OTLP trace exporter when enabled. Nothing about the resolver is process-wide: it lives in no static, its
name-server connections and background tasks run on the runtime that built it, and they end when
its last clone is dropped. A runtime that shuts down with a lookup in flight is not held open by
that lookup.

A runtime built without a resolver exists only in unit tests that start no external connector. A
ingestor or emitter that needs the resolver fails to start there with the reason
`the node DNS resolver is not installed`; it never falls back to another resolver.

A native session client loads its resolver once per client, before its first connection, from the
host's files or from the configuration its caller names, and reuses it for the first connection,
seeds, redirects and reconnects. An owner that already holds a resolver hands its own over
instead, and the CLI passes its DNS options through. The
shared C binding always loads the host's `/etc/resolv.conf` and `/etc/hosts`.

An offline `storage-keys metadata` command of the CLI loads one resolver from the same DNS options,
with the declaration defaults, when the first key of a key service needs it; a command that uses
only local keys reads neither file. An AWS KMS provider installs it on the Smithy HTTP client that
carries its AWS KMS requests and every request of its credentials chain, so each of those hosts
resolves through it. A Google Cloud KMS provider's gRPC channel and its metadata-server token
requests dial through it with `hyper-util`'s `HttpConnector` hook. A resolver that cannot be loaded
makes the key `source_unreachable`.

## Node Trace Export

A node provisioned with a collector through `--node-trace-export-otlp-endpoint` installs its subscriber and
batch span exporter before node startup; [Trace Export](node-settings.md#trace-export) lists the
options. The lazy Tonic 0.14 connector waits for startup to publish the node's resolver. Creating
the channel performs no lookup or dial. The startup preflight loads DNS before the node binds a
listener, and startup publishes a clone to this service once it has bound its listeners and read
its interconnect credentials. Early spans remain in the batch exporter's existing bounded queue.
No second resolver is constructed, and a DNS configuration failure remains a node startup failure.

Every new collector connection uses the node's configuration, hosts snapshot, cache and concurrency
bound. The endpoint retains its hostname and authority. Waiting for resolver installation stays
outside the connection timeout so slow startup retains its early spans. Once installed,
`--node-trace-export-timeout` bounds DNS and TCP address attempts together, and the request uses
the same timeout. It defaults to ten seconds. The exporter is the OpenTelemetry protocol crate's
generated gRPC client: it sends no request metadata, compresses nothing and reads no `OTEL_*`
variable, so the environment changes neither the timeout nor where the node connects.

The node's exporter configures no Tonic TLS roots or identity. An `https` collector therefore fails
at export time with Tonic's TLS-required error even though the connector dependencies enable TLS
support. The OTEL emitter's explicit TLS configuration is a separate contract.

Export failures belong to the telemetry SDK. They neither stop a running node nor enter connector
retry or acknowledgement paths. If startup ends before installing DNS, dropping the tracing guard
closes the resolver publication so a pending connection fails without waiting for a resolver that
will never arrive. The guard flushes the provider while the node's Tokio runtime still exists.

The Tonic connector's standard-error hook owns a `TraceConnectFailure` carrying the complete
`Report<TraceConnectError>`. Resolver-installation closure, timeout and connection failures retain
their typed contexts and the connection's cause chain. DNS hook carriers are checked by paired
compiling and `compile_fail` examples in `just test-typed-ratchet-product-docs`.

## Configuration

Three server options select what the node's resolver reads. The native CLI accepts the same three
options and environment variables for its own resolver, as
[Command Line Client](./client-tools-cli.md#options) lists.

| Option | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `--dns-resolver-config` | `NERVIX_DNS_RESOLVER_CONFIG` | `/etc/resolv.conf` | A `resolv.conf`-format file: its `nameserver` lines, its last `search` or `domain` line, and the `ndots`, `timeout`, `attempts`, and `edns0` options |
| `--dns-hosts-file` | `NERVIX_DNS_HOSTS_FILE` | `/etc/hosts` | A hosts-format file consulted before DNS |
| `--dns-name-server` | `NERVIX_DNS_NAME_SERVER` | none | A name server address with its port, repeatable or comma-separated, that replaces the resolver configuration's `nameserver` lines while the rest of that file still applies |

The resolver configuration is read with the C library's grammar:

- Each `nameserver` line names a server on port 53. A server is asked over UDP and, when an answer
  arrives truncated, again over TCP. A negative answer from a server is final; the resolver does not
  ask another server whether the name exists after all.
- The last `search` or `domain` line is the search list. When the file has neither, the domain of
  the host's own name is the search list, as the C library does; a host name that is not a valid DNS
  name contributes none.
- `ndots`, `timeout` and `attempts` default to 1, 5 seconds and 2, the C library's defaults.
  `attempts` counts the tries of each query, as the C library counts them, and a file that asks for
  none still gets one; `timeout` bounds each try. `edns0` enables EDNS.
- A line the grammar cannot read is logged as the warning
  `ignored a line of the resolver configuration`, with the file and the reason, and skipped. Every
  other directive and option the grammar reads has no effect, including `sortlist`, `rotate`,
  `single-request`, `single-request-reopen`, `use-vc`, `no-aaaa`, `trust-ad` and `inet6`.

`--dns-name-server` replaces only the `nameserver` lines, so the resolver configuration must still
exist and be readable, and its search list and options still apply. The hosts file must exist and be
readable too; an empty file is valid.

Loading fails, and the node does not start, with `failed to load the name resolver configuration`
beneath `the startup preflight refused this node` and above one of these causes:

| Cause | When |
| --- | --- |
| `the resolver configuration '<path>' could not be read` | The file is missing or unreadable; the operating system's error is attached |
| `the resolver configuration '<path>' names no name server` | The file has no `nameserver` line and no `--dns-name-server` replaces them |
| `the search domain '<domain>' is not a valid DNS name` | The search list holds a name DNS cannot represent |
| `the hosts file '<path>' could not be read` | The hosts file is missing, unreadable, or cannot be parsed |
| `the resolver could not be constructed` | Hickory rejected the resulting configuration |
| `loading the resolver configuration stopped before it finished` | The blocking read did not complete because its task was cancelled or panicked |

A file without name servers is an error rather than an instruction to ask the local host, which is
what the C library does with one. Nothing falls back to a public resolver or to the C library.

## Resolution Order

A host resolves in this order:

1. A literal IPv4 or IPv6 address, bracketed or not, is its own answer. No query is sent and no
   lookup slot is taken, and the port the caller supplied is kept.
2. A name the hosts file lists, compared exactly as written and without case, answers with every
   address the file gives it, IPv4 addresses first. Nothing is asked of DNS for that name in either
   family, so an entry with only an IPv4 address never waits for an IPv6 query, and search domains
   do not apply to it.
3. Any other name goes to the name servers. A name with a trailing dot is fully qualified and asked
   exactly as written. Any other name is completed by the search list according to `ndots`, as the
   C library completes it.

A lookup that reaches the name servers asks the IPv4 and IPv6 questions in parallel and answers with
every IPv4 address first and then every IPv6 address, each family in the order the server gave it,
without duplicates. Either family is enough: a name with only IPv6 addresses resolves to them, and
only when both questions fail does the lookup fail, with the IPv4 question's outcome. The resolver
does not choose between families and does not sort by reachability; the caller dials the answers,
as [Dialling The Answers](#dialling-the-answers) describes.

`localhost`, and every name under it, is answered with `127.0.0.1` and `::1` without a query when
the hosts file does not list it, as RFC 6761 asks of a resolver. Names under `.local` are asked of
the configured name servers like any other name; nothing is resolved by multicast DNS. A host that
is neither an address nor a valid DNS name fails as an invalid name before anything is asked.

When the configuration names several servers, a query goes to two of them at once, preferring those
that have answered fastest so far, and the first usable response wins. The C library instead asks
its servers one at a time in file order.

## Caching And TTLs

Answers from the name servers are cached per name and record type, in a cache of 4,096 entries,
for the TTL the answer carries. The TTL is capped at one hour for an address answer and at thirty
seconds for a name that does not exist or has no address. A node therefore keeps using an address
its name no longer has for at most an hour, or for the answer's own TTL when that is shorter, and a
name published after a node was told it does not exist resolves on that node within thirty seconds,
or sooner when the negative answer's own TTL is shorter. There is no minimum: an answer with a TTL
of zero is not reused. Literal addresses and the hosts file are answered from memory and never
cached. A kept answer does not keep a node from a peer that runs: [the interconnect also dials the
address the peer announced](./interconnect.md#when-a-peers-name-does-not-lead-to-it).

An expired answer is asked again on the next resolution. Expiry never closes a connection: an
established connection stays open until its own owner ends it, and a changed answer or an expired
TTL takes effect only when that owner opens its next connection.
[Where Nervix Resolves](#where-nervix-resolves) links each owner's own statement of this rule.

## Bounds, Deadlines And Cancellation

Every lookup runs within a budget its caller gives it, and a lookup that exhausts that budget fails
as a timeout. The budget covers the whole lookup: waiting for a lookup slot, every name the search
list produces, both address families, and every try against every server. The resolver
configuration's `timeout` bounds each try and its `attempts` count the tries, so a configuration
with short tries ends a lookup against a silent server well inside a generous budget.

At most 64 lookups past the hosts file run at once on one resolver, a lookup answered from the
cache included, which is enough for every peer of a full 64-peer topology to reconnect together. A
further lookup waits for a slot inside its own budget. Literal addresses and hosts-file names never
take a slot.

A caller that dials for itself spends one physical `OperationBudget` on the lookup and the address
attempts after it: the lookup receives what the caller declares it may take, the whole budget for an
operation that is only a connection and at most half of it for the HTTP request emitter, which sends
its request within the same budget, and each answer, dialled in resolution order, receives an equal
share of whatever time remains when its attempt starts. An address that refuses at once leaves its
unused share to the attempts after it, and one that never answers cannot consume their time.
Handshakes and requests that the caller performs after an address accepts use what is left of the
same budget.

A client library that resolves through one of the resolver's hooks cannot pass the deadline of the
request it resolves for, so every hook lookup has a budget of thirty seconds, and the library's own
request or connection deadline, where it has one, can end the lookup sooner. A lookup cut short by
that deadline reports the library's timeout rather than a lookup failure.

Cancelling a lookup, by dropping it, aborting its task or ending its budget, releases its slot at
once. The resolver never retries a failed lookup; the only retries inside a lookup are the tries its
configuration asks for, all within the budget. Whether and when a failed connection is attempted
again belongs to the caller's existing policy, so name resolution never multiplies a retry policy.

## Lookup Outcomes

A lookup ends with at least one address, or with a `DnsLookupError` that names the host as the
caller wrote it and one `DnsLookupFailure`. Its message is `resolving '<host>' failed: <reason>`.

| Failure | Reason in the message | Meaning |
| --- | --- | --- |
| `NameNotFound` | `the name does not exist` | A name server answered that the name does not exist |
| `NoAddresses` | `the name has no IPv4 or IPv6 address` | The name exists but has no address in either family |
| `Timeout` | `no answer arrived in time` | The budget ended, or every try of the configured servers timed out |
| `Refused` | `a name server refused or failed the query` | A server answered with an error such as a refusal or a server failure |
| `Unreachable` | `no name server could be reached` | No server could be asked, or none answered with a usable response |
| `InvalidName` | `the host is not a valid DNS name` | The host is neither an address nor a valid DNS name |

With a search list, the failure is the outcome of the last name that was asked, while the error
still names the host as written. The error carries the host and the resolver's own description of
the failure, and nothing from a request, a record or a credential.

A client library that resolved through a hook receives the lookup's whole report as the failure of
its lookup. Every hook's trait accepts only a standard error, and an `error_stack::Report` is not
one, so the report crosses that boundary inside a `DnsLookupReport`: Hyper's resolver service
takes any error that converts into a boxed standard error, Reqwest's hooks take a boxed standard
error, Smithy's a `ResolveDnsError`, and the MQTT dialer an `std::io::Error`. The library
keeps it among the causes of its own connection error, however many errors of its own it wraps
around it. It shows the lookup's own message, so a library that renders its causes names the
failure once, and its `Debug` form keeps what the lookup recorded beneath its failure: the name
servers' own answer, or the budget that ran out. `DnsLookupReport::find_in` finds the report there
again, and `DnsLookupError::find_in` the typed failure in it, including through the
`std::io::Error` the MQTT dialer carries it in, so a connector can keep the typed lookup failure
beneath its own context. Which paths do so is listed under
[Operator Diagnostics](#operator-diagnostics).

## Where Nervix Resolves

Every path below resolves through the node's resolver, or through the native client's own resolver
for a session. Apart from the interconnect's lookups at startup, each path resolves its configured
name again for every new connection it opens.

| Path | How it reaches the resolver | What bounds the lookup | Canonical description |
| --- | --- | --- | --- |
| Interconnect at startup: the node's own advertised endpoint, its bootstrap endpoint, and the recovered Raft members' endpoints | `PeerResolver`, which calls the resolver directly | The connection setup timeout, five seconds, for each lookup | [Where The Interconnect Resolves](./interconnect.md#where-the-interconnect-resolves) |
| Interconnect: every pool connection to a discovered peer | `PeerResolver` inside each connection attempt by the peer's name; an attempt at the address the peer announced asks nothing | The attempt's five-second connection setup timeout | [Where The Interconnect Resolves](./interconnect.md#where-the-interconnect-resolves) |
| HTTP polling and Prometheus ingestors, Sentry, OTEL HTTP, Elasticsearch and Snowflake emitters | Reqwest 0.13's `dns_resolver`, installed by the shared `HttpClientConfig`; it resolves the declared proxy's host instead of the service when an HTTP client declares a `proxy` | The client's `timeout_ms`, which each of these clients requires, for the whole request, and for HTTP polling for the redirects it follows too. An Elasticsearch or Snowflake client also bounds each new connection, its lookup included, by its `connect_timeout_ms` | [DNS for HTTP and Iceberg](./connector-contract.md#dns-for-http-and-iceberg) |
| Iceberg REST catalog and its OAuth token request | Reqwest 0.12's `dns_resolver` on the client given to `RestCatalogBuilder::with_client` | The thirty-second hook budget | [DNS for HTTP and Iceberg](./connector-contract.md#dns-for-http-and-iceberg) |
| Iceberg S3, GCS and Azure object storage and its credential providers | Reqwest 0.13's `dns_resolver` on the client the connector installs as the HTTP transport of each OpenDAL operator's `OperationContext`; one initialized operator survives table metadata refreshes | The storage client's `timeout_ms` bounds an operation or I/O call, DNS, connection and TLS included; without it, the thirty-second hook ceiling sits inside the operator's 60-second metadata/delete and 10-second read/write bounds | [DNS for HTTP and Iceberg](./connector-contract.md#dns-for-http-and-iceberg) |
| HTTP request emitter | The connector resolves each request's target host itself, or its client's declared proxy's host | At most half of what is left of the attempt's one physical `timeout_ms` when each of its requests starts, whose rest bounds the address attempts, TLS, the proxy's tunnel and the request | [Request Preparation And Transport Ownership](./http-emitter-architecture.md#request-preparation-and-transport-ownership) |
| RabbitMQ ingestors and emitters | The connector resolves and dials, then hands the transport to Lapin's `Connection::connector` | The client's `connect_timeout_ms`, 30 seconds by default, shared with the address attempts, TLS, the AMQP handshake and the entity's channel | [DNS for RabbitMQ](./connector-contract.md#dns-for-rabbitmq) |
| Syslog UDP, TCP and TLS senders | The connector resolves and dials each new sender | The client's `connect_timeout_ms`, 30 seconds by default, shared with socket setup, or with the attempts and TLS | [Integration-specific boundaries](./connector-contract.md#integration-specific-boundaries) |
| WebSocket `ws` and `wss` client ingestors | The connector resolves and dials each connection and resume | The client's `connect_timeout_ms`, 30 seconds by default, shared with the attempts, TLS and the upgrade | [Integration-specific boundaries](./connector-contract.md#integration-specific-boundaries) |
| ClickHouse emitters, using HTTP without TLS files or HTTPS with mounted CA trust | Hyper's resolver service on `hyper-util`'s `HttpConnector`; new connections resolve again after the client's `pool_idle_timeout_ms` ends reuse | The insert's required positive `timeout_ms`, including its lookup and connection; the node resolver still caps an individual hook lookup at thirty seconds. `tcp_keepalive_ms` controls TCP probing and does not extend that budget | [DNS for ClickHouse and SQS](./connector-contract.md#dns-for-clickhouse-and-sqs) |
| BigQuery emitters, using HTTPS REST `tables.get` and HTTP/2 TLS Storage Write gRPC | Reqwest 0.13's `dns_resolver` for REST `tables.get`, and Hyper's resolver service on `hyper-util`'s `HttpConnector` beneath Tonic 0.14 for Storage Write `AppendRows` | `connect_timeout_ms` bounds resolution, TCP connect and TLS handshake; `timeout_ms` bounds each full `tables.get` or `AppendRows` attempt (both outside `MAX REQUESTS` place waits) | [BigQuery](./emitters.md#bigquery) |
| The sign-in of a BigQuery client with `workload_service_account`: `metadata.google.internal` over plain HTTP and `iamcredentials.googleapis.com` over HTTPS | Reqwest 0.13's `dns_resolver`, installed by the shared `HttpClientConfig`. Both names are fixed: no setting changes them, and every other address is refused before a request is sent | `connect_timeout_ms` bounds each new connection, its lookup included, and one `timeout_ms` both requests together | [Signing in to BigQuery](./emitters.md#signing-in-to-bigquery) |
| SQS ingestors and emitters, with and without a custom CA | Smithy's `ResolveDns`, installed with `build_with_resolver` | The SDK's 3.1-second connect timeout, which encloses the lookup, and `timeout_ms` as the attempt and operation timeouts of every request of both directions, a receive's counted after its one-second long poll | [DNS for ClickHouse and SQS](./connector-contract.md#dns-for-clickhouse-and-sqs) |
| The node's own OTLP trace export | Tonic 0.14's lazy custom connector, which waits for the node resolver installed during startup | The OTLP export timeout, ten seconds by default, enclosing DNS and TCP attempts after resolver installation; the same timeout bounds the request | [Node Trace Export](#node-trace-export) |
| OTEL gRPC emitters | Tonic 0.14's lazy channel over `hyper-util`'s `HttpConnector` with Hyper's resolver service | Required `timeout_ms`, as the connection and request timeout enclosing DNS | [DNS for OTEL gRPC](./connector-contract.md#dns-for-otel-grpc) |
| Redis command pools | The connector resolves and dials every new physical `bb8` connection itself, then hands the stream to the driver's `MultiplexedConnection` | The client's `connect_timeout_ms`, 30 seconds by default, shared with the attempts, TLS and Redis setup, of which the lookup takes at most the node's thirty-second hook budget; the pool's checkout waits for that deadline too | [DNS for Redis](./connector-contract.md#dns-for-redis) |
| Redis Pub/Sub ingestors | The connector resolves and dials a dedicated stream through the same owner; its bounded reader uses Redis's encoder and asynchronous parser on that stream | The client's `connect_timeout_ms`, 30 seconds by default, shared with the attempts, TLS, Redis setup and `SUBSCRIBE`; a failed idle probe ends that connection and the next resume resolves again | [DNS for Redis](./connector-contract.md#dns-for-redis) |
| MQTT ingestors, emitters and input retirement | The connector's socket connector, installed with `MqttOptions::set_socket_connector`, for every connection the driver's event loop opens | The driver's five-second connect timeout; retirement also encloses its unsubscribe and disconnect within that budget | [DNS for MQTT](./connector-contract.md#dns-for-mqtt), [MQTT session retirement](./connector-contract.md#mqtt-session-retirement) |
| Native CLI and SDK sessions | The client's resolver, as Hyper's resolver service under Tonic 0.13's connector, for the first connection, seeds, redirects and reconnects | The session's connect timeout, ten seconds by default, which encloses the lookup, the attempts and TLS | [Leader Discovery, Redirect, And Reconnect](./client-session-protocol.md#leader-discovery-redirect-and-reconnect) |

Iceberg's Azure locations name the account's `blob` service for `wasb`/`wasbs` and its `dfs`
service for `abfs`/`abfss`, but their OpenDAL operator reaches every one of them at the account's
Data Lake host, `<account>.dfs.<suffix>`. It resolves that host through the node resolver, under the
storage-client deadline from the table above.

Two interconnect uses are resolved once, when the node starts: the address that identifies the
node in gossip, which is the first answer for its own advertised endpoint, and its bootstrap seeds,
which gossip keeps dialling at the addresses the startup lookup produced.
[Where The Interconnect Resolves](./interconnect.md#where-the-interconnect-resolves) describes
both. No path writes a resolved address into its configuration, a plan, a Model or persisted state,
so a service can move to new addresses without an alteration.
After a backup cut, opening a section waits for connection and request capacity for as long as its
owner remains live. Pool connection lookups retain their five-second attempt budget.
[Membership, Consensus, And Bulk Transfer](./interconnect.md#membership-consensus-and-bulk-transfer)

Consensus data setup shares one `--raft-append-idle-bound` deadline, five seconds by default,
between an initial management-prefix check and replication-stream admission, including any
connection lookup either needs. Caller-supplied
leading empty probes retain their heartbeat-derived deadline. The pool's resolver and connection
attempt policy are shared by both paths.

## Dialling The Answers

The resolver returns every answer; the caller decides how to dial them. A caller that dials for
itself shares one connection budget between the lookup and its attempts. Every one of them but the
Redis command pool tries the answers strictly in resolution order, one at a time, and keeps the first
that succeeds, so every IPv4 answer is tried before any IPv6 answer and no attempt races another:

| Caller | Budget | One address attempt | After an address succeeds |
| --- | --- | --- | --- |
| Interconnect pool connection, by the peer's name | The connection setup timeout, five seconds | TCP connection | TLS, HTTP/2 and the connection hello within the same timeout; a failure there fails the attempt. An address [the peer announced](./interconnect.md#when-a-peers-name-does-not-lead-to-it) and the attempt did not try is then dialled beside the next attempt, within a timeout of its own |
| RabbitMQ ingestor or emitter | `connect_timeout_ms`, 30 seconds by default | TCP connection | TLS, then Lapin's AMQP handshake and the entity's channel, all within the same budget; a step that runs out of it shuts the socket down, which ends Lapin's IO thread |
| Syslog TCP sender | `connect_timeout_ms`, 30 seconds by default | TCP connection | No further step |
| Syslog TLS sender | `connect_timeout_ms`, 30 seconds by default | TCP connection and TLS | No further step |
| WebSocket client ingestor | `connect_timeout_ms`, 30 seconds by default | TCP connection, TLS and the opening upgrade | The client's signaling protocol, when it declares one, under that protocol's own `TIMEOUT` |
| Redis Pub/Sub ingestor | `connect_timeout_ms`, 30 seconds by default | TCP connection and TLS | Redis setup and `SUBSCRIBE` within the same budget |
| HTTP request emitter | What is left of the attempt's `timeout_ms` when one of its requests starts, of which the lookup takes at most half | TCP connection, to the declared proxy when the client declares one | TLS, the proxy's `CONNECT` tunnel for an `https` target, sending the request and reading its final response headers, and the whole body of an answer its `ON RESPONSE` arms test, within the same timeout; a redirect the client follows starts its next request in what is left |
| MQTT ingestor, emitter or input retirement | The driver's connect timeout, five seconds | TCP connection with the driver's network options | TLS and the MQTT handshake by the driver within the same timeout; retirement's unsubscribe and disconnect also share that budget |

Syslog UDP has no connection to confirm, so a sender binds a socket in the family of each answer in
turn and sends to the first answer whose socket setup succeeds.

A client library that resolves through a hook dials with its own connector. Reqwest, Smithy,
ClickHouse's client and Tonic all dial through `hyper-util`'s `HttpConnector`, which tries the
answers of the first answer's family in order, starts the other family's answers once a connection
attempt delay passes without a connection, as RFC 8305 describes, and divides a configured connect
timeout evenly across the answers. The native session client sets that delay from its
`connection_attempt_delay` capability, 300 milliseconds by default and 10 milliseconds through 2
seconds as RFC 8305 bounds it, and dials with `TCP_NODELAY` on and no kernel keepalive, as the
[Rust Client Library](./client-library.md) chapter describes. Reqwest, Smithy and ClickHouse's
client wait `hyper-util`'s own 300 milliseconds.

The Redis command pool dials for itself within its client's `connect_timeout_ms`, and tries every
answer of a new command connection at once, TLS included. It keeps the first that completes and drops
the rest, so a publisher that waits for the connection does not wait for an answer that never replies.

## Connection Identity

Resolution chooses where to connect and nothing else. Every caller keeps the configured host as
the identity of the connection, whichever address accepted it:

- **TLS.** The server name sent in the handshake and the name the certificate must carry are the
  configured host. A certificate that names only the dialled address, or another host, is rejected,
  and a literal IPv4 or IPv6 host is verified as an IP address. The interconnect additionally
  requires the peer's cluster identity, as
  [Peer Identity And Authentication](./interconnect.md#peer-identity-and-authentication) describes.
  HTTP polling and emission use the same trust configuration: bundled Mozilla roots plus native
  roots and any `tls_ca_file`, with the same optional client identity. The shared Reqwest builder
  gives Prometheus, Sentry, OTEL HTTP, Elasticsearch, Snowflake and BigQuery's sign-in that trust
  policy too, and BigQuery's Storage Write gRPC client trusts the same roots. Installing this TLS
  configuration leaves the node's DNS hook, the configured host and HTTP authority intact.
- **HTTP authority.** The `Host` header, the HTTP/2 `:authority`, the WebSocket upgrade's URL, and
  the request path and query stay as configured. A literal IPv6 host is written in brackets there.
- **Proxies.** An HTTP client sends every request, of HTTP polling and of the HTTP request emitter
  alike, through its explicit `proxy` URL when it declares one and through no proxy otherwise;
  neither reads a proxy environment variable. The Reqwest clients for Prometheus, Sentry, OTEL HTTP,
  Elasticsearch, Snowflake and BigQuery's sign-in, which the same shared `HttpClientConfig` builds,
  read no proxy variable either, and those clients declare no `proxy`. Both Iceberg clients keep
  Reqwest's default of honoring `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY`. When a
  request goes through a proxy, the node's resolver resolves only the proxy's host; the proxy
  resolves the service, an HTTP request is sent to it in absolute form, an HTTPS request tunnels
  through it with `CONNECT`, and TLS still verifies the configured host. An SQS client uses no
  proxy, with or without a custom CA, and ignores those variables. No other path uses a proxy.
- **Request signing.** An SQS request is signed with SigV4 for its configured endpoint before its
  host is resolved, so the signature, the `Host` header and the certificate check name the same
  host.
- **Redirects.** An HTTP client follows no redirect, from HTTP polling or from the HTTP request
  emitter, unless it sets `follow_redirects = true`, and then only to its own origin, so a
  redirected request goes to the same configured host and resolves it again through the node's
  resolver, or through its proxy. The Reqwest clients for Prometheus, Sentry, OTEL HTTP,
  Elasticsearch, Snowflake and BigQuery follow no redirect. The Iceberg clients that follow a
  redirect use the node's resolver, and a native session that follows a leader redirect resolves the
  leader's advertised host through the client's resolver.

## Failure Ownership

An invalid numeric port supplied to the MQTT dial hook retains the parse cause inside the
standard-error carrier, beneath the typed invalid-authority context. The carrier renders the
complete chain when the MQTT driver adds its own report. Resolver failures continue through the
existing typed lookup report; classifying a parse failure never changes which name,
port or lookup budget the hook would resolve.

A failed lookup is a connection failure of the path that asked, reported through that owner's
existing error and handled by its existing policy. It never rejects a record, never acknowledges or
commits input, and never marks a message delivered: an ingestor that cannot connect holds no delivery,
and an emitter that cannot connect confirms nothing, so the input stays unacknowledged until a later
connection delivers it.

| Owner | What a failed lookup does | What tries again |
| --- | --- | --- |
| Interconnect pool slot | Fails that connection attempt and counts it with reason `resolution` | The slot's reconnect backoff, described in [Connection And Credential Lifecycle](./interconnect.md#connection-and-credential-lifecycle) |
| Node startup | Fails startup when its own endpoint does not resolve, or when the bootstrap endpoint does not resolve and there are no recovered Raft peer endpoints; otherwise logs and skips an unresolved bootstrap or recovered peer endpoint | The operator or process supervisor for a failed start; reachable recovered peers for a restart with an unresolved bootstrap endpoint |
| An ingestor | Fails its connection or its resume | The ingestor host, on the ingestor's [retry cadence](./ingestors.md#retry-cadence) |
| An emitter | Fails transport resume or publish; its prepared instance remains retained | The emitter host, on its backoff and retry policy |
| A Redis command pool | Fails the physical connection the pool was opening: when the pool opens, its open | The host of the emitter that needs the pool, which opens it or publishes again on that emitter's retry policy, and, for a connection that restores the pool's `POOL SIZE MIN`, the pool itself as soon as the attempt ends |
| A native session | Fails the connection attempt as `ClientError::ConnectServer` | The session's bounded reconnect policy until its command wait ends; `BACKUP` uses `backup_wait_timeout` |

A shutdown or quiesce that arrives while an ingestor is resuming cancels the resume, together with
every lookup, dial and handshake in it, as [Stopping Intake](./shutdown.md#stopping-intake)
describes. [Errors And Diagnostics](./errors-and-diagnostics.md) names the error each owner reports
and how the lookup failure stays beneath it.

## Dependency Selection

Nervix selects each library's resolver deliberately. The locked versions and selections are:

| Library | Locked version | Selection |
| --- | --- | --- |
| Hickory: `hickory-resolver`, `hickory-proto`, `hickory-net` | 0.26.3 | The node's resolver, on Hickory's Tokio runtime. The resolver is built from the configuration `nervix-dns` reads itself, never from Hickory's own system configuration reader, which other dependencies compile in. DNS over TLS, HTTPS or QUIC and DNSSEC validation are not selected anywhere in the dependency graph, so resolution adds no second TLS provider beside AWS-LC |
| Reqwest | 0.13.5 | `hickory-dns` is selected. Every client Nervix builds replaces Reqwest's own Hickory adapter with the node's resolver before its first request, so that adapter never reads the host's configuration; left to itself it would fall back to Google's public name servers when it could not |
| Reqwest, for Iceberg REST | 0.12.28, with Hickory 0.25.2 | Required by `iceberg-catalog-rest` 0.11.0. `hickory-dns` is selected and the client installs the node's resolver the same way; its TLS stays on AWS-LC with bundled roots |
| OpenDAL | 0.58.2 | Iceberg object storage wraps a Reqwest 0.13 client in `opendal-http-transport-reqwest`'s `ReqwestTransport` and installs it in each operator's `OperationContext`, whose transport the S3, GCS and Azure signers also send their credential providers' requests through. The `opendal` facade installs a process-wide default transport, a Reqwest client it builds on first use, before `main`; only an operator without a transport of its own reaches it, such as OpenDAL's standalone S3 `detect_region` helper, which Nervix never calls |
| `hyper-util` | 0.1.21 | `HttpConnector::new_with_resolver` with the node's resolver as its resolver service, for ClickHouse, BigQuery Storage Write gRPC, OTEL gRPC emitters, native sessions and the node's own trace exporter |
| Smithy's HTTP client | 1.5.2 | The public `Builder::build_with_resolver` with the node's resolver as its `ResolveDns` and no proxy, for SQS |
| Tonic | 0.13.1 | `connect_with_connector` over that `HttpConnector`, for native sessions |
| Tonic, for OpenTelemetry and BigQuery | 0.14.6 | `connect_with_connector_lazy` over that `HttpConnector`, for BigQuery Storage Write gRPC, OTEL gRPC emitters and the node's own trace exporter |
| Lapin and `async-rs` | 4.12.0 and 0.8.12 | `hickory-dns` deliberately off: it resolves through one process-wide resolver built on first use from `/etc/resolv.conf`, which ignores the node's configuration and bounds and keeps name-server connections of the first Tokio runtime that used it. The connector hands Lapin an established transport through `Connection::connector` instead |
| Redis | 1.8.1 | No resolver of the driver's: pooled command connections go through `MultiplexedConnection::new_with_config`, and the Pub/Sub reader through `parse_redis_value_async`, each on a stream the connector dialled itself. The driver's TLS feature stays selected, because its address parser reads `rediss://` and `valkeys://` only with it; the connector secures every stream |
| `rumqttc-next` | 0.34.0 | `MqttOptions::set_socket_connector` in place of the driver's `lookup_host` connector; its proxy and WebSocket transports are not selected |
| MongoDB | 3.9.1 | The driver's `dns-resolver` feature is selected; Nervix admits explicit-seed `mongodb://` addresses and its pre-commit native parser performs no DNS lookup. Socket resolution remains under [Residual Resolution](#residual-resolution) |

A feature selected anywhere in a workspace build is unified into every crate of that build, so a
selection missing from one connector can be hidden by another. `just validate-dns-dependencies`
therefore checks each affected crate's own dependency graph, and runs in `just validate` and in CI:

- The HTTP, Prometheus, Sentry, OTEL, Iceberg, Elasticsearch, Snowflake and BigQuery connectors
  select Reqwest 0.13's `hickory-dns`, and the Iceberg connector also selects Reqwest 0.12's without
  Reqwest 0.12's Ring provider.
- The RabbitMQ, Syslog, WebSocket, Redis, MQTT, ClickHouse and SQS connectors, and for RabbitMQ also
  the server, depend on the node's resolver and Hickory's Tokio runtime.
- Neither the RabbitMQ connector nor the server selects the Hickory feature of Lapin,
  `amq-protocol`, `amq-protocol-tcp` or `async-rs`.
- RabbitMQ, Redis, MQTT, ClickHouse and SQS keep their TLS on AWS-LC.
- The MongoDB connector selects the driver's `dns-resolver` feature. Its current client declaration
  admits explicit seeds only; native option validation completes synchronously without discovery.

The interconnect, the native client crates and `nervix-dns` itself are not checked as roots: each
depends on `nervix-dns` directly and selects no optional resolver feature. The check has no rule for
the connectors that resolve through their drivers.

Nervix-authored code cannot reach the operating system's resolver at all.
`just validate-primitive-boundary`, also part of `just validate`, rejects `tokio::net::lookup_host`
and the `ToSocketAddrs` traits wherever Nervix code names them, and the primitive boundary's sockets
offer a lookup only in the Turmoil build, where it answers from the simulated DNS table, as
[Execution Primitives](./execution-primitives.md)
describes. A Syslog listener binds a literal socket address, which its client's `addr` must be, so
that bind resolves nothing; a host name there refuses the statement that binds the client. A dependency that resolves inside itself is outside that check, which is why [Residual
Resolution](#residual-resolution) lists each one.

## Residual Resolution

The paths below resolve names without the node's resolver, because the library that owns their
connection takes no resolver, transport or socket from its caller at that boundary in the locked
version. They keep working exactly as their drivers define, and each is named here so that no path
is assumed to be covered:

| Path | Who resolves, and how | Why the node's resolver is not used |
| --- | --- | --- |
| MongoDB emitters, `mongodb` 3.9.1 | The host of each explicit seed or server discovered from the replica topology is resolved with Tokio's `lookup_host` when the driver connects. Pre-commit configuration validation does not resolve or connect | The driver accepts no resolver for its socket addresses; its selected discovery feature supplies no socket-resolution hook |
| NATS ingestors and emitters, `async-nats` 0.49.1 | The driver resolves each server address with Tokio's `lookup_host` before its per-address connection timeout | No resolver or socket hook |
| PostgreSQL pools, `sqlx-postgres` 0.9.0 | The driver connects with Tokio's `TcpStream::connect((host, port))` | No resolver or socket hook at the pool's connection boundary |
| MySQL pools, `mysql_async` 0.36.2 | The driver connects with Tokio's `TcpStream::connect((host, port))`. Each checkout, including driver resolution, connection and authentication, is bounded by `pool_acquire_timeout_ms` (30 seconds by default) and by optional `timeout_ms` when shorter, for writers and the minimum keeper. Expiry ends the checkout but cannot end a lookup already running on Tokio's blocking pool | Its `resolved_ips` option fixes one address list for the life of the pool, which would pin a name to one answer |
| Pulsar ingestors, their subscription removal, partition inspectors and emitters, `pulsar` 6.9.0 | The driver resolves broker and proxy URLs with `Url::socket_addrs` on a blocking worker, then dials the addresses. A subscription removal's lookup falls within its ten-second removal budget, which ends the removal but not a lookup the blocking worker already runs | No resolver hook |
| Kafka ingestors, partition inspectors and emitters, `rdkafka` 0.39.0 with librdkafka 2.12.1 | librdkafka resolves bootstrap and broker hosts in its own native threads | librdkafka's resolver callback is not exposed by the Rust binding |
| ZeroMQ ingestors and emitters, `zeromq` 0.4.1 (Nervix's fork) | The driver's TCP transport connects with Tokio's `TcpStream::connect((host, port))`. A connect-mode emitter's connection, its lookups included, ends at its client's `connect_timeout_ms`, which ends the connection but not a lookup the blocking pool already runs | No socket hook |
| The web console | The browser resolves the page's origin and its WebSocket and fetch requests | The browser owns resolution |

NATS ingestors and emitters prepare authentication and TLS through the same connector-owned
options builder. Token, user NKey and mounted credentials-file authentication add no resolution
or dialling hook: the NATS driver still resolves the parsed server address itself, and a
`tls://` address requires TLS on both sides while retaining that server name for verification.

The pinned async-nats driver drains queued bytes before completing a local flush, exposes its
successful-connection generation, preserves header pair order and lends its delivery metadata
parser without a client. It retains this driver's resolver, address-attempt policy and dependency
features. A `tls://` NATS client requires TLS in both ingestion and emission, including connections
to discovered servers. NATS resolution remains on the driver's Tokio path.

Postgres observation clients in the test harness use that same SQLx resolution path. Their suite
environment retains the plaintext and TLS pools and their certificate-authority files through
client closure. MQTT fixture publishers retain their native driver through publication completion;
the broker operation timeout of 10 seconds also bounds connection setup. [Integration Test
Lifecycle](./integration-test-lifecycle.md) owns fixture readiness, connection capacity, operation
budgets and teardown.

Tokio's `lookup_host` and `TcpStream::connect` with a host name, and `Url::socket_addrs`, resolve
through the C library on a thread of Tokio's blocking pool, and librdkafka calls it on its own
threads. Such a lookup follows the host's `nsswitch.conf`, NSS
modules and multicast DNS where the host provides them, the node's `--dns-*` options do not apply to
it, and only the driver's own connection timeout bounds it. A thread stays occupied until the C
library returns.

## Deployment Limits

The node's resolver implements the `resolv.conf` and hosts-file behavior this chapter describes and
nothing else of the operating system's name service:

- It does not consult `nsswitch.conf`, so the hosts file always answers before DNS and no other
  source is ever asked.
- It loads no NSS module. Names served only by LDAP, NIS, `mdns` or `myhostname` do not resolve; in
  particular a node's own host name resolves only when the hosts file or DNS lists it, which
  container runtimes arrange by writing it into the container's hosts file.
- It sends no multicast DNS, and it applies no `sortlist` and none of the options
  [Configuration](#configuration) lists as having no effect.
- It watches no file. A change that a DHCP client, a VPN or a network manager makes to
  `/etc/resolv.conf` reaches the node only when SIGHUP asks it to [reload its
  files](./node-file-reload.md), or when it next starts. A local stub such as the
  `systemd-resolved` listener at `127.0.0.53` keeps a stable address while its own upstream servers
  change, so a node that names the stub follows such changes without a signal or a restart.
- A platform split-DNS policy applies only as far as the name server the configuration names
  applies it, which is the case for the `systemd-resolved` stub.
- It speaks plain DNS over UDP and TCP to the servers it is given. It does not validate DNSSEC and
  does not use DNS over TLS or HTTPS.

Answers are not authenticated, so an address is only as trustworthy as the DNS path that returned
it. Every TLS connection verifies the certificate against the configured host rather than the
dialled address, so a forged answer cannot impersonate a TLS server, and the interconnect always
uses mutually authenticated TLS. A plain-text connection trusts whatever address it was given.

Docker's embedded DNS and Kubernetes cluster DNS, with their search lists and `ndots`, are reached
through the `resolv.conf` those platforms write into each container. The Compose cluster in
[Docker](./installation-docker.md) addresses nodes by container name through Docker's embedded DNS.
The Kubernetes resources in the repository advertise each pod's fully qualified name under a
headless service that publishes pods before they are ready, so a pod's name resolves as soon as the
pod has an address. A cluster DNS that was asked for the name before that can go on denying it, for
up to 30 seconds in the CoreDNS configuration Kubernetes installs. The other pods [reach the pod at
the address it announces](./interconnect.md#when-a-peers-name-does-not-lead-to-it) meanwhile. Such a
name has more labels than the platform's `ndots:5` and is asked as written before any search domain.

Because the interconnect gives a lookup at most its five-second connection setup timeout, keep the
resolver configuration's `timeout` well below five seconds when a node has more than two name
servers: a try goes to two servers at once, and under the default five-second `timeout` two silent
servers consume the whole budget before a third is asked.

## Build Modes And The Simulation Boundary

| Build | Peer names | Connector and client names |
| --- | --- | --- |
| Normal | The node's resolver through `PeerResolver::new` | The node's resolver, or the client's own |
| `turmoil` | The node resolver reads the simulated host's DNS table through the primitive boundary | Native sessions and the modeled socket paths use the same simulated resolver |
| `shuttle` | The production `PeerResolver`, but sockets are Tokio's and outside every model, and a Shuttle execution has no Tokio reactor, so no Shuttle check opens a socket or resolves a name | The same: no Shuttle check opens a connector or a session |
| `loom` | Not modeled | Not modeled |
| Browser | The web console runs no interconnect | The browser resolves; `nervix-dns` and Hickory are absent from the web console's dependency graph |

The Turmoil build supplies the simulated table as the resolver's configuration and answers
immediately. A name absent from that table returns the typed name-not-found failure. This covers
resolution for transport peers and native client sessions on the simulated network. Hickory's
protocol, cache and failure handling are checked against local DNS authorities outside the
simulation, as [Evidence](#evidence) describes.
[Deterministic Interconnect Simulation](./interconnect-simulation.md#sockets-and-dns) owns that
build.

The resolver bounds its lookups with the primitive boundary's semaphore and measures its budgets
with the boundary's timers, and it publishes no state to a data-plane protocol, so it has no Shuttle
check or Loom model of its own; the concurrency bound and cancellation are checked by its own tests
against real lookups. `nervix-dns` cannot be built for the
browser at all, because it requires the native capability of `nervix-primitives`.

## Evidence

Each form of evidence establishes a stated part of this contract and nothing more.
`tests/dns-resolution-ledger.md` is the acceptance record: it names every path, the delivery that
moved it, and each test and scenario by name.

The OTEL prepared-request check starts with a one-second negative DNS answer, then publishes a
real loopback gRPC receiver. It requires a fresh question and one accepted export with the exact
prepared bytes within ten seconds. This qualifies recovery through the connector's existing
lazy channel; it does not attribute a historical Collector observation timeout or model the
external collector. The public one- and three-node log/trace outline retains that timeout's
failed attempt separately from successful controls and later qualification.

The public log/trace recovery outline configures a 250ms initial retry delay and one-second
maximum, within its ten-second Collector observation. It keeps the five-second RPC timeout,
observes the missing-name failure and a DNS question, then requires both exact exports after the
answer returns. These are the fixture's declared retry bounds.

The SQS connection checks keep each refused literal endpoint bound without listening until its
request finishes. A unit assertion verifies that another listener cannot claim the address and
that connections are refused, so a parallel service stand-in cannot answer the refusal check.
This qualifies fixture ownership; the resolver and the SDK's retry policy keep their existing
contracts.

| Evidence | Command | What it establishes | What it does not |
| --- | --- | --- | --- |
| The resolver's own checks against an in-process DNS authority | `just test-dns` | Literal and hosts-file answers without a question; search completion and fully qualified names; IPv4-first dual-stack answers; positive and negative TTL reuse and expiry; missing names, empty answers, refusals and invalid names as distinct failures; a silent server ended by the budget and, sooner, by the configured `timeout` and `attempts`; lookups beyond 64 waiting and freed by cancellation; a resolver rebuilt and torn down with its runtime; the configuration grammar and its rejections; both Reqwest hooks, the Hyper connector and the Smithy hook dialling a later answer, keeping the URL authority, following a redirect, reconnecting after TTL expiry, being cancelled by a request timeout, and keeping the typed failure and the lookup's whole report as a cause | The authority answers over UDP only, so truncation and DNS over TCP, a name server that cannot be reached, and the order in which several servers are asked are not exercised |
| Connector and client unit checks | `just test-package-lib <package>` | Each dialling connector's ordered attempts, the time an unresponsive address leaves for the next, literal addresses without a lookup, typed lookup failures beneath the connector's error, TLS failures and budgets; the native client's ordered answers, deadline and typed failure, and the IPv6 answer it reaches only once its connection attempt delay has passed while the IPv4 attempt hangs; SigV4 headers naming the configured host | Behavior through a whole node |
| Public scenarios | `just test-scenarios --input <feature>` | Nodes whose resolver asks the harness's DNS authority, described in [DNS Authorities](./integration-test-lifecycle.md#dns-authorities), on one- and three-node clusters, with topology-specific cases on three: cluster formation through names and IPv6 literals, hosts-file and single-label names, a peer followed to a new address after its name stopped resolving, a peer reached at the address it announced while the others were told that its name does not exist or still have its old address, also when only another member passes that address on, a stopped leader rejoining through its advertised name, and a recovered voter restoring quorum while its bootstrap name does not resolve; every migrated connector over plain and TLS transports through a fixture name; certificates checked against the configured host; outages answered as a missing name, no address or silence, with offsets held and delivery after recovery; changed answers followed after a restart; the CLI and a client's named seeds | Resolution through a real recursive resolver, and redirects to a named session endpoint, because every advertised client endpoint in the harness is a literal address |
| The Turmoil simulation | `just test-turmoil` | The production transport resolving peer names through the simulated table on every connection, deterministically and under replay | Anything about Hickory, which the simulation never constructs |
| Dependency graph checks | `just validate-dns-dependencies` | The feature selections of [Dependency Selection](#dependency-selection) in each affected crate's own graph | Runtime behavior |
| The primitive boundary check | `just validate-primitive-boundary` | No Nervix-authored code calls the operating system's resolver through `tokio::net::lookup_host` or `ToSocketAddrs` | Resolution inside a dependency |
| The external Chaos suite | `just chaos` | Three node containers that advertise and bootstrap by container name through Docker's embedded DNS with the production resolver, including a recovered voter whose stopped bootstrap container no longer resolves, and a restarted node whose peers were told just before that its name does not exist | Arbitrary DNS failures, changed answers beyond the stopped container, and connector names |

The RabbitMQ stalled-AMQP unit check starts its 500 ms handshake budget after the fixture name has
resolved and its TCP transport has connected. Lookup and dialling have a separate generous setup
bound there, so their scheduling delays cannot consume the handshake check's budget. The product
retains one `connect_timeout_ms` deadline across all connection phases; lookup and dialling expiry
have their own connection checks.

The scenario features are `cluster/dns_resolution.feature`, the `runtime/*_dns_resolution.feature`
files for RabbitMQ, Redis, MQTT, Syslog, WebSocket, ClickHouse, SQS and Snowflake, the fixture-name
scenarios in the HTTP polling, Prometheus, Sentry, OTEL, Iceberg, HTTP emitter and WebSocket client
features, `tools/cli_session.feature`, and `runtime/client_wire_qualification.feature`.

The RabbitMQ fixture-name delivery examples configure an address for AMQP and add mounted trust
and a complete client identity for AMQPS. Both transports therefore cross the client's declared
TLS-key scheme validation before exercising name resolution and broker delivery.

The consensus append-admission unit fixtures construct the ordinary resolver from temporary
resolver and hosts files with an explicit loopback name-server address. Their transport rejects a
departed target before lookup; these tests qualify the caller's retry and ended-input boundaries,
and make no DNS-answer or network-resolution claim.

The MQTT changed-answer and restart scenario requires the new post-restart payload inside a
bounded delivery wait. Its persistent QoS 1 ingestor may replay the preceding payload before that
marker; the resolver qualification proves reconnecting delivery and preserves MQTT's replay
semantics. The OTEL fixture-name metric scenario observes a successful export from both concrete
emitter owners before checking the Collector's HTTP and gRPC output.

## Guarantees And Non-Guarantees

The evidence above establishes these guarantees:

- A lookup through the node's resolver never occupies Tokio's blocking pool or calls the C library,
  and a configuration that cannot be loaded fails startup instead of selecting another resolver.
- Every lookup ends within its caller's budget, at most 64 run at once on a node, and a cancelled
  lookup frees its slot at once.
- An address answer is reused for at most one hour and a negative answer for at most thirty
  seconds, and neither beyond its own TTL.
- Apart from the interconnect's startup lookups, every path resolves its configured name again for
  each new connection.
- A live peer whose name does not lead to it is reached at the address it announced, and
  authenticated there like everywhere.
- A caller that dials for itself reaches a later answer when an earlier one never completes its
  connection, because each answer's attempt ends with its share of the budget; the HTTP request
  emitter does so within one request's `timeout_ms`, whose lookup takes at most half of it.
- TLS verification, the HTTP authority and SQS request signing name the configured host, whichever
  address accepted the connection.
- A failed lookup never rejects a record, acknowledges input or commits an offset.
- The Turmoil build never constructs the production resolver, reads a resolver configuration or
  hosts file, or sends a DNS packet.

Nervix does not guarantee:

- Any part of the operating system's name service beyond the resolver configuration and the hosts
  file, as [Deployment Limits](#deployment-limits) lists.
- That the paths [Residual Resolution](#residual-resolution) lists follow the node's DNS options,
  cache or bounds.
- Authenticated or encrypted DNS.
- That HTTP polling, Prometheus, Sentry, OTEL and Elasticsearch name the lookup failure in their
  diagnostics. HTTP polling and Prometheus name it today, among the transport causes they keep
  beneath their failures, but no scenario holds them to that.
- That an established connection follows a changed answer before its owner ends it.

## Operator Diagnostics

A node that loads its resolver logs at `info`:

```text
loaded the name resolver configuration dns_resolver_config=/etc/resolv.conf dns_hosts_file=/etc/hosts dns_name_server=ResolverConfiguration
```

Each key is the name of the option its value comes from. `dns_name_server` reads
`Explicit([...])` with the servers `--dns-name-server` named. A line of the
resolver configuration that could not be read is logged at `warn` as
`ignored a line of the resolver configuration`, with the file and the parser's reason, and a node
that cannot load its resolver exits with the startup failure [Configuration](#configuration)
describes. A [file reload](./node-file-reload.md) reads both files again and logs a line it ignores
the same way, but not the `loaded` line: its outcome names `name resolution` among the inputs it
applied, or, with the cause, among those it refused ([What Each Attempt
Reports](./node-file-reload.md#what-each-attempt-reports)).

A failed lookup is visible through the path that asked. The resolver itself logs no individual
lookup and exports no metric of its own.

An emitter's description includes both its task failure and its retained connector's failure when
both are present. An MQTT DNS failure therefore remains visible alongside a refused queued publish;
each owner clears its own diagnostic when it recovers. The task's pending retry continues to govern
publishing work and drain accounting, as [Connector Crates And The Connector Contract](./connector-contract.md)
describes.

| Where | What shows the failure |
| --- | --- |
| RabbitMQ, Redis, MQTT, Syslog, WebSocket, ClickHouse and SQS, and the HTTP request emitter | `DESCRIBE INGESTOR` or `DESCRIBE EMITTER` shows the lookup failure on its `transient error:` line, with the host and the reason, such as `resolving 'rabbitmq.example.internal' failed: the name does not exist`. An SQS ingestor looks its queue up when an instance resumes, and shows a lookup failure there on the same line |
| HTTP polling and Prometheus | `DESCRIBE INGESTOR` shows the failed request or query on its `transient error:` line, with the transport's causes beneath it and the lookup failure among them, such as `failed to read from HTTP ingestor: failed to send HTTP ingestor request: error sending request: client error (Connect): dns error: error resolving DNS: resolving 'api.example.internal' failed: the name does not exist` |
| Iceberg | `DESCRIBE EMITTER` shows a lookup that prevented table verification or an object-store write, with the failing host and the reason. |
| Snowflake | `DESCRIBE EMITTER` shows a lookup that prevented the check of the table or an insert, with the failing host and the reason, on its `transient error:` line. The emitter keeps its rows and tries again on its retry policy |
| BigQuery's sign-in | `DESCRIBE EMITTER` shows a lookup that prevented a sign-in on its `transient error:` line, with Google's service that could not be reached, the host and the reason. The emitter keeps its rows and tries again on its retry policy |
| Sentry and OTEL | `DESCRIBE EMITTER` reports the failed request or export, such as `OTEL gRPC export ended without an answer from the receiver` |
| The interconnect | `nervix_interconnect_connection_failures_total{reason="resolution"}` counts failed pool connection attempts by pool class, and each attempt is logged at `debug` as `interconnect pool connection failed` with the peer's node, endpoint, pool class and slot and an error reading `resolving <endpoint> failed: <reason>`. A connection set up at the address the peer announced is logged at `info` as `reached a peer at the address announced for it, because its advertised name did not lead to it` |
| Node startup | A recovered Raft member that does not resolve is logged at `warn` as `could not resolve a recovered Raft peer for gossip`; with recovered peer endpoints, an unresolved configured bootstrap host is logged at `warn` as `could not resolve the configured bootstrap host for gossip` and skipped. An own endpoint, or a bootstrap endpoint needed for first contact, fails startup as `failed to start cluster membership` |
| The CLI | The command fails with `failed to connect to server` and prints its causes, the last of which is the lookup failure, such as `resolving 'nervix.example.internal' failed: the name does not exist` |
| The shared C binding | The call fails with `NX_ERROR_CONNECT`, and its message joins the same causes |

To see what a node sees, ask the name servers its resolver configuration names, remembering that
the node answers a name its hosts file lists without asking DNS and never consults
`nsswitch.conf`.

## Recovery Examples

These follow from the contract above; [Evidence](#evidence) names the checks behind each.

- **A broker's name stops resolving.** An ingestor fails its resume with the lookup failure, which
  `DESCRIBE INGESTOR` shows, and tries again on its retry policy. It receives nothing and
  acknowledges nothing meanwhile, so what its system keeps for it, such as a queue's messages, is
  delivered after it reconnects, while a system that keeps nothing for an absent subscriber, such
  as Redis Pub/Sub, delivers only what is published after the reconnection. An emitter that cannot
  reconnect confirms nothing, so its input stays unacknowledged and a Kafka ingestor feeding it holds
  its offset, while `DESCRIBE EMITTER` shows the failure. Once the name is published again, the
  first attempt after the cached negative answer expires, at most thirty seconds after it was
  cached, connects and delivers.
- **A name server goes silent.** Each lookup ends at the caller's budget, or earlier at the
  configuration's `timeout` and `attempts`, as `no answer arrived in time`, and the caller retries
  on its own schedule. Established connections keep working, because nothing re-resolves an open
  connection.
- **A service moves to new addresses.** Open connections stay where they are until their owner ends
  them. The next connection resolves again once the cached answer expires and dials the new
  addresses.
- **A peer returns, at its old address or a new one.** The other nodes may still hold its old
  address, or the answer that its name does not exist. The peer announces its address as soon as it
  gossips again, and the nodes it has not spoken to yet hear of it from the others. So all of them
  reach it there without waiting for the kept answer to expire.
- **The first answer cannot be reached.** A caller that dials for itself moves to the next answer
  when the first refuses or its share of the budget ends; a caller that dials through a library
  moves on under that library's policy, as [Dialling The Answers](#dialling-the-answers) describes.
- **The DNS configuration must change.** Edit the resolver configuration or hosts file, then send
  each node SIGHUP: it [reloads its files](./node-file-reload.md) and resolves through the new
  configuration from its next lookup on, and a configuration it cannot read or build leaves it
  resolving as before. `--dns-name-server` is an option, so changing it takes a restart; a rolling
  restart applies it across a cluster. A node that names a local stub such as `systemd-resolved`
  follows the stub's upstream changes without either.
- **A node will not start.** `failed to load the name resolver configuration` names the file and
  the reason. Make the file readable, give it a `nameserver` line or pass `--dns-name-server`, or
  correct the search domain, and start the node again.

Emitter open performs configuration and TLS preparation without a connection or lookup. Transport
resume performs the existing resolver hook and bounded dial sequence. A transient publish failure
suspends and resumes the same emitter; a healthy native reconnecting driver or pooled connection
keeps its owner and resolver. Replacing a broken transport resolves again under its original budget,
while retained queue URLs, TLS material, pending confirmations and staged commits are not rebuilt.
RabbitMQ still passively verifies its known destination during recovery under the same connect
budget, preserving the refusal to write to a queue or exchange that no longer exists.

## Resolver Capacity Settings

The node's declared DNS policy selects cache capacity, positive and negative TTL ceilings,
DNS address families, negative-answer trust and the client-hook budget. Their server options,
validation and restart procedure are listed in
[Node Settings](node-settings.md#transport-resolver-and-database-capacities).
`--dns-concurrent-lookups` bounds the DNS lookups in flight at once, 64 by default; waiting for a
lookup slot still spends the caller's existing operation budget. Hook adapters, and the Redis
command pool within its own deadline, read the budget from their supplied resolver. Literal addresses
and hosts-file answers retain their resolution order independently of the DNS query-family selection.

The committed incarnation-bound capability record reports the policy loaded for each node.
A changed file or override takes effect with the next node run; it does not silently replace a
resolver that existing clients retain.

Client-link duplex setup receives the active interconnect connection-setup budget, including any
host lookup within that operation. Control-plane requests carry no transport deadline of their own;
a caller passes the remaining budget of its operation where the operation has one. The native session opening reads authenticated bound metadata over its already
resolved channel, preserving resolver ownership, origin validation, TLS name and HTTP authority.
No announcement lookup or additional connection is introduced.
