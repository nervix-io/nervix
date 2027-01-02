# Node Settings

Every node setting has one class, a typed owner, one default, a derivation when applicable,
and a validation boundary. Values that depend on an external system belong to that connector's
declaration in Plexus, the Nervix graph definition language.

The vocabulary provides `SettingDefinition`, three sealed classes and `Setting<D>`.
The `nervix::hidden_tunable` compiler diagnostic refuses numeric policy outside that boundary.
Every option `nervix-server` accepts is either a declared setting in its owner's group or part of
what the node is provisioned with, its identity, addresses, paths and trace export, which are not
settings; [The Server's Settings](#the-servers-settings) lists them. A runtime constant that is not
an option is fixed by the contract it states, derived from typed input, or retained under a
reason-bearing expectation that names its repair task, and this chapter states the contract each
satisfies. The
class API alone publishes no record, commits no parameter, detects no capacity and changes no
running service. A node publishes, carries and verifies its prerequisites as
[Prerequisites At Join](#prerequisites-at-join) describes, and its
[startup preflight](#the-startup-preflight) detects its memory, measures its volumes and detects
its properties. Cluster parameters have one committed Raft record, seeded at the first bootstrap
and changed through `ALTER CLUSTER SET`. Every admitted node announces its
[node record](#the-node-record), which holds its resolved capability claim, through Raft.

Runtime admission starts when the node's record commits and a quorum confirms the read of the
cluster state. A failed local runtime installation retries at
`--control-plane-runtime-state-retry-interval`, 500ms by default. Schedule, domain, placement and
resource updates can wake a failed installation sooner. A node that did its part of a revision while
another node could not arms no retry. It waits for the other node's progress, as
[Waiting For Another Node's Part](./command-completion.md#waiting-for-another-nodes-part) describes.
A revision whose Models do not build into a graph is not retried either: only
[the next change](./control-plane.md#the-registry-view) can end that failure.

Canonical Kafka start admission derives its deadline from the interconnect checkpoint-transfer
contract. Selecting and durably adopting a start cut waits for that transfer, so it shares the
existing transfer budget rather than defining another numeric policy or operator option.

Changes to the server's command line, startup settings and initialization contract keep the shipped
Kubernetes operator's generated startup command, chart and example current in the same delivery.
The server-image [deployment checks](installation-kubernetes.md#deployment-qualification) qualify
both native architectures before publication; the operator's own repository checks alone cannot
detect server changes.

## Choose The Class

Apply one test: does the value establish how a node reaches the cluster, what the cluster
accepts or promises, or what this node can carry?

| Class | Meaning | Authority and carrier | Verification | Change procedure |
| --- | --- | --- | --- | --- |
| Prerequisite | What a node must bring to reach the live cluster | Local provisioning or detection; gossip record and join handshake | Compare at join; refuse the incompatible node | Provision identity and trust; roll timing changes within supported relationship bounds |
| Cluster parameter | What the cluster accepts or promises | One committed Raft record; local flags seed first bootstrap only | Validate the transition at commit and Models against committed values | One administrative Plexus statement; apply live and rebuild construction-time owners in place where needed |
| Node capability | What one node can carry | Detected or overridden locally; announced through Raft as that node's capability record | Validate the local claim and its relationships; peers honour advertised bounds | Restart with new overrides or detected capacity; peers and placement adopt the committed record |

Two values that give the cluster two answers about acceptance or guarantees identify a cluster
parameter. A Model-validated cap is never an independent node flag. Capabilities change local
admission, placement or the work a peer can send; they cannot relax cluster guarantees. A node
without a committed capability record receives no placements. If an advertised bound changes,
a peer can refuse an operation with a typed answer so the sender slices it again while retaining
the row acknowledgement accounting.

## Listener Bounds

Listener settings are local node capabilities. Startup logs the resolved values, and each node's
committed `DESCRIBE CLUSTER` capability line includes the complete `listeners` record. Changing a
flag requires restarting that node; it does not change Plexus or the cluster's graph definitions.
Set the graph endpoint addresses with `--endpoint-http-listen-addr` (default `0.0.0.0:8080`)
and `--endpoint-https-listen-addr` (default `0.0.0.0:8443`). The same addresses receive WebSocket
upgrades. An HTTPS endpoint presents the certificate configured for its `VHOST`. Each public
listener enforces its own connection ceiling, independently of placement and leadership.

The `--endpoint-*` bounds govern input to graph endpoints. The `--public-listener-*` controls
have multiple owners. HTTP/1 controls apply to the graph endpoints, web console and observability
server. The WebSocket write buffer applies to graph endpoints and the console. TCP connection,
idle and keepalive controls also reach the native gRPC listener. The TLS handshake deadline applies
to TLS on graph endpoints, the web console and native gRPC. Accept retry has a wider scope and
also governs the interconnect. These HTTP/1 header limits govern transport parsing. The separate
[committed request header limits](#committed-parameter-changes) govern the application headers
that HTTP connectors may use.

| Option | Default | Applies to |
| --- | --- | --- |
| `--public-listener-max-connections` | 1,024 | Each public TCP listener, including upgraded WebSockets and TLS handshakes |
| `--public-listener-http1-max-header-bytes` | 16 KiB | HTTP/1 request head and chunked trailers |
| `--public-listener-http1-max-headers` | 100, or fewer when `--public-listener-http1-max-header-bytes` holds fewer header lines | Headers in one HTTP/1 request head or chunked trailer section |
| `--public-listener-http1-buffer-bytes` | 408 KiB | HTTP/1 read buffer, and the largest body copy made on the connection; minimum 8 KiB |
| `--public-listener-http1-request-head-timeout` | 30 s | Complete HTTP/1 request head |
| `--public-listener-tls-handshake-timeout` | 10 s | HTTPS, console TLS and gRPC TLS handshake |
| `--public-listener-io-idle-timeout` | 60 s | Accepted public I/O without read or write byte progress, except while an endpoint decides a request or a WebSocket frame |
| `--listener-accept-retry-delay` | 100 ms | Public, interconnect and ZeroMQ listening socket accepts after a node-local failure |
| `--public-listener-http1-keepalive` | true | HTTP/1 connection reuse |
| `--endpoint-http-max-request-body-bytes` | 32 MiB | Complete HTTP endpoint payload, including chunked input |
| `--endpoint-http-request-body-copy-unit-bytes` | 64 KiB | Body bytes one cooperative unit of a body move copies before it yields, at most 64 KiB |
| `--endpoint-http-request-body-timeout` | 30 s | Time to read and assemble a complete HTTP body, excluding waits for Data |
| `--public-listener-http1-refusal-drain-timeout` | 5 s | Drain after an endpoint refuses an HTTP body or a cleartext endpoint, console or observability listener refuses an excess connection |
| `--public-listener-websocket-write-buffer-bytes` | 128 KiB | Outgoing bytes an endpoint or console WebSocket collects before writing |
| `--client-session-grpc-server-max-header-list-bytes` | 16 KiB | HTTP/2 header list |
| `--client-session-grpc-server-max-handlers-per-connection` | 128 | Concurrent request handlers per gRPC connection |
| `--client-session-grpc-server-request-handler-timeout` | 120 s | gRPC handler response deadline; an established streaming response keeps its lifetime |
| `--client-session-grpc-server-max-streams-per-connection` | 256 | HTTP/2 streams per gRPC connection |
| `--client-session-grpc-server-stream-receive-window-bytes` | 1 MiB | HTTP/2 receive window of one gRPC stream |
| `--client-session-grpc-server-connection-receive-window-bytes` | 1 MiB | HTTP/2 receive window of one gRPC connection |
| `--client-session-grpc-server-stream-send-buffer-bytes` | 400 KiB | HTTP/2 send queue threshold for one gRPC stream |
| `--client-session-grpc-server-max-pending-reset-streams` | 20 | Client-reset gRPC streams that may wait unaccepted |
| `--client-session-grpc-server-max-error-reset-streams` | 1,024 | gRPC streams the listener resets for a client's protocol errors |
| `--client-session-grpc-server-remembered-reset-streams` | 50 | gRPC streams the listener reset that it remembers at once |
| `--client-session-grpc-server-reset-stream-duration` | 1 s | How long the listener remembers each gRPC stream it reset |
| `--client-session-grpc-server-data-frame-budget-permille` | 500 | Framing overhead of small unread DATA frames one gRPC connection may hold, in thousandths of its connection window |
| `--client-session-grpc-server-max-empty-data-frames` | 100 | Empty DATA frames without END_STREAM, beyond each stream's allowance, one gRPC connection may receive |
| `--client-session-grpc-server-keepalive-ping-interval` | 30 s | HTTP/2 server ping interval |
| `--client-session-grpc-server-keepalive-ping-timeout` | 20 s | HTTP/2 ping acknowledgement budget |
| `--public-listener-tcp-keepalive-idle-time` | 60 s | Kernel TCP keepalive idle time |
| `--public-listener-tcp-keepalive-probe-interval` | 10 s | Kernel keepalive probe interval |
| `--public-listener-tcp-keepalive-probe-count` | 3 | Kernel unanswered probe count |

Every option has the environment form `NERVIX_` followed by its uppercase name with underscores,
for example `NERVIX_PUBLIC_LISTENER_MAX_CONNECTIONS` and `NERVIX_ENDPOINT_HTTP_MAX_REQUEST_BODY_BYTES`. Counts and byte limits
are positive and must fit their native protocol/admission representation. Deadlines are positive
and representable by the monotonic clock. Kernel keepalive durations are whole seconds from 1
through 32,767; the probe count is from 1 through 127, matching the native socket-option ranges.
The HTTP/1 header default preserves the transport's 16 KiB trailer ceiling. Request heads also
fit the configured read-buffer capacity.

The shared HTTP/1 parser refuses a request head with more than `--public-listener-http1-max-headers` headers
with 431, including a WebSocket upgrade request; a chunked trailer section has the same count. The
parser reserves one slot per allowed header for every request it reads, so the count is at most
the header lines `--public-listener-http1-max-header-bytes` holds at three bytes each, a one-byte name, its colon and
a line feed, the shortest line RFC 9112 allows. A larger value refuses startup. The default is 100,
or that number of lines when it is smaller: a request with more headers already exceeds the byte
bound, so the default refuses nothing the byte bound admits.

The gRPC listener sets every HTTP/2 limit itself rather than inheriting a library default. Its
receive windows bound what clients send ahead of the listener's reading: one stream at most
`--client-session-grpc-server-stream-receive-window-bytes`, one connection across all of its streams at most
`--client-session-grpc-server-connection-receive-window-bytes`. Both are at most 2,147,483,647 bytes, the largest window HTTP/2
can advertise, and the connection window is at least 65,535 bytes, the window RFC 9113 gives every
new connection, which a receiver can only raise. At the defaults, up to 1 GiB of HTTP/2 data on a
node can wait in the receive windows. The windows stay at their declared sizes.

The gRPC decoder keeps bytes after it takes them out of the HTTP/2 receive window. Each open
stream can hold one session frame of up to `--session-frame-bytes` (4 MiB by default), its
five-byte gRPC header and up to one extra HTTP/2 DATA frame of 16 KiB. These are the live bytes.
For allocation sizing, take four times the larger of that sum and the 8 KiB starting capacity.
This covers growth by doubling and unused space before the decoder's read position. Allow two
such allocations if a resize temporarily holds the old and new buffers. Use
`--client-session-grpc-server-max-streams-per-connection` to bound how many of these decoders one
connection can keep open. A streaming response can outlive the request handler that opened it,
so the handler limit bounds concurrent handler futures.

On output the HTTP/2 send queue stops taking chunks at
`--client-session-grpc-server-stream-send-buffer-bytes`, a setting of at most 4,294,967,295 bytes.
The chunk that crosses the threshold and one more chunk waiting for HTTP/2 send capacity can
coexist. Each chunk holds up to 32 KiB of coalesced output plus one session frame and its gRPC
header. Multiply the queue threshold plus those two chunks by the stream limit for one
connection. The session's two queues before the transport together hold at most
`--session-queue-memory-bytes` of encoded frame payloads, using the configured frame bound
to limit the number of queued frames.

A compliant client producer asks for credit before sending a batch. Nervix reserves the batch
bytes in Data before granting that credit. The session envelope and the decoder's storage
remain within the transport bounds above. An incoming frame is subject to those bounds before
Nervix verifies its credit. A submitted batch can share the decoder's backing allocation until
the producer finishes with it. Allow at most one such backing for each outstanding submitted
batch, bounded by each producer's admitted batch window (at most 1,024) and up to 32 producers
per session. Several batches can share one backing. A consumer's delivery stays charged at
the emitter until settlement. The session and HTTP/2 output buffers can hold its encoded
transport copy beside bounded control replies.

HTTP/2's rapid-reset protection
ends a connection with `ENHANCE_YOUR_CALM` when its client resets more than
`--client-session-grpc-server-max-pending-reset-streams` streams the listener has not accepted yet, or makes the listener
reset more than `--client-session-grpc-server-max-error-reset-streams` streams for its protocol errors. The listener
remembers up to `--client-session-grpc-server-remembered-reset-streams` streams it reset, each for
`--client-session-grpc-server-reset-stream-duration`, so that frames a client sent before it learned of the reset are
ignored rather than counted as protocol errors. The HTTP/2 header compression table a client may
use is 4,096 bytes, the size RFC 7541 and RFC 9113 start every connection with; the header list
bound, not the table, bounds what a request carries.

HTTP/2 flow control counts the bytes DATA frames carry, not the frames, so a client sending tiny
frames would cost the listener far more memory than its window. Every nonempty DATA frame shorter
than 256 bytes therefore counts its shortfall from 256 bytes against the connection's data frame
budget until the listener reads it, and larger frames give budget back. A frame the listener
discards rather than holds, for a stream it reset or whose request its service stopped reading,
costs the budget nothing, however many arrive. The budget is
`--client-session-grpc-server-data-frame-budget-permille` thousandths of `--client-session-grpc-server-connection-receive-window-bytes`, 512 KiB at the
defaults, and a client that exceeds it is disconnected with `ENHANCE_YOUR_CALM`. Because the budget
is a share of the window, the frames a client may fill the window with keep the same average size,
256 / (1 + permille / 1000) bytes or about 171 bytes at the default of 500, whatever the window is.
Startup refuses a share whose bytes do not fit the address space. An empty DATA frame that does not
end its stream carries nothing; each stream may send one when it opens and again after each nonempty
DATA frame, and a connection that sends more than `--client-session-grpc-server-max-empty-data-frames` others over its
life is disconnected with `ENHANCE_YOUR_CALM`. The defaults are the values hyper 1.12 and h2 0.4.20
applied before Nervix declared them.

The cluster controls the WebSocket receive limits on graph endpoints.

| Cluster parameter | Default | Applies to |
| --- | --- | --- |
| `ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES` | 16 MiB | Payload bytes in one frame |
| `ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES` | 64 MiB | Payload bytes in one complete message |

The flags `--endpoint-websocket-max-frame-bytes` and `--endpoint-websocket-max-message-bytes`
seed the record at first bootstrap. Change them on a running cluster with `ALTER CLUSTER SET`.
A joining or returning node reads the active record and checks its own memory and write buffer
before serving requests. Commits check every admitted node's capacities. A node needs Data for
one frame plus twice the message limit, 144 MiB at the defaults. The two message buffers cover
the moment an assembly moves from one allocation to another. A live connection keeps the
limits it opened with. New upgrades take the current cluster values.

```plexus
ALTER CLUSTER SET ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES = 256KiB,
                  ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES = 1MiB;
```

The endpoint asks Data for room before it reads a frame's payload. For an unfragmented message
it reserves the actual payload size. A fragmented receive reserves enough for the whole receive
before reading its first nonempty fragment, so partial messages cannot wait on room each other
holds. It gives back the unused share once the message is assembled and carries the remaining
reservation until the message is handled. A socket may keep one message read ahead of the
previous reply. Both messages stay charged. The WebSocket frame header is at most 14 bytes and
the ping, pong and close payloads have a fixed 125-byte limit. The codec also keeps 8 KiB of
fixed read storage per connection. The HTTP upgrade uses the declared HTTP/1 parser buffers.
Socket and TLS buffers sit below the WebSocket payload reader.

The console socket uses one `--session-frame-bytes` for both its frame and message limit.
The console's receive storage is declared transport memory. It holds a 4 KiB read chunk and
a frame read buffer with room for one frame, its header and a read chunk of overhang. The codec
can hold a separate frame payload while moving the message it is assembling. For allocator
growth and the overlap of old and new buffers, allow four times the frame read buffer's live
bytes, five additional session-frame sizes and the 4 KiB read chunk per active socket.
A submitted producer batch can retain the buffer of one decoded message, at up to twice the
session-frame size per outstanding batch, with the same credit windows as gRPC.

An endpoint or console WebSocket collects up to `--public-listener-websocket-write-buffer-bytes`
of outgoing frames before writing to its connection. The total queue limit is that threshold
plus the larger of the endpoint's message limit (or the console's session frame limit) and
125 bytes, plus a 14-byte frame header. An outgoing reply can use any free space in the queue.
The write queue holds copies of encoded frames outside Data. Its backing allocation can reach
twice the queue's byte limit when it grows. A move can briefly have two such allocations.
The codec can also hold one automatic control reply of at most 125 payload bytes.
Endpoint acknowledgements and signaling
replies are bounded control output. A console stream can also carry consumer deliveries whose
payloads stay charged at their emitter.

The startup preflight requires Data to hold two body limits plus the declared initial read scratch
and collection metadata: an endpoint's request input is new work from a source, which reserves
within Data. An explicit inconsistent pair refuses startup before stores
or listeners open.

Read and write byte progress both renew idle time. The idle deadline ends a connection whose client
stopped talking, never one whose client waits for the node: from an HTTP endpoint request's complete
body until its answer is ready, and from a WebSocket data frame's arrival until the endpoint's
ingestors took or refused it, the deadline holds while the endpoint waits for the graph's
acknowledgement or for a paused or restarting ingestor. Both HTTP and WebSocket input also
hold the idle timer while waiting for Data. The idle time starts again when the node finishes
its wait. A WebSocket ping that follows an unread data frame on the wire cannot overtake it.
A client with a shorter ping or write deadline can end its own connection while the server is
still waiting for memory. An ingestor's wait ends as its mode declares, at its `ACK TIMEOUT`, the client's
disconnect or the intake's end ([endpoint manual](ingestors.md#http-endpoint)). A WebSocket upgrade
retains the accepted socket's lease and deadline, so a silent peer eventually loses its connection
while the node waits for its next frame. The frame size setting caps each frame's payload. The
message size setting caps the assembled message across its frames. See the
[endpoint manual](ingestors.md#websockets-endpoint) for what a client observes on expiry or
overflow. Connection tasks are reaped while the listener runs; shutdown retains its
existing admission, grace and terminal-cut order. HTTP listeners keep one bounded refusal
slot alongside accepts, in addition to admitted connections. At capacity, cleartext HTTP returns 503 with reason
`listener_connection_capacity` through the same bounded HTTP parser. Receiving its request and
writing the refusal share one header-timeout budget; its completed transport uses the same bounded
refusal drain described below. While
that slot is occupied, further excess connections close without a protocol exchange, and newly
available admission capacity remains usable. A TLS or gRPC connection is closed before protocol
admission.

HTTP endpoint bodies reserve in [Data](execution-primitives.md#data-admission), as new work from a
source. The reservation counts the transport read buffers a request holds conservatively, and its
body buffer. The request reserves its read scratch and body buffers up front. The reservation
covers one copy of a declared length, or twice the body limit when the length is unknown.
That extra room lets a streamed body grow without waiting on room another partial body holds.
A read into an allocation the reservation does not cover yet waits for room before it reads.
Time spent waiting for memory does not use the body's deadline. A request that waits gives up
its place when it ends. Work the node accepted and batches from other nodes get room first.

A body that arrives in a single data frame keeps the shared byte buffer it was read into, with no
copy. From the second data frame on, the endpoint copies each frame into one body buffer as it
arrives and releases the frame at once, so the connection keeps reusing its read buffer instead of
holding one per read: the charge follows the body's size, however the network splits it. The body
buffer is sized to a declared `Content-Length`; without one it doubles as frames arrive, up to
`--endpoint-http-max-request-body-bytes`. Every move runs on the connection's own task: a body of at most one read
buffer moves at once, and a larger one moves in cooperative units of `--endpoint-http-request-body-copy-unit-bytes`, at
most 64 KiB each, yielding between them. Both allocations stay charged while the bytes move.
Once the body is complete, the endpoint gives back any unused room and the body keeps the
charge for its own allocation until dispatch ends.

The endpoint's public input outcomes are:

| Status | Reason | Meaning |
| --- | --- | --- |
| 413 | `http_body_capacity` | The declared length or accumulated chunked payload exceeds the cap |
| 408 | `http_body_timeout` | The body used its receive and assembly time budget |
| 431 | HTTP header capacity | Hyper refuses an oversized request head and closes the connection |
| 503 | `http_input_memory_capacity` | The input could never fit in Data beside what its request already holds, or the node stops |
| 400 | `http_body_invalid` | Malformed or interrupted HTTP body framing, including oversized chunked trailers |

Input refusals admit no payload to the graph. Hyper completes the response and closes its write
side before a bounded transport drain discards residual bytes, so an ongoing upload cannot reset
the connection before its client reads the refusal. The drain reuses the declared read-buffer
capacity, retains the connection lease, and ends at peer closure, shutdown or
`--public-listener-http1-refusal-drain-timeout`. Cleartext HTTP capacity refusals on the endpoint,
console and observability listeners use the same drain timeout. The drain discards bytes without
parsing HTTP or decoding payloads, as in the staged transport closure in
[RFC 9112 §9.6](https://www.rfc-editor.org/rfc/rfc9112.html#section-9.6).
An unfinished request
head is closed at its header deadline; it is distinct from the body's 408 response. Existing route,
quiesce and acknowledgement outcomes retain their own contracts.

Connection-local accept failures retry immediately. A node-local failure such as descriptor
exhaustion reports the failure and waits the declared accept retry delay before trying again.
Closing admission cancels that wait. The pause survives a listener future being temporarily dropped
while its owner reaps another completed connection.

## Committed Node Capabilities

`--node-cpu-count` (`NERVIX_NODE_CPU_COUNT`) overrides the process's cgroup-aware available parallelism.
`--node-memory-limit` (`NERVIX_NODE_MEMORY_LIMIT`) overrides the cgroup/physical-memory detector.
Both overrides must be positive. A failed host query remains `unknown`; memory preflight, the
derived execution settings and the committed claim use the same resolved measurement. The startup
log includes these resolved values and the receive bounds. Semaphore permits, budgets and
watermarks derive from them through their own setting owners, as
[Execution Capabilities](#execution-capabilities) states; [Sizing A Node](sizing.md) presents every
derivation for operators.

The claim also carries the total size of the volume that holds the node's database directory, as
the [startup preflight](#the-startup-preflight) measured it when the run started. It has no
override. The committed resource quotas must fit it on every admitted node, as
[Committed Parameter Changes](#committed-parameter-changes) describes. A volume that grows or
shrinks while the node runs counts from the node's next start, which measures it again.

After membership admission, each node submits one incarnation-bound capacity claim, a
`NodeCapabilityRecord`, to the current leader inside its [node record](#the-node-record). Raft
commits the record under the node name. Repeating an identical announcement is a no-op; a newer
incarnation replaces the record, and an earlier or differently configured identical incarnation is
refused. Departure retains the last record; `DROP NODE` removes it and fences that incarnation. A
restarted node waits for its own current record before activating stored assignments. Node
records are absent from the join handshake and gossip.

The receiver's local capacity options are:

| Option | Environment variable | Default |
| --- | --- | --- |
| `--interconnect-relay-batch-bytes` | `NERVIX_INTERCONNECT_RELAY_BATCH_BYTES` | Resolved executor encoded relay limit |
| `--interconnect-relay-decoded-bytes` | `NERVIX_INTERCONNECT_RELAY_DECODED_BYTES` | Resolved executor decoded relay limit |
| `--interconnect-bulk-chunk-bytes` | `NERVIX_INTERCONNECT_BULK_CHUNK_BYTES` | Resolved executor bulk chunk limit |
| `--interconnect-bulk-receive-window` | `NERVIX_INTERCONNECT_BULK_RECEIVE_WINDOW` | 1 MiB per bulk stream |

All are positive. The first three must fit the supplied executor's corresponding operation limit.
The bulk window must fit HTTP/2's connection limit for every stream and have its dedicated memory
budget behind it before listening. These options govern inter-node delivery independently of
public client admission, with one link to it: a client producer or consumer attached through
another node crosses the interconnect, so the relay batch bound also caps the batches a producer
forwarded to this node is granted and the delivery chunks this node receives for a consumer it
serves ([Client Producer Links](interconnect.md#client-producer-links)). The bound, and the
`--execution-relay-encoded-bytes` it never exceeds, must each carry one such frame: at least
144 bytes, the larger of a forwarded batch's `Submit` envelope and a delivery chunk's
`DeliveryChunk` envelope, and one byte beside it. A node whose bound is smaller refuses to start
([The Startup Preflight](#the-startup-preflight)). Change a claim by restarting the node with new
overrides.

`DESCRIBE CLUSTER` shows each live incarnation's committed CPU count, memory bytes, database volume
bytes, four receive bounds and its engine/connector host capabilities, pending claims, and retained
departed records. Its `cluster-effective receive bounds` are
the componentwise minimum of matching live committed claims. Individual sends use their receiver's
claim, so one smaller peer does not shrink traffic between larger peers. The interconnect chapter
owns refusal, re-slicing, bootstrap transfer and flow-control behavior; the placement chapter owns
the capacity score and its precedence.

`adopted peer receive bounds` lists the claims this answering node's outbound pools currently use.
The independent capability controller refreshes them on the configured runtime-state retry
cadence, 500ms by default and independent of Raft heartbeat, including when another domain's
leader reconciliation is busy. This separates committed
capacity from its local adoption without a second configuration authority.

## Transport, Resolver And Database Capacities

These are Nervix node capabilities. Provision them as server options, or with the matching
`NERVIX_` environment variable formed by uppercasing the option and replacing hyphens with
underscores. Restart a node to change its claim; `DESCRIBE CLUSTER` reports the committed claim
of each live incarnation, including its interconnect, DNS, database and consensus values.
The startup log records the same resolved values. They change local capacity and pacing,
without adding a prerequisite or changing graph acceptance.

| Server option | Default | Meaning |
| --- | --- | --- |
| `--interconnect-concurrent-handshakes` | 32 | Concurrent transport handshakes |
| `--interconnect-incoming-queue-capacity` | 1,024 | Relay admission capacity and the depth of a connection's incoming application queue |
| `--interconnect-stream-receive-window` | 64 KiB | Advertised HTTP/2 receive credit per non-bulk stream |
| `--interconnect-connection-receive-window` | 256 KiB | Advertised HTTP/2 receive credit per non-bulk connection, at least 65,535 bytes |
| `--interconnect-connection-setup-timeout` | 5s | One DNS, TCP, TLS and binding budget |
| `--interconnect-reconnect-backoff` | 200ms | First pause of every retry towards another node: a redial, a request sent again and a relay cancellation asked again; also the least spacing between two dials of one pool slot by its peer's name, and between two to one address the peer announced |
| `--interconnect-max-reconnect-backoff` | 5s | Longest pause of a retry towards another node, at least the first pause |
| `--interconnect-reconnect-jitter-permille` | 0 | Downward jitter of each retry pause in thousandths, from 0 through 1,000 |
| `--dns-cache-entries` | 4,096 | Cached name/type answers |
| `--dns-positive-max-ttl` | 1h | Positive DNS TTL ceiling |
| `--dns-negative-max-ttl` | 30s | Negative DNS TTL ceiling |
| `--dns-hook-lookup-budget` | 30s | Lookup budget for client libraries without an operation deadline |
| `--dns-address-family-policy` | `dual-stack` | DNS queries: `dual-stack`, `ipv4` or `ipv6` |
| `--dns-trust-negative-answers` | `true` | Trust a name server's negative response without asking the next server |
| `--dns-concurrent-lookups` | 64 | DNS lookups in flight at once; a lookup waits for a slot within its caller's budget |
| `--node-database-cache-bytes` | 32 MiB | Node database cache |
| `--node-database-journal-bytes` | 512 MiB | Node database journal capacity, at least 64 MiB |
| `--node-database-workers` | Derived | Available CPU count capped at four; one when unknown |
| `--node-database-max-open-files` | Derived | Table files the node database keeps open, at least 10: 900, or 400 on Windows and 150 on macOS |
| `--raft-database-cache-bytes` | 32 MiB | Dedicated consensus database cache |
| `--raft-database-journal-bytes` | 512 MiB | Consensus database journal capacity, at least 64 MiB |
| `--raft-database-workers` | Derived | Same CPU derivation, independently overridable |
| `--raft-database-max-open-files` | Derived | Same platform derivation, independently overridable |

Counts, receive windows and deadlines must be positive and fit their engines. HTTP/2 windows
are at most 2³¹−1 bytes. The connection receive window is also at least 65,535 bytes, the window
RFC 9113 gives every new HTTP/2 connection. A receiver can raise a connection's window but never
lower it, so a smaller value would claim a bound the connection does not have, and the node refuses
to start with one. The node raises each new connection from 65,535 bytes to the declared window
with a `WINDOW_UPDATE` frame, which h2, its HTTP/2 implementation, sends once the raise is at least
half the current window. A declared window of 98,302 bytes or more is therefore advertised as soon
as the connection opens, and a smaller one is reached as the node reads its first input; either way
a peer never has more than the declared window unread. The options are validated before opening
stores or binding listeners.
Database cache capacities count alongside executor budgets in the startup memory check.

Each database keeps at most its `max-open-files` table files open. When it needs another, it closes
the one it used least recently, and a later read opens that file again. Every keyspace of both
databases writes through a fixed 64 MiB memtable, the in-memory buffer that collects new writes. A
memtable starts empty and grows with each write until it reaches 64 MiB; the engine then seals it,
writes it to disk as a table in the background and starts an empty one. This size is not a
setting: the engine records it when it creates a keyspace and reuses the recorded size on every
later open, so a different value would reach only new databases. The engine sets no total
memtable cap, and Nervix does not limit the databases at runtime. Memtable memory is therefore
outside the startup memory check; [Capacity Planning](capacity-planning.md#what-a-node-needs-to-start)
describes the headroom it needs.

A node keeps every peer it is given. Every member must reach every other member for consensus,
health and relay delivery, so a node keeps a dial target, its connections and a relay owner for
every peer, however many there are; the operator decides the cluster's size, which licensing never
limits. Each peer gets the fixed [pool layout](interconnect.md#listener-and-peer-topology) of six
serving slots in each direction, the five preconnected slots and the on-demand bulk slot. A slot
may also keep one draining predecessor during replacement. At most
`interconnect-concurrent-handshakes` connections are in setup at once. One health round probes
every peer together.

Requests follow the peers the same way. A request waits for a stream slot of its kind on its peer's
connection until its own deadline, and its bytes are charged to its traffic class's memory as their
size becomes known. The [stream slot layout](interconnect.md#traffic-and-resource-isolation) is
fixed per connection, so a node's request capacity grows with every peer it has, without a
derivation. An append stream keeps its slot for its whole lifetime, and the replication connection
reserves a second slot for its replacement; the relay acknowledgement stream does the same on the
management connection. Health checks, cancellations and the acknowledgement stream have slots of
their own, so ordinary traffic cannot take their streams. No node-wide count refuses a
request: a slow peer holds back only the requests sent to it.

The transport has no request or progress timeout. A typed request, a stream and a relay delivery
wait for their peer for as long as the liveness below keeps the peer and its connection, and end
earlier only at a deadline their caller names: the ceiling of the whole operation they belong to,
such as `ENTITY_GATE_DEADLINE` or `REMOTE_RELAY_TOTAL_TIMEOUT`, the deadline of a caller waiting for
the answer, such as `--state-inspection-read-timeout`, or a protocol's own timer, such as Raft's.
[Liveness And Deadlines](interconnect.md#liveness-and-deadlines) owns the rule. The
application-health probe follows the running cluster liveness policy below.

Transport ping and application-health budgets follow the installed, Raft-committed
`NODE_UNAVAILABILITY_TIMEOUT`: ping interval one half, ping timeout one quarter and probe timeout
one tenth. At `4s`, `DESCRIBE CLUSTER` shows `ping-interval=2s ping-timeout=1s
probe-timeout=400ms`. Installing a revision updates established HTTP/2 connections as well as
future probes. A policy update adjusts an outstanding ping's deadline while retaining that ping.
The per-node line derives from its published running revision, so an unapplied commit is not
presented as installed. Each node probes every peer once per
`--control-plane-health-probe-interval` round and waits at most the probe timeout for each answer,
while an observation stays fresh for the timeout itself, so the timeout must exceed every admitted
node's interval plus the probe timeout; [Committed Parameter Changes](#committed-parameter-changes)
gives the refusals.

Relay reconciliation keeps each retained attempt and outbound correlation for twice the
`REMOTE_RELAY_TOTAL_TIMEOUT` its delivery captured, each channel watermark for twice the longest one
among the deliveries it recorded, and an owner still awaiting membership for twice the installed
committed value. Its sweep passes at one tenth of the shortest retention it must honour: 600s and
60s at the defaults. These are derivations of the cluster parameter, without flags of their own;
installing a committed revision moves the owner and sweep values, and a delivery keeps the
retention it captured. An idle sender rotates its channel at the smallest total admission budget
its deliveries on that incarnation captured, before its receiver can forget the watermark. Channel
watermarks and the retired-channel floors forgotten channels leave are reserved in the node's total
while they are retained, a grant's watermark as part of the arriving batch and a cancellation's
fence as transfer work, never counted against a budget of their own.

### Consensus Capacities

These options have the same node-capability change procedure and environment-variable convention.

| Server option | Default |
| --- | --- |
| `--raft-append-batch-entries` | 256 |
| `--raft-outstanding-append-batches` | 16 |
| `--raft-outstanding-append-bytes` | 16 MiB |
| `--raft-append-idle-bound` | 5s |
| `--raft-snapshot-transfer-timeout` | 30s |
| `--raft-membership-mutation-timeout` | 10s |
| `--raft-retention-admission-timeout` | 30s |
| `--raft-purge-batch-entries` | 1 |
| `--raft-api-channel-capacity` | 65,536 |
| `--raft-notification-channel-capacity` | 65,536 |
| `--raft-state-machine-channel-capacity` | 1,024 |
| `--raft-api-batch-capacity` | 4,096 |
| `--raft-event-capacity` | 256 |
| `--raft-replication-backoff` | 200ms |
| `--raft-replication-backoff-maximum` | 1s |
| `--raft-membership-step-down-delay` | 150ms |

The append byte window must hold the executor's largest replication batch. A stream stalls only
when it has outstanding work and neither receives an answer nor sends accepted bytes throughout
the idle bound. Heartbeat response waits keep their lease budget; they do not borrow the data
stream's storage deadline.

The duration options in this table use positive whole milliseconds and reject fractions rather than
rounding the configured value in the engine.
The default replication retry series remains 200ms, 400ms, 800ms, then 1s at its ceiling.

A mutation that finds the retained log above its cap waits up to the retention admission timeout
for a purge or truncation to announce room; the store announces each one, so the wait has no poll.
Snapshot replication lag is twice the snapshot entry threshold, saturating only at the integer
ceiling and remaining strictly greater than that threshold; the threshold cannot be `u64::MAX`.
Snapshot chunks follow the executor's bulk chunk bound. The replication chapter owns durability,
whole-transfer deadlines and the explicit maintained OpenRaft configuration.

## Control-Plane And Session Capabilities

Each incarnation's claim also records its resolved control-plane, session, client-link, trace export
and web console capabilities. `DESCRIBE CLUSTER` reports those values for live and departed nodes.
Reconcile cadences are exported locally as `nervix_control_plane_cadence_seconds{operation="..."}`.
Membership reconciliation wakes when its inputs change. Resource replication wakes
when the committed catalog, node availability or leadership changes. Only a copy whose fetch or
local installation failed waits for `--control-plane-resource-replication-retry-interval`, which
defaults to one second. A node capability changes when that node restarts. It changes neither the
cluster's accepted Models nor an existing operation's deadline.

The leader's maintenance, archive retention and restore staging maintenance have no cadence either.
Each runs when an input it reads changes and at the exact instant something it keeps becomes due, as
[The Leader's Maintenance](control-plane.md#the-leaders-maintenance), [Archive
Retention](backup-and-restore-architecture.md#archive-retention) and [Restore Staging
Maintenance](backup-and-restore-architecture.md#restore-staging-maintenance) describe, so none of
them works on a node where nothing changes and nothing is due. A failure whose end nothing announces
keeps a retry of its own, armed only while one is owed. Restore staging maintenance uses bounded deletion batches and does not wait for Data.

| Capability | Default |
| --- | --- |
| Scheduling and application-health rounds | 1s |
| Retry after a resource fetch or local installation failed | 1s |
| Runtime-state admission, installation and capability-announcement retry | 500ms |
| Leader's Kafka partition watch | 1s |
| Inferencer model inspection deadline | 30s |
| Concurrent transaction recoveries / resource replications | 8 / 4 |
| Largest key document / most key document secrets | 16 MiB / 100,000 |
| Session frame / transfer / string bytes | 4 MiB / 64 MiB / 64 MiB |
| Session nesting / vector entries | 64 / 262,144 |
| Per-session outbound queue memory | 128 MiB |
| Session notice backlog / rows per subscription frame | 256 / 256 |
| Selected-domain snapshot | 500ms |
| Authentication attempts per second after failure | 10 |
| Client-link heartbeat / producer open / consumer open | 2s / 20s / 20s |
| Producer answer / consumer answer / consumer writer queues | 64 / 64 / 64 |

The `--control-plane-*`, `--session-*`, `--client-link-*`,
`--authentication-attempts-per-second`, `--storage-keys-max-document-bytes` and
`--storage-keys-max-entries` options expose these capabilities; the generated server reference
lists each option. [Storage Keys](storage-keys.md#bounds) describes the storage key capabilities. The leader's partition
topology observer polls a domain's Kafka partition sources every
`--control-plane-kafka-partition-watch-interval` and its other sources every
`--connector-partition-topology-poll-interval`, since a broker cannot announce a topic's
partitions; it starts and stops these watchers as the committed schedule or the leadership
announces it, and neither interval paces that. The runtime state snapshot interval
paces snapshots only: the leader retires a partition transition when the nodes that run its units
announce that they hold nothing outside their partition.
`--control-plane-model-inspection-timeout` bounds the inspection of an inferencer's model while
its binding is validated. Values and relationships
are validated before I/O. The application-health round must also fit the committed
`NODE_UNAVAILABILITY_TIMEOUT`, which a node checks against its bootstrap seeds or the live
committed policy before readiness, as [Committed Parameter Changes](#committed-parameter-changes)
describes. In particular, the session transfer holds a frame, its string bound fits
the transfer, and its queue memory holds at least one maximum-sized frame on each lane.
Each lane's depth is `queue_memory_bytes / (2 * frame_bytes)`, giving 16 frames by default.
The queue budget bounds queued frame bytes; transport buffers, executing requests, clock slots
and retained producer/consumer deliveries keep their own bounds. A backup download's queue is `max(queue_memory_bytes / (8 * frame_bytes), 1)`,
four frames by default. Its chunk size is one sixteenth of the session frame limit, 256 KiB
by default. Native clients retain their configured subscription record count, retained-frame
count and aggregate multiplier. The byte allowances use the current announced frame size plus
the in-memory event header, installed once with each checked exchange generation. The defaults
retain one such frame per subscription and four full subscriptions. A configured count that
cannot be represented with the contacted peer's frame size refuses that opening before queue
activation.

An authenticated session announces its checked limits to the client, and a console WebSocket's
opening also announces the node's snapshot interval and [web console pacing](#web-console-pacing).
Reconnects adopt the node they reach, including after a capability roll. Producer and consumer links
announce each sender's heartbeat at open; a receiver tolerates five of its peer's intervals. This
permits different operational cadences within one cluster without a uniform-heartbeat assertion.
[Client Session Protocol](client-session-protocol.md#session-limits) and
[Cluster Interconnect](interconnect.md#client-producer-links) own the framing and failure rules.

Forced-recovery budgets, handoff reconciliation polling and readiness propagation are committed
cluster parameters. Their defaults are 5s, 250ms and 30s respectively. First-bootstrap flags seed them; later changes use
`ALTER CLUSTER SET`. New operations capture the current committed values at their owning
admission boundary. An expired forced-recovery budget fails that recovery attempt: the schedule is
not published, every replica keeps its state, and the next scheduling pass prepares the recovery
again. The first scheduling pass delay derives from the gossip round. Failure detection starts
its first health round immediately. Membership starts its first pass as soon as its inputs are
available. Derived values have no independent flag.

A planned move's gate engagement, gate release, handoff confirmation and
preparation discards, and a forced recovery's preparation discards, have no retry cadence: one that
fails on the way is sent again as soon as a connection to its node can carry it, one addressed to a
node the live set no longer lists once that node is live again, and none after committed membership
drops the node ([Sending A Request Again](./interconnect.md#sending-a-request-again)). The barrier
that settles a proposed move is recorded again only once its node can write ([Waiting To
Write](./consensus-storage-and-replication.md#waiting-to-write)). A node whose own state store fails
a discard stops at once, so its discard waits for it to be live again. A change to the Raft
heartbeat changes none of them.
Backups wait for the domain's lease and local alteration guard to become available within each
cut's budget. After the cut, a section waits for a stream while its owner is live.
[The Quiesced Cut](backup-and-restore-architecture.md#the-quiesced-cut) A backup and a restore wait
for room in a node's staging area. No setting limits that wait.
[Staging Room](backup-and-restore.md#staging-room)
A clock-progress delivery, a receiver's clock attachment, a subscription's interest check and a
joining node's clock probe that fail on the way are sent again on the interconnect's retry back-off
as soon as a connection can carry them. [Sending A Request Again](./interconnect.md#sending-a-request-again)

`--gossip-interval` paces gossip and the delays explicitly derived from the gossip round. A node
waiting for cluster parameters wakes when gossip publishes them or when its own committed record
catches up.
Clock authority reassignment wakes on changes in consensus, membership and committed domain
state. See [Domain Clock](./domain-clock.md) for clock moves and progress delivery.
`--control-plane-runtime-state-retry-interval` paces retries of a failed local runtime installation.
A node can tune this interval independently of the Raft heartbeat without changing the cluster's
consensus prerequisite. Neither paces a completion barrier: a barrier is told when the progress it
waits for changes ([Application Progress](./interconnect.md#application-progress)), and its
deadline is its only timer. Neither paces a node that waits for another node to apply a revision:
it is told of that progress the same way, and has no timer. A stopping node's cordon release keeps
four heartbeats and its leader observation uses one tenth of a heartbeat. Those two ratios are
hidden tunables that [Desired Placement 06](https://app.clickup.com/t/86bd72dnh) deletes along with
the stopping node's drain request, its cordon and the cordon's release.
`--shutdown-task-grace-period` controls cooperative listener and background-task stop grace, and
the time the process has to exit once its terminal teardown has finished, two seconds by default.
`--shutdown-timeout` bounds only the moves of a stopping node's work to other nodes, ten minutes by
default, counted from the end of its save, which has no limit of its own; [Shutdown And
Recovery](shutdown.md#the-shutdown-timeout) describes both, and [Process
Exit](shutdown.md#process-exit) the exit.
`--shutdown-fatal-timeout` (`NERVIX_SHUTDOWN_FATAL_TIMEOUT`) bounds the whole process after
the first fatal service failure. Its default is `30s`. The startup log names the resolved
setting, and `DESCRIBE CLUSTER` reports it for each admitted node. It is a node capability set
at startup. [Fatal Shutdown](shutdown.md#fatal-shutdown) covers the phases and exit status.

The complete parameter record stays allocation-free and `Copy`. Its validated parameter projection stores
whole seconds and subsecond nanoseconds in eight bytes; every permitted duration, through
`u32::MAX` seconds, fits.
The public duration values and their JSON seconds/nanoseconds encoding retain full precision.
This keeps the inline Raft command footprint bounded while carrying the complete policy.

The nine count parameters whose definitions already cap them within `u32::MAX` use four-byte
stored projections. Their public u64 values, defaults and admitted ranges remain unchanged;
full-width count and byte parameters retain eight bytes. Storage and JSON both validate through
the owning definition before publishing the complete policy.

### Trace Export

A node exports its own traces to an OpenTelemetry collector over OTLP gRPC once it is provisioned
with one. `--node-trace-export-otlp-endpoint` (`NERVIX_NODE_TRACE_EXPORT_OTLP_ENDPOINT`) names the collector, such as
`http://collector:4317`, and `--node-trace-export-service-name` (`NERVIX_NODE_TRACE_EXPORT_SERVICE_NAME`, `nervix` by
default) names the service its spans carry. Both are provisioning, like the node's addresses, not
settings. A node without an endpoint exports no traces. An endpoint that is not a URI, the empty
text included, refuses the node before it opens a store. The option outranks its environment twin.

How the node exports is a group of node capabilities in its operational claim, beside the
control-plane, session and client-link groups. `DESCRIBE CLUSTER` shows them on each node's
capability line, and changing one requires restarting that node.

| Option | Default | Meaning |
| --- | --- | --- |
| `--node-trace-export-sample-ratio` | 1 | share of root traces the node exports, from 0 through 1; a span follows its parent's sampling decision |
| `--node-trace-export-timeout` | 10s | limit on reaching the collector, the name lookup and TCP attempts together, and on each export request |
| `--node-trace-export-interval` | 5s | longest a span waits in the queue before its batch exports; a full batch exports at once |
| `--node-trace-export-queue-capacity` | 2048 spans | spans the node holds for export; a span that finds the queue full is dropped |
| `--node-trace-export-batch-spans` | 512 spans, at most the queue | most spans one export request carries |

No `OTEL_*` environment variable applies to a node's trace export. The OpenTelemetry SDK reads
some of them while it builds its own defaults, and the node replaces each of those defaults with a
declared value. So no endpoint, header, compression, timeout, batch, sampler, span limit, resource
attribute or service name variable changes where the node sends its traces, what it sends or
whether it starts. The exporter sends no request metadata and compresses nothing. Spans keep the
OpenTelemetry specification's default limits: 128 attributes, events and links per span, and 128
attributes per event and per link. [Node Trace Export](name-resolution.md#node-trace-export)
describes how the exporter reaches its collector, and
[Metrics And Observability](metrics-and-observability.md#the-nodes-own-traces) what it exports.

### Web Console Pacing

The browser console has no command line of its own, so the node that serves it declares how it
paces itself. These node capabilities form a group of the node's operational claim, beside the
control-plane, session, client-link and trace export groups. `DESCRIBE CLUSTER` shows them on each
node's capability line, and changing one requires restarting that node.

| Option | Default | Meaning |
| --- | --- | --- |
| `--web-console-request-timeout` | 2m | how long a backup download waits for its opening and for each next frame, and a restore for its connection to take a chunk and for its reply once the last chunk was sent |
| `--web-console-connect-timeout` | 3s | how long the console waits for the answer to its credential check after a connection failed, before it keeps the credentials for the next attempt |
| `--web-console-retry-backoff` | 250ms | the first wait before the console connects again to a node that did not answer, and before it repeats a command whose outcome is unknown, or a command or an upload whose leader may not have confirmed its lease; each further wait doubles |
| `--web-console-retry-max-backoff` | 5s, at least each first wait | the longest wait those doubling backoffs and the subscription restoration backoff reach |
| `--web-console-restoration-backoff` | 1s | the first wait before a subscription tab is restored again after a refusal nothing announces the end of, which doubles; and the pause before a download or a restore is streamed again for a cause nothing announces the end of |
| `--web-console-restore-frame-capacity` | 4 frames | restore frames the browser keeps queued on its connection: 1 MiB at the default 4 MiB session frame |

Every wait is a whole number of milliseconds from 1ms through 24 hours, because browser timers
count whole milliseconds. The longest backoff must be at least the retry and restoration backoffs,
and an omitted one follows a longer first wait. The restore queue holds at most 16,383 frames, the
most whose 256 KiB chunks the browser can still count as queued bytes.

The node announces the group when a console WebSocket opens, together with its
`--session-snapshot-interval` and, once the node has applied the cluster's committed parameters,
`COMMAND_RETRY_VALIDITY`. [Client Session Protocol](client-session-protocol.md#session-limits)
describes the announcement and [Web Console](client-tools-web-console.md) how the console follows
it.

## The Node Record

The capacity claim is one of three parts of the record Raft commits for every node run:

- **Capabilities**, the sizing settings above, say what the node can carry. All the RAM of the
  node's server is among them, beside the memory limit the node sizes itself from.
- **Properties** are facts the node detected about itself at startup: what the machine is. No
  option overrides them, and a value the node could not detect is recorded as undetected, with
  its reason.
- **Tags** say what the operator intends the node for. They come only from `--node-tags`.

One announcement commits all three under the claim's incarnation rules: an identical announcement
changes nothing, a newer incarnation replaces the whole record, a different record for an
incarnation that already has one is refused, departure keeps the last record, and `DROP NODE`
removes it. Raft records the revision, its log index, that committed each record. A change that
places a unit on a node or moves one from it depends on the node's record, beside its membership, its
vote, its cordon and the verdict about its run, so a changed record refuses a captured change that
uses the node, and [no other change](consensus-storage-and-replication.md#what-a-change-of-a-domain-depends-on).
A record travels in neither gossip nor the join handshake, and its change publishes
no notice.

### Detected Properties

| Property | What it is | Without a detected value |
| --- | --- | --- |
| `architecture` | The architecture the binary was built for, such as `x86_64` or `aarch64` | Always detected |
| `cpu.model` | The CPU model the operating system reports, read through the maintained `sysinfo` crate | `undetected` with the reason |
| `gpu.count` | The GPUs NVML reports. Nervix loads NVML dynamically from `libnvidia-ml.so.1`; no library or no device is `0` | `0`, with the reason when NVML did not answer |
| `gpu.models` | The model of each GPU, in device order | `none` |
| `gpu.memory` | The memory of the smallest GPU that has memory of its own, in bytes | `none` |
| `gpu.driver` | The driver version NVML reports for the node's GPUs | `none` without a GPU; otherwise `undetected` with the reason |
| `onnx.version` | The version the ONNX Runtime library this process loaded reports | `undetected` with the reason |
| `onnx.providers` | The execution providers that library reports, in its order | `undetected` with the reason |
| `onnx.cuda` | Whether the CUDA execution provider registers in this process: its provider library and the CUDA runtime load | `false` with the reason |
| `cuda.available` | Exactly `gpu.count > 0 AND onnx.cuda` | Never undetected |

CUDA is two facts because a GPU in the chassis says nothing about whether this process's ONNX
Runtime can use it: the GPU and CPU images load different ONNX Runtime libraries. The CPU count and
the memory limit are the node's capabilities, which the record already holds; the properties do
not copy them.

The node detects its properties once, in the [startup preflight](#the-startup-preflight), after
every check that can refuse it: the CPU model, the GPUs and the ONNX Runtime each in their own
probe, side by side, each a plain blocking call that holds no CPU permit, because a probe uses
little CPU and may never return. The three probes are admitted together and handed each to a
thread of its own before any of them begins: a probe stuck inside the dynamic loader holds the
loader's locks, which starting a thread waits for, so a probe that began while another still
waited for its thread could keep the preflight from ever reaching its refusal.
`--node-property-detection-timeout` (`NERVIX_NODE_PROPERTY_DETECTION_TIMEOUT`, a node capability,
`30s` by default) bounds how long the preflight waits for them. A CPU model or GPU probe that
fails, such as one whose library is not installed, records its property as `undetected` with the
reason, and the node starts. A probe that has not answered by the timeout refuses the start: a probe
that never returns is stuck in the operating system, typically opening a library on storage that
stopped answering, and the dynamic loader holds one process-wide lock while it opens a library,
which the rest of the node, and even its ordinary exit, would then wait on forever. A machine that
cannot open a library is not usable, so the node stops at once, as the [startup
preflight](#the-startup-preflight) describes.

ONNX Runtime is part of every Nervix build. The ONNX Runtime probe loads it into the process,
whether or not the node runs an inferencer, and a node whose ONNX Runtime does not load does not
start: the preflight refuses it with the library and the cause, as it refuses any other check. In an
ordinary build the probe takes the path `ORT_DYLIB_PATH` supplies, or asks the dynamic loader for
the platform's default library name. Before opening a library that `ORT_DYLIB_PATH` names as an
absolute path to a regular file, the probe reads the file once from start to end through one bulk
chunk (`--execution-bulk-chunk-bytes`), so the library's own initialization and the first session
find it in the page cache instead of faulting it in one page at a time; the read is advisory, and
the loader still reports every load error. The probe then creates the one ONNX Runtime environment
every inferencer and every model inspection of the process shares, and in it one session of a
single `Identity` operator, built in memory with the options every Nervix session uses and dropped
without running: ONNX Runtime initializes some of its state, such as the registry of its CPU
kernels, when a process first creates a session, so that initialization runs while the node starts
and never in a serving node's first inspection or inference. The probe then reads the version and
the execution providers the library reports, and makes one attempt to register the CUDA execution
provider in a session builder that it then drops; what the registration loaded stays loaded, as it
would for a session. `the startup preflight passed` logs the resolved properties at `info`.

What startup loaded is fixed for the process's run. Nothing the node does afterwards opens a native
library: a statement that binds a model, the model's inspection and validation, every inference
session and its execution, recovery, relocation, rebinding and placement all use the environment and
the outcomes startup recorded. The CUDA execution provider keeps the outcome of that one attempt,
and the GPUs keep the inventory the probe read. A library installed or replaced after the node
started takes effect at its next start, and never in a running graph.

A FIPS image uses the packaged ONNX Runtime at `/usr/local/lib/libonnxruntime.so`. An operator can
leave `ORT_DYLIB_PATH` unset or specify that path. Nervix refuses a different path before opening
the library, and since every node loads ONNX Runtime, the node does not start: the preflight's
refusal names the packaged path. A node loads ONNX Runtime only at startup, so no later step can
open another library.

### Physical Memory

The record also says which memories the server has. Each has one identity and a size, so work on
different devices can be told to use one memory or two:

| Memory | Class | Identity | Size |
| --- | --- | --- | --- |
| The server's RAM | `host` | `host` | All the RAM the operating system reports, whatever limit the node has. Without a figure the memory is listed and its size is not |
| A GPU with memory of its own | `gpu` | The permanent identifier its driver reports: `GPU-` and a UUID | All of that memory |
| One GPU instance of a GPU that NVIDIA's Multi-Instance GPU (MIG) divides | `gpu` | The GPU's identifier and the number of the instance, such as `GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77/gi1` | All the memory of that instance |

A memory counts once, however many devices work in it:

- A GPU without memory of its own, as in a system on a chip, works in the server's RAM. It points to
  `host` and adds no memory.
- Partitions of a divided GPU, each with an identifier of its own (`MIG-` and a UUID), share the
  memory of the GPU instance they belong to.
- Work on a divided GPU runs in its partitions alone, so the memory of the whole GPU is no memory of
  its own. The record still holds its size.

A model name or a place in the driver's list identifies nothing. Two GPUs of one model have two
identities. A GPU keeps its identity when the driver lists the GPUs in another order after a
restart, and in a container that is shown only some of them. A GPU whose identifier the driver does
not report is listed with the reason, and has no identity to be told apart by.

NVML has no query that says a GPU has no memory of its own. For an integrated GPU, NVIDIA documents
that the memory query answers [`NVML_ERROR_NOT_SUPPORTED`](https://docs.nvidia.com/deploy/nvml-api/api/group__nvmlDeviceQueries.html),
and Nervix takes that answer for it. A driver that answered with a size there would have its GPU
listed as one with memory of its own.

Listing a GPU grants nothing: it says neither that a model can run on it nor how much of its memory
is free. `node.gpu.memory` and the other [selector fields](filter-map-functions.md#node-selectors)
read the properties above.

The record holds what a server has, never how much of it is free. That is a reading the node takes
when a command or a scrape asks for it, which names the run that took it and is stored nowhere.
[How Much Room A Server Has](sizing.md#how-much-room-a-server-has) explains it to operators, and
[Node Memory Observation](interconnect.md#node-memory-observation) says how one node asks another.

### Native Libraries

A node loads every native library it uses while it starts, before it opens a store or binds a
listener, and none once it is ready. This is what each image loads, and when:

| When | What loads | Images | When it is missing |
| --- | --- | --- | --- |
| The process starts | The executable's own dependencies: `libc.so.6`, `libm.so.6` and `libgcc_s.so.1` | Every image | The process does not start |
| The ONNX Runtime probe | `/usr/local/lib/libonnxruntime.so`, with the C++ runtime `libstdc++.so.6` and the C runtime libraries it names | Every image | The node refuses to start |
| The GPU probe | The NVIDIA driver's `libnvidia-ml.so.1`, released when the probe ends | Every image; the driver is present only where the container runtime supplies it | The `gpu` properties are undetected |
| The CUDA execution provider's registration | `libonnxruntime_providers_shared.so` and `libonnxruntime_providers_cuda.so`, with cuBLAS (`libcublas.so.13`, `libcublasLt.so.13`), cuRAND (`libcurand.so.10`), the CUDA runtime (`libcudart.so.13`) and the driver's `libcuda.so.1`, which loads the driver's own compiler libraries | CUDA images | `onnx.cuda: false` and `cuda.available: false` |

The CPU images' ONNX Runtime has no CUDA execution provider, so their registration attempt loads
nothing. The CUDA images ship cuDNN, which no node loads: only a session on the CUDA execution
provider would, and every session Nervix creates runs on the CPU execution provider. A FIPS image
loads what its ordinary counterpart loads, since its cryptographic module is linked into the
executable.

Each outcome holds for the process's run. A CUDA image started without a GPU keeps
`cuda.available: false` until it restarts, even when a GPU becomes available meanwhile, and a node
started with a GPU never loads another CUDA library while it serves.

### ONNX Runtime Telemetry

A Nervix server keeps ONNX Runtime's own telemetry off. The official ONNX Runtime builds, which the
images ship and the development setup downloads, send telemetry to Microsoft by default. On Linux
and macOS, the library starts an uploader when the process first loads it. The uploader sends a
report about the machine over HTTPS (its operating system, CPU, memory and a hashed device
identifier) and keeps that identifier and a queue of unsent events under the user's cache
directory. At exit, the library waits for an upload that has not finished, without a limit.

The library's switch for all of it is the environment variable `ORT_DISABLE_TELEMETRY`, which it
reads once, when the process first loads it. Its API switch only mutes some events and leaves the
uploader running. A server sets `ORT_DISABLE_TELEMETRY=1` in its own environment as its first step,
before it starts any thread and before anything can load the library. So the library starts no
uploader, sends nothing and writes nothing under the cache directory, in every image and however
the server is started. The server replaces any value it was started with, and no setting turns the
library's telemetry on.

### Tags

`--node-tags key=value[,key=value...]` (`NERVIX_NODE_TAGS`) gives a node its tags; the option is
repeatable and comma-separated. A key starts with a lower-case letter or a digit and holds only
lower-case letters, digits, `.`, `_` and `-`, up to 63 bytes. A value is 1 to 255 bytes of printable
text without a comma, a control character or a line separator; the first `=` of a tag ends its key,
so a value may hold another. A node carries at most 64 tags, each key once. These bounds are fixed:
they keep the record one Raft command, far below the 1 MiB largest-command floor every node accepts.
The edge validates the tags before any I/O, and a refusal ends the process with status `1`, naming
the tag and the rule it broke, such as `node tag key 'Pool' must start with a lower-case letter or a
digit and hold only lower-case letters, digits, '.', '_' and '-'`.

Tags describe the node alongside its identity, addresses and paths. A node changes its tags by
restarting with other values and announcing a new record. Tag changes follow the rolling-restart
procedure of a capability change.

Use [`SHOW NODES`](placement.md#selecting-nodes) to see the committed tag values and preview a
selector before using those values to choose nodes.

### In `DESCRIBE CLUSTER`

`DESCRIBE CLUSTER` prints each node's committed record after its prerequisites: the revision that
committed it and the incarnation it belongs to, or `record: not announced`, then the server's
[memories](#physical-memory), one line per property, the undetected ones with their reason, and one
`key=value` line per tag in key order, or `tags: none`. A departed node's retained record follows its
committed capacity claim: the capability line and its interconnect, membership, DNS, database and
consensus lines.

```text
  record: revision 41 (incarnation 3)
  physical memory:
    host: 135089483776
    GPU-5d5ba0d6-d33d-2b2c-524d-9e3d8d2b8a77 (NVIDIA L4): 24152899584, room not measured
  properties:
    architecture: x86_64
    cpu.model: AMD EPYC 7763 64-Core Processor
    gpu.count: 1
    gpu.models: NVIDIA L4
    gpu.memory: 24152899584
    gpu.driver: 550.54.15
    onnx.version: 1.30.0
    onnx.providers: CUDAExecutionProvider, CPUExecutionProvider
    onnx.cuda: true
    cuda.available: true
  tags:
    pool=gpu
    zone=eu
```

## Permanent Cluster Identity

The first leader commits a permanent UUID and signing key for the cluster. `DESCRIBE CLUSTER;`
prints their public identity immediately after the leader line:

```text
leader: node-1
cluster uid: 72f3a93e-64f0-40a5-b95d-790c8a738fee
cluster key: <key thumbprint>
cluster created: 2026-11-08T12:00:00Z
```

The key value is its RFC 7638 SHA-256 thumbprint in canonical base64url. Every node reports the same
UUID, key and creation instant after it applies the record. Restart, leadership transfer and
membership changes preserve them. The private key is never included in this description.

`--cluster-id` remains the operator's display name and interconnect/gossip prerequisite, and has 1
to 128 bytes; a node given another one does not start. The indented `cluster identity` prerequisite
names that configured value; the unindented `cluster uid` names the permanent generated identity.
[Backup And Restore](backup-and-restore.md#what-a-restore-recreates) explains why a fresh cluster
restored from an archive keeps its own UUID and key.

## Cluster Licensing

A cluster starts with the embedded free policy, which disables every capability: the catalog's
`licensing.dummy`, `storage.encryption`, its four external key providers
(`storage.encryption.vault`, `storage.encryption.aws_kms`, `storage.encryption.google_kms` and
`storage.encryption.azure_key_vault`), `audit.log` and `audit.log.streaming` are disabled.
Licensing never limits base features: it refuses no node join, domain creation or restore, so a
cluster has only the limits it has without a license.
Free mode contacts no licensing service, including after restart. [Licensing](licensing.md)
describes what a license adds and how to obtain one. [Licensing Architecture](licensing-architecture.md)
explains how the cluster publishes policy, preserves authority through leader changes and
enforces the expiry and restore rules.

```plexus
ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-ABCDEFG2-your-secret';
REFRESH LICENSE;
DESCRIBE LICENSE;
```

`ACTIVATE LICENSE` selects `PERSISTENT` or `EPHEMERAL`. It runs on the leader without a selected
domain and outside domain transactions. Nervix uses the credential for the creation request;
its durable execution retains the verified signed response and the public eight-character key
identifier. Neither the credential nor the command's source enters that effect or its semantic
request digest. If leadership moves or the leader cannot confirm its authority after the cluster
records the command, clients can recover under the same execution reference. Nervix resumes
applying the saved decision or returns the recorded outcome. If the service already processed
creation, Nervix adopts the matching activation through an authenticated refresh.
`REFRESH LICENSE` runs immediately on the leader, outside domain transactions, and completes when
the newer signed decision commits or the service or cluster returns a typed refusal. The leader
sends one licensing request at a time, so a refresh waits for a request in flight, an automatic
refresh that retries an unreachable service included. A release that commits while the refresh
waits ends it with `the cluster no longer holds the activation this refresh was for`. When
leadership moves, or the leader cannot confirm its authority to write, before the decision or its
trust documents commit, the refresh decided nothing and is not failed: the node answers that it
cannot act as the leader, and the client repeats the statement there or on the new leader. The
repeat asks the licensing service again. The service may have issued a decision the cluster never
stored; the repeat reports the decision the cluster holds, and the next one the service issues
supersedes both.

A node that has just become the leader may not have applied yet what its predecessors committed.
Before a licensing operation reads the state it decides from, the leader applies all of it. A
statement its client repeats there, or a pending one the leader resumes, therefore finds what it
already changed and completes once, and an automatic refresh asks for nothing its predecessor
already stored. The wait is normally a few milliseconds and has no limit of its own. It ends once
the leader caught up, once it no longer leads, and when the node stops. A leader that stops leading
first answers that it cannot act as the leader. A client that cancels the statement or disconnects
does not end the wait, as it does not end a request to the licensing service.

```plexus
ROTATE LICENSE CLUSTER KEY;
RELEASE LICENSE;
```

`ROTATE LICENSE CLUSTER KEY` preserves the cluster UUID, activation, ephemeral expiry and every
signed deadline. In activated mode the pending key and exact signed request commit before sending;
the current key authorizes the request and the pending key proves possession. Only the verified
rotation completion installs both the next generation and its decision. A lost response replays
the retained request identity and bytes, including across leadership changes, and a definitive
service refusal abandons the pending key. Free and released clusters rotate locally without
service access or service-issued trust documents. If leadership moves or the leader cannot confirm
its authority while it writes a step of the rotation, the command stays pending under its execution
reference and the rotation resumes from the step it committed, with the same request identity and
one outcome.

`RELEASE LICENSE` commits the free target policy before contacting the service. It returns after
that local commit and waits for no other licensing request, not even an automatic refresh that
retries an unreachable service; `DESCRIBE LICENSE` reports `mode: released`, `policy: releasing`
and `release: awaiting_confirmation` while the leader retries notification. A refresh of
the released activation ends when the release commits, and its answer, should one arrive after
the commit, applies nothing. Only a key rotation still pending is finished with the service first,
so a release waits for that rotation. If leadership moves or the leader cannot confirm its authority
before the release commits, the command stays pending under its execution reference and commits
once; a confirmation the leader could not record is asked for again under the same request
identity. Existing grants retain their deadlines, reported as the typed `grants_until` timestamp.
Confirmation does not restart or extend them. Once confirmation arrives and no grant remains, the
mode becomes free. An expired ephemeral activation refuses release with `Expired`. Activation in
released mode first finishes any outstanding notification, then creates a new activation with a new
lifetime.
Local rotations remain available during a service outage; the pending release keeps its original
signing capability until confirmation, even after several rotations and restart.

An administrator transfers an activation through the licensing service. The former cluster's
next refresh reports `transferred` and targets the free policy; a rebuilt cluster activates with
its own permanent identity and consumes the freed activation slot.

The service is the compiled deployment `https://licensing.nervix.io`. Plexus and node options
supply no alternative address or trust anchors. HTTPS uses the node resolver and outward TLS
policy, HTTP/1.1 or HTTP/2, no redirects and no environment proxy. Activation verifies the
service's signed documents against the production trust bundle the build embeds. The
[shared protocol](licensing-protocol.md#trust-and-provisioning) owns provisioning and verification.

The leader signs challenge-bound requests with the cluster key. Lost responses retry the same
request identity and bytes while its challenge remains valid; a fresh challenge retains that
identity. Losing leadership cancels the request. The following positive Duration parameters are
seeded at bootstrap and changed with `ALTER CLUSTER SET`:

| Parameter | Default | Meaning |
| --- | --- | --- |
| `LICENSING_REQUEST_TIMEOUT` | `30s` | One service request, including resolution, TLS and response body. Also the initial service retry backoff and the spacing between automatic attempts. |
| `LICENSING_RETRY_BACKOFF_MAX` | `10m` | Exponential retry ceiling; full jitter starts at the request budget |
| `LICENSING_STREAM_IDLE_TIMEOUT` | `90s` | Licensing stream idle budget |

Each has its corresponding `--licensing-...` bootstrap flag and `NERVIX_LICENSING_...` environment
variable. Validated durations retain nanosecond precision across the complete declared range in
compact inline storage, preserving the Raft command footprint without additional allocations.

Committing a licensing deadline and applying a licensing stop use changes in cluster state to
retry. [Licensing Architecture](licensing-architecture.md#consensus-and-licensing-time) describes
what wakes these operations.

Only a committed, verified decision grants licensed usage. The coordinator verifies receipt,
each replica verifies apply, and recovery and snapshot installation rebuild verification from
original signed bytes and the independent activation binding. A semantically invalid document
loads as `degraded`, reports `decision_unverifiable`, grants the free policy and prompts refresh.
Structural record corruption refuses startup. Revoking a working key prevents new decisions;
a previously committed decision remains verified with its signing-key-revoked observation and
prompts an immediate refresh. Root-authenticated trust documents commit independently of an
unacceptable new decision. A supplied root succession authorizes later epochs; an epoch without
that chain is refused without replacing the committed decision.

Licensing time is committed and monotone. The leader proposes physical observations at deadline
crossings independently of its refresh attempt. The derived refresh state, which
`DESCRIBE LICENSE` reports as its `policy`, is `licensed_fresh`, `licensed_due` or
`licensed_overdue`; a bounded `valid_until` crossing becomes `lapsed`, a freeze.
An outage moves no signed deadline, and restart resets none. Freeze keeps existing work running and
keeps each capability permitted only for its existing uses; it limits no base feature, so it
refuses no domain or member. No current capability tracks its uses, so today a freeze refuses
nothing. Existing domain lifecycle commands and backups remain available. A later verified decision
can clear the lapse.

The licensed leader holds one authenticated outbound event stream. Each connection obtains a
fresh challenge and single-use signed stream ticket; credentials stay out of the URL. The initial
`sync` compares notification, decision, conditions and trust revisions. A gap or a new `decision`
or `trust` hint schedules a coalesced refresh through the ordinary verification and Raft path;
duplicate and stale notification identifiers do not schedule another refresh. Hints grant no
permission. An in-flight refresh can satisfy a sync's reported revisions before another request
starts. A response the cluster refuses satisfies nothing: a sync that reports a newer decision
than the committed one still schedules a refresh, and the cluster commits the service's next
verified decision, never the refused copy.
Notification gaps and later changes still reconcile, and explicit refresh commands still run.
Reconnects retain `Last-Event-ID` within the current activation and leader tenure;
a new leader reconciles from its committed revisions. Leadership loss, shutdown or a changed
activation/key binding ends the exact stream before its replacement starts.

Stream setup shares the request timeout, resolver and TLS policy above. The idle timeout applies
to incoming bytes, including keep-alive comments. Parsing uses the maintained SSE parser with a
management-event-sized input envelope per parser lifetime; exhausting it renews the connection
with its cursor and reconciliation, so incomplete input cannot accumulate without a bound.
Reconnects use the declared exponential backoff with full jitter. Polling at `refresh_after` and
committed deadline crossings run independently of stream setup, reads and reconnect sleeps.
A blocked or unavailable stream therefore changes notification latency, never signed permission
or the polling schedule. Stream state and its cursor are process-local and never persisted.

An ephemeral activation ends at its `ephemeral_expires_at`, fixed when the service created it:
refreshes, restarts and leader changes keep it, and it never moves later. When committed licensing
time reaches it, the stop gate closes. The gate is derived from the committed activation binding and
licensing time, never stored as a flag, and does not depend on the decision's verification, so an
edited or unverifiable document cannot lift it. A persistent activation never closes it.

While the gate is closed:

- `DESCRIBE LICENSE` reports `policy: stopped`, `processing: stopped` and
  `processing stop reason: ephemeral_expired`; the instant is the activation's
  `ephemeral_expires_at`.
- The cluster never falls back to the free policy. Licensing refuses no domain creation, restore or
  node join; a domain created while the gate is closed stays stopped.
- The leader stops every running domain through the ordinary graceful stop, which preserves its
  persisted runtime state: intake ends at once and the work in motion finishes. The licensing
  stop's request is forced a fixed 60 seconds after the expiry in committed licensing time
  (`LICENSING_STOP_ENFORCE_AFTER`, a fixed constant), whatever holds the domain then, and no
  `CANCEL` withdraws it; an operator's `STOP ENFORCE AFTER` that comes due earlier ends it earlier.
  `DESCRIBE DOMAIN` then reports `stopped by licensing: ephemeral activation expired at <instant>`
  with how the stop ended and what it cut until the domain's next `START`. An `ALTER` or a backup
  that holds a domain paused when the gate closes still completes, and its pause ends in the
  licensing stop's request instead of a resume. A domain another operation holds begins its
  licensing stop once that operation releases it, still forced at the same instant.
- `START` and `RESTORE ... RESUME` are refused with `licensing stopped processing`, and consensus
  checks the gate again in the write that starts a domain. Consensus refuses every other change
  that would make a domain run: resuming a paused domain and writing a domain record that runs. A restore whose gate closed
  while it applied leaves its domains stopped with the licensing cause, and its report shows them
  stopped by licensing.
- Sessions, `DESCRIBE`, `SHOW`, `BACKUP`, `ALTER`, `UPLOAD RESOURCE`, `CREATE USER` and the
  licensing statements stay available.

Every node announces the closing to its sessions with an Error notice and the lifting with an Info
notice. Only a new activation lifts the gate: `ACTIVATE LICENSE` is accepted again once the
ephemeral activation expired, because the service released its capacity at that instant. Domains
stay stopped until an operator starts them.

Every node answers `DESCRIBE LICENSE` without selecting a domain or redirecting to the leader.
It reports the mode, policy, public identity, committed time, processing state and capabilities. An activation adds its binding, public credential identifier, decision and conditions
revisions, verification, signed deadlines, license facts and the service's connectivity.

Each fact is one typed column of the `summary` section's one row: identifiers as strings, versions,
revisions and counts as unsigned integers, times as datetimes, flags as booleans and every state
under its declared name. No cell packs several facts or holds JSON; the text and JSON renderings
are projections of these columns. A fact the cluster's mode or state does not have is a column the
row leaves out, and a fact that can lack a value is a column whose cell is null, which the text
renders as `none`.

| Column | Type | Reported |
| --- | --- | --- |
| `mode` | string | Always: `free`, `activated` or `released` |
| `transitions_active` | u64 | Always: committed transitions whose grant is still active |
| `policy` | string | Always: `free`, `licensed_fresh`, `licensed_due`, `licensed_overdue`, `lapsed`, `stopped`, `degraded` or `releasing`, the names the licensing metrics use |
| `cluster_uid`, `cluster_key` | string | Always: the permanent identity and the current key's identifier |
| `cluster_key_generation` | u64 | Always |
| `licensing_time` | datetime | Always: committed licensing time |
| `processing` | string | Always: `running` or `stopped` |
| `processing_stop_reason` | string | While processing is stopped: `ephemeral_expired` |
| `conditions_not_understood` | u64 | Always |
| `release` | string | Released: `awaiting_confirmation` or `confirmed` |
| `released_at` | datetime | Released |
| `grants_until` | datetime | Released, while a grant remains |
| `service` | string | With an activation: the licensing service's URL |
| `activation_id` | string | With an activation |
| `activation_kind` | string | With an activation: `persistent` or `ephemeral` |
| `activation_created_at` | datetime | With an activation |
| `ephemeral_expires_at` | datetime | With an ephemeral activation |
| `license_key` | string | With an activation: the public credential identifier |
| `verification` | string | With an activation: `verified` or `unverifiable` |
| `signing_key_revoked` | bool | With a verified decision |
| `status` | string | With a verified decision: the decision's status, such as `active` or `expired` |
| `license_id`, `organization_id`, `plan_code` | string | With a verified decision |
| `plan_version` | u64 | With a verified decision |
| `term_starts_at`, `term_ends_at` | datetime | With a verified decision: the license term |
| `refresh_after`, `overdue_at` | datetime | With a verified decision |
| `valid_until` | datetime, null when unbounded | With a verified decision |
| `warning` | string | With an unverifiable decision: `decision_unverifiable` |
| `rejection` | string | With a rejected decision: the rejection's rendered cause chain, the one free-text cell |
| `decision_revision`, `conditions_revision` | u64 | With an activation |
| `issued_at`, `received_at` | datetime | With an activation: the decision's independent issue and receipt times |
| `connectivity` | string | With an activation: `unknown`, `reachable`, `unreachable` or `refusing` |
| `connectivity_since` | datetime | While unreachable or refusing |
| `connectivity_failure` | string | While unreachable: `transport` or `timeout` |
| `connectivity_refusal` | string | While refusing: the service's problem code |
| `last_success_at`, `last_failure_at` | datetime, null when none was observed | With an activation |
| `connectivity_reported_by` | string | On a follower: the leader whose observation it shows |

A capability is a feature a license switches on. The typed `capabilities` section lists every
catalog capability with its `state`, `enabled`, `disabled` or `permitted`, and the text form prints
one line per capability, such as `capability licensing.dummy: enabled`. A capability is `permitted`
while a committed transition keeps it after its removal. Its `permitted_until` is when that grace
ends, null in the other states, and the text form prints
`capability storage.encryption: permitted until <deadline>`. This state is the verdict
`LicensingPolicy::capability` publishes on every node, the one a capability's owner reads without
parsing a signed document or asking the service. A capability the license's decision does not list
is disabled, so a cluster keeps working with a licensing service that does not know the capability
yet. A capability the cluster does not know is left out of the section and counts under
`conditions not understood`. `licensing.dummy` changes nothing in Nervix: the free policy disables
it, and a license whose plan enables it shows that a verified decision reached the cluster.
`storage.encryption` permits Nervix to protect the state it stores, though no storage feature
reads it yet; the free policy disables it. Each of its four external key provider add-ons,
`storage.encryption.vault`, `storage.encryption.aws_kms`, `storage.encryption.google_kms` and
`storage.encryption.azure_key_vault`, has a row of its own, granted, removed and kept under a grace
independently of the others. A use of storage encryption with an external provider needs
`storage.encryption` and that provider's add-on: `LicensingPolicy::storage_encryption` judges a
read by the provider that protected the state, a write by the provider selected now, and both also
by the provider of the metadata secret, all from one published cut. The use is disabled when one of
them is, permitted until the earliest grace deadline among them when one is permitted only under a
grace, and enabled otherwise; a provider named twice counts once, and the node's local keys need no
add-on. `audit.log` and `audit.log.streaming` likewise each have a row of their own, granted,
removed and kept under a grace independently: `LicensingPolicy::audit_log` judges collection and
direct administrative reads of retained history by `audit.log` alone, and external delivery by both
`audit.log` and `audit.log.streaming` from one published cut, ending at the earliest effective
grace deadline and authorizing no export from `audit.log.streaming` alone. A follower marks the leader's incarnation- and tenure-bound connectivity observation as
reported. Connectivity distinguishes reachable service,
transport outage and non-retryable service refusal, retaining each outage or refusal's start and
typed cause. Connectivity grants nothing; a failed request renews no deadline.
A degraded inspection also reports its decision-verification rejection.
The command carries the same observation in a typed cluster-license state-inspection envelope
with one unit and shared Row sections, so applications need not parse display text.

A signed decision that removes `storage.encryption`, one of its external key providers, `audit.log`
or `audit.log.streaming` while the conditions in force enable it starts a committed grace period at
receipt: the capability stays `permitted` until the start plus the signed
`transition.capability_removal_grace`, and is disabled from that deadline on; a grace of zero
disables it at once. Capabilities one decision removes
together share one transition and one deadline; a later decision that removes another capability
starts a transition of its own and moves no running deadline. A decision that takes a capability
away again while it is still under grace starts no second grace. Removing `licensing.dummy`, which nothing uses, takes effect at once. A signed
reduction of a cluster quota below existing usage starts a committed grace period at receipt the
same way, with `transition.quota_reduction_grace`. The current catalog declares no cluster quota, so
no quota grace starts until a capability's own limit brings one; licensing never limits nodes or
domains. The target quota governs new usage immediately. During grace, a replacement may restore
usage up to the allowance held when the reduction arrived; it cannot expand that allowance. Refresh,
restart and leader transfer preserve the transition's identity, start and deadline. The next refresh
reports the committed transition, and a service-signed acknowledgement replaces its copy. Only that
acknowledgement or a signed administrator extension can move a deadline later. Before
acknowledgement, the signed offline deadline also bounds the temporary permission. A lost or late
notification and an unreachable service take no permission away: a removal applies when its
decision commits, and its grace starts then.
The typed `transitions` section has one row per condition a committed transition affects: its
`transition_id` and `condition`, its `started_at`, signed `deadline` and `effective_until`, the
condition before and after as `previous_kind` and `target_kind`, and `acknowledged`, a boolean. For a
quota they are `bounded` or `unlimited`, with `previous_value` and `target_value` (null for an
unlimited quota) and its `usage_at_start`. For a removed capability they are `enabled` and
`disabled`, and `previous_value`, `target_value` and `usage_at_start` are null. `issued_at` and
`received_at` are independent typed decision timestamps; `transitions_active` counts committed
grants that remain active.

An improvement applies immediately and ends grants it makes unnecessary, and a decision that enables
a capability again ends its grace. At a term-end tick or release, Nervix targets the embedded free
policy and assesses any reduction or removal using the signed grace in force. A new activation,
after a release or in place of an expired ephemeral one, starts from the free policy: its first
decision removes nothing an earlier activation granted, and the earlier activation's grants end with
it. Expired ephemeral
activations retain their firm stop and receive no grace: once the stop gate closes, every capability
is disabled, a grace included. Licensing itself drops no domain, removes no member and tears down no
existing work.
[Licensing Metrics](metrics-and-observability.md#licensing-metrics) owns the licensing series and
[notices](client-session-protocol.md#what-a-session-is-told) describe asynchronous warnings.

## The Prerequisite List Is Closed

The prerequisites are cluster identity; the trust root; the node-to-node wire contract; the
command and management-event size floors needed to join consensus; the durability promise of the
Raft log; the Raft heartbeat, from which the election timeouts derive; the gossip interval, from
which failure detection derives; and the physical clock skew a node tolerates. One record holds
them all, and each has one source:

| Prerequisite | Source | Default | Two nodes run together when the values are |
| --- | --- | --- | --- |
| Cluster identity | `--cluster-id`, 1 to 128 bytes, which the node's certificate must also name | `default` | equal |
| Trust root | Detected: a SHA-256 fingerprint over the SHA-256 digests of the trust anchors in `--interconnect-tls-ca`, sorted and without repeats, so the order of the file does not change it | none | equal |
| Wire contract | Fixed by the build: the fingerprint of the one node-to-node contract it speaks | none | equal |
| Largest command, largest management event | Detected: the executor's operation limits | 1 MiB, 68 KiB | equal |
| Durability promise | Fixed by the build: every Raft log append is synchronized, data and metadata, before the node acknowledges it, written `fsync every append` | none | equal |
| Raft heartbeat | `--raft-heartbeat-interval` | `250ms` | within a factor of two |
| Gossip interval | `--gossip-interval` | `500ms` | within a factor of two |
| Clock-skew tolerance | `--clock-skew-tolerance` | `500ms` | within a factor of two |

Two timings are within a factor of two when they are equal or the larger is below twice the
smaller: a node with a `250ms` heartbeat runs beside one with `400ms`, not beside one with
`500ms`. One rolling change may therefore move a timing by less than a factor of two, and a larger
move takes more than one roll. The factor is a fixed contract rather than a setting, because the
Raft timings rely on it. A node does not configure its election timeouts: a follower stands for
election after a randomized timeout between six and twelve of its own heartbeat intervals, 1.5 to 3
seconds by default. A compatible leader's heartbeat is shorter than twice the follower's, so the
slowest heartbeat a compatible leader sends stays within a third of the follower's minimum
election timeout. Gossip derives its failure detector the same way: beside the intervals it measured
between a peer's heartbeats it counts five assumed ones of ten gossip intervals, and it takes no gap
longer than twenty gossip intervals as one, 5 and 10 seconds by default. The detector's other values
are fixed ([How Gossip Judges A Peer](interconnect.md#how-gossip-judges-a-peer)): how many of its
usual intervals a peer may be silent, how many intervals its usual one is learned from, and how long
a dead run stays. A stopping node keeps gossiping until two gossip intervals, 1 second by default,
have passed since it advertised that it is terminating, so its peers hear the advertisement before
it leaves ([Terminal Teardown](shutdown.md#terminal-teardown)).

The maximum Raft election timeout also bounds the leader lease and a heartbeat's response wait.
The interval still schedules heartbeats; an answer later than one interval but inside the lease
can renew it using that request's sending time. This adds no node setting or separate timing
prerequisite.

A proposed new prerequisite first has to establish why a committed cluster parameter applied by
rebuilding its owner cannot express it.

## Data-Plane Runtime Policy And Capacity

Nervix commits domain teardown, entity-gate and remote acknowledgement timing as cluster
parameters. Server options with the same hyphenated names seed the first bootstrap only; use
`ALTER CLUSTER SET` to change a running cluster. `DESCRIBE CLUSTER` distinguishes committed
policy from the policy each node has installed.

| Plexus parameter | Default | Meaning |
| --- | --- | --- |
| `DOMAIN_DRAIN_TIMEOUT` | 30s | Budget for draining a domain's admitted work |
| `ENTITY_GATE_DEADLINE` | 30s | Budget for a coordinated entity gate |
| `REMOTE_ACK_ALIVE_INTERVAL` | 100ms | Report cadence of a retained remote delivery and of held local work; paces a relay delivery's retries |
| `REMOTE_ACK_SWEEP_INTERVAL` | 1s | How often a sender applies membership and the admission bound to the remote deliveries and acknowledgements it waits for |
| `REMOTE_RELAY_TOTAL_TIMEOUT` | 5m | Total remote admission budget: the ceiling of one delivery, and of the time the rest of a batch [in parts](interconnect.md#held-deliveries) waits without an answer to any row before it |

Every duration is positive and no longer than `u32::MAX` seconds. The sweep divides the total
admission budget exactly, including its nanoseconds; an assignment that breaks that is refused with
`remote-ack-sweep-interval must divide remote-relay-total-timeout exactly`. Change related values in
one statement; an invalid combination publishes nothing. None of the three is a liveness timer: a
remote delivery and an acknowledgement wait for their receiver for as long as membership and the
transport keep its run, as [Liveness And Deadlines](interconnect.md#liveness-and-deadlines)
states. A relay delivery's retries are paced from the alive interval, starting at a quarter of it
and doubling up to twenty-five of it, 25 milliseconds up to 2.5 seconds at the default; these are
derivations without flags of their own. The alive interval paces no resend of a report, an outcome
or an acknowledgement another node needs: such an envelope goes again once a connection to its node
returns, or after the interconnect's retry back-off while the connection that carried its failure
stays, as [Sending A Request Again](interconnect.md#sending-a-request-again) describes.

Both domain drain and gate budgets must independently fit every admitted node's shutdown timeout. Parameter transitions capture those capacity claims in their commit fence;
a concurrently changed claim requires revalidation. A node joining or restarting with insufficient
local budgets refuses the selected committed policy before readiness. Departed membership retains
its claim until `DROP NODE`, so increasing lifecycle policy may require updating that node or
removing its membership first.

Each remote delivery captures the complete timing group once. Its receiver reports and its sender
sweeps with that group for the delivery's lifetime. Live changes govern new deliveries; they do
not shorten an earlier delivery's admission bound. A late sweep counts once and skips missed
ticks. Each retained relay attempt and correlation keeps twice the admission budget of its delivery,
and a channel watermark twice the longest budget among the deliveries it recorded; a sender rotates
its channel before that channel's watermark can expire.

Held local work reports the acknowledgements it holds alive at the same committed alive interval: a
delivery waiting for admission, a processor's evaluation, checkpoint or inference, an ingestor's
group, an emitter's buffered, staged or retried work and a message-error route's buffered errors.
Each keepalive reads the interval once its work waits and keeps it until that work ends, and an
emitter's or message-error route's recurring beat reads it again for each beat it arms after the
previous one fired, so a change reaches a running owner at its next keepalive or beat with no
rebuild.
[Data-Plane Concurrency](data-plane-concurrency.md) owns how each owner keeps the installed timing.

The following are node capabilities, resolved through `RuntimeSettings` and announced with the
node's immutable incarnation-bound claim. Restart to change them. Each has its `NERVIX_`
environment variable, formed by uppercasing the option and replacing hyphens with underscores.
`DESCRIBE CLUSTER` prints the resolved values.

| Server option | Default | Meaning |
| --- | --- | --- |
| `--runtime-delivery-capacity` | 8192 | How many deliveries to other nodes can wait at once for the answers to their rows, and as many again for their receiver's decision; further ones wait their turn |
| `--runtime-ingest-group-max-rows` | 1024 | Decoded rows that close an ingest group |
| `--runtime-ingest-group-idle-flush` | 5ms | Idle deadline of a partial ingest group |
| `--runtime-unacknowledged-poll-batch` | 1 | Messages requested per unacknowledged broker poll |
| `--connector-reconnect-initial-delay` | 250ms | First wait of host-owned retry: of an ingestor whose mode declares no `RETRY POLICY`, on its [retry cadence](ingestors.md#retry-cadence) |
| `--connector-reconnect-max-delay` | 30s | Longest wait of host-owned retry, at least the first |
| `--runtime-branch-expiration-scan` | 30s | Cadence of branch lifetime expiration scans |
| `--runtime-state-publication-interval` | 1s | How often a changed runtime state's newest version reaches its replicas: the most often a branch publishes its state, a processor or parametrizer partition offers the lifecycle that names its new branches and a node's metric totals are offered. With replicas, a [partition change waits for such offers](data-plane-concurrency.md#confirming-a-forget), so a longer interval keeps it open for longer. The rows of a materialized relay and the positions of a Kafka ingestor [have a pace of their own](shutdown.md#how-copies-reach-the-replicas) |
| `--runtime-stop-report-after` | 2s | How long a stop waits for a part of the graph before it reports, once, that the part is still finishing its work; it never ends the stop |
| `--state-replica-catch-up-concurrency` | 16 | Checkpoint fetches admitted in one catch-up round |
| `--state-replica-catch-up-pages-per-pass` | 64 | Catalog pages visited in one catch-up round; a catalog with more of them takes further rounds, one right after the other |
| `--state-replica-retained-catalog-removals` | 1024 | Catalog removals retained for incremental replication |
| `--runtime-snapshot-staging-bytes` | smaller of 128GiB and temporary volume capacity | Size of the node's [staging area](backup-and-restore.md#staging-room), which the temporary files of backups, restores and copied state share. An operation that needs room waits for it, and only one that needs more than the whole area is refused |
| `--runtime-event-capacity` | 256 | Runtime events retained for a lagging observer |
| `--runtime-wasm-recovery-capacity` | 32 | Guest-state recovery requests awaiting a decision |
| `--runtime-immediate-flush-minimum` | 100us | Minimum timer interval for immediate branch flushes |
| `--runtime-wasm-epoch-tick-interval` | 1ms | WASM epoch preemption quantum |
| `--runtime-wasm-epoch-deadline-ticks` | 1 | WASM epoch ticks before an asynchronous yield |
| `--runtime-wasm-guest-buffer-bytes` | 64MiB | Maximum guest invocation buffer |
| `--runtime-wasm-optimize` | true | Enable WASM compilation optimisation |

Each recheck, retry delay and interval is positive and at most `u32::MAX` seconds. The relay hold
checks at the earlier of its next recheck and the delivery's admission deadline. A checkpoint offer
is sent once to each replica that takes offers. The publication interval is a declared pacing: after
a change, a branch's next publication, an entity's next offer of its changed branches, a processor's
or parametrizer partition's next offer of the lifecycle that names its new branches and the next
offer of a node's changed metric totals follow no sooner than one interval after the previous one,
and a state that is not changing holds no timer. What a `SYNC` asks for is published and offered at
once, whatever the interval. A message that `REQUIRED WAIT` holds is released when the row it waits
for arrives, and a branch restore or a partition claim step that failed waits for what ends its
failure; none of them takes a cadence from the node's settings
([Materialized relay entries](data-plane-concurrency.md#materialized-relay-entries)).

Counts are positive and fit the unsigned 32-bit collection bound. Byte capacities are positive
and fit signed 64-bit accounting. Reconnect initial delay cannot exceed its maximum. A snapshot
that a node reads from another one through its staging area is refused at once when it is larger than
the whole area, since it could never be staged. A node's own saves never depend on that area, and
neither do the copies it keeps as a replica, except those of Kafka positions.
The snapshot staging quota must fit the volume holding the temporary directory, independently of
the restore-staging quota on the database volume.
Group size controls decoded grouping; sequential broker intake still requests exactly one message.
A connector's declared intake capacity also applies when it is smaller than the configured group.
Kafka partition watching follows `--control-plane-kafka-partition-watch-interval`, among the
[control-plane capabilities](#control-plane-and-session-capabilities).

Materialized row-view metadata derives its ceiling from Data at both capture and restore. Capture
metadata uses Quiesce admission, and reopened metadata uses State Read. Provision room for the
metadata reservation and one streaming working set. Streaming snapshot and transfer chunks use
the executor's `bulk_chunk_bytes`.
Catalog pages derive their entry and variable-key byte allowance from the replication frame limit;
they preserve ordered cursor progress without materializing the entire catalog. No task has a stop
limit of its own: a graceful stop waits for each task it ends until the task has finished the work
in its hands, and an enforced stop ends it at once, so only the whole operation has a time limit
([Shutdown And Recovery](./shutdown.md#terminal-teardown)). `--runtime-stop-report-after` decides
only when a stop still waiting for a task reports it at `warn`, once. A task whose ownership is
frozen for a handoff waits for the freeze's own change notification rather than polling it.
Internal drain and replication rechecks derive from their owning deadline or replication cadence,
with a one-nanosecond floor. Every ONNX session, a branch's and a binding inspection's alike, uses one
intra-operation and one inter-operation thread because the executor already owns the parallel
admission of model runs, and ONNX Runtime's full graph optimization level, the library's own
default, declared so that an upgrade cannot change it. Whether a session keeps a memory arena and
memory patterns is not a node setting: each inferencer states it in Plexus with `WORKING MEMORY`
(see [Working memory](processors.md#working-memory)), and a binding inspection, which never runs
the model, keeps neither. State admission spins
only when the data-path semaphore has more than one permit; its bounded spin is followed by the
selected thread yield.

Framing, packed identity bits, sequential single-slot handoffs, accounting granules and persisted
segment sizes remain fixed contracts, with their owning code and format chapters declaring why.
A sleep-forever sentinel is not a maintenance cadence. No setting bounds the size of a state
checkpoint copy: a copy travels between nodes in `bulk_chunk_bytes` chunks, which each side reads
from or writes to its state store one at a time, and only a node that decodes a copy reserves its
exact size, once, from its Data limit (see [Cluster
Interconnect](interconnect.md#membership-consensus-and-bulk-transfer)).

## The Startup Preflight

Before it binds a listener or opens a store, a node checks the environment it is about to run in.
It refuses to start at the first check that fails, exiting with status `1` and
`the startup preflight refused this node` above the cause:

1. A FIPS server verifies its AWS-LC module: AWS-LC's runtime check reports approved mode, the
   module's integrity test and self-tests pass, and the module reports the version string the FIPS
   module manifest pins ([Cryptography](cryptography.md#the-boundary)). An ordinary server has no
   such check and reads its module's mode and version for the log.
2. It validates explicit execution and receive bounds before detection. The native process resolves
   CPU capacity once before constructing its runtime; in-process starts resolve it during preflight.
3. It resolves its memory limit: `--node-memory-limit` when given, otherwise the smallest memory limit
   of its control group and the groups above it, in the unified hierarchy or the version 1 memory
   hierarchy, or its physical memory when no group limit is smaller. A node whose memory neither
   names refuses to start and names `node-memory-limit`. A group whose limit cannot be read has no
   part in the detected limit: the node starts, and `a control-group memory limit around this node
   could not be read, so the detected memory limit may exceed what the node can use` says so at
   `warn`, with the limit it detected and the reason. It derives the execution settings, Data
   and the four extras included, omitted receive limits and memory-pressure watermarks from these
   capacities, and checks the listener body limits against Data, the runtime threads against the
   CPU claim, the consensus append window against the largest replication batch, and its relay
   encoded limit and then its relay batch bound against the smallest relay bound that carries one
   frame of a forwarded producer or consumer. Data, the four extras and the configured node and
   consensus database caches must fit its memory. The memory pools that remain until their removal
   keep their own budgets and are not counted, and the databases' memtables are not part of this
   total. A failed CPU detector leaves the CPU count unknown and uses the declared
   capacity-independent defaults.
4. It creates its database directory and its temporary directory when they are absent, proves each
   writable with a probe file it removes again, and measures the total size of the volume each
   lives on.
5. It resolves its restore-staging quota against the total size of the volume that holds the
   database directory: `--restore-staging-max-bytes` when given, otherwise the smaller of 128 GiB
   and that size, and requires the quota to fit that size. The snapshot staging quota fits the
   measured temporary volume. Omitted snapshot staging is the smaller of 128 GiB and that
   volume's capacity. Each quota is compared with the size on its own,
   and nothing the volume already holds is subtracted. Explicit values are refused when they do not
   fit, never reduced. The immutable node claim and runtime use these same resolved values.
6. It loads its name resolver, as [Name Resolution](name-resolution.md#resolver-lifetime)
   describes.
7. Once every check passed, it detects its [properties](#detected-properties) and loads ONNX
   Runtime, waiting at most its `--node-property-detection-timeout`. A CPU model or GPU probe that
   fails leaves its property undetected; ONNX Runtime that does not load refuses the start, and so
   does a probe that has not answered by then.

Each refusal names the setting or directory it judged, with the values involved:

| Check | Refusal |
| --- | --- |
| AWS-LC module, in a FIPS server | `the AWS-LC module of this FIPS server failed its start-up verification`, above `the linked AWS-LC module does not run in approved mode`, `the linked AWS-LC module failed its integrity test`, `the linked AWS-LC module failed a self-test` or `the linked AWS-LC module reports version "…", not "AWS-LC FIPS 4.2.0"` |
| Memory | `the node's memory is unknown: the platform reports none, so node-memory-limit must name it`, or `node-memory-limit (200MiB) cannot hold Data, the four extras and the database caches, 204MiB` |
| Memory watermark | `memory-high-watermark (4GiB) exceeds node-memory-limit (3GiB)` |
| Client link frames | `interconnect-relay-batch-bytes (143B) cannot carry one client link frame; the smallest value that does is 144B`, or the same naming `execution-relay-encoded-bytes`, above `the relay bounds cannot carry the frames of a forwarded producer or consumer` |
| Directories | `the database directory <path> cannot be created`, `the temporary directory <path> is not writable` |
| Volumes | `the capacity of the volume holding the database directory <path> cannot be read` |
| Quotas | `restore-staging-max-bytes (128GiB) exceeds the 64GiB capacity of the volume holding the database directory <path>`, for a quota the operator gave, or `resource-max-extracted-bytes (16GiB) exceeds the 5GiB capacity of the volume holding the database directory <path>` |
| Resolver | `failed to load the name resolver configuration`, above the cause that resolver loading reports |
| ONNX Runtime | `this node cannot start without ONNX Runtime, which every node loads before it serves`, above `ONNX Runtime did not load` and the cause: `could not load the ONNX Runtime library /opt/ort/libonnxruntime.so`, above the loader's own error, `the ONNX Runtime environment was not created`, `ONNX Runtime did not create a session in its environment`, or, in a FIPS image, `the FIPS image refuses to load an unqualified ONNX Runtime library. Use the packaged library at /usr/local/lib/libonnxruntime.so` |
| Property detection | `node property detection did not finish within node-property-detection-timeout (30s)`, above `the ONNX Runtime probe did not answer`, naming every probe that had not answered (`the CPU model, GPU and ONNX Runtime probes did not answer`) |

A probe that has not answered may hold the dynamic loader's process-wide lock forever, and the
ordinary exit runs library destructors under that lock, so this one refusal ends the process at
once: the refusal goes straight to the process's error output, and the process exits with status
`1` without running its exit handlers, as [Process Exit](./shutdown.md#process-exit) describes.
Nothing is lost, since the node has opened no store and bound no listener yet. Raise
`--node-property-detection-timeout` only for a host whose probes are slow but answer, such as a GPU
host whose CUDA libraries load slowly.

Only the restore-staging quota, a node capability, follows the volume. The resource quotas are
cluster parameters with fixed defaults, 4 GiB and 16 GiB, and the database volume must hold each of
them too. The node judges them once it knows the policy it runs under: the bootstrapping node its
seeds, after opening its consensus store and before its first commit, and a joining or returning
node the live cluster's published record, before it reports ready. A node whose database volume is
smaller refuses to start with the same refusal and exit status. Provision a larger volume, seed
smaller quotas on a new cluster, or change an existing cluster's committed quotas through
`ALTER CLUSTER SET` before joining it. The measured size of the database volume also enters the
node's committed claim, so `ALTER CLUSTER SET` cannot raise a quota above it while the node stays
admitted. Against the same policy, after the volume, the node also checks that its drain and
shutdown budgets hold the domain drain and gate budgets, and that `NODE_UNAVAILABILITY_TIMEOUT`
exceeds its `--control-plane-health-probe-interval` plus the probe timeout, a tenth of the timeout.
Either refusal stops the start with the same exit status. A node that passes the preflight logs
`the startup preflight passed` at `info` with its AWS-LC module's mode and version, its memory
limit, its memory budgets, the size of both volumes, the restore-staging quota it resolved and the
properties it detected.
[Capacity Planning](capacity-planning.md#what-a-node-needs-to-start) sizes them.

Clock skew is the one environmental check that needs a peer, so a node makes it as it joins, as
[Prerequisites At Join](#prerequisites-at-join) describes. Environmental checks add no setting
class. [Name Resolution](name-resolution.md), [Domain Clock](domain-clock.md) and
[Consensus Storage And Replication](consensus-storage-and-replication.md) own their detailed
failure and timing contracts.

## Reachability Determines Layering

Nothing a node needs to reach the live cluster can depend on a value it learns only after
reaching it. Gossip establishes discovery from local identity, trust, bootstrap hosts and its
prerequisite cadence. The handshake verifies prerequisites. Consensus carries cluster
parameters and node capability records. The registry validates Models against committed
parameters; engines and the data plane receive resolved construction inputs or plans.

The join handshake carries prerequisites and needs no consensus read to establish consensus.
A returning node obtains construction-time cluster parameters from the live cluster's
published state and verifies them against the log as it catches up. Its stale local log is
not the initial policy authority. [Cluster Interconnect](interconnect.md) owns publication,
authentication, wire forms and discovery.

## Execution Capabilities

Execution options are node capabilities resolved at startup. Every flag has its `NERVIX_`
environment twin, formed by uppercasing its name and replacing hyphens with underscores.
Omitted values derive; an explicit value, including one equal to a usual default, stays explicit.

No CPU work has priority over other CPU work. Work that can yield runs cooperatively on
the async workers, and small bounded work runs inline there
([Where CPU Work Runs](execution-primitives.md#where-cpu-work-runs)). Three CPU semaphores admit the
CPU work that cannot yield, each with independent permits:

| Setting | Default | What its permits admit |
| --- | --- | --- |
| `--execution-data-path-permits` | One permit for each resolved CPU, or one when the CPU count is unknown | Data-plane and interconnect work that consumes CPU and cannot yield, including operator code the node cannot bound: UDF calls, JAQ transformations, inferencer model runs and the render of a WASM guest's state |
| `--execution-password-permits` | 1 | Password hashing and verification |
| `--execution-control-permits` | 1 | Heavy control-plane work that consumes CPU and cannot yield, such as compiling a UDF, a WASM module, a protobuf descriptor or an ONNX model for a statement |

The node announces the three permit counts in its capability record, and `DESCRIBE CLUSTER` shows
them on the node's capability line as `execution-data-path-permits=`, `execution-password-permits=`
and `execution-control-permits=`. A job behind a semaphore waits for a permit holding no thread, in
the order it asked, and no setting bounds how many jobs wait; a job its caller withdraws while it
waits gives its place back.
Once granted a permit it runs on a protected blocking thread. Permits are admission capacities;
they do not promise an idle physical core. An explicit count is kept exactly and refused only when
the semaphore cannot represent it. A stuck UDF holds only the data-path permit it took, never a
control or password permit, and consensus traffic and every interconnect exchange other than a
state inspection's page, which answers a statement, never take a control permit, so they never
queue behind a compile.

Work in motion reserves in one total, the memory the node's graphs hold, rather than in pools.
Data is the limit on that total for sources and batches arriving from other nodes, and four extras
let work the node has accepted go past Data, each kind within its own:

| Setting | Default | What it limits |
| --- | --- | --- |
| `--execution-graph-memory-bytes` | 70% of the node's memory, `node-memory-limit`'s value; 320 MiB for a standalone executor | Data and the four extras together: the most the node's graphs can hold |
| `--execution-data-memory-bytes` | 80% of `--execution-graph-memory-bytes` | The total for requests without an extra: a source's new work and a batch arriving from another node |
| `--execution-completion-extra-bytes` | 5% of `--execution-graph-memory-bytes` | How far work finishing what the node accepted may take the total past Data |
| `--execution-transfer-extra-bytes` | 5% of `--execution-graph-memory-bytes` | How far transfers between nodes, on either node, may take it |
| `--execution-emitting-extra-bytes` | 5% of `--execution-graph-memory-bytes` | How far sends to external systems may take it |
| `--execution-quiesce-extra-bytes` | 5% of `--execution-graph-memory-bytes` | How far the work a quiesce holds may take it, once its own extra is full |

Explicit values must add up to no more than `--execution-graph-memory-bytes`, Data must hold a pair
of the largest relay operations, and every extra must be positive; a value is refused, never
reduced. The node announces Data and the four extras in its capability record, and `DESCRIBE
CLUSTER` shows them on the node's capability line under these names. A request is granted whole or
waits holding nothing, accepted work first, then batches arriving from other nodes, then sources; a
request larger than everything its kind may use is refused at once. A reservation keeps how many of
its bytes its extra let it take past Data and gives exactly those back to that extra when it ends;
whenever memory frees and the extras' use adds up to more than the total holds above Data, the use
leaks back into Data, the extra taken first first.
[Execution Primitives](execution-primitives.md#data-admission) owns the admission.

At startup the Transfer Extra must be able to hold an advertised bulk receive window, one
incoming chunk, one 64 KiB checkpoint storage buffer, and one configured outgoing chunk at the
same time. This gives a copy room to proceed when Data is full. A startup refusal names the
settings and the sizes the node needs.

Each remaining pool has `--execution-<pool>-memory-bytes`. With known memory, defaults are:

| Pool | Memory fraction | Minimum working set |
| --- | --- | --- |
| `management` | 1/128 | 272 KiB, one consensus vote or metadata write |
| `commands` | 1/32 | 24 MiB |
| `state-read` | 1/16 | Enough for two relay operations |
| `state-read-cache` | 1/16 | Enough for two relay operations |
| `credentials` | 1/256 | 19 MiB |

Derived pools are capped at the 32-bit byte-permit representation. Explicit values are never
silently reduced. With unknown memory, which only a standalone executor runs with, defaults are
respectively 8, 24, 192, 192 and 19 MiB. Credentials keeps room for mounted NATS
files; PBKDF2's operation charge stays 64 bytes and its creation policy remains the committed
`USER_PASSWORD_PBKDF2_ITERATIONS` parameter.

The management pool must hold its largest operation, one consensus vote or metadata write. The
consensus store reserves four management events for each, 272 KiB with the fixed 68 KiB event (see
[Consensus Storage And Replication](consensus-storage-and-replication.md#storage-working-sets)).
A smaller explicit `--execution-management-memory-bytes` refuses startup before any store opens,
and the refusal names both values. A derived management pool never falls below this working set.

`--execution-relay-encoded-bytes` and `--execution-relay-decoded-bytes` default to 1/96 of the
node's memory, capped at 32 MiB each; `--execution-relay-scratch-bytes` defaults to 1/192, capped at
16 MiB. All are positive. Validation requires two complete operations to fit Data, and the active
read and cache pools, independently. The encoded limit applies to a batch's body and, apart from it,
to the request that describes the batch's rows to its receiver; a batch of several rows that exceeds
either travels in parts ([Remote Relay Delivery](interconnect.md#remote-relay-delivery)).
`--execution-resident-replication-batches` defaults to at most four, retaining command-budget room
for an answer. `--execution-bulk-chunk-bytes` defaults to 64 KiB. It sizes archive reads, snapshot
staging and outgoing transfer chunks. Restores and uploads admit each piece in Data. State captures
admit their working memory in Data or the Quiesce Extra. State transfers use Data or the Transfer
Extra on both nodes. A hash map that reads its resource file line by line reads it through a buffer
of one chunk, and reserves a longer line in Data, as a source's new work, while it holds it
([Lookups](lookups.md)). Existing operation working-set checks still apply. Peer receive limits
derive from these final limits before transport construction.

Client producers and consumers have no memory budget of their own. A producer's credit is reserved
in Data batch by batch, as new work from a source, and a batch prepared for a consumer counts in the emitter's held memory until the emitter takes
the application's answer. Per-session windows keep their committed policy ([Client Session Protocol](client-session-protocol.md#producers)). The full startup total
counts Data, the four extras and both database caches, and not the pools. A 1 GiB node uses
716.8 MiB for Data and the extras and 64 MiB for the database caches, 780.8 MiB in total. These are
ceilings, not eagerly allocated buffers; graph state, engines and thread stacks need additional
headroom. Explicit totals that exceed known memory refuse startup. [Sizing A
Node](sizing.md#what-memory-sizes) shows how the totals scale with memory.

The native process uses `--execution-async-worker-threads` (default: resolved CPU count, or one) and
`--execution-thread-stack-bytes` (default: 8 MiB). Async workers cannot exceed the CPU claim.
Stack size must be positive, addressable and no larger than known memory. Both the combined
thread count and that count times the stack size must be addressable.

`--execution-connector-blocking-permits` limits concurrent synchronous connector calls across
the node. The protected threads are the data-path, password and control permits plus one for the
ordered consensus lane. Nervix takes the largest of 256, the protected threads plus two ordinary I/O
places, and the explicit connector limit if supplied. Twice that value is the blocking-thread
ceiling. The connector limit defaults to half that ceiling. An explicit connector limit stays exact
and increases the ceiling when necessary. A limit must be positive and fit the semaphore. On an
8-CPU node the defaults are 512 threads and 256 permits; on a 300-CPU node they are 610 threads and
305 permits. Setting 400 permits gives a ceiling of 800.

The ceiling includes protected space for every semaphore permit and one ordered consensus job.
The remaining threads are shared by connector calls and plain file and database calls. Even
when every connector permit is taken, connector calls leave at least two shared positions for
ordinary I/O. A node started inside another application sizes its own blocking pools from those
same settings. The caller's runtime supplies its async workers. Each task that submits plain I/O
awaits that job before submitting the next. Startup logs show the resolved ceiling, the connector
permit count and the data-path and password permit counts. `DESCRIBE CLUSTER` shows the ceiling,
the connector permit count and all three semaphores' permit counts, as in
`blocking execution: threads=512 connector_permits=256 data_path_permits=8 password_permits=1 control_permits=1`.

With known memory, omitted high and low watermarks default to 7/8 and 3/4 of memory. An explicit
pair keeps its exact values, including deliberately early pause thresholds. A pair must be supplied
together, low below high, and high must fit known memory. Watermarks govern observed process use;
they do not reserve another copy of the admission ceilings.

`DESCRIBE CLUSTER` appends the answering node's blocking threads and semaphore permits, memory
capacities and operation limits. Its per-node capability records report committed
CPU, memory, semaphore permits and peer receive bounds. Executor snapshots and observability metrics expose the actual
permits, waiting jobs and memory capacities; see [Metrics And Observability](metrics-and-observability.md#interconnection-metrics).

## Prerequisites At Join

A node publishes its record in its gossip state under the key `prerequisites`, and carries it in
the hello of every interconnect connection it dials. The node that accepts a connection judges the
hello's record against its own before it binds the connection, and answers with its own record or
with a refusal that names the first prerequisite they disagree on, in the order of the table above,
and both values. The dialing node judges an accepted answer's record the same way. Neither side
reads consensus, so the check holds for a node that has never reached the cluster. A certificate
that names another cluster is refused as a cluster-identity mismatch before any hello is read,
unless it answers at an endpoint recorded for a member it does not name, as described below.

A refusal affects only the node that is joining. A node that starts with peers to reach, a
bootstrap host or the other members its stored membership names, joins through the first
connection it dials that completes; when a connection it dials is refused before any has
completed, it stops instead. A node leaves that joining state once, and a connection another node
dials never moves it, so an incompatible newcomer never stops a node that has joined. A node that
bootstraps a cluster alone joins nothing.

An endpoint the stored membership recorded for a member can outlive the member: its address may
now serve a node of another cluster that trusts the same authority. A certificate there that names
another cluster and a node other than the recorded member is a stale route, not a refusal: the dial
fails as `TransportError::StaleRoute`, naming the endpoint and the member, refuses no one and leaves
the node joining, and the node joins through another recorded member or its bootstrap host. A
certificate that names the recorded member in another cluster is a cluster-identity refusal, and so
is a certificate of another cluster at a bootstrap host.

The member a joining node happens to reach first does not decide whether the cluster can run beside
it: timing compatibility is not transitive, so a node can run beside the member it joined through
and not beside another voter. The leader decides, on every membership reconciliation. It judges the
runs of the live voters that published a record it reads in the order the runs started: a run is
accepted when it can run beside every run accepted before it, and refused naming the first of those,
in name order, that it cannot. The run that started last is the one that changed, so a member that
returns with a record an older voter cannot run beside is refused, and the voters that kept running
are not. Refusing a voter's run changes no membership. The leader judges a live node outside the
membership against the accepted voters' records: it admits one that can run beside every one of
them, refuses one that cannot, naming the first such voter, and leaves one that has published no
record it can read outside the membership. It also refuses a node outside the membership once the
membership has its [largest size](interconnect.md#the-largest-membership), 316 members, naming that
size, and never refuses a member for it. The leader keeps its verdict on a refused run outside the
membership, without judging that run again, until the run is no longer an admission candidate: the
run stops once it reads the verdict, yet the failure detector keeps it live in gossip for several of
its heartbeat intervals, about half a minute for a run that lived a second or two, and a member
admitted after its run stopped would never run. Once the voter it named stops, is dropped or returns
with a record the node could run beside, the leader therefore admits the node's next run, not the
refused one.

The leader publishes its verdicts in its gossip state under the key `admission_verdicts`, with the
Raft term it leads. A node that finds another node leading withdraws the verdicts it published, and
a reader that sees the verdicts of two leaders follows the newer term. A joining node reads the
verdict on its own run, its name and incarnation, and stops on a refusal, which names the voter and
the prerequisite with both values seen from the joining node, or the membership's largest size. A
member its stored membership names
returns without changing the voters or the quorum, so its join ends once the leader has accepted
its run and a peer's clock has answered within tolerance. Any other node's join ends once the
membership it has applied admits it, because from then on the cluster may count it among its
voters. Until then it also stops as soon as a live member of that membership publishes a record it
cannot run beside. A live node outside that membership, such as another joining node or one that
was itself refused and has not left gossip yet, never stops it.

Once its first connection completes, a joining node asks the peer it joined through for its
physical clock, then every other live peer it has completed a handshake with. It asks each peer
once, and asks a peer that did not answer again a gossip interval later. The peer read its clock
between the probe's departure and its answer's arrival, so one probe proves skew only when the
reading falls outside that window, and the skew it proves is the distance to the nearer end. A peer
whose clock reads before the Unix epoch answers so, and is behind by more than all the time since
it. A node whose proven skew to one of those peers exceeds its `--clock-skew-tolerance` stops, but
only while it is still joining: a skew that an answer proves once the membership has admitted a
newcomer is logged at `warn`, and the node stays.

A refused node logs `this node was refused at join and stops` at `error`, requests its own stop,
runs the ordinary shutdown phases, and exits with status `1`. Its report, beneath
`this node was refused at join`, names the peer, the prerequisite and both values, the clock it
judged, or the largest membership the cluster already has:

```text
node 'node-1' cannot run beside this node: raft-heartbeat-interval is 1s on this node and 250ms on the peer, not within a factor of 2
the physical clock of node 'node-1' is beyond this node's clock-skew-tolerance of 500ms: the peer is at least 1.2s ahead
the cluster already has its largest membership of 316 members
```

The trust root follows the credentials a node holds. A [file reload](node-file-reload.md) that
changes the trust anchors republishes the record, and the node's later handshakes carry the new
fingerprint. Two nodes that hold different anchors cannot open a connection between them: during a
rotation that has reached some nodes and not others, the connections a reload replaces are refused
until both ends hold the same anchors. A node that has joined does not stop for it.

`DESCRIBE CLUSTER` lists every live node's published record and marks each timing that differs
from the leader's, and `nervix_cluster_timing_drift_nodes` counts the nodes whose timings differ.
Both sides of a refused connection log the refusal at `warn`. The leader logs a run it refuses once
while the refusal holds, at `warn` with `refused a node's run that cannot run beside a voter`, and
a node it leaves outside the membership at `debug` while that node has published no record the
leader can read. A returning member whose run the leader accepted logs
`the leader accepted this node's return beside every live voter` at `info`. An outbound pool
connection that ends in a refusal is counted in `nervix_interconnect_connection_failures_total`
with reason `prerequisite`. [Cluster Interconnect](interconnect.md#the-join-contract) owns the
handshake and its wire forms.

## Entity Label Limits

Every label owner, a domain Model, a domain, a logical resource or a cluster user, shares four
committed metadata limits: `ENTITY_LABELS_MAX_COUNT` (64),
`ENTITY_LABELS_MAX_KEY_BYTES` (128 B), `ENTITY_LABELS_MAX_VALUE_BYTES` (1024 B), and
`ENTITY_LABELS_MAX_BYTES` (16384 B). Their declarations also supply the first-bootstrap options
`--entity-labels-max-count`, `--entity-labels-max-key-bytes`, `--entity-labels-max-value-bytes`, and
`--entity-labels-max-bytes`, with matching `NERVIX_ENTITY_LABELS_MAX_*` environment variables.
Each accepts a nonnegative `u64` value; the byte options accept the normal byte units.
`ALTER CLUSTER SET` validates each complete committed label map against the complete proposed
policy. A reduction that would invalidate a map has no effects. Existing outer command and
archive limits continue to bound allocation. See [Entity Labels](entity-labels.md).

## Reloading Node Files

A node reads the files its options name, its interconnect credentials, its listener certificates,
its resolver files and its storage-key source, as it starts and again only when its process
receives SIGHUP; nothing else starts a reload. A reload checks every file in one round and applies
the whole set or none of it. [Node File Reload](node-file-reload.md) owns the contract: the options
that take part, the checks and the apply, the outcomes the node logs, and the checklist for an
option that adds a file a node reads.

## Typed Definitions And Defaults

An area group's fields use `Setting<D>`. Its `SettingDefinition` must choose exactly one sealed
`Class`: `Prerequisites`, `ClusterParameters` or `NodeCapabilities`. `Value` carries the semantic
type, `NAME` identifies the setting, `DERIVATION` describes a dependent default, and `Context`
supplies typed derivation and relationship inputs. The definition owns `default_value(context)`
and `validate(value, context)`.

`Setting::new` validates an explicit value. `Setting::resolve` chooses an explicit value or
the owner's default, then runs the same validation. Invalid defaults return the owner's report
too. Value access is shared or consumes the setting; replacing a value crosses validation again.
The compiling API example and paired `compile_fail` doctest prove a definition without its
class is incomplete. The class markers classify fields; they are not global configuration bags.

Write the default once in the definition. An edge's `default_value_t` obtains that value from
the definition. A machine-dependent or setting-dependent argument remains `Option` until its
owner resolves it with context. Absence means derivation; zero, empty strings and numeric
extrema never encode an omitted argument. `clap` stays at the edge, which converts arguments
once to validated settings before I/O. The vocabulary does not parse command-line arguments.

Dependent values are named methods of their owners, never flags. Validate relationships on
the operator's actual values, including budget totals and deadline ordering; retain assertions
on defaults too. Typed reports retain the definition owner's cause without flattening it.

## The Server's Settings

`nervix-server` reads its command line as one options group per area, each in its own file at the
server's command-line edge and printed under its own heading by `--help`. One group holds the
node's identity, its tags, listen and advertised addresses, the session transport mode
(`--client-session-grpc-server-transport-mode`), TLS files, name resolution files, storage paths, the collector it exports its own
traces to, how it bootstraps or joins the cluster (`--allow-bootstrap`, `--cluster-bootstrap-host`),
its initial administrator (`--initial-user-name`, `--initial-user-password`) and its storage key
document (`--storage-keys-file` or `--storage-keys`, [Storage Keys](storage-keys.md)). Those are
what a node is provisioned with, not settings. A diagnostic build adds `--deadlock-evidence-directory` and
`--deadlock-active-only`, with `NERVIX_DEADLOCK_EVIDENCE_DIRECTORY` and `NERVIX_DEADLOCK_ACTIVE_ONLY`, under
their own heading; they choose what the deadlock detector records and checks, and are not settings
either. Every other group is the command-line form of one owner's class-typed group: each option is
named by its definition's `NAME`, chosen as [Option Names](#option-names) states, has the
environment variable `NERVIX_` followed by that name with underscores, and shows the default its
definition returns. Cluster-parameter help identifies it as a bootstrap default. Durations and byte quantities print in the edge's forms, such as `250ms`,
`15m` and `64MiB`, which read back to exactly the same value.

The session listener's `--client-session-grpc-server-tls-cert` and `--client-session-grpc-server-tls-key` paths belong to that provisioning
group, with `NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_CERT` and `NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_KEY` as their environment variables. They
have no default and are both required in HTTPS mode; HTTP mode refuses them. Resolution produces
an HTTP transport or an HTTPS transport carrying both paths. Material is validated and loaded
before startup opens listeners, and read again only when SIGHUP asks the node to [reload its
files](node-file-reload.md), which presents a renewed pair to every later handshake without a
restart. Console TLS paths follow the same lifetime. TLS algorithm policy remains separate from
these node-specific files.

The edge converts each group once, and the application carries the result: a `NodeIdentity` and a
`NodeSettings` holding every group. The shutdown coordinator is derived from the shutdown timeout
the settings hold, so the two cannot disagree, and the runtime is built from its `RuntimeSettings`
and a named environment of the services it uses rather than from positional values. The
[nervix-server Reference](nervix-server-reference.md) is the help output of the release this book
describes, defaults included.

| Option | Class | Owner group |
| --- | --- | --- |
| `--raft-heartbeat-interval` | prerequisite | Raft timings |
| `--gossip-interval`, `--clock-skew-tolerance` | prerequisite | membership |
| `--gossip-receive-queue-capacity`, `--gossip-tombstone-grace-period` | node capability | [membership](#membership-capabilities) |
| `--raft-snapshot-entry-threshold`, `--raft-snapshot-byte-threshold`, `--raft-covered-log-entries-retained`, `--raft-covered-log-bytes-retained`, `--raft-retained-log-cap` | node capability | Raft retention |
| `--raft-append-batch-entries` and the other [consensus capacities](#consensus-capacities) | node capability | consensus operations |
| `--node-database-cache-bytes`, `--node-database-journal-bytes`, `--node-database-workers`, `--raft-database-cache-bytes`, `--raft-database-journal-bytes`, `--raft-database-workers` | node capability | node and consensus databases |
| `--dns-cache-entries`, `--dns-positive-max-ttl`, `--dns-negative-max-ttl`, `--dns-hook-lookup-budget`, `--dns-address-family-policy`, `--dns-trust-negative-answers`, `--dns-concurrent-lookups` | node capability | name resolution |
| `--interconnect-concurrent-handshakes` and the other [transport capacities](#transport-resolver-and-database-capacities) | node capability | interconnect transport |
| `--interconnect-relay-batch-bytes`, `--interconnect-relay-decoded-bytes`, `--interconnect-bulk-chunk-bytes`, `--interconnect-bulk-receive-window` | node capability | peer receive bounds |
| `--public-listener-*`, `--listener-accept-retry-delay`, `--endpoint-http-max-request-body-bytes`, `--endpoint-http-request-body-copy-unit-bytes`, `--endpoint-http-request-body-timeout`, `--client-session-grpc-server-max-header-list-bytes`, `--client-session-grpc-server-max-handlers-per-connection`, `--client-session-grpc-server-request-handler-timeout`, `--client-session-grpc-server-max-streams-per-connection`, `--client-session-grpc-server-keepalive-ping-interval`, `--client-session-grpc-server-keepalive-ping-timeout` | node capability | [listener bounds](#listener-bounds) |
| `--vm-*`, `--wasm-stack-bytes`, `--wasm-memory-reservation-bytes`, `--udf-watchdog`, `--connector-retry-multiplier`, `--connector-retry-jitter-percent`, `--connector-partition-topology-poll-interval`, `--syslog-intake-queue-capacity`, `--syslog-read-chunk-bytes` | node capability | [engine and connector host](#engine-and-connector-host-capabilities) |
| `--state-inspection-max-rows`, `--state-inspection-max-sections`, `--state-inspection-read-timeout` | node capability | [state inspection](#state-inspection-capabilities) |
| `--entity-labels-max-count`, `--entity-labels-max-key-bytes`, `--entity-labels-max-value-bytes`, `--entity-labels-max-bytes` | cluster parameter | [entity label limits](#entity-label-limits) |
| `--node-unavailability-timeout` | cluster parameter | membership |
| `--runtime-state-replica-count` | cluster parameter | scheduling (first-bootstrap default `1`; `0` disables replicas; existing clusters keep their committed value) |
| `--outward-tls-cipher-suites`, `--outward-tls-key-exchange-groups` | cluster parameter | outward TLS algorithm policy |
| `--user-password-pbkdf2-iterations` | cluster parameter | password creation policy |
| `--licensing-request-timeout`, `--licensing-retry-backoff-max`, `--licensing-stream-idle-timeout` | cluster parameter | licensing coordination |
| `--runtime-state-snapshot-interval` | cluster parameter | runtime |
| `--domain-drain-timeout`, `--entity-gate-deadline`, `--remote-ack-*`, `--remote-relay-*` | cluster parameter | cluster policy |
| `--runtime-delivery-capacity` and the data-plane runtime options above | node capability | data-plane capacity |
| `--ownership-forced-recovery-budget`, `--ownership-handoff-poll-interval`, `--runtime-readiness-propagation-bound` | cluster parameter | coordination guarantees |
| `--endpoint-websocket-max-frame-bytes`, `--endpoint-websocket-max-message-bytes` | cluster parameter | [endpoint WebSocket limits](#listener-bounds) |
| `--emitter-batch-max-messages`, `--client-producer-session-bytes`, `--client-consumer-session-bytes`, `--udf-code-bytes`, `--udf-compile-budget`, `--connector-http-request-max-header-bytes`, `--connector-http-request-max-header-fields`, `--client-batch-rows` | cluster parameter | model and session policy |
| `--restore-staging-max-bytes` | node capability | runtime |
| `--transaction-idle-timeout`, `--transaction-tombstone-retention`, `--transaction-max-statements`, `--transaction-max-source-bytes`, `--transaction-max-open` | cluster parameter | transaction limits |
| `--command-retry-validity`, `--command-outcome-retention-capacity` | cluster parameter | command execution |
| `--memory-high-watermark`, `--memory-low-watermark`, `--memory-pressure-check-interval`, `--memory-pressure-resume-jitter` | node capability | memory pressure |
| `--shutdown-timeout`, `--shutdown-fatal-timeout`, `--shutdown-task-grace-period` | node capability | shutdown |
| `--resource-max-archive-bytes`, `--resource-max-extracted-bytes`, `--resource-max-file-count` | cluster parameter | resources |
| `--node-trace-export-sample-ratio`, `--node-trace-export-timeout`, `--node-trace-export-interval`, `--node-trace-export-queue-capacity`, `--node-trace-export-batch-spans` | node capability | trace export |
| `--web-console-request-timeout`, `--web-console-connect-timeout`, `--web-console-retry-backoff`, `--web-console-retry-max-backoff`, `--web-console-restoration-backoff`, `--web-console-restore-frame-capacity` | node capability | [web console pacing](#web-console-pacing) |
| `--node-cpu-count`, `--node-memory-limit`, `--node-property-detection-timeout` | node capability | capacity |
| `--execution-*`, `--execution-async-worker-threads`, `--execution-thread-stack-bytes` | node capability | execution |
| `--control-plane-*` | node capability | local maintenance and recovery |
| `--session-*` | node capability | session verification, queues and observations |
| `--client-link-*` | node capability | producer and consumer forwarding |
| `--authentication-attempts-per-second` | node capability | authentication pacing |
| `--storage-keys-max-document-bytes`, `--storage-keys-max-entries` | node capability | [storage key](storage-keys.md) document bounds |

Cluster-parameter options are optional seeds for the first bootstrap. An explicit command-line
or environment value, including a value equal to the default, refuses the start of every node that
is not bootstrapping a new cluster, later starts of the bootstrapping node included.
The help text names the definition's default without supplying an implicit seed option. With known
memory, omitted memory watermarks derive as [Execution Capabilities](#execution-capabilities)
describes. With unknown memory and no explicit pair, the node runs no memory-pressure supervisor.
`--node-memory-limit` has no default value either: without it the node detects its memory limit.
`--restore-staging-max-bytes` defaults to 128 GiB, and an omitted quota is held to the volume that
holds the node database while a quota the operator gives is never reduced, as
[The Startup Preflight](#the-startup-preflight) describes.

### Engine And Connector Host Capabilities

These values are local `NodeCapabilities`. Changing them requires restarting that node; they do
not alter a graph's stored execution contract. Each flag has an environment twin formed as
`NERVIX_` plus its uppercase name with underscores.

| Server option | Default | Owner and bound |
| --- | --- | --- |
| `--vm-inline-row-limit` | 1024 rows | VM admission; zero sends every nonempty batch through the executor |
| `--vm-regex-search-cache-bytes` | 2 MiB | positive, addressable lazy-DFA cache per compiled regex |
| `--vm-dynamic-pattern-cache-capacity` | 64 patterns | positive, per call site and compiled program |
| `--vm-pattern-sets-per-batch` | 64 sets | positive, per dynamic `contains_any` call and batch |
| `--wasm-stack-bytes` | 512 KiB | positive stack a guest's own frames may use in one call; with the fixed 1.5 MiB host allowance beside it, the stack each guest call runs on must be addressable |
| `--wasm-memory-reservation-bytes` | 4 GiB on 64-bit hosts; 10 MiB on 32-bit hosts | virtual address reservation per guest memory; zero permits relocatable growth |
| `--wasm-memory-guard-bytes` | 32 MiB on 64-bit hosts; 64 KiB on 32-bit hosts | unmapped guard region on each side of every guest memory; compiled guest code skips the bounds check of an access whose static offset falls inside it |
| `--wasm-memory-growth-reservation-bytes` | 2 GiB on 64-bit hosts; 1 MiB on 32-bit hosts | extra address space a guest memory reserves to grow into when it is larger than its reservation or moves to grow past it |
| `--udf-watchdog` | 5 s | positive; each call of a compiled Roto UDF that returns later fails its whole batch |
| `--connector-retry-multiplier` | 2 | positive multiplier applied to the wait of a retry cadence after each failure |
| `--connector-retry-jitter-percent` | 0 | 0 through 100 percent added to the next multiplied delay, within the declared cap |
| `--connector-partition-topology-poll-interval` | 1 s | positive Pulsar partition inspection cadence; Kafka inspection follows `--control-plane-kafka-partition-watch-interval`, and the leader starts and stops its topology watchers on events with no cadence |
| `--syslog-intake-queue-capacity` | 64 frames | positive, within the native channel permit bound; stream intake backpressures when full |
| `--syslog-read-chunk-bytes` | 8 KiB | positive, addressable bytes per stream read, further limited by the frame bound |

The Kafka durations and topology polling interval accept at most `u32::MAX` whole seconds. VM programs carry the compiling
node's resolved settings into prepared regex calls and execution. A program that calls a UDF still
runs behind the data-path semaphore regardless of the inline threshold. Deterministic row-defect limits, including
compiled regex size and `contains_any` input limits, remain fixed across nodes.

Engine and connector host values are part of the incarnation-bound Raft capability claim and
appear in the resolved startup log and `DESCRIBE CLUSTER`. The current record uses one consensus
storage identity and wire fingerprint. A database in another stored shape fails to open and must
be recreated for this alpha build. Nodes speak the same current shape; their local capability
values may differ during a rolling restart.

WASM parallel compilation is explicitly disabled: independent module compilations already run
behind the control semaphore, so nested compilation fan-out cannot escape that admission boundary.
Wasmtime runs every guest call on a stack of its own. That call stack is derived, never a flag: it
holds `--wasm-stack-bytes` for the guest's frames and a fixed 1.5 MiB beside them for the host
functions the guest calls, the headroom every guest call has had. The defaults keep the 2 MiB call
stack Wasmtime used before Nervix set it. The guard region sits before each guest memory as well as
after it: a memory that fits in the reservation takes the reservation and two guards, and one that
has to move to grow takes its current size, the growth reserve and two guards. Stack, address
reservation, guard and growth reserve do not replace a processor's declared `MAX FUEL`,
`MAX MEMORY` or `MAX TABLE ELEMENTS`.

The WebAssembly proposals a guest may use are a fixed part of the guest contract, never a setting:
every node enables exactly the set [WASM Processor Guests](wasm-processor-guests.md#webassembly-features)
lists, and keeps relaxed SIMD at the node's native results, whatever its Wasmtime version enables by
default.

Every other Wasmtime option that has an effect in Nervix's build is a fixed contract as well, set
explicitly so that a Wasmtime upgrade cannot change it. None is a setting:

| Engine behavior | Fixed value |
| --- | --- |
| Instance allocation | On demand: each branch allocates its own memory, table and call stacks, with no pool whose slots could run out |
| Memory relocation | Allowed: a guest memory that outgrows its reservation moves, so a zero `--wasm-memory-reservation-bytes` still grows to `MAX MEMORY` |
| Memory initialization | Copy-on-write from the module's image, where the platform supports it, so a branch holds only the pages it writes; a module with sparse data gets an image for up to 16 MiB of initialized memory |
| Table initialization | Lazy: a slot is filled when it is first used |
| Call stacks | Mapped fresh for a branch and never zeroed again |
| Out-of-bounds accesses | Caught as faults in the guard region and raised as traps |
| Trap backtrace | The innermost 20 guest frames with their module offsets; debug information in a module and the `WASMTIME_BACKTRACE_DETAILS` environment variable are ignored |
| Bits of a computed NaN | The node's processor's, as [Floating-Point NaN Bits](wasm-processor-guests.md#floating-point-nan-bits) states |
| Fuel of each instruction | The units [Execution Limits](wasm-processor-guests.md#execution-limits) defines |
| Compilation | Cranelift with its backtracking register allocator, without inlining or branch hints, with native unwind information and symbols and without native debug information |

`--udf-watchdog` is checked when a Roto UDF call returns: a call that took longer fails its whole
batch, and each node judges the calls it runs by its own value. It cannot interrupt native code
that never returns; [User-Defined Functions](udfs.md#nulls-errors-and-volatility) states what an
expired watchdog reports. How long compiling a UDF may take is the `UDF_COMPILE_BUDGET` cluster
parameter instead, because exceeding it refuses the statement that declares the function.

The connector retry law preserves the initial delay and ceiling of `RETRY POLICY`; it changes
only later delays. Kafka, MQTT and the shared ingestor/emitter host receive the same law.
External broker timeouts, connection pools, keep-alive and request behavior remain declared client
`CONFIG` keys or entity clauses. Read the owning connector section in
[Ingestors](ingestors.md) or [Emitters](emitters.md) before choosing those values.

### Membership Capabilities

The membership group holds two local `NodeCapabilities` beside its gossip interval and clock-skew
tolerance prerequisites. They add no prerequisite: nodes with different values run together, and a
change takes effect when that node restarts.

| Server option | Default | Owner and bound |
| --- | --- | --- |
| `--gossip-receive-queue-capacity` | 1,024 datagrams | positive, within the native channel permit bound; incoming gossip datagrams queued between the interconnect handler and Chitchat, each at most the 65,510-byte gossip bound, so the queue retains up to its capacity times 65,510 bytes |
| `--gossip-tombstone-grace-period` | 60 s | positive, at most `u32::MAX` whole seconds, so Chitchat can add it to the instant a key was deleted; how long a deleted gossip key's tombstone stays before Chitchat collects it |

Each has the environment twin `NERVIX_` followed by its uppercase name with underscores. Both are
part of the incarnation-bound capability claim, appear in the startup preflight log, and
`DESCRIBE CLUSTER` prints them on the node's `membership:` line after its interconnect line, such as
`membership: gossip-receive-queue-capacity=1024 gossip-tombstone-grace-period=1m`.
[Cluster Interconnect](interconnect.md#membership-consensus-and-bulk-transfer) owns what the queue
and the grace govern.

The bus that carries each change of the live set from the membership task to the session notice
relay has no option of its own. Its one subscriber republishes each change as exactly one
`Membership` notice, so it never needs more room than the notice backlog: its capacity derives from
the resolved `--session-notice-capacity`, 256 by default, among the
[session capabilities](#control-plane-and-session-capabilities).

### Validation Before Any I/O

The edge validates every value, and every relationship between values, before the node opens a
store, binds a listener or starts a task:

- The Raft heartbeat interval is at least one millisecond, the resolution consensus runs timings
  at, and twelve of it, the longest election timeout, fit the milliseconds consensus counts it in.
- The gossip interval and the clock-skew tolerance are each at least one millisecond, and twenty
  gossip intervals fit a duration. The gossip receive queue fits the native channel permit bound
  and the gossip tombstone grace period is positive and at most `u32::MAX` whole seconds.
- A memory limit and a CPU count, when one is given, are above zero, and so is the node detection
  timeout.
- The node's tags follow the [tag rules](#tags): at most 64, each key once.
- The memory watermarks are set together or not at all, the low one below the high one, and with
  them the check interval is above zero.
- The trace sample ratio lies between 0 and 1, and a trace export batch holds no more spans than
  the trace queue.
- A trace collector endpoint, when one is given, is a URI; the empty text is not.
- The WASM stack is positive, and with the 1.5 MiB host allowance beside it the stack each guest
  call runs on is addressable. Two WASM memory guards around the larger of the memory reservation
  and the growth reserve are addressable too.

A value its option cannot read, such as malformed duration text or a sample ratio outside its
range, ends the process with status `2` as the command line reports it. A relationship that does
not hold, or a value outside its own bounds, ends the process with status `1` before it opens a
store, with a message that names the settings involved and their values, such as
`raft-heartbeat-interval (500µs) must be at least 1ms, the resolution consensus runs timings at`.
The defaults satisfy every relationship, and the assertions that keep them doing so remain beside
them.

Rendered duration options preserve every nanosecond. Compact values use the largest exact unit,
such as `250ms` or `15m`; a large fractional value uses whole seconds and remaining nanoseconds,
such as `169112806400s 601538000ns`. These values read back unchanged when settings are reapplied
or another option is overridden.

## Option Names

An option's name tells a reader of a deployment which part of Nervix reads the value and what the
value is, without the reference at hand. A declared setting's name is its definition's `NAME`; a
provisioning option's name is declared once on its argument at the command-line edge. Every
spelling an operator meets derives from that one name: the long option `--<name>`, the environment
variable `NERVIX_` followed by the name in upper case with underscores, and, for a cluster
parameter, its `ALTER CLUSTER SET` keyword in the same upper case and its `DESCRIBE CLUSTER` entry.
A repeatable option keeps its singular name, and its variable takes a comma-separated list, as
`--dns-name-server` and `NERVIX_DNS_NAME_SERVER` do. An option has exactly one spelling.

Help shows every option that takes a value with the kind of value it takes, and parse errors and
the generated reference show the same word: `--node-data-directory <PATH>`,
`--public-listener-io-idle-timeout <DURATION>`. The name says what the value is for, so the
placeholder never repeats it. The kinds are `ADDR` (a host or IP address with its port), `URL`,
`PATH` (a file or directory), `NAME` (an identifier), `PASSWORD`, `JSON` (an inline document),
`TAGS` (`key=value` tags), `LIST` (names separated by commas, in order), `MODE` (one of the choices
the option lists), `BOOL`, `DURATION` (such as `250ms` or `15m`), `BYTES` (such as `64MiB`),
`COUNT` (a whole number of the things the name counts), `PERCENT`, `PERMILLE`, `FACTOR` (a whole
multiplier) and `RATIO` (a fraction from 0 to 1).

A name is built from these parts, in this order, each used only when the reader needs it:

1. **The consumer**: the one service, operation or component that reads the value. Examples are
   `client-session-grpc-server` (the server of native client sessions), `endpoint` (graph HTTP and
   WebSocket endpoints), `web-console`, `interconnect`, `raft`, `runtime-state`, `state-inspection`,
   `emitter-batch`, `connector` and `shutdown`. A value that describes the node itself starts
   with `node-`: `--node-data-directory`, `--node-memory-limit`, `--node-trace-export-otlp-endpoint`.
   A protocol or library word is never the consumer by itself, because several services speak
   gRPC, HTTP and TLS and run on the same runtime. The session server's options say
   `client-session-grpc-server`, and the outward TLS policy says `outward-tls`, because the
   interconnect keeps its own fixed TLS.
2. **The transport**, when the consumer serves more than one or when the value bounds the transport
   itself: `--endpoint-http-…` beside `--endpoint-websocket-…`,
   `--client-session-grpc-server-http-listen-addr` beside its `https` twin, and
   `--public-listener-http1-…` beside `--public-listener-tcp-keepalive-…`.
3. **The property**, with the operation it applies to when the consumer performs several:
   `listen-addr` and `advertise-addr`, `request-handler-timeout`, `request-body-timeout`,
   `keepalive-ping-interval`, `catch-up-pages-per-pass`.
4. **The direction**, when the value bounds one direction of a flow: `stream-receive-window-bytes`,
   `stream-send-buffer-bytes`, `max-request-body-bytes`.
5. **The unit**, when the property does not already imply it. A byte quantity that the property
   does not name as a size says `-bytes`, such as `stream-send-buffer-bytes` beside
   `--node-memory-limit`. A count names what it counts and the scope it counts within, such as
   `max-streams-per-connection` or `receive-queue-capacity`. A duration names what it bounds or
   paces, such as `-timeout`, `-interval`, `-delay` or `-grace-period`.

A control that several services read stays one setting, named for the scope it actually covers, and
its help names every service it reaches. The `--public-listener-*` controls are read by the graph
endpoints, the web console and the observability listener, and the TCP, idle and TLS handshake ones
also by the session server; `--listener-accept-retry-delay` is read by the public and interconnect
listeners and by the listening sockets of ZeroMQ clients ([Listener Bounds](#listener-bounds) lists
each scope). A shared control is not split into
one option per consumer, and an option named for one consumer never governs another.

A node that serves native client sessions and graph endpoints over HTTPS shows the rule:

| Option | Consumer | Transport | Property |
| --- | --- | --- | --- |
| `--client-session-grpc-server-https-listen-addr` | The server of native client sessions | gRPC over HTTPS | Listen address |
| `--endpoint-https-listen-addr` | Graph HTTP and WebSocket endpoints | HTTPS | Listen address |
| `--public-listener-max-connections` | Shared: each endpoint, web console, observability and native gRPC listener | TCP | Most connections each listener admits |

Both addresses are HTTPS listeners of the same node, for two different services, so each name
starts with its service, and changing one never moves the other. The connection ceiling is one
setting that every public listener enforces for itself, so its name gives the scope they share and
its help lists the four listeners. Each service's own bounds stay its own:
`--client-session-grpc-server-max-streams-per-connection` never limits an endpoint, and
`--endpoint-http-max-request-body-bytes` never limits a session.

A new option uses the shortest spelling that still names its consumer and its property. An area
word that already belongs to one consumer starts the name, such as `raft-`, `interconnect-`,
`session-`, `client-link-`, `web-console-`, `transaction-`, `licensing-` or `execution-`. A word
that several consumers could claim, such as `runtime`, `listener`, `database`, `state`, `grpc`,
`http`, `tls` or `otel`, needs its consumer in front of it.

Renaming an option replaces every spelling in one delivery, with no alias, second variable or
second default: the definition's `NAME` or the provisioning argument, the variable, help, parsing
and rendering, startup and refusal messages, inspection output, fixtures, scripts and Compose
files, the local dashboard (`.zellij/layouts/local-3-nodes.kdl` and the `cluster-dashboard` recipe,
see [Local Multi-Node Setup](developing-nervix.md#local-multi-node-setup)), examples, manuals and the
generated [nervix-server Reference](nervix-server-reference.md). The shipped Kubernetes operator's
generated startup command, environment, chart and example change in the same delivery, qualified by
the server-image [deployment checks](installation-kubernetes.md#deployment-qualification) on both
native architectures. Values, defaults, units, bounds and behaviour stay as they were.

Unit tests at the command-line edge require every option to read the variable its name gives,
every option that takes a value to show one of the kinds above, agreeing with the type it parses,
every settings option to be named by its definition, the session server's options to carry their
twins, and the help of the refusal drain timeout, the WebSocket write buffer and the accept retry
delay to name the services each reaches. The registered `node-settings-command-line` Bolero
property requires every rendered setting to read back unchanged under its name.

## Rolling Changes

A cluster remains correct while two setting values coexist during a rolling restart in any
order. The change takes full effect after the last node adopts it; rollback follows the same
procedure in reverse. A prerequisite can reject a node outside its supported bounds: a timing
moves by less than a factor of two in one roll, and a restarted node whose timing is outside that
bound of a live peer's is refused as it joins, alone. Identity, trust, the wire contract, the
floors and the durability promise cannot be rolled, because two values of one never run together.
A capability is a local claim; a cluster parameter retains one committed authority throughout.

The alpha rule still requires one current data or message shape. Operational values coexist
within that shape. A roll introduces no earlier schema, dual decoder or migration path.
[Sizing A Node](sizing.md#rolling-changes) gives the operator's procedure for each class and how
`DESCRIBE CLUSTER` reads while a roll is in progress.

### Committed Parameter Changes

Cluster parameters have one durable authority. The first node that creates the cluster seeds its
parameter record from the bootstrap options. After that boundary, options for those parameters
are refused at startup, including on a returning bootstrap node. Change the record through
Plexus, the Nervix graph definition language:

```plexus
ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 250ms;
```

Duration assignments accept [multi-span duration literals](domains-and-time.md#duration-literals),
including the text canonical Plexus renders:

```plexus
ALTER CLUSTER SET DOMAIN_DRAIN_TIMEOUT = 13m 49s;
```

The statement runs outside domain transactions and needs no selected domain. Its assignments
form one transition: either every assignment is committed or none is. A statement assigns each
parameter at most once, so completion offers only the parameters it has not assigned yet, and a
parameter written a second time is refused at the name that repeats it, naming the parameter.
An invalid value, or a cap that an existing model exceeds, refuses the transition with the
parameter and owning model identified. Timings that drive repeated work or retained validity
must be greater than zero and no longer than `u32::MAX` whole seconds, with nanosecond precision
within that range. Counts used by a wire or native count fit its current representation. HTTP
application headers default to 128 distinct fields; `CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS` changes that count up to
16,384. This limit leaves 8,192 distinct-field slots in the native request map for client and
transport headers. A prerequisite cannot be assigned through this statement.

`RESOURCE_MAX_ARCHIVE_BYTES` and `RESOURCE_MAX_EXTRACTED_BYTES` must each fit the database volume
that every admitted node's committed claim carries. A transition that raises either above one of
those volumes is refused before anything commits, naming the parameter, the node and both sizes:
`resource-max-extracted-bytes (8EiB) exceeds node 'node-1' database volume (1.82TiB)`. A departed
node's retained claim does not count. The check shares the commit fence with node announcements:
a node whose new claim carries a volume the committed quotas do not fit has its announcement
refused, and its startup preflight already refuses it, naming the volume's directory. Each claim
records the size its run measured at start, so grow a node's volume and restart that node before
raising a quota above its old size.

`NODE_UNAVAILABILITY_TIMEOUT` must exceed every admitted node's
`--control-plane-health-probe-interval` plus the probe timeout, a tenth of the timeout. A health
observation stays fresh for the timeout, and a node observes each peer again at most one interval
plus one probe timeout after its last observation of it. A shorter timeout leaves every
observation stale before the next one arrives: stale observations no longer keep a peer available
through a short gossip lapse, and a failing peer's run of failures restarts with each probe, so it
is never declared unavailable. A transition to such a timeout is refused before anything commits,
naming the node and the three durations: `node-unavailability-timeout (1s) must exceed node
'node-1' control-plane-health-probe-interval (1s) plus probe-timeout (100ms), a tenth of
node-unavailability-timeout`. A departed node's retained claim does not count. The check shares
the commit fence with node announcements: a node whose new claim carries an interval the committed
timeout does not fit has its announcement refused, and the node refuses its bootstrap seeds or the
live committed policy before readiness with the same refusal, naming itself. Raise the timeout
before lengthening a node's interval, and shorten the interval before lowering the timeout.

Validation and publication share a commit fence. A concurrent model change or parameter change
invalidates a captured transition before it applies, and validation runs again against the
current state. Model admission carries its captured parameter record through validation and
publication; application preflight and replicated apply compare its complete values and revision.
An identified transaction preview also includes that record in its planning basis. Any parameter
publication invalidates an earlier preview, including when its queued Models still fit the limits
or later assignments return the same values. A stale expected preview leaves the transaction open
with no effects until the caller inspects it again and decides whether to commit.
Restored model batches capture their Models, resource versions and parameter record together at
the model-planning step and carry that view through content preparation and publication. A valid
archive can still have its model step refused by a limit committed since archive preparation.
Known HTTP header names contribute their count and byte requirement even when their values depend
on input. Dynamic names may replace earlier values, so transition validation retains only guaranteed
byte contributions; request preparation checks each complete evaluated envelope against its captured
bounds.

HTTP polling headers use these same committed caps. Admission and parameter transitions count
every declared name and the complete literal or non-templated client-secret value. The header
declaration refuses repeated names ignoring case. A templated secret contributes its known name
at admission; the host captures the current caps when it composes the connector, which checks the
complete resolved values before opening a request. A raised cap governs new requests and a lower
cap cannot invalidate a polling request's known requirements. Syntax validation checks physical
representation bounds separately from committed policy, and secret values remain redacted.
Sizing keeps unresolved client or secret bindings available for the graph validator to resolve
when a transaction candidate becomes complete; it preserves their known name requirements.

WebSocket connection ingestors use the same committed caps for their literal upgrade headers.
The subprotocol offer counts as one field, with its canonical comma-joined tokens contributing
to the byte count. Model admission and parameter transitions both check these requirements;
raising the caps permits new declarations above the defaults. Syntax and plan conversion retain
the physical HTTP representation bounds independently of cluster policy.

`UDF_COMPILE_BUDGET`, 10 seconds by default, bounds the wall-clock time of compiling one Roto UDF
and running its `test` blocks. It is a cluster parameter rather than a node capability because
exceeding it refuses `CREATE UDF`. Model admission compiles under the budget of the record it
captured for validation, and each node compiles a domain's UDFs under its installed record when it
activates or rebuilds the domain. The verdict stays the compiling node's own wall-clock
measurement, so it depends on that node's speed and load. A transition rechecks no committed UDF;
[User-Defined Functions](udfs.md#compile-budget) states what a lowered budget refuses later.

Each live node installs the committed record before reporting that revision ready. Runtime timing
and resource-store owners publish a new immutable policy over the same storage. Installing the
record wakes every snapshot task and checkpoint writer, each of which sleeps until its next save
otherwise; a changed interval starts a fresh period, while an unrelated parameter does not postpone
a checkpoint. Client
attachments retain their granted byte and row limits until they end; new attachments and HTTP
publication preparation capture the current limits. The change does not discard payloads, acknowledgement
ownership, or stored state. A successful response means the live participants have installed the
change. An uncertain response retains its execution reference and resumes the same recorded
transition, even when a later command has changed another parameter.

`DESCRIBE CLUSTER` reports committed values and each node's running revision and values. A node
that has not applied the current record remains visibly behind. Sessions receive an informational
`ClusterParameters` notice after their node successfully installs a parameter revision. The installation supervisor
retries a failed graph installation; a retry of the same revision sends no additional parameter
notice. A joining or returning node obtains the
live cluster's published record before activating services that consume it and verifies that
record against consensus as it catches up.
Public session and observability listeners start before live-policy discovery. `SHOW CLUSTER
STATUS` and `DESCRIBE CLUSTER` remain available while an isolated returning node waits; status
reports `node.initialization=initializing` until initialization completes, then `ready`. Liveness
and metrics remain available, while `/readyz` returns 503 until initialization finishes, a
leader is known and the node has [loaded the committed graphs](control-plane.md#the-registry-view).
Policy-dependent commands, session attachments, resource transfers and configured
HTTP intake refuse work until the live publication is known, the local committed record has caught
up, and initialization has registered its owners. No stale local record supplies startup policy. A durable command retains its execution reference and receives a nonterminal `OutcomeUnknown(NotYetAuthoritative)` during this wait, so reconnecting cannot turn an earlier committed result into a failure.
Discovery waits for a live publication or the first stop request, including a typed join refusal;
shutdown cancels the wait and retains that refusal through cleanup. During a whole-cluster restart,
peers start concurrently: each returning node needs another process's live publication before it
can finish startup.

Only the first bootstrapping node supplies parameter seed flags; another node given them
refuses startup. Changes validate the transition at commit: existing Models must fit a lowered
cap, the parameters' own relationships must still hold, and every admitted node's drain and
shutdown budgets must still hold the domain drain and entity-gate budgets. Apply committed changes
live. Rebuild an owner that captures settings at construction over its existing storage. The
current record changes no OpenRaft construction setting: heartbeat and election timing remain
prerequisites. Committed and running revisions are published together, and delayed observations
cannot move them backward.


Outward TLS algorithms are ordered-list cluster parameters. Both bootstrap defaults are `fips`:
`--outward-tls-cipher-suites` (`NERVIX_OUTWARD_TLS_CIPHER_SUITES`) and `--outward-tls-key-exchange-groups`
(`NERVIX_OUTWARD_TLS_KEY_EXCHANGE_GROUPS`) take comma-separated exact names or aliases. After bootstrap use
`ALTER CLUSTER SET OUTWARD_TLS_CIPHER_SUITES = ('fips'), OUTWARD_TLS_KEY_EXCHANGE_GROUPS = ('fips');`.
Aliases resolve in place and duplicate algorithms keep their first position. The complete resolved
pair validates at commit and is installed live for new handshakes; established connections keep
their negotiation. `DESCRIBE CLUSTER` and the settings log show resolved committed/running lists.
The [cryptography chapter](cryptography.md#outward-tls-policy) owns membership, exact spellings,
validation and the inventory of TLS stacks the policy governs. The interconnect's algorithms are a
[fixed contract](cryptography.md#interconnect-tls) that no setting reaches, because nothing a node
needs to reach the cluster depends on a cluster parameter. Protocol versions and signature schemes
have no additional cluster parameter.

The `fips` alias selects a list of TLS algorithms. FIPS image qualification reviews the shipped
image and Nervix-owned services. Customers assess the settings and peers used by their connectors.
See [Customer connector uses](cryptography.md#customer-connector-uses).

## Fixed Values And The Source Ratchet

A wire format, RFC, persisted layout, ABI or invariant can fix a value. Its exact constant
declares the reason, gated by the analysis configuration:

```rust,ignore
#[cfg_attr(nervix_lint, nervix::constant(fixed, reason = "the frame ABI stores its tag in four bytes"))]
const TAG_BYTES: usize = 4;
```

The compiler accepts this contract on a constant, including an associated constant, with the
`fixed` kind and one nonempty reason. Duplicate, malformed and misplaced contracts fail. The
source scanner validates the gate before excluding a constant, including inactive code. The
reason remains reviewed evidence; neither parser nor compiler proves its prose true.

An embedded library's own default can fix a value as well. Nervix sets every bound a library would
otherwise choose itself, and unless how Nervix drives the library on one path calls for another
value, that bound's default is the library's own at the release Nervix pins, with the release and
the library's name for the default as its reason. A path departs from it only for a reason of its
own, as the interconnect does for its small DATA frame budget, never for ingestors or emitters in
general. A setting that exists stays configurable; only its default moves from the library into
Nervix, as the native client's and the gRPC listener's HTTP/2 settings took h2's values. A
dependency upgrade that moves a library default revises every Nervix default copied from it. The
interconnect's HTTP/2 connections take three such values from h2: five seconds of memory for each
stream a node reset, at most twice the streams a peer may open at once and at least 50 such streams
remembered, and a 4,096-byte HPACK header table ([Declared Transport
Policy](interconnect.md#declared-transport-policy)).

The one-minute and fifteen-minute metric EMA windows, their decay conversion, the steps of the
percentile windows, the unit and precision of the HDR histograms that metric snapshots carry, the
published histogram buckets and the published connector-interaction duration buckets are fixed
observation contracts. Their declarations carry the fixed reasons in the metric owners; they are
not node settings. The current resolution is documented in
[Metrics And Observability](metrics-and-observability.md#connector-interaction-metrics).

The per-session bounds of the [client session protocol](client-session-protocol.md) (requests in
flight, producers, consumers and batch credit), the chunk bounds both peers of a stream check, the
process exit statuses and the forced-exit report bound of [Shutdown](shutdown.md#exit-status), the
[phi threshold and sampling window of the gossip failure
detector](interconnect.md#how-gossip-judges-a-peer), and the absence markers of packed atomic
encodings are fixed the same way, each at its owner. A memory charge that mirrors a buffer sized by
`--execution-bulk-chunk-bytes` derives from the resolved bulk chunk rather than repeating its
default.

The shared session codec in `nervix-client-wire` fixes the WebSocket close codes RFC 6455
assigns, the frame header and the table and traversal budgets of rule F-3 of the
[Client Implementation Manual](client-implementation-manual.md#frames), the envelope bounds and
table depths the session schema's frame layouts fix, and the 64 KiB below which its gRPC decoder
copies a frame out of the read buffer (rule F-9). It takes each session limit's default and bounds
from that limit's own setting definition rather than restating them.

Fixed values that must agree have one definition, and the others derive from it or are checked
against it when the code compiles. Every wait, cadence, grace and deadline a derivation divides
from a positive budget floors at the shortest positive duration, one nanosecond, which
`nervix-models` defines once for the vocabulary, the interconnect and the runtime. The longest
wait a client takes, one day, bounds the Rust client's deadlines and backoffs, a host library's
cancellation token and every web console wait, and the token also takes the Rust client's
shortest deadline, one millisecond. The largest restore chunk, 256 KiB, is one value as well:
`nervix-client-wire` applies its rule, the smaller of it and half the session frame, for the Rust
client and the console alike, and the console's restore frame capacity is counted in it. MQTT's
largest packet derives from its largest Remaining Length and its largest fixed header. A job whose
memory its caller cannot charge up front, such as a compilation whose library keeps the code it
generates, takes the executor's admission token, one byte of its memory class: the least charge
that still waits in the class's order, where a charge of nothing never waits.

The `nervix::hidden_tunable` compiler diagnostic enforces this section. It refuses a numeric
constant of a governed type, such as `Duration`, an unsigned or signed integer, `f64`, `NonZero`
or `ByteUnit`, that is neither a setting definition's default, a class group's default nor a
fixed constant, and a numeric literal that chooses a duration, a capacity, a channel capacity or
a permit count anywhere else. Tests, benchmarks, examples, tooling and the arbitrary, benchmark,
model-harness and test-environment crates are outside it. A value kept outside a setting while its
owner designs the carrier carries a narrow, reason-bearing expectation on that one declaration or
operation, naming its repair task; the connector values that belong to a connector's Plexus
surface and the web console's timings are retained this way.
[Hidden Tunables](architecture-enforcement.md#hidden-tunables) owns what the rule recognizes, how
it resolves types and callees, and which compiled configurations it sees: like every compiler rule,
it judges only code a declared configuration compiles, and it does not discover implicit library
defaults.

## Names And Observability

Options, their environment variables and cluster-parameter keywords are named as
[Option Names](#option-names) states. Durations and sizes use the existing human-readable forms. The
[nervix-server Reference](nervix-server-reference.md) is the help output, whose names and defaults
come from the declarations.

Startup reports resolved settings with credentials and sensitive material redacted: the
`starting nervix server` line at `info` names the Raft heartbeat and the election timeouts derived
from it, the gossip interval, the clock-skew tolerance, the memory limit with where it came
from, and the storage key source as `file <path>`, `inline (redacted)` or `none`. Before it,
`the native runtime capacity was resolved` reports the runtime's worker threads, permits and stack
size, and as each listener starts it reports the service and the address it bound, such as `the
client-session gRPC server is listening`. In these startup lines and in the records
[Shutdown And Recovery](shutdown.md) lists, a key that carries a setting's value is the name of the
option it comes from in snake case, such as `node_data_directory`, `runtime_state_replica_count`,
`execution_thread_stack_bytes`, `shutdown_timeout` and `shutdown_task_grace_period`. A value
resolved from several options, or derived from them, is named for what it is:
`client_session_grpc_server_listen_addr` is the session server's HTTP or HTTPS listen address by
its transport mode, and `blocking_pool_thread_ceiling` the blocking pool's derived thread ceiling.
Gossip exposes per-node prerequisites and the running committed revision. `DESCRIBE CLUSTER`
shows each live node's prerequisites and the timings that differ from the leader's, and
`nervix_cluster_timing_drift_nodes` counts those nodes. Committed parameters and capability
records, once a node announces them, are reported beside the running values they govern, with the
effective negotiated bounds. Refusals identify the setting and failed relationship without
disclosing secrets. Connector-specific values remain in their owning manual and
[Connector Contract](connector-contract.md).

## Verification Boundary

The executor's `BlockingCapacity` owns `Setting<ConnectorBlockingPermits>` with class
`NodeCapabilities`. Startup resolves it with the detected CPU capacity before constructing the
runtime. Both explicit and derived limits are checked against the primitive's maximum permit
representation. Verification checks both the reported configuration and that the consensus lane
and plain I/O can progress when a connector permit is held.

The interconnect's bulk receive window is `Setting<BulkReceiveWindow>` with class
`NodeCapabilities` inside `PeerReceiveSettings`, resolved against the supplied executor before
transport construction. Its one default is 1 MiB, the HTTP/2 window each
stream of a bulk connection grants its sender. `--interconnect-bulk-receive-window` overrides it.
The value must be nonzero and at most the 2^31-1 bytes HTTP/2 can advertise for a window; the
definition checks both. The connection's concurrent bulk transfer streams are derived directly from
how many windows fit Data and the Transfer Extra, up to HTTP/2's connection window limit.
Before sending a request, Nervix admits the advertised window and the stream's working buffers
together. The node refuses startup unless its Transfer Extra can hold one receive window, one
incoming chunk and one 64 KiB storage segment while leaving room for one outgoing chunk. The
refusal reports the extra, window and chunk settings to adjust.

A Kafka consumer's single control-operation turn is an ordering invariant rather than an
operator capacity. Its fixed constant states that a cancelled native mutation cannot be
overtaken by the next operation. The ingestor control-call budget is the external client's
`socket.timeout.ms`; [Connector Contract](connector-contract.md) owns that per-system value.

The licensing stop's forced ending, `LICENSING_STOP_ENFORCE_AFTER`, is 60 seconds and a fixed
constant, never a setting, flag or clause. It is a licensing restriction rather than a tunable: a
temporary license is not meant to serve real traffic, and the cluster must be stopped one minute
after its expiry. No test build shortens it. See [Stopping A
Domain](./domains-and-time.md#stopping-a-domain).

Sentry's 1,000,000-byte event limit is a fixed external ingestion contract. The connector
vocabulary declares its one constant; [Sentry's event contract](emitters.md#sentry) defines which bytes
count toward the limit.

`Setting<D>` copies or compares a resolved value when its semantic value supports those
operations, without imposing value traits on the definition marker. Generic debug formatting
identifies the declaration; the owning settings renderer controls value exposure and redaction.

The declaration API has value, default and relationship tests plus paired Rustdoc examples.
The `nervix::hidden_tunable` rule has allowed, rejected and resolution-only compiler fixtures with
exact diagnostic spans, and fulfilled, unfulfilled, widened and invalid expectation checks.
The declarations alone add no Cucumber scenario and change no lock or lifecycle
path. Public behavior introduced by an area owner requires its one-node and three-node scenarios
and the concurrency evidence its path needs.

The server's options are covered at their edge and at each owner. Unit tests render durations and
byte quantities, check that every settings option is named by its definition and read from its
environment twin, that help lists each area under its own heading, that an empty command line runs
every definition's default, and that each relationship refuses the node with its owner's typed
error. The registered `node-settings-command-line` Bolero property generates valid settings for
every group, scalar and pre-detection relationships held, and optional capability requests, and
requires them to read back unchanged without losing omission after rendering as
options, along with every duration and byte quantity. Public scenarios start a real
`nervix-server` process with a Raft heartbeat below one millisecond, or another relationship that
does not hold, and observe the refusal naming the settings, and restart a node of a one-node and a
three-node cluster with such a setting, through the harness step that names a setting for one
node, before restarting it with a valid one. Converting and validating the options takes no lock
and adds no lifecycle path, so the deadlock detector has nothing of it to observe.

The relay-capability scenarios preserve both branches, exactly-once output and confirmed
acknowledgements across raised and lowered receive bounds. The oversized-row case observes both
branch refusals before submitting its fitting batch. A producer's first negative acknowledgement
does not establish that every branch buffer has flushed. Controlled examples stagger the branch
buffers' deadlines to exercise that distinction, while keeping the same subsequent delivery and
producer-completion assertions.

The prerequisite record, its compatibility rule, its gossip text and the order `DESCRIBE CLUSTER`
lists it in have unit tests beside the record, and the record's gossip text has a registered Bolero
property that requires it to read back unchanged. A second, `cluster-peer-clock-probes`, requires
the clock probe and every answer to it to read back unchanged through the archive. Public scenarios
on one-node and three-node clusters refuse a joining node whose cluster identity or trust root
differs, or whose Raft heartbeat is outside the bound, and require the refusal to name the
prerequisite and both values; refuse a node that joins through a member it can run beside but not
beside another voter, naming that voter; admit a node whose heartbeat differs within the bound and
show its drift through `DESCRIBE CLUSTER`; and refuse to start a node whose memory limit cannot hold
its budgets. A three-node scenario refuses a returning member that can run beside the voters it
recorded but not beside one admitted while it was away, naming that voter: admitting a voter while
a member is away needs a quorum without it, which fewer voters do not give. Unit tests cover the
leader's judgment of voter runs and candidates, a joining node's handling of its verdict, and the
verdicts' gossip text, whose registered `models-admission-verdicts` Bolero property requires it to
read back unchanged. Interconnect unit tests and the `stale recorded endpoint` case of the
[deterministic interconnect simulation](interconnect-simulation.md) cover the stale route.

Resource-volume checks use the chosen seed before the first commit, and the live publication for
a joining or returning node. Local default resource limits do not refuse a node before it can
learn that policy. The local preflight still measures and validates the restore-staging capability
before opening the database or binding listeners.

### Password Creation Policy

`ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS = 210000;` changes the cost of newly created user
credentials. The setting defaults to 210,000 and accepts 1,000 through 1,000,000: AWS-LC's FIPS
module approves PBKDF2 from 1,000 iterations, and every build keeps to its bounds.
`--user-password-pbkdf2-iterations` (`NERVIX_USER_PASSWORD_PBKDF2_ITERATIONS`) seeds it only at first bootstrap. The
initial user's `--initial-user-name` and `--initial-user-password` (`NERVIX_INITIAL_USER_PASSWORD`)
initialize an uninitialized cluster user directory in one replicated cluster decision. The password
must be inside the
[password profile](cryptography.md#the-password-profile), at least 15 characters and at most 128
bytes, or the node refuses to start. Once the directory is initialized, restarting any node,
joining a node, installing a snapshot, or changing startup settings never recreates a deleted
initial account, adds another user, or resets an existing password or access state.
The value is cluster policy, because every node must honor the same creation promise.
The next `CREATE USER` or `ALTER USER … SET PASSWORD` uses the cost that its admission captures.
Changing the policy preserves existing credentials and the evidence kept by already admitted
commands. `ALTER USER … SET PASSWORD` replaces only the named account's credential. The account
keeps its access status, labels and work, and each server ends earlier sign-ins when it applies the
change. `ALTER USER <name> DISABLE` and `ALTER USER <name> ENABLE` change only the account's access
status; disabling ends the account's sessions on each server that applies the change, and enabling
requires a fresh sign-in. `DELETE USER <name>` permanently removes the account, credential, and
labels together and ends its active sessions; each account is identified internally by a monotonic
immutable account identity so recreating a login name never inherits the former account's work.
See [Cluster User Management](cluster-user-management.md) and [Cluster Users](cluster-users.md).
Verification uses a persisted common work count that never falls below any cost the cluster has
admitted, preserving equal work for enabled, disabled and unknown names across changes, restart and
restore.
Each node draws the salts used for the extra verification work when it starts. The stored salt
and cost in each user's credential continue to determine the actual password check.
[Cryptography](cryptography.md#password-credentials) owns the credential and workload contract.

## State Inspection Capabilities

The runtime declares three local `NodeCapabilities` through `SettingDefinition`, which bound every
[state inspection](state-inspection.md#bounds-and-memory):

| Setting / CLI flag | Environment | Default | Validation |
| --- | --- | --- | --- |
| `state-inspection-max-rows` | `NERVIX_STATE_INSPECTION_MAX_ROWS` | 1024 | Nonzero, at most the 32-bit collection bound |
| `state-inspection-max-sections` | `NERVIX_STATE_INSPECTION_MAX_SECTIONS` | 128 | Nonzero, at most the 32-bit collection bound |
| `state-inspection-read-timeout` | `NERVIX_STATE_INSPECTION_READ_TIMEOUT` | 10s | Positive duration, at most an unsigned 32-bit seconds value |

Defaults and validation belong only to their definitions. CLI values resolve before runtime
construction and round-trip through the runtime argument projection. Each serving node enforces
its bounds; the coordinator also checks session collection and complete reply limits.

`state-inspection-read-timeout` is how long one reply looks for rows, counted from when its read
began. A table read ends its reply there, with the rows it found and a continuation, so a longer
time means fewer replies for a condition that selects few rows of a large state. A reply that has
not brought the read any further by then goes on until it has, because the next one would begin at
the same place. What it waits for on the way, such as memory or an owner that is behind, may each
time take as long as this setting says. A WASM read is refused at that time, after the entries it
has already sent. The serving node's value counts: every page request carries the times its owner
may use, and no transport timeout stands beside them ([Deadlines And
Liveness](state-inspection.md#deadlines-and-liveness)). These capabilities do not change
materialized row delivery, replication or stored snapshot bounds.

The committed parameter carrier stores duration settings as exact `u32` seconds and `u32`
nanoseconds. Their declarations retain the positive bound of `u32::MAX` whole seconds, and their
public values, assignments and bootstrap seeds remain `Duration`. This lossless private layout
keeps the inline consensus record bounded as the policy grows; it adds no per-record allocation.
JSON retains the standard duration projection, and the current archived value validates the
nanosecond coordinate before constructing a setting.
