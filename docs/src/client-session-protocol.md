# Client Session Protocol

*Plexus, the Nervix graph definition language.*

The client session protocol is the public boundary between a client and a Nervix node. It carries
Plexus commands and their outcomes, transaction attachment and inspection, completion and choice
lookups, domain selection and the observations that follow it, row subscriptions, and domain clock
attachments. It also carries producer and consumer batches, resource uploads, backup downloads,
and restore streams. The CLI, web console, Rust client, host bindings, and independent clients in
other languages all speak it.

The protocol owns framing, verification, the session limits, request correlation, cancellation,
typed dispositions, the redirect to the leader, the lifecycle of a session, and delivery of the
unsolicited frames a session receives. The operation behind a request still owns what that request
means: the control plane decides what a command does and when it is complete, the transaction
planner decides what a transaction affects, the resource catalog decides when a version exists, and
the runtime decides what a relay delivers and when a submitted batch completes. A reply is therefore
never more than the statement it makes. Four facts stay distinct at this boundary, and a client that confuses them either repeats an
effect or reports one that did not happen:

- **Bytes transferred.** A frame reached the other side. Nothing about a request follows from it.
- **Work admitted.** The cluster durably recorded a command under its execution identity. The work
  continues whatever happens to the session that sent it.
- **Effects completed.** The command reached its completion boundary, and its terminal outcome is
  retained under that identity.
- **Waiter cancelled.** A client stopped waiting. Before admission nothing began; after admission
  the effect continues and can be recovered by its identity.

This chapter explains why the protocol behaves as it does. The [Client Implementation
Manual](./client-implementation-manual.md) states, as rules, what a client implementation must do.
Each links to the other instead of repeating it. [Command Completion](./command-completion.md) owns
the completion boundary and the retention of execution identities, [Control
Plane](./control-plane.md#replicated-plexus-transactions) owns the transaction lifecycle, [Transaction
Quiescence And Impact Inspection](./transaction-quiescence.md) owns the impact report, [Resource
Versions And Bindings](./resource-versions.md) owns the version lifecycle behind an upload, [Backup
And Restore](./backup-and-restore.md) owns what a backup archive holds, [Domain
Clock](./domain-clock.md) owns the clock a session can follow, [Errors And
Diagnostics](./errors-and-diagnostics.md) owns how typed failures become diagnostics, and [Shutdown
And Recovery](./shutdown.md) owns the phases of a node stop.

## A Boundary Separate From The Interconnect

Clients never speak the [Cluster Interconnect](./interconnect.md), and nodes never use the session
protocol to talk to each other. The two boundaries answer different questions and are built
differently:

| | Client session protocol | Cluster interconnect |
| --- | --- | --- |
| Peers | Untrusted clients acting for a registry user | Cluster nodes holding certificates from the cluster CA |
| Authentication | Basic credentials of a registry user on every call or upgrade | Mutual TLS 1.3 with one node identity URI per certificate |
| Listeners | The session gRPC listener and the console listener of every node | One interconnect listener per node |
| Encoding | FlatBuffers frames verified against one public schema | Bounded `rkyv` control archives and Arrow IPC relay bodies |
| Payload of a relay | Typed Row cells, positional against an announced schema | Arrow record batches |
| Identity of work | A request identity per session and a durable execution reference per command | Coordination identities, process epochs, and delivery identities |
| Evolution | One current schema; no version field, negotiation, or fallback | One current wire contract, fenced by a fingerprint at connection setup |

A follower does not forward a client's leader operation over the interconnect on the client's
behalf. It answers with a redirect that names the leader, and the client reconnects there, so every
leader operation arrives at the leader on a session the client itself holds. Subscriptions are the
one path that crosses both boundaries: the relay owner fans a batch out to the subscriber's node
over the interconnect, and that node encodes Row frames for its own sessions.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | `nervix-models` | Execution references, domain, relay, subscription and user names, timestamps, the transaction status, preview identity and impact report, the resource description, and the observed domain clock. |
| Edges | The wire crate, `nervix-client-wire` | The FlatBuffers schema, frame verification and ownership, the session limits, the typed requests, replies, events, transfers and rows the schema describes, the display text of a row, and how frames travel in gRPC and WebSocket messages. It knows no registry, runtime, consensus, parser, Arrow, or client dispatch. |
| Edges | The session service in `nervix-server` | Authenticating a call, one session per transport connection, correlation, the ordered and concurrent lanes, cancellation against admission, typed rejections, reply encoding and transfer, the control and subscription lanes a session's frames wait in, unsolicited events, domain clock attachments, the upload stream, the backup download stream, the restore stream, and carrying a download or a restore over a console WebSocket of its own. |
| Edges | The client traffic record in `nervix-server` | The traffic series of each client listener, resolved once when the service starts, and the operator's record of a call whose credentials did not authenticate it. |
| Edges | The public listeners in `nervix-server` | Taking each connection a public listener accepts, and reporting an accept that failed while the listener keeps accepting. |
| Edges | The Row encoder in `nervix-server` | Binding one subscription generation to the row schema it announces and writing selected Arrow rows into bounded frames. |
| Edges | The session command and transaction adapters in `nervix-server` | Command admission and retained outcomes, and a session's transaction lifecycle, its binding, statement preflight and the replicated commit with the quiescence it recovers from. |
| Edges | Session subscriptions | Creation and deletion, the per-session subscription set, the generation each subscription opens with, its lifecycle, and its filter and sampling. |
| Control plane | The command pipeline and transaction use cases | Durable execution identity, exact recovery, domain mutation ownership, plan fencing, transaction application, impact and inspection, and the completion barrier. |
| Control plane | Backup execution and retained archives | Assembling a backup's archive from one applied revision, retaining it under the backup's execution reference until a download collects it or its retry validity ends, and the bounded stream that sends it. |
| Control plane | Subscription delivery | The delivery of one subscription generation to its session, and the interest lease it holds on its relay. |
| Data plane | Relay subscription fan-out | The subscribers of one relay, the definition they were attached under, and ending every subscriber before a batch of another definition can reach it. |
| Edges | The Rust client, `nervix-client-core` | Connecting, TLS selection, the dispatcher that pairs replies with requests, execution identity across retries, redirect and reconnect, transaction binding and previews, desired subscriptions and their restoration, followed domain clocks, uploads, and backup downloads verified against their summary. |
| Edges | The host session runtime, `nervix-client-host` | What every binding shares: the session runtime a host's thread blocks on, cancellation and deadlines, the classification of every client failure by its report's context, subscription events with bulk column access to their verified frames, domain clock events and the clock of each followed domain with its projections, field descriptions, and the Rust client's producers and consumers with their typed outcomes, settlements and Arrow batches built and read one column level at a time. |
| Edges | The C ABI, `nervix-client-ffi` | The C ABI through which C and C++ hosts drive the host session runtime: the handles a host holds, retains and releases, borrowed frame access, and bulk column copies into memory the host passes. |
| Edges | The Ruby gem, `nervix-client-ruby` | Ruby 3.3+ classes on magnus and rb-sys over the host session runtime: collector-owned objects, released-GVL waits, typed exceptions, immutable owner-retaining `IO::Buffer` views, typed columns and Arrow IPC. |
| Edges | The JVM library, `nervix-client-jvm` | Java 21 classes on JNI: Cleaner-owned handles, independent blocking leases, typed exceptions, owner-retaining read-only direct buffers, bulk column arrays and Arrow IPC. |
| Edges | The Python package, `nervix-client-python` | `nervix_client`, through which CPython hosts drive the host session runtime on pyo3: objects whose lifetimes are Python's, waits that release the GIL, typed exceptions, connection options, columns read as Python values, and Arrow batches exchanged through the Arrow PyCapsule interface. |
| Edges | The web console and the CLI | Consumers of the same protocol with bounded buffers of their own. The console speaks it over its WebSockets: the session, and one per backup download or restore stream, whose archive it verifies or measures itself; the CLI uses the Rust client. |

The server is the composition root: it is the only crate that names the wire crate, the command
pipeline, and the runtime together. The wire crate names neither Arrow nor the parser, so an
implementation in another language needs only the schema. The Rust client additionally names the
language edge, which it uses to split a request into statements and to recognize the statements it
serves itself, such as `USE`; everything it knows about the cluster arrives over the protocol.

The Rust client and CLI declare their edge ownership in gated compiler source contracts. Their
session maps remain client-owned synchronization outside the server record-path acquisition rule.
Server relay subscription fan-out remains recurring data-plane execution under its own source
contracts and holds no repair expectation. The annotations change no session framing,
recovery or delivery guarantee. [Data-Plane Concurrency](./data-plane-concurrency.md#source-contracts)
owns this compiler boundary. [Execution Primitives](./execution-primitives.md) owns the shared
backend selection, portable reference types and declared unmodeled exceptions used by the Rust
client, binding and browser; those build choices change no wire contract.

## Wire Format

An instance placement identity carries an unsigned 64-bit index in the `PlacementUnit` union;
partition indices remain unsigned 32-bit values. Client encoders and decoders preserve the full
instance index when reporting transaction impact and execution placement.

### One Schema, Eight Frame Roots

`crates/client-wire/schema/session.fbs` declares every shape of the public boundary, once. Eight
root files name the table a frame is rooted at and the four-byte file identifier it carries:

| Root | Identifier | Direction | Carried by |
| --- | --- | --- | --- |
| `ClientMessage` | `NXCM` | Client to server | The gRPC `Exchange` stream and the console WebSocket |
| `ServerMessage` | `NXEL` | Server to client | The gRPC `Exchange` stream and the console WebSocket |
| `UploadMessage` | `NXUM` | Client to server | The gRPC `UploadResource` stream |
| `UploadReply` | `NXUR` | Server to client | The gRPC `UploadResource` stream, exactly once |
| `BackupDownloadRequest` | `NXBQ` | Client to server | The gRPC `DownloadBackup` call, exactly once |
| `BackupDownloadMessage` | `NXBD` | Server to client | The gRPC `DownloadBackup` stream |
| `RestoreMessage` | `NXRM` | Client to server | The gRPC `RestoreBackup` stream |
| `RestoreReply` | `NXRR` | Server to client | The gRPC `RestoreBackup` stream, exactly once |

A frame is one finished FlatBuffer that carries its root's identifier and no size prefix. The
transport delimits frames, so a frame never has to describe its own length and a receiver never
parses a length that a peer chose.

A `ClientMessage` holds one request and the request identity that correlates its replies. A
`ServerMessage` holds either a `Reply` to one request or one unsolicited body: a server notice,
leadership, the domain list, the selected domain's snapshot and cluster summary, subscription rows
and the notices about them, a domain clock frame, a producer's admission change or end, or the
ending of the session. An unsolicited body
carries no request identity and never completes a request.

### Verification Before Reading

A receiver verifies a frame once, when it takes ownership of the bytes and before it reads any
field. The frame must fit the session frame limit, hold at least a root offset and identifier, carry
the expected identifier, and pass FlatBuffers verification. Verification bounds every offset and
length, requires every `(required)` field, validates every string as UTF-8 with its terminator, and
limits nesting depth, the number of tables, and the apparent size of the traversal. The table and
traversal budgets scale with the frame being verified rather than with the limit: a frame of `n`
bytes may hold at most `n / 4` tables and may expand to at most eight times its own size, so a small
frame whose offsets alias one another cannot make a receiver walk far more than it sent.

The transaction-operation and impact-reason unions declare their current numeric tags explicitly
in the shared schema. Only declared alternatives are accepted.

Reading then applies the rules the verifier does not know. Every union is required, so the `NONE`
discriminant is never valid. A union discriminant or enum value the schema does not declare is
rejected, and so is an absent optional scalar that a comment requires, a zero where a comment
requires a non-zero value, an empty collection that must not be empty, a vector or string longer
than the session limits, a set that is not in canonical order, and a value the receiver's platform
cannot represent. A receiver never substitutes a default for a rejected value.

Scalars declared `= null` are optional: absent means not provided, and a present zero is a value.
The distinction carries meaning in several places. An append that expects position zero is not an
append that expects nothing, and a float cell holds its value as an optional scalar because a
defaulted field would lose the sign of a negative zero. Other scalars read as their declared
default, zero or false, when absent.

Verified bytes are immutable, and every value the wire crate hands out borrows from them, so no view
reads unverified bytes and no read verifies again. A verified frame pins the buffer it was received
in for as long as it, or any value that keeps it, is alive. The gRPC codec therefore copies a frame
smaller than 64 KiB out of the transport's read buffer, which grows to the largest message the
connection has carried, and takes a larger frame without a copy.

### Session Limits

One set of limits governs a session. The transports configure their message limits from it, so an
oversized message is refused before it is buffered, and every encoder checks each string and vector
against it before the FlatBuffers builder grows, so no Nervix encoder produces a frame that a
receiver holding the same limits rejects.

| Limit | Default | What it bounds |
| --- | ---: | --- |
| Frame | 4 MiB | One gRPC message or one WebSocket binary message. It matches the receive limit gRPC applies by default. |
| Transfer | 64 MiB | One reply reassembled from transfer parts. |
| Nesting depth | 64 | Nested tables in a frame, counting the root as the first level. The deepest structure of the schema that does not recurse, a node coverage in an execution step's affected topology inside an inspection reply, nests 13 tables; the rest is for nested list values and list field types. |
| Collection entries | 262,144 | Entries in one vector. |
| String | 64 MiB | Bytes in one string. |

These are the node capability defaults. Each node advertises its checked values when an
authenticated session opens. A native session carries five positive decimal metadata values on
each `Exchange`, `UploadResource`, `RestoreBackup` and `DownloadBackup` response, before any
ordinary response body is decoded:

| Metadata key | Bound |
| --- | --- |
| `nervix-session-frame-bytes` | Frame bytes |
| `nervix-session-transfer-bytes` | Reassembled reply bytes |
| `nervix-session-nesting-depth` | Nested table depth |
| `nervix-session-collection-entries` | Entries per vector |
| `nervix-session-string-bytes` | String bytes |

Each console session, backup-download and restore WebSocket starts with a `SessionOpened`
`NXSM` frame carrying the same five values, followed by how the node paces the session and the
web console it serves:

| Field | Value |
| --- | --- |
| `snapshot_interval_nanos` | The node's `--session-snapshot-interval`: how often it sends the selected domain's snapshot |
| `command_retry_validity_nanos` | The committed `COMMAND_RETRY_VALIDITY`: how long the cluster recognizes an execution reference from the time it was issued. Absent while the node has not applied the cluster's committed parameters |
| `web_console_request_timeout_nanos`, `web_console_connect_timeout_nanos`, `web_console_retry_backoff_nanos`, `web_console_retry_max_backoff_nanos`, `web_console_restoration_backoff_nanos` | The node's [web console pacing](node-settings.md#web-console-pacing) waits |
| `web_console_restore_frame_capacity` | The restore frames the web console keeps queued on its connection |

Every duration is a count of nanoseconds. Its opening frame fits within the protocol's 1 KiB
announcement bound. The client validates the complete announcement before sending requests or
decoding ordinary session frames, each value through the definition that owns it: a positive
snapshot interval and retry validity within their bounds, web console waits of whole
milliseconds from 1ms through 24 hours, a longest backoff at least each first wait, and a restore
queue the browser can count. Missing, duplicated or invalid native metadata, or an invalid
WebSocket announcement, ends that opening. Every reconnect reads a new announcement from the node
it reaches. The selected limits belong to that exchange: an earlier exchange's reader, queued work
or transfer cannot change a later exchange's bounds. The browser console follows the pacing of the
last opening it read, keeps it across reconnects and uses each value's declared default before its
first opening; an opening without a retry validity leaves the one it learned before.
[Web Console](client-tools-web-console.md) describes what each value paces. Native sessions carry
no pacing: a native client's waits are its own local options.

Native upload and restore requests offer all five bounds in request metadata. The client captures
the last announced values with its channel and can stream immediately under that complete offer.
After authentication, the server checks the offer against its immutable current limits before
reading any body frame. A match retains the existing streaming cadence and chunk sizes, with
exactly one terminal response message. A mismatch admits no input and returns `FAILED_PRECONDITION`,
`nervix-session-bounds-changed: 1`, and the five current response values. The client retries the
same logical identity and archive under those checked values. That refusal does not erase
uncertainty from an earlier attempt. A malformed refusal or an accepted response that announces
different bounds cannot establish the outcome of an already handed-over body.

The download request is a bounded execution reference and fits the
fixed 1 KiB opening envelope; its response uses that call's own announcement, even when the channel
reaches a different rolled node. Each companion therefore installs its own checked bounds.

The native client installs the announced frame limit in tonic before polling the response body.
Its encoder, verifier, transfer assembly and retained subscription frames use the same checked
limits. The announcement adds no request round trip or per-frame settings lookup. The wire crate
refuses a configuration whose
frame limit is outside 1 KiB to 256 MiB, whose transfer limit is below the frame limit, whose
nesting limit is outside 16 to 128, or whose string limit exceeds the transfer limit. The upper
bounds keep the verifier's budgets representable in the 32-bit address space of the browser build,
and the nesting bound caps the stack a hostile frame can make the verifier and the decoders use.

### Replies Larger Than One Frame

A reply may be larger than one frame; a rendered transaction report is the usual case. The server
encodes the complete reply once, from one read of its state, and cuts that single frame into
`TransferPart` replies. The parts of one reply share its request identity and its total size, arrive
in order with contiguous offsets starting at zero, and each carries a non-empty chunk. The client
joins them and verifies the result as a frame of its own, under the transfer limit, which must hold
a `Reply` to the same request whose body is not itself a transfer part.

A transferred reply is therefore exactly as trusted as one that fit a frame. It is never delivered
truncated, and it can never mix two reads of the server's state. Parts of one reply stay in order,
but other replies and unsolicited frames may arrive between them, which is why a client keeps one
reassembly per request identity. A reply above the transfer limit is not sent at all: the request
receives the typed rejection `ReplyTooLarge` instead. A reply that carries an impact report is
encoded through the bounded executor under Commands, inline while its charge is at most
64 KiB and behind the control semaphore above it. Held control permits hold the reply back until
one frees; the request receives `ServerBusy` only when the executor does not run the encoding,
because the node is stopping or the job failed, which is safe to repeat because such a
reply belongs to a request that changes nothing.

### One Current Form

The protocol has exactly one current form. Frames carry no version; a session announces its
operational limits without selecting another schema,
and neither side keeps a compatibility reader for an earlier schema. A changed shape is a
coordinated change of the server, the Rust client, the binding, the console, the conformance
clients, and the corpus in one commit. A peer built against another schema meets the ordinary
verification and reading rules: an undeclared request kind is rejected as `UnsupportedRequest`, an
undeclared enum value as `UnsupportedValue`, and a client rejects a server discriminant it does not
know rather than skipping it.

The conformance corpus in `crates/client-wire/conformance` pins the bytes the Rust encoder writes
for a set of requests, replies, and events chosen to reach what live traffic does not, such as
extreme values, nested lists, every refusal of a domain clock attachment, and every kind of part a
streamed `DESCRIBE` sends before its one terminal outcome, together with `corpus.report`, the
reading of those bytes that every other reader must reproduce.
`just test-client-wire` checks that the checked-in bytes are exactly what the encoder writes, and
`just update-client-wire-corpus` regenerates them for review. The report prints an enumerated value
by its schema name, so a reader that lost a value or took it for another prints a different report.

The registered client representation properties also compare complete generated current values
through the production codecs. Separate targets verify malformed bytes under fixed limits; Arrow
properties compare selected logical values and validity with decoded Row cells, using float bits
and explicit redaction, while binding properties check column copies and retained frame lifetime.
The [client representation coverage map](https://github.com/nervix-io/nervix/blob/main/tests/client-representation-coverage.md)
records their schema coverage and ownership boundaries. Both ordinary corpus replay and
sanitizer-backed fuzzing run the same assertions through the
[property target inventory](./property-testing-and-fuzzing.md#target-and-representation-register).

## Transports, Endpoints, And Authentication

Every live node runs both client listeners. Neither depends on leadership or placement, and both
close only when the node begins to stop. An accept that fails closes neither: the listener reports
the failure and accepts the next connection, as
[Stop Requests](./shutdown.md#stop-requests) describes for every public listener.

Configured `HTTP ENDPOINT` and `WEBSOCKETS ENDPOINT` ingestors use the server's VHOST listeners on
every live node. Their codec payloads and configured WebSocket signaling follow the
[endpoint ingestion contract](ingestors.md#http-endpoint-and-websockets-endpoint), independently of
the session framing and attachment recovery described here. Endpoint `MODE ACK` reuses the client
submission outcome labels in an HTTP JSON response or a signaling frame; it has its own per-node
response window and absolute ACK deadline. `MODE NO ACK` confirms HTTP admission with 202 and sends
no per-frame graph acknowledgement on WebSockets.

### Native gRPC

Native clients reach the gRPC service `nervix.session.Session`, which serves four methods and
answers every other path with `UNIMPLEMENTED`:

| Method | Shape | Frames |
| --- | --- | --- |
| `/nervix.session.Session/Exchange` | Bidirectional stream | `ClientMessage` frames answered by `ServerMessage` frames. One call is one session. |
| `/nervix.session.Session/UploadResource` | Client stream | `UploadMessage` frames answered by exactly one `UploadReply` frame. One call is one upload. |
| `/nervix.session.Session/DownloadBackup` | Server stream | One `BackupDownloadRequest` frame answered by `BackupDownloadMessage` frames. One call is one download. |
| `/nervix.session.Session/RestoreBackup` | Client stream | `RestoreMessage` frames answered by exactly one `RestoreReply` frame. One call is one attempt of a restore. |

Each gRPC message holds exactly one frame, delimited by gRPC's own length prefix. The messages are
not protocol buffers, and no generated gRPC service code is involved: the codec hands the frame
bytes to the transport unchanged and verifies what it receives. The server speaks HTTP/2 only,
accepts no message compression, and sets gRPC's message limits to the frame limit, so a message
above it is refused before it is buffered.

The listener serves plaintext HTTP/2 on `--client-session-grpc-server-http-listen-addr`
(`NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_LISTEN_ADDR`, default `127.0.0.1:47391`). It advertises
`--client-session-grpc-server-http-advertise-addr`
(`NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR`), or the listen address when that is unset.
`--client-session-grpc-server-transport-mode https`
(`NERVIX_CLIENT_SESSION_GRPC_SERVER_TRANSPORT_MODE`) serves the listener over TLS on
`--client-session-grpc-server-https-listen-addr` instead and advertises
`--client-session-grpc-server-https-advertise-addr`. HTTPS requires
`--client-session-grpc-server-tls-cert` (`NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_CERT`) and
`--client-session-grpc-server-tls-key` (`NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_KEY`), naming the
operator's PEM certificate chain and private key. The first certificate is the server's leaf and
must cover the advertised hostname or IP address. Every node needs its own reachable advertised
address and provisioned identity. The Kubernetes deployment runs the listener in plaintext mode.

The node validates the complete identity at startup, before opening its stores or listeners.
Missing material, unreadable files, unusable PEM and mismatched keys fail startup with a typed
cause; TLS files supplied in HTTP mode are refused. The node reads the certificate and key again
only when SIGHUP asks it to [reload its files](node-file-reload.md), and presents
a renewed pair to every handshake after the reload applied it, without a restart; a session already
established keeps the identity it negotiated, and a pair that fails its checks leaves the listener
presenting the one it had. Client trust remains explicit: the native client uses the supplied CA,
while the browser uses its own trust store.

Native listeners, console TLS and HTTPS VHOSTs capture the committed outward cipher/group policy
for each new handshake. Changes apply without restarting them; established sessions retain their
negotiation and loaded identity. `DESCRIBE CLUSTER` exposes resolved committed and running lists.
Native client-core, the CLI and native bindings use `nervix-crypto`'s explicit `fips` provider by
default, independently of an embedding host's process provider. They are clients rather than members
of the cluster's policy authority. Browser TLS remains the browser's choice. The interconnect has
its independent fixed provider, unaffected by outward algorithm changes.
[Cryptography](cryptography.md#outward-tls-policy) owns exact names, aliases, defaults and governed
connector paths; certificate trust and provisioning remain as above.

### Console WebSocket

The web console reaches the same session engine over a WebSocket, `GET /console/ws` on the console
listener: `--web-console-listen-addr` (`NERVIX_WEB_CONSOLE_LISTEN_ADDR`, default `0.0.0.0:47420`),
and optionally a TLS listener, `--web-console-https-listen-addr` with `--web-console-tls-cert` and
`--web-console-tls-key`. Each binary message holds exactly one frame in either direction and nothing
else: no size prefix, never two frames, never part of one. Ping, pong, and close messages belong to
the WebSocket connection and never carry a frame.

`--web-console-advertise-addr` names the externally reachable host and port. Its advertised scheme
is HTTPS when the HTTPS console listener is configured and HTTP otherwise. Without an explicit
address, the HTTPS listener's address is preferred. The certificate and key are loaded at startup
and read again only when SIGHUP asks the node to [reload its files](node-file-reload.md);
a renewed pair reaches every handshake after the reload applied it, without a restart. Console
HTTPS configuration is independent of native gRPC TLS configuration.

The console session is served only by the leader. A console session whose node observes that another
node leads is ended with a `SessionEnding` whose reason is a `LeaderRedirect` naming the leader's
advertised console endpoint, at once when the session opens on such a node, and the console
reconnects there. While its node knows no leader, during an election, or while discovery has not
established the leader's console endpoint, the session stays open, also when it opened then, and
`LeadershipObserved` tells the console so. It is told again when its own node leads. An election
therefore ends a console session with one redirect, straight to the node that won, or leaves it open
when its node leads again.

The console listener serves three WebSockets, each carrying one kind of call with exactly the
frames its gRPC method carries:

| Path | Call | Frames |
| --- | --- | --- |
| `GET /console/ws` | The `Exchange` session | `ClientMessage` frames answered by `ServerMessage` frames. One connection is one session. |
| `GET /console/backups/download` | One `DownloadBackup` call | One `BackupDownloadRequest` frame answered by `BackupDownloadMessage` frames, then a normal close. |
| `GET /console/backups/restore` | One `RestoreBackup` attempt | `RestoreMessage` frames answered by exactly one `RestoreReply` frame, then a normal close. |

A frame of another call's root fails verification and closes the connection with `1007`. A download
connection takes exactly one request: another data message after it closes the connection with
`1008`, and a close or a failed connection stops the download before it sends another frame, which
releases only its own hold on the archive. Any node serves a download and a restore, and each
answers from its own role exactly as its gRPC method does: a node that does not retain the archive
and is not the leader answers a download with a redirect, and a restore sent to a follower is
answered with a redirect outcome.

A WebSocket client cannot half-close a stream the way a gRPC client does: once it sends a close, it
reads nothing more. A restore over the console WebSocket therefore ends with the chunk that
completes the size its start declares, and the connection stays open for the reply. A close or a
failed connection before that chunk ends the attempt in transport, which changes nothing and
releases what the leader staged for it. A frame the restore cannot read, such as a chunk before the
start or a second start, ends the stream at that frame, and the restore refuses it without reading
further. The server closes with `1011` the rare answer it cannot fit into a frame.

The console has no upload stream: it uploads a resource through its own HTTP path,
`/console/resources/upload`, where the leader builds the archive from the files it receives, as
[Resource Versions And Bindings](./resource-versions.md#assignment) describes. How the console
sends an upload again is described with the [Resource Uploads](#resource-uploads) contract.

### Authentication

Both transports authenticate a registry user with Basic credentials before any frame is read. A gRPC
call presents `authorization: Basic <base64(user:password)>` metadata, on every call, and a call
that fails authentication ends with `UNAUTHENTICATED`. The console upgrade presents the same
credentials in an `Authorization: Basic` header or, because a browser cannot set headers on a
WebSocket, as the `auth` query parameter; a failure answers `401` with a `Basic` challenge and never
upgrades. `GET /console/auth` checks credentials without opening a session. Passwords are verified
against typed PBKDF2-HMAC-SHA-512 credentials held in consensus ([Password Credentials](cryptography.md#password-credentials)), behind the node's password semaphore under a 64-byte verification-buffer charge. Stored iteration counts are validated before admission; the committed creation default is 210,000 and the accepted upper bound is 1,000,000. The semaphore admits only password
work, so neither data-path work holding every one of its permits nor saturated data or bulk work
delays a login, and concurrent attempts wait for its permit in turn. A node whose password semaphore
admits no more work, because the node is stopping, answers `UNAVAILABLE`, or `503` without an
upgrade on the console: the
credentials were not judged, so the attempt neither establishes failure pacing nor clears an
existing quota, and the same credentials may be presented again.

An authenticated opening announces the applied revision that installed its credential. gRPC
uses `nervix-credential-revision` response metadata. WebSocket openings carry `credential_revision`
in `SessionOpened`. Automatically opened gRPC calls send the original revision in the same
metadata, and a console HTTP upload can send it in the corresponding header. A browser checks the
revision on every WebSocket before sending commands, restoring observations or streaming an archive.
A caller checking a sign-in can supply `credential_revision` to `GET /console/auth`.

Changing a password or replacing one during cluster restore publishes a new credential identity.
Each node ends calls that used the superseded identity when it applies the change. A sign-in that
finishes verification under a superseded credential is refused, and other accounts stay connected.
Even setting the same password requires fresh sign-in. A reading session receives
`SessionEnding(AuthenticationRevoked)`. The answer to its own password change can precede that
ending. The server stops other protected output, including queued frames it still owns.

An active gRPC companion call ends with `UNAUTHENTICATED` and `nervix-authentication-status: revoked`.
A console companion WebSocket can close with the application code `4401`, and a console HTTP upload
ends with `401`. The HTTP response carries `nervix-authentication-status: revoked` when the upload
might already have been admitted. Recover an uncertain outcome with the same execution reference
or upload identity after signing in again. Accepted work keeps its original owner. A
transport that lost the ending cannot reattach old observation handles just because a new sign-in
would accept the same password.

Every presented name shares one failure quota on its node across the client transports, whether
the name identifies a user or is unknown or invalid. Valid names use their canonical lower-case
identity; invalid spellings are compared without ASCII case distinctions as well. A judged
refusal establishes a ten-attempt bucket and consumes one slot. Slots replenish at ten per second.
Later attempts take a slot before credentials work; overlapping attempts that began before the
first refusal take their slot after their failed verification. A successful authentication clears
that name's pacing. A slot receipt belongs to the bucket it paid; if success or full recovery
replaces that bucket before verification finishes, a refused attempt pays the fresh quota.
One name's traffic never evicts another name's outstanding quota.

Every name costs the node the same work. Credentials whose name names no user, or cannot name one,
perform the same verification and padding workload as a known name, under the same charge, before they are refused. The immutable user publication carries the largest admitted cost, so changing the creation policy or restoring a credential cannot make an unknown name cheaper than an existing user. Neither the answer nor when it arrives tells an unknown
user from a wrong password, and a node whose credentials class cannot take that hash now answers
`UNAVAILABLE` or `503` for an unknown user as it does for a known one. Repeated refusals use the
same quota and ordering for both. Failure state retains one bucket per name, creates a bucket only
after a judged refusal, and reclaims fully replenished buckets as later attempts arrive. Its size
follows the largest burst-recovery working set and live attempts rather than all names ever
presented to the node.

Credentials a listener judged and refused are logged at `warn` as `client authentication failed`,
with the listener as `transport` and the address the call came from as `peer`. The record never
carries the user name or the password the call presented, because a name an operator did not
create can be a password typed into the wrong field. A call that presented no readable credentials
is logged at `debug`. Every attempt is counted on the node that judged it, in
`nervix_client_authentications_total` by outcome; see
[Client Traffic](./metrics-and-observability.md#client-traffic).

Authentication establishes who owns what a session does: its transaction binding, its execution
references, its subscriptions, and its uploads. It is the only access control. Every authenticated
user may run every command in every domain; ownership decides only who may attach and inspect a
transaction, and scopes execution references and upload identities to their user.

### Transport Failures

A failure of the framing ends the connection, because nothing after it can be trusted. Everything a
well-formed frame can get wrong is answered inside the session, as a typed reply to the request it
names.

| Failure | Native gRPC | Console WebSocket |
| --- | --- | --- |
| Credentials missing or wrong | `UNAUTHENTICATED` | `401`, no upgrade |
| Credentials the node could not verify now | `UNAVAILABLE` | `503`, no upgrade |
| Message above the frame limit | `OUT_OF_RANGE`, refused before buffering | Close `1009` |
| Message that is not a valid frame, or a frame of another call | `INTERNAL` | Close `1007` |
| Text message | — | Close `1003` |
| A second request on a download | — | Close `1008` |
| The node began to stop, during an upload | `UNAVAILABLE` | — |
| The node began to stop, during a download or a restore | `UNAVAILABLE` | Close `1001` |
| Frame without a valid request identity | `SessionEnding` with `ProtocolViolated`, then the end of the stream | The same `SessionEnding`, then a normal close |
| Graceful session ending by the server | `SessionEnding`, then status `OK` | `SessionEnding`, then a normal close |

The ending describes the session. Each request's outcome comes from its own reply. See
[Node Stop And Restart As A Client Observes Them](#node-stop-and-restart-as-a-client-observes-them)
for what the client recovers when a node stops.

## Requests, Lanes, And Cancellation

### Request Identity Versus Execution Identity

Every `ClientMessage` carries a request identity: a non-zero 64-bit value the client chooses and
never reuses within the session. Every reply to that request is a `Reply` naming the same identity,
and a request receives exactly one terminal reply, delivered whole or as transfer parts. The
identity exists only to pair replies with the request waiting for them. It is scoped to one session,
which is one gRPC `Exchange` call or one WebSocket connection, and a new session starts over.

A command's execution reference is a different identity with a different purpose. It names the
command's effects durably, across retries, redirects, reconnects, leader changes, and full restarts,
and it outlives every session that carries it. A retry after a lost reply is a new request, with a
new request identity, that repeats the same execution reference. Confusing the two breaks both
guarantees: repeating a request identity cannot recover an effect, and minting a new execution
reference for a retry can apply an effect twice.

### Which Replies Answer A Request

A request is answered by its own outcome, by `RequestRejected`, which can refuse any request, or by
`RequestCancelled`, which ends a request a cancellation reached before its outcome. A
`CancelRequest` is answered at once, so nothing cancels it, and neither a producer's credit request
nor a submitted batch can be withdrawn, so `RequestCancelled` never answers any of them.

| Request | Its outcome |
| --- | --- |
| `CommandRequest` | `CommandOutcome` |
| `SuggestRequest` | `SuggestOutcome` |
| `ChoiceLookupRequest` | `ChoiceOutcome` |
| `ListDomainsRequest` | `DomainList` |
| `SelectDomainRequest` | `DomainSelectionOutcome` |
| `AttachTransactionRequest` | `AttachOutcome` |
| `InspectTransactionRequest` | `InspectionOutcome` |
| `SubscribeRequest` | `SubscribeOutcome` |
| `UnsubscribeRequest` | `UnsubscribeOutcome` |
| `CancelRequest` | `CancelOutcome` |
| `AttachDomainClockRequest` | `DomainClockAttachOutcome` |
| `DetachDomainClockRequest` | `DomainClockDetachOutcome` |
| `OpenIngestorRequest` | `OpenIngestorOutcome` |
| `ProducerCreditRequest` | `ProducerCreditOutcome` |
| `SubmitBatchRequest` | `SubmissionOutcome` or a sequence of `SubmissionRowsPart` replies |
| `CloseIngestorRequest` | `CloseIngestorOutcome` |
| `OpenEmitterRequest` | `OpenEmitterOutcome` |
| `ReadEmitterBatchRequest` | `ReadEmitterBatchOutcome` |
| `SettleEmitterBatchRequest` | `SettleEmitterBatchOutcome` |
| `CloseEmitterRequest` | `CloseEmitterOutcome` |

A matching request identity alone does not make a reply the answer to its request. A reply of any
other kind under the identity of a request that waits for its reply is a protocol violation. The
client checks the reply's kind before it applies anything the reply carries. On a violation it
stops reading that session, interrupts every request still waiting on it, and keeps each command
among them uncertain under its own reference. It adopts no subscription, clock attachment,
producer, transaction or redirect from the reply. The Rust client recovers each interrupted request
as after any other lost session: it repeats a command under its original reference on a restored
session, or reports `UncertainCommand` with that reference when recovery cannot finish. An `UPDATE ...
STATE` [has no recorded outcome](#what-is-recorded), so the client reports it as uncertain without
repeating it. A reply whose request no longer waits, because its caller stopped waiting, is not this
violation: it completes no request, and the reader still follows the subscription, clock or producer
it opens, as it does for every late reply.

### Progress Reports

A client that bounds how long it waits for a request asks the server to report while it still
serves the request. `ClientMessage.progress_interval_ms` names how often, in milliseconds, at least
100; a request without it asks for no reports, and a shorter interval is refused with
`RequestRejected` as an invalid request. From when the session takes the request until it queues
the request's terminal reply, the session sends a `RequestProgress` reply under the request's
identity at that interval, whichever lane serves the request and however long it waits there,
including behind another request in the ordered lane. While the request's command waits for an
operation that has no time limit of its own, such as a `STOP` or a `SYNC`, each report carries that
`WaitingOperation`: its id, its kind and since when it waits. The session sends the first such
report as soon as the command begins to wait, without waiting for the interval. A report completes
nothing: the request's terminal reply still follows it. The client restarts its wait for the request
at each report, so a request the server keeps serving for longer than the client's own deadline is
still answered, while a server that stops reporting, a session that ends and a transport that breaks
still end the wait as they would without reports. A report queued just before the request's
terminal reply can arrive after that reply, so a client ignores a report for a request it no longer
waits on; such a report is never the violation above.

### Two Lanes

A session serves each request on one of two lanes:

- **The ordered lane** serves the requests that change the session or may change the cluster:
  commands, transaction attach, subscribe and unsubscribe, domain clock attach and detach, and
  producer and consumer opens. They
  run one at a time in the order the client wrote them. A mutating command never overtakes the
  command written before it, and a subscription never opens before the command that created its
  relay has completed. Every command runs on this lane, including a `SHOW` or `DESCRIBE`, so within
  one session a read command waits behind a command that is waiting for its completion boundary.
- **The concurrent lane** serves the requests that only read the session: completion suggestions,
  choice lookups, listing and selecting domains, and transaction inspection. Each runs as its own
  task beside the ordered lane, from the view of the session that the ordered lane last published,
  so a long command never delays a completion, an inspection, or a domain request. Their replies can
  arrive in any order. Selecting a domain changes only which domain's observations the session
  receives.
- **Operation commands** are the one kind of command the concurrent lane serves. A command whose
  source begins with `CANCEL` or `ENFORCE`, holds that one statement alone and names no transaction
  position ends the wait of another command and changes nothing of the session, so it runs beside
  the ordered lane: a session can end the wait of its own command. It overtakes the commands written
  before it, so it is sent once the operation it names is known to wait. In a batch with other
  statements it keeps its place on the ordered lane.

A consumer open waits for no node memory, so it holds the ordered lane only while the node that
executes the emitter attaches the consumer, within the consumer open timeout
([Emitter Consumers](#emitter-consumers)); ending the session withdraws an open still waiting for
that node.

A cancellation is on neither lane: it is answered as soon as it arrives. Neither is a submitted
batch or a producer close: the receive loop hands both to the producer's own task and reads the
next request at once, and a producer's credit request runs beside the ordered lane; see
[Producers](#producers). A session admits at most 64 requests in flight, counting both lanes and
producer closes but not submitted batches or credit requests, which their producer's window bounds
instead. A request beyond that is refused with
`TooManyRequestsInFlight` rather than queued, which also bounds the requests waiting for the ordered
lane; nothing about the refused request was admitted. The web console holds every kind of its
session requests while this window is full, including completions, choice lookups, domain selections
and transaction attachment. Ready work keeps its issue order, with setup and reattachment first;
[Restoration And Bounded Consumers](#restoration-and-bounded-consumers) describes lookup replacement
and connection lifetimes. A request identity that is already in flight
is refused with `DuplicateRequestId`, and that refusal necessarily names the same identity as the
request still in flight.

Completion resolves the semantic expectations of the composed Plexus grammar at the cursor.
Connector functions use the selected entity's scope in filters and `ALTER` constructions. Metadata candidates come from that ingestor's declaration; a timestamp
position offers its datetime metadata fields. Header reads belong to supported ingestor entities
and header writes to supported emitter `INVOKE` positions. A codec position offers the codecs
that work in the direction its clause uses them, and a relay position the relays that agree with
those its statement names before it, by the rules the structured choices apply;
[Suggestions](./sessions.md#suggestions) lists them. Both transports return these candidates as
text edits; [CLI Completion](./client-tools-cli.md#completion) describes their application.

Semantic completion of placement members offers only placement-eligible runtime nodes. HTTP
endpoint, WebSocket endpoint and Syslog listener ingestors execute on every cluster node, so their
declared execution policy excludes them from these suggestions. A name that more than one eligible
entity shares is ambiguous in a rule and is not suggested either. The placement-member choice target
answers from the same rule, so the REPL, a visual form and the rule's validation agree on every
member.

Choice lookups on the concurrent lane return typed values for structured client controls. A domain
dependency selects internal schemas, parametrizers, relays, codecs, VHOSTs, signaling protocols,
JSON/CBOR/AVRO wire schemas, or resource catalogs; a domain and relay reference select relay
fields; a domain and codec reference select that codec's output schema fields; a domain and resource
reference select completed resource versions. Wire-schema targets have separate discriminants, so
a codec cannot mistake a JSON wire schema for a CBOR or AVRO schema with the same name. A
visual ingestor uses a distinct ingestor-reference target for each of the 15 connector and entity
pairs that read an external system; a client producer ingestor selects its schema through the
schema target instead. Each ingestor-reference target requires a domain and offers clients of its
pair's connector, except the HTTP endpoint and WebSocket endpoint targets, which offer endpoints of
that `TYPE`. Its decoding-codec target offers codecs that can decode. An unparametrized-relay
target needs a domain; a parametrized-relay target also needs the selected parametrizer and offers
relays with exactly that parametrizer. Ingestor error relays use the unparametrized target. A
branch-field target takes a domain and parametrizer reference. Ingestor decoded and output fields use the existing
codec-field and relay-field targets. A junction, deduplicator, reorderer, or reingestor asks for
another input relay with a domain and the first relay reference; candidates have that relay's exact named schema and parametrization.
The same dependencies with the output-relay target select the input parametrization, and with the
materialized-relay target select only relays with materialized state under that parametrization. A generator
reads no input, so its materialized relay uses the generator-materialized-relay target: with a
domain alone it offers unparametrized relays with materialized state, and with a domain and a
parametrizer reference the relays with materialized state parametrized by exactly that parametrizer.
A placement form asks the placement-member target with a domain for each `FROM` and `TO` member; it
offers the placement-eligible runtime nodes, with the attached transaction prefix applied, and its
page digest includes each candidate's definition. Route construction of an unparametrized or named
branch uses the ingestor relay targets, while branch keys and record fields use the branch-field and
relay-field targets. These processor targets resolve against the attached transaction prefix, and
their page digests include the selected input definition. The typed target and dependencies remain
part of the cursor identity. A completed-version value is either an explicit number or `LATEST`, not
a label to parse. Resource catalogs include resources staged earlier in the attached transaction,
while version choices include completed uploads only. The cursor binds the selected candidate set
and its definitions; a changed context returns `StaleContext` instead of continuing an earlier page.
[Sessions](./sessions.md#structured-choices) owns the complete lookup contract and the server's
transaction-aware resolution.

Emitter controls ask entity-specific reference questions using the clients their vocabulary
declarations admit; a client consumer selects its schema, and the Iceberg catalog question reads
the declared catalog-client option. Encoding-codec questions require a domain and offer codecs
that encode; their schema may differ from the input schema because construction builds the
output. Additional-input questions carry the first input relay and require its exact payload
schema. Unlike ordinary processor inputs, emitter
inputs may have different parametrizations. Materialized-state and error-relay questions therefore
carry every selected input and require a candidate's branch to match all of them. Output schema
fields are selected with a domain and schema reference. These lookups retain the same
transaction-prefix, paging, definition-digest and stale-context guarantees as the existing
structured controls.

```mermaid
flowchart LR
    Client -- ClientMessage --> Decode[Verify and decode]
    Decode -- commands, attach, subscribe, unsubscribe, clock attach and detach, producer and consumer opens --> Ordered[Ordered lane: one at a time, in written order]
    Decode -- suggest, choices, domains, inspection --> Concurrent[Concurrent tasks]
    Decode -- cancel --> Cancel[Answered at once]
    Decode -- submit batch, close producer --> Pumps[Producer tasks]
    Pumps --> Control
    Ordered --> Control[Control lane: capability-derived depth]
    Concurrent --> Control
    Cancel --> Control
    Clocks[Domain clock deliveries] --> Control
    Deliveries[Subscription deliveries] --> Rows[Subscription lane: capability-derived depth]
    Control -- always taken first --> Transport
    Rows -- taken while the control lane is empty --> Transport
```

### What A Session Sends First

A session queues its frames on two bounded outbound lanes. Replies, transfer parts, session events,
and domain clock frames wait on the control lane. Each lane holds
`session_queue_memory_bytes / (2 * frame_bytes)` frames, 16 by default. The session ending never
waits: the transport writes it after the control frames already queued, and nothing after it.
Subscription rows and the notices about them wait on the subscription lane, whose capacity is
shared by every subscription of the session. The transport always takes a queued control frame first
and takes subscription frames only while the control lane is empty. A reply, including the reply to
the unsubscribe that stops a subscription, therefore never waits behind rows the client has not
read. The lanes never reorder what the transport already took: a frame handed to the transport stays
ahead of every frame queued after it.
An attached clock's tick holds one replaceable control slot per domain. Its delivery task can
overwrite the slot while the lane is full or after queueing it, until the transport takes it; a
changed clock state withdraws a superseded tick still in that slot.

Because every frame is at most the frame limit, the two lanes bound what a session holds for a
client that reads slowly. Backpressure reaches the client's requests too: a rejection or a
cancellation outcome waits for room on the control lane before the session reads the next request,
so a client that reads nothing eventually stops being read. The server has no idle or slow-client
timeout; such a session ends only with its transport.

### Cancellation

`CancelRequest` names the request identity it targets. The server answers with `CancelOutcome`:
`Requested` when the target is in flight, or `NotInFlight` when it is not. The target still receives
its own terminal reply: `RequestCancelled`, or its ordinary reply if it finished before the
cancellation took hold or answers its cancellation itself, as a statement that changes state rows
and a `SYNC` do. The two replies can arrive in either order. Nothing of the target follows its
terminal reply: a record it was still sending ends with the parts already queued.

Whether a cancellation stops an effect depends on one atomic decision per request. A request admits
itself immediately before its first effect, and a cancellation that arrives first decides the
request cancelled for good. `RequestCancelled` reports which came first:

- **`BeforeAdmission`.** The request was not admitted and never will be. It has no effect.
- **`AfterAdmission`.** The request was admitted. Cancelling ends only the wait for it. A command's
  effect continues and is recovered by its execution reference, exactly as after a lost reply; what
  an admitted cancellation leaves of the other ordered requests is described below.

A `DELETE ... STATE` or `UPDATE ... STATE` that began is never answered by `RequestCancelled`. Its
cancellation calls the statement itself off: no further branch starts, a branch being changed finishes, and the reply is the
statement's ordinary `CommandOutcome`, whose [report](#state-change-report) says what every partition
had changed by then. One called off while its node still catches up with the cluster fails without a
report, because it has changed nothing. A session that ends calls the statements it was still serving
off in the same way, with nobody left to read their reply.

An admitted `SYNC` answers its cancellation itself as well, because the server keeps no record of it
that a client could recover. The cancellation ends the statement, and the reply is its ordinary
`CommandOutcome`, with the disposition `RequestFailed` and a [sync report](#sync-reports) whose
ending is `SyncCancelled` by `SyncCancelRequested`. The end of a session ends its running `SYNC` in
the same way, and nobody receives that answer.

A submitted batch cannot be cancelled: a `CancelRequest` naming it is refused with
`InvalidRequest`, and the batch still receives its outcome, because a batch the ingestor may already
have admitted cannot be withdrawn.

A command admits itself just before its durable admission or first effect. Transaction attach,
subscribe, unsubscribe, clock requests, and producer and consumer opens admit themselves when the
ordered lane starts serving them; a concurrent request, a `DESCRIBE` that streams a summary and a
`SHOW ... STATE` never admit themselves, so cancelling one always stops it. A command cancelled
after admission keeps the ordered lane until its work finishes, and an attach cancelled after
admission still binds the transaction. A domain clock attach cancelled after admission also keeps
the ordered lane until it is served, but then attaches nothing, because the server delivers only an
attachment whose reply it queued; a domain clock detach cancelled after admission has still
detached, and sending it again reports the session's state. A cancellation never rolls back admitted
work: it is how a client stops waiting, not how it undoes a command, and undoing is a new command.
`CANCEL '<id>'` is such a command: it calls off the waiting operation itself, where a
`CancelRequest` for the same command only ends this client's wait for it. A `SYNC` ends either way,
and what it saved stays saved.

### Rejections

A request that is not served receives `RequestRejected` with a typed reason, the offending field
when there is one, and a message for display. The session keeps serving after any rejection.

| Rejection | Meaning |
| --- | --- |
| `InvalidRequest` | A field is missing, malformed, or out of range, such as an execution reference that is not one or a completion cursor inside a character, or a cancellation names a submitted batch. |
| `UnsupportedRequest` | The request kind is not one the server's schema declares. |
| `UnsupportedValue` | An enum value the server does not declare, including a subscription type it does not implement. |
| `DuplicateRequestId` | The request identity is already in flight in this session. |
| `TooManyRequestsInFlight` | The session already has 64 requests in flight. Nothing was admitted. |
| `ReplyTooLarge` | The complete reply cannot be encoded within the session limits, above all because it exceeds the transfer limit. |
| `ServerBusy` | The server's executor did not prepare the reply of an inspection: the node is stopping, or the job failed. A full memory class or held CPU permits hold a reply back instead. |

The first five refuse a request before anything about it runs. `ReplyTooLarge` and `ServerBusy`
replace a reply that could not be prepared. For a read, repeating the request reads again. For a
command, the missing reply says nothing about the command's effect, which is recovered by its
execution reference like any other lost reply.

## Command Dispositions

Client CONFIG validation uses the ordinary failed-command outcome before configuration commits.
An invalid connector/entity mode, option, envelope, metadata read or header write that the registry
can judge from the declaration is likewise a failed command before graph publication. These
refusals add no command disposition: the client still decides from the typed disposition and
recovers an uncertain attempt under its original execution reference.
The registry checks declared keys and the composition root runs network-free driver checks for
standalone mutations and transaction preflight. Refusals name the client and key without rendering
driver values that may contain credentials. A refused transaction statement leaves the transaction
available for correction. `DESCRIBE CLIENT <name>` is an ordinary domain-scoped read on the command
lane. It returns connector identity and effective CONFIG, marking declared defaults supplied for
omitted keys; a missing client is a failed command. `SHOW CREATE CLIENT` preserves authored CONFIG.
Both client inspection commands and structured-choice previews are confidential
inspection projections: declared secrets, address credentials/query options and undeclared driver
properties appear as `********`. Complete canonical configuration remains in backup serialization;
inspection text is not a complete configuration export. See the
[Connector Contract](connector-contract.md) for the validation boundary and initialization limits.

Inspection preflight can refuse a request when local capacity is full. After a transaction or
restore has been accepted, its model application waits for client-inspection command memory and a
blocking thread. Temporary pressure supplies no failed configuration verdict; the
existing execution identity, outcome recovery and node-shutdown rules continue to govern the command.

A command's reply is a `CommandOutcome`: the execution reference it answers, whether the outcome was
produced now or recovered from the durable record of an earlier attempt, one typed disposition, a
message for display, diagnostics with optional source spans, and, for a request of several
statements, the outcome of each statement in written order. It also carries the transaction this
session is bound to while the command was served, the operation admission when the command accepted
one operation into the transaction, the typed inspection, WASM state, or resource description a
describing statement produced, the summary of a backup's archive or the report of a restore, the
[drop report or stop report](#drop-and-stop-reports) of a command that dropped entities or stopped a
domain, the [state change report](#state-change-report) of a statement that changed state rows, the
[sync report](#sync-reports) of a `SYNC`, the [memory warnings](#memory-warnings) of a change its
servers may lack the memory for, and the [memory report](#domain-memory) of a `DESCRIBE DOMAIN`.

Before interpreting any outcome, the client checks that its execution reference equals the
request's. A matching transport request identity alone does not establish that the outcome belongs
to the command. A mismatch is a protocol violation: the client stops reading that session,
interrupts every request still waiting on it, and keeps each command uncertain under its own
reference. The Rust client uses its ordinary lost-session recovery to repeat the whole command on
a restored session, or reports `UncertainCommand` with that reference if recovery cannot finish, and
at once for an `UPDATE ... STATE`.
No disposition, redirect or transaction carried by the foreign outcome is adopted.

The disposition is the one field a client decides from; the message is for a person. Each
disposition belongs to one phase of the command and makes one statement about its effect:

Consensus proposal failures reach the session with typed leadership, conflict, storage, and
transaction-mutation causes in local reports. The session selects its disposition from those
causes and the command's admission phase, while the display message retains the underlying Raft
or I/O reason. Report carriage does not change request correlation, the durable acknowledgement
boundary, or the stored transaction response. A leader whose lease lapsed, because no quorum
acknowledged it within the lease, refuses a proposal before appending it and names no leader. The
session answers that refusal as leadership loss, never as a failure of the command, even though the
same node may still lead when it answers. Its message says the leader could not confirm its lease in
its term and may still lead, while a refusal after leadership moved says that leadership moved and
names the new leader when the node knows it. The disposition and its cause are the same for both,
because a client recovers from both the same way.

| Disposition | Phase | What it establishes | What a client does |
| --- | --- | --- | --- |
| `CommandCompleted` | Finalization | The command reached its completion boundary. `already_existed` says a creating statement found its entity present and changed nothing. | Report success. |
| `RequestFailed` | Admission, execution, or finalization | The command failed definitively. Nothing further will happen under its reference. | Report the failure with its diagnostics. |
| `LeaderRedirect` | Before admission | The serving node is not the leader, and nothing was admitted there. The leader's endpoints are absent while no leader is known or discovery cannot reach it. | Reconnect to the leader, or wait for one, and repeat the command under the same reference. |
| `TransactionDetached` | Before admission | The leader holds no binding for the session's transaction, typically after a reconnect or leader change. | Attach the transaction again and repeat the command under the same reference. |
| `TransactionTakenOver` | Before admission | Another session attached this session's transaction, and nothing was admitted for this request. | Report it. Attaching the transaction again would take it back, which is the user's decision rather than a retry. |
| `OutcomeUnknown` | Admission, execution, or finalization | The command may have been admitted and its outcome is not known yet: leadership moved, or the leader could not confirm it still leads, while the command was admitted or applied (`LeadershipLost`), it is still applying (`StillApplying`), or the node is still establishing live policy or waiting for a finished outcome to become authoritative on every live node (`NotYetAuthoritative`). | Repeat the command under the same reference until the outcome is known. Never report success or failure from this disposition. |
| `ExecutionReferenceConflict` | Before admission | The reference already identifies a different command, which differs in its owner, domain, transaction position, or content. Nothing was admitted for this request. | Treat it as a defect in the client's use of references. |
| `ExecutionReferenceExpired` | Before admission | The reference aged out of execution history. Its outcome can no longer be recovered, and the command was not executed again. | Report that the outcome is unknown; issuing the work again is a new command. |
| `PreviewStale` | Commit admission | The commit named a preview that no longer describes the transaction. Nothing was applied, and the transaction stays open. The reply names both the expected and the current preview. | Inspect the transaction again and decide whether to commit against the current preview. |

`OutcomeOrigin` distinguishes an outcome produced by this request, `Executed`, from one read back
from the durable record of an earlier attempt with the same reference, `Recovered`. A recovered
failure is the same failure: its message and diagnostics are the ones retained when it happened.

Every `OutcomeUnknown` cause permits a repeat under the same execution reference, except for an
`UPDATE ... STATE`: [nothing records its outcome](#what-is-recorded), so the client gives such an
answer to its caller. For `LeadershipLost`, the Rust client waits until the session names a usable
leader or sends `LeaderWriteReady` for the node already serving the session. If the session ends
first, the client recovers it before repeating the command. `StillApplying` and
`NotYetAuthoritative` use the configured retry delay because their resolution has no session
announcement.

The console starts its per-command wait at 250 milliseconds and doubles it up to five seconds
while the answer remains unknown. An observation that its node leads and the end of the session
each end that wait at once. The console keeps processing session messages meanwhile.
Held commands retain their issue order, and the selected domain, clock and subscription tabs keep
their existing attachments. Only a terminal disposition is rendered as the command's outcome, or the
unknown one of an `UPDATE ... STATE`, which the console does not repeat.

When leadership moves or the leader cannot confirm its lease while applying an admitted
`ACTIVATE LICENSE`, `RELEASE LICENSE` or `ROTATE LICENSE CLUSTER KEY`, the command stays pending
under its original execution reference, whichever of its writes was refused. The client receives
`OutcomeUnknown` with the `LeadershipLost` cause while recovery is pending, and Nervix resumes the
command from what it committed. An activation resumes with the verified decision saved with the
command and preserves the original creation request identity recorded by the licensing service. A
release and a rotation ask the service under the one request identity their execution reference
gives them, however often they resume, and record one outcome. A refusal by the service or by the
cluster remains a `RequestFailed`.

A node that has just become the leader applies everything its predecessors committed before a
licensing command decides anything there. A command its client repeats, or the leader resumes, so
finds its own earlier effects: a refresh asks from the decision the cluster holds, a release and a
rotation find a rotation that already completed, and an activation finds that it is installed, also
when a refresh replaced its decision since. A command whose admission is part of what the leader had
not applied yet is completed from its record, and one whose outcome is part of it is answered from
the record and changes nothing. A refusal by the cluster is the command's outcome only while the
node leads the tenure it read its state in. After that, another leader's change may be all it
reports, and the command is recovered or repeated as after any other loss of leadership.

`REFRESH LICENSE` is not recorded under its reference. A node that cannot write as the leader, or
whose leadership ends while it catches up or waits for the licensing service, answers it with
`LeaderRedirect`, and the client repeats it. The repeat is a new refresh: it asks the licensing
service again, from the decision the cluster holds by then, and the decision it commits supersedes
any the service issued to the interrupted refresh. `ACTIVATE LICENSE`, `RELEASE LICENSE` and
`ROTATE LICENSE CLUSTER KEY` are answered with `LeaderRedirect` the same way when the leadership
ends while they are prepared: while the node catches up or, for an activation, waits for the
licensing service. That answer says nothing about an earlier attempt under the same reference. Once
their admission is proposed, their outcome is unknown until it is learned under the reference. A
repeated `ACTIVATE LICENSE` under the same reference keeps its creation request identity.

For a WASM state reset, loss of Raft leadership during generation publication leaves the durable
step applying under its original reference. The request can wait for recovery or answer
`OutcomeUnknown` if its coordinator no longer leads; it does not retain a failed outcome merely
because that publication lost authority. A genuine reset failure still returns `RequestFailed`,
including when the client repeats the same reference.

A request of several statements reports each statement's own disposition, which is one of
`CommandCompleted`, `RequestFailed`, or `LeaderRedirect`, in written order, and the command's
disposition is that of the statement that ended it. Several statements in one request always belong
to a transaction: the request begins one and appends to it, possibly committing it too, or appends
several statements to the transaction the session holds. Outside a transaction a request carries one
statement. `DESCRIBE TRANSACTION` and `SHOW TRANSACTIONS` read beside the transaction and are always
sent alone.

The leader's reference check and replicated admission return the same typed dispositions. A
reference the history no longer holds returns `ExecutionReferenceExpired`; a conflicting request
detected during replicated admission returns `ExecutionReferenceConflict` with the conflict kind.
Neither refusal admits the request. [Exact Recovery](#exact-recovery) explains the retry fence.

### Four Boundaries

The dispositions exist because a client can lose sight of a command at four different points, and
each point means something different:

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session on the leader
    participant R as Replicated execution record
    participant E as Effect owners
    C->>S: CommandRequest(request 7, reference X)
    Note over C,S: Bytes transferred: nothing about X follows yet
    S->>R: admit X with its semantic command
    Note over S,R: Work admitted: X continues without this session
    R->>E: apply, activate, release
    E-->>R: completion boundary reached, outcome retained under X
    Note over R,E: Effects completed
    S--xC: Reply(request 7) lost with the session
    C->>S: CommandRequest(request 1 of a new session, reference X)
    S->>R: look up X
    R-->>S: retained outcome
    S-->>C: Reply(request 1): CommandCompleted, origin Recovered
```

A cancelled waiter is the fourth point: a `CancelRequest` that wins before admission leaves no
record of the reference at all, and one that arrives after admission ends only the wait. In every
case the same reference, sent again, finds the truth: nothing recorded admits the command now, an
applying record joins it, and a terminal record returns it. A `SYNC` is never recorded, so sent
again it always runs again.

## Exact Recovery

A client recovers a command it lost sight of by sending the same command again under the same
execution reference. The protocol makes that safe by keeping one durable record per reference and
answering every repetition from it. [Command
Completion](./command-completion.md#lifecycle-and-ownership) owns the record's lifecycle, its
retention, and the retry fence; this section describes what a client can rely on.

### What Is Recorded

Every persistent command is recorded under its reference before its first effect: model creation,
alteration, and removal (including corridor and domain-wide placement rules), `REBIND RESOURCE`,
`CREATE DOMAIN`, `CREATE USER`,
`CREATE RESOURCE`, `START`, `STOP`, `CANCEL`, `ENFORCE`, `DROP NODE`, `CORDON NODE`,
`UNCORDON NODE`, `DRAIN NODE`,
`RELOCATE`, `RESET WASM PROCESSOR ... STATE`, `ALTER CLUSTER SET`, `ACTIVATE LICENSE`,
`RELEASE LICENSE`, `ROTATE LICENSE CLUSTER KEY`, `ROTATE CONTINUATION SECRET`, and `BACKUP`. So is
every transaction request: a request that begins, commits, or reverts a transaction, one sent while
the session is bound to a transaction, and one that carries an expected transaction position. An
ordinary request carries at most one persistent statement; several statements in one request always
form a transaction request.

Reads record nothing. `SHOW`, `DESCRIBE`, `LOOKUP`, `DESCRIBE TRANSACTION`, and `SHOW TRANSACTIONS`
accept any well-formed reference, and repeating one reads again. A `DELETE ... STATE` and an `UPDATE
... STATE` record nothing either: they are no part of any transaction, and nothing of them is kept once
they are answered ([Changing State](./state-inspection.md#changing-state)). Repeating one runs it
again, on the rows that match then, and the reply reports that run alone. A repeated `DELETE` removes
what matches by then, so a client can send it again after a lost session. A repeated `UPDATE` can
change a row that the first run has changed already, such as with `SET quota = state.quota + 1`, so a
client sends one again only while no session can have received it. A `SYNC` records nothing either.
Repeating one saves the domain again, which is always safe. Uploads have an identity of their own and
are covered in [Resource Uploads](#resource-uploads).

The record binds the reference to one semantic request: the authenticated owner, the request's
domain, the expected transaction position, and a digest of what the request asks for. For an
ordinary command the digest covers the parsed statement, so a retry that differs only in whitespace
or keyword case is the same request. For a transaction request it covers the exact request text. A
new reference is admitted only when it is a UUIDv7 whose creation time lies after the cluster's
retry fence and no more than five minutes ahead of the leader's clock; a reference that fails either
check is refused before any effect.

### How A Repetition Is Answered

The leader serializes the requests that carry one reference, then consults its record:

- **No record.** The request is admitted as new, subject to the checks above.
- **Applying.** The request joins the admitted execution and waits for it. After a leader change,
  the new leader resumes every applying record on its own as soon as it is elected, after any
  attempt that still owns the reference has ended, so the work completes whether or not anyone
  repeats it. A restore resumes only on a leader that holds its archive, as [Backup And
  Restore](backup-and-restore.md#retries-disconnects-and-leader-changes) describes.
- **Finished.** The request returns the retained outcome once that outcome is authoritative on each
  node in the leader's current completion participant set. The leader can retire an unreachable
  node from that set; the node must catch up before its local reads reflect the completed effect.
  If the wait fails, the reply is `OutcomeUnknown` with cause `NotYetAuthoritative`, and a later
  repetition returns the outcome.

The first reply is itself rebuilt from the durable record, so the reply to the original attempt and
the reply to a repetition are identical except for their origin. The record keeps the disposition,
message, diagnostics, per-statement outcomes, transaction status, operation admission, the
archive summary of a completed backup, the report of a restore, the drop and stop reports, and the
[memory warnings](#memory-warnings). It does not keep the typed inspection, WASM state, resource
description or [memory report](#domain-memory) that a describing statement returns, because those
statements are reads and record nothing, nor the report of a `DELETE ... STATE`, of an
`UPDATE ... STATE` or of a `SYNC`, which
record nothing either: a [sync report](#sync-reports) travels only in the reply of the request that
waited for it.

An execution whose attempt returns `OutcomeUnknown`, a leader redirect, or `TransactionDetached`
stays applying. The finalization boundary returns that disposition unchanged and leaves recovery
under the original reference to determine the terminal outcome. Reconciliation follows the same
rule when an attempt is interrupted after admission.

An ordinary model command applies through its own durable transaction. A failed commit attempt
does not decide the command's result when another coordinator has already finished that
transaction: the serving coordinator recovers its recorded outcome, including the command's
message, diagnostics and admission. A committed transaction answers success; a recorded terminal
failure keeps that failure. A transaction still committing answers `OutcomeUnknown` with cause
`StillApplying`, and a typed leadership loss retains the leader-recovery response. The original
execution reference and completion barrier govern all of these paths.

A transaction's configured tombstone age cannot shorten an applying execution's recovery lifetime.
An applying transaction request retains its finished target; an applying ordinary command retains
its internal transaction and every planning refresh attempt through their recorded mutation owner.
Their plans and reports remain available as well. Cleanup rechecks these relationships against the
replicated execution records when it applies. This remains true after a leaderless interval longer
than the configured retention.

The same rule covers every transaction control:

- **`BEGIN`.** The new transaction's identity is fixed when the request is admitted. Repeating a
  `BEGIN` whose reply was lost returns the same transaction and binds the repeating session to it,
  instead of opening a second one.
- **Appends.** Each statement of a request is recorded under an identity derived from the request's
  reference and the statement's position in it. Repeating an append with the same reference,
  position, and text returns the admission recorded for it, without preflighting it again or
  renewing the transaction's activity; the transaction is not appended to twice. This holds after
  the transaction has finished as well: a committed, failed, reverted, or expired transaction keeps
  the identity and admission of every statement it accepted for as long as its tombstone is
  retained, so a repetition that arrives after the transaction ended still receives the admission
  recorded for its append.
- **`COMMIT`.** Repeating a commit joins the committing execution or returns its recorded outcome.
- **`REVERT`.** Repeating a revert of a transaction its owner already reverted succeeds again.
- **Multi-statement requests.** A request of several statements is one execution with one outcome
  per statement, and a repetition after a leader change or a full restart returns those outcomes
  without repeating any effect. A request that begins, fills, and commits its own transaction can
  lose its outcome after its commit applied, when leadership moves before the outcome is recorded.
  The leader that resumes it finds the transaction finished and answers each statement from what the
  transaction recorded: the same transaction for `BEGIN`, each append's recorded admission, and the
  commit's recorded outcome. The outcome it records is therefore the one the interrupted attempt
  applied, however many times leadership moves while an attempt records it.

### Conflicting Reuse

A reference names one request forever. Repeating it with a different owner, domain, expected
position, or content, checked in that order, is refused as `ExecutionReferenceConflict` naming what
differed, and nothing about the new request is admitted. A session bound to a transaction other than
the one the reference was recorded against is refused as a position conflict. When two leaders race
and the replicated state machine detects the conflict after the leader's local check, the refusal
carries the same typed `ExecutionReferenceConflict` and kind.

### Bounded History And Expired Identities

The history is bounded by count, 65,536 records by default, counting applying records, finished
records, and tombstones together. When it is full a new reference is refused with an explicit
capacity failure, and admitted work is never evicted to make room. A finished record is retained for
the retry validity after the command finished, 15 minutes by default, and then reclaimed; an
applying record is never reclaimed. Reclamation advances a durable, monotonic retry fence first, so
a reclaimed reference, repeated at any later time, fails the admission check and never starts its
effect again. The refusal is `ExecutionReferenceExpired` whether the history still holds a
tombstone or only the retry fence. The outcome of the original attempt can no longer be recovered.

### Why Aggregate State Proves Nothing

A client that lost the reply to an append, or to a commit, might be tempted to look at the
transaction instead: if it is `COMMITTED` and its operation count moved, the append must have been
in it. That inference is false. Another session can attach the transaction, commit it without the
outstanding append, and leave the same counts. Finishing a transaction discards its queued
statements and keeps only the identity and admission of each statement it accepted, so an append
that was never admitted cannot match anything afterwards, and the only witness of what happened to
a particular request is the record of its own reference. A client therefore reports an
append or a commit only from the outcome recorded for that exact request.

```mermaid
sequenceDiagram
    participant A as Session A
    participant L as Leader
    participant B as Session B
    A->>L: append S (reference R, expected position 0)
    Note over A,L: R is not admitted yet
    B->>L: attach transaction T, taking it over
    B->>L: COMMIT
    L-->>B: CommandCompleted: T is COMMITTED
    L-->>A: R refused: S was never admitted, and T holds no S
    Note over A: T being COMMITTED says nothing about S
```

## Domain Mutation Ownership And Plan Fencing

Exact recovery answers "did this command happen"; ownership and fencing answer "could anything else
have changed the domain under it". Both are control-plane contracts, and a client observes them only
through the outcomes they produce.

### One Owner Per Domain

A command that changes a domain acquires the domain's mutation lease when it is admitted, and a
transaction acquires it when its commit is admitted. The lease is replicated state. It names its
owner, a command's execution reference or a transaction's identity, and carries a recovery fence:
the log position of the entry that acquired it. Every write to the domain's replicated state, its
definition, schedule, and lifecycle, must present exactly the lease currently held. A write that
presents none while a lease is held, a different one, or one from a superseded acquisition is
refused, and so are automatic schedule changes and clock-authority updates while any lease is held.
The command or transaction releases the lease when it finishes, whatever its outcome.

A transaction that paused its domain for a model alteration completes that pause's release before
it publishes a terminal outcome. Losing leadership during release leaves the applying step and its
mutation lease available to recovery under the same execution identity. The successor completes
cleanup before another mutation can acquire the domain; a refused release alone does not turn an
otherwise applied alteration into a definitive failure. A leader whose lease lapsed refuses the
step's publication the same way while it still leads. The coordinator that resumes such a step
adopts the pause as the step's own: it drains it, checks the step's frozen inputs against the
domain as the pause left it, and releases it before the step records any outcome, a planning-input
refusal included. An ordinary command keeps its mutation lease while its internal transaction is
still committing. When its attempt ends on another failure, it answers `OutcomeUnknown` with the
`StillApplying` cause instead of a terminal result, so the lease that transaction needs to release
its pause is never given up first.

An admitted model command that encounters an orphaned model-alteration pause may recover it under
that exact lease after rechecking its internal transaction for progress. Consensus atomically
checks the lease, the restore activation gate and the absence of any same-domain `COMMITTING`
transaction. Only then may it resume the domain and let the command plan again. An active local
alteration prevents recovery. A proposal that cannot be confirmed leaves the command retryable
under its original execution reference and retains its mutation lease. Recovery changes no start
version, start mode, clock or schedule, and produces no extra client success result or notice.
Backup cuts and transaction-owned pause cleanup keep their respective ownership contracts.

Because the lease lives in replicated state rather than in a leader's memory, it survives leadership
changes and restarts. A new leader resumes the applying record, or the committing transaction, that
holds the lease and continues under it; a deposed leader can no longer propose, and a stale
acquisition fails on its fence. A second mutation of the same domain is therefore refused at once,
with a failure that names the owner, rather than queued behind the first, while mutations of other
domains proceed in parallel. A client that receives such a refusal decides whether to send the
command again once the owner has finished.

### Plans Apply Only To What They Planned

A command or commit is planned from one captured set of inputs: the domain's state, its resources
and completed versions, its schedule, and cluster membership, voters, and cordons. The replicated
state machine applies the plan only if those inputs are still equal to what was captured, and
refuses it otherwise, naming the input that changed. Eligibility that lives outside consensus,
liveness and incarnations, is checked again by the leader immediately before it publishes. A plan
can therefore never publish a candidate derived from one schedule over a newer one: a `RELOCATE`
planned before a schedule revision fails rather than overwrite that revision.

What happens after such a refusal depends on who owns the plan. An ordinary command applies through
a frozen internal attempt; when its captured inputs change before its effect is recorded, it keeps
the failed attempt and starts a new attempt derived from the current revision under the same
execution reference, so its caller sees one outcome. A refusal reached against an out-of-date view
of the attempt is not that outcome either. After leadership changes, the leader that admitted the
command can still hold an observation from before a successor opened, committed, or paused the
domain for the same attempt. That coordinator reads the attempt again before accepting a preflight,
queue, or commit-planning refusal. If the attempt moved, it recovers that progress under the same
reference, and only a refusal against the attempt as it still stands is recorded. An explicit transaction freezes its plan when
`COMMIT` is admitted: stale inputs at admission leave the transaction `OPEN`, and a step whose
inputs changed after admission fails the transaction with the applied prefix preserved, rather than
being replanned against state the client never reviewed. [Transaction Quiescence And Impact
Inspection](./transaction-quiescence.md#coherent-preview-and-guarded-commit) defines the frozen plan
and the preview it is checked against.

## Transactions Over The Protocol

A transaction is replicated control-plane state; its binding to a session is not. [Control
Plane](./control-plane.md#replicated-plexus-transactions) owns the lifecycle, the eligible statements,
and the limits, and [Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) owns
planning, previews, and reports. This section describes how a transaction travels over the protocol.

The impact report uses `UnparametrizedCoverage` for the single execution of a node or relay that
has no branch key. A step's `memory` carries the [memory plan](#memory-warnings) of the transaction up
to and including that step.

**Opening.** `BEGIN` is an ordinary `CommandRequest` for the selected domain, which must already
exist, and every later request of the transaction names that domain. The outcome's
`TransactionStatus` carries the transaction's identity, domain, state, and accepted and applied
operation counts; the identity is the durable handle a client keeps. One request may also begin the
transaction, append to it, and commit it at once.

**Appending.** Each append carries the position it expects: the number of operations the transaction
had accepted, as the client last learned it. A statement accepted into the transaction returns
`TransactionOperationAdmission` with its one-based operation number and the whole-transaction
preview identity after it. An append that is refused leaves the transaction and its position
unchanged, so the client corrects it and appends again. Other sessions keep seeing committed
configuration until the commit.

**Binding, attach, and takeover.** The session that begins a transaction is bound to it. The binding
is soft state in the leader's memory: it routes commands, and it is gone after a leader change or
when the session ends. An open transaction that expires takes its binding with it. A transaction
that finishes otherwise, such as a commit that another request admitted before this session attached,
keeps the binding of the session that holds it. While the tombstone remains, that session's next
request for the transaction is answered from its recorded outcome and ends the binding. Once the
tombstone has been removed, a COMMIT or REVERT from that session reports the transaction unknown,
ends the binding, and lets the session begin another transaction. A session binds an existing
transaction with `AttachTransactionRequest`, which the leader grants only to the transaction's
owner; the reply is `TransactionAttached` with the current status, `TransactionAlreadyFinished`
with the final status and aggregate outcome while its
tombstone is retained, or a failure for an identity that is unknown or retained no longer. An attach
that reports an identity unknown also ends any binding that this same session still holds for that
identity. A leader that holds no binding for the session's transaction answers the session's next
transaction request with `TransactionDetached`, and the client attaches again and repeats the request under the same
reference. An attach that reports the transaction already finished binds nothing, and a session that
still named that transaction no longer holds it. A finished or failed attach does not resolve
commands whose replies were lost: the client repeats each under its own execution reference and
expected position. The leader returns a recorded outcome before planning a new request; a command
it never admitted receives a failure.
The unknown-transaction failure of a new request does not establish the outcome of an earlier
request whose reply was lost. Its execution reference still determines whether that earlier
outcome can be recovered; after the reference expires, its outcome remains unknown.
Attaching from a second session takes the binding over, and the displaced session's next
transaction request receives `TransactionTakenOver` before anything is admitted. While a session
holds a transaction, the server refuses the requests that belong to the session rather than the
transaction, subscribe and unsubscribe and domain clock attach and detach, and the Rust client and
the console refuse `USE` and `LIST DOMAINS` themselves.

**Committing.** `COMMIT` may name the preview identity the client reviewed: the transaction
identity, its accepted position, and the fingerprint of its planning basis, taken from the last
append's admission or from inspecting the attached transaction. An inspection runs on the concurrent
lane, so its report can already include an append whose own outcome has not arrived yet. The Rust
client and the web console therefore keep an inspected preview under the position its report names,
and use it once the append's outcome brings the client's status to that position. If the named
preview no longer describes the transaction, the commit is refused with `PreviewStale` naming the
expected and the current identity, nothing applies, and the transaction stays open and bound. A
preview fences only a commit of a transaction that the same request did not itself begin or append
to, because such a request has already moved the transaction past what the client reviewed. A commit
that is admitted runs its frozen plan step by step; each step is atomic, and a failed step leaves
the applied prefix in place rather than rolling back the transaction. A commit's outcome arrives
only when the final step is usable on every live node, and a client waits through `COMMITTING` for
the outcome recorded under the commit's own reference. If one commit execution attempt fails, the
server reads the transaction again before answering: a finished transaction supplies its recorded
outcome and diagnostics, including a recorded failure; a transaction still `COMMITTING` leaves the
command applying and answers `OutcomeUnknown(StillApplying)`. A leadership loss still follows the
leader recovery route while the outcome is unresolved. An attempt's error cannot replace a
terminal transaction outcome another coordinator recorded before the reply.

The planning basis includes the complete committed cluster-parameter record and its revision.
A publication through `ALTER CLUSTER SET` invalidates an earlier identified preview, including
when the queued Models still fit the new limits or later publications return the same values.
The client keeps the reviewed identity until another inspection supplies the user's next choice.

**Inactivity and retention.** An `OPEN` transaction expires once it has been inactive for its idle
timeout, 15 minutes by default, whether or not a session is bound to it. Attaching it, appending to
it, and a commit's admission or failure renew that deadline; an open connection, a bound session,
and reads of the transaction do not. The deadline is a durable UTC instant, so time the cluster
spends stopped counts toward it, and an overdue transaction expires once the cluster runs again. A
`COMMITTING` transaction never expires. A finished transaction remains as a tombstone for at least
the configured retention, 15 minutes by default, during which attach and inspection report its
outcome. An applying command that still needs it extends that lifetime as described in
[Exact Recovery](#exact-recovery). Once the age has passed and no applying execution needs it,
cleanup removes it and its identity is unknown; command finalization starts no additional window.

**Ending a session.** A session that ends uncleanly, through a transport failure, a node stop, or
the server ending it, only releases its binding; the transaction stays open for attach until it
expires. A session that the client closes cleanly, with no request in flight, reverts the open
transaction it is bound to on the leader, which is how an interactive client that exits discards its
unfinished work. That revert is the leader's last act for the session, and nothing reports it to the
client. The leader does not retry it: when the leader cannot record it, for example because it could
not confirm its lease or its consensus storage failed, it logs the failure with its cause at `warn`,
and the transaction stays open for attach until it expires, as after an unclean ending. A client
that must know the transaction ended sends `REVERT` and closes the session after its outcome.
Neither ending affects admitted work: an append already admitted stays admitted, and a
`COMMITTING` transaction continues without its client.

**Read consistency.** A read, such as `SHOW`, `DESCRIBE`, or `LOOKUP`, is served by the node the
session is on from its locally applied replicated state; it is not a linearizable read. Once a
command completes, its effect is applied on every node in the leader's completion participant set,
so a later read through one of those nodes observes it. A node the leader has retired can still
serve an older local state until it catches up. Completion for a session bound to a transaction
resolves against the committed configuration with the session's own queued statements applied,
while every other session sees committed configuration alone. Inspecting a transaction reads it
without changing its binding, domain, activity, or queue position.

Emitter inspection resolves its batching policy and effective payload container from one emitter
and codec view on the serving node. The existing command output carries that projection to every
client. Its owner-routed preparation counters distinguish encoded payloads from delivered source
records; [Emitter payload preparation](./metrics-and-observability.md#emitter-payload-preparation)
owns their units and retry counting.

## Leader Discovery, Redirect, And Reconnect

### What A Session Is Told

After its limits announcement, every session receives `LeadershipObserved` and then
`DomainsObserved`, and each again whenever it changes. The serving node observes leadership once
for all its sessions and tells each of them as soon as it observes a change. Consensus announces a
leader's election and gossip announces the endpoints the leader advertises. Native sessions hear
about a new term, even when the same node wins with the same endpoints. Leadership is one of three
states: the serving node leads, a remote node leads, with whichever of its endpoints discovery has
established, or no leader is known. Selecting a domain with `SelectDomainRequest` opts the
session into that domain's observations as well: a `ClusterObserved` summary and a
`DomainSnapshotObserved` carrying the domain's live graph as a JSON document and its declared
entities, at once and then at its session snapshot capability, 500 milliseconds by default.
A session that selects no domain receives neither.

Each domain of the list names in `waiting` the requests that wait for an operation on it, as
`WaitingOperation` entries. A `STOP` is committed, so every node lists it. A `SYNC` lives in the
memory of the leader that runs it, so only a session on the leader sees it there. The list is sent
again when one of these requests begins or ends.

A server notice is text for display with a level and a kind. The kind says what the notice reports,
so a client routes notices by kind and never by their text:

| Kind | What it reports | Level |
| --- | --- | --- |
| `Membership` | A change of the serving node's live set: a node joined, a node left, or a node restarted as a new incarnation; a join and a restart name the incarnation now live | `Info` |
| `Leadership` | The serving node's consensus: a Raft transition of that node, or a membership operation it proposes as leader | `Info` |
| `ClusterParameters` | A committed cluster-parameter revision the serving node installed | `Info` |
| `Runtime` | A failure the runtime of the serving node, or of another node, recovered from | `Error` |
| `ControlPlane` | A control-plane failure the serving node recovered from | `Error` |
| `Licensing` | A licensing lifecycle observation, a refresh/policy warning, or the licensing stop gate closing (`Error`) and lifting (`Info`) | `Info`, `Warning`, `Error` |

If the serving leader refuses a write because it cannot confirm its lease, it starts one wait for
that term. When it can write again, it sends `LeaderWriteReady` to its native sessions. A leader
whose tenure ends instead reports its successor through `LeadershipObserved`. The notice carries
no request identity. Several requests can use the same notice and repeat their own references.

A `Runtime` notice that reports an error of a graph node also carries that error as typed fields:
`ServerNotice.error` is a `NoticeError` table holding the error's `ErrorClass` (one of the eleven
[error classes](./errors-and-diagnostics.md#the-message-error-record), `Codec` through `Internal`
and then `DestinationLimit`, which follows them so that every earlier value keeps its number)
and the producing node as a `NodeRef` (its `ModelKind` and its name). It is present when a `LOG` of
an error arm, a row that no arm handled, an arm that failed or a node's batch failure reported a
failure, a decode rejection or a `RATE LIMIT` rejection, on the serving node or on the peer whose
runtime fanned the event out; it is absent on every other notice, including a runtime notice about a
connector failure the node recovered from. A client that selects runtime errors by class or by node
reads these fields and never parses the text.

A membership notice reports only a change of the live set. Model changes, subscriptions opening or
closing and domain starts change what members publish through gossip, not which members are live,
so none of them produces one. The serving node still refreshes routes, prerequisites and subscription
interest when those published values change. A notice carries no acknowledgement of a particular
command: [command completion](./command-completion.md#application-progress) follows that command's
terminal outcome. The [CLI](./client-tools-cli.md#asynchronous-output) labels all notice kinds; the
[console](./client-tools-web-console.md#following-cluster-events) routes membership and leadership
to its event panel and the other kinds to its transcript.

A session that the node refused a producer, consumer or subscription open with the recovery
`Announced` is also told, once, when that open can be sent again: `RefusedOpenAvailable` names the
kind of the open, `Producer`, `Consumer` or `Subscription`, and the request identity of the open it
refused. It travels on the session's ordered control lane, as `LeadershipObserved` and
`ProducerAdmissionChanged` do, always after the refusal it names, so a session that reads late
still receives it. It is never a server notice, whose bus skips what a session that fell behind
missed. It means ask again and nothing more: the open sent again can be refused again, and is then
registered and announced again. [Refused Opens And Their
Announcements](#refused-opens-and-their-announcements) says which refusal waits for what.

A session that falls behind the node's notice bus skips the notices it missed; the node logs how
many. The Rust client holds at most `notice_capacity` notices and `notice_bytes` bytes of them its
caller has not read, 128 notices and 1 MiB by default, each notice charged its text and its
in-memory header. A notice that does not fit drops the ones held, and the caller's next read
reports that gap before the notices that follow it. Notices end with the session that delivered
them, and the client's notice stream continues with the next session it opens.

There is no separate discovery request. A client learns where the leader is from these observations
and from the redirects in its replies. Endpoints come from the cluster's discovery, which carries
each node's advertised gRPC and console URLs. A redirect never guesses: while no leader is known it
names none, and while discovery has not established a leader's endpoint the redirect names the
leader without it.

### Which Requests Need The Leader

The node a session is on serves completion and choice lookups, listing and selecting domains,
subscriptions, domain clock attachments, producers, and the reads its locally applied state can
answer: `SHOW CLUSTER STATUS`, `DESCRIBE CLUSTER`, `SHOW TRANSACTIONS`, `SHOW CREATE`, `SHOW UDFS`,
`SHOW INGESTORS`, `SHOW EMITTERS`, `SHOW PLACEMENTS`,
`SHOW RELAY MATERIALIZED STATE`, `SHOW REORDERER STATE`, `SHOW CORRELATOR STATE`,
`SHOW DEDUPLICATOR STATE`, `SHOW WINDOW PROCESSOR STATE`, `SHOW WASM PROCESSOR STATE`,
`LOOKUP`, and
the `DESCRIBE` statements of domains, resources, endpoints, lookups, placements, UDFs, relocations,
relays, ingestors, junctions, deduplicators, reingestors, correlators, reorderers, window
processors, WASM processors, and emitters. It also runs a `DELETE ... STATE` and an `UPDATE ...
STATE`, which it plans against its own newest committed state and sends to the nodes that hold the
rows. Every other
statement needs the leader, and so do every transaction request, transaction attach and inspection,
and uploads. A follower answers them with `LeaderRedirect` before anything is admitted, and the
client reconnects to the leader and repeats the request. Because persistent commands and
transactions only ever run on the leader, a follower holds no execution state a client could lose.

The console session is the exception: the web console is served only by the leader. A console
session whose node observes that another node leads is ended with a `SessionEnding` that names the
leader's console endpoint, and the console reconnects there. A console session whose node knows no
leader, or no console endpoint of the leader, stays open and is told so, and meanwhile a request of
it that needs the leader is answered with `LeaderRedirect` as on any node that does not lead. The web
console holds such requests until it is told that its node leads, or is redirected.

### Deadlines And Cancellation

The session exchange places no deadline on an individual command's wait. Its transport follows
[Listener Admission And Expiry](#listener-admission-and-expiry), including idle expiry and native
gRPC keepalive. A client deadline bounds only the client's wait. It never cancels admitted work, and
[Command Completion](./command-completion.md#disconnects-deadlines-and-recovery) owns what the work
does meanwhile. A client that gives up on an uncertain command keeps its execution reference and can
recover the outcome later, within the retry validity.

The native client retains uncertainty across attempts of one logical command. A transport
interruption or `OutcomeUnknown` can precede a replacement session whose smaller bound refuses
the replay locally. That call returns `UncertainCommand` with the original execution reference
above the encoding failure; a fresh command refused before handoff remains a local refusal.

The Rust client bounds each connection attempt by `connect_timeout` (10 seconds by default), each
request by `request_timeout` (120 seconds), and each public call, including all of its retries and
redirects, by `retry_timeout` (120 seconds). A `BACKUP` takes `backup_wait_timeout` in place of
both: its replies and every redirect and reconnect it makes share that one deadline, so a backup
keeps reconnecting through an outage longer than `retry_timeout`. Every request it sends asks for
[progress reports](#progress-reports) four times per the shorter of its request wait and its call's
budget, never more often than every 100 milliseconds. The request and call deadlines are silence
deadlines: each report starts both again, so a command the server keeps serving, such as a `STOP`
that waits for the work in motion, a `SYNC` that waits for a replica or a `START` that waits for
another node to start the domain's ingestors, is answered however long it takes, and a deadline
passes only once neither the answer nor a report arrived within it. A request that goes silent for
`request_timeout` causes the client to end every request still waiting on that session, and the
next request opens a new one. The deadline bounds silence only: a request the server still serves
is reported however long it waits, so a wait ends on a node that stopped answering, not on one that
is slow to answer. While leadership is unavailable the client listens for a usable leader or
write readiness on the session. It subscribes before each request, so a notice arriving before
a refusal arrives still makes the request eligible to retry. Timed retries for reconnection,
unannounced outcomes and failed transfers start at `retry_backoff` and double up to
`retry_max_backoff`, 100 milliseconds and one second by default. When a call's deadline passes before a
command's outcome is known, and the command may have been admitted, the call fails as uncertain and
names the execution reference. When a nonterminal
server answer arrived before the deadline, the Rust client's report also retains the last such
answer's typed disposition and message beneath the uncertainty and above the deadline. That answer
does not establish the command's outcome. The console never
sends `CancelRequest`. The Rust client sends one only for a call made through
`execute_prepared_with_cancellation`, when its caller cancels the call while the command waits for
its reply, and it keeps waiting for the command's terminal reply: `RequestCancelled` before
admission fails the call as cancelled with no effect, and after admission as uncertain under the
execution reference. The outcome of a `SYNC` that the cancellation ended is returned as any other.
The CLI cancels that way when its operator presses Ctrl-C while a command runs;
see [Interrupting A Statement](./client-tools-cli.md#interrupting-a-statement). Any other caller that
stops waiting only drops its waiter, and the reply, when it comes, is discarded.

`nervix-cli backup --timeout` sets only each running domain's quiesce timeout; its request and
retry budgets stay at their defaults, and `--backup-wait-timeout` bounds how long the command waits
with neither its answer nor a progress report.

For native Rust sessions, the client loads a Hickory resolver during setup or uses one its owner
provided. It resolves the hostname of each selected server, seed, and redirect on a new connection
attempt, preserving the advertised URI's authority and TLS name. Tonic's connection timeout spans
DNS, address attempts, and TLS. A lookup takes at most 30 seconds when no shorter connection
deadline cancels it. Failed resolution is a connection failure under the same bounded reconnect
policy. Server-internal sessions to a peer's session service reuse the node's loaded resolver.
Browser WebSocket and fetch resolution remains owned by the browser.
[Name Resolution](./name-resolution.md) describes the resolver, its bounds and its failures.

The [whole-node Turmoil scenarios](./interconnect-simulation.md#whole-node-scenarios) open native
sessions over the simulated TCP and DNS services. Their client uses an HTTP origin and the same
gRPC session frames, authentication, command routing and reconnect policy. The session listener
dates its HTTP responses from the simulated clock. The interconnect authenticates each peer with
TLS against that same clock.

### Reconnecting A Session

A lost session takes everything session-scoped with it. As soon as its frames stop, the Rust client
reports an interruption for every subscription and clock it held, and it rebuilds the session in a
fixed order. Domain clock attachments and subscriptions come before the transaction, because a
session that holds a transaction refuses both, and the transaction comes before any command that
belongs to it:

1. It opens a new session against the servers it knows: its configured seeds, then at most 32
   endpoints it learned from redirects and leadership observations, oldest first, then the server it
   was using. It uses the configured reconnect backoff while those servers cannot be reached.
2. It attaches every domain clock it followed.
3. It publishes the new session to its callers and ends the old one. When the old session was still
   open, as after a leader redirect, ending it reports an interruption for every subscription and
   clock it still held. Its frames stop before the interruption, so nothing it delivers afterwards
   can make an attachment look held.
4. It attaches every clock the old session began to follow while the new one was opening, opens
   again every subscription the server had acknowledged, each as a new generation, and opens its
   native producers and consumers again.
5. It attaches its transaction before it repeats any command that belongs to it.

The requests of steps 2 and 4 are sent before step 5 begins, not merely started, so the transaction
can never overtake them on the ordered lane. A command the application sends meanwhile waits for
them as well, because it may begin a transaction. Only then does the client repeat outstanding
commands, each under its original execution reference and, for an append, its original expected
position. An `UPDATE ... STATE` that the lost session may have received is not among them. Its call has
ended as uncertain, because [nothing records its outcome](#what-is-recorded).

Once the new session is open, steps 2 to 4 run to their end even when the call that opened it is
cancelled, is dropped or reaches its deadline. Nothing the client holds is left interrupted on a
session that goes on, and no other call opens a session meanwhile. A session that does not take one
of these requests within the request timeout is ended, as one that leaves a request unanswered so
long is.

A session the client opens for a batch its producer still holds has no call that waits for it. The
client then leaves step 5 to the first request whose answer depends on the transaction: a command,
an autocomplete request, a choice lookup or a transaction inspection. That request is sent once the
attach is answered, and a transaction that can no longer be attached is reported to its caller.

The new session can still refuse a restoration, and the typed refusal says whether another attempt
could succeed. A refusal that says the subscription or clock can never be restored as it was ends it
instead: a subscription refused as `RelayNotFound` or `DomainNotFound` ends as `RelayRemoved`, one
refused as `RelayChanged` ends as `RelayChanged`, and a clock attach answered `DomainNotFound` ends
the attachment as `DomainRemoved`. The client reports that end exactly as it reports the same end
from the server, and never restores it again. Any other refusal leaves it interrupted: a relay the
serving node cannot open now, a session that already holds as many requests as it admits, or a
transaction a caller attached meanwhile, which makes the session refuse session-local requests. The
client then reports a restoration failure for that subscription or clock, carrying its typed cause,
the server's message and what it waits for before the next attempt, and sends the request again on
the same session once that happens. It waits for one of four things, which the refusal decides:

- **The announcement.** A refusal whose recovery is `Announced` was registered by the serving
  node, which sends `RefusedOpenAvailable` naming the refused request once the refusal's cause has
  passed. The client sends the request again when it arrives, and sends nothing while it waits.
- **Its own transaction's end.** A refusal as `InTransaction` passes when the client's own session
  transaction ends, which the client observes itself; no server message is involved.
- **One of its own requests being answered.** A `RequestRejected` with `TooManyRequestsInFlight`
  passes when one of the client's own requests in flight is answered.
- **A declared retry.** A refusal whose recovery is `Retry`, and every other rejection or local
  failure of the attempt, is a refusal nothing announces. The wait starts at `restoration_backoff`
  and doubles after each such refusal up to `restoration_max_backoff`, one second and thirty
  seconds by default.

The restoration failure carries that wait as a typed `RestorationWait`: `Announcement`,
`TransactionEnd`, `RequestAnswered`, or `Retry` with the length of the declared retry, the only
one that carries a length. A detach, a deletion or the end of the session ends the wait at once. A
restoration the session
leaves unanswered past the request timeout ends that session instead, as any request that outlives
the timeout does, and the next session restores it again. The client keeps trying for as long as
the session stays open and it still wants the subscription or follows the clock; the next session
starts its declared retry again from `restoration_backoff`. An attach answered `DomainClockAlreadyAttached` means
the session already holds the attachment, so the client follows the clock on that session and reads
its frames from then on.

Closing the native client's request registry also wakes its exchange reader, even while the
transport remains live and silent. It releases the remaining registered waiters in ascending
request-identity order before notifying that reader, while retaining the first ending cause.
The reader stops routing frames before it interrupts that
generation's attachments and event queues. A subscription or clock reader already waiting there
can therefore open the next session; it does not need another command, a later back-off timer, or
a transport failure to make progress. An unanswered reopening ends its session; the
`RestorationFailed` event reports attempts that failed while the session stays open, including
server refusals and local encoding failures.

The client's event streams outlive the session. A caller reading subscription events, clock events,
or notices keeps reading across the replacement: the interruptions mark the gap, and events of the
new session follow them. Reading subscription or clock events opens a new session
while one waits to be restored; reading notices never does, and waits for the session something
else opens. A failed attempt to open one is returned to the reader, and its next read tries again.
A producer that holds a batch the server holds nothing of opens a new session as well, without any
call. It tries every server the client knows once, and again after a pause that grows from
`retry_backoff` to `retry_max_backoff`, for as long as the batch waits. Such attempts run one at a
time for the whole client.

The web console follows the same order on every connection: it selects its domain, attaches the
selected domain's clock, opens again the subscription of every tab the server had acknowledged, and
attaches its transaction before any ordered request it holds goes out. A restoration belongs to the connection that sent it; when that
connection ends before the reply, the next connection restores the tab again. A transaction that
has finished, or can no longer be attached, ends only the commands issued in it: restorations,
subscription changes, and commands issued outside the transaction keep their place.

```mermaid
stateDiagram-v2
    [*] --> Connecting
    Connecting --> Open: a server accepted the session
    Connecting --> Failed: retry deadline passed
    Open --> Open: reply routed by request identity
    Open --> Redirecting: LeaderRedirect names the leader's endpoint
    Open --> AwaitingLeader: LeaderRedirect names no endpoint
    Open --> Open: OutcomeUnknown, back off and repeat on this session
    AwaitingLeader --> Open: back off, then repeat under the same reference
    Redirecting --> Restoring: new session on the leader
    Open --> Lost: transport failure, session ending, or protocol violation
    Lost --> Restoring: a known server accepted a new session
    Lost --> Failed: retry deadline passed
    Restoring --> Open: clocks, subscriptions, and transaction attached again
    Failed --> [*]
```

A command moves through its own states within that session state machine:

```mermaid
stateDiagram-v2
    [*] --> Prepared: one execution reference, domain, expected position, and preview captured
    Prepared --> Sent: new request identity
    Sent --> Completed: CommandCompleted
    Sent --> Failed: RequestFailed, ExecutionReferenceConflict, ExecutionReferenceExpired, or TransactionTakenOver
    Sent --> Stale: PreviewStale
    Sent --> Sent: LeaderRedirect or OutcomeUnknown, repeated under the same reference
    Sent --> Reattaching: TransactionDetached
    Reattaching --> Sent: transaction attached again
    Sent --> Uncertain: session lost after sending
    Uncertain --> Sent: new session, same reference
    Uncertain --> GaveUp: caller deadline passed
    GaveUp --> Sent: caller repeats the same prepared execution
    Completed --> [*]
    Failed --> [*]
    Stale --> [*]
```

## Row Subscriptions

A subscription is a read-only view of one relay, owned by the session that opened it. Its rows
travel from the relay owner to the subscriber's node as Arrow batches, and from there to the client
as typed Row frames. [Sessions](./sessions.md#subscription-lifecycle) owns the Plexus form and what a
user sees; this section explains the protocol and data path behind it.

### Opening A Subscription

`SubscribeRequest` names the domain, carries exactly one `CREATE SUBSCRIPTION` statement, and
selects the subscription type. The statement carries the subscription's name, relay, `BLOCKING` or
`DROPPING` delivery, sample rate, and `WHERE` predicate; the server parses it once and compiles the
predicate Model directly. The type is required, and `Row`, the only type, must be named: a request
that omits it is refused rather than defaulted, and a value the server does not support is refused
as `UnsupportedValue` rather than replaced by another encoding. A subscription's type never changes.

A request that restores a subscription on a new session also carries `expected_schema`, the schema
the generation it replaces announced. The server opens it only when the relay's current definition
announces exactly that schema, and refuses it as `RelayChanged` otherwise, so a restored
subscription never delivers rows under a schema its client did not hold. A first subscribe carries
none and opens under the relay's current definition.

Opening runs on the session's ordered lane:

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session on node N
    participant G as Every other live node
    participant O as Relay fan-out on N
    C->>S: SubscribeRequest(domain, CREATE SUBSCRIPTION, Row)
    S->>S: validate against the scheduled relay definition, compile the predicate
    S->>S: take the next generation, wait for N to apply the current runtime revision
    S->>S: take N's interest lease on the relay and advertise it
    S->>G: wait until each publishes N's interest at the leased version
    S->>O: attach under an equal relay definition
    S-->>C: SubscriptionOpened(name, generation, Row, schema)
    Note over S,O: rows flow only after this reply is queued
    O-->>S: Arrow batches
    S-->>C: SubscriptionRows(name, generation, frames)
```

A refusal at any step releases everything taken before it, and the name stays free. The reply is
`SubscriptionRefused`, whose typed refusal says why and whose recovery says what the client waits
for before it sends the request again ([Refused Opens And Their
Announcements](#refused-opens-and-their-announcements)), beside the server's message and
diagnostics:

| Refusal | Meaning | Sending the request again |
| --- | --- | --- |
| `InTransaction` | The session holds a transaction, which refuses every session-local request. | Can open it once the transaction ends. |
| `InvalidStatement` | The request does not carry exactly one valid `CREATE SUBSCRIPTION` statement. | Is refused the same way. |
| `NameInUse` | The session already holds a subscription of that name. | Can open it once the name is free. |
| `DomainNotFound` | The committed state the serving node installed holds no such domain. | Is refused the same way while the domain is absent. |
| `RelayNotFound` | The committed state the serving node installed holds no such relay in the domain. | Is refused the same way while the relay is absent. |
| `RelayChanged` | The relay's current definition announces another schema than the request's `expected_schema`. | Is refused the same way; a subscribe without an expected schema opens it under the current definition. |
| `InvalidFilter` | The `WHERE` predicate does not compile against the relay's definition. | Is refused the same way while the definition and the domain's functions stay. |
| `Unavailable` | The serving node could not open it now: it has not yet proved it caught up with the committed state, it could not apply the current runtime revision, a live node did not confirm the interest, or the relay was redefined while it opened. | Can open it; the serving node announces when, except after a runtime revision it could not apply or an interest a node that stays refused to confirm. |

`DomainNotFound`, `RelayNotFound` and `RelayChanged` describe the committed state the serving node
applied, and a client restoring the subscription ends it on any of them. A node that has not yet
proved, since it started, that it caught up with the committed state cannot tell what the cluster
lacks from what it has not applied, so it refuses such a request as `Unavailable` instead, as it
refuses a producer or consumer open as `EndpointUnavailable`; a subscription the node holds the
domain and relay for opens as usual meanwhile. The generation is a per-session counter that starts
at 1, so a handle, the name together with its generation, is unique within its session only; a
generation taken by a request that then failed is simply skipped.
The visibility wait is what makes the reply meaningful: by the time a client reads
`SubscriptionOpened`, every live node already routes the relay's batches to the subscriber's node,
and an advertisement left over from before an earlier withdrawal cannot satisfy it. When a live node
does not confirm the interest, the refusal names every such node and carries, beneath it, the first
one's own cause: the interconnect failure that ended the request to it, such as its deadline or the
node leaving the membership, or the node's own refusal. Like every failed command's message, it is
the whole chain of the report, as [Errors And Diagnostics](./errors-and-diagnostics.md#rendering)
describes.

The reply carries the schema and precedes every row. Delivery is held back until the reply is queued
on the control lane, which the transport always serves first. When the reply cannot be queued,
because the request was cancelled, the session ended, or the reply did not fit the session limits,
the generation is abandoned before it delivers anything, so a client never receives rows it has no
schema for. Batches the relay published during the opening are not delivered.

### Encoding From Arrow Columns

The subscriber's node encodes Row frames directly from the Arrow batch it received. It validates the
batch against the announced definition once, then writes each selected cell from its typed column
into the FlatBuffers builder; no JSON object, map of fields, or intermediate row is built. Every
Plexus type has exactly one cell type, `DATETIME` travels as signed nanoseconds since the epoch,
`DURATION` as a signed count of nanoseconds in a `DurationCell`, floats keep their exact bits, and
`BYTES` travels as raw octets. The batch a client producer submits and an emitter consumer receives
is Arrow, where a `DURATION` field is a `Duration(Nanosecond)` column of the same signed counts; a
duration column of another unit or an integer column is another schema and is refused. The text a
client renders a row in writes a duration as its literal, such as `"1h 30m"`. A `DECIMAL<p, s>`
field's type is a `DecimalFieldType` naming its precision and scale, and each value travels as a
`DecimalCell` holding only its unscaled integer, the value times ten to its scale, in two's
complement little-endian order: 16 bytes for a precision up to 38, 32 above it. The cell repeats no
digits, so it cannot contradict its schema; a reader combines the cell with its field's type, and
holding a batch to its schema refuses a decimal cell of another width than its field's or with more
digits than its precision. JSON row text writes a decimal as an unquoted number, such as `19.90`,
with every digit of its scale. The JSON projection of a typed inspection carries the unscaled
integer, which the section's schema scales.

The batch a client producer submits and an emitter consumer receives is
Arrow, where a decimal field is a `Decimal128` column up to 38 digits and a `Decimal256` column
above, of exactly the field's precision and scale; a value with more digits than the precision
refuses the batch as invalid data. A sensitive field is written as `RedactedCell` in every row,
whether or not it held a value, so the frame reveals neither the value nor its nullness. A null in a nullable field is `NullCell`; a list element is never null
or redacted. A null fixed array has no visible elements: physical child nulls masked by its Arrow
validity are not encoded.

A frame holds rows of one branch. Its branch key is written once per frame, with sensitive
key fields redacted, and is absent exactly when the relay is unparametrized. The encoder groups the
selected rows of a relay batch into runs of adjacent rows with the same branch key, so interleaved
branches produce one frame per run.

A frame holds at most the node's rows-per-subscription-frame capability, 256 by default, and at
most the announced frame limit in bytes. When a row does not fit the
frame being built, that frame is finished and the row starts the next one. A row that does not fit
an empty frame cannot be delivered at all; the encoder then reports every selected row of that relay
batch as skipped with cause `EncodingFailed`, and the subscription stays open. Each subscription
encodes its own frames, so two subscriptions to one relay never share a frame.

### Selection, Sampling, And Delivery

Each row passes the subscription's predicate, then its sampling, then its delivery mode:

The delivery owner supplies its node's bounded executor to predicate evaluation together with
the batch's domain-time snapshot. The selector borrows that executor for the call.

- **Predicate.** The `WHERE` expression is an ordinary `BOOL` expression over the relay record. A
  row is selected only where it is true, so a null result does not select it and is not reported.
  When a predicate is present, each relay batch takes one domain-time snapshot on the subscriber's
  node, so every row and every volatile function of the batch sees the same instant. Rows whose
  evaluation fails are counted and reported once per batch as skipped with cause `FilterFailed`, and
  a batch whose domain time cannot be read is skipped whole with cause `DomainTimeUnavailable`.
- **Sampling.** `BATCH SAMPLE RATE` is applied to each selected row after the predicate, with a
  pseudo-random draw shared by every subscription on the node. A rate of 1 passes every row and a
  rate of 0 passes none.
- **`BLOCKING`.** A frame waits for room on the session's subscription lane. While it waits, the
  subscription stops taking batches, and each batch it has not taken keeps its place in its branch's
  part of the relay. Once all places of a branch are taken, the producers of that branch wait, and
  so do its runtime consumers, while other branches go on. On another node than the relay's owner,
  it holds back the owner's next delivery of the branch to that node, which waits within its relay
  admission bounds. The wait lasts only while the branch of the rows takes records, as far as the
  node [has heard](./data-plane-concurrency.md#what-a-branch-has-in-motion). Once the branch drains,
  because its [`TTL`](./relay.md#ttl) passed, or is removed, rows that find no room are discarded
  and counted, and `SubscriptionDeliveryLost` carries the count as soon as the lane has room: before
  the subscription's next frame, or on its own when no frame follows. Rows that find room are
  delivered as always, and so is every frame the lane already holds.
- **`DROPPING`.** A frame that finds the lane full is discarded, and its rows are counted. Before
  the subscription's next rows, the session sends `SubscriptionDeliveryLost` with the count, if that
  report itself finds room; otherwise the next rows are discarded too and counted with the rest.
- **A branch that ended.** Nothing of a branch that its parametrizer removed waits for a client. The
  rows a subscription had not taken are delivered as far as the lane has room at that moment,
  whichever way the subscription delivers, and the rest is counted. A `BLOCKING` subscription sends
  `SubscriptionDeliveryLost` with that count as soon as the lane has room, a `DROPPING` one before
  its next rows.

The subscription lane's capability-derived capacity is shared by every subscription of the
session, 16 frames by default. One slow
`BLOCKING` subscription therefore also holds back the session's other `BLOCKING` subscriptions and
makes its `DROPPING` ones drop, while replies and session events keep flowing on the control lane.

### Fan-Out Across Nodes

The relay owner is the only fan-out source. It delivers each admitted batch to its local
subscriptions, to every node that advertises interest in the relay, one that has only been silent
for a moment included, and to its runtime consumers. Subscriptions and runtime consumers get a batch
side by side. A subscription with room therefore shows a batch that a runtime consumer has no room
for yet, and a subscription without room keeps that batch from no runtime consumer; it holds back
only its branch's place (and thus the branch's next batch), never the batch's acknowledgement. Nodes
that it sends a batch to at the same time share one encoded Arrow body; a node that also hosts a
runtime consumer of the relay receives the batch once, for that consumer, and its subscriptions
piggyback on that delivery. Each batch reaches a subscription at most once. Delivery to a node is
ordered per branch; batches of different branches may arrive in a different order than the owner
published them. The subscription copy carries no acknowledgements, so a subscriber never holds back
an ingestor's acknowledgement beyond the time its `BLOCKING` backpressure takes.

### Generations, Endings, And Cleanup

Every frame about a subscription carries its handle. A name reused after deletion, or after the
server ended its generation, opens a new generation, and the protocol never lets a frame about one
generation be taken for another. That fence matters: the `SubscriptionEnded` of an earlier
generation can still be queued when the same name is opened again, and because replies travel ahead
of queued subscription frames, it can reach the client after the new generation's opening reply.

The server ends a generation with `SubscriptionEnded`, its last frame, in two cases. `RelayChanged`
means the relay was redefined, so the schema the subscription announced no longer describes its
rows: a payload field's name, position, type, nullability, or sensitivity changed, the relay became
parametrized or unparametrized, or its parametrizer or branch key schema changed. `RelayRemoved` means the relay,
or its domain, no longer exists. The relay fan-out ends every subscriber before a batch of another
definition can reach it, so no row of a redefined relay is ever read against the earlier schema.
Stopping and starting the domain, a rebuild that keeps the definition, a capacity or
materialized-state change, and an ownership move keep the subscription delivering.

Deleting a subscription, or ending its session, withdraws it at once, even while its client reads
nothing: the frames it still has queued are discarded, it stops waiting on the lane, it releases its
relay receiver and its interest lease, and only then is the reply to the deletion queued. Nothing
about the deleted generation follows that reply. A node advertises interest in a relay exactly while
at least one of its subscriptions holds a lease on it, and every lease is released exactly once.

### Gaps

A subscription is a live view. It keeps no offsets, is not persisted, and replays nothing. The
protocol reports the losses the server knows of and states which ones it cannot report:

| Loss | Reported to the client |
| --- | --- |
| Rows a `DROPPING` subscription discarded | `SubscriptionDeliveryLost` before its next rows. A count still outstanding when the generation ends, or when no further rows follow, is not reported. |
| Rows a `BLOCKING` subscription had not read when their branch drained or was removed | `SubscriptionDeliveryLost` as soon as the lane has room, whether or not further rows follow, and before the generation's end |
| Rows whose predicate failed | `SubscriptionRowsSkipped` with `FilterFailed` |
| A batch without domain time | `SubscriptionRowsSkipped` with `DomainTimeUnavailable` |
| A batch with a row too large for a frame | `SubscriptionRowsSkipped` with `EncodingFailed` for every selected row of the batch |
| Batches published while the subscription was opening | Not reported; they precede the subscription |
| Batches lost in transit while relay ownership moves or a node-to-node delivery fails | Not reported; the nodes log them |
| Batches published while the session's node is silent for longer than `NODE_UNAVAILABILITY_TIMEOUT` and then returns | Not reported; they are not sent to it. The relay owner's log says when the node left and joined. A shorter silence loses nothing: the relay waits for the node |
| The session itself | Not reported by the server, whose session is gone; the Rust client reports an interruption of each subscription the server had not ended |
| A restoration the new session refused | Not a server event; the Rust client reports each refused attempt with its typed cause and what it waits for before the next, and the gap lasts until an attempt succeeds. A refusal that says the relay was removed or redefined ends the subscription instead, reported as the server's `SubscriptionEnded` would be |

### Restoration And Bounded Consumers

Nothing on the server restores a subscription. A client that wants one to outlive its session opens
it again on the next session, which is a new generation with a new schema announcement, and must
treat the time between as a gap. The Rust client does this for every subscription it holds that the
server acknowledged and did not end, and fences its restoration by generation: a late reply for an
attempt the caller has since cancelled is followed by a deletion before the name can be reused, and
rows of a generation the client no longer holds are ignored. Every restoration carries the schema
of the generation it replaces as its `expected_schema`. A restoration the new session refuses as
`RelayNotFound` or `DomainNotFound` ends the subscription as `RelayRemoved`, and one it refuses as
`RelayChanged` ends it as `RelayChanged`: the client reports `Ended` with that reason and the
server's message, exactly once, and the subscription reads `Ended` as if the server had ended its
generation. Any other refusal is reported as a restoration failure with its typed cause and what
the client waits for, and sent again on that session once that happens: the serving node's
`RefusedOpenAvailable` naming the refused request, the end of the client's own transaction, one of
its own requests being answered, or, for a refusal nothing announces, a growing wait, as
[Reconnecting A Session](#reconnecting-a-session) and [Refused Opens And Their
Announcements](#refused-opens-and-their-announcements) describe. Each interruption, refused attempt and ended restoration reaches the caller's next read
as soon as the client records it, without waiting for another change to the subscriptions it holds.

A generation the server ended is never restored, because a new session would not change why it
ended: its relay was redefined, so the announced schema no longer describes its rows, or the relay
no longer exists. A restoration the server refused for one of those reasons ends the same way, so a
relay removed or redefined while the client had no session ends its subscriptions just as it ends
them while a session holds them. The Rust client applies `SubscriptionEnded` as the frame arrives,
before it queues the end for its caller, so the subscription reads `Ended` from then on, even to a
caller that has not read the end yet. It stays `Ended` across later sessions until its caller
subscribes again under the same name, which opens a new generation that announces the relay's
current definition, or deletes it. The end reaches the caller exactly once, after the generation's
other events: when the session ends before the caller reads it, the client discards that session's
unread events as it does for every subscription, reports no interruption, and reports the end
itself. The one exception is a subscription whose events overflowed the client's queue, for which
the consumer overflow stays the last event of its generation.

A deletion asks the server only while an open session may hold the subscription. A subscription
whose session ended, including one whose delivery had already failed, is deleted without a request,
and so is an interrupted subscription the current session refused to open again: no session holds
either, so the client simply stops wanting it and releases the name. A subscription the server ended
is deleted without a request too: the server keeps an ended name only until it is reused or its
session ends, and nothing of the ended generation remains to release. A deletion whose session ends
before it is answered is complete, because the subscription ended with that session. A deletion that
waited for an opening or a restoration still in flight asks the server only if that request opened
the subscription. Only a name the client never held is always asked about, on a new session if the
current one ended, and a refusal leaves that name free. Each subscription moves through `Creating`,
`Active`, `Interrupted`, `Restoring`, `DeliveryFailed`, `Ended`, `Closing`, and `DeletionFailed`:

```mermaid
stateDiagram-v2
    [*] --> Creating: subscribe
    Creating --> Active: opening reply
    Creating --> [*]: refused
    Creating --> Interrupted: session lost after the server opened it
    Active --> Interrupted: session lost
    Interrupted --> Restoring: next session
    Restoring --> Active: opening reply for a new generation
    Restoring --> Interrupted: refused for now; reported, then retried on the same session
    Restoring --> Ended: refused as removed or changed; reported as its end
    Restoring --> Interrupted: session lost; retried on the next session
    Active --> DeliveryFailed: the client's event queue overflowed
    Active --> Ended: SubscriptionEnded
    DeliveryFailed --> Ended: SubscriptionEnded
    Ended --> Creating: subscribe under the same name
    Active --> Closing: unsubscribe
    Creating --> Closing: unsubscribe
    Restoring --> Closing: unsubscribe
    DeliveryFailed --> Closing: unsubscribe while its session is open
    Interrupted --> [*]: unsubscribe, which no session is left to answer
    DeliveryFailed --> [*]: unsubscribe after its session ended
    Ended --> [*]: unsubscribe, which needs no request
    Closing --> [*]: deleted, the session ended, or the opening it waited for was refused
    Closing --> DeletionFailed: deletion refused
    DeletionFailed --> Closing: unsubscribe again
    DeletionFailed --> [*]: the session ended
```

A consumer must stay bounded however fast rows arrive, and must never let an unread event hold back
a reply. The Rust client charges each subscription event for the whole frame its rows keep alive and
for the event itself. By default one subscription holds at most 32 events and one frame of the
frame limit, 4 MiB, with the event that carries it; all subscriptions together hold four times as
much, 128 events and 16 MiB of frames with their events. The native client exposes these local
record, frame-retention and aggregate-multiplier capabilities through `ConnectOptions`; the
[CLI flags](client-tools-cli.md#connection-capabilities) project the same validated settings.
Each exchange installs the byte allowances from its announced frame size while retaining those
configured counts. Unrepresentable derived retention refuses opening before activating a new
queue generation. An event that does not fit drops that subscription's
queued events, reports a consumer overflow, and marks the subscription `DeliveryFailed`; the reader
that routes replies never waits. An event stops counting once the application reads it, so a
subscription whose events are read before the next one arrives stays within its own allowance
however wide the server's frames are, and overflows only when other subscriptions have filled the
total. The gRPC receiver shares its receive buffer with a frame of 64 KiB or more rather than
copying it, so a retained frame costs about its own size: four subscriptions each holding one
4.17 MB frame kept 16.78 MB live for 16.69 MB of frames, and the receiver keeps the allocation of the
last large frame it read as its receive buffer after that frame is released. The CLI bounds its
terminal output to 128 lines and 1 MiB, cuts a line above 8 KiB, and reports how many lines it
omitted. It keeps reading every stream across reconnects, and when the client cannot reopen a
session to restore subscriptions or clocks it prints why while the client keeps trying. The web
console keeps at most 256 lines and 256 KiB per REPL and per subscription
tab, and marks where it omitted earlier lines. It keeps the latest 256 commands and 256 KiB of its
command history and the snapshot of the one domain it observes. It holds at most 64 requests of its
controls waiting for a connection, carrying at most one announced frame of text (4 MiB by default). Connected controls can admit at
most 256 outstanding requests carrying at most four announced frames of text (16 MiB by default). The console installs both bounds at every opening and retains the last local retention bound during reconnection; before its first opening the bound comes from the declared default. Its existing session tick continues checking changed credentials while the opening waits, before any ordinary request is admitted. Setup also restores the retained tabs,
selected domain and clock, and transaction even with a full control backlog, so that backlog can
recover. Every request kind shares the 64-place in-flight window,
including lookups, domain selection, restoration and transaction attachment. Connection setup and
reattachment progress ahead of ordered work that waits for them; other waiting controls respect
ready work's issue order, so a stream of lookups cannot keep overtaking earlier commands. A waiting
completion or choice
lookup is replaced by the latest one for that input or control; a superseded sent lookup retains
only its request identity until its terminal reply, so it still occupies its server request place.
Its text and partial reply are released immediately, and later parts are discarded without
reassembly; the final part releases its place. Waiting connection-local requests end with that
connection, while ordered commands retain their issue order and execution references. A request
past either outstanding bound is not sent, and the control that issued it reports why.
A command possibly handed to an ended connection keeps its original execution reference and
issue order if the next peer's smaller bound cannot encode its replay. The console reports that
the outcome remains unresolved and parks that replay until a fresh opening; it neither labels the
command failed nor discards a pending backup. Later ordered commands remain behind it, while
connection controls can progress. Existing retained text is not copied or enlarged when a new
admission bound is smaller; controls carrying no text may still fit the count bound. A request
that was never handed over keeps its ordinary local encoding refusal.


A reply the console cannot decode or reassemble, or whose body does not answer its request kind,
ends that session as a protocol violation. The unanswered commands retain their complete requests,
issue order, execution references and uncertain-outcome retry delays. Recovery restores the
session before sending them again through the same bounded window; an unreadable reply never
settles a command as failed.

A tab whose generation the server ended with `SubscriptionEnded` turns ended in the web console. It
keeps its rows and the reason, and it is not restored on a later connection, which would not change
why the server ended it. The operator resubscribes it under the same name, which opens a new
generation announcing the relay's current schema, or closes it. Closing an ended tab sends no
deletion: the server keeps an ended name only until it is reused or the session ends, and nothing
of the ended generation remains to release.

## Domain Clock Attachment

A session can follow the clock of a domain. `ATTACH DOMAIN CLOCK;` and `DETACH DOMAIN CLOCK;` reach
the server as `AttachDomainClockRequest` and `DetachDomainClockRequest` naming the active domain,
and the reply to an attach carries the `START` generation and the clock as the serving node has it
installed. [Sessions](./sessions.md#domain-clock-attachment) owns the public contract and [Domain
Clock](./domain-clock.md#session-attachment) owns how an installation and accepted progress become
observations; this section places the attachment in the protocol.

An attachment is not a subscription, and the protocol keeps the two apart end to end. It reads no
relay, takes no interest lease, and has no name or generation of its own: it is keyed by its domain,
so a session follows each domain clock at most once, and every frame about it names the domain. Its
frames travel on the control lane rather than the subscription lane. Attach and detach run on the
ordered lane, in order with the session's commands. The attach reply is queued before delivery
starts, so its state precedes every frame. If the installation has not changed since the reply and
the node already holds a tick of that generation, its newest tick is the first frame after the
reply. Each changed installation arrives
as `DomainClockObserved` before any tick of its generation. A committed unassigned authority
produces uninstalled and then the same mapping on reassignment; a direct authority move retains the
mapping and produces no state frame.

`DomainClockTicked` carries the domain, generation, nonzero tick id, logical boundary, the
authority's UTC observation, and the serving node's logical reading from a clock snapshot taken
when the frame is built. The three timestamps use signed Unix nanoseconds. The serving reading lets
a client anchor itself even when its local UTC differs from the cluster's. The runtime publishes
only accepted progress, fenced by generation and authority; a late attachment reads the newest
accepted tick without waiting for another one. Tick ids can skip when the authority coalesces
missed periods or a slow client's pending tick is replaced.

A state frame waits for room on the control lane, and changes published meanwhile collapse into
the newest installation. A tick occupies one replaceable slot per attached domain, including while
the control lane is full, so a slow client never accumulates a tick backlog. Delivery withdraws a
pending tick when state changes and rechecks installation before selecting another. Detach stops
delivery before its reply is queued, so nothing about the domain follows that reply. When the
serving node no longer has the domain, `DomainClockAttachmentEnded` with reason `DomainRemoved` is
the last frame about the attachment.

Every node serves attachments from its own installation, which it derives from the same committed
revision as every other node, and from progress it already accepted, so an attachment adds no
interconnect traffic and survives nothing: it ends silently with its session. The Rust client
reports the gap as an interruption when the session ends, clears its previous tick, and attaches
every clock it followed again on its next session. An attach that session refuses as
`DomainClockAttachRefused`, or rejects without serving it, is reported as a restoration failure with
its typed cause and sent again on the same session once its wait ends: an announcement, the end
of the session's transaction, an answer to another of its requests, or, for a refusal nothing
announces, a declared retry; an attach it leaves
unanswered past the request timeout ends that session instead, and the next session attaches the
clock again, which a caller already waiting for clock events opens at once. A reply that the
session already follows the clock moves the attachment to that session: the caller keeps the clock
the previous session last reported, without a tick, until that session's later state or tick
frames arrive. When the new session's attach reply arrives before the old session ends, as after a
leader redirect, the attachment moves without an interruption: the client reports the clock only
if it changed, keeps the newest tick of a clock still paced in the same generation, and reports a
tick of the new session only when it is newer. A detach the client sends while a clock waits to be
restored reaches the current session: a closed session is opened again first, which attaches the
clock before the detach releases it, and an open session that has not restored it answers
`DomainClockNotAttached`, after which the client no longer follows the clock. The client sends no
restoration attach of a clock behind a detach of it: a detach waits until every restoration attach
already decided for the clock is sent, so each reaches its session first, and a restoration that
would attach the clock while the detach is in flight waits for the detach to end and attaches it
only if the client still follows it. After
`DomainClockAttachmentEnded`, a detach is answered `DomainClockNotAttached` and an attach is served
as a new attachment. The shared binding exposes this event stream through
`nx_session_next_clock_event` and a dedicated retained `nx_clock_event` handle, and the clock the
client holds for each followed domain, starting with the one the attach reply carried, through
`nx_session_domain_clock` and a retained `nx_domain_clock` handle. The web console
attaches the selected domain clock once per session, detaches it on selection changes, and restores
it on reconnect before it attaches its transaction again; its REPL sends the same typed requests for
explicit attach and detach statements.
These requests enter the console's bounded session hand-off; a local refusal is shown to the
operator and sends no request. Both requests are refused while the session holds a transaction,
like every other session-local request: an attach as `DomainClockAttachRefused` with the refusal
`InTransaction`, which a later attempt can overcome once the transaction ends, and a detach as
`RequestFailed`.

A node answers an attach only once it has installed the cluster's committed domains since it
started. Before that it holds no domain, so it cannot tell one the cluster lacks from one it has not
installed yet, and an attach that reaches a restarting node waits on the ordered lane rather than
hearing that a live domain was not found. The server bounds that wait only by the session, as it
bounds every wait, so a client that needs an answer sooner applies its own deadline. Ordered
requests the session sends after the attach wait behind it. `DomainNotFound` therefore always means
that the committed state the node installed holds no such domain, and the Rust client ends an
attachment it was restoring when a new session answers it so, as it does after
`DomainClockAttachmentEnded`.

The CLI's `domain-clock` subcommand uses the Rust client's typed attach reply and clock event
stream. It prints the reply and then the same state, tick, interruption, and end lines as its REPL,
including the fresh state after the client restores an attachment. A read that cannot restore a
session within one retry deadline prints the same continuation notice as the REPL and reads
again. A permanent attachment end exits with status `0`; a terminal `SessionClosed` exits with
status `1`. Ctrl-C detaches an attachment last reported held; while an interruption or failed
restoration is outstanding it exits without reconnecting solely to detach. An attach refusal
exits nonzero with its typed reason.

The dedicated `subscribe` subcommand observes the completion of its existing event reader, so it
does not compete with that reader for events. It prints the final end notice and exits with status
`0` when the server ends its subscription, including a permanent end discovered during
restoration. Other CLI modes keep observing unrelated subscriptions and server notices. Their
bounded terminal queue, line limits and dropped-line notices are unchanged.

## Producers

A session can open producers that submit typed batches to a
[client ingestor](./ingestors.md#client-ingestors). [Ingestors](./ingestors.md#client-ingestors)
owns what an ingestor admits and how an outcome is decided, and [Sessions](./sessions.md#producers)
owns the public contract of a producer; this section places producers in the protocol.

### Opening, Submitting, And Closing

`OpenIngestorRequest` names a domain explicitly, the ingestor, the fields the producer expects, and
the window it asks for: how many batches and how many bytes it may hold at once. The open runs on
the ordered lane. The serving node checks the session's transaction binding, the requested limits,
the committed domain state and schedule, and the ingestor's kind, reserves room in the session's
budget of 32 producers and its committed byte cap (32 MiB by default), and attaches the producer
through the node that executes the ingestor, which checks the expected fields against the
execution it runs. An open reserves no node memory, and no node refuses it for lack of memory. The
reply is `ProducerOpened` or a typed `ClientProducerRefusal` with a message; a refused open leaves
nothing attached and reserves nothing. `ProducerOpened` carries the domain, the ingestor, and a
`ClientProducerDescription`: the attachment identity, the input schema, the domain's `START`
generation, the endpoint contract digest, the ingestor's window, ACK timeout and retry backoff, the
granted window with the largest batch one submission may carry, and whether admission is open. The
largest batch is at most what one frame of the session carries beside its submission envelope, and
never more than the window. When the producer is attached through another node, it is also at most
what one frame between the two nodes carries, which can be less
([Client Producer Links](./interconnect.md#client-producer-links)). It is never more than the
`intake` memory pool of the serving node or of that other node, so every credit within it can be
held once memory frees. The serving node answers a credit request above it at once as
`ProducerCreditNotGranted` with `BatchTooLarge`, holding nothing, and the producer stays open.

A producer sends a batch only within credit the server granted for it, and credit is granted only
for memory the server has reserved. `ProducerCreditRequest` names the producer and the bytes of the
batch the client is about to send, at most the largest batch. It counts against the producer's
window from the moment it arrives, together with the producer's other requested credit, its unused
credit and its batches without a terminal reply; a request beyond the window ends the producer as
`ProtocolViolated`, as a batch beyond its credit always did. A request within the window but for
more than the largest batch is answered at once `ProducerCreditNotGranted` with `BatchTooLarge`, and
the producer stays open, as a batch above the largest batch always did. The serving node reserves
the bytes in its `intake` memory pool, and for a producer attached through another node, that node
reserves them in its own `intake` pool too. While a pool is short the request waits, and so does
the batch behind it, while every other request of the session keeps moving. The reply, `ProducerCreditOutcome`, is
`ProducerCreditGranted` once the memory is held, or `ProducerCreditNotGranted` with nothing held and
a typed `ProducerCreditRefusal`: `ProducerEnded` when the producer is not open (it was closing,
closed or ended, or this session never opened it), or `BatchTooLarge`. Like a submitted batch, a
credit request cannot be withdrawn: a `CancelRequest` naming it is refused with `InvalidRequest`,
its reply always follows, and closing the producer answers every credit request still waiting
`ProducerCreditNotGranted` with `ProducerEnded`. A granted credit stays until a batch uses it or
the producer is released. When a producer is attached through another node, the two nodes reserve
a credit's memory one after the other, the node with the lower name first, so producers forwarded
in both directions between two nodes never wait for each other's memory. Credit requests run beside
the ordered lane and, like submitted batches, are bounded by their producer's window rather than by
the session's in-flight limit. Each credit costs one round trip before its batch: a client that
holds several batches asks for their credit together, within the window, so those round trips
overlap, while a client that sends one batch and waits for its outcome before the next waits two
round trips per batch.

The ordered open captures the session's authenticated user name and carries it to the ingestor
owner. Every row of that producer's batches reads the same identity as `metadata.user`, including
through a forwarded attachment. The user is supplied by session authentication; an application
cannot choose it in the producer open or substitute an Arrow payload field for it.

The request identity of the open names the producer: every later request and frame about it carries
that identity as its `ProducerId`, so a client needs no second identity space. The producer accepts
batches from the moment its reply is queued. It belongs to the session: `USE` does not retarget it,
and it cannot be opened while the session holds a transaction.

`SubmitBatchRequest` carries the producer, the request identity of the granted credit it uses, and
one canonical Arrow IPC stream as opaque bytes. One credit carries one batch of at most its bytes.
The receive loop takes the credit and hands the batch, with the memory the credit holds, to the
producer's task without waiting for anything. A `SubmissionOutcome` or an ordered sequence of
`SubmissionRowsPart` replies follows when the outcome is decided. The producer releases the batch's
memory and its share of the window before queuing the reply. The session never decodes a batch.
The node that executes the ingestor validates and admits it. A batch that names no granted credit of its
producer, a credit already used, or a credit smaller than the batch is answered at once as not
admitted with `CreditExceeded`. The producer is closed and later ended as `ProtocolViolated`.
Its earlier submissions still receive their outcomes. A temporarily refused batch has released its
credit with that answer, so the client asks for credit before sending the batch again.

`CloseIngestorRequest` stops admission for the producer: its queued batches are refused, its
admitted batches are answered as they resolve, its credit requests still waiting are answered
`ProducerCreditNotGranted` with `ProducerEnded`, its unused credit is released, and the close is
answered `Closed` once
every batch has its outcome, or `NotOpen` when the session holds no producer by that identity.

### Outcomes, Admission, And Ends

Every submitted batch has one terminal outcome. When any row has a result other than completed,
the outcome lists those rows in submission order. Row indexes start at zero.

- **`NotAdmitted`.** No row entered the graph. The cause is an `InvalidBatch` defect, `Suspended`,
  `Busy`, `Draining`, `ProducerEnded`, or `CreditExceeded`. `InvalidBatch` and `CreditExceeded` are
  final for the batch. The others refuse it for the attachment's sake: after `Suspended`, `Busy` or
  `Draining` the same batch can be admitted there once admission is open, and after any of them on
  the producer's next attachment.
- **`Completed`.** Every row completed under the graph's acknowledgement rules. This reply
  carries no row table.
- **Row results.** The typed table names each row whose result is not completed:
  - `AckTimedOut` or `Rejected` carries a bounded, non-sensitive message and may already have had
    effects.
  - `Interrupted` names a row still unresolved when execution stopped or the producer ended, and
    may already have had effects.
  - `Throttled` names a row refused by a `RATE LIMIT … SKIP` clause before entering the graph; its
    message is empty and it carries a non-negative `retry_after_nanos` wait duration from the
    refusing clause.
  - `NotTaken` names a row that never entered the graph because a `RATE LIMIT … PAUSE` clause
    stopped admission at or before it; its message is empty and `retry_after_nanos` is absent. Its
    batch credit is released with the answer, and the server sends `ProducerAdmissionChanged`
    (`Suspended`) ahead of the answer until the limiter's refill instant, then `Open`.
  The acknowledged rows complete even when other rows in the same batch fail, are throttled, are
  not taken, or are interrupted.
- **`OutcomeUnknown`.** `OwnerLost` means the node executing the ingestor, or the connection to
  it, was lost before the serving node could establish the batch's results.

A row table can be larger than the connection's reply byte or collection limits. The server sends
`SubmissionRowsPart` frames with the submission request ID after every row has a result. Each part
carries the original row count, the total number of noncompleted rows and the offset of its first
entry in that ordered list. Its entries carry the original row index, a typed result, an optional
non-negative `retry_after_nanos` duration (present only for `Throttled`), and up to 256 bytes of
diagnostic text (empty for `Interrupted`, `Throttled`, and `NotTaken`). The frame's negotiated
string limit may shorten that text. The client verifies the counts, order and original row indices
across parts. It returns one batch outcome only after the complete table arrives.

An individual row can be rejected when one of its routes fails, even if another route has already
produced an effect. Later submissions follow the configured route buffering, so their rows can
share a branch buffer with earlier rows.
The session never replays a batch: the client decides. A batch that was not admitted left nothing in
the graph, so sending it again unchanged repeats nothing. A row that failed or whose outcome is
unknown may already have had effects.

`ProducerAdmissionChanged` tells the client that admission is `Suspended` or `Open` again. Changes
are coalesced, so a client that reads late receives the newest state. `ProducerEnded` carries a
`ClientProducerEndReason` and is the last frame about the producer; every batch it held has its
outcome before it: `EndpointChanged`, `EndpointRemoved`, `DomainStopped`, `Relocated`,
`ShuttingDown`, `OwnerLost`, or `ProtocolViolated`. [Ingestors](./ingestors.md#producers) says
which change causes each. A producer closed by its client ends with the close reply and no
`ProducerEnded`.

During an ingestor alteration, admitted buffered batches keep their original outcome and credit
while admission is suspended. The server drains them before publishing the replacement contract,
including partial branch batches that must first pass through a shared relay. An intake hold and
the full entity hold overlap, so no intermediate `Open` admits work between those phases. A failed
drain keeps the committed contract and producer attachments; it does not replay an unresolved
submission. A successful contract change delivers the admitted outcomes before `EndpointChanged`.

### Ordering And Backpressure

Each producer has one task on the serving node that is the only writer of its replies and frames, so
a batch's outcome, the producer's admission changes, and its end reach the client in the order the
ingestor produced them. Outcomes, admission changes, and ends travel on the control lane. A batch
keeps its credit's memory and its share of the window until its reply is queued, so a client that
asks for credit only once an earlier reply freed room never exceeds its window, and a producer
whose client stops reading outcomes stops receiving room for new batches. Every byte a producer
holds on the serving node, and on the executing node of a forwarded producer, was reserved in node
memory before the client could send it. When memory is short, credit waits and producers slow down
instead of being refused. Neither the receive loop nor a producer's task ever waits for memory, so
acknowledgements, settlements, commands, subscriptions, and clock frames keep moving beside a
producer that waits for credit.

The ingestor admits a producer's batches in the order they reach it. When a `RATE LIMIT … PAUSE`
clause stops a batch mid-way, the server suspends admission across every producer of that ingestor
and refuses queued unadmitted batches as `Suspended`, releasing their credit. The client keeps the
`NotTaken` suffix of that batch and submits it as a continuation once admission opens again, ahead
of any later batch of the same producer so later batches never overtake rows not taken. A batch
refused as `Busy`, `Suspended` or `Draining` reaches the ingestor again only when the client sends
it again once admission is open and earlier continuations have finished.

### Forwarding To The Executing Node

A client may open a producer through any live node. When the serving node does not execute the
ingestor, it opens a producer link to the node that does over the interconnect, reserves the
producer's bytes in its own budget, and relays the batches, outcomes, admission changes, and end;
the executing node reserves the same bytes again for the batches it retains. [Cluster
Interconnect](./interconnect.md#client-producer-links) owns the link. The client sees the same
protocol either way. The executing node admits a forwarded batch only after the serving node cleared
it, so when the link is lost, whether the executing node crashed or stopped answering, the serving
node still knows which batches may have entered the graph. Every batch it never cleared is answered
`NotAdmitted` with `ProducerEnded`, which the client may send again on the producer's next
attachment without duplicating its effects; every batch it cleared has an `OutcomeUnknown` with
cause `OwnerLost`; and the producer then ends as `OwnerLost`. When the serving node itself is lost,
its sessions end with it, as [When The Session Ends](#when-the-session-ends) describes.

### When The Session Ends

When the session ends, including because the node that serves it crashed, its producers detach: the
executing node stops accepting their batches, drops the ones it held queued or awaiting their
clearance without admitting them, answers nobody, and lets admitted batches finish in the graph. No
server attachment survives the session. The Rust client retains the application's desired producer
and its submission ledger. It reports every batch sent without an outcome as
`OutcomeUnknown(SessionLost)` and never resends it. A batch the server holds nothing of stays with
the producer: one that waited for admission, credit or its backoff, or that an attachment refused
because it was ending. The client restores the session for it by itself and sends it once the
producer is attached again. It reports the batch as `NotAdmitted(ProducerEnded)` only when the
producer handle ends, or when no other session can follow: the client knows no server to open one
on, or a [fatal client error](./client-host-bindings.md#fatal-client-errors) ended the session. On a
new exchange it sends a fresh `OpenIngestorRequest`, compares the returned `START` generation,
endpoint contract, schema, policy and grant with the first open, then publishes the new attachment
to the same producer handle. A different generation or contract, a removed or stopped endpoint, or
an incompatible schema makes the handle require an explicit new open. Temporary owner and capacity
refusals are sent again once the serving node announces them, or after the declared retry for a
refusal it does not announce, while the new exchange lives ([Refused Opens And Their
Announcements](#refused-opens-and-their-announcements)). A reopening the session rejects as
`TooManyRequestsInFlight` is sent again once one of the client's own requests is answered, and one
rejected as `ServerBusy` after a declared retry; neither ends the handle. Meanwhile the handle stays
restoring, and the client reports no restoration failure event for a producer or a consumer. Closing
or dropping the handle fences a late open and releases any attachment it created. The shared binding
opens producers through these same Rust client handles, so its hosts restore them the same way; the
web console does not open producers.

A serving node whose runtime has not yet passed its process-start linearizable catch-up barrier
refuses producer and consumer opens as `EndpointUnavailable`. Its local domain snapshot may still
show the state before a committed `START`, so it does not classify a missing or stopped endpoint as
terminal until that barrier passes. The serving node announces this temporary refusal once it
passes the barrier, and the client opens the endpoint again then.

The node that executes the endpoint answers only for the endpoint it runs. The serving node has
already checked the open against the committed domain and schedule, and the executing node's
installation trails them until it has installed its domains again after it started, or the
revision the serving node read. An open that finds no endpoint there is therefore
`EndpointUnavailable`, never `DomainNotFound`, `DomainStopped`, `IngestorNotFound` or
`NotClientIngestor`. A restored producer whose open reaches a restarted executing node before that
node installs its domain retries instead of requiring an explicit new open, and a removed or
stopped endpoint is still classified, by the serving node, on the next attempt.

A transient failure while reconstructing the executing node's graph does not require a client to
submit another configuration command. The node's background installation supervisor retries the
current admitted revision on the admission loop's half-second cadence, or sooner on a committed
schedule or domain update. Until installation completes, opens are refused as
`EndpointUnavailable`, and the serving node announces them once the executing node runs the
endpoint.

Node byte capacities derive from memory or explicit local overrides;
[Execution Capabilities](node-settings.md#execution-capabilities) defines those admission ceilings.

## Emitter Consumers

`OpenEmitterRequest` names the domain and `TO CLIENT` emitter, an exact field list, and requested
outstanding batch and byte limits. The serving node validates the committed schedule and schema,
reserves the requested bytes against the session's committed cap (32 MiB by default), and attaches
to the executing node before sending `OpenEmitterOutcome.Opened`. It refuses an open that cannot
hold the emitter's maximum IPC batch. No node reserves memory for a consumer at its open, and no
open waits for memory or is refused for lack of it: the emitter's node charges each delivery to its
`bulk` memory pool when it prepares it, waiting while the pool is full, until the application
settles it. A consumer attached through another node sets nothing aside on that serving node, which
asks the executing node for one delivery at a time, the next as soon as the client takes the last
one, and so holds at most one delivery the client has not read ([Client Consumer
Streams](./interconnect.md#client-consumer-streams)). A client that reads slowly holds back only its
own consumer: the deliveries its serving node has not asked for stay on the emitter's node. At most
32 consumer handles belong to one session. The request identity of the open is its `ConsumerId`. The
protocol and its FlatBuffers shape are identical over native gRPC and the console WebSocket. An
opened reply also carries the domain `START` generation and the emitter endpoint contract
fingerprint. The fingerprint is BLAKE3 of canonical emitter Plexus with flush cadence normalized to
immediate, a `0xff` separator, and the ordered output fields serialized as JSON. A flush-only change
therefore keeps the live endpoint contract while changes to construction, publishing or ACK behavior
do not.

`ReadEmitterBatchRequest` is a concurrent, potentially long read. It occupies one of the 64
ordinary in-flight request places but does not hold the ordered lane or receive loop. Its reply
is a `ReadEmitterBatchOutcome`: `Batch` carries one canonical Arrow IPC stream, a stable delivery
identity, a fresh attempt reference, source relay, opaque branch fingerprint, member count and
execution-time snapshot; `Ended` says the attachment is gone: its emitter endpoint ended, or the
emitter ended the consumer because it left an attempt unanswered past `ACK TIMEOUT`. Once that end
has reached the node serving the session, no read returns a batch the consumer held. It does not
distinguish relocation
from removal or a changed contract. A client retaining the desired consumer reports the
interruption, then checks a fresh open on the current exchange against its pinned generation and
contract. A large reply uses the normal bounded transfer parts. Reading the reply never
acknowledges it. The Rust client decodes a batch only when its stream declares exactly the Arrow
schema of the fields the emitter declared at the open and holds one record batch of the member
count, and treats any other stream as an unexpected reply. The registered
`client-emitter-deliveries` property holds that decoder to the stream a client emitter's connector
writes: the declared schema, every delivered row in order, and every value and null.

`SettleEmitterBatchRequest` carries the consumer, attempt reference, and `Ack`, `Retry`, or
`Reject` with a bounded non-sensitive reason. It runs beside the ordered lane and answers with
`Confirmed`, `StaleReference`, `WrongConsumer`, `InvalidReason`, or `ConsumerEnded`. An ACK waits
for that confirmation. ACK is idempotent while its bounded result remains; a reference revoked by
retry, timeout, detach, or reassignment cannot settle a newer attempt, and once its consumer ended
a settlement answers `ConsumerEnded`. The emitter's physical
backoff controls retry. `CloseEmitterRequest` detaches and answers `Closed` or `NotOpen`.

The emitter assigns an attempt to a consumer when it hands the attempt out, up to the consumer's
window and before any read asks for it, and the attempt's `ACK TIMEOUT` runs from then. A read the
server answers with a batch hands that attempt to the client, so a reply nobody waits for would
strand the attempt until its `ACK TIMEOUT` ends the consumer. A caller of the Rust client that stops
waiting for a read therefore leaves the read with its consumer, and the next read of the same
attachment receives its reply instead of sending a read of its own; a read of an attachment that
has since ended is dropped with it. Closing a consumer, like closing a producer, sends the close
from a task of its own, so a caller that stops waiting still releases the attachment, and a second
close, or a close while the handle waits to be restored, finds nothing attached and returns at once.
The close also ends every read left with the consumer, including one left while the close ran, so
no read outlives the close of its consumer.

Consumer and producer operations can share one session. A read awaiting output runs beside
commands, producer submissions and their outcomes, clock observations, and consumer settlement.
Each server attachment is bound to its session exchange. The Rust client keeps a desired consumer
across reconnects and emitter relocation, and reports one interruption before the next delivery for
each exchange it lost, whether the loss or a reply racing it is observed first. A read decides under
one lock whether it reports a gap or reads through its attachment, so a loss that arrives as a read
starts is reported by that read before the client recovers the session or restores the consumer; a
later read restores it. The client opens a new attachment only while the generation, contract,
schema and granted behavior still match its original open. Removed or changed endpoints require an explicit new consumer. A delivery
reference remains bound to the exchange that delivered it; the client never sends its ACK on the
replacement exchange, and
a settlement whose answer was lost is uncertain. The serving node forwards remote consumers on an
authenticated relay-class duplex stream and reserves their granted bytes on both the serving and
executing nodes. Loss of the stream or either endpoint revokes outstanding attempts. There is no
durable cursor or consumer result history across an owner loss; upstream replay may be needed.
[Emitters](./emitters.md#client-emitters)
owns the ingestor acknowledgement guarantee and [Cluster
Interconnect](./interconnect.md#client-consumer-streams) owns the forwarding form.

The executing node exports active consumer and forwarding credit gauges, retained IPC work
gauges, and retry, application ACK, and rejection counters. `DESCRIBE EMITTER` reads those values
from the scheduled owner, including when the command enters through another node.

## Refused Opens And Their Announcements

Every refusal of a producer open (`ProducerRefused`), a consumer open (`EmitterRefused`) and a
subscription (`SubscriptionRefused`) carries a `RefusalRecovery` beside its typed refusal. It says
what the client waits for before it sends the open again:

- `Announced`: the session registered this refused open, and sends `RefusedOpenAvailable` naming its
  request once the cause of the refusal has passed. The client sends the open again when it
  arrives.
- `Retry`: nothing announces that the cause has passed. A refusal that opening again cannot cure,
  such as `DomainNotFound`, carries `Retry` too, and the client treats it as its refusal says; a
  client that retries a refusal nothing announces does so at its own declared pace.

The serving node subscribes to every input a cause of the open's kind can read before it judges the
open: the committed schedule, its own catch-up, initialization and applied cluster parameters, the
room the session's own producers or consumers hold, and, for a subscription, its own application
progress. A cause that passes while the open is judged, or between the judgement and the
registration, therefore still ends the wait. A cause that names another node starts its own waits
once the open was judged, each reading the current state once subscribed. The wait for each
registration runs on a task of its own once the refusal is queued, arms no timer, and ends when it
queues its one announcement, when the session ends, or when its registration is replaced or ended.
Its announcement is queued on the session's ordered control lane, behind the refusal it names.

A session holds a bounded number of registrations. It registers at most as many refused producer
opens as producers it may hold, 32, and at most as many refused consumer opens as consumers it may
hold, 32; a refusal beyond either bound is answered `Retry`. For subscriptions it registers at most
one refusal for each subscription name: a later refused subscribe of the same name replaces the
earlier registration, whose request is then never announced, and opening a subscription of that
name ends it. The session holds no more registrations than subscription names, the same bound as
the subscriptions it holds.

A producer or consumer open is refused, and waits, as follows. `EndpointUnavailable` has several
causes, each with its own wait:

| Refusal | Cause | Recovery | What ends the wait |
| --- | --- | --- | --- |
| `EndpointUnavailable` | The serving node has not passed its process-start catch-up barrier, applied the committed cluster parameters, or completed its initialization | `Announced` | The serving node becoming ready |
| `EndpointUnavailable` | The committed schedule places the endpoint on no node, or its target or endpoint contract could not be read from it | `Announced` | The next committed schedule change |
| `EndpointUnavailable` | The node the schedule places the endpoint on does not execute it, or did not answer the open within the open's deadline over a link that stayed | `Announced` | That node executing the endpoint, which it answers over the [awaited client endpoints](./interconnect.md#awaited-client-endpoints) exchange, at once when it already does; the next committed schedule change; or that node leaving the membership |
| `EndpointUnavailable` | The link or stream to the node the schedule places the endpoint on ended, or could not open, before that node answered | `Announced` | A new connection to that node; that node executing the endpoint; the next committed schedule change; or that node leaving the membership |
| `TooManyProducers`, `TooManyConsumers`, `SessionCapacityExhausted` | The session already holds as many producers or consumers, or as many of their bytes, as it may | `Announced` | One of the session's own producers or consumers of that kind releasing its room |
| `InTransaction` | The session holds a transaction | `Retry` | The client's own transaction ending, which the client observes itself |
| `DomainNotFound`, `DomainStopped`, `IngestorNotFound`, `EmitterNotFound`, `NotClientIngestor`, `NotClientEmitter`, `SchemaMismatch`, `InvalidLimits` | Opening again cannot cure it | `Retry` | Nothing: the client does not open it again as it was |

A subscription is refused, and waits, as follows:

| Refusal | Cause | Recovery | What ends the wait |
| --- | --- | --- | --- |
| `Unavailable` | The serving node has not passed its process-start catch-up barrier | `Announced` | The serving node passing it |
| `Unavailable` | The relay's target could not be read from the committed schedule, or its rows could not be described or framed | `Announced` | The next committed schedule change |
| `Unavailable` | The serving node has not installed the relay yet | `Announced` | The serving node's own application progress advancing |
| `Unavailable` | Every live node that did not confirm the interest left the membership, or the relay was redefined while the subscription opened | `Announced` | Nothing more: it is announced at once |
| `Unavailable` | A live node had yet to report the current runtime revision ready at the deadline, or reported a failure applying it | `Announced` | Every live node reporting that revision or a newer one ready through the [all-live-node barrier](command-completion.md#all-live-node-barriers) |
| `Unavailable` | A node that stays did not confirm the interest, or the serving node met another failure | `Retry` | A declared retry: nothing can say when such a failure passes |
| `InTransaction` | The session holds a transaction | `Retry` | The client's own transaction ending |
| `NameInUse` | The session holds a subscription of that name | `Retry` | The name becoming free, which the client decides itself |
| `InvalidStatement`, `InvalidFilter` | The request or its predicate is not valid against the relay's definition | `Retry` | A declared retry; a restoration's own request never causes one, and retrying them stays as it was |
| `DomainNotFound`, `RelayNotFound`, `RelayChanged` | The committed state lacks the domain or the relay, or the relay's definition changed | `Retry` | Nothing: a restoration ends the subscription instead |

A domain clock attachment carries no recovery: its `InTransaction` refusal passes when the client's
own transaction ends, and the node registers nothing for it. Any request answered
`RequestRejected` with `TooManyRequestsInFlight` waits for one of the client's own requests in flight
to be answered; `ServerBusy` and every other rejection, and a local failure of the attempt such as
an encoding failure or an unexpected reply, are declared retries.

The client waits for exactly what its refusal names: the announcement, its own transaction's end,
one of its requests being answered, or a declared retry, and a detach, a deletion or the end of the
session ends any of these waits. The announcement means ask again and nothing more. A client that no
longer wants the open ignores it, and an announcement whose session ended is never sent.

For example, a node can take several seconds to finish a graph change. If it is still applying the
change when a subscription reopen reaches its deadline, Nervix refuses the attempt and keeps
watching the progress of that revision. Once every live node is ready at that revision or a later
one, the serving node sends the availability notice. The client can reopen as soon as it arrives.

## Resource Uploads

A terminal upload reason includes the rendered storage and archive-decoding cause chain. This is
the fixed textual outcome recorded for that upload identity; local storage failures remain typed
until it is constructed. Configured-choice failures keep their fixed status and report their cause
before projection. An emitter-target inspection failure returns endpoint-unavailable with its
diagnostic, while an absent target keeps the emitter-not-found disposition.
The producer's ingestor-target inspection follows the same distinction between endpoint
unavailability and an absent ingestor. Credential validity remains a deliberate generic
authentication rejection; operator-visible hash failures keep their separate diagnostic.

The Rust client's terminal subscription close keeps the queue-end report beneath `SessionClosed`.
The shared C binding declares its host-visible failure as a fixed ABI outcome; conversion from a
client report renders the whole chain into that outcome's message at the binding boundary.
Canonical Arrow batches use one shared decoder with typed failures. A malformed received delivery
is a protocol failure; malformed IPC passed to a local batch constructor is an invalid argument.
Both retain the decoder's complete cause chain, including an originating Arrow error.
Local archive readers and feeders report their actual failure before the stream produces its
fixed refusal; a client download's file-install worker retains its join error in the I/O cause.

A resource archive travels on its own gRPC call, `UploadResource`, beside the session rather than
inside it. The client streams one `UploadStart` frame, then the archive as `UploadChunk` frames in
order, and half-closes the stream; the server answers with exactly one `UploadReply`. The start
names the domain, the declared resource, the upload identity, and the exact size of the archive, and
each chunk is non-empty and fits one frame. There is no manifest, digest, or finish frame: the
leader hashes the archive as it stages it and verifies everything else when it installs it. The
console WebSocket carries no upload stream.

The console posts the selected files to its own HTTP path, `/console/resources/upload`, under an
upload identity it chooses once per upload. A node that cannot propose for the upload as the
leader, because another node leads, none is known, or it could not confirm its lease, answers
`409 Conflict`. That refusal decided nothing, so the console sends the same files under the same
upload identity again as soon as its session names a leader, for as long as its upload dialog stays
open, as the Rust client opens another call after a redirect or a reply without a leader. The status
does not say which cause refused the upload, and nothing announces that a leader can confirm its
lease again, so while its session knows of a leader the console also repeats after the wait it takes
before reconnecting, which doubles from 250 ms up to five seconds. While its session was told that no
leader is known, it repeats nothing. A success names the installed version, and every other answer is
final.

The Rust client builds one deterministic archive in a temporary file before opening an upload
call. Archive construction uses bounded 1 MiB read and write buffers. Only a successfully
terminated and flushed archive becomes an upload body. An I/O failure abandons the partial file
and returns `BuildUploadArchive` above its originating I/O error; cancellation abandons it without
finalizing in a destructor or spawning cleanup work. The command deadline may cancel construction
and retains its typed deadline outcome. Once construction succeeds, every transport attempt reads
the same complete archive and keeps the same upload identity.

The Rust client opens another call for the same upload when a call fails in transport or passes
its request deadline before a reply arrives, when a reply redirects it to the leader, and when a
reply says no leader is known. The upload's outcome carries the origin of the call that answered
and how many calls the upload opened. A repeated call finds recorded what an earlier call of the
same upload installed, so an upload that opened more than one call can report `Recovered` for its
own installation. An upload whose identity nothing used before, answered by the only call it
opened, reports `Executed`.

The client chooses one upload identity per logical upload. It is 1 to 128 bytes of ASCII letters,
digits, `-`, `_`, and `.`. The durable key includes the authenticated user, domain, resource,
and this identity. The first complete body
admitted under a key binds it to that archive's digest and takes the next version number of the
resource. Repeating the same identity with the same archive joins the installation or reports its
recorded outcome, with the same version, and the reply's origin says whether this call installed it
(`Executed`) or found it recorded (`Recovered`). The same identity with another archive fails as
`IdentityConflict`, carrying the version already assigned to that identity and a diagnostic naming
the digest conflict. A retry keeps the identity and original archive together. A new logical
upload takes a fresh identity. Upload identities never expire. To recover an uncertain outcome,
send the whole archive again so the server can verify its digest.

Uploads are leader operations. A follower reads the start frame, answers `LeaderRedirect`, and reads
no chunk. The leader refuses what a stream gets wrong with a typed failure:

| Failure | Meaning |
| --- | --- |
| `InvalidStream` | The stream did not begin with exactly one valid start followed only by chunks. |
| `ResourceNotDeclared` | The domain declares no resource of that name. |
| `SizeMismatch` | The chunks add up to more or fewer bytes than the start declared. |
| `QuotaExceeded` | The declared or received size exceeds the archive quota. |
| `IdentityConflict` | The upload identity already names another archive. It carries that identity's assigned version; the conflicting call assigns no new version and changes no recorded outcome. |
| `InstallationFailed` | The archive could not be staged or installed, or the completed version's outcome could not be confirmed on every live node. It carries the assigned version when one was assigned, and repeating the same identity and archive returns the recorded outcome. |

A body that ends early or overruns its declaration admits nothing and leaves its identity unused, so
it can be sent again. Once the complete body is admitted, installation belongs to the cluster: it
continues when the uploading connection closes, a new leader resumes it, and `ResourceInstalled`
arrives only after every live node incarnation has verified and installed the same digest. If
one incarnation has no local copy and has not discovered a live source yet, its replica remains
pending and the admitted upload keeps waiting. A real installation failure retains its diagnostic
cause in the terminal outcome. If
leadership moves while the upload installs, the reply is a `LeaderRedirect`, and repeating the same
identity and archive on the new leader recovers the recorded outcome. A leader that cannot confirm
it still leads refuses the upload's writes the same way, with a redirect that names no leader. When
the refused write was the version's publication, the leader still holds the copy it installed and
its reconciliation publishes that copy, so repeating the upload joins the installation or recovers
its outcome rather than finding it failed. [Resource Versions And
Bindings](./resource-versions.md#version-lifecycle) owns what admission, installation, publication,
and completion mean, and [Command Completion](./command-completion.md#effect-specific-completion)
owns the completion boundary.

Authentication gives an upload its owner and nothing more: any authenticated user may upload a
version of any resource declared in a domain, and the user scopes only the identity, so two users
who choose the same identity string upload two versions.

## Backup Downloads

A backup is a persistent command that leaves an artifact behind: its archive, which can be far
larger than any reply. `BACKUP` therefore travels as an ordinary `CommandRequest` and is recorded
under its execution reference like every other persistent command, while its archive travels on a
call of its own, `DownloadBackup`, keyed by that reference. [Backup And
Restore](./backup-and-restore.md) owns what an archive holds and how it is laid out.

The leader runs the backup. Each domain is captured at its own applied revision and records whether
its cut was quiesced, live, stopped, or configuration-only. The leader assembles the archive in its
staging area, and only then completes the command. The `CommandCompleted` outcome carries the
archive's summary: its size and BLAKE3 digest, the capture time, the instant the node stops
retaining the archive, whether resource bytes are included, the number of users, and each domain's
revision, cut kind and quiesce counters, section count, and bytes. The summary is part of the recorded outcome, so repeating the
command under its reference returns the same summary and never assembles a second archive.

The BLAKE3 digest checks content consistency with that summary and binds a restore to the
operator-selected archive. It is not a signature or credential: matching it does not authenticate
an archive's provenance or authorize a command. Session authentication and configured transport
security retain those separate roles; the [cryptography register](cryptography.md#classification-register)
names the checksum owners.

A quiesced cut whose pause commits after its cut deadline is refused before the coordinator
starts installation, even if reconciliation already installed that pause. The command records
the timeout after resuming the domain and produces no archive. This is the cut's deadline;
client command-wait and download bounds retain their separate meanings.

A download call carries exactly one `BackupDownloadRequest`, which names the backup's execution
reference, and the node authenticates the call from its metadata before it reads the request. A
node that retains the archive answers with a `BackupArchiveStart` naming the archive's size and
digest, then the archive in order as non-empty `BackupArchiveChunk` frames of at most 256 KiB, then
a `BackupArchiveComplete`. Every other answer is one frame:

| Answer | Meaning |
| --- | --- |
| `BackupDownloadFailed` with `InvalidRequest` | The request did not decode. |
| `BackupDownloadFailed` with `Expired` | The retry validity of the reference has ended. |
| `BackupDownloadFailed` with `NotOwner` | Another user ran the backup. |
| `BackupArchiveHolder` | The backup's recorded outcome names another node as the one retaining the archive, and that node's process is live. It carries the node's endpoints. |
| `LeaderRedirect` | The node does not retain the archive, has not applied the backup's recorded outcome, and does not lead. |
| `BackupDownloadFailed` with `NotRetained` | No live node retains the archive: the backup is still assembling it, the command assembled no archive, a download already collected it, the node that assembled it restarted or left, or the reference names no backup. |
| `BackupDownloadFailed` with `ReadFailed` | The node could not read the archive it retains; the archive stays retained. |

An archive is retained on the node that assembled it until the first download whose completion
frame was queued collects it, or until the retry validity of the backup's reference ends. Any node
reads that end from the reference's UUIDv7 time, so an expired reference is refused the same way
before and after its execution record is reclaimed. The recorded outcome names the process
incarnation of the node that retains the archive, and a node streams an archive only when the
outcome it applied names it. Any other node that applied the outcome sends the client to the named
node with `BackupArchiveHolder` while that process is live, and refuses with `NotRetained` once it
restarted or left. The named node refuses with `NotRetained` itself once a download collected the
archive, so a download is never sent back and forth. A node that has not applied the outcome sends
the client to the leader, which answers from it. A command's outcome reaches a client only once
every live node applied it, so the node a client hears the outcome from can always answer.

If a backup's pause, resume or mutation lease release loses proposal authority, including a leader
whose lease could not be confirmed while it keeps its term, the client receives
`OutcomeUnknown` with cause `LeadershipLost`. The admitted execution remains applying, and the
client repeats its original execution reference. Its next attempt rejoins any mutation lease the
execution still holds and captures the domains again. A cut whose declared budget expired remains
a definitive failure, including a lease wait whose last refusal named an unconfirmed leader lease.

If leadership moves while a backup runs, the new leader resumes the applying command and assembles
an archive of its own, while the former leader's run may still finish. The run that records its
outcome first is the backup's outcome, wherever it assembled its archive. A run whose outcome the
cluster refuses to record releases the archive it assembled. A run that lost leadership while
recording keeps its archive, because its outcome may have been recorded after all; once another
outcome is recorded, its node releases that archive when a download asks for it. Neither archive is
ever offered.

Each running domain has its own quiesce timeout; the serial capture does not imply a total
command timeout. Native clients bound the overall backup command wait with
`ConnectOptions::backup_wait_timeout` (ten minutes by default, one millisecond through 24 hours),
including every reply, redirect and reconnect. An exhausted wait returns `UncertainCommand` with
the original reference and leaves admitted work recoverable. A new wait attempt retains that
reference and its original selected domain, scope, resource inclusion and capture options; the
client's local output path is excluded from the server's semantic request binding. A changed
capture request conflicts, and an expired reference cannot admit a replacement execution.
Waiting again does not extend server retry validity or the archive's retention. Downloading
begins only after the summary arrives and has separate per-frame stall bounds.

The node reads the archive only as fast as the client takes frames, with a queue derived as the per-session memory capability divided by eight frame bounds (at least one slot, four with the defaults). A slow client holds back reads instead of growing what the node buffers for it. The call is
not bounded by the request deadline, because a transfer can take far longer than a command; the
Rust client bounds the wait for each frame instead. A download that ends early releases only its own
hold on the archive, which stays retained for the client to download again. The protocol has no
resume offset: a client starts a failed download again from the first byte, and accepts the archive
only when the completion frame has arrived and every byte matches the summary's size and digest.
The Rust client follows a `BackupArchiveHolder` over a connection of its own to the named node, and
its session stays where it is. A download that fails there starts again at the node the session is
on, which names the holder again or answers why it cannot.

The web console sends `BACKUP` on its session and downloads the archive over a console WebSocket of
its own, starting at the console of the node whose session reported the backup and following a
`BackupArchiveHolder` to the console of the node it names. It verifies the archive
exactly as the Rust client does, and hands it to the browser as a download only once it is
complete and matches the summary. The browser tab records the backup's execution reference, query
and domain until the archive is downloaded, so a reloaded page repeats the command under the same
reference, recovers the summary, and downloads the archive again while it is retained.
`DESCRIBE BACKUP` never reaches a node at all: a client reads the archive file on its own machine,
and a node answers the statement sent as a command with `RequestFailed`.

## Restore Streams

A restore reads an archive that exists only on the client's machine, so the archive has to reach
the leader before the restore can even be planned. `RESTORE` therefore never travels as a
`CommandRequest`: the client sends the statement together with the archive on a call of its own,
`RestoreBackup`, and the call's one reply carries the restore's outcome. A node answers `RESTORE`
sent as a command with `RequestFailed`. [Backup And Restore](./backup-and-restore.md#restoring)
owns what a restore recreates and the order of its steps.

The client streams one `RestoreStart`, then the archive in order as non-empty `RestoreChunk`
frames, and half-closes the stream. The Rust client and the console send chunks of at most
256 KiB; the leader accepts any non-empty chunk that fits one frame. The start carries the request identity of the
reply, the restore's execution reference, the statement as canonical Plexus, and the archive's exact
size and BLAKE3 digest. The reference is a persistent command's execution reference, and the
request it is bound to is the statement together with the archive's size and digest: a restore is
admitted once under it, repeating the same statement and archive under it joins that restore, and
another statement or archive under it is answered `ExecutionReferenceConflict`, like any persistent
command.

The reply is a `RestoreReply` holding either a `CommandOutcome`, exactly as a command's reply would
hold it, or a `RestoreUploadFailed` that refuses the stream itself and leaves nothing changed:

| Failure | Meaning |
| --- | --- |
| `InvalidStream` | The stream did not begin with exactly one valid start followed only by chunks. |
| `InvalidStatement` | The start does not name exactly one `RESTORE` statement. |
| `SizeMismatch` | The chunks add up to more or fewer bytes than the start declared. |
| `DigestMismatch` | The archive's bytes do not have the digest the start declared. |
| `QuotaExceeded` | The archive is larger than the leader's whole staging area, or that area had no room for it before the retry validity of the start's execution reference ended. |
| `StagingFailed` | The leader could not write the archive to its staging area. |

A command outcome that names another execution reference is a protocol violation, even when the
reply has the correct request identity. It cannot establish that the restore was refused or
completed. The Rust client ends the session used for that attempt and reports `UncertainCommand`
under the restore's own reference, with the typed reference mismatch beneath it. Recovering the
restore streams the same statement and archive again under that reference.

A reply must decode, and its request identity, when present, must equal the start's. A verified
frame that fails semantic decoding or names another request is a protocol violation, not evidence
that the restore was refused: the node may already have applied it. The Rust client ends the exact
session used by that attempt, interrupts its pending requests, and returns `UncertainCommand`
under the restore's own execution reference with the typed validation cause beneath it. A session
installed while the restore was in flight remains usable. Keep the statement, archive bytes and
reference unchanged when repeating the restore to recover its outcome.

A refusal of the stream is not recorded; sending the stream again stages the archive again. A
refusal answers the one stream it ends, not the restore: a leader refuses a stream whose start or
statement it cannot read, or while its cluster parameters are unavailable, before it looks the
restore up, and stages the archive again for a restore it finds admitted without it, so a refusal
of a repeated stream says nothing about whether an earlier stream had the restore admitted. Every
other answer is a `CommandOutcome` under the start's execution reference:

- A follower reads the start, answers `LeaderRedirect`, and reads no chunk.
- A leader that finds the restore finished answers with its recorded outcome, whose origin is
  `Recovered`, and reads no chunk.
- A leader that holds the archive of the restore while it applies answers `OutcomeUnknown` with the
  `StillApplying` cause, and reads no chunk.
- Otherwise the leader waits until its [staging
  area](./backup-and-restore-architecture.md#how-a-restore-takes-room) has room for the archive, and
  reads no chunk meanwhile. A leader that had to wait looks the restore up once more, since another
  stream may have carried it further. It then stages the whole archive, verifies it, and plans the
  restore. A restore it refuses there is answered `RequestFailed` and is not admitted. A restore it
  admits, or finds
  admitted without its archive, runs to its outcome, which carries the typed `RestoreReport`: the
  mode, the archive's size and digest, the capture time, what the users step did, each restored
  domain with its counts, required lifecycle status and required archived start generation and,
  for a dry run, its model run's transaction impact report, and each
  step with its outcome.

A restore that failed at a step is `RequestFailed`, and its report names the step as `Failed`, the
steps before it as `Applied`, and those after it as `NotAttempted`. A dry run reports every step as
`Planned`, and is never admitted or recorded.

An executed `RequestFailed` without a `RestoreReport` can refuse verification or planning before
admission, or report that the attempt's task could not finish. It does not give an earlier
attempt's recorded outcome. After a whole upload lost its answer, or an `OutcomeUnknown` answer,
the web console keeps the restore unknown under its original reference when a later attempt
returns such a failure, retaining that complete typed outcome beneath the uncertainty. An initial
failure remains definitive. A failure with origin `Recovered`, or one carrying a restore report,
settles the restore, including the steps a failed restore already applied.

A domain whose restore has not published its complete runtime-state generation refuses `START`
with a definitive command failure naming the incomplete installation. `START` refuses it before it
places the domain's units, and consensus checks the same gate in the write that starts the domain. Failure of the
restore, release of its mutation lease, and node restart do not release this gate. Only completion
of the whole installation does.
With `RESUME`, complete publication, gate release and the transition to `Running` at the archived
generation and clock mapping precede the successful outcome. A client can immediately inspect
that lifecycle or attach its clock. A dry run reports the planned lifecycle without activation.
`DomainInfo` in `DomainList` and `DomainsChanged` carries a required `start_version` beside its
status and pace, and the required list of requests for an operation on the domain that still wait,
each with its id, kind and since when. The list is empty when none waits, and the licensing stop's
entry has no id, because nothing calls it off. Its status is `Stopped`, `Running`, `Paused` or `Stopping`: a stopping domain has
stopped its intake and waits for its work in motion before it stops, and refuses every other
change meanwhile. Wire verification rejects missing required lifecycle and generation fields;
the decoder never invents a default generation.

The call is not bounded by the request deadline, because an archive can take far longer to send
than a command takes to run; the Rust client bounds each frame by it, and then the wait for the
reply once the last frame was sent. A leader without staging room takes no frame, so a wait for room
that outlasts this bound ends the call. The client then sends the stream again under the same
reference, as after any cut call, and the leader begins to wait anew. Once the leader has received
the whole archive, the restore is no longer tied to the call: a client that goes away does not stop
it, and repeating the stream
under the same reference returns its outcome. A call that ends before the whole archive arrived
changes nothing and releases what the leader staged for it.

A reply that fails frame verification or exceeds the native transport's receive limit cannot
establish a restore outcome. The native client ends the exact session whose channel carried that
attempt, leaving a replacement session intact, and reports the original restore reference as
uncertain. Repeating the same statement and archive under that reference recovers the outcome.
If no earlier attempt could have been admitted, authentication or other server refusals received
before a response, a declared `RestoreUploadFailed`, and local archive refusals keep their
definitive meaning. An unreadable reply is no evidence of refusal.

A restore's uncertainty belongs to its execution reference across attempts. If an earlier attempt
handed over the whole archive without learning its outcome, or received `OutcomeUnknown`, a
later local read error, stream refusal, or `ExecutionReferenceExpired` does not settle it. The
Rust client preserves the original reference as uncertain with the later typed cause beneath it;
only an outcome that establishes the restore's result settles the execution.

Only the leader the archive was streamed to holds it, until the restore finishes or the retry
validity of its reference ends. If leadership moves, or that leader restarts, while the restore
applies, the reply is a `LeaderRedirect` or the call fails, and repeating the stream on the new
leader hands it the archive, from which it resumes the restore at its first step not recorded. The
protocol has no resume offset: every repetition sends the archive from its first byte.

The web console streams a restore over a console WebSocket of its own, to the console of the
leader its session follows. It reads the archive file the operator chose once to measure and digest
it before the start, and again as it streams. The stream ends with the chunk that completes the
declared size instead of a half-close, and the console watches for a reply that arrives before
every chunk was sent. It repeats a redirected, interrupted, or still-applying restore under the
same reference, statement and archive, and one that was answered without a leader as soon as its
session names one. It reports the outcome as unknown, naming the reference, when the reference's
retry validity ends without it. It reports the outcome as unknown as well when
the restore ends without it after an attempt may have had the restore admitted, by sending the
whole archive without learning the outcome or by an `OutcomeUnknown` answer: when the file can no
longer be read, a reply cannot be accepted, the leader refuses a later stream, or the leader no
longer holds the reference. A later executed request failure without a restore report likewise
leaves an earlier possible admission unknown; the matching request and execution identities alone
do not make it the earlier restore's recorded result.

## Node Stop And Restart As A Client Observes Them

[Shutdown And Recovery](./shutdown.md) owns the phases of a node stop. This section describes what a
client sees at each ending and what it recovers.

**Graceful stop.** When a node stops accepting work, it ends every native and console session.
After any control frames already queued, its last frame is `SessionEnding` with reason
`ServerShuttingDown`. The native exchange then ends with gRPC status `OK`, and the console
WebSocket closes normally. Subscriptions and domain clock attachments on that exchange end with it.
The node gives a native connection the configured shutdown task grace period to deliver the ending
(two seconds by default), then cuts connections that are still open. A client that cannot read the
ending observes a transport loss.

Requests still waiting for admission are cancelled before they can take effect. An admitted
command or transaction commit can keep running after the exchange ends. If it is still running
when the node goes away, the next leader or the restarted node resumes it from replicated progress.
After either kind of session ending, a client recovers an unanswered command under its original
execution reference. It can join work already admitted or read its retained outcome. A running
`SYNC` ends with its exchange instead: the client sends the statement again, which runs it anew.

Separate gRPC upload, restore, and backup download calls end at once with `UNAVAILABLE`.
Separate console backup download and restore connections close with code `1001`. An upload
whose installation began, or a restore admitted with its whole archive, continues without its
call. The client retries an unanswered upload or restore under the same upload identity or
execution reference, or fetches a backup using its original backup execution reference. The shutdown
[operational sequence](./shutdown.md#stopping-intake) describes listener admission and teardown.

The shutdown outlines in `session_protocol.feature` verify both client observations on one and
three nodes. Reading clients receive their ending and an `OK` end of call, including while an
admitted command still runs. The unread-client outline first establishes an actual wait for
response capacity, then measures the connection's ending from the stop request, requires the
grace-period cut log from that launch and checks that admission completed within the shutdown
deadline. [Integration Test Lifecycle](./integration-test-lifecycle.md#scenario-driven-stops)
owns the harness observations and their diagnostic scope.

**Forced ending.** A repeated signal, `SIGKILL`, or a crash ends the
connection without warning. A command whose reply was not received may or may not have been
admitted, and the client cannot tell which from the connection. It repeats the command under the
same execution reference on whichever node now leads. If the command was admitted, the new leader
resumes it from its durable progress, and the repetition joins it or returns its retained outcome
with origin `Recovered`; if it was not, the repetition admits it for the first time. The statements
that change state rows are never admitted to a record: a repeated `DELETE ... STATE` runs again, and
the client does not repeat an `UPDATE ... STATE` ([What Is Recorded](#what-is-recorded)).

**Leadership change.** A gRPC session on the former leader receives `LeadershipObserved` naming the
new leader, or no leader during an election, and its next leader operation is redirected. A command
that leadership moved under returns `OutcomeUnknown` with cause `LeadershipLost`, and repeating it
on the new leader recovers its outcome. A running `SYNC` has nothing to recover there: it returns
`RequestFailed` with a [sync report](#sync-reports) whose ending is `SyncCancelled` by
`SyncLeadershipLost`. A console session on the former leader is told that no leader
is known and stays open through the election, then ends with a `SessionEnding` that names the new
leader, and the console reconnects there at once.

**Full restart.** When every node stops and restarts from its own storage, the cluster reopens its
committed state, including every retained execution record, transaction, and upload record.
Repeating an execution reference admitted before the restart returns its retained outcome without
repeating its effect, a `COMMITTING` transaction resumes from its recorded step, and an open
transaction whose inactivity deadline passed while the cluster was down expires once it runs again.
Nothing a session held survives.

| Fact | Where it lives | After a failover or a full restart |
| --- | --- | --- |
| Execution record: admitted command, progress, terminal outcome, retry fence | Consensus | Retained; repeating the reference recovers it |
| Transaction: owner, domain, state, operations, previews, commit progress, inactivity deadline, tombstone | Consensus | Retained; attaching the identity recovers it |
| Domain mutation lease | Consensus | Retained by the command or transaction that holds it |
| Upload record: identity, digest, version, outcome | Consensus | Retained without expiry; repeating the identity recovers it |
| Session, request identities, admission decisions, queued frames | The serving process | Gone; a new session starts with new request identities |
| Transaction binding | The leader's memory | Gone; the client attaches the transaction again |
| Running `SYNC` | The leader's memory | Gone; what it saved stays saved, and the client sends the statement again |
| Selected domain and its observations | The session | Gone; the client selects the domain again |
| Subscriptions, generations, interest leases, queued rows | The session and its node | Gone; rows in transit are lost, and a restored subscription is a new generation |
| Domain clock attachments | The session | Gone; the client attaches again and receives the clock as it is then |
| Producer and consumer attachments, their credit, and the replies they owe | The session and the executing node | Gone; unresolved producer batches are of unknown outcome, admitted ones finish in the graph, and matching client handles acquire fresh attachments |
| Waiters, transfer reassembly, previews, desired subscriptions, followed clocks, desired producers and consumers | The client | Kept by the Rust client across reconnects; lost if the client process ends |

A subscription therefore always has a gap across the loss of its session. The server cannot report
that gap, because the session that would carry the report is the one that was lost. The Rust client
reports it instead, as an interruption of every subscription and clock the lost session held, before
it restores them.

## Bindings For Other Hosts

C and C++, CPython, Ruby and JVM applications reuse the Rust client's state machine through
`nervix-client-host`. C and C++ reach it through the C ABI; Python uses pyo3, Ruby magnus and Java
JNI, each in its own Rust binding crate. [Client Host Bindings](client-host-bindings.md) owns
runtime and thread ownership, call cancellation, retained views, failure projection, Arrow
exchange, packaging and qualification. Application APIs belong in the [C and C++](client-library-c.md),
[Python](client-library-python.md), [Ruby](client-library-ruby.md) and
[JVM](client-library-jvm.md) guides.

Each host suite follows a clock across a session loss and a declared testing-build attach refusal.
It reads `INTERRUPTED`, then the `RESTORATION_FAILED` cause, message and its typed wait,
and the restored `STATE`. These are the existing clock outcomes projected through each binding;
the [suite action exchange](integration-test-lifecycle.md#client-suites) supplies the fault and
clears unused refusals during teardown.

The C ABI's public contract is `crates/client-ffi/include/nervix_client.h`.
[Manual B-1 through B-16](client-implementation-manual.md#using-the-c-abi) apply to its callers:

- Each owned handle has exactly one matching release function. Event, clock-event, domain-clock,
  delivery and batch references can be retained; borrowed frames, streams, strings and values
  require a live owning reference. Strings use pointer/length pairs and may contain NUL.
- `nx_connect_options` carries copied credentials, a TLS requirement, CA PEM, seed URLs and the
  Rust client's connection/request/retry/backup deadlines. Connect snapshots it; HTTPS remains
  required on every seed and redirect after an HTTPS start.
- A host prepares a durable command once and executes that same `nx_execution` after uncertainty,
  cancellation or timeout. Session-local subscription and clock requests have no durable outcome
  identity. Cancelling a waiter never rolls back admitted work.
- Blocking calls accept `nx_cancel`, may run concurrently on application threads, and cannot be
  entered from a thread driving a Tokio runtime. The shared host runtime owns worker threads and
  invokes no application callbacks. The binding does not raise SIGPIPE.
- Rows retain verified frames and expose bulk columns and borrowed scalar values. Endpoint batches
  use copied builder inputs or canonical Arrow IPC. Releasing a delivery settles nothing;
  producer outcome waits retain their submission identity after cancellation.
- Error kinds, dispositions, restoration causes and endpoint refusal/reopen reasons are typed.
  Restoration events expose cause, message and a typed wait; only a declared retry carries a
  length. A session-event queue overflow is a
  failed wait, distinct from a subscription consumer-overflow event.

The C ABI also exposes an independently retained typed state-inspection envelope through
`nx_outcome_inspection`: JSON, counts, section schemas and verified Row frames outlive the
originating outcome. Python, Ruby and JVM project that same shared owner through typed metadata,
JSON, section schemas and retained Row frames; [Typed Inspection](client-host-bindings.md#typed-inspection)
owns their lifetime contract. Every binding reads the session's server notices through the shared
host runtime, each with its level, kind and text and, on a runtime notice about a classified error,
its class and the producing node's kind and name. Typed transaction status/inspection, choice
lookups and leadership observation are outside the shared binding surface. The architecture chapter's
[guarantees and limits](client-host-bindings.md#guarantees-and-limits) and the ledger distinguish
available host operations from the wider Rust client API.

Independent implementations exist as qualification clients rather than supported SDKs. The Go client
speaks native gRPC with `flatc --go` output and `google.golang.org/grpc`, and the TypeScript client
speaks the console WebSocket with `flatc --ts` output, unchanged under Node.js and Bun. They
correlate replies by request identity, follow a leader redirect with the same execution reference,
and fail rather than report success when an outcome is unknown. Their three-node row-conformance
examples start on a confirmed follower and create an otherwise unused schema to require the leader.
They compare the original, repeated and terminal-outcome references with the UUIDv7 reference
supplied by the harness. Go follows a command reply's redirect; TypeScript follows the console's `SessionEnding{LeaderRedirect}` and opens its subscription on the
replacement session. One-node examples provide direct-connection controls. Neither restores
subscriptions or domain clock attachments after reconnection; that recovery belongs to the Rust
client and, through it, to every binding host. The FlatBuffers runtimes for Go and TypeScript have no verifier, so those
clients check each frame's identifier and every union discriminant and required value they read, and
the Rust verifier remains the only full structural verification. [Conformance
Evidence](./client-implementation-manual.md#conformance-evidence) lists the probes, the runtimes
they cover, and how to run them.

## Measured Costs

[Client Wire 16](https://app.clickup.com/t/86bc1ahz3) retains the performance report, raw samples,
reproduction commands, tested revisions and regression alarms,
[Client Wire 18](https://app.clickup.com/t/86bc8cx3h) the command preparation and transport report
with its paired samples, and [Client Wire 61](https://app.clickup.com/t/86bcx1uz6) the reports from
before and after the server held its grammar. Measurements qualify their recorded workload, build
profile and host; they do not establish throughput guarantees for another revision.

The broad baseline instrument used by those reports is retired. Its archived commands reproduce
only the recorded revisions; current measurements use the focused instruments below. The original
measurements, budgets and conclusions remain on their ClickUp tasks.

Before it sends a command, a native client classifies the statements by parsing them with the
client statement grammar. Building that grammar constructs the parser of every Plexus statement
and allocates about 1.7 MB, which costs far more than parsing a command with it, and releasing it
costs about as much again. The Rust client therefore builds the grammar once on each thread that
prepares a command and keeps it for the life of the thread. The server reads every command,
subscription, restore and completion request with the same grammar, held the same way: each worker
thread of the node's runtime builds it for the first request it reads and keeps it between
requests, so a node holds at most one grammar on each of its runtime's worker threads. A completion
request reads both the grammar's expectations and the local path being written with that one
grammar. The execution identity and the request frame cost little beside the parse.
`just client-wire-command-cost` measures each of these stages, and a completion read with a held
grammar and with one built for it, and `just client-wire-tls-cost` compares the same command and
fresh connections over plaintext and TLS in alternating pairs against two release servers. A TLS
session pays most of what TLS costs in its handshake, when it connects; an established TLS session
adds a few percent to a command's round trip.

The cost model follows the protocol boundaries: the server writes Arrow column values directly
into FlatBuffers tables, verification runs once per frame, and later views borrow that frame.
Owning cells and rendering their display text allocate separately. The gRPC sender copies into its
output buffer, small received frames detach from the receive buffer, and WebSocket messages require
owned bytes. The row and frame-byte limits bound retained buffers. Binding hosts read columns in
bulk to avoid paying a host-language call for each cell.

## Guarantees And Non-Guarantees

The protocol guarantees:

- **Correlation.** A reply completes exactly the request whose identity it names, in whatever order
  replies arrive, and never a request of another session. A reply completes it only when its kind
  answers that request; a reply of another kind ends the session instead.
- **Bounded, verified frames.** Every frame fits the session limits and is verified before it is
  read. A reply larger than a frame arrives whole or not at all.
- **One outcome per identity.** Repeating a command under the execution reference that admitted it
  joins the admitted execution or returns its retained outcome. It never applies the effect a second
  time, and a reference whose record was reclaimed is refused rather than run again. The statements
  that change state rows have no record, and run again when they are repeated.
- **Exact proof.** The outcome of an append or a commit comes only from the record of that exact
  request, never from the state of the transaction as a whole.
- **Written order.** The requests that change a session run in the order the client wrote them.
- **Responsive control.** Replies and session events are never queued behind subscription rows, and
  a command waiting for its completion boundary delays no concurrent request.
- **Typed rows.** A Row frame carries every value with its declared type and nullability, withholds
  every sensitive value, and names its branch. Its schema precedes it, and no row of a
  redefined relay reaches a subscription announced under the earlier definition.
- **Named losses.** A subscription reports the rows the server skipped, the rows a `DROPPING`
  subscription discarded before its next rows, the rows a `BLOCKING` one had not read when their
  branch ended, and its end. The Rust client and its bindings also
  report the loss of the session a subscription lived on, and every attempt to restore it that a
  new session refused.
- **Announced refusals.** A refused open whose recovery is `Announced` is announced exactly once,
  after its refusal, as soon as its cause passes while the session lives, a cause that passed while
  the open was judged included; a session that reads late still receives it, and an ended session
  is told nothing.
- **One outcome per batch.** Every submitted batch receives exactly one terminal outcome after
  its row results are decided. A producer's end follows every outcome it owed.
- **Verifiable archives.** A backup's archive arrives with the size and digest its recorded outcome
  names, and a download that ends early leaves it retained for another attempt.

It does not provide:

- **Exactly-once submission.** A batch whose outcome is unknown or failed may have had effects, and
  nothing replays or deduplicates it. The application keeps its source data and decides.
- **Exactly-once delivery.** A subscription is a live view with at-most-once delivery per admitted
  batch. Rows in transit can be lost without a report while relay ownership moves or a node-to-node
  delivery fails, and an ingestor may redeliver a record that the graph then passes again.
- **Automatic rollback.** A failed transaction keeps the applied prefix of its execution steps, and
  a cancelled waiter keeps its admitted effect. Undoing either is a new command.
- **Durable subscription replay.** Subscriptions keep no offsets and are not persisted. A restored
  subscription starts with the rows that arrive after it opens again.
- **Guaranteed restoration.** The Rust client opens a subscription or endpoint again, or attaches a
  clock again, only when the serving exchange accepts it. A subscription whose relay was removed or
  redefined ends instead, and its caller subscribes again to read the relay's current definition. A
  subscription refused for another reason, such as a filter that no longer compiles, stays
  interrupted and is tried again until its caller deletes it. A producer or consumer whose endpoint
  contract or domain generation changed requires a fresh application open. There is no durable
  consumer cursor.
- **A required Arrow client library.** Rows arrive as typed FlatBuffers cells; a client needs only
  code generated from the schema.
- **Columnar subscriptions.** `SubscriptionType` has one value, `Row`. A server refuses a type it
  does not declare as `UnsupportedValue` and never substitutes another encoding.
- **A durable session.** A session, its request identities, its selected domain, its subscriptions,
  its domain clock attachments, its producers, and its transaction binding end with the connection. Only execution
  records, transactions, and upload records outlive it.
- **Application responsiveness.** Transport keepalive and idle expiry detect an unresponsive peer;
  they do not prove that an application request can finish. A client bounds its own waits.
- **A durable archive.** A backup's archive lives in the staging area of the node that assembled it
  and is lost when that node stops, or once its reference's retry validity ends; the recorded
  outcome outlives it. Only the first complete download receives it.
- **Authorization.** Every authenticated user may run every command in every domain.

## Observability

The protocol makes a client's view of its own work explicit rather than inferred:

- **Correlation.** Every reply names the request identity it answers, and every command outcome
  names its execution reference. A client that logs both can pair a reply with the request it sent
  and with every later attempt of the same command. The CLI prints the execution reference of a
  command whose outcome is unknown, and the upload identity of such an upload, and sends it again
  under that identity when the operator runs the same statement again at the prompt or passes it to
  `--execution-reference` or `--upload-identity`, so the later attempt recovers the outcome rather
  than starting another command. The serving node's ordered-request debug event names the request
  identity and, for a command, its execution reference and the disposition it queued. A command
  cancelled before admission or whose reply could not be queued has no answered disposition in that
  event.
- **Dispositions and origin.** A command outcome states its disposition, and whether it was executed
  now or recovered from the durable record. `OutcomeUnknown` names its cause, a conflict names what
  differed, and a stale preview names both identities.
- **Transactions.** `SHOW TRANSACTIONS` lists live transactions and retained tombstones with their
  owner, domain, state, pending count, progress, age, and idle time, from any node.
  `DESCRIBE TRANSACTION` reads one transaction's full impact report; see [Transaction Quiescence And
  Impact Inspection](./transaction-quiescence.md#observing-a-transaction).
- **Command history.** Every node's metrics endpoint exposes its applied execution counts by
  applying, finished and expired state and its durable retry-fence timestamp. Admission refusal
  counters distinguish expired, future-dated and timestamp-less references and exhausted history
  capacity on the process that handles the refusal; replicated application on followers does not
  multiply that count. See [Command Execution History](./metrics-and-observability.md#command-execution-history)
  for labels, node attribution and restart behavior.
- **Subscriptions.** A client learns of its own losses from `SubscriptionDeliveryLost`,
  `SubscriptionRowsSkipped`, and `SubscriptionEnded`, and the Rust client reports a lost session as
  an interruption of each clock and of each subscription the server had not ended, each refused
  attempt to restore one as a restoration failure with its typed cause and the server's message,
  and each restoration refused for good as the end the server would have sent.
  `Client::subscription_lifecycle` reads each subscription's state, including `Ended` for one the
  server ended. The web console shows each tab's state on the tab: pending, active, interrupted,
  restoring, ended, resubscribing, or closing. Console restoration carries the acknowledged
  schema and ends a tab on `DomainNotFound`, `RelayNotFound` or `RelayChanged`. Other failures
  report their typed cause, diagnostics and what the tab waits for only in that tab, leaving REPL
  history intact; see [Web Console](./client-tools-web-console.md). Each node exports `nervix_session_subscriptions`, the
  number of subscription leases it holds per relay, and
  `nervix_session_subscription_dropped_rows_total`, the rows its subscriptions discarded, both
  labeled by `domain` and `relay`; see [Metrics And
  Observability](./metrics-and-observability.md#raw-metrics). Skipped rows are reported only to the
  client.
- **Leadership.** `LeadershipObserved` tells every session which node leads and where to reach it.
  `LeaderWriteReady` tells native sessions when their serving leader can write again after
  refusing a write. `SHOW CLUSTER STATUS` shows each node's availability.
- **Authentication and traffic.** The serving node counts authentication attempts by transport and
  outcome. Its traffic metrics cover sessions, requests, rejections, cancellations and transfer
  parts. [Client Traffic](./metrics-and-observability.md#client-traffic) owns the metric names and
  labels.
- **Producers.** A client learns every batch's outcome and every admission change and end of its
  producers. `SHOW INGESTORS` and `DESCRIBE INGESTOR` show each client ingestor's attached and
  forwarded producers, its outstanding batches and bytes, and the batches holding its window, and
  the node that executes it exports them as metrics with the answered batches by outcome and cause;
  see [Metrics And Observability](./metrics-and-observability.md#client-ingestors).
- **Backups.** A completed backup's outcome carries its archive's summary. The node that assembled
  the archive logs its assembly and its collection by a complete download at `info`, naming the
  execution reference, and every other end of a download at `debug`.

The server keeps its own records at the levels the logging contract assigns. Listener startup is
logged at `info`, and so is a listener that accepts connections again after its accepts failed; the
first of those failures is logged at `warn` and the ones repeating it at `debug`. A reply replaced
by a rejection, a reply the session ended before it could queue,
a subscription notice or loss report that does not fit a frame, domain clock attach, detach, and
end, and producer opens, refusals, closes, and ends are logged at `debug`. A session that falls behind the notice bus, an event or snapshot that
does not fit a frame, a failed revert at a clean close, a failed remote subscription dispatch, and
credentials a listener judged and refused are logged at `warn`. A failed revert at a clean close names its transaction and renders the
revert's whole cause chain, so a lease the leader could not confirm, a lost leadership and a
storage failure read differently. Session opening and closing, individual requests, and rows are
not logged, and no log line carries a payload value. Traffic metrics carry no session, request,
execution or user identity. A client that pairs its own replies with its requests logs those
identities itself. The node that executes the client ingestor exports its producer counts.

## Retained Subscription And Producer Dependencies

A subscription generation retains its domain lifecycle when delivery starts. Filtered batches read
the currently installed clock through that capability, including a domain started after the
subscription opened. Unavailable-clock skipped-row outcomes remain unchanged.
It also retains the node's executor and passes it to predicate evaluation for bounded execution.
Its dropped-row counter is resolved with the generation. A native ingestor endpoint resolves every
public batch-outcome metric child at startup and retains its execution's acknowledgement trackers.
These internal ownership rules change neither session framing nor client recovery behavior.

## Committed Cluster Policy

`ALTER CLUSTER SET` is an administrative command on the ordinary command and execution-reference
path. A `ClusterParameters` notice announces a committed parameter revision after local
installation; notices retain their ordinary best-effort delivery contract. No frame or correlation
shape changes. Cluster inspection reports committed and per-node installed values.

The public session listener starts while live cluster policy may still be unavailable. Authenticated
`SHOW CLUSTER STATUS`, `DESCRIBE CLUSTER` and `SHOW NODES` work during that wait. Status names the node's
`initializing` or `ready` initialization state. Other command batches are refused before durable
admission until live policy is caught up and initialization completes. A durable command may be
resuming an earlier execution, so this wait answers `OutcomeUnknown(NotYetAuthoritative)` under
the same reference, preserving the client's recovery obligation. Read-only refusals are definitive
for that request. Producer and consumer
requests use their existing `EndpointUnavailable` outcome. Resource upload, restore upload and
backup download report the unavailable installation, staging or read through their existing typed
failure outcomes. No transfer starts before this admission check and no wire shape changes.

Producer and consumer session-byte admission uses the committed cluster limits. A producer's
existing grant carries its exact row bound, which the producer's request intake enforces for that
attachment. The compiled defaults are request preferences, not server admission ceilings.

Placement-policy choices use `ChoiceTarget::PlacementPolicy` with no dependencies. They offer
policies for named placement rules; the rule's scope and the candidate graph determine which
policies are applicable. Domain pace is a separate domain-creation choice.

Ingestor route choices use `ChoiceTarget::IngestParametrizedRelay` with the route's parametrizer
reference or `ChoiceTarget::IngestUnparametrizedRelay` when the route has no parametrizer.
The server matches the exact parametrization when it offers relays.

## Entity Label Inspection

`CommandOutcome.entity_labels` carries one `EntityLabelsInspection`, independently of the display
message and selected `TEXT` or `JSON` presentation. The required owner union carries a Model's
domain and node reference, a domain's name, a logical resource's domain and name, or a cluster
user's name. It also carries the complete exact string map, captured committed policy revision
and four acceptance limits. Its required view union is committed, with an applied revision (zero
included), or staged, with the complete transaction preview identity. A staged view is defined
for Models and resources. The logical `DESCRIBE DOMAIN` and `DESCRIBE RESOURCE` outcomes
also use this envelope.

The receiver validates every key, duplicate-key absence, complete-set limits and ordinary outer
string/vector/transfer bounds. Missing required policy or view fields, undeclared discriminants
and invalid metadata are refused. Empty values stay distinct from absent keys. The ordinary
reply-transfer and `ReplyTooLarge` contracts apply to the complete typed outcome and rendering;
parts never combine separate metadata reads. [Entity Labels](entity-labels.md) owns target,
transaction and execution semantics.

## Node Inspection

A single-statement `SHOW NODES` command returns `CommandOutcome.node_inspection` for both
`TEXT` and `JSON`. A successful read carries one `NodeInspection`, with a vector of unique node
names in ascending order. Each
row includes the answering node's observations of the node's live, voter, cordoned and
terminating flags. A row whose node's recorded run is recorded lost holds a `NodeLoss`: the lost run's
incarnation, when the leader recorded the verdict in nanoseconds since the Unix epoch, and that
leader's term, each required. A row without one is not lost, and the verdict is a state of its own
beside the cordoned and terminating flags. A row's optional committed record contains the applied
revision, the incarnation of the run it describes, the optional CPU count, memory limit and RAM of
the node's server (`host_memory`), the detected properties and the exact ordered tag map.
Counts, byte sizes, revisions, incarnations and terms use unsigned 64-bit integers.

The JSON projection names the verdict `lost`: `null`, or an object with `incarnation`, `since` as RFC
3339 text in UTC with the fractional digits the instant needs, and `term`.

A row of a live node carries its `memory`, which the answering node asked that node for when the
command ran. It is a `NodeMemoryReading`, or a `NodeMemoryUnavailable` with the reason, display text
only, when the answering node has no reading of the node's current run. A row of a node that is not
live carries none.

A `NodeMemoryReading` names the run that took it, `incarnation`, and when that run began to read,
`observed_at`, in nanoseconds since the Unix epoch. The run is always the one the answering node knew
as current when it wrote the row. The reading holds these figures, in bytes:

- `held`, a `NodeHeldMemoryReport`: the required total of what the node's graphs hold, and a line,
  holder and bytes, for each kind of holder the node reported (`Ingest`, `Buffers`, `Relays`,
  `WaitingForRoom`, `Deliveries`, `Emitters`, `Generators`, `State`, `Sessions`, `Runs`, `Guests`,
  `Branches`). The total counts a buffer that batches share once. A line counts what holders of its
  kind hold now, so a batch that two kinds hold counts in both and the lines need not add up to the
  total. `State` counts what stateful processors, materialized relays and loaded lookup tables keep;
  `Sessions` the inferencers' loaded model sessions, each once on the node; `Runs` the working memory
  of model runs in progress; `Guests` the linear memory and tables of WASM guests; and `Branches` the
  retained per-branch runtime, partition, relay-owner, and metric-series structures of live
  parametrized branches. A decoder accepts lines of any holder it knows in any order.
- `data_limit`: Data, the most the node's graphs may hold, without the four extras.
- `available_ram`: the RAM the operating system reports as available on the whole server.
- `control_groups`: the control groups that limit the node's memory, or whose limit it could not
  read, from the node's own group outwards. A `NodeControlGroupMemory` has the group's hierarchy and
  path, its `limit`, all it uses (`used`) and the part of that which is file cache (`file_cache`). An
  empty list says that no group sets a limit.

`available_ram`, `control_groups` and each figure of a group are a value or a `NodeUnmeasured` with
its reason: the operating system does not report the figure (`NotReported`), refused the read
(`Unreadable`) or answered in an unknown form (`NotUnderstood`), or the node did not run the work
that reads it (`NotTaken`). A missing figure is never zero.

The wire carries the figures and not the room they leave. A reader works it out as the smallest of
`data_limit` less the held total, `available_ram`, and each group's `limit` less the part of `used`
that is not `file_cache`. A difference below zero is no room, a file cache without a figure counts
as used, and a bound without its figures bounds nothing but leaves the result incomplete.
[How Much Room A Server Has](sizing.md#how-much-room-a-server-has) explains the rule.

The JSON projection names it `memory`: `null`, `{"Unavailable":{"reason":…}}` or `{"Reported":{…}}`.
It holds the figures and the room they leave, so its reader need not work that out:

```json
{
  "Reported": {
    "incarnation": 1763747012882043911,
    "observed_at": "2026-12-27T18:08:58.153Z",
    "room": {
      "bytes": 1073741824,
      "bound": {"ControlGroup": {"hierarchy": "Unified", "path": "/"}},
      "missing": [{"figure": "AvailableRam", "reason": "NotReported"}]
    },
    "data": {"limit_bytes": 4294967296, "room_bytes": 2147483648},
    "held": {"total_bytes": 2147483648, "lines": [{"holder": "State", "bytes": 2147483648}]},
    "available_ram_bytes": {"Unmeasured": "NotReported"},
    "control_groups": {
      "Value": [
        {
          "group": {"hierarchy": "Unified", "path": "/"},
          "limit_bytes": {"Value": 8589934592},
          "used_bytes": {"Value": 8053063680},
          "file_cache_bytes": {"Value": 536870912},
          "room_bytes": 1073741824
        }
      ]
    }
  }
}
```

`bound` is `"Data"`, `"AvailableRam"` or the control group, and `missing` lists every figure without a
value, which is empty when the room is complete. Each holder and reason has its schema name. A
record's JSON lists the memories of its server once each under `physical_memory`, with the `id`,
`class` and `total_bytes` that [Physical Memory](node-settings.md#physical-memory) defines.

Typed property choices preserve the differences between a detected value, no GPU device and an
undetected value with its recorded reason. The GPU inventory retains its driver detection and each
device in the driver's order: its model, its permanent identifier (`uuid`) and the memory it works
in. That memory is a `NodeDedicatedGpuMemory` of its own, a `NodePartitionedGpuMemory` with the
partitions a divided GPU has, or a `NodeHostRamGpuMemory`, which says that the GPU uses the server's
RAM and adds none. A `NodeGpuPartition` has its own identifier, the number of the GPU instance whose
memory it works in and the size of that memory; partitions of one GPU instance share it, so it counts
once. The decoder refuses an identifier in another form. The ONNX Runtime observation is the runtime
the node
loaded at startup, which every running node has: it retains its version and execution-provider
list, each detected or undetected with its reason, and its CUDA registration state. The decoder validates required flags and
properties, declared choices, unique names, and the bounds of each record and of the reply. An
empty successful result still carries its envelope. A selector that fails while evaluating one
node's record excludes that node and includes its diagnostic with the successful outcome.
Large replies use the ordinary reply-transfer and `ReplyTooLarge` contracts.

## Cluster User Inspection

Single-statement `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER` and `SHOW CREATE USER` commands
return one typed `CommandOutcome.user_inspection` (`UserInspection` wrapping a required
`UserInspectionBody` union) independently of the requested `FORMAT TEXT` or `FORMAT JSON` message:

- `UserDirectoryPage`: the applied `revision`, strictly ascending `users` (`UserDirectoryEntry` with
  canonical `name` and required `UserAccessStatus`, `Enabled` or `Disabled`), and optional `next_after`
  matching the last entry of a non-empty page when more entries remain.
- `CurrentUserInspection`: the authenticated session's own canonical `current_user`, kept distinct
  from any inspected target name.
- `UserDescription`: canonical `name`, required `status`, applied `revision`, strictly ordered
  exact `labels` (`[LabelEntry]`), and captured committed `policy` (`EntityLabelPolicy`).
- `UserCreateDeclaration`: the same fields as `UserDescription` plus the redacted canonical
  `declaration` (`CREATE USER <name> WITH PASSWORD <redacted> ...;`). Decoders validate that
  `labels` satisfy `policy` and that `declaration` matches the exact redacted rendering of `name`
  and `labels`.
- `UserInspectionRefused`: returned on a `Failed` outcome with required `reason`
  (`InvalidLimit`, `UserNotFound`, or `ReplyTooLarge`) and optional `detail`.

No user-inspection table carries password hashes, salts, PBKDF2 iteration counts, or authentication
history. A `SHOW USERS` page stops before the session collection and byte bounds and returns
`next_after` when work remains; a single-user `DESCRIBE USER` or `SHOW CREATE USER` is kept whole
or refused with `ReplyTooLarge`.

## Cluster Status

A `SHOW CLUSTER STATUS` command returns `CommandOutcome.cluster_status`, which says what the status
says of the node that answered and of the cluster schedule: its required `node` name, its required
`graphs`, and its required `under_replicated_units` list. The rest of what the status says of the
cluster is in the message text.

`NodeGraphs.loaded_revision` is the runtime revision whose committed graphs the node loaded last. It
is absent while the node has loaded none since it started, and then the node runs no graph; a
present zero is a revision. `NodeGraphs.refused` is present while the newest revision the node tried
does not build on it: `RefusedGraphs` names that `revision`, the first `domain` in name order that
does not build, and the `reason` as the node describes it, display text only. A node loads the
graphs of every domain of one revision together, so a refusal keeps it from loading the healthy
domains of that revision too. A node with a loaded revision and a refusal still runs the graphs of
the loaded one. Both revisions are unsigned 64-bit integers. [The Registry
View](control-plane.md#the-registry-view) owns when a node loads its graphs.

`ClusterStatus.under_replicated_units` lists every scheduled unit that keeps replicated state and
currently has fewer assigned replicas than the committed `RUNTIME_STATE_REPLICA_COUNT`, in
ascending `(domain, node, unit)` order with no duplicates. Each `UnderReplicatedUnit` names its
required `domain`, its required `node` (`NodeRef`), its required `unit` (`PlacementUnit`), its
actual assigned `replicas` count (`uint`), and the cluster's `requested_replicas` count (`uint`),
with `replicas < requested_replicas` enforced by both encoder and decoder. Units that keep no
replicated state (such as non-materialized relays and non-schedulable declarations) and internal
parametrizer units omitted from `SHOW CLUSTER STATUS` are never listed.

The JSON projection is
`{"node":…,"graphs":{"loaded_revision":…,"refused":…},"under_replicated_units":[…]}`, with `null`
for an absent revision or refusal, `{"revision":…,"domain":…,"reason":…}` for a refusal, and
`{"domain":…,"node":{"kind":…,"identifier":…},"unit":…,"replicas":…,"requested_replicas":…}` for
each under-replicated unit.

## Drop And Stop Reports

`CommandOutcome.drop_report` carries a `DropReport` when the command dropped entities that run on
nodes: a `DROP` of one, the `COMMIT` of a transaction that dropped some, or the request that holds
that `COMMIT` among other statements, whose one outcome carries what they dropped together. It lists
every dropped entity, in ascending order of its kind's text, such as `window_processor`, and then of
its name, whatever was discarded for it. An entity's `discarded` list names each `DiscardedWorkKind`
that was discarded with how many records, rows, messages or payloads of it, summed over the nodes
that reported, in ascending kind order; it is empty when nothing was discarded. `unreported` names
the nodes whose discards are not known, in ascending name order. A command that dropped only
entities that run on no node, such as a schema, or nothing at all carries no report. A model run
that drops an entity and creates it again leaves it as it was or changes it and does not drop it, so
no report lists it.

`CommandOutcome.stop_report` carries a `StopReport` when the command was a `STOP` whose stop ended.
It names the domain, and its `ending` is `StopCompleted`, or `StopEnforced` with the request that
enforced the stop: an operator's, by its execution reference, or the licensing stop's. `nodes` lists
every node that ran the domain, in ascending name order. Each is either `ReportedStopCuts`, with every
`StopCut` its teardown made, empty when it cut nothing, or `UnreportedStopCuts`
when the node left or restarted before its report was collected. The cuts of a node are listed in
ascending order of their entity's kind's text and name and then of their `StopCutKind`, an entity
and a kind at most once and never with a count of zero. Every request that joined one stop receives
the same report. A `STOP` that was refused, cancelled or withdrawn carries none.

`StopCutKind` first names the states of motion work was cut in: `NodeWorkInMotion` counts the steps
a node had in hand and the batches it had queued, collected or buffered for a route,
`RelayBatchesInMotion` the batches a relay was still delivering, `RelayAdmitting` a relay that took
a batch as its node looked at what the domain held, `EmitterRecordsInMotion` the records an emitter
held to publish and its connector had not confirmed, the records of a publish on the wire included,
and `PublishOnTheWire` the publish attempts on the wire. An enforced stop can carry each of them,
and a completed one `RelayAdmitting` and `PublishOnTheWire`, when held work moved again after its
drain had rested. The other kinds are held work and an ingestor's discarded pause buffer. Each kind
names what its count is, and the counts of the states of motion overlap: one record whose publish is
on the wire is one `EmitterRecordsInMotion`, one `NodeWorkInMotion` and one `PublishOnTheWire`. A
reader reports each count under its own kind and never adds the counts of different kinds together.
[Stopping A Domain](domains-and-time.md#stopping-a-domain) owns what each state counts.

The message of either answer is rendered from the same value, so a client reads the tables and shows
the message. Every entity and node name, domain and execution reference is validated as the
vocabulary spells it, and the receiver refuses an undeclared kind, an ending or a node without its
union value, a cut of nothing, and a list that repeats an entry or leaves its declared order. The
`DROP` entry of the [statement catalog](plexus-overview.md#statement-catalog) owns what a drop
discards, and [Stopping A Domain](domains-and-time.md#stopping-a-domain) what a stop cuts. Counts use
unsigned 64-bit integers, and large reports use the ordinary reply-transfer and `ReplyTooLarge`
contracts.

## State Change Report

`CommandOutcome.state_change` carries a `StateChangeReport` when the command was a `DELETE ... STATE` or
`UPDATE ... STATE` that began, whatever its disposition: `CommandCompleted` when every partition was
changed as the statement asks, and `RequestFailed` when the statement was cancelled or a branch could
not be changed.
What the report counts as changed stays changed in both cases. A statement refused before it changed
anything carries none. Nor does one called off while its node still catches up with the cluster, which
has changed nothing either, or any other command. [Changing
State](./state-inspection.md#changing-state) owns what the statement does and what its counts mean.

The report names the changed graph node in `entity`, the state table by the name its statements use in
`state_table`, and the `operation`, `Delete` or `Update`. `partitions` lists every unit of the graph
node once, in ascending unit order: a `PlacementUnit`, which is unnumbered for a graph node that runs
as one unit, the counts
`branches_examined`, `branches_changed`, `rows_changed` and `rows_in_flight`, and exactly one
`outcome`:

| Outcome | Meaning |
| --- | --- |
| `PartitionChangeApplied` | Every branch of the partition was changed as the statement asks. |
| `PartitionChangeCancelled` | The statement ended before it reached every branch. `cause` is `Requested` for a cancelled request or an ended session, `LimitPassed` for the statement's `CANCEL AFTER`, or `TargetChanged` for a committed change that redefined or removed the graph node or its partitions. |
| `PartitionChangeFailed` | At least one branch could not be changed, and `failure` is the reason of the first such branch. The other branches were changed. With the reason `Refused` the partition's node refused the change, so the counts say how far it came and no branch is named for it. |

`failed_branches` names the first hundred branches on which the change went wrong, in ascending order
of their unit and then of their fingerprint, and `failed_branches_not_shown` counts the others. A
branch key can be sensitive, so a branch is named by its 32-byte fingerprint only, which is absent on a
graph node without branches. Its `failure` is `ConditionFailed` when the condition could not be
evaluated on one of its rows, `RowsTooLarge` when a row needs more memory for the condition than the
node can ever give one evaluation, `AssignmentFailed` when a value of an update's `SET` list could not
be computed for one of its rows, or `Interrupted` when the branch's task ended before the change was
done. A branch with any reason but `Interrupted` kept all of its rows as they were.

The message is rendered from the same value, so a client reads the tables and shows the message. The
receiver refuses a table the entity's kind does not have, a unit or a failed branch out of order or
listed twice, a partition without its outcome, an undeclared value, more than a hundred named
branches, and a count of branches not shown beside fewer than a hundred named ones. Counts use
unsigned 64-bit integers.

## Sync Reports

`CommandOutcome.sync_report` carries a `SyncReport` when the command was a `SYNC` that began,
however it ended: the disposition is `CommandCompleted` when every partition reached the level, and
`RequestFailed` when the statement was called off or a partition can no longer reach it. The report
then says how far each partition came. A `SYNC` that was refused before it began carries none.
[Saving A Domain On Request](domains-and-time.md#saving-a-domain-on-request) owns the statement:
what it covers, what each level promises and what ends it. This section owns the tables it answers
with.

The report names the `domain` and the `level` the statement asked of every partition:
`SyncDurableToOwner`, or `SyncDurableToReplicas` or `SyncInMemoryToReplicas` with its `replicas`,
which are `CountedReplicas` with a count that is never zero, or `AllReplicas`. `ending` is exactly
one of these.

| `ending` | How the statement ended |
| --- | --- |
| `SyncReached` | Every partition reached the level. |
| `SyncCancelled` | It was called off while partitions still waited. `by` says by what: `SyncCancelRequested` for a `CANCEL`, a [`CancelRequest`](#cancellation) for the request that waited or the end of its session, `SyncLimitPassed` for its own `CANCEL AFTER`, with that limit as `after_nanos`, `SyncDomainStopped` for a domain that began to stop, or `SyncLeadershipLost` for a leader that lost the leadership. |
| `SyncFailed` | A partition can no longer reach the level for what it held at the request, so the statement ended without waiting for the others. |

`partitions` lists every partition the statement covered, once each, in ascending order of its
entity's kind's text, such as `window_processor`, then of its name, its `unit` and its `owner`. The
single unit comes before every partition unit and a partition unit before every instance, each kind
in the order of its number, and an absent owner comes before every present one. One server runs a
unit, so a unit is one partition whichever servers it moved between, and `owner` names the server
that ran it last; it is absent while no server did. A graph node that runs on every server, such as
an HTTP endpoint's ingestor, keeps a state of its own on each of them, so its unit has one entry for
each server that ran it at the request. `confirmed` counts the replicas that confirmed the
partition's whole state at the level, and `asked` how many had to: as many as the level asks for,
and none for a graph node that runs on every server, because no other server copies that state.
Every replica that confirmed counts, so `confirmed` can exceed `asked`.

`outcome` is `PartitionReached`, `PartitionFailed` with a `reason`, or `PartitionCancelled` with
what the partition was still `waiting_for` when the statement ended. When one partition fails, the
ones that had not finished are cancelled. The `SyncFailure` of a failed partition is `OwnerLost`,
when the server that ran it was lost, or `SaveFailed`, when its server could not save its state.
After a lost owner, the copy that took the partition's place may lack what changed before the
request, and nothing takes the place of a part that a graph node keeps on every server.

| `waiting_for` | What a cancelled partition still waited for |
| --- | --- |
| `SyncWaitNoOwner` | A server to run it. |
| `SyncWaitOwner` | The server that runs it to begin the save: it takes the partition over, starts it, hands it to another server, is being replaced by one, or cannot be reached. |
| `SyncWaitSave` | Its server to save the listed `states`. |
| `SyncWaitCapacity` | Memory or a free worker on its server to save the listed `states` with. |
| `SyncWaitServers` | More servers to keep a copy: `assigned` of them do, fewer than the level asks for. |
| `SyncWaitReplicas` | The listed `nodes`, which keep a copy and have not confirmed it. |

`unsaved` lists every graph node that keeps a state with no saved form, such as the records an
emitter has not sent yet, with those states, in ascending order of its kind's text and its name.
Neither the statement nor the regular schedule saves them, so a client shows them beside the ending.
They never change it: a `SYNC` whose partitions all reached the level succeeds beside them. Each
state is an `OwnershipStateComponent`.

The server keeps no record of a `SYNC`, neither while it runs nor once it ended, so the report
travels only in the reply of the request that waited for it. Sending the statement again starts it
anew, its `CANCEL AFTER` included, whether under the same execution reference or another. A client
whose session ended while a `SYNC` ran therefore sends it again, as it repeats any command, and
reads how the new run ended. The loss of the leadership is no unknown outcome either: the statement
ends as `SyncCancelled` by `SyncLeadershipLost`, no other leader goes on with it, and a client that
still wants the level sends it to the new one.

The message is rendered from the same value, so a client reads the tables and shows the message.
Every entity and node name and the domain is validated as the vocabulary spells it, and the receiver
refuses an undeclared kind, state or reason, a level, ending, cancellation, outcome or wait without
its union value, a count of zero replicas, a failure without its reason, an empty list of states or
awaited nodes, and a list that repeats an entry or leaves its declared order. Counts of replicas and
servers use unsigned 32-bit integers and the limit unsigned 64-bit nanoseconds. Large reports use
the ordinary reply-transfer and `ReplyTooLarge` contracts.

## Memory Warnings

`CommandOutcome.memory_warnings` carries a `MemoryWarnings` when the command changed a graph and what the
graph is planned to hold in memory does not fit a server, or is not known yet. Its disposition is
`CommandCompleted`: a warning refuses nothing. A command whose changes fit, one that changed no graph and
one that failed carry none. [Planning Memory For A Graph](./memory-planning.md) owns how the figures come
about and when a change warns.

`shortfalls` lists the servers that lack the room. Each `ServerShortfall` has the `MemoryRoom` of its
server and, in `nodes`, a `NodeShortfall` for everything the change adds there. `awaiting` lists the graph
nodes whose input has not reported how many partitions it has, each with what is planned for all of them
together. `crowded` lists the parametrizers whose input has more partitions than `max_branches`. For one
change, servers and parametrizers come in name order and graph nodes in the order of their kind's text and
name. A command that makes several changes appends the lists of each change in turn, so a server can appear
more than once. Such a command never carries a `MemoryWarnings` whose three lists are all empty.

A `PlannedMemory` is a number of bytes, `known_bytes`, and `at_least`, which says that more can be needed:
something the figure counts has no declared limit, or the sum is past what 64 bits hold. A reader keeps
both. `PlanBasis` says what the figure stands on, `Request` for the `MEMORY REQUEST` of the graph node and
`Maximum` for the most its declared limits let it hold. A `MemoryRoom` has its `bytes`, the
`MemoryRoomBound` that left them, `DataRoom`, `AvailableRamRoom` or a `ControlGroupRoom` with its group,
and in `missing` the figures the server could not read. A room with missing figures can be smaller than it
says. What is planned for a server in all and how much more that is than its room are not on the wire: a
reader adds the figures of `nodes` up, a sum being `at_least` as soon as one of them is, and takes the
room from it.

The plan behind the warnings travels in the impact report. `ExecutionStepReport.memory` is a
`MemoryAssessment`: a `NodeMemoryPlan` for each graph node the transaction adds, plans otherwise or brings
to another server, the room of every server a unit can run on, or why it is not known, and the crowded
parametrizers. A plan carries what its figures are worked out from and no figure itself: the request, what
one unit holds with the declared limit of each holding, the branches each run of equal units serves, and
the servers that run them. The schema's comments give the sums. A step without a graph change carries no
assessment, and neither does a report whose servers nobody asked for their room.

A restore warns for each domain it creates. `RestoredDomain.applied_memory_warnings` carries what the
servers lacked for the models it applied there, and is absent when they lacked nothing. The domains of a dry
run carry their whole plan instead, in the impact report of `planned_models`.

The message is rendered from the same value, so a client reads the tables and shows the message. The
receiver refuses a request, a relay capacity, a number of buffers or saves, a unit count, a partition count or
a `max_branches` of zero, a union without its value and an undeclared value. In an assessment it also refuses
servers, parametrizers or copies that are out of order or listed twice, and a plan whose parts describe none,
such as a holding of a parametrizer its units serve no branches of. Counts and bytes use unsigned 64-bit
integers.

## Domain Memory

A single-statement `DESCRIBE DOMAIN` returns `CommandOutcome.domain_memory`. The `DomainMemory` says what is
planned for the domain's graph and what each server measured when the node that answered asked it. [Read
What A Graph Holds](./memory-planning.md#read-what-a-graph-holds) owns what the figures mean. The field is
absent for every other command, and when the plan could not be calculated, which the message then says.

`plans` has the `NodeMemoryPlan` of every graph node that something is planned for, in the form a [memory
assessment](#memory-warnings) carries it. `crowded` has the parametrizers whose input has more partitions
than `max_branches`. `branches` has every parametrizer with the branches that live under it: a
`CountedBranches`, whose `uncounted` partitions each give their reason, or `NoBranchRuns` while the domain
is stopped. `servers` has every server that runs a part of the graph, keeps a replica of it in memory or
holds something for it, with a `DomainHoldings` or, when it gave no answer, a `DomainHoldingsUnavailable`
with the reason. What such a server answered before is not sent. `DomainHoldingsUnavailable.replicas` names
the graph nodes whose rows the server keeps as a replica, because no plan names a server for that.

A `DomainHoldings` has the server's `NodeMemoryReading`, which covers every domain, what this domain holds in
each physical memory of the server, and a `GraphNodeHoldings` for each graph node and each memory. A
`GraphNodeHoldings` keeps apart what nothing else holds, `own_bytes`, and what the graph node keeps by
reference, `shared_bytes`. `limited` has the resources with a limit of their own, each with its limit for one
running copy beside what the copies use. `buffers` has the buffers of the connector: a `MeasuredBuffer` with
its bytes, zero included, or an `UnmeasuredBuffer` with what its connector declares about its size.

Only what a server measured is on the wire. A reader works out the rest, and every reader does it alike:

- A graph node holds its own and its shared bytes together in one memory, and the sum of those in several.
  The figure is `at_least` when a buffer of its connector is not measured, or when one of its servers gave
  no answer, whether that server runs a part of it or keeps a replica.
- What the domain holds on a server is the entry in `memories`, never the sum of the graph nodes. Memory that
  several graph nodes keep counts for each of them and once for the server.
- What the domain holds on the cluster is the sum of `memories` over the servers that answered. It is
  `at_least` when one of those figures is, or when a server gave no answer.
- A server that answered, and that a plan names, holds nothing for the graph node when it lists nothing for
  it. A graph node that no server runs holds nothing either.

The message is rendered from the same value, so a client reads the tables and shows the message. Plans keep
the order the graph is planned in. Parametrizers and servers come in name order, a graph node's rows in the
order of its kind's text, its name and the memory, `replicas` in the order of the kind's text and the name,
and memories with the RAM first, then whole GPUs, then GPU instances. The receiver refuses an entry that is
out of its order or listed twice, a `max_branches` or a number of partitions of zero, a GPU identifier the
driver would not give, a union without its value and an undeclared value. It also refuses a report whose
measured bytes and copies add up to more than 64 bits hold, so a reader can add any of them without a check.
Large reports use the ordinary reply-transfer and `ReplyTooLarge` contracts.

## State Inspection Envelope

`CommandOutcome.state` carries `StateInspection`, independently of the display message. [State
Inspection](./state-inspection.md) owns what a read means: how it is answered, its tables, counts,
origins, continuations, refusals and bounds; this section owns its wire form. Its result
is exactly one `Page` (`StateInspectionPage`), `Table` (`StateTablePage`), or `Rejected`
(`StateInspectionRefused`) value.

`StateTablePage` answers `SHOW ... STATE <table>` for materialized relays, deduplicators,
reorderers, correlators, window processors and inferencers. It carries the table `name`, an
ordered list of `StateTableColumn` values (each pairing `StateTableColumnScope` — `Partition`,
`Branch`, `State`, `OrderingKey` or `CorrelationKey` — with its unmodified `RowField`, rendered as
`partition`, `branch.<field>`, `state.<column>`, `ordering_key.<field>` or
`correlation_key.<field>`), bounded unparametrized `NXRB`
RowBatch `frames` conforming positionally to those columns, `rows` counting the rows returned in
this page, and an optional `continuation`. A page that has not come to the end of its read carries
one, also when it holds fewer rows than the statement asked for, or none. Columns appear in scope
order (`Partition` -> `Branch` -> `State` -> one key scope) with unique names within each scope, so
a column of one scope may share its name with a column of another; unparametrized nodes carry no
`Partition` or `Branch` columns. Only a reorderer's `pending` table carries `OrderingKey` columns:
the fields of the key each held row is ordered by, in the key schema's order. Only a correlator's
`left` and `right` tables carry `CorrelationKey` columns: the fields of the key each waiting record
waits under, in the key schema's order. A table carries the columns of at most one key scope.

`StateInspectionPage` answers `DESCRIBE LICENSE`, `SHOW OPERATIONS`, and `SHOW WASM PROCESSOR ...
STATE`. It contains complete counts, unit count, ordered unit entries and an optional continuation.
Unit entries preserve execution identity, owner, replicas, process-bound read origin, complete
counts and named sections. A section carries the shared `RowSchema`, bounded `NXRB` RowBatch
frames, omitted-row count and optional positional watermark indices. Watermarks are distinct,
non-sensitive datetime columns. Frames conform to their section schema, keep branch keys and
redaction, and share the verified outer reply's backing bytes.

`StateInspectionRefused` carries the typed `StateInspectionRejection` `reason` and an optional
human-readable `detail` (for example the offered table names on `UnknownTable` or column names on
`UnknownColumn`).

The entity is a typed choice between a domain node, the cluster license and the cluster's waiting
operations. A domain-node entity
carries its domain and node reference. The other two have neither a domain nor a model
name. `SHOW OPERATIONS` answers about the last: its single unit belongs to the leader, its origin's
generation and revision are the applied revision the list was read at and its stage is `live`. Its
two sections, `operations` and `waits`, are described in [Ending A Waiting Operation By
Hand](./domains-and-time.md#ending-a-waiting-operation-by-hand). `DESCRIBE LICENSE` uses the same page, unit, origin and Row-section contract, capturing one
published policy revision and its committed usage. Its single unit belongs to the answering node,
its origin's generation and revision are that policy revision and its stage is `stored`, and it
carries no continuation. Its three sections are `summary`, `capabilities` and `transitions`.
Every fact is a typed column of its section: identifiers are strings, versions, revisions and
counts unsigned integers, times datetimes, flags booleans and states their declared names, and no
cell packs several facts or holds JSON. The one free-text cell is a rejected decision's rendered
cause chain, `rejection`. The `summary` is one row holding the licensing mode, the policy, the
cluster's public identity and, for an activation, its binding, its decision's facts and the
service's connectivity, with the columns [Cluster Licensing](node-settings.md#cluster-licensing)
lists; `capabilities` reports each catalog capability's `state` (`enabled`, `disabled` or
`permitted`) with a `permitted_until` deadline only for `permitted`; `transitions` reports one row
per affected condition of each transition: its identity, the condition, start, deadline, effective
deadline, the previous and target quota each as a `bounded` or `unlimited` kind and a bound that is
null for an unlimited quota, usage at the start and a boolean acknowledgement. Its datetime cells
retain full timestamp precision. Counts include the rows of all three sections, and a client
preserves every section through the generic inspection contract.

Stateful processor reads use `StateTablePage` on the same envelope. Deduplicators offer `keys`;
reorderers offer `pending`; correlators offer `left` and `right`; windows offer `rows`, `header`
and `accumulators`; inferencers offer `header` and `state`. Each statement names one table and
optional `WHERE` condition. An inferencer's `state` table has one row per branch with one column
per state schema field, typed as the schema declares it, with bit-exact `F32` values. A field
declared sensitive is a redacted cell, and any sensitive input or key redacts every field's
cell. The [processor inspection tables](./processors.md#inspect-retained-window-state) define
each table's columns. All clients preserve both `StateTablePage` and `StateInspectionPage`
through their typed inspection surface.

A `SHOW ... STATE` changes nothing and never admits itself. A `CancelRequest` therefore always stops
it, answered as cancelled before admission, whatever it waits for and whether or not a WASM read has
sent records by then.

A `DESCRIBE` of a deduplicator, window processor, reorderer, correlator, inferencer or materialized
relay delivers typed `DescribeRecord` responses under the command's request ID before its one
terminal `CommandOutcome`, in the order its parts became ready. `DescribeStarted` gives the domain
node, the zero-based statement index, how many units will report and the lines of the description
that need no owner. Each `DescribeUnitRecord` gives a unit's `PlacementUnit`, its owner when it has
one, the `DescribeUnitResult` union (`StateInspectionCounts`, an inferencer's `InferencerUnitFacts`
with its state, the loaded model sessions its branches run and the native memory they hold, the
working memory of their runs in progress and each scheduled replica's
`InferencerReplicaFacts`, or the `StateInspectionRefused` that takes their place) and the lines a
reader prints for it; units arrive as their owners answer, in no fixed order, and a later record for
a unit replaces an earlier one. `DescribeMetricsRecord` carries the metrics lines the owners
reported. The terminal outcome's message is the complete description, units in unit order, so a
client that ignores the records loses nothing. Such a `DESCRIBE` has no time limit and never admits
itself, so a `CancelRequest` always stops it, answered as cancelled before admission. The records'
lines are a presentation; a client reads the typed facts.

`StateInspectionCounts` carries the optional `resident_memory` table in both inspection
envelopes and typed description records. Its two unsigned byte counts describe private state
and the distinct backing allocations kept by shared input in the report's scope. Older replies
without the table decode with the field absent. The node held-memory report adds the `state`
holder. [Resident memory](state-inspection.md#resident-memory) defines what the counts include.

During a repartition, `DESCRIBE PARAMETRIZER` sends `DescribeStarted` for the parametrizer and
`DescribeParametrizerOwner` records for the nodes that answer. `DescribeDetailsRecord` carries
additional description lines when the header needs more than one record. Each unit has its entity reference,
placement unit, and four movement counts or a typed refusal. Units without an owner report
`owner_unavailable`. A node's units arrive together when they fit in one record. An oversized
answer arrives in consecutive records for that same owner, each within the session limits.
`DescribeParametrizerTotals` carries the complete totals or their typed refusal after the owner
records. The terminal message gives the complete report in entity and partition order.

A `SHOW WASM PROCESSOR ... STATE` read delivers typed `WasmStateRecord` responses under the
command's request ID before its one terminal `CommandOutcome`. `WasmStateReadStarted` gives the
domain node, the zero-based statement index, unit count, presentation and the pinned module's
`WasmStateBinding` (resource, version and file). A `WasmStateUnitRecord` gives its owner and origin and
the `WasmUnitStateFacts` summary. Each `WasmStateBranchRecord` carries one branch entry and a
continuation after it. `WasmStateReadCompleted` supplies complete counts and any final
continuation. A refusal ends the stream at the records already delivered. A record can use the
ordinary reply-transfer protocol when it needs more than one frame. The transfer covers only that
record. A terminal reply after an interrupted transfer discards the incomplete record. The types
describe the complete facts for each unit:
the default generation, the latest reset as `WasmResetFacts` (request reference, the `WasmStateScope`
union of `WasmUnparametrizedScope`, `WasmBranchScope` with its 32-byte `Fingerprint` and
`WasmAllBranchesScope`, phase, reason, published generation and readiness), the complete entry
count, `WasmCheckpointCounts`, `WasmProgressFacts` and `WasmRecoveryCounts`, and the returned
`WasmBranchStateFacts` in strictly increasing branch order. `WasmProgressFacts` holds the newest
published and persisted revisions among the selected branches and one `WasmReplicaFacts` for each
scheduled replica, its node and the newest revision it reported. An entry's absent `branch` is the
unparametrized execution; it carries a `WasmCheckpointFacts` (generation, the branch's own published
and persisted revisions and `WasmReplicaFacts`, and whether its latest save failed), a
`WasmRecoveryFacts` (refused generation, rejection, request reference and outcome) or both, never
neither. A revision that does not exist yet is absent. An entry with a checkpoint also carries a
`WasmGuestStateDescription`: the generation and optional revision the scratch render
restored, and the `WasmGuestStateRender` union of `WasmGuestStateSections`, each
`WasmGuestStateSection` with its name, its `RowField`s and its row count, or
`WasmGuestStateRenderFailure` with its `WasmGuestStateRenderStage` and diagnostic. Guest state is
always sensitive, so every guest section field is `sensitive` and no row of a guest section is
carried. Generations and revisions are positive; a decoder refuses a zero, an unordered or stateless
entry, more returned entries than the complete count, a description beside no checkpoint, a guest
section field that is not sensitive, and every undeclared enum value or union member. A WASM read
has no row sections, so its `rows` and `bytes` counts are zero and `branches` counts the selected
branches.

The shared host runtime offers the bounded, completed result as `Inspection`. Python, Ruby and
JVM applications read its typed metadata and lossless JSON through their native binding, using the host guides'
`Inspect Materialized State` sections. Metadata views retain the inspection independently; each
frame view retains its exact verified bytes and schema. Host buffer lifetimes do not depend on
the outcome or session, and no binding parses the display message to recover inspection data.

Embedded frames use the session transfer bound; transport frames still obey the smaller frame
bound and the ordinary reply-transfer protocol. The service checks the complete typed outcome plus
its requested rendering against the actual session limits before publication. Bound overflow yields
an unsuccessful typed `ReplyTooLarge` inspection in the requested format. Cancellation and the
single-terminal reply gate still govern that outcome. Other typed reasons are `UnknownEntity`, `NotMaterialized`, `InvalidSelection`, `InvalidLimit`,
`StaleContinuation`, `OwnerUnavailable`, `NotReady`, `Deadline`, `UnknownTable`, `UnknownColumn`,
and `InvalidCondition`.

The JSON projection preserves cell types: integer values, float bits, datetime nanoseconds, duration
nanoseconds, base64 bytes, nested typed lists, null and redacted cells. Counts and origin fields
remain structural metadata; WASM phases, reasons, readiness, rejections, outcomes and render
stages render as snake-case strings and reset scopes as `{"kind": ..., "branch": ...}`, and a
guest-state description's fields carry their Plexus type text. See [Inspect Materialized
State](./relay.md#inspect-materialized-state) and [WASM State And
Recovery](./wasm-state.md#observability) for token fencing and query semantics. This operator page
protocol does not change subscription batches or the internal dependency/generator full-snapshot
protocol.

## Listener Admission And Expiry

The serving node declares its [Listener Bounds](node-settings.md#listener-bounds) in its committed
capability record. Public connection admission, TLS and idle deadlines precede or contain a session;
gRPC also bounds handler response time and concurrent streams and uses HTTP/2 and kernel TCP keepalive.
Its declared HTTP/2 receive windows bound what a client sends ahead of the node's reading, on one
stream and across a connection, and its send buffer bounds the responses one stream queues for a
client that stops reading. A client that resets streams faster than the declared rapid-reset limits
allow loses its connection with `ENHANCE_YOUR_CALM`. A console session's WebSocket collects at most
the declared write buffer before writing, and holds at most one more frame for a client that stops
reading.
A streaming response already established is not given a whole-session request deadline. A peer
that stops acknowledging server pings is closed, releasing session-owned resources. The Rust
client pings in the other direction: while a call such as the session exchange is open, it sends an
HTTP/2 ping once its `keepalive_interval` passes without call data or a ping answer arriving, and
ends the connection as a transport failure when no answer arrives within its `keepalive_timeout` (30
and 20 seconds by default), so a session that is only waiting for subscription or consumer data also
notices a node that fell silent without closing the connection. The Rust client bounds the node in
turn: it refuses a call whose header list reaches its `header_list_bytes`, queues at most
`send_buffer_bytes` of one call's request for a node that stops reading, ignores frames for the
`remembered_reset_streams` calls it most recently cancelled within `reset_stream_duration`, and ends
the connection with `ENHANCE_YOUR_CALM` once it has reset `max_error_reset_streams` calls for the
node's protocol errors, once the framing overhead of small DATA frames it holds unread exceeds
`data_frame_budget_permille` thousandths of its connection window, or once the node has sent more
than `max_empty_data_frames` empty DATA frames beyond each call's allowance. It lets the node open
no stream towards it. These transport bounds introduce no session wire message and do not change
command admission or recovery identity.
