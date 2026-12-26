# Syslog

*Plexus, the Nervix graph definition language.*

Nervix separates the syslog message format from syslog network transport:

- the predefined singleton `SYSLOG` wire schema represents the fixed syslog message format
- a codec that uses that wire schema decodes RFC 3164 and RFC 5424 messages and encodes RFC 5424
  messages
- a `SYSLOG CLIENT` declares a UDP, TCP, or TLS socket endpoint
- a `SYSLOG LISTENER` ingestor receives transport frames and passes each frame to its declared codec
- a `SYSLOG COLLECTOR` emitter sends codec output with the selected syslog transport framing

The pieces are intentionally independent. A `KAFKA TOPIC` ingestor can decode a syslog payload
with a codec that uses the `SYSLOG` wire schema, and a `SYSLOG LISTENER` ingestor can pass its
frames to a JSON codec.
Pairing the format and transport pieces creates a conventional syslog receiver or forwarder.
`SYSLOG` is a reserved Plexus keyword.

## Predefined wire schema and codec

Reference the predefined wire schema directly from a codec:

```plexus
CREATE SYSLOG CODEC syslog_codec
  TO SCHEMA syslog_event;
```

`SYSLOG` itself is the reference to the singleton wire schema. It has no user-defined name or
separate `CREATE`, `SHOW CREATE`, `ALTER`, or `DROP` lifecycle. A codec using it does not accept
`WITH JAQ TRANSFORMATIONS` or field `ENCODE` rules.

### Fixed field contract

The target schema may declare any subset of these fields. Every declared field must use the exact
name, type, and optionality shown here.

| Field | Required schema shape | Decode source | RFC 5424 encoding |
| --- | --- | --- | --- |
| `facility` | `U8` | PRI divided by 8 | Required for encoding; must be at most 23 |
| `severity` | `U8` | PRI modulo 8 | Required for encoding; must be at most 7 |
| `timestamp` | `DATETIME OPTIONAL` | RFC 5424 timestamp or RFC 3164 timestamp | RFC 3339 UTC, or `-` when null or undeclared |
| `hostname` | `STRING OPTIONAL` | `HOSTNAME` | Value, or `-` when null or undeclared |
| `app_name` | `STRING OPTIONAL` | RFC 5424 `APP-NAME` or RFC 3164 `TAG` | Value, or `-` when null or undeclared |
| `proc_id` | `STRING OPTIONAL` | `PROCID` | Value, or `-` when null or undeclared |
| `msg_id` | `STRING OPTIONAL` | `MSGID` | Value, or `-` when null or undeclared |
| `structured_data` | `STRING OPTIONAL` | Exact RFC 5424 `STRUCTURED-DATA` text | Validated and emitted verbatim, or `-` when null or undeclared |
| `message` | `STRING` | `MSG`, including an empty message | Required for encoding |

A field outside this contract, or a field with different type or optionality, makes `CREATE SYSLOG CODEC`
fail and identifies the offending field and expected shape. Fields may be marked `SENSITIVE` in
the target schema; normal sensitivity propagation and explicit external-leakage rules still apply.

Fields omitted from the schema are parsed and discarded during decoding. During encoding, omitted
optional header fields and structured data become the RFC 5424 NILVALUE `-`.

An example schema that supports both decoding and encoding is:

```plexus
CREATE SCHEMA syslog_event (
  facility U8,
  severity U8,
  timestamp DATETIME OPTIONAL,
  hostname STRING OPTIONAL,
  app_name STRING OPTIONAL,
  proc_id STRING OPTIONAL,
  msg_id STRING OPTIONAL,
  structured_data STRING OPTIONAL,
  message STRING
);

CREATE SYSLOG CODEC syslog_codec
  TO SCHEMA syslog_event;
```

### Decoding

A codec using the `SYSLOG` wire schema detects RFC 5424 or RFC 3164 for each message. The choice
is not configurable.

- the payload must be non-empty UTF-8 after trailing carriage returns, line feeds, and NUL bytes
  are removed
- an absent or unparseable PRI uses priority 13: facility 1 and severity 5
- an RFC 3164 timestamp uses the receiving node's current year and is interpreted as UTC
- RFC 5424 NILVALUE fields decode as typed nulls
- `structured_data` retains the exact bracketed and escaped RFC 5424 text; RFC 3164 produces null
- `message` may be an empty string

A decode failure skips that frame, records the normal decode diagnostic, and continues with the
next frame.

### Encoding

Encoding through the `SYSLOG` wire schema always produces RFC 5424 version 1 without a byte-order
mark. A codec is encode-capable only when its target schema declares `facility`, `severity`, and
`message`. Graph validation rejects an emitter using such a codec when any field is absent and
lists the missing fields.

Timestamps are rendered in UTC. Nanosecond values are truncated to RFC 5424's maximum six
fractional digits, and trailing fractional zeroes are omitted.

The codec owns the RFC 5424 writer for both a record and a batch frame. It preserves validated
structured data verbatim, including element and parameter order and escape spelling, and writes
directly into the caller's bounded output. An empty message keeps its separating space; a leading
message BOM is omitted. The transport applies its framing separately.

The complete frame counts toward an emitter's payload byte limit. A batch frame also counts the
JSON escaping around each complete member message; its header carries the first member's
timestamp. See [batch containers](schemas-and-codecs.md#batch-containers) for the shared batching
contract.

Record-specific encoding failures follow the emitter's error arms. These include:

- a facility above 23 or severity above 7
- `hostname`, `app_name`, `proc_id`, or `msg_id` containing characters outside printable US-ASCII
  or exceeding its RFC 5424 length limit
- `structured_data` that is neither `-` nor a well-formed sequence of structured-data elements

## Client

A syslog client declares one socket endpoint, which a listener binds and a collector sends to:

```plexus,ignore
CREATE SYSLOG CLIENT <name>
  [MOUNT <resource> VERSION <n>|LATEST]
  CONFIG {
    'protocol' = 'udp'|'tcp'|'tls',
    'addr' = '<host:port>',
    ...
  };
```

One client may be referenced by both ingestors and emitters while it sets only keys both sides read
and its `addr` suits each of them.

A listener requires `addr` to contain a literal IP address and port. Nervix refuses to bind the
client to a listener if `addr` contains a host name.

A collector resolves the host in `addr` through the node's asynchronous resolver each time it
opens a sender. It uses literal IPv4 and IPv6 addresses directly. Hosts-file names and DNS answers
follow the node's configured resolver and TTL policy. Opening a sender uses the client's
`connect_timeout_ms` budget, which defaults to 30 seconds. Name resolution comes first, and each
address in turn gets an equal share of the time left. UDP binds each socket
to the answer's IP family and sends to the first address whose setup succeeds; TCP and TLS use the
first address that accepts a connection, and TLS completes its handshake within that address's
share. A name the resolver cannot answer is the emitter's transient status, with the lookup's
failure, and address attempts that run out of the budget are its transient status naming the key and
its bound. TLS verifies the original host from `addr`, whichever address accepted the connection. A
new sender after a failure resolves again, so an expired answer can be replaced without restarting
the node.

Write shared settings in `CONFIG`. Put listener settings in `INGESTOR` and collector settings
in `EMITTER`. A client can serve both entities when its shared settings fit both.

| Config key | Block | Required | Meaning |
| --- | --- | --- | --- |
| `protocol` | `CONFIG` | Yes | `udp`, `tcp`, or `tls` |
| `addr` | `CONFIG` | Yes | `host:port`. A listener binds a literal IP address and port. A collector's destination may be a name |
| `framing` | `CONFIG` | No | TCP permits `octet-counting` and `non-transparent`. TLS uses `octet-counting`. A collector defaults to `octet-counting`. A TCP listener reads each frame's own framing when omitted |
| `connect_timeout_ms` | `CONFIG` | No | Positive whole milliseconds. A collector spends this time opening a sender, including name resolution, address attempts and TLS. A TLS listener limits each accepted connection's TLS handshake. Defaults to 30 seconds |
| `tls_cert_file` | `CONFIG` | TLS listener | The listener's TLS server certificate or the collector's optional TLS client certificate |
| `tls_key_file` | `CONFIG` | TLS listener | The TLS private key paired with `tls_cert_file` |
| `max_message_size` | `INGESTOR` | No | The most bytes one message may hold. Defaults to `131072` |
| `max_connections` | `INGESTOR` | TCP or TLS listener | The connection limit per node. The listener accepts and immediately closes additional connections. The sender retries by its own rules. The operator supplies the limit without a default |
| `idle_timeout_ms` | `INGESTOR` | No | A TCP or TLS listener closes a connection after this many silent milliseconds while reading. Omitting it leaves the wait unbounded |
| `tls_client_ca_file` | `INGESTOR` | No | TLS client certificates must chain to this authority when it is supplied |
| `timeout_ms` | `EMITTER` | No | Positive whole milliseconds for writing and flushing one frame. Omitting it leaves the wait unbounded |
| `tls_ca_file` | `EMITTER` | No | A TLS server trust root |

The generated [SYSLOG client reference](connector-capabilities.md#syslog-client) states the same
keys from the client declaration.

A listener uses `CONFIG` and `INGESTOR`. A collector uses `CONFIG` and `EMITTER`.
Nervix checks those settings when an entity binds to a client and whenever that client's settings
change. For example, changing a bound listener's client from `udp` to `tcp` requires an
`INGESTOR` connection limit in the resulting configuration.

TLS file paths use normal client resource mounts. For example:

```plexus
CREATE SYSLOG CLIENT syslog_tls
  MOUNT syslog_identity VERSION 1
  CONFIG {
    'protocol' = 'tls',
    'addr' = '0.0.0.0:6514',
    'tls_cert_file' = '{{ syslog_identity }}/server.crt',
    'tls_key_file' = '{{ syslog_identity }}/server.key'
  }
  INGESTOR { 'max_connections' = '64', 'tls_client_ca_file' = '{{ syslog_identity }}/clients-ca.crt' };
```

For a TLS listener, `tls_cert_file` and `tls_key_file` are both required. Supplying
`tls_client_ca_file` additionally enables mutual TLS and requires every client to present a
certificate that chains to that CA. Without it, the server does not request client certificates.

For a TLS collector, the certificate and key are optional, but must appear together when used for
client authentication. `tls_ca_file` adds a server trust root; platform roots are used when it is
absent. TLS verifies the server name derived from `addr`.

`CREATE SYSLOG CLIENT` refuses, naming the key, what no side can use: an unknown protocol, an `addr`
that is not `host:port`, `framing` or `idle_timeout_ms` over UDP, non-transparent framing over TLS,
a TLS file over UDP or plain TCP, only one half of a TLS identity, or a deadline key that is not a
positive whole number of milliseconds. The statement that binds a client to a listener also refuses
a host name in `addr`, a TLS client without a server identity, and `connect_timeout_ms` over UDP or
TCP, where a listener opens no connection and performs no handshake.

A TLS file that is readable but holds no usable certificate or key fails the listener's or the
collector's start. Startup diagnostics retain the failed TLS file, certificate, or key cause beneath
the Syslog configuration error, with the setting or path that failed. They do not include TLS file
contents.

## Ingestor

The generated [SYSLOG LISTENER ingest table](connector-capabilities.md#syslog-listener-ingest)
and [SYSLOG COLLECTOR emit table](connector-capabilities.md#syslog-collector-emit) record the
Plexus declarations, including peer metadata, header availability, quiesce and batching.

A `SYSLOG LISTENER` ingestor reads through a `SYSLOG CLIENT`. It has one delivery mode,
`NO ACK`, and no `INSTANCES` clause:

```plexus,ignore
CREATE [IF NOT EXISTS] SYSLOG LISTENER INGESTOR <name>
  FROM <client>
  MODE NO ACK
  ON QUIESCE SUSPEND
    | BUFFER MAX SIZE <bytes> ON OVERFLOW DROP OLDEST|DROP NEWEST
    | DROP
  DECODE USING <codec>
```

The listener's [execution declaration](connector-contract.md#ingestor-host-policy) tells Nervix to
run one listener on each live voting node, even if the node is cordoned from placed work. The
ingestor host supplies the client's configured `addr` when the listener opens. The listener binds
there when it starts accepting traffic and uses the same address if it has to bind again. A
restarted node starts its listener after restoring the active graph, and a joining node starts one
after receiving the graph.
Leadership changes leave each listener running on its node. In Kubernetes, a Service can therefore
target the syslog port on every Nervix pod. Routes, parametrization, flush policy, and the
ingestor's own and its routes' error arms follow the normal ingestor contract.

Every received frame exposes this transport metadata:

| Field | Type | Value |
| --- | --- | --- |
| `metadata.peer_addr` | `STRING OPTIONAL` | The UDP datagram's source address or the TCP/TLS connection's peer address, including its port. |
| `metadata.transport` | `STRING OPTIONAL` | `udp`, `tcp` or `tls`, according to the frame's transport. |
| `metadata.tls_peer` | `STRING OPTIONAL` | The distinguished subject name of the verified TLS client certificate, such as `CN=collector.example.com`. Null for UDP, TCP and TLS without client-certificate verification. |

The TLS peer is established after a successful handshake and stays with every frame of that
connection. A client identity configured only on the sender supplies no verified peer when the
listener does not request client authentication. Quiesce buffering retains all three fields after
the transport message is gone. Transport metadata does not propagate through a relay unless a route
assigns it to a schema-backed field:

```plexus,ignore
TO received_syslog
  INHERIT ALL
  SET peer_addr = metadata.peer_addr,
      transport = metadata.transport,
      tls_peer = metadata.tls_peer
  UNPARAMETRIZED
  FLUSH IMMEDIATE
```

### UDP

UDP follows RFC 5426. One datagram is one frame. A datagram larger than `max_message_size` is
dropped and counted in `nervix_ingestor_oversized_payloads_total` on the node that received it,
which that node's `DESCRIBE INGESTOR` renders; the listener goes on reading the next datagram.
The listener receives into a fixed 65,535-byte scratch buffer before applying this admission limit.
Datagrams the listener has not read yet wait in the socket's kernel receive buffer, which drops
what does not fit without anything counting it.

### TCP

TCP follows RFC 6587. The listener accepts any number of concurrent connections. Without `framing`,
it detects framing for every frame:

- a frame beginning with a digit uses octet counting
- any other frame is terminated by LF; a CR immediately before the LF is removed
- both framing forms may be interleaved on one connection

With `framing`, every frame of every connection uses that framing. Under `octet-counting`, a frame
that does not begin with an octet count is malformed and closes its connection. Under
`non-transparent`, every frame ends at LF, so a line that begins with a digit is an ordinary frame.

An octet count must be a positive decimal number with at most ten digits. Each connection holds at
most `max_message_size` bytes, plus one octet count and its space, of what it has read but not yet
queued, and hands every frame it completes to the listener's shared intake queue. The node capability
`syslog-intake-queue-capacity` sets its frame bound. When the queue is full, a connection keeps its
completed frame and reads nothing more until the queue has room, so TCP flow control holds its sender back and no
frame is dropped.

These are per-connection limits. A TCP or TLS listener holds at most its client's
`max_connections` connections on each node, so its frame-assembly buffers and completed frames
waiting for the queue hold at most `max_connections` times two `max_message_size` bytes, plus an
octet count and the read chunk for each connection, and TLS record buffers for a TLS listener. A
connection beyond the ceiling is accepted and closed at once; the connections the listener holds
keep reading. The generated [capability declaration](connector-capabilities.md#syslog-listener-ingest)
reports these buffers separately.

A frame may arrive split across any number of reads, including inside its octet count or between
its CR and LF. The listener keeps the part it has and completes the frame from the following
reads; the frame, and any framing failure, is the same as when one read carries it whole.

Connections fail independently: whatever closes one leaves the listener and its other connections
running. The frames a connection completed before it closed are still delivered, and the part of a
frame it had sent is lost. A malformed or oversized octet-counted frame, or an
oversized non-transparent frame, closes its connection because the stream cannot be
resynchronized safely; nothing after it is read. Such a frame is not counted in
`nervix_ingestor_oversized_payloads_total`, which for a Syslog listener counts UDP datagrams only.
A read that fails, such as a reset, closes its connection, and so does a sender that closes its
connection in the middle of a frame. A connection that fails is not the ingestor's transient error:
the listener records the failure as a debug diagnostic that retains its cause without quoting the
frame's payload.

With `idle_timeout_ms`, a connection that sends nothing for that long while the listener waits to
read from it is closed; the other connections and the listener continue. The wait restarts with
every read. Time the listener spends not reading a connection, because `SUSPEND` stopped it or the
intake queue is full, does not count, so a sender is never closed for the listener's own
backpressure. Without the key, an idle connection stays open until its sender closes it.

### TLS

TLS follows RFC 5425: the TCP listener behavior runs over a TLS session and frames use octet
counting, so a frame that does not begin with an octet count is malformed and closes its
connection. A failed handshake closes only that connection, and so does a handshake that does not
complete within the client's `connect_timeout_ms`, 30 seconds when it is left out, so a client that
opens a connection and never completes its handshake holds nothing past that bound. The
client-authentication behavior is controlled by `tls_client_ca_file` as described above.

### Quiesce

`SUSPEND` stops the listener taking frames, accepting connections and reading the connections it
has. A UDP listener leaves arriving datagrams in the socket's kernel receive buffer, which drops
what does not fit. A TCP or TLS listener keeps every frame it holds:

- frames in the intake queue stay there;
- a frame a connection has completed finishes its hand-off to the queue, or, when the queue is
  full, waits in its connection until the queue has room after resume, rather than being dropped
  when the suspension starts;
- what a connection has read but not yet queued stays with it, and the connection reads nothing
  more, so the kernel buffers fill and TCP flow control holds its sender back;
- new connections wait in the operating system's accept queue.

`idle_timeout_ms` does not run while the listener is not reading, so no connection is closed as
idle because of a suspension. When the listener resumes, it delivers what it kept and goes on
reading; each connection's frames arrive in the order the connection sent them.

A suspended listener delivers what it kept only when it resumes itself, which it does when a hold
ends without replacing it: a memory-pressure pause, or an alteration whose drain fails or whose
hold expires.

A change that replaces the graph copy can preserve the same listener under `BUFFER` or `DROP`
if the original copy has no rate limit. For example, changing its decoder keeps the socket and
its connections, and the temporary reader applies the original pause mode until the next graph
copy takes over. A change that requires a
new listener closes the original sockets and connections before opening the new listener.
The closure discards what the old listener, its connections and the kernel still held. TCP
senders whose connections closed have to connect again.

`BUFFER` and `DROP` keep accepting and reading, and apply the normal bounded local quiesce behavior
to what arrives. The frames `BUFFER` retained during an alteration's hold are held outside the
listener, so they are delivered after the alteration commits; see
[Quiesce Modes](ingestors.md#quiesce-modes).

### Failures and recovery

Syslog transport is at-most-once at intake. The listener sends no application acknowledgment, and
datagrams dropped or stream data lost before intake are not recoverable.

A failure of the listener's own socket is that node's ingestor transient error, which
`DESCRIBE INGESTOR` on that node shows with its reconnect backoff:

- a bind that fails, when the listener starts or binds again, leaves it unbound until a later bind
  succeeds;
- a failed TCP or TLS accept closes only the listening socket. Established connections stay open:
  their frames wait in the intake queue, and then in the connections, until the listener is bound
  again, and are delivered then. New connections are refused in between;
- a failed UDP receive closes the socket, losing the datagrams its kernel buffer held.

The listener binds again on its [retry cadence](ingestors.md#retry-cadence), the node's reconnect
policy. A successful bind alone neither clears the failure nor resets the wait; the next frame the
listener delivers does. A failure on one node does not stop
listeners on other nodes.

A malformed message body is a codec decode failure and skips only that frame. A failed connection
closes on its own, as [TCP](#tcp) describes.

## Emitter

The `SYSLOG COLLECTOR` emitter requires a codec and supports only `MODE NO ACK`, with an explicit
retry policy. Over a `tcp` or `tls` client the mode also says what happens to the frames of a write
whose connection breaks, as [Frames lost in flight](#frames-lost-in-flight) describes:

```plexus
CREATE SYSLOG COLLECTOR EMITTER syslog_forward
  FROM syslog_events
  TO syslog_target
  MODE NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND
  ENCODE USING syslog_codec
  INHERIT ALL
  FLUSH IMMEDIATE;
```

Here `syslog_events` is an existing relay, `syslog_target` is a collector's `SYSLOG CLIENT` over
`tcp`, and `syslog_codec` is an encode-capable codec for the relay's schema. The codec may use any supported
wire format; the transport does not require the predefined `SYSLOG` wire schema. The statement
that binds the client refuses listener-only keys, as [Client](#client) describes.

The emitter reads its client's transport, deadlines and TLS files when it opens. When it resumes
without a sender, it resolves the destination and sets up the socket. After a connection failure,
the host resumes the same emitter to set up a new sender. If the emitter cannot open because of its
configuration, for example because a TLS key file holds no key, the domain still starts and
`DESCRIBE EMITTER` shows `status: ERROR` with the reason. Replace the client to repair it.

Header invocations are not supported. Every emitter still requires its normal flush policy, and may
write error arms. Branch identity collapses only after successful
external emission.

### UDP

Each encoded record is one datagram. An encoded payload above 65,507 bytes is a message error.
With an emitter `BATCH` clause and a `SYSLOG` codec, the codec writes one RFC 5424 message per
batch. Its `MSG` is a JSON array of the members' complete RFC 5424 messages, and the outer header
contains the fields every member shares. Each complete batch frame is one datagram and is checked
against the same UDP limit.

### TCP

The emitter keeps one persistent connection. `octet-counting` writes the decimal byte length, one
space, and the payload. It rejects a payload whose count needs more than ten digits before writing.
`non-transparent` writes the payload followed by LF; an encoded payload
that already contains LF is a message error in this mode.

### TLS

The emitter uses octet-counted framing over one verified TLS connection. RFC 5425 does not permit
non-transparent TLS framing. The same ten-digit count limit applies.

For every transport, success means the local socket accepted and flushed the complete frame. No
remote delivery acknowledgment exists. Because every frame is flushed before its publish returns,
the sender holds nothing between publishes, so stopping the emitter leaves it nothing of its own to
send. A record is delivered once every frame of its write was written. Connection establishment
and write failures are infrastructure errors: the connection is rebuilt, and the records the write
never sent are retried on the declared backoff. `DESCRIBE EMITTER` shows the address a connection
failed at, or the step a write failed in, with the reason. Over UDP every datagram is its own
transfer, so a
failed datagram leaves every record of the write for retry, records whose datagrams were already
sent included, and those may arrive more than once.

### Frames lost in flight

Over `tcp` or `tls`, the frames of one write travel one after another on one connection, and a
server reads them as they arrive or buffers them; nothing it answers tells which. When the
connection breaks during a write, the frames the write already put on it, and the frame it broke in
once the socket accepted any byte of it, may or may not have reached the server. The collector
reports those frames as lost in flight, and the emitter settles them by the statement's
`ON LOST IN FLIGHT`, which a collector over `tcp` or `tls` must write and one over `udp` must not:

- `RESEND` writes them again with the rest of the write, so a server that read them receives them
  twice, and one that dropped a partial frame receives it whole.
- `ASSUME DELIVERED` counts them as delivered and acknowledges them upstream, so a server that had
  not read them never receives them.
- `FAIL` gives each frame's record an `unavailable` error of the `publish` operation saying its
  outcome is unknown, which the emitter's error arms handle.

The frames after the one the connection broke in were never written, and they are sent again under
every action. `GIVE UP AFTER` still limits how long they, and the frames `RESEND` keeps, are
retried. A collector moved between a `udp` and a `tcp` or `tls` client writes its clause change in
the same statement, such as `SET CLIENT stream, SET ON LOST IN FLIGHT RESEND`; [Lost in
flight](emitters.md#lost-in-flight) describes the clause, its checks and how `DESCRIBE EMITTER`
counts every occurrence.

With `timeout_ms`, writing and flushing one frame that does not finish within that bound is a write
failure: a server that stops reading fills the connection's buffers, and the write that waits on
them fails naming the key and its bound, which `DESCRIBE EMITTER` shows as the transient error. The
connection the frame was partly written to is abandoned and rebuilt. Without the key, such a write
waits until the server reads again or the connection fails.

A missing name, silent DNS server, or unreachable answer is a connection failure. Resolving an
address does not report record delivery. Shutdown or cancelled startup drops pending DNS and
connection work; the physical connection budget also bounds an attempt if no cancellation occurs.

## Observability and limits

Syslog ingestors and emitters use the standard `DESCRIBE INGESTOR` and `DESCRIBE EMITTER` runtime
state, transient-error, reconnect-backoff, edge-metric, and emitter-metric surfaces. Every node
runs its own listener, so `DESCRIBE INGESTOR` reports the listener of the node that answers it,
with that node's transient error, reconnect backoff and `nervix_ingestor_oversized_payloads_total`.
`SHOW CREATE` renders canonical codec, client, ingestor, and emitter declarations. Normal ALTER
quiesce classification applies. Lifecycle transitions are info-level events; per-frame and
per-connection details, including why a connection closed, are debug or trace and do not include
payload values.

| Limit | Value |
| --- | --- |
| Ingested message | `max_message_size`, default 131,072 bytes |
| UDP datagram intake | 65,535 bytes, further limited by `max_message_size`; a datagram above it is dropped and counted |
| UDP payload emission | 65,507 bytes |
| Octet-counted emission | At most 9,999,999,999 payload bytes; the prefix adds at most 10 decimal digits and one space |
| Non-transparent TCP emission | A payload contains no LF; framing appends one LF |
| Concurrent TCP/TLS connections | `max_connections` on each node, which a TCP or TLS listener's client must write; one more is closed at once. Each holds at most `max_message_size` bytes, plus one octet count and its space, of what it has read but not yet queued |
| TCP/TLS intake queue | The node's `syslog-intake-queue-capacity` frames, shared by a listener's connections; a full queue holds the connections back |
| TLS handshake of an accepted connection | `connect_timeout_ms`, default 30 seconds |
| Accepted connection sending nothing | `idle_timeout_ms`; unbounded when omitted |
| Listener rebind after a socket failure | The ingestor's [retry cadence](ingestors.md#retry-cadence), the node's reconnect policy: 250 ms after the first failure, doubling up to 30 seconds by default |
| Opening an emitter's sender, name resolution and TLS included | `connect_timeout_ms`, default 30 seconds |
| Emitter frame write | `timeout_ms`; unbounded when omitted |
