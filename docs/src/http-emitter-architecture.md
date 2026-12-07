# HTTP Emitter Architecture

*Plexus, the Nervix graph definition language.*

An HTTP emitter turns each eligible relay record into one outbound request. Its method, target,
application headers, and optional codec body are evaluated for that record. Complete, valid final
`2xx` response headers are the external delivery boundary. The endpoint can still apply a request
whose response Nervix never receives, so delivery is not an exactly-once external effect.

This chapter follows the implemented HTTP path across the language, decision layer, emitter host,
and HTTP connector. The [Emitters manual](./emitters.md#http-request-configuration) owns the public
Plexus contract and field-level rules. The [Connector Crates And The Connector Contract](./connector-contract.md)
chapter owns the shared host and connector boundary; [Control Plane](./control-plane.md),
[Domain Clock](./domain-clock.md), [Resource Versions And Bindings](./resource-versions.md), and
[Shutdown And Recovery](./shutdown.md) remain authoritative for their respective lifecycle,
time, binding, and recovery rules. The [HTTP emitter acceptance map](https://github.com/nervix-io/nervix/blob/main/tests/http-emitter-acceptance-ledger.md#http-emitter-09-qualification)
maps the public contracts to executable evidence. [HTTP Emitter 09](https://app.clickup.com/t/86bc78nrz)
retains its qualification results.

## From Plexus to an active emitter

The language parses the `HTTP REQUEST EMITTER` head and, after `TO <client>`, its ordered `METHOD`,
`PATH`, `MODE ACK RETRY POLICY`, and body selection into semantic Models. The registry validates
the complete candidate against the same domain's `HTTP CLIENT`, codec, exact expression types, available scopes, sensitivity, source
branches, and error route. The decision layer lowers the validated model into a typed execution
plan. A running data-plane task receives that plan; it does not read a Model or reparse Plexus.
The server composes the HTTP connector with the emitter host. These conversions and their
installation boundary are described in [Execution Plans](./execution-plans.md).

The emitter has one request/response mode, with an explicit retry policy and exactly one body choice:

```plexus,ignore
CREATE HTTP REQUEST EMITTER <name>
  FROM <relay>
  TO <client>
    METHOD <string_expression>
    PATH <string_expression>
    MODE ACK RETRY POLICY BACKOFF <duration> MAX <duration>
    (ENCODE USING <codec> | WITHOUT BODY)
```

`METHOD` and `PATH` are structured expressions, not client settings. HTTP `MODE ACK` has no ACK
window or `ACK TIMEOUT`; `NO ACK`, parallel publication, and the optional emitter `BATCH` clause
are unavailable. The emitter still requires a route-local `FLUSH` policy. `COLLECT FOR` may gather
input records before execution, while `FLUSH` governs when prepared work is released. Neither
merges several records into one HTTP body. Polling declares its method in the ingestor statement;
the emitter always evaluates its own required method expression.

### A request with a codec body

Here `outgoing` and `event_body_codec` are already declared in the domain. The codec maps an
`event_body` schema with `event_id` and `payload` into one JSON object. The example uses an
operator-provisioned destination; an input with method `PATCH` and path
`/v1/events/42?notify=true` sends that method and target. Its tenant stays outside the body.

```plexus
CREATE HTTP CLIENT api CONFIG {
  'endpoint' = 'https://api.example.com',
  'timeout_ms' = 5000
};

CREATE HTTP REQUEST EMITTER deliver_event
  FROM outgoing
  ATTACHED
  TO api
    METHOD input.request_method
    PATH input.request_path
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING event_body_codec
  INHERIT event_id, payload
  INVOKE write_header('Content-Type', 'application/json'),
         write_header('X-Tenant', input.tenant),
         write_header('X-Body-Event', output.event_id),
         write_header('Idempotency-Key', input.event_id)
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB
  ON GENERAL ERROR LOG;
```

The client endpoint is an origin only: `http://` or `https://`, a host, optional port, and no
credentials, non-root path, query, or fragment. `PATH` supplies the origin-relative target and
query. The client requires a positive, schedulable `timeout_ms` for every attempt. Creating or
starting the emitter makes no destination probe and provisions nothing at the endpoint. See the
[complete public example](./emitters.md#http-request-configuration) for the schema, wire schema,
codec, and relay declarations.

### A request without a body

This alternative uses the same relay and client. `WITHOUT BODY` uses the source record for
`input`, `message`, and bare fields. There is no output schema, encoded input copy, or dummy body.
It allows route `WHERE` and header invocations, but not `INHERIT`, `SET`, or `VALUES`.

```plexus
CREATE HTTP REQUEST EMITTER delete_event
  FROM outgoing WHERE input.request_method = 'DELETE'
  TO api
    METHOD 'DELETE'
    PATH input.request_path
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    WITHOUT BODY
  INVOKE write_header('Idempotency-Key', input.event_id)
  FLUSH IMMEDIATE
  ON GENERAL ERROR LOG;
```

The receiver gets zero content octets. Whether the request declares that empty content depends on
its evaluated method. A bodyless `POST`, `PUT` or `PATCH`, in any ASCII case, carries
`Content-Length: 0`. RFC 9110 asks a client to send a length when its method defines a meaning
for request content, and an endpoint that requires one may refuse a request without it with `411`.
Any other bodyless method, such as this `DELETE`, carries no `Content-Length`. `GET` and `HEAD`, in
any ASCII case, require `WITHOUT BODY`, including when the method is computed at runtime. `CONNECT`
and `TRACE` are unavailable in any ASCII case. Other valid methods retain their evaluated spelling.

### Scopes, order, and sensitivity

Method, path, header-name, and header-value expressions must have exact, statically non-null
`STRING` type. There is no implicit cast or null omission. A codec route can read original
`input`, finalized `output`, the working `message` at its finalized-output stage, and declared
materialized state. A bodyless route has `input` and source-valued `message`, but no `output` or
`partial_output` schema. Bare fields follow `message`. Branch fields, relay-name qualifiers,
and source-envelope header reads are unavailable. A route may consume multiple source relays
with the same payload schema, keeping each relay and branch's collection separate.
Materialized dependencies and message-error targets must be compatible with every source's exact
parametrization.

For an admitted batch, the host resolves materialized dependencies and takes one domain execution
snapshot. Each eligible record then passes through this sequence:

1. Evaluate its source predicate.
2. Construct and finalize the codec record, when there is a codec.
3. Evaluate route `WHERE`. A filtered record evaluates no request field and sends nothing.
4. Evaluate and validate `METHOD`, then `PATH`.
5. Evaluate `write_header` invocations in written order.
6. Release the record on its declared `FLUSH` boundary.
7. Encode the finalized codec record, if present, and send the prepared request.

All these expressions use the batch's execution and materialized-state snapshots. Preparation or
encoding failure sends no part of that record's request. An external sensitive value, whether in
the method, target, header name or value, or codec body, requires explicit `leak_sensitive(...)`.
Headers read by an ingestor do not propagate through a relay unless copied into schema-backed
fields. [Expression Functions](./filter-map-functions.md) owns the public function contracts;
[Errors And Diagnostics](./errors-and-diagnostics.md) owns the safe failure representation.

### Origin, TLS, and resource versions

The connector uses the node's configured resolver, verifies HTTPS trust and hostname, and can
load a CA and a paired client certificate and key from the HTTP client's resource mount. A
client can, for example, bind already uploaded TLS files as follows:

```plexus
CREATE HTTP CLIENT secure_api
  MOUNT api_tls VERSION 3
  CONFIG {
    'endpoint' = 'https://api.example.com',
    'timeout_ms' = 5000,
    'tls_ca_file' = '{{ api_tls }}/ca.pem',
    'tls_cert_file' = '{{ api_tls }}/client.pem',
    'tls_key_file' = '{{ api_tls }}/client.key'
  };
```

`VERSION LATEST` is also accepted at creation, but resolves to a completed number when the
statement applies. The stored binding and runtime plan keep that number across restart and
relocation. Uploading a newer version does not move the client. A client-definition change or
resource rebind follows the normal configuration-entity domain pause; changing only the
emitter's client reference takes an entity pause. Validation checks the origin, timeout, and
certificate/key pairing before activation, without contacting the endpoint. The
[Resources](./resources.md#client-config-mounts) manual gives the upload and mount syntax; the
[resource-version chapter](./resource-versions.md#the-pinning-invariant) owns pinning and
rebind behavior.

## Request preparation and transport ownership

The emitter host owns intake from Arrow batches, per-source and per-branch collection, route
programs, the original source row reference, the captured materialized state, flush cadence,
prepared request retention, source membership, ACK leases, backpressure, retry scheduling,
metrics, and drain. It projects existing Arrow columns into the codec and request-field programs;
it does not create a row-map payload. The HTTP connector receives a typed, already prepared
request containing the validated method, normalized target, application headers, and either exact
codec bytes or no body. It owns HTTP connection and TLS handling, the declared proxy and its
tunnel, the redirects its client follows, transport-generated fields, response parsing,
`Retry-After` interpretation, and per-request outcomes. The redirect rule and the required
`timeout_ms` come from the client transport the HTTP connector's polling ingestor reads too, and
the declared proxy from the shared `HttpClientConfig`, so one `HTTP CLIENT` means the same
transport on both sides, as [HTTP client transport](./connector-contract.md#http-client-transport)
describes. Both directions also use `RustlsClientConfigProvider` for bundled Mozilla roots, native
roots, additive CA files and the paired client identity; a missing native CA bundle does not
prevent constructing either transport. It sees neither graph branches nor upstream ACKs. The [connector chapter's HTTP emitter boundary](./connector-contract.md#emitter-boundary)
defines the shared contract and host loop in detail.

One HTTP request is prepared for each eligible source record, even when `COLLECT FOR` or `FLUSH`
groups records. The host stores the request as a prepared payload with one source member, along
with the original record and admitted state snapshot. The method, target, headers, and encoded
bytes are frozen for local retries. Nondeterministic expressions and codecs do not run again.
Retained encoded bodies count toward node memory pressure; `FLUSH MAX BATCH SIZE` measures
logical Arrow bytes and is not an encoded HTTP body limit.

The host hands the connector one prepared request at a time and resolves its record from the
response before it hands over the next, so at most one request awaits final response headers per
active emitter execution across its served relays and branches. Requests released by one flush
preserve their publication order, and unresolved work stays ahead of later work. There is no total
order across independent executions, relays, or branches, nor an ordering promise for effects an
endpoint applies after a connection is lost. Each request uses a fresh connection, over
which hyper speaks HTTP/2 when the endpoint's TLS negotiates it and HTTP/1.1 otherwise, closed after
final headers, so an unread response body cannot become the next response. hyper's HTTP/2 client
runs the connection itself, the request's body and the wait for its response as tasks of their
own; each ends when the exchange that started it ends, by its final head, its failure or its
timeout, so an endpoint that keeps a stream open, or never grants the window the rest of a body
needs, holds no connection beyond its exchange. The client's physical `timeout_ms` covers DNS, connect, the declared proxy's TLS and
tunnel, TLS, send, interim heads, and the complete final head, of the request and of every redirect
its client follows within one attempt; queue time and backoff do not consume the next attempt's
timeout.

One operation budget divides each request's share of the attempt's `timeout_ms`: what is left of
it when the request starts, which for the attempt's first request is all of it. Its steps run in
this order:

1. The connector resolves the endpoint's host, or the declared proxy's host, through the node
   resolver. The lookup takes at most half of what the request has, whatever the name servers do,
   so a lookup that answers leaves at least half of it for the steps after it.
2. It dials the resolved addresses one at a time, in resolution order. An address receives what is
   left of the budget when its attempt starts, divided equally among the addresses not yet tried,
   itself included. An address that refuses at once leaves its unused share to the addresses after
   it, and one whose handshake never completes ends its attempt with its own share, leaving theirs.
3. Once an address accepts, TLS to an `https` proxy, the proxy's `CONNECT` tunnel to an `https`
   endpoint, TLS for an `https` endpoint, the request send, interim heads, and the complete final
   head share what remains of the budget.
4. When the final head is a redirect the client follows, as
   [HTTP client transport](./emitters.md#http-client-transport) describes, the same prepared
   request is sent again to its `Location` on the client's origin, with a new budget started from
   what is left of the attempt.

A step that runs out of its time fails the attempt as an infrastructure failure. The request stays
pending, and `DESCRIBE EMITTER` names the step that ran out:

| Step that ran out | Transient error |
| --- | --- |
| The lookup's half | `HTTP DNS resolution failed: resolving '<host>' failed: no answer arrived in time` |
| The share of the last address tried | `HTTP connection failed: no connection was accepted within the address's share of timeout_ms` |
| What remained after an address accepted | `HTTP request timed out before complete final response headers` |

When no address accepts a connection, the failure of the last address tried describes the attempt.
A failure to reach the declared proxy is described beneath `HTTP proxy could not be reached`, and a
tunnel the proxy refuses as `HTTP proxy refused the tunnel with status <status>`; neither names the
proxy's credentials. [Name Resolution](./name-resolution.md#dialling-the-answers) owns the
resolver, its lookup bounds, and the dialling order this connector shares with the other callers
that dial for themselves.

Through a declared proxy, a request to an `http` endpoint names its absolute URL on its request
line and carries the proxy's `Proxy-Authorization` when the proxy URL has user information, and a
request to an `https` endpoint travels inside a `CONNECT` tunnel that carries those credentials to
the proxy alone, so the endpoint never receives them.

Over HTTP/1.1 the request carries `Host` and `Connection: close`; over HTTP/2 hyper sends the
authority as `:authority` instead. A request declares the length of a present body, or `0` for a
bodyless `POST`, `PUT` or `PATCH`; any other bodyless request carries no `Content-Length`. It adds `Accept: */*` only if the application did not write `Accept`. It adds
no `Accept-Encoding` or `Content-Type`. It does not store response cookies, issue a second request
for an authentication challenge, follow a redirect its client does not opt into, or retry
independently of the host. The codec's
bytes are the entire body: there is no added wrapper, newline, form encoding, or compression.
Writing `Content-Encoding` describes bytes the codec already produced and does not transform them.

### Validation and supported bounds

The registry rejects statically known invalid literals when the graph is validated. Dynamic
values undergo the same checks per record before publication. A later `write_header` call replaces
an earlier value for the same case-insensitive name, but an invalid or reserved earlier write
still rejects the record. An empty header value is sent as empty, and a nonempty value cannot have
leading or trailing space or horizontal tab. UTF-8 non-ASCII values are allowed. Header values
cannot contain CR, LF, NUL, DEL, or other disallowed ASCII controls.

| Boundary | Supported limit or rule | Failure |
| --- | --- | --- |
| Method | Nonempty ASCII HTTP token, at most 64 bytes; `CONNECT` and `TRACE` excluded; `GET` and `HEAD` bodyless only | Literal: candidate rejected; dynamic: message error before send |
| Target | Origin-relative, exactly one leading `/`; normalized path and query at most 8 KiB encoded | Literal: candidate rejected; dynamic: message error before send |
| Application headers | At most 128 after replacement and 32 KiB of UTF-8 name and value bytes in total; each invocation also has the 32 KiB bound | Invalid literal: candidate rejected; dynamic violation: message error before send |
| Response headers | What hyper reads: over HTTP/1.1 at most 100 fields and a 417,792-byte head in **each** interim or final block, and over HTTP/2 a header list under 16,384 bytes as HTTP/2 counts it, 32 bytes for each field beside its name and value; a status above `599` | Attempt remains unresolved and retries |
| Attempt | One request awaiting final headers per execution; positive, schedulable client `timeout_ms`, of which the lookup takes at most half | Attempt failure retains work; timeout is physical |
| Body | No extra HTTP-specific fixed encoded-body size bound | Encoded bytes remain under node memory pressure until resolved; endpoint `413` rejects the record |

The target is parsed relative to the client's origin and cannot change its scheme, host, or port.
Absolute URLs, `//` authority targets, fragments, backslashes, whitespace, controls, `*`, malformed
percent escapes, and targets normalized to a leading `//` fail before sending. URL normalization
percent-encodes non-ASCII text and removes dot segments, while preserving `%2F`, repeated query
keys, their order, a literal `+`, and an empty query after a trailing `?`. For example,
`/v1/a/../events?tag=a&tag=b&q=a+b` becomes `/v1/events?tag=a&tag=b&q=a+b`.
The [HTTP specification's target table](https://github.com/nervix-io/nervix/blob/main/docs/specifications/http-emitter.md#path-and-query)
shows the boundary cases.

The transport owns `Host`, HTTP/2 pseudoheaders, `Content-Length`, `Transfer-Encoding`,
`Connection`, `Keep-Alive`, `Proxy-Connection`, `TE`, `Trailer`, `Upgrade`, and `Expect`.
`write_header` cannot set them. `Authorization`, `Content-Type`, `Content-Encoding`, `Accept`,
`Cookie`, and application headers are writable. Headers are compared without ASCII case; their
wire casing and order are not guaranteed.

## Outcomes, retry, and acknowledgements

The connector classifies a complete valid final head. Interim heads never acknowledge a record.
Response bodies and trailers do not enter graph data or decide delivery, and the connector does
not wait for or buffer a whole response body. Invalid final framing fails the attempt even if
the status line is `200`.

| Final response or exchange | Result |
| --- | --- |
| `200`–`299`, including `202` and `204` | Deliver exactly this source record when final headers are complete. `202` does not promise later endpoint processing. |
| `408`, `425`, `429`, or `500`–`599` | Retain the request and all later work; retry after the host's wait. |
| `401`, `403`, or `407` | Retain and retry, reporting an authentication or authorization infrastructure cause. |
| Other `300`–`499`, or `101` | Reject only that record through the emitter's error arms, then continue once they resolved it. A redirect the client does not follow is such a status, and its `Location` receives no request; `304` and `409` are not delivery. |
| DNS, connection, TLS, send, timeout, malformed response, oversized head, or loss before complete final headers | Retain and retry as an infrastructure failure. |

A delivered record leaves the pending set and is never included in a later local retry. A
definitively rejected record follows the emitter's error arms and likewise leaves the
pending set. Only unresolved prepared requests are sent again. A transient failure holds the
current request and later records behind it, across the execution's relays and branches. The HTTP
connector keeps its client after a failed publish, allowing the host to retain the reported
failure while the next attempt is in flight.

The first physical backoff is `BACKOFF`, doubles on repeated failures up to `MAX`, and resets
after a flush completes. There is no attempt cap. On a retryable final status, exactly one valid
`Retry-After` can extend the next wait, read through the connector contract's one reading:
ASCII whole seconds, or an IMF-fixdate, RFC 850, or asctime HTTP date compared with actual UTC
when received. A past date contributes nothing. The host waits for the larger of this delay and
its backoff, up to `MAX` and no further.
Missing, repeated, malformed, or unrepresentable values (including a delay ending after the
supported year 2262 timestamp range) add no delay, and an interim head or a
terminal response cannot change this classification. The connector's
[physical-time boundary](./connector-contract.md) and [Domain Clock](./domain-clock.md) distinguish
actual UTC and monotonic waits from domain time. `TIME RATE` scales `COLLECT FOR` and `FLUSH EACH`
and the expression snapshot; it never scales HTTP timeouts, backoff, or `Retry-After`.
`FLUSH IMMEDIATE` uses the existing physical minimum batching window.

`ATTACHED` keeps each unresolved record's upstream ACK lease until HTTP delivery or its error arms
resolve it. `DETACHED` acknowledges the ingestor at relay fan-out, but still confirms
HTTP responses, retries unresolved requests, applies backpressure, and routes terminal errors.
Ingestor recovery depends on that ingestor's own acknowledged-delivery contract. A lost final response
may mean the endpoint already applied the request; retrying it can duplicate the external effect.
Nervix supplies no idempotency key. The application can send a stable event identifier, as the
`Idempotency-Key` invocation above does, and arrange endpoint-side deduplication. A generated
value is stable during a *local* retry because preparation is retained; ingestor replay after a
restart may evaluate it again. [ACK Semantics And Effective Delivery](./emitters.md#ack-semantics-and-effective-delivery)
defines the wider ingestor/emitter combinations.

## Errors and inspection

A request-field error rejects its record at the first failed field. Failed expressions retain
class `evaluation`; invalid method, target, or header values use `validation`. Method and path
errors use operation `publish` and name `method` or `path`. A header failure uses `invoke` and its
zero-based invocation index. Codec failures use `encode`. A terminal response uses class
`refused`, operation `publish`, and its numeric status. These errors identify the emitter and
safe operation or field without quoting the evaluated method, target, header value, credential,
request body, or response body. An error arm sees the original eligible input and the captured
materialized-state snapshot; a codec route also offers the attempted record as an
all-optional `partial_output`. The error stays in its source branch. A bodyless route has no
`partial_output`. [Errors And Diagnostics](./errors-and-diagnostics.md#runtime-message-errors)
owns the typed propagation and public redaction contract.

`SHOW CREATE EMITTER` and formatting preserve the request expressions, ordered header
invocations, body selection, and retry/flush policies. `DESCRIBE EMITTER` shows the client,
configured method and path, `body: codec` or `body: without body`, `batch: none`, publishing mode,
flush policy, and transient error. The failure stays visible while a request remains pending,
including during its retry attempt, and clears when it is delivered. It carries a status or safe
transport cause and the retry wait, never request values. Normal retryable failures remain pending
regardless of `ON GENERAL ERROR`; that policy cannot turn them into delivery success.

The emitter's `messages_total` sent count increases once per delivered source record, not per
attempt or terminal rejection. Its `bytes_total` sent count uses the ordinary logical Arrow
payload accounting for a codec record. A bodyless delivery adds zero output payload bytes.
Method, target, headers, and response bytes are not payload bytes or metric-label values. See
[HTTP inspection and metrics](./emitters.md#http-inspection-and-metrics) for the public rendering.

## Replacement, drain, and recovery

Changing the emitter's method, path, client reference, body selection, or retry mode takes an
`ENTITY_PAUSE`; a `FLUSH`-only change is `DYNAMIC`. Changing source membership or a client
definition has its existing `DOMAIN_PAUSE` contract. `ALTER HTTP REQUEST EMITTER ... SET TO` restates the
complete method, path, mode, and body selection. `SET METHOD` and `SET PATH` change one request
field, and `SET CLIENT`, `SET MODE`, and `SET ENCODE USING` retain their current meanings.
`DROP ENCODE` cannot select no body; use `SET TO ... WITHOUT BODY`.
The whole retained construction and error scope must validate against that selection. For
example, an emitter with `INHERIT` cannot switch to `WITHOUT BODY` while retaining that clause.
The construction and header invocations change in place with `SET INHERIT`, `DROP INHERIT`,
`ADD SET`, `DROP SET`, `ADD INVOKE`, `DROP INVOKE`, `SET WHERE` and `DROP WHERE`, under the same
validation and `ENTITY_PAUSE`. A bad candidate or refused commit leaves the active emitter in place.

For example, this replacement changes the first emitter's method and path without replacing its
codec construction or header invocations:

```plexus
ALTER HTTP REQUEST EMITTER deliver_event
  SET TO api
    METHOD 'POST'
    PATH '/v1/events'
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING event_body_codec;

SHOW CREATE EMITTER deliver_event;
DESCRIBE EMITTER deliver_event;
```

The retained `INHERIT` still initializes the codec body. A transition to `WITHOUT BODY` also
removes `INHERIT`, which one `ALTER` writes as `SET TO ... WITHOUT BODY, DROP INHERIT`: the
candidate is validated once every operation has applied. For a destination that cannot drain, the supported operational path
is `STOP;`, change the emitter while the domain is stopped, then `START;`, after deciding how the
ingestor will replay unresolved work.

An entity pause gates intake and drains already admitted requests under their original client,
resource binding, destination, and prepared bytes. A failed drain leaves the mutation unapplied;
it does not move pending requests to a new endpoint. `DESCRIBE TRANSACTION` reports the required
scope and actual engagement under [Transaction Quiescence And Impact Inspection](./transaction-quiescence.md).
When a destination cannot be repaired in place, an operator can stop the domain, alter the
stopped emitter, and start the domain again. The stop lets a request already on the wire run to its
outcome and does not wait for records held for a retry: it cuts them and its answer counts them,
without the records whose successful response arrived. That path discards volatile prepared attempts
and relies on the ingestor's replay contract; it can repeat an effect the destination already
applied.
The [Control Plane](./control-plane.md) chapter owns mutation and drain decisions.

Graceful node shutdown stops intake, force-flushes buffered HTTP work, and waits for eligible
requests only within the existing physical drain deadline. Expiry or forced ending cancels an
in-flight request without marking it delivered; the requests answered before it stay resolved.
Prepared method, target, headers, body, retry position, and ACK state are volatile. An attached
acknowledged ingestor can redeliver after restart; an unacknowledged ingestor cannot recover a record
it has lost. The
[Shutdown And Recovery](./shutdown.md) chapter owns stop phases, the former-owner fence, and the
ingestor recovery boundary; this chapter adds no alternate shutdown protocol.

## Qualification and practical limits

The [completed 14-criterion matrix](https://github.com/nervix-io/nervix/blob/main/tests/http-emitter-acceptance-ledger.md#the-completed-matrix)
names each public scenario and its receiver assertions. The HTTP feature outlines cover one-node
and three-node clusters. Each row below identifies its primary public evidence; the map gives
the scenario names and receiver controls, while the owning task records run counts and results.

| Criterion | Primary evidence | Contract exercised |
| --- | --- | --- |
| 1. Constant and computed requests | `http_emitter.feature` | Two records send distinct methods, targets, headers and exact codec bytes; a constant request and an encoding rejection are observed. |
| 2. Absent body and method rule | `http_emitter.feature` | Bodyless `DELETE`, `GET` and `HEAD` send zero content; literal and computed GET/HEAD with a codec are refused. |
| 3. Scopes and filtering | `http_emitter.feature` | `input` and finalized `output` produce different captured values; a filtered record evaluates no failing request field. |
| 4. Configuration and sensitivity | `http_emitter.feature` | 22 invalid statements are refused; an explicitly leaked method, path, header and body reach the receiver. |
| 5. Header replacement and bounds | `http_emitter.feature` | Case-insensitive replacement, empty and UTF-8 values succeed; 22 invalid, reserved or oversized writes reject without sending. |
| 6. Target normalization and bounds | `http_emitter.feature` | The specified path table, non-ASCII query and repeated keys match; ten unsafe or oversized targets reject before send. |
| 7. Response-head success | `http_emitter_responses.feature` | `200`, `202` and `204` deliver; stalled and 32 MiB bodies are abandoned; malformed or excessive interim and final heads retry. |
| 8. Stable retry membership | `http_emitter_retries.feature`, `http_emitter.feature` | The delivered first record is not resent; the failed second request repeats byte for byte, including a generated header and body. |
| 9. Infrastructure retry and timing | `http_emitter_responses.feature`, `http_emitter_transport.feature`, `http_emitter_retries.feature`, `http_emitter_inspection.feature` | Every retryable status and connection cause remains inspectable while pending; measured physical backoff and `Retry-After` survive domain acceleration. |
| 10. Terminal rejection | `http_emitter_responses.feature`, `http_emitter_retries.feature`, `http_client_transport.feature` | `101`, redirects a client without `follow_redirects` receives, `400`, `404`, `409` and `413` route safe status errors with original input, state and branch; `Location` receives no request. With `follow_redirects`, a same-origin redirect repeats the request byte for byte, while a `Location` on another origin, a `303` to a `POST` and the eleventh redirect are rejected. |
| 11. TLS and mTLS | `http_emitter_transport.feature`, `http_client_transport.feature` | Mounted client identity succeeds; untrusted, wrong-host and missing-certificate handshakes acknowledge nothing; a declared proxy forwards plain requests and tunnels HTTPS with its credentials to a host only it resolves, and proxy environment variables carry nothing; an endpoint whose TLS offers HTTP/2 receives the request over HTTP/2, directly and inside the proxy's tunnel. |
| 12. Relay and branch isolation | `http_emitter.feature`, `http_emitter_transport.feature` | Two relays and two branches retain their own request values and error branches behind collection. |
| 13. Inspection and replacement | `http_emitter_lifecycle.feature`, `http_emitter.feature`, `tools/plexus_format.feature` | Both body modes round-trip; failed ALTER and COMMIT preserve the active emitter; admitted requests drain to their original destination. |
| 14. Drain and replay | `http_emitter_lifecycle.feature`, `http_emitter_retries.feature` | Graceful shutdown force-flushes; forced ending leaves a Kafka offset for replay; a lost response permits the same effect twice. |

The receiver assertions require at most one request awaiting a final head for one emitter serving
two relays and two branches; a fixture regression distinguishes two concurrent clients. The
response-body scenarios require the next record to proceed while a response body stalls or holds
32 MiB, and cancellation scenarios check abandoned connections after timeout, stop, and forced
drain. Shuttle checks cover cancelled attempts and unresolved membership. Attached-ingestor scenarios
require Kafka offsets to remain uncommitted while a request is pending. The emitter publishes no
per-emitter memory figure, so these checks establish no fixed per-emitter memory ceiling; retained
encoded bodies are governed by node memory pressure.

[HTTP Emitter 09](https://app.clickup.com/t/86bc78nrz) retains the tested revisions, exact commands,
scenario counts, affected-suite results, focused unit and Shuttle results, documentation checks
and saturated-cluster observations. Those results qualify their recorded revision and workload.

Two outlines qualify the attempt budget and bodyless framing described above, each on one-node
and three-node clusters:

- `@http_emitter_bodyless_length` in `http_emitter.feature` sends a bodyless `POST`, `PUT`,
  `PATCH` and `DELETE` to a receiver that answers `411` to a `POST`, `PUT` or `PATCH` declaring
  no length. The first three arrive with `Content-Length: 0`, and the `DELETE` arrives without
  the header.
- `@http_emitter_address_share` in `http_emitter_transport.feature` resolves the endpoint's name
  to an address whose handshake never completes, followed by the receiver's address. The request
  reaches the receiver, and `DESCRIBE EMITTER` then shows no transient error.

Paused-clock unit tests of the HTTP emitter end a silent name server's lookup after its half of
`timeout_ms` and before the whole of it, and end the attempt of an only address that never
connects with its share; each checks the transient error listed above. A third unit test delivers
the request through the second address within one attempt when the first never connects. The
`http-emitter-requests` Bolero property checks that the request the emitter hands hyper carries
every prepared field, names its target as its route requires and declares the length the transport
rules above require, and that the tunnel request names its target's authority. Owner tests deliver
over HTTP/2 to an endpoint whose TLS offers it, end an HTTP/2 connection with its exchange even
while an endpoint that stopped reading holds its writes, send a request byte for byte through hyper,
repeat it at a followed redirect, forward it through a proxy with its credentials, and keep it
pending when a proxy refuses its tunnel or cannot be reached.
