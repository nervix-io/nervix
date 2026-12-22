# HTTP Emitter Architecture

*Plexus, the Nervix graph definition language.*

An HTTP emitter turns each eligible relay record into one outbound request. The statement fixes the
request head, its method, target and application headers, and the record supplies only the optional
codec body. The statement's `ON RESPONSE` arms also say what each answer means, so Nervix keeps no
status table of its own. The external delivery boundary is an answer the arms call `OK`: its
complete, valid final headers, or its whole body where the arm that decides tests the body. The
endpoint can still apply a request whose response Nervix never receives, so delivery is not an
exactly-once external effect.

This chapter follows the implemented HTTP path across the language, decision layer, emitter host,
and HTTP connector. The [Emitters manual](./emitters.md#http-request-configuration) owns the public
Plexus contract and field-level rules, among them
[what each answer means](./emitters.md#http-response-arms) and
[how an arm tests a body](./emitters.md#http-response-bodies). The
[Connector Crates And The Connector Contract](./connector-contract.md)
chapter owns the shared host and connector boundary; [Control Plane](./control-plane.md),
[Domain Clock](./domain-clock.md), [Resource Versions And Bindings](./resource-versions.md), and
[Shutdown And Recovery](./shutdown.md) remain authoritative for their respective lifecycle,
time, binding, and recovery rules. The [HTTP emitter acceptance map](https://github.com/nervix-io/nervix/blob/main/tests/http-emitter-acceptance-ledger.md#http-emitter-09-qualification)
maps the public contracts to executable evidence. [HTTP Emitter 09](https://app.clickup.com/t/86bc78nrz)
retains its qualification results.

## From Plexus to an active emitter

The language parses the `HTTP REQUEST EMITTER` head and, after `TO <client>`, its ordered `METHOD`,
`PATH`, optional `HEADERS`, response rules, `MODE ACK RETRY POLICY`, and body selection into
semantic Models. The response rules are the `ON RESPONSE` arms, preceded by `RESPONSE FORMAT` and
`MAX RESPONSE SIZE` exactly when an arm tests the body. The registry validates the complete
candidate against the same domain's `HTTP CLIENT`, codec, request head, response rules and the JAQ
programs they carry, sensitivity, source parametrizations, and error route. The decision layer
lowers the validated model into a typed execution plan, whose HTTP part carries the method, the
target normalized on the client's origin, the declared headers and the response rules. A running
data-plane task receives that plan; it does not read a Model or reparse Plexus. The server composes
the HTTP connector with the emitter host. These conversions and their installation boundary are
described in [Execution Plans](./execution-plans.md).

The HTTP crate is an engine in this path. Its `HTTP REQUEST` emitter sends the prepared request and
judges the answer by the statement's arms; its sibling `HTTP REQUEST` ingestor polls through a
Reqwest client and judges its answers by its own statement's arms the same way. Both use the
crate's declared-header and client-transport rules. The server owns the `HTTP ENDPOINT`
ingestor separately, because accepting an inbound request is host intake. Neither HTTP connector
entity chooses graph routes, schedules a retry, or holds an upstream acknowledgement. Those are
host duties, as the [shared connector contract](./connector-contract.md#ownership-and-dependency-direction)
specifies.

The emitter has one request/response mode, with an explicit retry policy and exactly one body choice:

```plexus,ignore
CREATE HTTP REQUEST EMITTER <name>
  FROM <relay>
  TO <client>
    METHOD '<method>'
    PATH '<path>'
    [HEADERS { '<name>' = '<value>' | CLIENT SECRET '<key>', ... }]
    [RESPONSE FORMAT <format> MAX RESPONSE SIZE <bytes>]
    ON RESPONSE <status>[, <status>, ...] [WHERE JAQ '<matcher>'] <outcome> [CODE JAQ '<program>']
    ...
    ON RESPONSE ANY <outcome>
    MODE ACK RETRY POLICY BACKOFF <duration> MAX <duration> [GIVE UP AFTER <duration>]
    (ENCODE USING <codec> | WITHOUT BODY)
```

`METHOD` and `PATH` are string literals and `HEADERS` declares literals or client secrets: the
request head is part of the statement, not a client setting and not a value of the record. The
response rules are part of the statement too, and
[Outcomes, retry, and acknowledgements](#outcomes-retry-and-acknowledgements) follows them. HTTP
`MODE ACK` has no ACK window or `ACK TIMEOUT`; `NO ACK`, parallel publication, and the optional
emitter `BATCH` clause are unavailable. The emitter still requires a route-local `FLUSH` policy.
`COLLECT FOR` may gather input records before execution, while `FLUSH` governs when prepared work
is released. Neither merges several records into one HTTP body. Polling declares its own method in
the ingestor statement.

### A request with a codec body

Here `outgoing` and `event_body_codec` are already declared in the domain. The codec maps an
`event_body` schema with `event_id` and `payload` into one JSON object, and every record is sent as
`POST /v1/events?source=nervix` with the two declared headers. Its tenant stays outside the body.

```plexus
CREATE HTTP CLIENT api CONFIG {
  'endpoint' = 'https://api.example.com',
  'timeout_ms' = 5000,
  'secret.api_token' = 'Bearer example-token'
};

CREATE HTTP REQUEST EMITTER deliver_event
  FROM outgoing
  ATTACHED
  TO api
    METHOD 'POST'
    PATH '/v1/events?source=nervix'
    HEADERS {
      'content-type' = 'application/json',
      'authorization' = CLIENT SECRET 'secret.api_token'
    }
    ON RESPONSE 2xx OK
    ON RESPONSE 401, 403, 407 MISCONFIGURED
    ON RESPONSE 408, 425, 429, 5xx RETRY
    ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
    ON RESPONSE ANY REFUSED
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING event_body_codec
  INHERIT event_id, payload
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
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
It allows route `WHERE`, but not `INHERIT`, `SET`, or `VALUES`.

```plexus
CREATE HTTP REQUEST EMITTER close_north_sessions
  FROM outgoing WHERE input.tenant = 'north'
  TO api
    METHOD 'DELETE'
    PATH '/v1/tenants/north/sessions'
    HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' }
    ON RESPONSE 2xx OK
    ON RESPONSE 401, 403, 407 MISCONFIGURED
    ON RESPONSE 408, 425, 429, 5xx RETRY
    ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
    ON RESPONSE ANY REFUSED
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    WITHOUT BODY
  FLUSH IMMEDIATE;
```

The receiver gets zero content octets. Whether the request declares that empty content depends on
its method. A bodyless `POST`, `PUT` or `PATCH`, in any ASCII case, carries `Content-Length: 0`.
RFC 9110 asks a client to send a length when its method defines a meaning for request content, and
an endpoint that requires one may refuse a request without it with `411`. Any other bodyless
method, such as this `DELETE`, carries no `Content-Length`. `GET` and `HEAD`, in any ASCII case,
require `WITHOUT BODY`. `CONNECT` and `TRACE` are unavailable in any ASCII case. Other valid
methods retain their written spelling.

### A request whose answer is judged by its body

Some services answer `200` to every request and say in the body whether it worked. This
alternative, again with the same relay, client and codec, tests such a body:

```plexus
CREATE HTTP REQUEST EMITTER deliver_event_checked
  FROM outgoing
  TO api
    METHOD 'POST'
    PATH '/v1/events'
    HEADERS {
      'content-type' = 'application/json',
      'authorization' = CLIENT SECRET 'secret.api_token'
    }
    RESPONSE FORMAT JSON
    MAX RESPONSE SIZE 64KiB
    ON RESPONSE 502, 503 RETRY
    ON RESPONSE 200 WHERE JAQ '.ok == false and .error == "ratelimited"' RETRY
    ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
    ON RESPONSE 2xx OK
    ON RESPONSE ANY REFUSED
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s GIVE UP AFTER 10m
    ENCODE USING event_body_codec
  INHERIT event_id, payload
  FLUSH IMMEDIATE;
```

The first arm that names `200` tests the body, so a `200` makes the connector read the whole body,
at most 64 KiB, before any arm decides. A body `{"ok": false, "error": "ratelimited"}` keeps the
record for a retry, `{"ok": false, "error": "unknown_event_type"}` refuses it with
`unknown_event_type` as `error.external_code`, and `{"ok": true}` falls through to
`ON RESPONSE 2xx OK`. A `204` or a `503` is decided by its status alone, because the first arm that
names it has no condition, and the connector reads none of its body.

### Scopes, order, and sensitivity

A codec route can read original `input`, finalized `output`, the working `message` at its
finalized-output stage, and declared materialized state. A bodyless route has `input` and
source-valued `message`, but no `output` or `partial_output` schema. Bare fields follow `message`.
A route may consume multiple source relays with the same payload schema, keeping each relay and
branch's collection separate. Materialized dependencies and message-error targets must be
compatible with every source's exact parametrization. The request head reads no record, and the
response arms read only the answer: its status and, where an arm tests it, its body.

For an admitted batch, the host resolves materialized dependencies and takes one domain execution
snapshot. Each eligible record then passes through this sequence:

1. Evaluate its source predicate.
2. Construct and finalize the codec record, when there is a codec.
3. Evaluate route `WHERE`. A filtered record sends nothing.
4. Release the record on its declared `FLUSH` boundary.
5. Encode the finalized codec record, if present, and send it with the emitter's request head.

All these expressions use the batch's execution and materialized-state snapshots. An encoding
failure sends no part of that record's request. An external sensitive value in the codec body
requires explicit `leak_sensitive(...)`; the request head is part of the statement, and a
credential in it belongs in a client secret. Headers read by an ingestor do not propagate through
a relay unless copied into schema-backed fields.
[Expression Functions](./filter-map-functions.md) owns the public function contracts;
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
metrics, and drain. It projects existing Arrow columns into the codec; it does not create a
row-map payload. The HTTP connector receives the request head once, in the typed plan the
composition root converts when it opens: the validated method, the normalized target, the declared
headers, and the cluster's header limits at that moment. When it opens, it renders each client
secret from its client's resolved configuration, marks that field sensitive so that no rendering of
a request prints it, and holds the fields to those limits. For each request the host hands it the
host-assigned request identity and admission time with the exact codec bytes or no body. It owns
HTTP connection and TLS handling, the declared proxy and its tunnel, the redirects its client
follows, transport-generated fields, response parsing, the statement's `ON RESPONSE` arms, whose
JAQ programs it compiles once when it opens, the body reads those arms need, `Retry-After`
interpretation, and per-request outcomes. The redirect rule and the required
`timeout_ms` come from the client transport the HTTP connector's polling ingestor reads too, and
the declared proxy from the shared `HttpClientConfig`, so one `HTTP CLIENT` means the same
transport on both sides, as [HTTP client transport](./connector-contract.md#http-client-transport)
describes. Both directions also use `RustlsClientConfigProvider` for bundled Mozilla roots, native
roots, additive CA files and the paired client identity; a missing native CA bundle does not
prevent constructing either transport. It sees neither graph branches nor upstream ACKs. The [connector chapter's HTTP request emitter](./connector-contract.md#the-http-request-emitter)
defines the shared contract and host loop in detail.

One HTTP request is prepared for each eligible source record, even when `COLLECT FOR` or `FLUSH`
groups records. The host stores the request body as a prepared payload with one source member,
along with the original record and admitted state snapshot. The encoded bytes are frozen for local
retries, the codec does not run again, and every attempt sends the head the connector opened with.
Retained encoded bodies count toward node memory pressure; `FLUSH MAX BATCH SIZE` measures
logical Arrow bytes and is not an encoded HTTP body limit.

The host hands the connector one prepared request at a time and resolves its record from the
response before it hands over the next, so at most one request awaits final response headers per
active emitter execution across its served relays and branches. Requests released by one flush
preserve their publication order, and unresolved work stays ahead of later work. There is no total
order across independent executions, relays, or branches, nor an ordering promise for effects an
endpoint applies after a connection is lost. Each request uses a fresh connection, over
which hyper speaks HTTP/2 when the endpoint's TLS negotiates it and HTTP/1.1 otherwise, closed after
final headers, or after the whole body where an arm tests it, so an unread response body cannot
become the next response. hyper's HTTP/2 client
runs the connection itself, the request's body and the wait for its response as tasks of their
own; each ends when the exchange that started it ends, by its final head, or its whole body where
an arm tests it, by its failure or by its timeout, so an endpoint that keeps a stream open, or
never grants the window the rest of a body
needs, holds no connection beyond its exchange. The client's physical `timeout_ms` covers DNS, connect, the declared proxy's TLS and
tunnel, TLS, send, interim heads, the complete final head, and the whole body of an answer the arms
test, of the request and of every redirect its client follows within one attempt; queue time and
backoff do not consume the next attempt's timeout. A redirect the client follows is followed
whatever the arms say of its status, and none of its body is read.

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
   head share what remains of the budget. So does the body of an answer the arms test, and when the
   client sets `idle_timeout_ms`, each next part of that body must also arrive within it.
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
| What remained while the body of an answer the arms test was read | `HTTP request timed out before its complete response body` |
| The client's `idle_timeout_ms` between two parts of that body | `HTTP response body could not be read: waiting for the next bytes of the response body did not finish within idle_timeout_ms <bound>` |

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
bodyless `POST`, `PUT` or `PATCH`; any other bodyless request carries no `Content-Length`. It adds `Accept: */*` only if the statement declares no `Accept`. It adds
no `Accept-Encoding` or `Content-Type`. It does not store response cookies, issue a second request
for an authentication challenge, follow a redirect its client does not opt into, or retry
independently of the host. The codec's
bytes are the entire body: there is no added wrapper, newline, form encoding, or compression.
Declaring `Content-Encoding` describes bytes the codec already produced and does not transform
them.

### Validation and supported bounds

The registry checks the whole request head and the response rules when the graph is validated, so
no record carries an invalid method, target or header and no answer meets an arm that cannot judge
it. An empty header value is sent as empty, and a nonempty value
cannot have leading or trailing space or horizontal tab. UTF-8 non-ASCII values are allowed. Header
values cannot contain CR, LF, NUL, DEL, or other disallowed ASCII controls. A client secret whose
value keeps a `{{ … }}` template is checked where the connector opens, once it is rendered.

| Boundary | Supported limit or rule | Failure |
| --- | --- | --- |
| Method | Nonempty ASCII HTTP token, at most 64 bytes; `CONNECT` and `TRACE` excluded; `GET` and `HEAD` bodyless only | Candidate refused at `CREATE` and `ALTER` |
| Target | Origin-relative, exactly one leading `/`; normalized path and query at most 8 KiB encoded | Candidate refused at `CREATE` and `ALTER` |
| Application headers | No name twice and none the transport owns; at most `CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS` fields, 128 by default, and `CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES` of UTF-8 name and value bytes, 32 KiB by default, in total and for each field | Candidate refused at `CREATE` and `ALTER`, and a lower cap at `ALTER CLUSTER SET`; a rendered secret that cannot be a header, or fields beyond the caps when the connector opens, refuse the emitter's configuration |
| Response arms | Each status `100` to `599`, or a whole hundred `1xx` to `5xx`; no status that an earlier arm without a condition, or an earlier pattern of the same arm, already names; `ON RESPONSE ANY` last and without a condition; `RESPONSE FORMAT` exactly when an arm has `WHERE JAQ`, followed by `MAX RESPONSE SIZE`; `CODE JAQ` only on an arm with a condition whose outcome is not `OK`; every program compiles | Candidate refused at `CREATE` and `ALTER`, naming the arm |
| Response headers | What hyper reads: over HTTP/1.1 at most 100 fields and a 417,792-byte head in **each** interim or final block, and over HTTP/2 a header list under 16,384 bytes as HTTP/2 counts it, 32 bytes for each field beside its name and value; a status above `599` | Attempt remains unresolved and retries |
| Response body an arm tests | At most `MAX RESPONSE SIZE`, read whole within the attempt's `timeout_ms` and, between parts, the client's `idle_timeout_ms`; one such body per execution, counted on the node's held-memory `emitters` line until the arms judge it | Above the bound, or not one value of `RESPONSE FORMAT`: the record is rejected as a `limit` or `codec` error. A body that breaks off or outlasts a deadline: the attempt remains unresolved and retries |
| Attempt | One request awaiting final headers per execution; positive, schedulable client `timeout_ms`, of which the lookup takes at most half | Attempt failure retains work; timeout is physical |
| Request body | No extra HTTP-specific fixed encoded-body size bound | Encoded bytes remain under node memory pressure until resolved; an answer the arms call `REFUSED AS DESTINATION LIMIT`, such as `413` under the arms of the first two examples, rejects the record |

The target is parsed relative to the client's origin and cannot change its scheme, host, or port.
Absolute URLs, `//` authority targets, fragments, backslashes, whitespace, controls, `*`, malformed
percent escapes, and targets normalized to a leading `//` are refused. URL normalization
percent-encodes non-ASCII text and removes dot segments, while preserving `%2F`, repeated query
keys, their order, a literal `+`, and an empty query after a trailing `?`. For example,
`/v1/a/../events?tag=a&tag=b&q=a+b` becomes `/v1/events?tag=a&tag=b&q=a+b`.
The [HTTP specification's target table](https://github.com/nervix-io/nervix/blob/main/docs/specifications/http-emitter.md#path-and-query)
shows the boundary cases.

The transport owns `Host`, HTTP/2 pseudoheaders, `Content-Length`, `Transfer-Encoding`,
`Connection`, `Keep-Alive`, `Proxy-Connection`, `TE`, `Trailer`, `Upgrade`, and `Expect`.
`HEADERS` cannot declare them. `Authorization`, `Content-Type`, `Content-Encoding`, `Accept`,
`Cookie`, and application headers are ordinary declared headers. Headers are compared without ASCII
case; their wire casing and order are not guaranteed.

## Outcomes, retry, and acknowledgements

The connector judges a complete, valid final head by the statement's `ON RESPONSE` arms and by
nothing else: it holds no status table of its own and no fallback beside the arms. Interim heads
never acknowledge a record. Invalid final framing fails the attempt even if the status line is
`200`, and so does a status above `599`. A redirect the client does not follow is judged like any
other answer, and its `Location` receives no request; a `101`, a `304` or a `409` means only what
an arm says.

The arms are tried in written order. When the first arm whose statuses name the final status has
no `WHERE JAQ` condition, it decides, and the answer is final with its head: the connector reads
none of the body and does not wait for it. When that arm has a condition, the connector reads the
whole body before any arm decides, then goes through the arms that name the status in written
order. The first one without a condition, or whose matcher accepts the body, decides, and
`ON RESPONSE ANY` takes an answer none of them accepts. A matcher accepts a body when the first
value it yields is neither `null` nor `false`, the rule a signaling protocol's matchers follow; a
matcher that yields nothing, or fails on a body it was not written for, does not accept it.
Neither the body nor the trailers ever enter graph data.

The connector reads such a body exactly as the endpoint sent it, without undoing a compression,
and never more than `MAX RESPONSE SIZE` of it: a body whose announced length is larger is not read
at all, and one that carries more than it announced, or announces nothing, is read no further than
the part that takes it past the bound. From its first part until the arms judge it, the body
counts on the `emitters` line of the node's held memory, and an execution holds at most one such
body, because it awaits one answer at a time. Once the whole body has arrived, the exchange, and
with it the connection, ends. The connector then reads the body as one value of `RESPONSE FORMAT`
and runs the arms' programs on it as one job behind the node's
[data-path semaphore](./execution-primitives.md#where-cpu-work-runs), as it would run a codec, since
an operator's program can take any time. An empty body is `null` to the programs, or an empty
string under `RAW`.

| Final answer or exchange | Result |
| --- | --- |
| An answer the arms call `OK` | Deliver exactly this source record. A `202` called `OK` does not promise later endpoint processing, and a body that stalls after headers that decide `OK` cannot reverse delivery. |
| An answer the arms call `RETRY` | Retain the request and all later work; retry after the host's wait, which one valid `Retry-After` of this answer can lengthen. |
| An answer the arms call `MISCONFIGURED` | Retain the request and all later work, show the emitter misconfigured, and retry after the host's wait, whatever `Retry-After` asks. |
| An answer the arms call `REFUSED` or `REFUSED AS DESTINATION LIMIT` | Reject only that record through the emitter's error arms as a `refused` or `destination_limit` error, then continue once they resolved it. |
| A body an arm tests that is larger than `MAX RESPONSE SIZE`, or is not one value of `RESPONSE FORMAT` | Reject only that record as a `limit` or `codec` error. The endpoint answered, but nothing says whether it took the record, and sending it again could deliver it twice, so the error arms decide. |
| DNS, connection, TLS, send, timeout, malformed response, oversized head, a declared proxy that cannot be reached or refuses its tunnel, loss before complete final headers, a body an arm tests that breaks off or outlasts `timeout_ms` or `idle_timeout_ms`, or programs the node cannot run because it stops | Retain and retry as an infrastructure failure. None of these reaches the arms. |

A delivered record leaves the pending set and is never included in a later local retry. A
definitively rejected record follows the emitter's error arms and likewise leaves the
pending set. Only unresolved prepared requests are sent again. An answer the arms call `RETRY` or
`MISCONFIGURED`, like an infrastructure failure, holds the current request and later records
behind it, across the execution's relays and branches. The HTTP connector keeps its client after a
failed publish, allowing the host to retain the reported failure while the next attempt is in
flight.

The first physical backoff is `BACKOFF`, doubles on repeated failures up to `MAX`, and resets
after a flush completes. It paces the retry after an infrastructure failure and after an answer the
arms call `RETRY` or `MISCONFIGURED` alike. There is no attempt cap: the emitter retries until the
request resolves, its execution ends, or the policy's `GIVE UP AFTER`, where it writes one, passes.
Then the record fails with an `unavailable` error, which carries the code of its latest attempt as
`error.external_code` where an answer ended that attempt, as [Giving up](./emitters.md#giving-up)
describes. On an answer the arms call `RETRY`, exactly one
valid `Retry-After` can extend the next wait, read through the connector contract's one reading:
ASCII whole seconds, or an IMF-fixdate, RFC 850, or asctime HTTP date compared with actual UTC
when received. A past date contributes nothing. The host waits for the larger of this delay and
its backoff, up to `MAX` and no further.
Missing, repeated, malformed, or unrepresentable values (including a delay ending after the
supported year 2262 timestamp range) add no delay, and an interim head or a delivered or refused
answer cannot change this classification. An answer the arms call `MISCONFIGURED` ignores
`Retry-After`: its next attempt waits for the backoff alone, from `BACKOFF` toward `MAX`. The
connector's [physical-time boundary](./connector-contract.md) and
[Domain Clock](./domain-clock.md) distinguish actual UTC and monotonic waits from domain time.
`TIME RATE` scales `COLLECT FOR` and `FLUSH EACH` and the expression snapshot; it never scales HTTP
timeouts, backoff, or `Retry-After`.
`FLUSH IMMEDIATE` uses the existing physical minimum batching window.

`ATTACHED` keeps each unresolved record's upstream ACK lease until HTTP delivery or its error arms
resolve it. `DETACHED` acknowledges the ingestor at relay fan-out, but still confirms
HTTP responses, retries unresolved requests, applies backpressure, and routes terminal errors.
Ingestor recovery depends on that ingestor's own acknowledged-delivery contract. A lost final response
may mean the endpoint already applied the request; retrying it can duplicate the external effect.
Nervix supplies no idempotency key. The application can send a stable event identifier in the
body, as the `event_id` field above, and arrange endpoint-side deduplication. A generated value is
stable during a *local* retry because the prepared body is retained; ingestor replay after a
restart may evaluate it again. [ACK Semantics And Effective Delivery](./emitters.md#ack-semantics-and-effective-delivery)
defines the wider ingestor/emitter combinations.

## Errors and inspection

A record whose body the codec cannot encode is rejected with operation `encode`. Every rejection an
answer causes has the operation `publish`:

| Answer | Class | Message |
| --- | --- | --- |
| One the arms call `REFUSED` | `refused` | `HTTP endpoint answered with status <status>` |
| One the arms call `REFUSED AS DESTINATION LIMIT` | `destination_limit` | `HTTP endpoint answered with status <status>` |
| A body an arm tests that is larger than `MAX RESPONSE SIZE` | `limit` | `HTTP endpoint answered with status 200 and a body above MAX RESPONSE SIZE 64KiB` |
| A body an arm tests that is not one value of `RESPONSE FORMAT` | `codec` | `HTTP endpoint answered with status 200 and a body RESPONSE FORMAT JSON cannot read: failed to decode JSON payload` |

A record the emitter gives up on under `GIVE UP AFTER` fails with the class `unavailable`, as
[Giving up](./emitters.md#giving-up) describes. Every rejection in the table carries
`error.external_code`, and so does a record given up on after an answer. It is the service's own
code where the arm that decided takes one from the body with `CODE JAQ`: the first value that
program yields, a string or a number of at most 128 bytes. Otherwise it is the three digits of the
status, and a program that yields anything else, nothing or an error leaves the status too. A
`limit` or `codec` rejection always carries the status, because no arm decided it.

These errors identify the emitter and the safe operation without quoting the target, a header
value, a credential, the request body, or the response body. An error arm sees the original
eligible input and the captured materialized-state snapshot; a codec route also offers the
attempted record as an all-optional `partial_output`. It cannot read the response body, and
`error.message` quotes none of it. `error.external_code` is not sensitive, so a `CODE JAQ` program
takes the service's code and never a value of the record that the service sends back. The error
stays in its source branch. A bodyless route has no `partial_output`.
[Errors And Diagnostics](./errors-and-diagnostics.md#runtime-message-errors) owns the typed
propagation and public redaction contract.

`SHOW CREATE EMITTER` and formatting preserve the request head, a client secret as its reference,
the response rules as written, the body selection, and retry/flush policies. `DESCRIBE EMITTER`
shows the client, the request head and the response rules on its `options:` line,
`body: codec` or `body: without body`, `batch: none`, publishing mode, flush policy, and the failure
of a pending request: an infrastructure failure or an answer the arms call `RETRY` on its
`transient error:` line, and an answer they call `MISCONFIGURED` on its `misconfigured:` line. The
failure stays visible while a request remains pending, including during its retry attempt, and
clears when it is delivered. It carries the status, with the code a `CODE JAQ` program took from the
body, as in `HTTP endpoint answered with retryable status 200 and code 'ratelimited'`, or a safe
transport cause, and the retry wait, never request values. Retried requests remain pending; no
error arm can turn them into delivery success.

The emitter's `messages_total` sent count increases once per delivered source record, not per
attempt or terminal rejection. Its `bytes_total` sent count uses the ordinary logical Arrow
payload accounting for a codec record. A bodyless delivery adds zero output payload bytes.
The request head and response bytes are not payload bytes or metric-label values. See
[HTTP inspection and metrics](./emitters.md#http-inspection-and-metrics) for the public rendering.

## Replacement, drain, and recovery

Changing the emitter's method, path, headers, response rules, client reference, body selection, or
retry mode takes an `ENTITY_PAUSE`; a `FLUSH`-only change is `DYNAMIC`. Changing source membership
or a client definition has its existing `DOMAIN_PAUSE` contract. `ALTER HTTP REQUEST EMITTER ...
SET TO` restates the complete method, path, headers, response rules, mode, and body selection.
`SET METHOD`, `SET PATH`, `SET HEADERS` and `DROP HEADERS` change one part of the head, checked as
`CREATE` checks it. `SET ON RESPONSE … ON RESPONSE ANY …` restates the whole list of arms. Where an
arm tests the body, the same `SET` writes `RESPONSE FORMAT … MAX RESPONSE SIZE …` before the arms,
as in `SET RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB ON RESPONSE …`, so the format, the bound and
the arms always change together, and `ALTER` compiles every program as `CREATE` does.
`SET CLIENT`, `SET MODE`, and `SET ENCODE USING` retain their current meanings. `DROP ENCODE`
cannot select no body; use `SET TO ... WITHOUT BODY`. The whole retained construction and error
scope must validate against that selection. For example, an emitter with `INHERIT` cannot switch
to `WITHOUT BODY` while retaining that clause. The construction changes in place with
`SET INHERIT`, `DROP INHERIT`, `ADD SET`, `DROP SET`, `SET WHERE` and `DROP WHERE`, under the same
validation and `ENTITY_PAUSE`. A bad candidate or refused commit leaves the active emitter in place.

For example, this alteration moves the first emitter to another path and adds a header, keeping its
codec construction:

```plexus
ALTER HTTP REQUEST EMITTER deliver_event
  SET PATH '/v2/events',
  SET HEADERS {
    'content-type' = 'application/json',
    'authorization' = CLIENT SECRET 'secret.api_token',
    'x-api-version' = '2'
  };

SHOW CREATE EMITTER deliver_event;
DESCRIBE EMITTER deliver_event;
```

The retained `INHERIT` still initializes the codec body. A transition to `WITHOUT BODY` also
removes `INHERIT`, which one `ALTER` writes as `SET TO ... WITHOUT BODY, DROP INHERIT`: the
candidate is validated once every operation has applied. For a destination that cannot drain, the supported operational path
is `STOP;`, change the emitter while the domain is stopped, then `START;`, after deciding how the
ingestor will replay unresolved work.

An entity pause gates intake and drains already admitted requests under their original client,
resource binding, destination, response rules, and prepared bytes. A failed drain leaves the
mutation unapplied; it does not move pending requests to a new endpoint. `DESCRIBE TRANSACTION`
reports the required scope and actual engagement under
[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md).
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
Prepared bodies, retry position, and ACK state are volatile. An attached
acknowledged ingestor can redeliver after restart; an unacknowledged ingestor cannot recover a record
it has lost. The
[Shutdown And Recovery](./shutdown.md) chapter owns stop phases, the former-owner fence, and the
ingestor recovery boundary; this chapter adds no alternate shutdown protocol.

## Qualification and practical limits

The [completed 15-criterion matrix](https://github.com/nervix-io/nervix/blob/main/tests/http-emitter-acceptance-ledger.md#the-completed-matrix)
names each public scenario and its receiver assertions. The HTTP feature outlines cover one-node
and three-node clusters. Each row below identifies its primary public evidence; the map gives
the scenario names and receiver controls, while the owning tasks record run counts and results.
Rows 7, 9 and 10 judge statuses by the `ON RESPONSE` arms their scenarios write, and row 15 the
arms that test a body.

| Criterion | Primary evidence | Contract exercised |
| --- | --- | --- |
| 1. Fixed request head | `http_emitter.feature` | Two records send the same declared method, target and headers, each with its exact codec bytes; an encoding rejection is observed. |
| 2. Absent body and method rule | `http_emitter.feature` | Bodyless `DELETE`, `GET` and `HEAD` send zero content; `GET` and `HEAD` with a codec are refused. |
| 3. Filtering and encoding failures | `http_emitter.feature` | A filtered record sends nothing; a record whose body cannot be encoded reaches its error route with the original input and the attempted body. |
| 4. Configuration and sensitivity | `http_emitter.feature` | Invalid methods, paths and headers, wrong clients and implicit body leakage are refused; an explicitly leaked body field reaches the receiver. |
| 5. Declared headers and bounds | `http_emitter.feature` | Literal and client-secret headers, empty and UTF-8 values reach the receiver; inspection prints the secret's reference; the header caps hold at `CREATE`, `ALTER` and `ALTER CLUSTER SET`. |
| 6. Target normalization and bounds | `http_emitter.feature` | The specified path table, non-ASCII query and repeated keys match; unsafe or oversized paths are refused at `CREATE`. |
| 7. Response-head success | `http_emitter_responses.feature` | `200`, `202` and `204` deliver under `ON RESPONSE 2xx OK`, and a `409` under `ON RESPONSE 409 OK`; stalled and 32 MiB bodies no arm tests are abandoned; malformed or excessive interim and final heads retry. |
| 8. Stable retry membership | `http_emitter_retries.feature`, `http_emitter.feature` | The delivered first record is not resent; the failed second request repeats its head and body byte for byte, including a generated body field. |
| 9. Infrastructure retry and timing | `http_emitter_responses.feature`, `http_emitter_transport.feature`, `http_emitter_retries.feature`, `http_emitter_inspection.feature` | Every status the arms call `RETRY` or `MISCONFIGURED`, and every connection cause, remains inspectable while pending; measured physical backoff and `Retry-After` survive domain acceleration. |
| 10. Terminal rejection | `http_emitter_responses.feature`, `http_emitter_retries.feature`, `http_client_transport.feature` | `101`, redirects a client without `follow_redirects` receives, `400`, `404`, `409` and `413`, which the arms of these scenarios refuse, route safe status errors with original input, state and branch; `Location` receives no request. With `follow_redirects`, a same-origin redirect repeats the request byte for byte, while a `Location` on another origin, a `303` to a `POST` and the eleventh redirect are rejected. |
| 11. TLS and mTLS | `http_emitter_transport.feature`, `http_client_transport.feature` | Mounted client identity succeeds; untrusted, wrong-host and missing-certificate handshakes acknowledge nothing; a declared proxy forwards plain requests and tunnels HTTPS with its credentials to a host only it resolves, and proxy environment variables carry nothing; an endpoint whose TLS offers HTTP/2 receives the request over HTTP/2, directly and inside the proxy's tunnel. |
| 12. Relay and branch isolation | `http_emitter.feature`, `http_emitter_transport.feature` | Two relays and two branches retain their own bodies and error branches behind collection. |
| 13. Inspection and replacement | `http_emitter_lifecycle.feature`, `http_emitter.feature`, `tools/plexus_format.feature` | Both body modes and the request head round-trip; `SET METHOD`, `SET PATH`, `SET HEADERS` and `DROP HEADERS` change the head; failed ALTER and COMMIT preserve the active emitter; admitted requests drain to their original destination. |
| 14. Drain and replay | `http_emitter_lifecycle.feature`, `http_emitter_retries.feature` | Graceful shutdown force-flushes; forced ending leaves a Kafka offset for replay; a lost response permits the same effect twice. |
| 15. Response bodies the arms test | `http_response_bodies.feature`, `connector_held_memory.feature` | `JSON`, `YAML`, `TOML`, `XML` and `RAW` bodies are read; a matching body decides its arm, and a `CODE JAQ` code becomes `error.external_code` of a refusal, appears in `DESCRIBE EMITTER` for `RETRY` and `MISCONFIGURED`, and stays in the error of a record given up on; a body above `MAX RESPONSE SIZE` or not in the format refuses its record as `limit` or `codec`; a silent body is reported within `idle_timeout_ms` and its record sent again; an answer an earlier arm decides by its status is judged without its body; the body counts on the node's held-memory `emitters` line until judged; `CREATE` and `ALTER` refuse body rules that do not fit together. |

The receiver assertions require at most one request awaiting a final head for one emitter serving
two relays and two branches; a fixture regression distinguishes two concurrent clients. The
response-body scenarios require the next record to proceed while a body no arm tests stalls or
holds 32 MiB, and cancellation scenarios check abandoned connections after timeout, stop, and forced
drain. Shuttle checks cover cancelled attempts and unresolved membership. Attached-ingestor scenarios
require Kafka offsets to remain uncommitted while a request is pending. The emitter publishes no
per-emitter memory figure, so these checks establish no fixed per-emitter memory ceiling; retained
encoded bodies are governed by node memory pressure. A response body an arm tests is the one
buffer with a bound of its own: `MAX RESPONSE SIZE`, held on the node's held-memory `emitters` line,
which `connector_held_memory.feature` reads while such a body waits for its next part.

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
`http-emitter-requests` Bolero property opens a request head, checks that the opened head holds
exactly the declared fields, and checks that the request the emitter hands hyper carries the head's
method and every declared field once, names its target as its route requires, carries exactly the
body and declares the length the transport rules above require, and that the tunnel request names
its target's authority. Owner tests deliver
over HTTP/2 to an endpoint whose TLS offers it, end an HTTP/2 connection with its exchange even
while an endpoint that stopped reading holds its writes, send a request byte for byte through hyper,
repeat it at a followed redirect, forward it through a proxy with its credentials, and keep it
pending when a proxy refuses its tunnel or cannot be reached.

The response rules have owner evidence of their own. The `http-response-judgement` Bolero property
generates valid lists of arms and checks, for every status from `100` to `599` and several bodies,
that the arms give the outcome of the first arm that names the status and has no condition or
whose matcher accepts the body, and the `ANY` arm's where there is none, and that they ask for the
body exactly when the first arm that names the status has a condition. Owner tests beside the arms
read a body in every format, `CBOR` included, accept a code only when it is a string or a number of
at most 128 bytes, give a body that is not one value of its format no verdict, run the judgement as
one data-path job that keeps the body counted, and refuse to open a plan whose arms cannot judge.
Owner tests of the emitter decide a record and its code by its body, reject only the record whose
body is above its bound or not in its format, keep a record whose body asks for another attempt
with the service's code, judge an answer its status decides without its body, keep a record whose
body never completes within the client's deadlines, and count a body from its first bytes until it
is judged. The arms' Model holds the rules `CREATE` and `ALTER` apply, with tests of its own.
