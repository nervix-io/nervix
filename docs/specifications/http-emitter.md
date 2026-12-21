# HTTP emitter

*Plexus, the Nervix graph definition language.*

Status: implemented. This document defines the current contract of the HTTP emitter.
[The acceptance ledger](../../tests/http-emitter-acceptance-ledger.md) maps every criterion below to
its owning task and records the public evidence that qualified it.
[HTTP Emitter Architecture](../src/http-emitter-architecture.md) consolidates the implemented
path and evidence in the Architecture And Internals section.

## Required outcome

An HTTP emitter sends one HTTP request for each eligible relay record. The statement fixes the
request head: its method, its path with optional query, and its headers. Every request the emitter
sends has that head, and a record supplies only the body: a codec produces it, or the emitter
explicitly sends no body. The statement's `ON RESPONSE` arms say what every answer means, and an
answer they call `OK` is the external acknowledgement boundary: its complete final response
headers, or its whole response body where the arm that decides tests the body.

HTTP emission uses the existing domain-owned `HTTP CLIENT` and the emitter
lifecycle, branch, sensitivity, materialized-state, flush, and error contracts. The endpoint and
credentials must be provisioned by the operator. Creating or starting the emitter performs no
provisioning or probe request against the destination.

## Plexus surface

The HTTP emitter has this form:

```plexus,ignore
CREATE HTTP REQUEST EMITTER <name>
  FROM <relays> [COLLECT FOR <duration> [MAX BATCH SIZE <bytes>]]
  [ATTACHED | DETACHED]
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

`METHOD`, `PATH`, the `ON RESPONSE` arms ending with `ON RESPONSE ANY`, `MODE`, the complete retry
policy, and exactly one body selection are required, in that order, and the optional `HEADERS`
follows `PATH`. `RESPONSE FORMAT` and `MAX RESPONSE SIZE` precede the arms exactly when an arm tests
the body with `WHERE JAQ`. The arms say what each final answer means, as
[Publishing and response handling](#publishing-and-response-handling) describes, and
[Response bodies](#response-bodies) says how an arm tests a body. `METHOD` and `PATH` are string
literals, and `HEADERS` has the form the HTTP polling ingestor's `HEADERS` has. `MODE ACK` is the
request/response mode: it takes no acknowledgement window or `ACK TIMEOUT`. HTTP emission supports
neither `NO ACK` nor a parallel publishing mode. The referenced client's `timeout_ms` bounds each
attempt. The retry policy's optional `GIVE UP AFTER` limits how long a request is retried, as it
does for every emitter.

The ordinary emitter clauses surround this emitter: source relays and their predicates, optional
`COLLECT FOR` and materialized dependencies, route construction where a codec is used, optional
route `WHERE`, required `FLUSH`, and optional error arms. A record writes
no header of its own, so `INVOKE` takes no call: `write_header` is refused with
`HTTP REQUEST emitters do not support write_header`. The optional `ATTACHED | DETACHED` input
acknowledgement clause follows the complete `FROM` inputs and any `COLLECT FOR`, before
materialized dependencies and `TO`. Its default is `ATTACHED`.

### Example: a JSON request

The following configuration consumes records supplied to `outgoing` by an application graph.
`api.example.com` is a deployment placeholder for an already provisioned endpoint.

```plexus,ignore
CREATE UNPACED DOMAIN delivery;
USE delivery;

CREATE SCHEMA outbound_event (
  event_id STRING,
  tenant STRING,
  payload STRING
);
CREATE SCHEMA event_body (event_id STRING, payload STRING);
CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (
  event_id string,
  payload string
);
CREATE WIRE JSON CODEC event_body_codec
  FROM WIRE SCHEMA event_body_wire
  TO SCHEMA event_body;
CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;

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

Every record of `outgoing` reaches the destination as `POST /v1/events?source=nervix` with the two
declared headers and a JSON object containing only its `event_id` and `payload`. Two records differ
only in their bodies.

### Example: a request without a body

An alternative emitter definition, using the domain, client, and relay from the first example:

```plexus,ignore
CREATE HTTP REQUEST EMITTER notify_north
  FROM outgoing WHERE input.tenant = 'north'
  TO api
    METHOD 'POST'
    PATH '/v1/tenants/north/notifications'
    HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' }
    ON RESPONSE 2xx OK
    ON RESPONSE 401, 403 MISCONFIGURED
    ON RESPONSE ANY RETRY
    MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
    WITHOUT BODY
  FLUSH IMMEDIATE;
```

Each record of the tenant `north` sends one `POST` without a body to that tenant's path, and a
record of any other tenant sends nothing through this emitter. Which request a record causes
depends on the emitters whose filters keep it, never on a value of the record: another tenant's
requests come from another emitter with its own `WHERE` and `PATH`.

`WITHOUT BODY` sends zero content octets and does not require a codec or an output schema. It
permits route `WHERE`, and rejects `INHERIT`, `SET`, and `VALUES`. It does not encode the input
record or construct a dummy payload. HTTP framing may express the absence of content with an
absent or zero `Content-Length`, as the selected HTTP protocol requires.

## Client and destination

For an emitter, `endpoint` declares the destination origin: an absolute `http://` or `https://`
URL with a host and optional port. An absent path or `/` is valid. Credentials in the URL, a
non-root path, a query, a fragment, backslashes, whitespace, and control characters are invalid.
Paths and queries belong in the emitter's `PATH`, so every request has one unambiguous
destination.

`timeout_ms` is required when an HTTP client is declared. It is a positive integer
number of milliseconds; a value the node cannot schedule rejects activation. It bounds one attempt
from connection acquisition through DNS, connection and TLS establishment, sending, and receipt
of complete final response headers, and of the whole response body where an arm tests it. The
client's optional `idle_timeout_ms` also bounds how long such a body may send nothing. Queueing
behind earlier records and retry backoff do not consume the next attempt's timeout. The node's
drain deadline can end an attempt sooner.

HTTPS verifies the server certificate and hostname. The existing optional `tls_ca_file`,
`tls_cert_file`, and `tls_key_file` settings apply, with certificate and key supplied together.
Mounted files use the existing explicit resource-version binding contract. Authentication such
as a bearer token is supplied through a declared `Authorization` header, whose value belongs in a
client secret: `HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' }`.

Polling declares its own method in the ingestor statement; it does not supply or override an
emitter's required `METHOD`. A client used by several nodes must satisfy
each use's contract. Emission does not maintain cookies or answer authentication challenges with
additional requests. It follows a redirect only when the client declares `follow_redirects = true`,
and then only by sending the same request to a `Location` on the client's own origin, at most 10
times, within the attempt's one timeout; a declared `proxy` carries every request, and the
environment's proxy variables carry none. Each application-level resend belongs to the declared
emitter retry policy.

### Method

The method is a nonempty, case-sensitive ASCII HTTP token, at most 64 bytes. Nervix preserves
its spelling. Standard methods and extension methods are accepted, except `CONNECT` and `TRACE`,
which are outside this request-publishing contract. Their ASCII case variants are also refused
rather than providing a way around that restriction. `CREATE` and `ALTER` refuse any other method,
naming the emitter.

`GET` and `HEAD` require `WITHOUT BODY`, and so do their ASCII case variants, which likewise
provide no way around that restriction. `POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS`, and other
extension methods may use either body selection. This deliberately avoids relying on undefined GET
or HEAD content semantics.
See [HTTP method semantics](https://www.rfc-editor.org/rfc/rfc9110.html#section-9).

### Path and query

`PATH` is an origin-relative request target, for example `/v1/events?notify=true`. It begins
with exactly one `/`; `/` itself is valid. It cannot change the client's scheme, host, or port.
Absolute URLs, `//host/path`, fragments, backslashes, ASCII whitespace, and control characters are
refused. `*` is not a supported target, including for `OPTIONS`.

The target is parsed as a URL against the configured origin, using the same URL Standard as
Nervix's URL functions. Non-ASCII characters are percent-encoded, and dot segments are normalized.
Existing valid escapes are not decoded and encoded again: `%2F` remains an encoded slash. Every
`%` must be followed by two hexadecimal digits. The query retains its parameter order, repeated
keys, and literal `+` characters; Nervix does not reconstruct it as a parameter map. A trailing
`?` represents an empty query. The resulting origin must equal the client's origin, and the
normalized path must still begin with exactly one `/`.
See the [URL Standard](https://url.spec.whatwg.org/).

`CREATE` and `ALTER` normalize the target on the client's origin, and every request goes to the
normalized target. For the client origin `https://api.example.com`, these paths have the following
outcomes:

| Written `PATH` | Request target or refusal |
| --- | --- |
| `/v1/a/../events?tag=a&tag=b&q=a+b` | `/v1/events?tag=a&tag=b&q=a+b` |
| `/objects/a%2Fb` | `/objects/a%2Fb` |
| `/café` | `/caf%C3%A9` |
| `/events?` | `/events?` |
| `//other.example/events` | Refused, because the target leaves the origin. |
| `/a/..//events` | Refused, because normalization produces a path beginning with `//`. |
| `/events?value=%ZZ` | Refused, because the percent escape is invalid. |

The normalized path and query together are limited to 8 KiB of encoded bytes. A longer target is
refused at `CREATE` and `ALTER`. Each refusal names the emitter, as in
`model 'deliver_event' in domain 'delivery' is invalid: HTTP publish path is invalid`, and never
quotes the path.

## Bodies and headers

For each admitted batch, Nervix resolves materialized dependencies and selects one domain
execution snapshot. Each record then follows this order:

1. Apply its source predicate.
2. Construct and finalize the codec payload, when a codec is selected.
3. Apply route `WHERE`. A filtered record sends no request.
4. Release the record for publication on the route's flush boundary.
5. Encode the finalized payload, when a codec is selected, and send it with the emitter's request
   head.

Every expression in this sequence observes the same execution snapshot and materialized-state
snapshot. A record whose body the codec cannot encode sends no request. Each prepared request
retains its body bytes for local retries; retries do not re-run the codec, and every attempt sends
the head the emitter opened with.

### Body

`ENCODE USING` has the ordinary codec-emitter construction and sensitivity rules. The emitted
bytes are the entire request body. HTTP adds no JSON wrapper, array, newline, form encoding,
multipart framing, or content compression. A JSON body containing an array is still the body of
one record and produces one request. The body holds what the declared construction and codec
write, and nothing of the request head.

Nervix adds no default `Content-Type`; a declared header names the media type expected by the
endpoint. A declared `Content-Encoding` describes the actual bytes produced by the codec; declaring
the header does not transform those bytes.

### Headers

`HEADERS { '<name>' = <value>, ... }` declares the application fields of every request. A value is
a string literal, which the statement states and every inspection prints, or
`CLIENT SECRET '<key>'`, which names a `secret.<name>` key of the emitter's client and sends that
key's value. Inspection prints the reference and never the value: `SHOW CREATE EMITTER`
and `DESCRIBE EMITTER` show `CLIENT SECRET 'secret.api_token'`, and `SHOW CREATE CLIENT` and
`DESCRIBE CLIENT` mask the key. Names are compared without ASCII letter case, and `CREATE` and
`ALTER` refuse a name written twice. An empty string is an empty header value. Applications
needing a list-valued header supply its complete value. Header-name casing and order on the wire
are not guaranteed.

Names must be valid ASCII HTTP field names. Values are sent as UTF-8 bytes. Allowed bytes are
horizontal tab (`0x09`), space through `~` (`0x20` through `0x7E`), and non-ASCII bytes. Other
ASCII control bytes and DEL are refused, including CR, LF, and NUL. A nonempty value must not
begin or end with a space or horizontal tab. These rules keep the header valid over HTTP/1.1 and
HTTP/2 without trimming or changing its value. Invalid values are never quoted in diagnostics.
See [HTTP field validity](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.2.1).

The transport owns `Host`, HTTP/2 pseudoheaders, `Content-Length`, `Transfer-Encoding`,
`Connection`, `Keep-Alive`, `Proxy-Connection`, `TE`, `Trailer`, `Upgrade`, and `Expect`.
`HEADERS` cannot declare them. `Authorization`, `Content-Type`, `Content-Encoding`, `Accept`,
`Cookie`, and application headers are ordinary declared headers. A declared `Cookie` is independent
of response cookies, which are not retained.

A request carries at most `CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS` application headers, 128 by default, totalling at
most `CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES` of UTF-8 name and value bytes, 32 KiB by default; each field is also held
to the byte bound alone. These limits exclude transport-generated framing fields. `CREATE`, `ALTER`
and `ALTER CLUSTER SET` hold the declared literals, and the secret values the client states, to the
committed limits. `CREATE` and `ALTER` refuse a reference to a key the client does not hold, to a
key that is not a secret, and to a value that cannot be a header. A refusal names the emitter and
the header and never quotes a value, such as
`emitter 'deliver_event' in domain 'delivery' cannot use its HEADERS: header 'X-Event' is set more than once`.
A secret whose value keeps a `{{ … }}` template counts by its name until the emitter opens, where
its value is rendered and checked against the cluster's limits at that moment: a value that cannot
be a header, or fields beyond those limits, refuse the emitter's configuration, which
`DESCRIBE EMITTER` shows, and Nervix does not open the emitter again until it is replaced.

Sensitive data in the body requires explicit leakage. The request head is part of the statement,
so it carries no record data, and a credential belongs in a client secret. Ingestion headers do not
propagate automatically. Diagnostics never include the request target, credentials, header values,
request bodies, or response bodies.

## Publishing and response handling

Each active execution of an emitter has at most one HTTP request awaiting a response at a time.
This limit covers all source relays and branches served by that execution. It processes the
records released for publication in their existing order. `FLUSH` and `COLLECT FOR` retain their
ordinary batching and branch isolation semantics; they do not combine several records into one
HTTP body.
There is no total ordering guarantee across independent source relays, branches, or
different emitters. A request can continue executing at the destination after Nervix loses its
connection or changes owners, so sequential sending cannot order those ambiguous remote effects.

Complete, valid final response headers are judged by the statement's `ON RESPONSE` arms, every
`2xx` included. A status the arms call `OK`, such as `202` or `204` under `ON RESPONSE 2xx OK`,
delivers the record; for a `202`, Nervix does not poll for the endpoint's later processing result.
Interim responses do not acknowledge the record.

Response bodies and trailers are never graph data. Nervix reads a response body only where the
first arm that names the final status tests it, as [Response bodies](#response-bodies) describes.
Every other answer is final with its headers: Nervix neither waits for nor buffers its body, and
can stop reading as soon as the headers determine the outcome. A body that stalls or fails after
headers that decide `OK` does not turn delivery into a retry. Each request uses a fresh connection,
which is never reused. Over HTTP/1.1 a response head of more than 100 fields or 417,792 bytes, and
over HTTP/2 a header list of 16,384 bytes or more as HTTP/2 counts it, fails the attempt without
acknowledging it. These bounds apply separately to each interim or final head. Malformed framing in
the final headers fails the attempt even if its status is `2xx`, and so does a status above `599`.

Services use statuses differently, so the statement, not Nervix, says what each final answer
means. A status in an arm is three digits from `100` to `599` or a whole hundred such as `5xx`. The
arms are tried in written order. The first arm naming the final status decides, unless it tests
the body; then the first arm naming the status whose test the body passes, or that has no test,
decides. The last arm names `ANY`, every answer the arms above it leave, and tests no body.
`CREATE` and `ALTER` refuse a status outside that range, and a status that an earlier arm without a
test, or the same arm, already names, which could never decide. No fixed table or fallback stands
beside the arms.

| Outcome | Action |
| --- | --- |
| `OK` | Mark the record delivered and acknowledge its attached upstream work. |
| `RETRY` | Retain and retry the request with backpressure, honoring the answer's `Retry-After`, until it resolves or `GIVE UP AFTER` passes. |
| `MISCONFIGURED` | Report the emitter misconfigured; retain and retry the request on the declared backoff, from `BACKOFF` toward `MAX`, ignoring `Retry-After`, until it resolves or `GIVE UP AFTER` passes. |
| `REFUSED` | Reject this record through the emitter's error arms; do not retry it locally. |
| `REFUSED AS DESTINATION LIMIT` | Reject this record through the emitter's error arms as larger than the endpoint takes. |
| A body an arm tests that is larger than `MAX RESPONSE SIZE`, or not one value of `RESPONSE FORMAT` | Reject this record through the emitter's error arms as a `limit` or `codec` error; do not retry it locally. |
| DNS, connection, TLS, timeout, malformed response, excessive response headers, connection loss before complete final headers, a body an arm tests that breaks off or outlasts its deadlines, or a declared proxy that cannot be reached or refuses its tunnel | Report an infrastructure failure; retain and retry the request. These failures never reach the arms. |

Without `follow_redirects`, no redirect is followed, including a redirect to the same origin. With
it, a `301`, `302`, `307` or `308`, or a `303` to a `GET` or `HEAD`, whose one `Location` names the
client's origin sends the same request there; any other redirect is the final response and takes
the outcome the arms give its status. A `304` and a `101` mean nothing special either.
`409` implies an earlier delivery only where an arm says so, as `ON RESPONSE 409 OK` does. A status
outside the valid final HTTP status range is a malformed response.

A definitive rejection affects only its record. Once its error arms resolved that record,
later eligible records may proceed. A transient failure, and an answer the arms call `RETRY` or
`MISCONFIGURED`, holds the current request and all later work on this emitter. Records already
delivered or definitively rejected are excluded from local retries, including when a flush
contained several records.

### Response bodies

Some services answer `200` to every request and say in the body whether it worked. An arm can test
the body of an answer with a JAQ program, and take the service's own error code from it:

```plexus,ignore
RESPONSE FORMAT JSON
MAX RESPONSE SIZE 64KiB
ON RESPONSE 502, 503 RETRY
ON RESPONSE 200 WHERE JAQ '.ok == false and .error == "ratelimited"' RETRY
ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
ON RESPONSE 2xx OK
ON RESPONSE ANY REFUSED
```

With these arms, a `200` whose body is `{"ok": false, "error": "ratelimited"}` keeps its record for
a retry, one whose body is `{"ok": false, "error": "unknown_event_type"}` refuses its record with
`unknown_event_type` as `error.external_code`, and one whose body is `{"ok": true}` delivers its
record. A `204` or a `503` is decided by its status alone, and Nervix reads none of its body.

- `RESPONSE FORMAT` is `JSON`, `YAML`, `TOML`, `XML`, `CBOR` or `RAW`. It is written once, before
  the arms, and says how every arm that tests a body reads it. `RAW` gives the programs the whole
  body as one string. The clause is required when an arm has a test and refused when none has.
- `MAX RESPONSE SIZE <bytes>` follows the format and is the most of a body the arms read: a whole
  number greater than zero and its unit. It is required with the format and has no default.
- `WHERE JAQ '<matcher>'` follows an arm's statuses. The body passes the test when the first value
  the matcher yields is neither `null` nor `false`. A matcher that yields nothing, or that fails on
  a body it was not written for, does not pass it, and the answer goes on to the arms below, which
  may name the same status again.
- `CODE JAQ '<program>'` ends an arm that has a test and whose outcome is not `OK`. The first value
  the program yields from the same body, a string or a number of at most 128 bytes, becomes
  `error.external_code` in place of the status. A program that yields anything else, nothing, or an
  error leaves the status.

`CREATE` and `ALTER` compile every program and refuse one that does not compile, naming the arm.

When the first arm that names the final status has a test, Nervix reads the whole body before any
arm decides: exactly as the endpoint sent it, without undoing a compression, within the attempt's
`timeout_ms` and, between parts, the client's `idle_timeout_ms`, and never more than
`MAX RESPONSE SIZE` of it. An active execution of the emitter holds at most one such body, which
counts toward the node's held memory until the arms judge it.

| The answer carries | Outcome |
| --- | --- |
| A body larger than `MAX RESPONSE SIZE` | The record is refused with a `limit` error. |
| A body that is not one value of `RESPONSE FORMAT`, such as an HTML page where JSON is declared | The record is refused with a `codec` error that names the format and never quotes the body. `RAW` reads every body. |
| No body at all | The programs read `null`, or under `RAW` an empty string. |
| A body that breaks off, or outlasts `timeout_ms` or `idle_timeout_ms` | An infrastructure failure: the request stays pending and is sent again. |

A `limit` or `codec` refusal carries the status as `error.external_code`. The endpoint did answer,
but nothing says whether it took the record, and sending it again could deliver it twice, so the
emitter refuses the record and its error arms decide what becomes of it. The error arms cannot read
the body, and no diagnostic quotes it. `error.external_code` is not sensitive, so a `CODE JAQ`
program must take the service's own code and never a value of the record that the service sends
back.

### Retry timing and delivery guarantees

Backoff starts at the declared value, doubles after repeated failures, and is capped by its
declared maximum. It paces the retry after an infrastructure failure and after an answer the arms
call `RETRY` or `MISCONFIGURED` alike. Completing a flush resets the backoff. Retry continues until
the request completes, execution ends, or the retry policy's `GIVE UP AFTER`, where the statement
writes one, passes. The record then fails with an `unavailable` error through the emitter's error
arms. Where an answer ended its latest attempt, that error carries the answer's code as
`error.external_code`: the code a `CODE JAQ` program took from the body, or else the status. There
is no hidden attempt limit or HTTP-library retry policy that bypasses this cadence.

On an answer the arms call `RETRY`, one valid `Retry-After` field supplies a minimum delay. Integer
seconds are measured physically. An HTTP date is compared with actual UTC when the response is
received, with a date in the past contributing zero delay. The next attempt waits for the larger
of that delay and the declared backoff, up to the declared maximum: the maximum caps a
server-requested delay as it caps the backoff. Missing, repeated, malformed, or unrepresentable
values contribute no server delay. `Retry-After` does not turn another outcome into a retry, and a
`MISCONFIGURED` answer ignores it: its next attempt waits for the declared backoff alone.
See [Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3).

Request timeouts, backoff, and server retry delays are physical. Domain pacing affects `COLLECT`
`FOR` and `FLUSH EACH` and the execution snapshot used by expressions. It does not accelerate
HTTP deadlines or delays. `FLUSH IMMEDIATE` retains its existing physical batching window.

A timeout or lost response can follow a request the endpoint already applied. HTTP emission
therefore permits duplicate external effects, even when a method is normally described as
idempotent. An endpoint that requires deduplication must implement it, typically using a stable
event identifier the codec writes into the body. Nervix neither generates a key nor interprets the
endpoint's idempotency protocol. A value generated during emitter evaluation remains stable for
local retry only; upstream redelivery or a restart can evaluate it again.

`ATTACHED` includes the request outcome in the upstream acknowledgement chain. `DETACHED`
retains HTTP confirmations, local retries, and local backpressure, but cannot delay or reopen an
upstream acknowledgement. Effective recovery also depends on the source's redelivery contract.

## Errors, lifecycle, and observability

Configuration validation checks the client kind, destination, explicit timeout, required clauses,
codec direction, the request head, the response rules and their programs, parametrization
contracts, and sensitivity. An invalid method, target, or header is refused when the statement is
validated, so no record can carry one, and so are response rules that cannot judge every answer.
Validation of a complete candidate graph remains atomic.

Expression failures retain their normal error classification. Codec failures identify `encode`.
An answer the arms call `REFUSED` is a `refused` error, and one they call
`REFUSED AS DESTINATION LIMIT` a `destination_limit` error. A body an arm tests that is larger than
`MAX RESPONSE SIZE` is a `limit` error, and one that is not one value of `RESPONSE FORMAT` a `codec`
error. All of them have the operation `publish` and carry `error.external_code`: the code the
deciding arm's `CODE JAQ` took from the body, or else the status. A record given up on under
`GIVE UP AFTER` is an `unavailable` error. The diagnostic identifies the emitter and safe reason,
including the numeric status and a code taken from the body. HTTP does not add a response-body
scope: no error arm can read the response body.

Message-error construction sees the original eligible input and the captured materialized-state
snapshot. With a codec, `partial_output` is the all-optional view of the attempted codec payload.
With `WITHOUT BODY`, `partial_output` is unavailable because there is no output schema. Error
routes preserve the source branch and use the emitter's declared flush policy. Error handling
cannot re-enter the same policy if constructing its error record fails.

Infrastructure failures, and answers the arms call `RETRY` or `MISCONFIGURED`, appear in emitter
status and runtime events while pending requests retain their acknowledgement leases. Retried
requests stay pending; only an `ON RESPONSE` arm that says `OK` makes an answer delivery success,
and no error arm converts a refused answer into one. Work abandoned when execution cannot continue
is a batch failure, which is always reported and refuses the work it held.

### Configuration changes

`SET METHOD '<method>'`, `SET PATH '<path>'`, `SET HEADERS { ... }` and `DROP HEADERS` change one
part of the request head in place. `SET ON RESPONSE … ON RESPONSE ANY …` restates the whole list of
arms, with `RESPONSE FORMAT` and `MAX RESPONSE SIZE` before them where an arm tests the body, so the
format, the bound and the arms change together. A complete `ALTER HTTP REQUEST EMITTER ... SET TO
... MODE ...` replacement restates the method, the path, the headers, the response rules, the mode
and the body selection. Each change is checked as `CREATE` checks it, and each uses
`ENTITY_PAUSE`. For this HTTP form, `SET TO` includes exactly one of `ENCODE USING` and
`WITHOUT BODY`, so a replacement never inherits an ambiguous body selection. `SET CLIENT` and
`SET ENCODE USING` retain their existing meanings; `SET ENCODE USING` selects codec-body mode, and
`DROP ENCODE` is rejected for HTTP because changing
to no body requires an explicit `WITHOUT BODY` replacement. A change in body mode must validate the
retained route clauses and error scopes together. Client-reference and body-selection changes also
use `ENTITY_PAUSE`; changes to a client's own definition retain the ordinary
configuration-entity lifecycle.

For example, this alteration moves the JSON emitter above to another path and adds a header:

```plexus,ignore
ALTER HTTP REQUEST EMITTER deliver_event
  SET PATH '/v2/events',
  SET HEADERS {
    'content-type' = 'application/json',
    'authorization' = CLIENT SECRET 'secret.api_token',
    'x-api-version' = '2'
  };
```

Its `INHERIT` clause remains in place. Replacing its body selection with `WITHOUT BODY` would fail
because it retains `INHERIT`. Similarly, selecting a codec with required fields for a bodyless
emitter fails because no construction initializes those fields. These operations do not add,
remove, or infer construction clauses. A change requiring different construction uses a complete
emitter replacement through `DROP` and `CREATE` in one transaction. Replacing the same emitter in a
transaction is one modification and retains the required drain, under the ordinary transaction
lifecycle.

An entity pause drains admitted work with the configuration that admitted it before installing
the replacement. If it cannot drain, the administrative operation fails under the existing
lifecycle contract; it does not send pending requests to the replacement destination. Changes
only to `FLUSH` remain dynamic. Changing source membership retains the domain-pause contract.

A permanently unavailable destination can therefore prevent a live alteration from draining.
An operator can restore that destination or stop the domain, change its configuration while
stopped, and restart under the existing source-recovery contract. Stopping does not preserve
pending HTTP requests. This is the same distinction between alteration and stopping described in
[Domains And Time](../src/domains-and-time.md).

Graceful shutdown stops intake, force-flushes pending records, and waits for HTTP completion within
the existing drain deadline. A timed-out drain does not acknowledge unresolved requests as
delivered. Prepared requests and retry state are volatile; restart recovery comes from an
acknowledged source's redelivery, with the usual risk of duplicates after ambiguous completion.

HTTP imposes no additional fixed request-body size limit. Encoded bodies retained for retry count
toward node memory pressure; `MAX BATCH SIZE` still measures logical payload bytes and is not a
bound on encoded HTTP body size. An answer the arms call `REFUSED AS DESTINATION LIMIT`, such as a
receiver's `413` under `ON RESPONSE 413 REFUSED AS DESTINATION LIMIT`, rejects the affected record.
One in-flight request, the envelope bounds above, `MAX RESPONSE SIZE` for a body an arm tests, and
the explicit request timeout bound each HTTP attempt without requiring an unbounded response-body
buffer.

`SHOW CREATE EMITTER` and formatting preserve the method, the path, the declared headers, the
response rules as written and the explicit body selection, a client secret as its reference.
Completion follows the HTTP clause order and offers only the applicable mode and body forms.
`DESCRIBE EMITTER` reports the HTTP client, the request head and the response rules on its
`options:` line, body selection, flush and retry policies, and the failure of a pending request:
an infrastructure failure or an answer the arms call `RETRY` as its transient error, and an answer
they call `MISCONFIGURED` as its misconfiguration, each with its status and any code an arm took
from the body. Existing output counters count a record once on successful delivery, not once per
attempt. Codec-body output byte counters keep the ordinary emitter payload accounting; a bodyless
delivery contributes zero output payload bytes. The request head and response bytes do not inflate
payload-byte counters. Request targets and header values never become metric labels.

## Relationship to optional emitter batching

An HTTP emitter publishes exactly one request per eligible record, so it has no batch container.
The optional `BATCH MAX MESSAGES <n> MAX SIZE <bytes>` clause of
[optional emitter batching](./emitter-batching.md) is not part of the HTTP emitter: a statement that
declares it on an HTTP emitter is rejected with a validation error naming the emitter, completion
does not offer it after an HTTP emitter, and `ALTER HTTP REQUEST EMITTER ... SET BATCH` on an HTTP emitter fails
the same way. `DESCRIBE EMITTER` reports `batch: none` for every HTTP emitter.

This leaves the batching contract unchanged. Its emitter matrix, its validation list, and its
qualification cover the sixteen emitters it names, and none of them gains or loses a form because the
HTTP emitter exists. The HTTP emitter still consumes the host machinery both contracts share: a
prepared request is a prepared payload with exactly one member, retained verbatim across local
retries and resolved once by its outcome.

## Acceptance criteria

Observable runtime criteria run through Plexus and an external HTTP receiver on both one-node and
three-node clusters.

1. A literal method and a path with a query reach the receiver with the declared headers and the
   exact codec bytes. Two records send the same head, each with its own body.
2. A request without a body reaches the receiver with zero content bytes and its declared headers.
   GET and HEAD are accepted only in this form.
3. A record filtered by route `WHERE` sends nothing. A record whose body the codec cannot encode
   sends nothing and reaches the error route with the original input and the attempted body.
4. An invalid or reserved method, an invalid path, a header written twice, an invalid or reserved
   header, a `CLIENT SECRET` the client does not hold or that is not a secret, a wrong client type,
   a missing timeout, and implicit sensitive leakage in the body refuse configuration. Explicit
   leakage permits the intended external value.
5. A literal header and a client secret reach the receiver as their exact UTF-8 bytes; inspection
   prints the secret's reference and never its value. Empty values and internal spaces remain
   valid. The committed header field-count and byte caps hold at `CREATE`, `ALTER` and
   `ALTER CLUSTER SET`.
6. Path normalization preserves encoded separators and query order. Absolute URLs, authority
   changes, malformed escapes, fragments, backslashes, and paths normalized to a leading `//` are
   refused at `CREATE` and `ALTER`. The target examples above produce their specified outcomes.
7. `200`, `202`, and `204` complete delivery under `ON RESPONSE 2xx OK`, and a `409` under
   `ON RESPONSE 409 OK`. A response body that stalls after headers the arms call `OK`
   cannot delay that completion or trigger a duplicate request. Malformed or excessive final headers
   fail the attempt even when the status is `200`.
8. A flush containing several records delivers its first record, receives `503` or `429` for the
   next, then retries only the pending request. Its head and body remain identical.
9. Physical timeout, connection loss and each status the arms call `RETRY` retain work and expose
   a transient failure, and a status they call `MISCONFIGURED` retains work and shows the emitter
   misconfigured. `Retry-After` seconds and dates extend the delay; invalid values
   do not. Domain acceleration does not shorten these physical waits.
10. A status the arms call `REFUSED` or `REFUSED AS DESTINATION LIMIT`, a redirect the client does
    not follow included, reaches the configured message-error route with safe diagnostics, its
    status as `error.external_code` and the original branch. Other records continue after error handling.
    Redirects a client does not follow cause no request to their `Location`.
11. HTTPS trust, hostname verification, and mounted client certificates follow the declared
    configuration. An invalid certificate never produces an acknowledged request.
12. Interleaved branches and multiple eligible source relays retain independent collection and
    bodies; error routes obey the exact parametrizer contract.
13. Create, inspect, canonical formatting, and ALTER preserve the request head and body mode, and
    `SET METHOD`, `SET PATH`, `SET HEADERS` and `DROP HEADERS` change the head in place. Invalid
    body-mode replacements leave the active emitter unchanged. A successful replacement drains
    requests under their admitted configuration. A transactional emitter replacement validates its
    complete construction and request head before activation.
14. A graceful drain completes eligible requests; a forced ending leaves unresolved attached work
    for the source's recovery contract. The tests demonstrate the permitted duplicate after an
    endpoint applies a request whose successful response is lost.
15. An arm with a `WHERE JAQ` test judges an answer by its body in the declared `RESPONSE FORMAT`.
    A body that passes the test decides the arm's outcome, and the arm's `CODE JAQ` code replaces
    the status as `error.external_code` of a refusal, appears in `DESCRIBE EMITTER` for `RETRY` and
    `MISCONFIGURED`, and stays in the error of a record given up on. A body above
    `MAX RESPONSE SIZE` or not in the format refuses its record as `limit` or `codec`. A body that
    falls silent is reported within `idle_timeout_ms` and its record is sent again. An answer an
    earlier arm decides by its status is judged without its body. The body counts toward the node's
    held memory until the arms judge it. `CREATE` and `ALTER` refuse body rules that do not fit
    together and programs that do not compile, naming the arm.
