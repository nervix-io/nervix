# Database Client Connection Pools

Database clients declare how many connections Nervix may open for them. The pool-capable client
types are `POSTGRES`, `MYSQL`, `MONGODB`, and `REDIS`. Every client of those types states both a
minimum and a maximum connection count as part of its definition.

The four client types above use `POOL SIZE` to control connections. `HTTP` and `CLICKHOUSE`
clients can limit active requests with [`MAX REQUESTS`](#limiting-active-requests), and `BIGQUERY`,
`ELASTICSEARCH` and `SNOWFLAKE` clients must. Other client types use their transport's connection
policy. [ClickHouse connections](#clickhouse-connections) describes how a ClickHouse emitter reuses
its connections.

## Declaring the bounds

The clause is required, with its two bounds in this order, immediately after the client name and
before an optional resource mount:

```plexus,ignore
CREATE [IF NOT EXISTS] POSTGRES|MYSQL|MONGODB|REDIS CLIENT <name>
  POOL SIZE MIN <minimum> MAX <maximum>
  [MOUNT <resource> VERSION <n>|LATEST]
  CONFIG { <connector configuration> };
```

```plexus
CREATE POSTGRES CLIENT postgres_main
  POOL SIZE MIN 2 MAX 8
  CONFIG {
    addr = 'postgresql://USER:PASSWORD@HOST:5432/DATABASE?sslmode=verify-full'
  };

CREATE REDIS CLIENT redis_main
  POOL SIZE MIN 1 MAX 4
  MOUNT dev_tls VERSION 1
  CONFIG {
    addr = 'rediss://USER:PASSWORD@HOST:6379/0',
    tls_ca_file = '{{ dev_tls }}/ca.pem'
  };
```

`MIN` is the number of established, usable connections the pool maintains while it has local
users. It counts idle and checked-out connections together; it does not reserve that many idle
connections in addition to active ones. `MAX` is the ceiling on connections Nervix manages for the
client, counting connections being established or retired as well as those in use.

A minimum of zero allows the pool to become empty while it is idle. Equal positive bounds request a
fixed maintained size. A maximum of 1 is an ordinary bound, not a special case.

## One pool per client, per domain, per node

A pool belongs to one named client in one domain on one physical Nervix node. Every local emitter
of that client borrows from the same pool, so adding emitters does not add capacity and the bounds
describe the node's connections rather than each emitter's. Two separately named clients have
separate budgets even when their addresses match, and clients in different domains do too.

A pool is materialized only when the node has a local user that needs pooled operations.
Registering a client, or replicating its definition to a node with no local user, opens no
connections. When startup is cancelled while a writer waits for the pool to open, the writer gives
up its claim. Other writers keep their own claims while starting or running. When the last writer
leaves, Nervix closes the pool and releases its resource mounts.

Placement therefore decides how many pools exist. A client with `POOL SIZE MIN 2 MAX 8` and local
users on three nodes maintains six connections cluster-wide and may reach 24. The bounds are not a
cluster-wide database quota, and capacity planning must also account for separately named clients
and other applications using the same database.

Before a Postgres emitter starts, the node's shared pool service gives it a lease on its named
client's pool. The lease keeps the pool available while the emitter runs, including between
writes and during retries. Each insert checks out a connection from that pool when it needs one.
If the pool cannot open, `DESCRIBE EMITTER` reports the client and the cause of the startup failure.
The host tries again for a transient failure under the emitter's `RETRY POLICY`.

Before a MySQL emitter starts, the node's shared pool service gives it a lease on its named
client's pool. The first local emitter causes the service to open the pool and validate one
authenticated connection, even with `MIN 0`. Other local emitters of that client share the pool
and its connection limit. A running emitter keeps its lease between writes and while it retries a
write.
If the pool cannot open, `DESCRIBE EMITTER` shows the client and the cause, such as a connection
timeout. The host retries a transient startup failure under the emitter's `RETRY POLICY`.

A Redis pool is opened by the node and lent to the client's emitters; a Pub/Sub ingestor of the
client borrows nothing from it. The node opens the pool for the first local emitter that starts,
before that emitter opens, with the client's rendered configuration and mounted files, and
establishes `MIN` connections. With `MIN 0` it contacts no Redis server until a publish needs a
connection. An emitter keeps the pool it was lent for as long as it runs, its retries included, and
opens no connection of its own. When the pool cannot open, the emitter that asked for it does not
open either: `DESCRIBE EMITTER` shows the reason, such as a TLS file that cannot be read or a
certificate that names another host, and the node opens the pool again on that emitter's
`RETRY POLICY`. [Redis Pub/Sub](emitters.md#redis-pubsub) describes how each command connection is
resolved and secured, and [what a login Redis refuses means](emitters.md#redis-answers-and-outcomes).

The pools of a MongoDB client are its driver's own, one for each server, inside the one driver
client the node opens for the named client and lends to its local emitters. The node opens that
client for the first local emitter that starts, before that emitter opens, with the client's
rendered configuration and mounted files: it prepares the private identity file a client's
`tls_cert_file` and `tls_key_file` become, builds the driver's client with `POOL SIZE` as the bounds
of each server's pool, and asks the deployment for one `ping`, so opening the client contacts
MongoDB whatever `MIN` is. An emitter keeps the client it was lent for as long as it runs, its
retries included, and opens none of its own. If the client cannot open, `DESCRIBE EMITTER` reports
the client and the cause of the startup failure, and the host tries again for a transient failure,
such as a deployment that does not answer the `ping`, under the emitter's `RETRY POLICY`.
The private identity file remains available until the shared client's last handle is released.
The node's executor then removes the file, including when opening the client fails or is cancelled.
Node shutdown waits for this cleanup after its emitters have stopped.
[MongoDB](emitters.md#mongodb) describes the client's address, database and TLS files.

## Borrowing and waiting

A borrower holds a connection only while it performs an external operation or its necessary
metadata work. For Postgres the unit is one bounded insert: the metadata lookup of a write runs on
its first insert's connection, and an insert the database refuses for one of its rows writes those
rows one at a time on the same connection before returning it. MySQL likewise keeps one connection
for a bounded insert and the isolation of any rows it refuses. For Redis the unit is one publish
and its response. For MongoDB the driver checks a connection out for each insert or bulk-write
command and returns it when the command answers. A flush containing several inserts releases
capacity between them so
other emitters can make progress. An emitter waiting out a flush interval or a retry backoff holds
no connection at all.

A Postgres or MySQL insert keeps its connection until the insert and any row isolation complete or
fail, so isolating a rejected row never waits for the pool a second time, whether other emitters
of the client queue for the same connections or the pool would have to open a new one. The host
handles the per-record outcomes when the write completes, including any later inserts in it. An
infrastructure failure during isolation leaves the interrupted row and the unanswered suffix for
retry, preserving the outcomes already returned for earlier rows.

When capacity is exhausted the operation waits, and that wait applies backpressure through the
emitter's existing bounded input and flush buffers. A full pool is a waiting state rather than a
failure: `DESCRIBE EMITTER <name>;` reports

```plain
status: WAITING
detail: waiting for a connection from client 'postgres_main' for 3s
```

Postgres, MySQL and Redis grant a place before starting the driver's timed checkout. Waiting in
line for a place uses no checkout time and pauses the emitter's `GIVE UP AFTER` clock. `WAITING`
covers both the line and a pending checkout. The status clears when the checkout succeeds, fails
or is cancelled. Completed waits contribute to `nervix_emitter_pool_waits_total` and
`nervix_emitter_pool_wait_seconds_total` for that emitter.

MongoDB emitters report `WAITING` while the driver's checkout for an insert or
bulk write remains pending. They exclude that observed wait from `GIVE UP AFTER`. The driver
reports checkout as one interval and may open a connection during it. Server selection and the
reply to the command are separate. The driver's connection deadline applies throughout its
connection work as described below.

An acquisition timeout, an inability to connect, or the loss of a connection is an infrastructure
failure instead, and follows the emitter's retry policy; work it ends is reported as a batch
failure.

A Postgres client's `pool_acquire_timeout_ms`, 30 seconds by default, starts when the request has a
place. It bounds opening or testing the connection the pool hands over, including name resolution,
TLS and authentication. The pool tries again by itself to open a connection the server refuses, by refusing
the TCP connection or answering SQLSTATE `53300` (`too_many_connections`) or `57P03`
(`cannot_connect_now`): after 10 ms, then twice as long each time, at most a fifth of what remained
of the bound at its first try, until the bound has passed. Any other failure to connect ends the
checkout at once. A refused open wrote no request, so the retry resends nothing. The bound is
independent of how long an accepted query then runs. A checkout that runs out of it reports
`checking out a Postgres connection did not finish within pool_acquire_timeout_ms` with the bound,
then the emitter retries on its policy. Opening the pool takes the same bound to establish `MIN`
connections, retrying a refused open the same way, and another for its first checkout, which opens
one where `MIN` is zero. Its separate optional `timeout_ms` bounds every catalog query and INSERT
response after checkout, with the same bound installed as PostgreSQL's `statement_timeout`. Each
isolated INSERT has its own budget; a local timeout closes the interrupted connection instead of
returning a pending response to the pool. See the [Postgres emitter contract](emitters.md#postgres)
for its range and retry semantics.

Returning a healthy Postgres connection starts a separate driver health probe, which keeps the
pool permit until the peer answers. That probe has no deadline; neither `pool_test_before_acquire`
nor `timeout_ms` bounds it. A completed INSERT therefore does not establish that its connection is
available for another borrower. Once Nervix grants a new borrower a place, the driver may still
be testing a returned connection. The borrower's `pool_acquire_timeout_ms` bounds that checkout.
The interrupted-query close path keeps the separate five-second
driver bound declared in the [connector contract](connector-contract.md#database-emitters).

MySQL uses `pool_acquire_timeout_ms`, 30 seconds by default, for each checkout after a place is
granted, including connection establishment and authentication. Its optional `timeout_ms` also bounds each checkout, initial
validation, preparing the insert and reading the table's columns in the emitter's table check, and
each insert as separate operations. When both checkout bounds apply, the shorter one wins and the
diagnostic names its key and duration. The minimum keeper uses that same checkout bound. Omitting
`timeout_ms` leaves validation after checkout, the table check and inserts without an operation
deadline; checkout remains bounded. Each isolated row's insert receives its own operation bound,
so neither key is a deadline for the entire flush or its retries. See the
[MySQL emitter contract](emitters.md#mysql) for insert sizing, TLS identity and exact value bindings.

A Redis publish first waits for a place, then checks its connection out within the client's
`connect_timeout_ms`, 30 seconds by default. The same key bounds opening each new command
connection: a checkout that runs out of it reports `checking out a Redis command connection did not
finish within connect_timeout_ms` with the bound, or the login, database selection or `PING` Redis
refused, as [Redis answers and outcomes](emitters.md#redis-answers-and-outcomes) describes. Every Redis
checkout tests the connection it hands over with a `PING`, which Redis must answer within the
`timeout_ms` set in the client's `EMITTER` block, with a default of 500 ms. The same deadline
applies to the `PUBLISH` that follows. The pool closes a connection that fails the test and takes
another idle connection or opens a new one within the checkout deadline.
A new connection is open once Redis has answered its login, its database selection and a first
`PING`. The pool tries again by itself to open a connection that failed, one Redis refused included,
after 400 ms and then twice as long each time, at most half of `connect_timeout_ms`, and stops at the first failure after
`connect_timeout_ms` has passed since its first try; a checkout that ends without a connection fails
its publish once, for the emitter's `RETRY POLICY` to try again. No key turns the test off, as a
Postgres client's `pool_test_before_acquire` does. Because Redis must answer the test first, every
publish waits for its connection, if only for one round trip, even while other connections sit
idle. `DESCRIBE EMITTER` can therefore show a healthy emitter as `WAITING`, and
`nervix_emitter_pool_waits_total` counts one wait for each checkout.

A MongoDB write has only its driver's deadlines: server selection ends after
`serverSelectionTimeoutMS`, 30 seconds by default, and opening a connection's TCP and TLS session
after `connectTimeoutMS`, 10 seconds by default, both set in `addr`. The wait for a pooled
connection, the connection handshake and each command's answer have no deadline. The driver
implements neither `waitQueueTimeoutMS` nor `socketTimeoutMS`, so setting them in `addr` bounds none
of these waits.

## What each bound counts

| Client type | Scope of `POOL SIZE MIN M MAX N` on one Nervix node |
| --- | --- |
| `POSTGRES` | Maintain M usable connections and allow at most N across all local users of the named client. |
| `MYSQL` | Maintain M usable connections and allow at most N across all local users of the named client. |
| `REDIS` | Maintain M usable command connections and allow at most N across all local publishers. Each Redis Pub/Sub ingestor owns one dedicated subscription connection that is never drawn from, returned to, or charged against the command pool. |
| `MONGODB` | Maintain M and allow at most N application connections independently for each ready MongoDB server, shared by all local users. Monitoring connections are driver-owned and counted separately. |

A Redis client used only by ingestors still declares both bounds but materializes no command pool
until a local publisher needs one. Consequently a client with `POOL SIZE MIN 1 MAX 4`, one local
publisher and two local Pub/Sub ingestors maintains one command connection, whether its publisher
is idle or publishing, and may use up to six Redis connections in total: four command connections
and two dedicated subscription connections.

## How each client type keeps its minimum

Every pool-capable client type keeps `MIN` by the same rule: the connections its local users have
checked out count toward it together with the idle ones, a pool below it opens the ones it is
missing, and a pool at or above it opens another only for a borrower that finds no connection
idle, up to `MAX`. The drivers count their own minimums differently, so Nervix supplies what a
driver leaves out:

| Client type | The driver's own minimum | What Nervix adds |
| --- | --- | --- |
| `POSTGRES` | Counts every connection the driver holds, idle or checked out. The driver opens it with the pool and replaces a connection it closes at a lifetime or after a failure when the pool would otherwise fall below it. | Nothing. |
| `MYSQL` | A retention floor only: the driver keeps up to that many idle connections once they are returned, and never opens one to reach it. | The shared pool service runs one maintenance task per pool when `MIN` is positive. Each pass checks connections out one at a time, holding each, until the pool's established connections, the ones emitters hold included, reach `MIN`, and then returns them. The pool hands over its idle connections first and opens one for each checkout it has none idle for, so the task opens exactly the missing ones. |
| `MONGODB` | Counts every application connection to a server, available, being established or checked out. The driver populates each ready server's pool up to it in the background. | Nothing. |
| `REDIS` | Counts idle connections only, so every checkout would make the driver open another beside the connection in use, up to `MAX`. Nervix does not use it. | Opening the pool establishes `MIN` command connections. Whenever the pool closes one, Nervix counts the connections still established, the ones publishers hold included, and has the pool open the missing ones. |

For Redis, opening the pool establishes each of its `MIN` connections within the client's
`connect_timeout_ms`. A connection that cannot be opened fails the open with its cause, and the node
opens the pool again on the `RETRY POLICY` of the emitter that asked for it. When the pool later
closes a connection, at a lifetime or after a failed `PING`, Nervix brings it back to `MIN` at once.
If Redis cannot be reached then, each attempt waits up to `connect_timeout_ms` and the next follows
as soon as it ends, while a publisher that finds no connection idle still opens one for itself.

For MySQL, the pool service runs one maintenance task while a pool with a positive minimum has
local users. It waits `pool_maintenance_interval_ms` before its first pass and after each
completed pass. The default is one second. Each checkout in a pass has its own acquire budget.
A failed checkout ends the pass and returns the connections it held. The next pass tries again
after the configured interval. An emitter can still open a connection through the pool when it
finds none idle. The service stops the maintenance task when the final lease is released.

## Connection lifetimes

A `REDIS` or `POSTGRES` client declares how long its pool keeps a connection, with two Nervix-owned
`CONFIG` keys that `CREATE CLIENT` validates:

| Key | Default | What it limits |
| --- | --- | --- |
| `pool_idle_timeout_ms` | `600000`, 10 minutes | How long a connection may sit idle in the pool |
| `pool_max_lifetime_ms` | `1800000`, 30 minutes | How old a connection may become |

Each takes a positive whole number of schedulable milliseconds. A connection that has reached its
maximum lifetime is closed when the publish or insert that borrowed it returns it, or at the pool's
next check while it is idle, so a lifetime never interrupts an operation. A connection idle for
`pool_idle_timeout_ms` is closed at the next check, including one the pool keeps for `MIN`; the pool
then opens connections again to keep `MIN`, so a quiet client renews its minimum instead of holding
the same connections indefinitely.

A Redis pool checks its idle connections against both lifetimes every 30 seconds, its driver's
interval, so an idle connection closes up to 30 seconds after it reaches either lifetime. A Postgres
pool checks them as often as the shorter of its two lifetimes, so an idle connection closes up to
that long after it reaches either one, and a borrower may be handed an idle connection past its
lifetime until that check runs.

Set `pool_idle_timeout_ms` below the idle limit of a proxy or managed endpoint in front of the
server, and `pool_max_lifetime_ms` below any forced reconnection interval, so the pool retires a
connection before the endpoint drops it. A replacement connection resolves `addr` again. Neither key
affects a Redis Pub/Sub ingestor's dedicated subscription connection, which its client's
`idle_timeout_ms` governs.

```plexus
CREATE REDIS CLIENT redis_edge
  POOL SIZE MIN 1 MAX 4
  CONFIG {
    addr = 'redis://HOST:6379/0',
    pool_idle_timeout_ms = '240000',
    pool_max_lifetime_ms = '900000'
  };
```

`DESCRIBE CLIENT redis_edge;` reports both keys:

```plain
client: redis_edge
connector: REDIS
config:
addr: redis://HOST:6379/0
pool_idle_timeout_ms: 240000
pool_max_lifetime_ms: 900000
```

A client that omits a key reports its default, marked `(default)`, such as
`pool_max_lifetime_ms: 1800000 (default)`. `SHOW CREATE CLIENT` reports only the keys the client
was declared with.

A `POSTGRES` client also declares whether a checkout tests the connection it hands over:

| Key | Default | What it sets |
| --- | --- | --- |
| `pool_test_before_acquire` | `true` | Whether a checkout tests an idle connection with one round trip before handing it over |

With `true`, a checkout that finds the connection closed replaces it within
`pool_acquire_timeout_ms`, and the write never sees it. With `false`, a checkout saves that round
trip, and a connection the server or a proxy closed reaches the write that borrowed it, which fails
as a transient error and retries on its emitter's policy. Either way the pool tests a connection
again when it is returned, and closes one that fails. A newly opened connection is not tested
first. The test of a returned connection has no deadline: a server that stops answering keeps that
connection, and its place within `MAX`, until the server answers or the connection breaks, so once
every place is held this way a checkout waits out `pool_acquire_timeout_ms` and the write retries
on its emitter's policy.

```plexus
CREATE POSTGRES CLIENT postgres_behind_proxy
  POOL SIZE MIN 1 MAX 8
  CONFIG {
    addr = 'postgresql://USER:PASSWORD@HOST:6432/DATABASE?sslmode=verify-full',
    pool_idle_timeout_ms = '240000',
    pool_max_lifetime_ms = '900000'
  };
```

Every catalog query and insert of a Postgres emitter runs as a named prepared statement, which the
driver prepares once on a connection and keeps for it, up to the URL's `statement-cache-capacity`,
100 by default. A connection pooler between Nervix and the server must therefore keep a session's
prepared statements: pool by session, or by transaction only where the pooler supports
protocol-level prepared statements. Behind a pooler that does not keep them, a write that reuses
a statement can fail with SQLSTATE `26000`, which the emitter retries on its policy.

A `MYSQL` client declares its pool policy with these Nervix-owned keys:

| Key | Default | Meaning |
| --- | --- | --- |
| `pool_acquire_timeout_ms` | `30000`, 30 seconds | One checkout after a place is granted, including opening and authentication |
| `pool_idle_timeout_ms` | `0` | Idle lifetime above `MIN`; zero immediately retires returned connections above `MIN` |
| `pool_max_lifetime_ms` | Omitted: no maximum age | Maximum connection age, a positive whole number of seconds written in milliseconds |
| `pool_maintenance_interval_ms` | `1000`, one second | Delay before and between the minimum keeper's passes |

Acquire and maintenance intervals are positive schedulable milliseconds. Idle lifetime accepts
zero or positive schedulable milliseconds. Maximum age must be a positive multiple of 1000:
`1000` requests one second, while `1001` is refused at `CREATE`, rather than truncated by the driver.
The same schedulable-duration ceiling applies to all four keys.

A maximum-age connection is retired when the driver checks it for reuse, when it is returned, or
at an idle scan. An active insert is allowed to finish. The driver's idle scan retains its
30-second interval, independently of the minimum keeper's interval, so an idle connection can
remain until that scan observes its expiry. Absolute age can retire a connection kept for `MIN`;
the keeper restores the missing connections on its next pass. Idle lifetime alone preserves the
minimum. These defaults preserve the driver's immediate retirement above `MIN` and disabled
maximum age, while giving every checkout an explicit default deadline.

`DESCRIBE CLIENT` shows effective values and marks omitted defaulted keys `(default)`;
`SHOW CREATE CLIENT` retains only authored keys. For example:

```plexus
CREATE MYSQL CLIENT mysql_edge POOL SIZE MIN 1 MAX 4 CONFIG {
  addr = 'mysql://USER:PASSWORD@HOST:3306/DATABASE',
  pool_acquire_timeout_ms = '1500',
  pool_idle_timeout_ms = '60000',
  pool_max_lifetime_ms = '900000',
  pool_maintenance_interval_ms = '1000'
};
```

## Accepted values

Both values are unquoted decimal integers written directly in the statement.

| Bound | Accepted range |
| --- | --- |
| `MIN` | 0 through 4,294,967,295 |
| `MAX` | 1 through 4,294,967,295 |

The minimum must not exceed the maximum. The clause appears exactly once and carries each bound
once, and neither count takes a unit, an expression, a template, an unlimited value, or an implicit
default. A statement that omits the clause or a bound, writes the bounds in the other order,
repeats one, places the clause after `MOUNT`, or gives a count outside its range is rejected where
it is read, before any client exists. The diagnostic points at the rejected text and never prints a
credential or a complete connection address.

## Bounds and connector configuration

The generated [Connector Capabilities](connector-capabilities.md#clients) reference lists every
client kind's declared pooling and CONFIG owner class. A driver's pass-through keys and the
Nervix-owned keys keep their respective entity contracts.

The bounds are structured client configuration, independent of the connector's string-valued
`CONFIG`. Endpoint, authentication, database, TLS, and supported session options continue to belong
to `CONFIG`. Connection-pool sizing is declared only through the `POOL SIZE` clause. Native
connector options for connection establishment, idle lifetime, and operation timeouts stay in
`CONFIG` and do not restate either bound.

For MySQL, `CREATE MYSQL CLIENT` refuses reserved sizing keys in standalone `CONFIG` and in the
decoded `addr` query, without regard to ASCII case: `maxpoolsize`, `max_pool_size`, `minpoolsize`,
`min_pool_size`, `pool_max`, `pool_min` and `pool_size`. The standalone keys are listed in the
[MYSQL client key reference](connector-capabilities.md#mysql-client), including the pool-policy
keys above, `addr`, `timeout_ms` and TLS identity files. Driver URL options pass the driver's
offline parser. Nervix builds the driver's pool options from the declared bounds and policy,
so URL pool options are replaced, including `inactive_connection_ttl`, `ttl_check_interval`,
`abs_conn_ttl` and `abs_conn_ttl_jitter`. The driver's separate `conn_ttl` URL option is retained: it sets an
expiry threshold, in seconds, for time since a connection's last I/O (`0` disables this check).
When omitted, that check uses the server's `wait_timeout`.

Both counts are strongly persisted with the rest of the client definition, and
`SHOW CREATE CLIENT <name>;` reports them in the declared order:

```plain
CREATE POSTGRES CLIENT postgres_main
  POOL SIZE MIN 2 MAX 8
  CONFIG {
    addr = 'postgresql://USER:PASSWORD@HOST:5432/DATABASE?sslmode=verify-full'
  };
```

## Changing a bound

Change pool bounds with `DROP CLIENT` and `CREATE <CONNECTOR> CLIENT` in one transaction.
A client that runtime entities reference is replaced together with them under the existing
transactional quiesce contract. Use
[`ALTER <CONNECTOR> CLIENT`](plexus-overview.md#altering-client-settings) for individual `CONFIG` entries.

## ClickHouse connections

Each running ClickHouse emitter opens and reuses its own HTTP connections from the named client's
configuration. A `CLICKHOUSE CLIENT` can set `MAX REQUESTS` to share a request limit across its
local emitters. Connection counts and idle lifetimes are still managed by each emitter.

An emitter sends one insert at a time, and an insert uses one connection until ClickHouse answers
it, so an emitter uses one connection at a time, also while it writes the rows of a refused insert
again one by one. A connection an insert finishes with stays open for the emitter's next insert
until it has been idle for the client's `pool_idle_timeout_ms`, 2000 milliseconds unless the client
sets it, and is closed after that. The client keeps idle connections without a count limit, and the
next insert that finds none opens a new connection, resolving the host again. `tcp_keepalive_ms`,
60000 milliseconds unless the client sets it, starts TCP keep-alive probes on a connection that has
been idle that long. `timeout_ms` bounds each insert, its connection included; none of these keys
bounds how many connections an emitter opens over time. [Emitters](./emitters.md#clickhouse)
describes the client's keys.

## Limiting active requests

Set `MAX REQUESTS` on an `HTTP` or `CLICKHOUSE` client to limit concurrent requests per named
client, per domain, per Nervix node. The clause goes after the name and before an optional `MOUNT`.
It takes a positive whole number as large as 4,294,967,295. Omit it to leave concurrent requests
uncapped. A `BIGQUERY`, `ELASTICSEARCH` or `SNOWFLAKE` client always sets it.

```plexus
CREATE HTTP CLIENT partner MAX REQUESTS 2 CONFIG {
  endpoint = 'https://partner.example.com',
  timeout_ms = 5000
};
ALTER HTTP CLIENT partner SET MAX REQUESTS 4;
DESCRIBE CLIENT partner;
```

The limit is shared by all local emitters of the named client, including work from different
branches of a graph. Queries through the same client share that limit too. Give query and emitter
traffic different client names to give each its own budget, even if both use the same service.
The limit counts active requests. Idle connections can stay open for reuse.

When every place is busy, the next request waits in arrival order. Its request deadline starts
when it gets a place. The wait also pauses the emitter's `GIVE UP AFTER` clock. A redirect stays
within the original request's place and deadline. A ClickHouse insert holds a place until its
result is known. Further inserts, including those used to isolate a rejected row, take their own
places. A Snowflake insert holds one place until its outcome is known, together with the requests
that ask whether it has finished or cancel it. The check of a Snowflake table holds one place for
all of its requests.

`DESCRIBE CLIENT` shows the configured limit and the answering node's current counts in use and
waiting. `SHOW CREATE CLIENT` preserves the clause. A committed `SET MAX REQUESTS` installs the new
limit through the [configuration change lifecycle](control-plane.md#alter-lock-and-quiesce-classification).
