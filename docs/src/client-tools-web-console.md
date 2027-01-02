# Web Console

*Plexus, the Nervix graph definition language.*

Every Nervix node serves a browser console. It combines a live drawing of the running execution
graph with a Plexus command line, so the same session can be used to read a graph and to change it.

![The Nervix web console: entity sidebar, live execution graph, and Plexus REPL](images/console-overview.png)

## Opening The Console

The console is served by the node itself; nothing extra is deployed. It listens on `0.0.0.0:47420`
by default and is served under `/console/`, with `/` and `/console` redirecting there:

```text
http://127.0.0.1:47420/console/
```

Change the address with `--web-console-listen-addr` or `NERVIX_WEB_CONSOLE_LISTEN_ADDR`. The
published ports differ by installation method: see [Docker](installation-docker.md) and
[Kubernetes Operator](installation-kubernetes.md).

To serve HTTPS, configure `--web-console-https-listen-addr`, `--web-console-tls-cert`, and
`--web-console-tls-key`. Set `--web-console-advertise-addr` to the client-reachable HTTPS host and
port on each node; leader redirects then advertise HTTPS and the console reconnects over `wss`.
Without an explicit advertise address, the HTTPS listen address is used. The certificate must be
trusted by the browser and cover that host. After replacing its files, send the node SIGHUP: it
[reloads its files](node-file-reload.md) and serves the new certificate to every
later connection, without a restart.
These options configure the console independently of the native session listener's TLS options.

Opening the console on a follower works when the leader advertises a browser-reachable console
URL. The console follows that redirect, reconnects there, and reports which node it reached:

```text
connected to leader 'node-2'
```

The console reports the leader each time its session connects, so the notice appears again when
the session reconnects: after a lost connection, after a reply that breaks the session contract, or
after a leader change. During a leader change the node that led keeps the console's session open
until it knows which node won, then sends the console straight there, and the console goes at once.
A reconnect restores the selected domain, its clock, and the subscriptions the server had
acknowledged. It then attaches any open transaction before repeating pending commands under their
original execution references, all but an [`UPDATE ... STATE`](#the-plexus-repl) that was already sent.
A tab can end during restoration if the new session finds that its relay was removed or changed.
[Subscribing To A Relay](#subscribing-to-a-relay) describes what the tab shows.

The browser page stays at the URL you opened, while its session and upload requests follow the
leader's advertised console URL. Later reconnects keep using that destination until another
redirect changes it. While the node it reached knows no leader, or does not know the leader's console
URL yet, the console stays connected there and holds what needs the leader until the node names one.
It prints a topology notice when its session opens without a leader, and when a command you submit has
to wait for one. It reports the same reason once and prints another notice if the reason changes. Once
the console reports a successful connection, a later interruption can show the same notice again.
Configure each node's advertised console address so the browser can reach it after a leadership
change.

### How The Console Paces Itself

The browser has no command line, so the node that serves the console declares how it waits and
retries, as the node capabilities of [Web Console Pacing](node-settings.md#web-console-pacing).
Every console WebSocket's opening announces them, with the node's
`--session-snapshot-interval` and the cluster's committed `COMMAND_RETRY_VALIDITY`. The console
follows the pacing of the last opening it read and keeps it across reconnects; before its first
opening it uses each value's declared default.

- A lost connection is opened again after `--web-console-retry-backoff`, 250 milliseconds by
  default, and each further failed attempt doubles the wait up to `--web-console-retry-max-backoff`,
  five seconds by default. A connection that opened starts that sequence again.
- A redirect to the leader's console is followed at once. One that leads back to a console the
  session already reached since it was last served or last waited takes that wait first, so two nodes
  that disagree about the leader for a moment cannot send the console back and forth without a pause.
- When a connection fails before it opens, the console asks `GET /console/auth` whether the
  credentials are still accepted, and waits `--web-console-connect-timeout`, three seconds by
  default, for the answer. A slow or failed answer keeps the credentials for the next attempt.
- The REPL asks for completions once typing pauses for 50 milliseconds, so a burst of keystrokes
  sends one request.

### What Ends The Console's Waits

The console waits for an event wherever something can tell it that the wait is over. A pause of its
own remains only where nothing can:

| What waits | What ends the wait |
| --- | --- |
| The session, while no credentials are accepted | You sign in. |
| A session whose connection was lost, or whose page cannot read its own address yet | A pause of the retry backoff: neither a node that does not answer nor the browser announces anything. |
| A command, an inspection or the session's transaction, while no leader is known | The node says that it leads now, or redirects the console to the leader. |
| A command whose outcome is unknown, or whose leader may not have confirmed its lease | The same events, the end of the connection, or a pause of the retry backoff: nothing announces that the outcome was recorded or the lease confirmed. |
| A resource upload the server could not decide as the leader | The session names a leader, or, while it knows of one, a pause of the retry backoff. |
| A restore or a download that was answered without a leader | The session names a leader, or, while it knows of one, the restoration backoff. It ends with the restore's retry validity or the archive's retention. |
| A restore that is still applying, a transfer whose connection failed, or a download whose archive's node has no known console address | The restoration backoff, or the session naming a leader, whichever comes first. |
| A subscription tab whose restoration was refused | What its refusal names: the server's announcement that it can be opened, the end of the session's transaction, or a pause of the restoration backoff when nothing announces the cause. |
| A restore whose connection is full | The console looks again every 10 milliseconds: the browser reports the queued bytes only when asked. |

The clock, the reconnect countdown of a graph node and the feed's `STALE` label are redrawn on timers
because time itself changes what they show. A page whose tabs, commands and transfers wait for nothing
runs no timer for them.

## Signing In

Without credentials in the URL the console shows a login form for a registry user. Automation and
bookmarks can supply `?auth=<base64(user:password)>`, with the token URL-encoded. The browser app
reads credentials from that query parameter or the login form. An `Authorization: Basic` header
authenticates the server's console requests, but supplying it when loading the page does not sign
the browser app in; the page still shows its login form.

The query parameter puts the encoded login token into browser history, bookmarks, screenshots, and
server access logs, so prefer the interactive login form over HTTPS (`--web-console-https-listen-addr`)
for anything beyond a local cluster.

In the browser REPL, commands that enter a user password position (valid, unfinished, malformed, or
mixed) are omitted from `ArrowUp` command history, echoed in the terminal with `<redacted>` instead
of the password, never persisted across page reloads or browser storage, and never sent raw in
autocomplete requests. Error diagnostics redact password spans or omit the source excerpt when the
password boundary cannot be recovered.

Use **Sign out** in the top bar to end the console's authenticated session explicitly. Signing out
or losing authentication returns the page to the sign-in form, closes any open subscription tabs,
dialogs, and the Users panel, discards transient drafts and sensitive form values, and never
restores a former account's views or transfers pending operations to a different login.

## Layout

The console is one screen with three regions:

- the **sidebar** on the left: the domain selector, live throughput for the selected domain, and
  the domain's entities grouped by kind — schemas, wire schemas, codecs, resources, clients,
  vhosts, and endpoints — each with a **labels** button that opens its
  [labels](#entity-labels)
- the **execution graph** in the upper right
- the **REPL** below it, which also hosts any relay subscriptions you open

The top bar carries the websocket connection state, the node panel, the global **Create** menu, the
**Users** button, the **Labels** button, the **Backups** button, the domain lifecycle button, the
selected clock state, the **Sign out** button, and the theme picker. The
clock panel below the domain selector shows the selected domain's clock in detail.

### Following cluster events

The **Events** button beside the connection state counts the cluster events the console has
received, and opens the node panel that lists them, newest first. They are the membership and
leadership notices of the node the console is connected to: a node that joined, left or restarted
as a new incarnation, the node's Raft transitions, and the membership operations it proposes while
it leads. A membership event repeated within one session is shown once with its count, for example
`node 'node-3' left ×2`. The panel keeps the events of earlier sessions after a reconnect, up to its
newest 256 entries; the count on the button keeps every event received.

```text
node 'node-3' joined (incarnation 1793845627114630656)
node 'node-3' left
raft transition: state=Follower leader=node-2 term=3 last_log_index=41 last_applied=41
```

These events never enter the REPL transcript. Runtime and control-plane failures and committed
cluster-parameter revisions still appear there as notice lines, beside the command outcomes.

The server-supplied notice kind selects the panel or transcript; its message is display text.
Creating a model, starting a domain or changing subscription interest alone adds no membership
event. The command's own outcome reports its completion. The
[session protocol](./client-session-protocol.md#what-a-session-is-told) defines all five notice
kinds and the notice stream's bounds.

Sidebar entries are counted per kind and each group collapses. Selecting an endpoint runs its
`DESCRIBE` in the REPL; selecting a resource does the same and opens its version dialog.
The **Cluster** footer reports the number of running domains, non-relay graph nodes, and relays
across the cluster graph. Its counters start at zero and are refreshed alongside the selected
domain's snapshot, so the first cluster totals arrive only after a domain is selected. With no
domain selected, the footer receives no fresh totals; its values do not establish that the cluster
is empty.

### Following the selected domain clock

Selecting a domain attaches the console session to its clock once. The console selects the first
listed domain on its own when none is selected or the selected one disappears, and selecting another
domain, from the domain menu or with a typed `USE`, detaches the previous clock first. The console's
session is served by the leader, so after a connection interruption or a leader change it attaches
the selected clock again on the new session; the server releases the earlier attachment when its
session ends. A new connection attaches the clock before it attaches the console's transaction
again, because a session that holds a transaction refuses clock attachments and detachments, so a
console inside a transaction keeps following its clock across a reconnect. The panel shows the
attached clock's typed state and START generation. For a paced clock it also shows logical now,
rate, period, skew, the logical origin and UTC anchor, and the latest accepted tick id and logical
boundary. Logical now is projected from the committed mapping at the browser's UTC, refreshed four
times a second; a browser whose clock differs from the cluster's can show a different projection.
The tick is the serving node's accepted observation. Stopped, uninstalled, and unpaced states have
no projected logical time. A refused attachment shows its reason and is not retried until the
selection or connection changes.

The panel and the top bar's `CLOCK` state name the attachment's phase: `NO DOMAIN` without a
selection, `ATTACHING` until the attach reply, `STOPPED`, `UNINSTALLED`, `UNPACED` or `PACED` while
it follows the clock, `INTERRUPTED` while the connection is lost, which shows no projection,
`REFUSED` with the server's reason, `DETACHED` after a typed detach, and `ENDED` with its reason
once the server ends the attachment, which the console does not attach again until the selection
or connection changes.

The terminal's connected-to-leader message confirms the new session's serving node. The selected
clock remains `ATTACHING` until its own attach reply arrives, including when a new session restores
it after a leader change. Its `PACED` state and advancing ticks establish restored-clock readiness.

## Creating Entities From Forms

The top bar's **Create** menu opens keyboard-accessible forms for domains, placement rules, users,
resource catalogs, schemas, wire schemas, parametrizers, relays, subscriptions, codecs, signaling
protocols, clients, VHOSTs, endpoints, hash maps, Roto UDFs, ingestors, emitters, junctions,
deduplicators, reorderers, window processors, correlators, reingestors, generators, inferencers,
and WASM processors: every current creation statement, as [Creation Coverage](#creation-coverage)
lists. Contextual actions open the same forms in the selected domain: the **＋** beside the
**Schemas**, **Wire Schemas**, **Codecs**, **Clients**, **Vhosts** and **Endpoints** sidebar
headings, whose wire-schema action asks for the JSON, CBOR or AVRO format; the resource group's
**Create resource in this domain**; and the execution graph's **PLACE** and **SUBSCRIBE** item
actions. A form keeps its unfinished draft when it closes, restores focus to the action that opened
it, reports validation and server failures inline, and shows the canonical Plexus statement before
submission.
An expression typed into a form, such as a filter, a `WHERE` predicate, an assigned value or an
invocation argument, reads exactly as it does in a typed statement: its [string literals](filter-map-functions.md#literals) are verbatim, so a
backslash is an ordinary character.
The domain form supports paced and unpaced clocks, period and skew for a paced clock, and
`IF NOT EXISTS`. User and resource forms support their corresponding names and the same creation
modifier.

Pace and placement policy are typed choices supplied by the session server. They are searchable and
paged independently, and neither depends on another selection. Loading and no matches have separate
neutral messages. A missing prerequisite, such as a captured
domain or a selected relay for its field list, shows a neutral hint naming what to choose. A stale
choice page shows a neutral message and **Retry**, which requests a fresh first page. Lookup and
session-channel failures remain alerts on the control. A reply the console cannot read ends the
session instead, which the REPL reports, and the control asks again once the console reconnects.
These states apply to every form's server-backed choices. An edit, dialog close, or replacement
session makes an older reply ineligible to change the form.

A placement form creates a named [placement rule](placement.md) in its captured domain. Its
coverage is **Entire domain**, which writes `DOMAIN WIDE`, or **Corridor**, which writes `FROM` and
`TO` members. Each side's members come from a searchable, paged list of the runtime nodes a rule may
name, decided by the same rule that validates a placement: ingestors that execute on every cluster
node, entities that are not runtime nodes, and names that more than one eligible entity shares are
not offered, and each candidate shows its kind. The list includes runtime nodes staged earlier in
the attached transaction. Members are kept in the order they were chosen, can be moved and removed,
and appear once per side; that order is the order the rule writes. All four policies are offered on
one page, and `RANK` is an optional positive whole number. A side without members, `RANK 0` or a
rank beyond 64 bits is refused inline before submission. A member selected before the draft moved
to another domain stays listed but must be selected again, and a member the server no longer has,
or a policy a covered hop does not permit, is reported inline from the server's refusal while the
draft stays editable. Switching a corridor to the entire domain keeps its members, so switching back
restores them. The graph's **PLACE** action on a runtime node or relay opens a new corridor draft
whose first `FROM` member is that item.

The form's **Rule** choice switches between **Colocation**, the rules above, and **Cluster nodes**,
a [node rule](placement.md#node-rules). A node rule's coverage is **Entire domain**, which writes
`DOMAIN WIDE`, or **Members**, which writes `FOR` members chosen from the same list of runtime
nodes, kept in their chosen order and editable the same way. Its policy is `REQUIRE NODES WHERE`,
`PREFER NODES WHERE` or `ANY NODE`, and the two selecting policies take a node selector written in
an expression field that the form parses as the server does. An empty member list, a missing
selector or one that does not parse is refused inline before submission, and the preview shows the
canonical rule. Switching between the two rules keeps each one's members, and switching to
`ANY NODE` and back keeps the selector text.

A resource draft captures the selected domain the first time it opens. If the console later
selects another domain, reopening the retained draft keeps its captured scope and offers **Use
current domain** as an explicit change. Domain and user creation are cluster scoped. Passwords are
sent in the canonical command but appear as eight asterisks in both the preview and REPL; the
cleartext value is never added to terminal history.

Submitting uses the same durable command path as the REPL. The form therefore keeps the command's
execution reference through redirects and reconnects, uses the attached transaction's expected
position, and reports **Editing**, **Submitting**, **Queued until reconnect**, **Queued in
transaction**, **Completed**, or **Failed** from the correlated outcome. While the command is
submitting or queued until reconnect, the form's fields and typed choices, their searches included,
are disabled along with **Create** and **Use current domain**, so the draft cannot change or be sent
again and the form reports that command's own outcome. Closing and reopening keeps this pending
form, progress and captured domain. Choosing any family in the **Create** menu, a sidebar create
action, **PLACE** or **SUBSCRIBE** restores that same pending form, with **Close** focused. **Escape**
closes it and returns focus to its trigger. Another family can open once the attempt has its outcome.
A queued transaction operation is not presented as externally complete.
A successful standalone resource create opens the existing resource version dialog, where upload
identity and completion continue to be owned by the upload workflow.

The **Create** menu also opens forms for internal schemas, JSON/CBOR/AVRO wire schemas, and named
parametrizers. Schema fields are added in declaration order and can be moved or removed. An internal
field selects its exact scalar type, then may wrap it in any sequence of variable vectors and
fixed arrays; each fixed array needs a positive length. Choosing `DECIMAL` asks for its precision and
scale, and the form is refused until both are within
[their bounds](schemas-and-codecs.md#decimals). Optional and sensitive flags are separate
controls. Wire fields select the types of their chosen format and an explicit `STRICT` or `LOOSE`
mode. JSON offers `string`, `number`, `integer`, `boolean`, and `array`. Choose `number` for
a decimal field and `array` for a list of decimals. The internal field sets the precision and
scale. CBOR offers `integer`,
`float`, `boolean`, `text`, `bytes`, `decimal`, and `array`. Its `decimal` choice uses the native
decimal fraction. AVRO offers the item types `boolean`, `int`, `long`, `float`, `double`,
`string`, `bytes`, and `decimal`. AVRO decimal fields take precision and scale in the same bounds
as internal decimal fields. The form wraps the chosen item type in an `array<item>` per layer.
Codec field encoding controls
select `RFC3339` or `BASE64` for explicit text interchange, as described in
[Schemas And Codecs](schemas-and-codecs.md#codecs).
A wire schema's format is part of its identity, so JSON, CBOR, and AVRO definitions may
share a name. The preview and submitted command come from the completed semantic Model's
canonical renderer, just as they do for the earlier forms.

A parametrizer form selects an internal key schema from a server-backed, searchable, paged list,
then requires a TTL and a positive maximum branch count for the whole parametrizer. The preview
includes `MAX BRANCHES <n> EVICT LRU`. Its **Partitions** choice offers every declaration of
[Declaring Partitions](partitioned-branches.md#declaring-partitions): **COUNT** writes
`PARTITIONS <count>`, and Nervix places each key in a partition itself; **INHERITED** writes
`PARTITIONS INHERITED`, and the Kafka or Pulsar producer places each record's key through the
transport partition it wrote the record to; **COUNT INHERITED** writes `PARTITIONS <count>
INHERITED`, which groups those transport partitions into the declared count. A new form starts
with **COUNT** and a count of 1, and a typed count stays when the choice moves to another
declaration that writes one. A count is a whole number from 1 through 65535, and the maximum branch
count must be at least the count a declaration writes, direct or grouped, since every partition
holds its share of it. An inherited count is observed only after the parametrizer is committed, so
**INHERITED** takes no count and checks none, as registry validation does. The preview omits
`PARTITIONS 1` as `SHOW CREATE PARAMETRIZER` does. The schema list uses the draft's captured
domain and the session's attached transaction prefix, so a schema staged earlier in the same
transaction is selectable. Changing the captured domain keeps a previous
selection visible but marks it invalid until it is selected again. An invalid branch key schema,
including one containing `BYTES`, is rejected by registry validation and shown inline with the
branch and field named. These domain-owned drafts keep their captured scope when reopened; **Use
current domain** changes it explicitly.

A relay form selects the relay's internal schema from the same kind of list, then states its
parametrization explicitly: **UNPARAMETRIZED**, or **PARAMETRIZED BY** with a branch chosen from a searchable,
paged list of the captured domain's branches. A new draft has chosen neither, and it cannot be
submitted until one is chosen, so a relay is never unparametrized by omission. Capacity starts from the
default relay buffer and must be a positive count. Materialized state is **NONE** or `LAST BY
TIMESTAMP`. Both lists read the attached transaction prefix, so a schema or branch staged earlier in
the transaction is selectable, and a relay created while a transaction is attached is queued in it
like the other forms' creates. Changing the captured domain keeps the selected schema and branch
visible but invalid until each is selected again. The preview is the canonical `CREATE RELAY`
statement, which always states its capacity.

The forms of a relay, an ingestor, a reingestor, a generator, an emitter and every processor except
an inferencer have an optional **MEMORY REQUEST** field. It takes a byte size such as `2MiB` and
writes the [memory request](memory-planning.md#write-down-what-you-expect): what one branch of the
graph node, or one instance of an emitter, is expected to use. An empty field writes no request. Zero
and anything else that is not a byte size are refused inline.

A codec form selects one current wire format: a declared JSON, CBOR, or AVRO wire schema; the
fixed SYSLOG format; a JAQ-native JSON, YAML, TOML, XML, or CBOR format; or Protobuf. The internal
schema is an exact typed selection. Declared wire-schema choices are limited to the selected
format, even when wire schemas of different formats share a name. JAQ-native and Protobuf codecs
choose ingestion (decode), emitting (encode), or both, and may add an emitting-batch program after
an emitting program. These are program editors: their contents remain jaq source in the current
codec Model, including quotes and whitespace. Field encoding rules select RFC3339 or BASE64 and
can be added in order where the format supports them. The preview renders the complete codec
Model as canonical Plexus.

The Protobuf controls select an existing resource and one of its completed versions, including
`LATEST`, then accept an optional `.proto` file and include root, additional compiler
configuration entries, message type, and optional batch message type. The resource list includes
catalogs staged earlier in the attached transaction; the version list offers completed uploads
only. `LATEST` stays unresolved in the draft and submitted command, and is pinned when the server
applies the statement. These controls never create a resource or upload a file as a side effect;
provision and upload it explicitly through the resource workflow. Changing the resource or captured
domain leaves an earlier version visible but requires selecting it again. A rejected program or
configuration reports failure inline and keeps the draft editable.

A signaling protocol form chooses JSON, YAML, TOML, XML, CBOR, RAW, or Protobuf. Protobuf uses the
same resource, version, file, include, and compiler configuration controls and requires separate
send and wait message types. The ordered handshake editor adds SEND and WAIT steps, moves or removes
steps, and keeps each step's jaq programs in written order. WAIT steps can have multiple matchers,
failure matchers, an optional capture when there is exactly one matcher, and ACCEPT DATA. The form
also offers connection-wide ACCEPT DATA, failure matchers, and the handshake timeout. Its canonical
preview and command preserve the order and raw program text. Both forms use the existing durable
command dispatcher and retain rejected drafts, transaction positions, and reconnect handling.

A client form offers every current transport as a typed selection. Its settings editor gives each
row a block. Choose `CONFIG` for shared settings, or the block for receiving, sending or querying
when the connector offers it. Key hints follow the selected connector and block. A recognized
key selects the block its declaration requires. Nervix validates the settings before saving them.
The [Connector Capabilities](./connector-capabilities.md) tables list where keys belong, which
entities read them, and what values they accept. Provision external services, topics, buckets,
tables and other objects before connecting. Redis, Postgres,
MySQL, and MongoDB clients require explicit minimum and maximum pool sizes. Elasticsearch and
Snowflake clients require a maximum number of requests and a mounted resource. Any other client may
mount an
existing resource and a completed version. A WebSocket client may select a configured signaling
protocol. Switching transports clears transport-specific configuration and signaling choices;
changing the resource or captured domain invalidates its version selection. `LATEST` remains a
request until the server applies the statement, when the stored binding becomes an exact version.
Configuration rows can be marked secret, and common credential keys and URLs with passwords are
treated as secret automatically. Secret inputs use password controls. The preview and the command
line history mask those values, while the transmitted command keeps the actual values.

A VHOST form accepts ordered hostnames and may bind TLS to an existing resource and completed
version. A TLS VHOST installs its certificate in the HTTPS listener of every live node at command
completion, including nodes that do not lead or run the domain's graph. The certificate bundle
must already be uploaded; missing or invalid material follows the existing command failure path
and leaves the draft editable. An endpoint form selects an existing VHOST, requires a path, and
chooses HTTP or WEBSOCKETS. A WebSocket endpoint may also select a signaling protocol. VHOST and
signaling lists are typed, searchable, paged, and scoped to the captured domain, including the
attached transaction prefix. An upstream selection or domain change refreshes dependent choices;
stale selections must be chosen again before submission. A completed VHOST or endpoint is usable
immediately by later commands through the same session.

A hash map form selects a resource, a completed version or `LATEST`, a codec that decodes, and a
key field from that codec's output schema. It also requires the file path within the resource.
Codec and key choices read the captured domain and the attached transaction prefix; changing the
codec makes an earlier key selection invalid until selected again. A changed resource invalidates its version,
and changing the captured domain invalidates all references while leaving them visible for
correction. `LATEST` remains unresolved in the draft and canonical command; the server pins it
when the statement applies. The form shows **Completed** only after the resource file has decoded
and the lookup index is ready. A malformed file or unavailable version reports failure inline and
keeps the entered path and selections for inspection. A successful hash map can be queried with
`LOOKUP` or used by `LOOKUP_HASH_MAP` immediately.

A Roto UDF form keeps arguments in declaration order, with exact scalar, vector, and fixed-array
types and separate optional flags. The result has the same type controls. Neither offers `DECIMAL`,
which a UDF does not read or write. The current language is
`ROTO_0_13`, with an explicit volatility control. The source editor preserves its complete text,
including quotes, whitespace, the named function body, and Roto `test` blocks; canonical Plexus
chooses a safe dollar-quote delimiter around it. The server checks the declared signature exactly
and runs the Roto tests before **Completed** appears. Compilation, type, or test failure keeps the
signature and source editable. A completed function is available to `udf::` calls in later
commands under the same session and domain.

An ingestor form offers every connector and entity an ingestor reads through a transport:
`HTTP REQUEST`, `HTTP ENDPOINT`, `KAFKA TOPIC`, `PULSAR TOPIC`, `MQTT TOPIC`, `NATS SUBJECT`,
`NATS STREAM`, `RABBITMQ QUEUE`, `REDIS PUBSUB`, `PROMETHEUS QUERY`, `ZEROMQ PULL`, `SQS QUEUE`,
`WEBSOCKETS CONNECTION`, `WEBSOCKETS ENDPOINT`, and `SYSLOG LISTENER`. Its client or endpoint is a
typed choice limited to that pair: clients of its connector, or endpoints of the `TYPE` its head
names. The preview writes the statement under that pair's head. The entity declaration supplies
the locator, options, option choices, delivery modes and quiesce modes in declared order. Controls
use the declaration's keywords, and optional value placeholders
show declared defaults, including Prometheus `MAX BODY SIZE` (`16MiB`). HTTP and WebSocket endpoints
offer `NO ACK` and `ACK`; choosing `ACK` exposes its maximum and timeout and requires `REJECT`
on quiesce. Buttons whose declared option requirements are unmet stay disabled, including MQTT
ACK or SUSPEND without `SESSION PERSISTENT` at `QOS 1` or `QOS 2`. A required option, such as an
MQTT topic's `SESSION` and `QOS`, starts unchosen and has no default: the draft refuses to build
until each is chosen, and validates the declared requirements too.
Switching ingestors refreshes the option controls and quiesce choices from the selected entity.
A WebSocket connection edits literal upgrade headers as
ordered name/value rows. An `HTTP REQUEST` edits its request headers as ordered rows too: a row
holds a literal value, or, with **Client secret** checked, the client key it reads, and the preview
shows `CLIENT SECRET '<key>'`. A RabbitMQ queue offers its declared `NO ACK`, `ACK SEQUENTIAL` and
`ACK PARALLEL` modes; the parallel window, batch timeout and retry settings are retained in the
preview and submitted command. An entity that supports rate limits in some delivery mode edits
its [`RATE LIMIT`](./ingestors.md#rate-limits) clauses as ordered rows of a count, an optional
`OF` measure expression, a `PER` period, a `BURST` and a required `PAUSE` or `SKIP` behavior
offered from the entity and delivery mode's declaration, each kept as typed. The chosen delivery
mode determines whether a row can be added and which behaviors are enabled. If the mode refuses rate
limits or `PAUSE`, the form shows the reason from the entity's declaration. The draft
names the clause and the part a row is missing, and the preview writes the clauses after the mode
in row order. A topic,
queue, subject, channel, consumer group, queue group or subscription keeps its text exactly as
typed, case and spaces included, and the form refuses a name its entity's rule refuses. A
`PULSAR TOPIC` subscription also requires an explicit ownership choice, `OWNED BY INGESTOR START AT EARLIEST` or
`PROVISIONED`, and an explicit `TYPE`, neither of which the form defaults. The decoding codec list contains only codecs that
support decoding. Timestamp behavior must be chosen explicitly: source timestamp, `NOW`, or `AT` a
typed field from the codec's output schema.

Each ingestor route explicitly chooses a parametrizer, or none, and a relay with that exact
parametrization. Routes can be added, removed, and moved in order. They edit inheritance,
ordered output assignments and function invocations, an optional `WHERE` expression, branch key
assignments, an explicit flush policy, and the route's error arms, each with its class, an optional
`WHERE` expression, ordered actions and `RETHROW`. An arm's `SEND TO` selects an unparametrized
relay and its own field assignments. The error-arms section of a route has two buttons, **Before
the routes** and **This route**, that choose which list it edits: the ingestor's own arms, which
handle what fails before any route, or the arms of that route. The draft
retains incomplete values and shows the canonical Plexus preview only when every required choice and
expression is valid. It submits through the usual durable command path, including attached
transactions and reconnect recovery.

A junction form chooses its exact parametrizer, or none, before its input relays. A reingestor
chooses inputs first and gives each output route an independent parametrization: keep the input's
parametrization, become unparametrized, or parametrize by a named parametrizer with ordered key assignments. Additional
inputs are offered only when their declared schema and parametrization match the first input exactly.
Both forms keep input predicates, optional collection bounds, materialized dependencies, and
output routes in visible order. A materialized dependency resolves against the incoming branch and
requires `REQUIRED SKIP`, `REQUIRED WAIT`, or `DEFAULT` with ordered assignments. Each transforming
route has ordered inheritance, output assignments, and invocations, an optional predicate, an
explicit flush policy, and the route's error arms. As in the ingestor form, **Before the routes**
and **This route** choose whether the error-arms section edits the processor's own arms or the
route's; every processor form except a generator's offers both. Server-backed choices restrict
output and error relays to the required parametrization and offer only materialized relays for
state. A changed domain or dependent reference keeps the draft visible and requires the affected
choice to be selected again. The preview and durable submission use the completed semantic Model;
registry validation reports any remaining schema, branch, sensitivity, or graph error inline.

A deduplicator or reorderer form follows the junction form's contracts: it chooses its exact
parametrizer, or none, before its input relays, offers additional inputs and its output, error
and state relays under the same schema and parametrization rules, and keeps input predicates, collection
bounds, materialized dependencies, and routes in visible order. It also edits its ordered
key construction and its `MAX TIME` duration. Both forms build the key the same way: choose a key
schema, list any fields to inherit, and enter the ordered field assignments, under `DEDUPLICATE ON`
for a deduplicator and under `BY` for a reorderer. Assignments can be added, removed, and moved,
and their written order is the order the preview and the stored Model keep; a reorderer still
compares keys in the order the schema declares its fields. The form requires a key schema and
fields to inherit or at least one assignment, reads each assignment as a field name and a typed
expression before the preview appears, and requires a duration, which it keeps exactly as typed. The registry reports a key that does not compile
against the input schema or its key schema, or a duration it cannot read, inline while the draft
stays editable. [Deduplicator](processors.md#deduplicator) and
[Reorderer](processors.md#reorderer) describe the keyspace, ordering, and holding-time semantics.

A window processor form follows the same parametrization, input, state, and relay rules. It edits
its `WIDTH` and `STEP`, each as a message count, a duration, or both, and an optional `MAX STATE
SIZE` that caps the state of each branch with a byte size such as `1MiB`. Its routes are set-only
and emit on the window's cadence, so the form offers no inheritance, invocation, or flush policy,
and each route requires at least one output assignment. Window input is read only inside an
aggregate argument: beside the output assignments, the operator names an aggregate such as `COUNT`
and chooses one of the input relay's fields, and the form appends `count(input.<field>)` to the last
assignment. Typed operators and constants combine aggregates into larger expressions. The form keeps
bounds and sizes as typed until it builds; the registry reports a step that does not fit its width,
an aggregate, scope, or function a route cannot read, a nested aggregate, or an unassigned required
output field inline while the draft stays editable.

A correlator form chooses its exact parametrizer, or none, before its `LEFT FROM` and
`RIGHT FROM` relays. The first right relay may use another schema than the left side; each side
offers additional relays with its own first relay's schema and parametrization, and keeps its own
input predicates and collection bounds. The correlation section chooses the key schema of `CORRELATE
BY SCHEMA` and edits each side's key construction as a deduplicator key's is edited: inherited
fields of that side's first relay and ordered assignments to key fields, whose values insert that
side's fields as `left.<field>` or `right.<field>`. It requires an explicit `MATCH EARLIEST` or
`MATCH LATEST`, a `MAX TIME` duration, and each side's timeout action: `DROP`, or `SEND
TO` a relay with that side's schema and branch. A correlator has no node-wide filter and no default
input scope. Its set-only routes insert left and right fields into their last output assignment,
require at least one assignment, and require an explicit flush policy. The registry reports a scope
a correlator does not expose, such as `input`, inline while the draft stays editable. [Window
processor](processors.md#window-processor) and [Correlator](processors.md#correlator) describe the
aggregate, cadence, matching, and timeout semantics.

A generator form reads no input relays, so it has no input list, acknowledgement mode, node filter,
or materialized dependencies. It chooses whether it is unparametrized or which parametrizer it
uses, then its materialized relay: the session offers only relays with materialized state under
exactly that parametrization, through the generator-materialized-relay choice, and a changed
parametrization or domain requires the relay again. `EACH` is a domain-clock period such as `100ms`,
read as the language reads it; the first occurrence is immediate and later ones keep that schedule.
Its set-only routes are offered relays with the materialized relay's parametrization, require at
least one output assignment and an explicit flush policy, and insert the materialized relay's fields
as `relay_state.<relay>.<field>` and, for a parametrized generator, the key's fields as
`branch.<field>` into the last assignment. No picker offers a live input, which a generator does not
have; the registry reports such a scope inline while the draft stays editable.

An inferencer form follows the junction form's parametrization, input, filter, acknowledgement,
state and relay rules. It selects a resource and one of its completed versions or `LATEST`, which
stays the requested version until the statement is applied, and the model `FILE` inside that
version. Its tensor section edits the ordered `INPUTS`, the optional carried state and the ordered
`OUTPUT SCHEMA`. Each tensor names its model port and declares its dense `F32` shape axis by axis: a
positive fixed size, `DYNAMIC`, or `BATCH`. An `INPUTS` mapping holds either an expression over the
live input, into which a picker inserts `input.<field>`, or one field of the state schema, which
the model receives whole as `state.<field>`. The state section selects the internal schema
`STATE SCHEMA` names and offers its fields in schema order. Each field it lists, once, takes
`INITIALIZE` as `ZEROS` or a constant, the model output port `SAVE` takes its next value from, and
the dense tensor the field is carried as, which the field's type implies: `F32` has no axis and
`ARRAY<F32, 2>` one axis of 2. The form shows the field type that tensor carries and writes the
tensor for the field's `INPUTS` binding and its `SAVE` output alike, so a mapping that reads a state
field declares no shape of its own. `INITIALIZE` and `SAVE` list the fields in the order the section
lists them, and the registry requires every field of the schema to be initialized and saved exactly
once, at the tensor its type implies. The form shows the execution mode the shapes imply, per
message or batched, and the refusal of shapes that mix the two or give state a `BATCH` axis, by the
inferencer Model's own rule; the registry applies it when the statement is created. Routes are
set-only with an explicit flush policy: they insert each output tensor whose name is a field name
as that generated field and, when parametrized, the branch key's fields, and never offer the live
input. The model file is read when the inferencer is created, so a missing or unreadable file, like
a mapping the model rejects, is reported inline while the draft, its tensors and state included,
stays editable.

A WASM processor form follows the same parametrization, input, filter, acknowledgement, state and
relay rules, and the same resource, version and `FILE` choices for its guest module. `MAX FUEL` is a
positive whole number of fuel units, `MAX MEMORY` a positive byte size such as `64MiB`, and
`MAX TABLE ELEMENTS` a whole number of table slots, zero for a guest without a table; all three are
required. `ON REJECTED STATE` starts at `PRESERVE`, and the form states the consequence of each
choice: `PRESERVE` keeps a snapshot the recreated guest refused and reports the refusal until an
operator acts, while `RESET` replaces that branch's state lifetime once through the coordinated
reset, starting it from the guest's initial state. Guest failures go to the processor's own arms,
which **Before the routes** edits. The guest owns when its routes emit, so a route declares no flush
policy; its set-only construction inserts the guest's output fields, one aligned to each field of
the route's relay, and, when parametrized, the branch key's fields. The guest module is compiled
when the processor is created, so a missing or invalid module, or a route that reads the live input,
is reported inline while the draft stays editable. [Generator](processors.md#generator),
[Inferencer](processors.md#inferencer) and [WASM processor](processors.md#wasm-processor) describe
the cadence, tensor, state and guest semantics.

An emitter form starts with its connector and entity, then selects the configured client or the
schema a client consumer publishes. Its searchable input list preserves written order and offers
additional relays with the same payload schema; those relays may have different
parametrizations. Input predicates, optional collection bounds and attachment are explicit controls.
The form offers the publishing modes, envelope clauses, properties and batching choices declared
by that entity. Acknowledged broker and client modes require a sequential or bounded parallel
window and an acknowledgement timeout; every mode requires its retry policy. Database emitters
require their declared batching bounds, and Iceberg requires its catalog, location and commit
cadence. External names retain their spelling, and configured client keys remain with the client.

Payload controls choose a compatible encoding codec, direct ordered `VALUES` mappings, native
client output, or HTTP `WITHOUT BODY`, as the entity permits. An HTTP emitter's method, path and
declared headers, each a literal or a client secret, and other emitters' supported header
invocations remain editable independently of the body. Ordered construction,
materialized dependencies, flush and error arms use the same semantic
Models as the REPL. Materialized-state and error-relay choices must fit every input's
parametrization. Changing a domain or prerequisite selection invalidates dependent references while
retaining the draft. The canonical preview and submission use the existing command path, including
transaction prefixes, final registry validation and reconnect recovery. See [Emitters](emitters.md)
for the entity-specific types, sensitivity rules, external provisioning and delivery guarantees.

### Creation Coverage

Every creation family has exactly one form, and the console's dispatch over families is keyed by
the vocabulary's own Model kinds beside the four statements outside it, so a kind the vocabulary
gains does not build until the console decides its form. No family uses a whole-command text box
as its form; where a contract is source text, the form embeds an editor for exactly that text.

| Statement | Form | Variants the form offers | Embedded text editors |
| --- | --- | --- | --- |
| `CREATE DOMAIN` | Domain | `UNPACED`, `PACED` with period and skew | — |
| `CREATE USER` | User | — | — |
| `CREATE RESOURCE` | Resource | — | — |
| `CREATE SUBSCRIPTION` | Subscription | a session subscription to one relay | filter expression |
| `CREATE PLACEMENT` | Placement | `DOMAIN WIDE`, corridor `FROM` / `TO`, all four colocation policies; node rules with `FOR` members or `DOMAIN WIDE`, `REQUIRE NODES WHERE`, `PREFER NODES WHERE` and `ANY NODE` | node selector |
| `CREATE SCHEMA` | Schema | every internal scalar type with vector and array layers | — |
| `CREATE WIRE JSON`, `CBOR`, `AVRO SCHEMA` | Wire schema, one per format | each format's wire types, `STRICT` and `LOOSE` | — |
| `CREATE PARAMETRIZER` | Parametrizer | key schema, TTL, partitions, maximum branches | — |
| `CREATE RELAY` | Relay | `UNPARAMETRIZED`, `PARAMETRIZED BY`, materialized state | — |
| `CREATE ... CODEC` | Codec | declared wire schemas, `SYSLOG`, every JAQ-native format, Protobuf | jaq programs |
| `CREATE SIGNALING PROTOCOL` | Signaling protocol | JSON, YAML, TOML, XML, CBOR, RAW, Protobuf | jaq programs |
| `CREATE ... CLIENT` | Client | every connector with a client declaration | `CONFIG` values, passed through |
| `CREATE VHOST` | VHOST | hostnames, optional TLS binding | — |
| `CREATE ... ENDPOINT` | Endpoint | `HTTP`, `WEBSOCKETS` with optional signaling | — |
| `CREATE HASH MAP` | Hash map | resource version, codec and key | — |
| `CREATE UDF` | Roto UDF | typed arguments and source tests | Roto source |
| `CREATE ... INGESTOR` | Ingestor | every declared ingestor connector and entity | expressions |
| `CREATE ... EMITTER` | Emitter | every declared emitter connector and entity | expressions |
| `CREATE JUNCTION`, `DEDUPLICATOR`, `REORDERER`, `WINDOW PROCESSOR`, `CORRELATOR`, `REINGESTOR`, `GENERATOR`, `INFERENCER`, `WASM PROCESSOR` | One form per processor family | each family's inputs, state, routes and policies | expressions |

The sections above give each form's optional clauses. A transaction can stage a whole graph through
these forms: each create is queued at its position in the attached transaction, later forms offer
what earlier ones staged, the transaction inspector supplies the commit basis, and the attached
transaction and its queued creates survive the console following a new leader.
[Visual Creation And Shared Completion](./visual-creation.md) explains how drafts, choices,
completion and submission are built and qualified.

## The Execution Graph

![The execution graph for the quickstart pipeline](images/console-graph.png)

The graph is redrawn from snapshots the leader pushes twice a second. It shows external clients,
ingestors, processors, relays, and emitters, connected in the direction records flow.

Records always travel from left to right. Items sit in columns ordered by how far a record has
travelled, and every item appears to the right of everything that feeds it. Relays get columns of
their own between the processing columns, drawn as labelled capsules with a bar per buffer quantile
and the p50/p90/p99 depths on hover, so a relay reads as the port its producers converge on and its
consumers fan out from. A pipeline with no parametrization or fan-out is drawn as a single straight line.

While senders wait for a place in a relay, its capsule shows their number in a badge. Hovering over
the capsule tells how many wait now and how long the latest sends waited, as p50, p90 and p99. The
console shows what the leader itself knows, so a sender that waits on another node is missing from
these figures. `DESCRIBE RELAY` asks every node; see [Waiting
Senders](metrics-and-observability.md#waiting-senders).

Edges run horizontally and vertically with rounded corners, through gutters kept clear of the
items, so no edge ever passes under a node, a capsule, or a label. Each edge leaves and arrives at
its own attachment point, so a node with several outputs fans out visibly rather than from one
spot. Two relations between the same pair of items stay two edges: a node that both reads a
relay's records and looks up its materialized state draws one edge of each style, side by side.
Edge style carries meaning:

- **solid** — records flowing
- **dashed, error tint** — a destination of a route's error arms
- **dashed, warning tint** — a correlator's `ON TIMEOUT` destination; a correlator's two inputs are
  labelled `LEFT` and `RIGHT`
- **dotted, hollow arrow** — a materialized-state dependency, including the relay a generator reads
  with `USING MATERIALIZED STATE`. State is looked up rather than delivered, so these edges carry
  no rate

A domain's graph never feeds back on itself: Nervix refuses any change that would close a loop
([Runtime Nodes](processors.md#shared-input-and-parametrization-contracts)), so every edge of the
execution graph travels from left to right. Disconnected parts of a graph are stacked as separate
bands.

When traffic is flowing, each edge carries its own rate, with the full messages, bytes, and batches
per second on hover, and a pulse travelling along the edge. Where a node declares several routes to
the same relay they are drawn as one edge, and hovering reports how many routes it stands for.

Parametrizer groups are drawn as a tinted region with a stacked outline around the part of the
graph that runs per branch of one parametrizer, containing exactly the items that run per branch
and nothing else. Regions of different parametrizers never touch, even where they share a column.
The region is headed with the parametrizer name, its key fields, and how many branches are
currently live; the
outline thickens with that count. The count comes from the per-branch statistics of the graph
snapshot, which name each branch by the lowercase hexadecimal fingerprint of its key, so a
snapshot never carries key values a branch schema may declare `SENSITIVE`. The ingestors and
reingestors that parametrize rows into its branches, and the emitters and reingestors that collapse
them, sit on the region's border rather than inside it. Clicking the header opens the parametrizer's
key schema and its live branches.

The toolbar controls framing. Search highlights matching items, dims the rest, and brings the
matches into view; the zoom buttons step in tens and `Ctrl`/`Cmd` with the scroll wheel is
continuous, both between 25% and 300%; **FIT** frames the whole graph, which is also the view you
start with; the fullscreen button expands the graph over the whole window. Dragging pans. The
graph moves only when the topology changes, and never because traffic changed.

While an operation of the selected domain waits, such as a `STOP` with work still in motion, the
topbar shows it with a **Cancel** and an **Enforce** button, whoever requested it. Cancel calls that
request off; Enforce forces it through, cutting unfinished work. A `SYNC` has only the **Cancel**
button, because nothing can force a copy that is missing. Several requests are shown one by one, and
the licensing stop, which nothing calls off, has no buttons. The terminal prints the id of a
statement of its own when it begins to wait. The buttons run `CANCEL '<id>';` and `ENFORCE '<id>';`,
described in [Ending A Waiting Operation By
Hand](./domains-and-time.md#ending-a-waiting-operation-by-hand). A `STOP` waits on when the console
that sent it is closed or loses its connection. A `SYNC` ends with the connection it was sent over. A
console that only lost its connection sends the statement again once it is connected, as it does any
pending command, and the `SYNC` starts anew.

The header carries the domain's lifecycle state — `RUNNING`, `PAUSED`, `STOPPING`, or `STOPPED` — and the state
of the feed: `LIVE` while snapshots arrive, `STALE` when they stop, and `OFFLINE` when the session
is disconnected. The node sends a snapshot every `--session-snapshot-interval`, which its session
opening announces; the feed reads `STALE` once five intervals pass without one, and the console
looks again at least once per interval. At the default interval that is after 2.5 seconds, looked
at every 500 milliseconds. A stopped domain still draws its whole graph, with no rates and no pulses.

A domain with no installed graph shows `NO ACTIVE DATAFLOW GRAPH` instead.

### Item Actions

![The action menu for a relay](images/console-graph-actions.png)

Clicking any node or relay opens its action menu. Each action types the corresponding statement
into the REPL and runs it, so the console never does anything you could not have typed:

- **DESCRIBE** — the runtime view of the item, where the item has a `DESCRIBE` form
- **SHOW CREATE** — the Plexus that declares it
- **Change pause settings** opens the current settings of an HTTP or WebSocket endpoint ingestor.
  Choose when to respond, enter a buffer size or retry delay, and select **Save** to run
  `ALTER … SET QUIESCE`. You can type the same command in the REPL.
- **SUBSCRIBE** — relays only; opens the subscription form described below for that relay, whose
  tab runs the same `CREATE SUBSCRIPTION` the REPL accepts
- **PLACE** — ingestors, processors, emitters and relays; opens a new corridor placement draft
  whose first `FROM` member is that item, described in
  [Creating Entities From Forms](#creating-entities-from-forms)
- **LABELS** — clients, ingestors, emitters, relays and every processor the graph names by its
  family; opens the item's labels in the [label editor](#editing-an-entitys-labels)

### Node Health

Nodes are drawn with their runtime status. A node whose external connection has failed is marked in
error, and an ingestor or emitter waiting to reconnect shows a countdown to its next attempt.
Hovering a node reveals the underlying reason. Metrics for alerting belong in the observability
endpoint rather than here — see
[Metrics And Observability](metrics-and-observability.md#observability-server).

## Subscribing To A Relay

![The subscription form with a typed field reference, a filter, and a sample rate](images/console-subscribe-dialog.png)

The **Create** menu's subscription form opens a read-only session subscription as a tab beside the
REPL. A relay's **SUBSCRIBE** action opens the same form as a new draft for that relay in the
graph's domain, while the **Create** menu reopens the retained draft. A draft starts under a
generated name such as `web_console_subscription_2`, which can be edited; names are unique among the
console's tabs.

The relay is selected from a searchable, paged list of the captured domain's relays. The selected
relay's fields are listed in declaration order with their exact types, `OPTIONAL`, and `SENSITIVE`;
selecting one inserts a typed `input.<field>` reference into the filter. The filter is the `WHERE`
predicate over the relay's record. While it is edited, the form shows its canonical reading, and it
refuses to submit text that is not an expression. Checking the fields, scopes, and types the
predicate uses belongs to the server, which reports a failure such as a string compared with an
integer field when the subscription is created. Delivery is `BLOCKING` or `DROPPING`, and batch
sampling takes a rate from 0 through 1 that each selected row passes with that probability. The
preview is the canonical `CREATE SUBSCRIPTION` statement the tab sends.

Submitting opens the tab through the same subscription lifecycle as a `CREATE SUBSCRIPTION` typed in
the REPL. The tab waits until the session can serve it, opens and becomes active once the server
announces the schema of its rows, and streams records into it. The form reports **Completed** once
the tab is open. It reports **Failed** with the server's reason, such as a relay that no longer
exists, a filter the server cannot compile, or an open transaction, and then no tab remains and the
draft stays editable. A name an open tab already uses fails before anything is sent. After a
reconnect or leader change, the session restores each acknowledged tab under its name. The REPL
or tab the operator selected stays in view throughout the restore.

The console restores its tabs before it attaches the session's transaction again, because a session
that holds a transaction refuses subscriptions, so an open transaction does not keep a tab from
coming back. A tab stays **restoring** until the server answers. Restoration includes the complete
schema the tab previously acknowledged. The typed refusals `DomainNotFound`, `RelayNotFound`,
and `RelayChanged` end the tab. It keeps its rows and shows the reason, whether the relay changed
on a live connection or while the console was reconnecting. Its **↻** action opens a new
subscription generation.

Other restoration failures leave the tab **interrupted**. Each attempt reports its typed refusal,
server diagnostics and what the tab waits for in that tab, preserving the REPL's history. When the
server announces that the subscription can be opened, the console restores the tab at once. A tab that
waits while the session holds a transaction is restored when that transaction ends. Only a refusal
whose end nothing announces takes a pause, which starts at the node's
`--web-console-restoration-backoff`, one second by default, and doubles up to its
`--web-console-retry-max-backoff`, five seconds by default. Closing the waiting tab ends its wait and
frees its name immediately. A replacement connection restores desired tabs immediately before
reattaching a transaction and starts a fresh retry sequence.

When a relay is redefined or removed, the server ends the subscriptions that read it. Such a tab
turns **ended**: it keeps the rows it showed together with the reason, receives nothing more, and
is not restored after a reconnect, which would not change why it ended. Its **↻** button
resubscribes it under the same name with the statement that first opened it. The tab shows
**resubscribing** until the server answers, then becomes active again with the relay's current
schema. A refusal, such as a relay that no longer exists, leaves the tab ended with the reason. An
ended tab keeps its name until it is closed, so resubscribe it or close it before opening another
subscription with that name.

Closing the tab ends the subscription; closing an ended tab only removes it, because the server
already ended its subscription. Subscriptions are read-only views: they cannot construct, inherit,
or produce side effects. See [Sessions](sessions.md).

## The Plexus REPL

![The REPL with server-driven completions offered for a partial statement](images/console-repl.png)

The REPL accepts the same Plexus as the command line client, including the client-local statements
`USE`, `LIST DOMAINS`, `BEGIN`, `COMMIT`, `REVERT`, and the subscription statements. A typed
`CREATE SUBSCRIPTION` opens a tab in the selected domain exactly as the subscription form does, and
`DELETE SUBSCRIPTION <name>` closes the open tab of that name. The prompt shows the active domain,
and marks an open transaction the same way the terminal client does:

```text
nervix[quickstart]>
nervix[quickstart tx]>
nervix[quickstart committing]>
```

The console sends a statement whether or not a domain is selected, and the server decides whether
it needs one: `SHOW CLUSTER STATUS` or `CREATE DOMAIN` runs with no domain selected, while a
statement that acts on a domain fails with `no active domain selected`.

A typed `BACKUP` runs through the [Backups](#backing-up-and-restoring) dialog, which opens to show
its progress and downloads its archive. A typed `RESTORE` opens the dialog's restore form with the
statement's options, because the browser cannot read the path the statement names. `BACKUP`,
`RESTORE`, and `DESCRIBE BACKUP` must each be sent on their own, and `DESCRIBE BACKUP`, which reads
an archive file on the client's machine, runs only in `nervix-cli`.

A typed `DELETE ... STATE` or `UPDATE ... STATE` shows what it changed in each partition once it is
done. It waits while the domain is stopped or the node of a partition is gone, and the console's next
command waits behind it. No control ends a waiting one: it ends with the `CANCEL AFTER <duration>` it
was written with, or with the console's session when the page is closed or reloaded. So write a
`CANCEL AFTER` where it may wait ([Changing State](./state-inspection.md#changing-state)).

The server keeps no outcome of either statement. When the connection ends before the answer, the
console sends a `DELETE` again on its next one, where it removes the rows that match then. It does not
send an `UPDATE` again, because a second `SET quota = state.quota + 1` would raise a quota twice. The
terminal names the statement and says that what it updated is unknown. A `SHOW` of the table lists the
values its rows have now, and you decide whether to run the statement again.

The REPL renders attachment outcomes, domain-clock state and tick frames, and attachment ends.
Tick entries include the id, boundary, authority UTC observation, and serving node's logical
reading. Every tick adds a line, so a fast clock can push earlier output out of the REPL's latest
256 lines. `ATTACH DOMAIN CLOCK` and `DETACH DOMAIN CLOCK` typed into the REPL use the same
session-local requests as the automatic attachment, and the console refuses them itself while a
transaction is active. A typed second attach is refused as already attached. A typed detach
releases the clock and leaves the panel detached until a typed `ATTACH DOMAIN CLOCK`, another
domain selection, or a new connection restores following.

`BEGIN` requires a selected domain that already exists and binds the transaction to it. The
console follows the transaction's domain, so attaching switches the domain selector to it.
`DESCRIBE TRANSACTION` prints the open transaction's impact report between queued statements, and
with an id it reads another transaction of the same user while the prompt, domain selector, and
attached transaction stay as they were. See
[Plexus Overview](plexus-overview.md) for its forms and output.

Before typing `COMMIT`, inspect the attached transaction at its current position with
`DESCRIBE TRANSACTION;` or **Transaction · Inspect**. The console refuses to send the commit until
that inspection is complete; [Inspecting a transaction](#inspecting-a-transaction) explains when
to refresh it after another queued statement or a stale-preview refusal.

Every persistent command keeps one execution reference while the browser waits, reconnects, or
follows leadership. When its outcome is not known yet, the console repeats it on the open session
after a wait that starts at the node's `--web-console-retry-backoff`, 250 milliseconds by default,
and doubles to at most its `--web-console-retry-max-backoff`, five seconds by default. It repeats the
command at once when the node says that it leads again. The command
keeps its position ahead of later held commands, while session messages continue to arrive. The
selected domain, clock and relay tabs keep their existing attachments. A redirect or an ended
connection triggers recovery; an uncertain reply alone leaves the connection open, and so does an
answer that no leader is known, which holds the command until the node names a leader. A reply whose outcome names
another execution reference than its command's is a protocol violation: the console reports it with
both references, takes nothing from that reply, neither its result nor its redirect, transaction or
retry, and stops reading the connection. It reconnects as after a lost connection and sends the
command again in its place under its own reference, so the leader answers with the command's own
outcome; a Create form shows **Queued until reconnect** until then. The transaction id and
status are replicated. A reply that cannot be decoded or reassembled also violates the session
contract, and so does a readable reply of a kind that does not answer its request, such as a
domain listing under a command's request identity: a request is answered only by its own outcome,
a rejection or a cancellation. The console checks a reply's kind before it applies anything the
reply carries, so it takes no listing, selection, subscription, clock attachment, transaction or
redirect from a reply of another kind and never shows it as the command's failure. It reports why
the reply broke the contract and stops reading that connection. Every command still waiting keeps
its whole original request and its place in the issue order, including its reference, transaction
position, preview and uncertain-outcome retry history. The next connection restores the session
before repeating those commands; a visual Create waits for its own recovered outcome. Only an `UPDATE
... STATE` that was already sent is not repeated, after a lost connection or a violation alike.

If the WebSocket closes
unexpectedly or leadership changes, the console reconnects and attaches that id before resuming a
pending command. Each append is matched by its reference and expected position, and an outstanding
commit remains pending through `COMMITTING` until its exact terminal result. A
finished or failed attach does not settle pending commands: the console sends each under its
original reference and position to recover its own outcome, or a failure if it was never admitted.
The Create form then leaves **Queued until reconnect** with a completed or failed result. A
second session can attach the same owner's transaction and take it over; the displaced console
then gets an explicit takeover error. A clean console session close reverts an open transaction,
while an accepted commit continues on the leader without the browser. See
[Replicated Plexus Transactions](control-plane.md#replicated-plexus-transactions) and
[Client Session Protocol](client-session-protocol.md).

Connector expression completion follows the same entity declarations as the
[CLI](./client-tools-cli.md#completion), including filters, `ALTER` constructions and typed
metadata fields. Header functions are offered only in a supported scope.

`Tab` cycles through completions offered by the server for the current cursor position. `ArrowUp`
and `ArrowDown` walk the session's command history, `Ctrl`/`Cmd` with `Enter` submits, and `clear`
empties the scrollback.

Accepting a candidate replaces its exact source range, including the rest of a word after the
cursor, while preserving surrounding text. The list shows one bounded page at a time; use **MORE
SUGGESTIONS** to fetch the next page. The console shows a message when the selected domain or
transaction context is missing or stale, or when the candidate lookup fails. An empty list with
no message means there are no matches.

### Bounded Buffers

The console holds a bounded amount of everything it keeps, however long it runs or however fast
its session delivers, and says where it left something out:

- The REPL and every subscription tab each keep their latest 256 lines, up to 256 KiB of text, and
  a line longer than that is cut. The first line then says that earlier lines were omitted.
- The command history behind `ArrowUp` and `ArrowDown` keeps the latest 256 commands, up to
  256 KiB. Walking back to the oldest command kept says that earlier commands were omitted, and a
  command larger than the whole history says that it cannot be recalled.
- While the console connects or waits to reconnect, at most 64 requests of its controls wait for
  the session, carrying at most one session frame of statements, completion input, and search
  text: the frame limit the node announced in the last session opening, or before the first one
  the default 4 MiB. Once connected, controls can admit at most 256 outstanding requests carrying
  at most four session frames, 16 MiB at the default `--session-frame-bytes`.
  Connection setup also restores the retained tabs, selected domain and clock, and transaction,
  so a full control backlog cannot prevent its own recovery.
  Every request shares the session's 64-place request window, including completion, choice lookup,
  domain selection, connection setup and transaction attachment. Requests wait for earlier terminal
  replies to free a place. Waiting controls respect the issue order of ready commands, subscription
  changes and inspections; setup and reattachment precede the commands waiting for them. A waiting
  completion is replaced
  by the latest input, and each choice control keeps its latest waiting lookup. Superseded requests
  already sent still count until their terminal replies, while their text and partial replies are
  released immediately. Waiting lookups, selections and attachments end with their connection;
  the replacement connection issues its own. A request past either bound is not sent, and the control
  that issued it shows why where its outcome would have appeared: the REPL, a form, a tab, the
  resource dialog, or the inspector. A completion request that is not sent reports a failed lookup
  rather than an empty list.
- The execution graph and sidebar keep only the latest snapshot of the selected domain. Selecting
  another domain replaces it with that domain's snapshot, which the server sends at once.
- A backup's download moves each 256 KiB chunk of the archive into the browser's own blob storage
  as it arrives, and the page holds one chunk at a time. A restore reads its archive file one slice
  at a time, at most 4 MiB while it digests the file and, while it streams it, the smaller of
  256 KiB and half the announced session frame. It keeps at most
  `--web-console-restore-frame-capacity` such chunks queued on its connection, four by default,
  which is 1 MiB at the default session frame. While the connection holds that much, the restore
  looks at it again every 10 milliseconds, because the browser reports a WebSocket's queued bytes
  only when asked.

## Entity Labels

Labels are descriptive key and value pairs stored with an entity, as
[Entity Labels](entity-labels.md) describes. The console writes and reads them with the same
statements the REPL accepts. Labels grant no permissions: Nervix enforces no access rule based on
them, so they are not a place for secrets either.

### Labels on a new entity

Every create form that stores an entity, which is every form except the subscription form, ends
with a **Labels** section. **Add label** adds a row with a key and a value, and **Remove** deletes
a row. A key is lowercase ASCII that starts with a letter or a digit and continues with letters,
digits, `.`, `_`, `/` or `-`. A value is any text, kept exactly as typed, spaces, capitals and line
breaks included, and it may be empty: an empty value is still a label. A row without a key, an
invalid key or a key written twice is refused inline and names the row. The preview shows the
`LABELS { … }` clause the creation statement carries:

```plexus
CREATE SCHEMA readings ( value U32 ) LABELS { 'empty' = '', 'team/path' = 'Platform / East' };
```

Each form keeps its own labels with its draft. The cluster's committed label limits apply when the
server runs the statement, and a refusal is shown inline like any other.

### Editing an entity's labels

The label editor shows the labels an existing entity has and changes them. It opens:

- from an entity in the sidebar, with its **labels** button;
- from an item of the execution graph, with its **LABELS** action;
- from the top bar's **Labels** button, on the selected domain's own labels.

The editor's **Entity kind** and **Name** choose any entity whose labels exist: a domain, a user,
a resource or a Model of any kind. The name field suggests the cluster's domains and the selected
domain's entities; a user is named by typing it. **Show labels** reads the chosen entity. A Model or
a resource is read in the domain the editor opened in, which the **Scope** row shows; a domain or a
user is named by its own identity, and its scope is the cluster.

The editor names the entity and its domain and reads its labels with `SHOW LABELS`, from the typed
result that command returns, never from the text the REPL prints. It shows whether the labels it
read are **Committed**, with their revision, or **Staged** in the attached transaction and not
committed yet.

Change a value in place, **Remove** a label (**Undo remove** keeps it), or use **Add label** for a
new key. The preview shows the one statement **Save** sends, which applies every change together:

```plexus
SET LABELS ON SCHEMA readings { 'owner' = 'Platform', 'region' = 'east', 'team' DROP };
```

The statement names only the labels you changed, so a change another session made to a label you
left alone is kept. Before sending it, the editor checks the complete result against the label
limits its read returned: too many labels, a key or a value that is too long, a key written twice,
or a new key the entity already has is refused inline and nothing is sent. A save that changes
nothing is refused as well.

**Save** uses the same durable command path as the create forms, with the same progress, redirect,
reconnect and exact-recovery behavior. While a transaction is attached, an edit of a Model's or a
resource's labels is queued in it, and the editor shows the staged labels; `COMMIT` applies the
edit and `REVERT` discards it with the rest of the transaction. Domain and user labels are
administrative: they are edited outside a transaction, and the server refuses such a save while
one is attached. After a save completes or is queued, the editor reads the labels again and shows
the result.

**Reload** reads the labels again. A label you left alone takes the value read. A label you changed
keeps your change; when another session changed or removed it meanwhile, the editor says so, and
**Save** waits until you choose **Keep my change**, which saves your value over theirs, or **Use
current**, which drops your change. A key you are adding that another session added meanwhile
offers **Keep my value** and **Use current** the same way. The editor never overwrites a value it
has not shown you.

The editor keeps the entity it opened on, in that entity's domain: selecting another domain in the
console does not move it, not even to an entity with the same name there. Closing the editor keeps
an unsaved edit, and the top bar's **Labels** button reopens it as you left it; opening the labels
of an entity from the sidebar or the graph starts an edit of that entity.

## Managing Cluster Users

The top bar's **Users** button opens the cluster-level **Users** panel inline above the REPL, so
you can manage cluster logins before selecting a domain while keeping both the selected domain and
the Plexus command editor available. The panel uses only the Plexus user commands and their typed
results — it introduces no separate administration API or authorization service — so every change
appears identically in `nervix-cli` and in other connected console sessions. See
[Cluster Users](./cluster-users.md) and [Cluster User Management](./cluster-user-management.md).

### Directory, Identity, And Inspection

Opening the panel reads the signed-in account with `SHOW CURRENT USER`, loads a bounded keyset
page of canonical login names and `Enabled`/`Disabled` access statuses with
`SHOW USERS LIMIT <n> [AFTER <name>]`, and inspects the selected account with `DESCRIBE USER` and
`SHOW CREATE USER`. The directory marks your own signed-in login with **You** and offers **Page
size**, **First**, **Previous**, and **Next** controls for bounded keyset paging. Selecting an
account displays its access status, labels, and redacted creation template
(`CREATE USER <name> WITH PASSWORD <redacted>`).

The panel refreshes when opened, when you select **Refresh**, when the session reconnects to a
leader, and when a user change completes from the panel, the **Create user** dialog, the **Edit
labels** dialog, or the REPL. If another operator deletes or changes the account you were viewing,
selecting or acting on it reports the missing target and refreshes the directory.

While a session holds an attached transaction, user writes cannot run because cluster accounts are
managed outside transactions. The panel displays a notice explaining the restriction and disables
write actions while keeping directory browsing and account inspection available.

### Creating, Labelling, Changing Passwords, Suspending, And Deleting

From the panel toolbar and selected-account view you can:

- open the existing **Create user** form (**Create user**) and **Edit labels** dialog (**Edit
  labels**) directly for the selected account;
- change an account's password (**Change password**), which runs `ALTER USER <name> SET PASSWORD`;
- suspend or restore login access (**Disable login** / **Enable login**), which runs
  `ALTER USER <name> DISABLE` or `ALTER USER <name> ENABLE`;
- permanently remove an account (**Delete permanently**), which runs `DELETE USER <name>`.

Before confirming a password change, suspension, enable, or permanent deletion, the panel displays
the target login, the session impact (ending all open sessions for the affected login as servers
apply the change, while leaving unrelated accounts connected), and the canonical Plexus preview.
**Disable login** is explicitly described as temporary suspension that preserves the account's
identity, password, and labels; **Delete permanently** is contrasted as permanent removal whose
name, if recreated later, is a separate identity. You cannot disable or delete your own active
login: the panel disables those controls with an explanation when your own login is selected, and
the server enforces the same rule authoritatively for every client.

Password inputs are masked fields, previews display `ALTER USER <name> SET PASSWORD '********';`,
and sensitive values are cleared and zeroized on cancellation, completion, refusal, panel closure,
and loss of authentication. Pending passwords stay strictly transient in memory and are never
written to browser storage, URLs, command history, notices, or retry records.

### Failover, Sign-Out, And Outcome Recovery

Every Users panel write submits through the console's durable command path under one
`CommandExecutionReference`, keeping that reference across reconnects and leader changes and never
silently submitting a second mutation. Outcomes distinguish completed, unchanged, refused, and
uncertain results. If a second operator changes your password or disables your login while your
tab is open, your session ends and returns to the sign-in form with stale account views, tabs, and
drafts cleared, while tabs signed in as other accounts remain usable.

If authentication ends while a mutation's outcome is still uncertain — for example, a
self-password change whose reply was lost before the server ended the superseded session — the
sign-in screen displays the original execution reference without retaining the password. Signing in
as a different login never restores the previous account's tabs or recovers that command (the
server refuses cross-owner recovery). Signing back in as the same account with the new credentials
and opening **Recover outcome** in the Users panel lets you inspect and recover the original
command's recorded outcome under its execution reference.

## Inspecting a transaction

![The transaction inspector showing ordered operations and the affected graph](images/console-transaction-inspector.png)

Select **Transaction · Inspect** in the top bar while a transaction is active. The inspector reads
the typed impact report without attaching another transaction or changing the session domain.
Use **Discover transactions** to list retained transactions in the REPL, then enter a transaction
ID to inspect one. A `DESCRIBE TRANSACTION` command also opens its typed result in the inspector;
the REPL still prints the server's text or JSON rendering.

The outline groups accepted operations by their execution steps. Selecting an operation shows
its own planned contribution; selecting its step shows the effective pause and effects of the
atomic step. **Whole transaction** shows the union of the steps. Switch between **Before**,
**Changes**, and **After** without moving graph items, or between **Planned** and **Actual** to
review recorded progress. Search frames matching names and kinds; **FIT**, zoom, and drag control
the viewport. Select a node or relation for its before/after presence, roles, and contributing
operation numbers. The **Relations** list offers labeled buttons for keyboard selection of graph
edges, including parallel data and materialized-state paths. Role marks and the resource card
shape supplement the graph colors.

The outline's **Memory plan** lists [the memory the change is planned to
hold](memory-planning.md#read-the-plan): each server with what is planned for it beside the room it
has, then each graph node the change adds or plans otherwise than before. A server that lacks the room
is marked and says by how much. Open a graph node to see how its figure comes about. The list follows
the chosen scope. A step is planned together with the steps before it, which the list's heading says,
and an operation shows the plan of its step. A change that plans no memory has no such list. The room
is what the servers answered when the report was read, so **Refresh** can show another one.

The summary names the transaction, domain, state, accepted and applied counts, completeness,
freshness, aggregate quiesce level, planning basis, relocations, rebuilds, and state resets. An
incomplete report shows its diagnostics. A stale preview must be refreshed before retrying `COMMIT`.
The console sends the inspected whole-transaction preview identity with `COMMIT`, even when an
operation is selected. Without a complete inspection of the attached transaction at the position it
commits, the console refuses `COMMIT` and asks for one first. A statement's outcome can arrive after
an inspection whose report already includes that statement; the report becomes the commit basis once
the outcome brings the transaction to its position. Inspecting another transaction leaves the
attached transaction's commit basis intact. Retained reports keep their own graph geometry when the
live execution graph changes.

The inspector receives the same complete typed report as the Rust client and CLI. It does not
silently omit nodes, edges, operations, or steps from a large retained report; search, focus, and
the outline change what is visible in the viewport without narrowing the result that was read.
The [Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) chapter defines the
operation, step, and whole-transaction facts behind these views.

## Uploading Resources

![The resource dialog after uploading a version](images/console-resource-dialog.png)

The sidebar shows each resource's highest completed version, such as `v2`, or `catalog` while no
upload has completed. Selecting a resource opens its version list, read from the typed description
that `DESCRIBE RESOURCE` returns beside the text the REPL prints: every version with each file and
directory under its exact path, and under each version the models bound to it, listed by kind and
name, or `none`.

Files or a whole directory can be uploaded from the browser as a new version of that resource in
the selected domain. The successful upload result arrives after every current live node has
verified and installed the version. A refusal by a node that could not act as the leader, such as a
leader that could not confirm its lease, decided nothing: the dialog keeps uploading and sends the
same files again as soon as the console's session names a leader. While the session knows of a leader,
it also sends them after the wait the console takes before reconnecting. It goes on until the upload
completes or fails, or the dialog is closed, which ends a waiting upload at once. An upload moves no binding: models keep the version they pin
until [`REBIND RESOURCE`](resources.md#rebinding-existing-models) moves them. Version contents and
how nodes consume them are covered in [Resources](resources.md).

## Backing Up And Restoring

The top bar's **Backups** button opens a dialog with two forms, **Back up** and **Restore**. They
run the same `BACKUP` and `RESTORE` statements as `nervix-cli`, on the console's own session: they
follow its leader redirect, and a statement typed in the REPL runs through the same dialog. Each
form is bound to the statement's options and shows the canonical Plexus it sends before you submit
it. [Backup And Restore](backup-and-restore.md) describes what the statements capture and restore.

### Taking A Backup

The **Back up** form backs up the cluster or one domain, the selected domain by default, into the
archive file you name. It captures runtime state quiesced, optionally with a drain timeout, live
(`WITHOUT PAUSE`), or not at all (`WITHOUT STATE`), and can leave resource bytes out (`WITHOUT
RESOURCES`). **Back up and download** sends the `BACKUP` as a command. Once it completes, the
dialog lists the summary the backup reported: the archive's size and BLAKE3 digest, when it was
captured and until when it can be downloaded, the users, and each domain with its cut, revision,
and sections. The REPL prints the outcome as it prints any command's.

The console then downloads the archive from the leader that assembled it, and checks it as it
arrives. It accepts the archive only once every byte arrived and the size and BLAKE3 digest match
the summary, and only then hands it to the browser as a download, saved under the last component of
the file the statement names; the browser chooses the directory. A partial or altered archive never
reaches the browser's downloads. The first download whose last frame the leader queued releases
the archive on the leader.

The console hands the browser the archive at an object URL, which it releases 60 seconds after the
download starts. The browser resolves that URL when the download starts, and releasing it refuses
only later uses, so the release never cuts a download short: the 60 seconds only bound how long the
browser keeps the archive's memory for the page after handing it over.

A download that fails in transport, stalls, or ends early starts again from the first byte after a
pause of the node's `--web-console-restoration-backoff`, one second by default, or sooner when the
console's session names a leader, for as long as the leader retains the archive: until the instant the
backup's summary names, which the console compares with the browser's clock. A download answered
without a leader waits for the session to name one. Each frame must arrive within the node's
`--web-console-request-timeout`, two minutes by default. A redirect to the leader or to the node
that retains the archive is followed at once, unless it sends the download back to a console it
reached since its last pause, which pauses first. **Download again** retries a download that
stopped for such a reason.
A download the leader refuses, because the archive expired, a download already collected it, or the
node that assembled it restarted, ends with that reason; the backup itself completed, and running
it again assembles a new archive.

A backup whose answer a lost connection took is sent again under its execution reference once the
session reconnects, and the leader answers with the backup's recorded outcome instead of running it
again; the archive then downloads as it would have.

The console records each backup it sends in the browser tab's session storage until the archive is
downloaded. Reloading the page while the backup runs or downloads sends the same backup again under
its execution reference: the leader answers with the backup's recorded outcome instead of running
it twice, and the console downloads the archive again from its first byte. The node collects an
archive once it has queued the archive's last bytes for a download, so a reload that comes after
that moment finds the archive collected, and the backup must run again. Closing the tab or signing
in as another user forgets the record. So does a reload that finds a record the console cannot read
back as exactly what it wrote, such as one edited outside the console; the reload then resumes
nothing. An archive stays downloadable only while it is
retained, by default for 15 minutes from the moment the console sent the backup.

The browser saves the archive with the permissions of its downloads directory. An archive holds
password hashes, client secrets, and TLS private keys, so keep a downloaded archive where only its
owner can read it.

### Restoring An Archive

The **Restore** form restores one domain of an archive, under its archived name or a new one, or a
whole cluster archive with its policy for users the cluster already has. It can resume the restored
domains at their archived lifecycle, and leave out ingestor offsets or all runtime state.

Choose the archive file, set the options, and select **Dry run**. The console reads the file once to
measure its size and BLAKE3 digest, then streams it to the leader with the statement's `DRY RUN`
form, showing how many bytes it has read and sent. The dry run reports what the restore would
create: each domain under the name it would have, with its status, start version, models, and
resource versions, and every step it would apply. The planned model run of each domain is drawn
with the [transaction inspector's](#inspecting-a-transaction) view, its memory plan included.

**Restore** streams the archive again and runs the same statement without `DRY RUN`. It stays
disabled until a dry run of the current options and file has planned the restore. The result lists
each step as applied, failed, or not attempted: a restore that fails at a step keeps the steps
before it, and the dialog names the step. A refusal shows the leader's reason, such as a domain
that already exists or an archive that is not a valid backup archive, and changes nothing.

A restore that skips archived state says so. The result lists the restore's warnings above its
report, as `nervix-cli` prints them: the state the restored schedule cannot take, such as a window
whose model changed, with the reason, and [the memory a domain is planned to hold beyond the room of
its servers](memory-planning.md#when-nervix-warns). The REPL prints the same warnings after the
restore's message.

A restore runs outside transactions, so the form refuses while the session holds one. Every attempt
sends the same execution reference, statement, and archive: a lost connection or an unknown outcome
streams the archive again, from its first byte, after a pause of the node's
`--web-console-restoration-backoff`, until the leader answers. A restore answered without a leader is
streamed again as soon as the console's session names one. Once the reference's retry validity
ends without the outcome, the dialog reports it as unknown and names its execution reference: the
cluster's committed `COMMAND_RETRY_VALIDITY`, 15 minutes by default, after the console issued the
reference, when the leader no longer holds a restore under it. The connection must take each chunk,
and the reply must arrive once the last chunk was sent, within the node's
`--web-console-request-timeout`. An unreadable reply, or a reply naming another request or
execution, stops that restore call and likewise reports **unknown** under the restore's original
reference. It
cannot establish that the restore was refused or that nothing changed; a foreign outcome is never
shown as this restore's result.

The leader may admit a restore once it holds the whole archive, so once an attempt has sent the
whole archive without an answer the console can read, or the leader has answered that the outcome
is not known yet, the restore may have run. If the restore then ends without its outcome, because
the browser can no longer read the file, a reply cannot be read, the leader refuses a later
stream, the leader no longer holds the execution reference, or a later request fails without a
recorded outcome or restore step report, the dialog reports the outcome as
unknown under that reference, with what stopped it, and never as a refusal: a refusal of a later
stream says nothing about the earlier one. A file the browser cannot read before any attempt has
sent the whole archive changes nothing, and the dialog reports the restore as refused.

A valid refusal on the first attempt remains definitive. A recovered failure, or a failure with
the restore's step report, gives the restore's result; the dialog retains the steps already applied.
An unrecorded failure of a later request cannot replace an earlier restore's unknown result, even
when it names the same execution reference. Keep the original reference, statement and archive
when recovering that result.

The console never renders what an archive holds beyond the summary a backup reports and the report
a restore returns.

## Domain Lifecycle

The sidebar's domain selector switches the console between domains; the top bar shows the selected
domain's state and runs `START;` or `STOP;` for it. Both statements appear in the REPL as if you
had typed them. See [Start And Stop](domains-and-time.md#start-and-stop).

## Themes

Four themes are available from the top bar: **Dark navy** (the default), **Pure dark**, **D0ZNPP**,
and **Light**.
