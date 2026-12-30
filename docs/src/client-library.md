#  Rust Client Library

*Plexus, the Nervix graph definition language.*

The workspace includes `nervix-client-core`, a native Rust client library built on the same session
gRPC API used by `nervix-cli`. It is the reference implementation of the [Client Implementation
Manual](./client-implementation-manual.md), and [Client Session
Protocol](./client-session-protocol.md) explains the protocol behavior it relies on.

For a complete graph, data-handle lifetimes, credit and failure decisions, read
[Client Ingestors And Emitters](./client-io-architecture.md). A Python program uses the same client
through the [Python Client Library](./client-library-python.md), a Ruby program the
[Ruby Client Library](./client-library-ruby.md), a Java program the
[JVM Client Library](./client-library-jvm.md), and a C or C++ program the
[C And C++ Client Library](./client-library-c.md). Their guides own the host-specific APIs;
[Client Host Bindings](./client-host-bindings.md) owns their shared runtime, lifetimes, failure
mapping and data exchange. Each native binding calls that runtime over this Rust client.

Capabilities:

- `Client::connect(...)` and `Client::connect_with_options(...)`
- `Client::execute(...)`, and `Client::prepare_execution(...)` with `Client::execute_prepared(...)`
  and `Client::execute_prepared_with_cancellation(...)`
- `Client::transaction_status()`, `Client::attach_transaction(...)` and
  `Client::inspect_transaction(...)`
- `Client::list_domains()`, `Client::domain()` and `Client::set_domain(...)`
- `Client::subscribe(...)`, `Client::unsubscribe(...)` and `Client::next_subscription()`
- `Client::attach_domain_clock(...)`, `Client::detach_domain_clock(...)`,
  `Client::domain_clock(...)` and `Client::next_domain_clock_event()`
- `Client::open_ingestor(...)`, with `Producer::send(...)`, `Producer::submit(...)`,
  `Producer::rejoin(...)`, `Producer::pending_submissions()`, `Producer::release(...)` and
  `Producer::close()`
- `Client::subscribe_emitter(...)`, with `EmitterConsumer::next_batch()`,
  `EmitterDelivery::ack()`, `EmitterDelivery::retry()`, `EmitterDelivery::reject(...)` and
  `EmitterConsumer::close()`
- `Client::upload_resource_from_directory(...)` and
  `Client::upload_resource_from_directory_with_identity(...)`
- `Client::download_backup(...)`
- `Client::restore(...)` and `Client::restore_with_reference(...)`
- `Client::next_server_event()`, `Client::next_domain_list()` and `Client::leadership()`
- `Client::suggest(...)` behind the `autocomplete` feature
- `Client::lookup_choices(...)`

Suggestion pages report `Ready`, `MissingContext`, `StaleContext`, or `LookupFailed`. Every
candidate carries a UTF-8 byte text edit against the full input and a continuation requests the
next bounded page.

Structured choice pages carry typed enum variants or domain, resource, and model references beside
separate presentation metadata. The request includes typed dependencies, search, and a
revision-fenced page cursor. `Client::lookup_choices(...)` retries this read-only request across a
session reconnect and returns its `Ready`, `MissingContext`, `StaleContext`, or `LookupFailed`
status without interpreting labels.

Every outcome carries a typed `CommandDisposition`: `Completed`, `Failed`, `NotLeader` with the
leader's endpoints when discovery knows them, `TransactionDetached`, `TransactionTakenOver`,
`OutcomeUnknown` with its cause, `ExecutionReferenceConflict`, `ExecutionReferenceExpired`, or
`PreviewStale`. `CommandOutcome::succeeded()` is true for `Completed`.

Each `execute` call creates one stable execution reference and retains it through leader redirects,
transaction reattachment, and transport reconnects. A successful outcome means the command's
administrative effect is usable on the current live-node set. If the caller drops its future, the
cluster still owns any already-admitted effect; the client sends no cancellation and discards the
reply when it arrives. To submit the same logical request again, prepare it once with
`prepare_execution`, which fixes its execution reference, domain, and upload identity, and pass the
same `ExecutionHandle` to `execute_prepared` after an uncertain, cancelled, or timed-out attempt. A
process that recovers what an earlier one left uncertain builds the handle again from the reported
reference or identity, with `ExecutionHandle::with_reference` or
`ExecutionHandle::with_upload_identity`.

A command reply naming another execution reference ends its session as a protocol violation.
Every request still waiting on that session is interrupted, and the client repeats the original
command through normal session recovery, preserving its reference, query, domain, transaction
position and preview. If recovery cannot finish, the call reports `UncertainCommand` under the
original reference. It never returns the foreign outcome or adopts its transaction or redirect.

A reply of a kind that cannot answer its request, such as a domain listing under a command's
request identity, ends its session the same way, before the client applies anything it carries.
Every request still waiting on that session ends as interrupted and is recovered as after any
other lost session: a command is repeated under its original reference. When recovery cannot
finish, a command reports `UncertainCommand` under that reference and a read such as
`list_domains` reports `RequestInterrupted`, each above the typed `ReplyKindMismatch` that names
the request and the reply's kind. The client adopts no subscription, clock attachment, producer, transaction or
redirect from such a reply. A late reply, whose call stopped waiting, completes nothing and is
followed as before.

The client never repeats an `UPDATE ... STATE` that a lost session may have received, since the server
keeps no outcome of it and a second run could change a row twice. Its call reports `UncertainCommand`
as soon as the session is lost, and returns an answer that leaves the outcome unknown as it is. [Read
What A State Change Did](#read-what-a-state-change-did) says what to do then.

`ExecutionHandle::with_wait_observer` takes a callback that hears the `WaitingOperation` of a command
that waits with no time limit, a `STOP` or a `SYNC`, as soon as the wait begins. Its id names the
operation for `CANCEL '<id>'` and `ENFORCE '<id>'`, which `execute` sends beside the commands the
client waits for, so the same client can end the wait of its own command. The operation's
`kind.can_be_enforced()` is false for a `SYNC`. Cancelling the call's token ends only the wait;
`CANCEL` ends the operation. A `SYNC` ends either way.

`execute_prepared_with_cancellation` takes a `CancellationToken` its caller may cancel. While a
command, `BACKUP` included, waits for its reply, cancelling the token sends `CancelRequest` for it,
and the call keeps waiting for the reply that ends the command. A command the server cancelled
before admitting it fails with `ClientError::RequestCancelled` at `BeforeAdmission` and had no
effect; one it had admitted keeps running, and the call fails with `UncertainCommand` above the
cancellation; one that finished first returns its outcome. A `SYNC` it had admitted ends instead,
and the call returns its failed outcome with the [report](#read-sync-reports). A call cancelled
while no request of it waits for a reply, between attempts or while it reopens a session or follows
a redirect, sends nothing more and fails with `ClientError::CallCancelled`, beneath
`UncertainCommand` when it may already have sent the command. A statement the client serves itself,
or streams on a call of its own, stops where it waits, as when its caller drops the future: an
upload then fails with `UncertainUpload`, and a restore with `UncertainCommand`. The archive
download of a `BACKUP` that completed is not stopped.

The client classifies a command's statements before it sends them, with the Plexus statement
grammar. It builds the grammar once on each thread that prepares a command and keeps it for the
life of that thread: the first command a thread prepares pays for building it, and each such thread
holds about 1.7 MB for it.

Every call is bounded by `ConnectOptions`: `connect_timeout` for each connection attempt (10
seconds by default), `request_timeout` for each request (120 seconds), and `retry_timeout` for the
call with all of its retries and redirects (120 seconds). `BACKUP` uses `backup_wait_timeout`
instead for its command wait and reply (ten minutes), shared across every domain cut, redirect and
reconnect. Every request asks the server for progress reports while it serves the request, and
each report starts the request's and its call's deadlines again, so these deadlines bound how long a
wait goes without its answer or a report rather than how long the command may run: a `STOP` that
waits for the domain's work in motion or a `SYNC` that waits for a replica is answered however long
it takes. All deadline, retry backoff and restoration backoff durations must be between one
millisecond and 24 hours. A call whose deadline passes before a command's outcome is known fails
with `ClientError::UncertainCommand`, which names the execution reference. An `https://` server is
verified only against `ca_certificate_pem`: the client loads no system roots, so a TLS connection
needs the certificate authority that signed the server's certificate.

Every call returns its failure as an `error_stack::Report<ClientError>`. The report's current
context, `report.current_context()`, is the failure a caller acts on, and the frames beneath it
keep its cause: a call's transport status, the wire codec's report beneath `EncodeRequest`,
`InvalidUploadReply` or `InvalidRestoreReply`, the name's report beneath `InvalidResourceName`, a
local archive's I/O error beneath `BuildUploadArchive` or `ReadRestoreArchive`, and the
`BackupDownloadError` beneath `BackupDownload`. A failure that may hide an admitted command or an
installed upload is `UncertainCommand` or `UncertainUpload` above the failure that left the
outcome unknown, so the execution reference or upload identity is read from the current context
and the cause from the frame beneath it. The client decides retries, session recovery and
uncertainty from those typed contexts, and a caller needs no text to decide either; `{report:#}`
renders the whole chain for display.

A panic in a task the client runs for the session, such as its exchange reader, an upload's or a
restore's feeder, or a follower that restores subscriptions, consumers, producers or a clock,
poisons the session. Every call waiting on the session, the events waits included, and every later
call on it fails with `ClientError::Fatal`, which names the task, and `Client::poisoned_by` reports
it. A producer refuses a new batch with `ProducerError::Fatal`, which has that failure beneath it,
and still hands out the outcome of each batch it already held. The client never ends the process and
installs no panic hook; a panic in a call the application itself awaits keeps unwinding into the
application, as Rust panics do. A fatal failure is never expected, because it is a defect in the
client: stop the process once one is reported. The [host
bindings](./client-host-bindings.md#fatal-client-errors) poison a session the same way.

`ConnectOptions` also owns `retry_backoff` and `retry_max_backoff` (100 ms and 1 s by default),
`restoration_backoff` and `restoration_max_backoff` (1 s and 30 s), positive subscription
record/frame retention and aggregate retention multipliers, upload, restore and request frame queue
capacities, and the server notice bounds `notice_capacity` and `notice_bytes`. These are local to
the client process and never sent to the server. The native client's
`ClientCapabilities::from_options` validates these values and all derived byte bounds once. Retry
and restoration delays each double within the selected ceiling. Retry delays pace reconnection,
transport failures and outcomes for which the server provides no announcement. A request waiting
for leadership or write readiness resumes as soon as its session announces it, within
`retry_timeout` or `backup_wait_timeout` for the `BACKUP` command.
Subscription defaults retain 32 events and one frame per subscription, with four times those bounds
in total. Upload and restore each queue eight frames by default, and each session's requests queue
32 frames. The client retains at most 128 unread server notices and 1 MiB of them by default, each
notice charged its text and its in-memory header. The
[CLI capability table](client-tools-cli.md#connection-capabilities) lists the corresponding Rust
field names with hyphens in place of underscores and their complete bounds.

`ConnectOptions` also sets the HTTP/2 transport of every connection the client opens. While a call
is open on a connection, and the session exchange is one for as long as a session lives, the client
pings its node once `keepalive_interval` (30 seconds by default) passes without a frame of any call
or the answer to an earlier ping arriving, and treats the connection as lost when the ping is not
answered within `keepalive_timeout` (20 seconds). A node that vanishes without closing the
connection, after a network cut or on a frozen host, is therefore noticed within about 50 seconds
even when no request waits for an answer: a subscription or consumer that is only waiting for data
is interrupted and restored on a new session, exactly as after any other transport failure. A
connection that carries data sends no pings, and a quiet one sends one per interval. Both keepalive
values take the deadline bounds above. `stream_window_bytes` (2 MiB by default) and
`connection_window_bytes` (5 MiB) are the HTTP/2 receive windows: how many bytes of one call, and of
all calls on the connection together, the node may send before the client has read them. A stream
window takes 1 through 2,147,483,647 bytes, the HTTP/2 maximum; a connection window takes 65,535
bytes, the window every HTTP/2 connection starts with, through the same maximum.

The rest of every connection's limits are options too, each defaulting to the value the libraries
beneath the client used before it declared them:

- `call_queue_capacity` (1,024): how many calls queue for a connection while it is opened. The next
  caller waits until one of them is sent; no call fails for want of room.
- `header_list_bytes` (16 KiB): the largest header list, headers or trailers, the client accepts
  from the node on one call, each field counted as HTTP/2 counts it, its name and value plus 32
  bytes. A list that reaches the bound refuses that call; the node's own answers are far smaller.
- `send_buffer_bytes` (1 MiB): how many request bytes one call queues for the connection before it
  waits for the node to read.
- `max_error_reset_streams` (1,024): how many calls the client resets for the node's protocol errors
  before it ends the connection with `ENHANCE_YOUR_CALM`, the same protection the node's listener
  keeps against its clients.
- `remembered_reset_streams` (50) and `reset_stream_duration` (1 second): how many calls the client
  cancelled it remembers at once, and for how long, so that frames the node sent before it learned of
  a cancellation are ignored rather than counted as protocol errors.
- `data_frame_budget_permille` (500): the framing overhead of small DATA frames one connection may
  hold unread, in thousandths of `connection_window_bytes`. HTTP/2 flow control counts the bytes
  DATA frames carry, not the frames, so every nonempty frame shorter than 256 bytes counts its
  shortfall from 256 until the client reads it, larger frames give budget back, and a node that
  exceeds the budget is disconnected with `ENHANCE_YOUR_CALM`. A frame the client discards rather
  than holds, for a call its caller cancelled or whose answer the caller stopped reading, costs the
  budget nothing, however many arrive. As a share of the window, it lets
  the node fill any window with frames of the same average size, 256 / (1 + permille / 1000) bytes,
  about 171 bytes at the default: half the window, 2.5 MiB at the default window.
- `max_empty_data_frames` (100): how many empty DATA frames that end no call the node may send over
  the life of one connection, beyond the one each call may receive when it opens and after each
  nonempty DATA frame, before the client ends the connection with `ENHANCE_YOUR_CALM`.
- `connection_attempt_delay` (300 milliseconds): when a node's host name has both IPv4 and IPv6
  addresses, how long the attempt to the family the resolver answered first runs before the other
  family is tried too, RFC 8305's Connection Attempt Delay. It takes 10 milliseconds, the shortest
  RFC 8305 permits, through 2 seconds, its maximum.

The header list, send buffer, both reset counts, the data frame budget share and the empty frame
count each take every positive 32-bit value, and the reset duration the deadline bounds above; a
host binding refuses zero, or a value beyond 32 bits, before it connects. A share whose bytes of
the connection window do not fit the platform's address space is refused before connecting.

The other transport choices are fixed rather than options, each for the reason given:

- The client does not ping a connection that has no call open, because the next call's connect and
  request deadlines find a dead connection, and it never sizes its windows adaptively, because
  adaptive sizing would grow them past the declared windows.
- The largest frame it accepts is 16 KiB, the `SETTINGS_MAX_FRAME_SIZE` RFC 9113 starts every
  connection with and every peer must accept; the node's listener fixes the same, and the windows,
  not the frame size, bound what a connection buffers.
- The header compression table the node may use is 4,096 bytes, the `SETTINGS_HEADER_TABLE_SIZE`
  RFC 7541 and RFC 9113 start every connection with.
- Before the node's first SETTINGS frame says how many calls it allows, the client opens at most 100,
  the number RFC 9113 recommends every peer allows.
- The node may open no call towards the client: the client sends `SETTINGS_ENABLE_PUSH` as 0 and a
  `SETTINGS_MAX_CONCURRENT_STREAMS` of 0, so no call the node opens can wait to be accepted either.
- Every connection sends small writes at once, without Nagle's delay, since pings, window updates and
  the session's request frames are small writes the node waits for, and asks the kernel for no TCP
  keepalive, since HTTP/2 pings already watch every connection with a call open.
- The channel applies none of tonic's optional request timeout, concurrency limit or rate limit: every
  call carries the client's own deadlines above, and each session's request frames are bounded by
  `request_frame_capacity`.

`ConnectOptions::seed_servers` lists the further servers the client opens its first session on,
after the server it connects to, and reconnects through later. It holds at most
`ConnectOptions::MAX_SEED_SERVERS`, 32 servers, the same bound as the endpoints the client learns
from redirects and leadership observations: `Client::connect_with_options` refuses a longer list
with `ClientError::TooManySeedServers` before it connects.

Native connections resolve a hostname through Hickory. By default the client loads the host's
resolver configuration and hosts file once at connection setup. `ConnectOptions::dns` can name a
different `DnsConfiguration` or an already loaded `DnsResolver` shared with the caller's runtime.
The same resolver is reused for initial connections, seeds, redirects, and reconnects. Each new
connection uses its current cached DNS answer, tries the addresses of the first answer's family in
order, starts the other family's addresses when 300 milliseconds pass without a connection, and
keeps the URL's hostname for HTTP/2 authority and TLS verification. The connection timeout, ten
seconds by default, includes lookup and all connection work; a failed DNS configuration returns
`LoadDnsConfiguration`, and a failed lookup stays in the connection error's cause chain. DNS does
not change execution identities, subscriptions, transactions, or cancellation.
[Name Resolution](name-resolution.md) describes the resolver.

Minimal example:

```rust
use nervix_client_core::{
    Client, ConnectOptions, DomainName, SubscriptionEvent, SubscriptionRequest,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = ConnectOptions::default().with_basic_auth("default", "nervix");
    let domain = DomainName::parse("default")?;
    let client =
        Client::connect_with_options("http://127.0.0.1:47391", Some(domain), options).await?;

    let result = client.execute("SHOW CLUSTER STATUS;").await?;
    println!("{}", result.message);

    let request = SubscriptionRequest::new("sampled_orders", "orders")
        .dropping()
        .with_batch_sample_rate("0.1")
        .with_where_clause(
            nervix_plexus::parse_expression("input.tenant = \"acme\"")?
        );
    client.subscribe(&request).await?;

    if let SubscriptionEvent::Rows(rows) = client.next_subscription().await? {
        for line in rows.display_lines()? {
            println!("{line}");
        }
    }
    client.unsubscribe("sampled_orders").await?;
    Ok(())
}
```

A subscription delivers typed rows against the schema its subscribe reply announced. A cell is a
`wire::CellView` of its field's exact type: a `DATETIME` is a `Timestamp`, and a `DURATION` a
`DurationValue`, whose `nanoseconds()` is its signed 64-bit count. A `DECIMAL` is a
`DecimalCellView`: `unscaled()` counts units of the field's last digit, so `19.90` under scale 2 is
`1990`, and `value(ty)` reads it under the `DecimalType` its field declares, as a `DecimalValue`
whose text is canonical. `SubscriptionRowsEvent::display_lines()` renders each row as one JSON
object, prefixed with its branch key as `key=<object> payload=<object>` on a parametrized relay. A
sensitive field reads `"<masked>"`, a duration uses its literal, such as `"1h 30m"`, and a decimal
is text with every digit of its scale, such as `"19.90"`. The other subscription events report rows
a dropping subscription could not deliver, rows it skipped, and the end of the subscription with its
reason. `RelayChanged` means the relay was redefined and the announced schema no longer describes
its rows. `RelayRemoved` means the relay or its domain no longer exists. The end is the last event
of that subscription, and the client never opens it again on its own, because a new session would
not change why it ended. `Client::subscription_lifecycle(&name)` reads it as `Ended` from the moment
the end arrives until you subscribe again under the same name, which opens a new generation that
announces the relay's current schema, or unsubscribe, which completes without a request and releases
the name. An end whose session ended before you read it is still reported, once, after the events
that session left unread are dropped; a subscription whose events overflowed reports the overflow as
its last event instead. See [Sessions](sessions.md#subscription-lifecycle).

A subscription the server acknowledged, and did not end, outlives its session. When the session
ends, `next_subscription()` reports `Interrupted`, the gap before the subscription opens again, and
the client opens it again as a new generation on its next session, expecting the schema the
generation it replaces announced. When that session refuses it because its relay or the relay's
domain no longer exists, or because the relay was redefined so that it announces another schema, the
subscription ends: `next_subscription()` reports `Ended` with `RelayRemoved` or `RelayChanged` and
the server's message, exactly as when the server ends a generation, and the client never opens it
again on its own. When the session refuses it for any other reason, `next_subscription()` reports
`RestorationFailed` with its `SubscriptionRestorationCause`, the server's message and the
`RestorationWait` the next attempt waits for: the session holds a transaction, the statement, name
or filter was refused, the serving node could not open it now, the session rejected the request
without serving it, or the attempt failed in the client. The client keeps trying on that session
until the subscription opens, the session ends, or the subscription is deleted, and it sends each
attempt again only once what its wait names has happened:

- `Announcement`: the server registered the refusal and announces when its cause has passed.
- `TransactionEnd`: the session holds a transaction, and the client waits until the transaction it
  learned its session holds is no longer active; the wait is over at once when it holds none.
- `RequestAnswered`: the session already had as many requests in flight as it admits, and the
  client waits until another of its requests on the session has its terminal reply.
- `Retry { after }`: nothing announces that the cause has passed, and the client sends the attempt
  again after `after`. Only these declared retries take the backoff, which starts at
  `restoration_backoff` and doubles with each declared retry up to `restoration_max_backoff` (one
  second and thirty seconds by default).

An event that arrives between the refusal and the wait still ends the wait, so a wait never misses
its event; a burst of them costs at most one more attempt. A wait stops at once when the
subscription is deleted or the session ends.
`Client::subscription_lifecycle(&name)` reads the state a subscription is in. `subscribe` and
`unsubscribe` reopen a closed session like every other call. Deleting a
subscription that no open session holds, because its session ended or the current session refused to
open it again, completes without a request and releases the name.

An unanswered reopening ends its session at `request_timeout`. The exchange reader then stops
routing frames and wakes the subscription reader, which opens the next session even when the
preceding transport is still connected. The client reports no `RestorationFailed` event for an
unanswered request. The subscription stays desired and resumes at the new session's live edge;
records published during its gap are not replayed.

## Backing Up

`execute` runs `BACKUP CLUSTER TO '<file>';` and `BACKUP DOMAIN [<name>] TO '<file>';` as one
command and then downloads the archive the backup assembled into the named file. The download is
not bounded by the client's command wait; each frame must arrive within the request timeout. The
client writes a private file beside the destination and moves it over the destination only once
the archive's size and BLAKE3 digest match the backup's summary, so the file never holds a partial
archive, and on Unix only its owner may read it. A download that fails in transport starts again
from the first byte while the server retains the archive. When the node the session is on does not
retain the archive and names the node that does, the client downloads it from that node over a
connection of its own, and the session stays where it is.

The outcome's `backup` field carries the summary: the archive's size and digest, the capture time,
the instant the server stops retaining it, whether resource bytes are included, the number of
users, and each domain's revision, section count and bytes. A download that still fails returns
`ClientError::BackupDownload` with the backup's execution reference, above the typed
`BackupDownloadError` that says why. Running the same `ExecutionHandle` again returns the recorded outcome and
downloads the archive again, and `Client::download_backup(reference, summary, destination)`
downloads a summary's archive directly. A download releases the archive on the server once the
server has queued its last frame, and a later download of it is refused.

For recovery from another process, `Client::prepare_backup_with_reference(backup, reference)`
creates a handle for `execute_prepared` with that durable reference. Select the original domain
and retain the scope, resources and capture options; the destination file may change. The server
enforces the semantic binding and retry validity. Each explicit wait attempt is bounded again by
`backup_wait_timeout`, and does not renew archive retention. `TIMEOUT` in Plexus remains a separate
budget for each running domain's cut, so a cluster capture may validly exceed that duration.

`execute` refuses `DESCRIBE BACKUP`, which `nervix-cli` serves from a local file without a server;
the `nervix-backup` crate's `describe_archive` reads and verifies an archive for other Rust
programs. See [Backup And Restore](backup-and-restore.md).

## Restoring

`execute` runs `RESTORE CLUSTER FROM '<file>' ...;` and `RESTORE DOMAIN <name> ... FROM '<file>'
...;` by streaming the named local archive to the leader on the session service's restore stream,
beside the session; it refuses both inside a transaction. `Client::restore(restore, on_progress)`
runs a parsed `Restore` the same way and reports each number of archive bytes it hands to the
transport to `on_progress`, and `Client::restore_with_reference(restore, reference, on_progress)`
runs it under an execution reference the caller chose. The client reads the file once to declare
its size and BLAKE3 digest, and sends it in 256 KiB chunks.

A restore is not bounded by the client's retry deadline: each frame must reach the transport within
the request timeout, and so must the reply once the last frame was sent. After a redirect, a lost
connection, or an answer that the restore still applies, the client streams the archive again under
the same execution reference, which joins the restore or returns its recorded outcome, so a leader
change resumes a restore instead of repeating it. An error that may hide an admitted restore is
`ClientError::UncertainCommand` with the restore's execution reference, and running the restore
again under that reference recovers its outcome.

A restore reply naming another execution reference ends the session used for its attempt and
returns `UncertainCommand` under the restore's own reference, above
`ExecutionReferenceMismatch`. The outcome remains unknown even if the foreign reply reports a
failure. Repeat with `restore_with_reference` and the original reference, statement and archive to
learn the restore's own outcome.

An unreadable restore reply, including a malformed frame, a message above the receive limit,
a verified reply that cannot be decoded or one naming another transport request, leaves that
original execution uncertain. The client ends the session selected for the stream and interrupts
its pending requests, preserving any replacement installed while its reply was outstanding. Keep
the exact statement and archive and pass their original reference to `restore_with_reference` to
recover the outcome. The report retains the typed validation cause or tonic's bounded receive
failure. Missing or empty local archives, authentication refusals and valid declared stream
refusals remain definitive if no earlier attempt could have been admitted. The shared bindings
classify uncertainty as `NX_ERROR_UNCERTAIN`; the CLI exits with status 3 and prints the execution
reference.

Uncertainty survives a later attempt. After the client handed over a whole archive without
learning its outcome, or received `OutcomeUnknown`, a later archive-open/read error, refusal
before admission, or expired execution reference cannot establish what that earlier attempt did.
The client returns `UncertainCommand` with the original reference and retains the typed later
cause beneath it. Restore the original file if needed and repeat the same statement and archive
under that reference to recover the outcome. An outcome recovered from the command record, or a
failure carrying the restore's report, still establishes the result, including any steps applied
before a recorded failure.

The outcome's `restore` field carries the typed `RestoreReport`: the mode, the archive's size and
digest, the capture time, what the users step did, each restored domain, and each step's outcome.
With no earlier uncertain attempt, a stream the leader refused before the restore ran is a failed
outcome whose message names the typed failure.

## Uploading A Resource

`execute` serves `UPLOAD RESOURCE` itself, under the upload identity its `ExecutionHandle` fixed.
`Client::upload_resource_from_directory(identifier, directory, on_progress)` uploads a directory as a
version of a resource in the selected domain under a new identity, and
`Client::upload_resource_from_directory_with_identity(identifier, directory, domain, identity,
on_progress)` under one the caller chose. Every call of one upload carries the same identity and
archive, so sending the same archive again under the identity recovers the version an earlier call
installed rather than installing another. An error that may hide an installed version is
`ClientError::UncertainUpload` with the identity. While the session holds an active transaction,
both refuse the upload before sending anything, as `execute` refuses every client-local statement:
a version is never transaction content, so reverting the transaction could not take it back.

`CommandOutcome::resource_upload` retains the upload identity, assigned version, answering call's
origin and call count, and optional typed `UploadFailure`. `IdentityConflict` means the identity
already names another archive; its `version` is the version bound to that identity. Preserve the
original identity and bytes when recovering that upload, and use a fresh identity for a different
logical upload. The failure is absent for a successful upload, and `resource_upload` is absent for
any other command; read the typed cause from it, never from the diagnostic text.

The other libraries read the same typed failure from their outcomes, which each guide shows with
a tested example: [Python](client-library-python.md#execute-plexus),
[Ruby](client-library-ruby.md#execute-plexus), [JVM](client-library-jvm.md#execute-plexus) and
[C and C++](client-library-c.md#execute-plexus).

## Following A Domain Clock

`execute` routes `ATTACH DOMAIN CLOCK;` and `DETACH DOMAIN CLOCK;` the way it routes `USE`: it sends
them as typed attach and detach requests for the selected domain and never as commands. Without a
selected domain they fail with `ClientError::NoActiveDomain`, and while a transaction is active they
are refused like every other client-local statement. `Client::attach_domain_clock(domain)` and
`Client::detach_domain_clock(domain)` send the same requests for a domain named explicitly and
return the typed `DomainClockAttachOutcome` and `DomainClockDetachOutcome`, whose dispositions tell
an attachment from each refusal.

Once attached, `Client::domain_clock(&domain)` returns an `AttachedDomainClock` holding the newest
clock and accepted tick the session received. It is a copy taken when it is called, which later
frames do not change, so a caller reads it again for a newer clock. `latest_tick()` gives the tick
id, logical boundary, authority UTC observation, and serving node's logical reading; `frontier()`
gives that boundary. It answers with the same vocabulary arithmetic the cluster runs,
`DomainClockState::logical_time_at` and `DomainAdmissionWindow::reached`, for a UTC instant the
caller supplies:

```rust
use nervix_client_core::{DomainClockEvent, DomainName, Timestamp};

let domain = DomainName::parse("simulation")?;
client.set_domain(Some(domain.clone())).await;
client.execute("ATTACH DOMAIN CLOCK;").await?;

let clock = client.domain_clock(&domain).expect("the session follows this clock");
let now = Timestamp::now();
let logical_now = clock.logical_time_at(now)?;
if let Some(frontier) = clock.frontier() {
    println!("latest accepted tick boundary: {frontier}");
}
if let Some(window) = clock.admission_window(now)? {
    // The newest center the ingestor has reached, admitted within SKEW on either side.
    let occurred_at = window.latest_center();
    println!("{logical_now}: send events stamped {occurred_at}");
}

match client.next_domain_clock_event().await? {
    DomainClockEvent::Observed(observed) => println!("{}", observed.clock),
    DomainClockEvent::Ticked(ticked) => println!("tick {}", ticked.tick.tick_id),
    DomainClockEvent::Ended(ended) => println!("ended because {}", ended.reason),
    DomainClockEvent::Interrupted(gap) => {
        println!("{}: session lost; the clock is attached again on the next session", gap.domain)
    }
    DomainClockEvent::RestorationFailed(failure) => {
        println!("{}: {}; attaching again {}", failure.domain, failure.message, failure.wait)
    }
}
```

`logical_time_at` reads an unpaced clock as UTC itself and rounds a paced projection down;
`wall_duration_until(now, target)` returns the physical wait until a logical instant, rounded up so
waiting it never arrives early by the caller's own UTC, and zero once the instant is reached;
`admission_window` returns `None` for an unpaced clock, whose ingestors admit every timestamp. A
stopped or uninstalled clock answers every question with a typed `DomainClockReadError`, and an
answer outside the timestamp or duration range is `DomainClockReadError::Arithmetic`. The answers
hold for the caller's UTC: a host whose UTC is offset from the cluster's reads logical instants and
admission centers shifted by that offset multiplied by the rate, and physical waits that end early
or late by the offset itself.

`Client::next_domain_clock_event()` reports what the session receives after each attach reply:
`Observed` with a changed clock, `Ticked` with the newest accepted progress, `Ended` when the server
ended the attachment because the domain no longer exists on the serving node, and `Interrupted`
when the session holding an attachment ended. An attach reply produces no event: `domain_clock`
reads the clock it carried, and the first event after attaching to a running paced clock is
normally its newest tick. Events are coalesced per domain, so a caller that reads none never holds
the session's reader up. The newest state replaces an unread state and the newest tick an unread
tick, and an unread state arrives before a tick of its generation. An interruption discards the
unread observations before it, an end discards everything unread about its domain, the newest
restoration failure replaces an unread one, and a detach discards every unread event of the domain.
Domains are reported in the order of their first unread event. While a clock is interrupted,
`domain_clock` keeps the clock the lost session reported last, without a tick, and another lost
session before the clock is restored reports no second interruption. After a reconnect, the client
attaches every followed clock again on the new session before any other request, and the clock
that attachment reports follows the interruption as an `Observed` event; changes in between are not
reported. When the new session answers that attach while the old session still holds the
attachment, as after a redirect to the leader, the attachment moves without an interruption: a
clock that stays paced in the same generation keeps its newest tick, so `domain_clock` is never
older than a tick event already taken, and a `Ticked` event of the new session follows only for a
newer tick. A new session
that answers the attach with the domain not found ends the attachment with `Ended`, as the server
would. A node that is still starting answers that attach only once it has installed the cluster's
committed domains, so a restart never ends an attachment. When the new session refuses that attach
for any other reason, the event is `RestorationFailed` with its `DomainClockRestorationCause`, the
server's message and the `RestorationWait` before the client sends the attach again on the same
session: the session holds a transaction, and the attach waits for `TransactionEnd`; it rejected the
request because the session had as many requests in flight as it admits, and the attach waits for
`RequestAnswered`; or it rejected the request for another reason or the attempt failed in the
client, and the attach waits for a declared `Retry`, which starts at `restoration_backoff` on each
new session and doubles with each declared retry up to `restoration_max_backoff`, one second and
thirty seconds by default. A clock's attach is never announced. The wait ends at once when the
client detaches the clock or the session ends. An attach the session leaves
unanswered past `request_timeout` ends that session, and the next one attaches the clock again. Waiting for the
next event reopens a closed session when a followed clock waits for it, including a call already
waiting when the unanswered attach ends its session; a failure to open one is returned while the
clock keeps waiting, and the next call tries again. A read reopens a session only when it finds no
event unread, so a lost session's `Interrupted` is returned first, even when the session ends while
that read is deciding what to do and no server can be reached. A detach, or an end, stops
following the domain, and `domain_clock` returns `None` for it afterwards. A detach while a clock
waits to be restored reaches the current session: a closed session is opened again first, which
attaches the clock before the detach releases it, and an open session that has not restored the
clock answers `NotAttached`, after which the client no longer follows it either. The client never
attaches the clock again behind the detach: an attach it already decided to send to restore the
clock is sent first, and the detach releases what it attached, while a restoration that would
attach the clock during the detach waits for it to end and attaches the clock only if the client
still follows it.

C and C++ clock accessors and ownership are described in the
[C and C++ Client Library](client-library-c.md#follow-a-domain-clock).


## Events Across Reconnects

An authenticated client keeps the credential identity it signed in with. If that credential is
replaced or the account is disabled, `ClientError::AuthenticationRevoked` ends automatic
reconnection and handle restoration. Re-enabling a disabled account never revives an earlier
session. Open a new `Client` with the current password once the account is enabled. When an already
sent command loses its reply, the client keeps its execution reference in `UncertainCommand`, so the
same account can learn the outcome from a new session. Uploads similarly retain their upload
identity.

`next_subscription()`, `next_domain_clock_event()`, and `next_server_event()` read streams that
belong to the client rather than to one session, so a reader keeps calling them across reconnects:

- When a session ends, `next_subscription()` reports `Interrupted` for every subscription that
  session held and the server had not ended, reopens a session, and opens each of them again as a
  new generation. With nothing to restore it waits for the next session the client opens, for
  example for its next command, and delivers the events of subscriptions opened there.
- `next_domain_clock_event()` reopens a session while a followed clock waits to be attached again,
  as described above.
- `next_server_event()` never opens a session itself. Notices end with the session that delivered
  them, including the ones not read yet, and the stream continues with the notices of the next
  session. Each `ServerEvent` carries the notice's `level`, its `kind` (`NoticeKind::Membership`,
  `Leadership`, `ClusterParameters`, `Runtime`, `ControlPlane` or `Licensing`) and its display text; a reader
  routes notices by `kind` and never by their text. A `Runtime` notice about an error of a graph node
  also carries `error: Some(ReportedError)`, the error's `MessageErrorClass` and the producing node's
  `NodeRef`, which a reader selects runtime errors by; every other notice carries `None`.

A failed read leaves its stream open. `ClientError::EventOverflow` from `next_server_event()` means
notices arrived faster than they were read: the client dropped the ones it held, and the next read
returns the notices that arrived after that gap. An error from reopening a session, such as
`ClientError::RetryDeadline` or `ClientError::ConnectServer`, leaves subscriptions and clocks
waiting to be restored, and the next read tries again. Only `ClientError::SessionClosed` ends a
stream: the session ended and the client knows no server to open another on, as happens to a
client built with `Client::from_channel` that has not been redirected.

A read may be dropped at any time, for example when another branch of a `select!` completes first,
and so may any other call. A session such a call had already opened is still restored completely:
the client goes on to open every subscription, clock, producer and consumer it holds there.

## Producers

`Client::open_ingestor(domain, ingestor, expected_fields, limits)` attaches a producer to a
[client ingestor](ingestors.md#client-ingestors) of the domain named explicitly, on the session's
current exchange. `expected_fields` must be exactly the ingestor's input schema, including each
field's optionality and sensitivity, and `limits` asks for the batches and bytes the producer may
have outstanding. A refusal is `ClientError::ProducerRefused` with its typed
`ClientProducerRefusal`, and leaves nothing attached. The returned `Producer` reports what the open
established through `description()`: the schema, the `START` generation, the endpoint contract and
attachment, the ingestor's policy, and the granted credit.

```rust
use std::num::{NonZeroU32, NonZeroU64};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use nervix_client_core::{ClientProducerLimits, DomainName, IngestorName, ProducerOutcome};

let producer = client
    .open_ingestor(
        DomainName::parse("shop")?,
        IngestorName::parse("orders_in")?,
        expected_fields,
        ClientProducerLimits {
            batches: NonZeroU32::try_from(16)?,
            bytes: NonZeroU64::try_from(8 * 1024 * 1024)?,
        },
    )
    .await?;
let rows = RecordBatch::try_new(
    std::sync::Arc::new(producer.arrow_schema()),
    vec![
        std::sync::Arc::new(StringArray::from(vec!["o-1"])),
        std::sync::Arc::new(Int64Array::from(vec![1200])),
    ],
)?;
match producer.send(producer.batch(&rows)?).await? {
    ProducerOutcome::Completed => println!("delivered"),
    ProducerOutcome::NotAdmitted { refusal, .. } => println!("not admitted: {refusal:?}"),
    ProducerOutcome::Rows(rows) => {
        for row in &rows.incomplete {
            println!("submitted row {}: {:?}", row.row, row.result);
        }
    }
    ProducerOutcome::OutcomeUnknown { cause, .. } => println!("replay decision: {cause:?}"),
}
producer.close().await?;
```

`Producer::batch` and `ProducerBatch::from_record_batch`, behind the `arrow` feature, write a record
batch as the canonical stream the server accepts after checking it against the producer's schema and
row limit; `ProducerBatch::from_arrow_ipc` takes a stream the application already wrote.
`Producer::arrow_schema` names the Arrow type of each field; a `DURATION` is `Duration(Nanosecond)`,
built as a `DurationNanosecondArray` of signed counts, and a delivery's `record_batch` holds the
same. A `DECIMAL<p, s>` is `Decimal128(p, s)` up to 38 digits and `Decimal256(p, s)` above, built as a
`Decimal128Array` or `Decimal256Array` of unscaled integers that carries those digits; a batch whose
column has other digits, or a value with more digits than `p`, is refused.

`send` waits for credit, submits the batch, and returns its terminal outcome. `submit` returns once
the producer holds the batch, and `rejoin` waits for that submission's outcome. A submission keeps
its share of the credit until the application observes its outcome, so a producer whose application
stops reading outcomes stops being granted room for new batches. Cancelling a `send` or `rejoin`
future never loses the batch or its outcome: `pending_submissions()` lists every submission the
producer holds with its outcome once it has one, `rejoin` resumes the wait without sending the batch
again, and `release` lets go of a submission and its credit.

When a submitted batch has noncompleted rows, `ProducerOutcome::Rows` gives the original row count
and an ordered list of those rows. Indices start at zero. Every row absent from that list
completed. If row 7 of a 20-row batch fails or is throttled, the list has one entry with index 6.
`ClientRowResult::Rejected` and `ClientRowResult::AckTimedOut` carry a bounded message.
`ClientRowResult::Interrupted` has an unknown outcome and may already have effects.
`ClientRowResult::Throttled { retry_after }` reports a row dropped by a `RATE LIMIT … SKIP` clause
together with the clause's wait duration. `ClientRowResult::NotTaken` reports a row that never
entered the graph because a `RATE LIMIT … PAUSE` clause stopped admission and the producer ended
(for example after a domain `STOP` or contract change) before the client could finish sending the
remaining rows. An entirely successful batch returns `ProducerOutcome::Completed`.

The producer keeps a batch—and any `NotTaken` suffix returned by `RATE LIMIT … PAUSE`—until the
server admits it. While admission is suspended (including during a rate-limit pause) the batch or
continuation waits, and once admission opens again the client asks for fresh credit and sends the
`NotTaken` suffix ahead of any later batch of that producer so later batches never overtake paused
rows. A batch the server refused as `Suspended`, `Busy` or `Draining` is sent again after the
ingestor's declared backoff (or immediately when admission reopens after a suspension). When the
attachment ends first, because the session was lost, the ingestor moved to another node or its node
stopped, the producer restores its attachment automatically and sends the batch or its held
`NotTaken` suffix on the next attachment. If a domain `STOP` or contract change ends the producer
while a `NotTaken` suffix is still held, `send` and `rejoin` resolve with `ProducerOutcome::Rows`
naming the unaccepted rows as `NotTaken` (and accepted rows absent as completed) so the application
can reopen after `START` and resend only those rows. The client restores the session for held work
by itself, without another call, and this wait has no limit of its own. `NotAdmitted` therefore
reports a batch the server cannot take as it is, `InvalidBatch` or `CreditExceeded`, or a batch
whose producer ended before any row was accepted, `ProducerEnded`: the application closed or dropped
the producer, it needs a new open, the client knows no server to restore the session on, or a fatal
failure of the client ended the session, which the outcome's message then names. The client never
replays a batch that failed, was throttled, or whose outcome is unknown. A batch that was sent when
the session ended, also through a fatal failure, is reported as `OutcomeUnknown` with
`SubmissionUncertainty::SessionLost`. `Producer::admission()` tells whether
batches are admitted now and `Producer::end()` how the producer ended: `Closed`, `Ended` with the
server's reason, or `ReopenRequired`. The same handle restores an attachment after reconnect only
when the domain generation, endpoint contract, schema, policy and credit grant still match.
`connection()` reports active, interrupted, restoring, reopen required or closed. A restoration the
session refuses for now stays restoring and waits as a subscription's does: for the server's
announcement when the refusal says one follows, for another of its requests to be answered when the
session had too many in flight, and otherwise for a declared retry of the restoration backoff;
closing the producer ends that wait at once. A changed or removed endpoint requires the application
to open another producer. `close` takes the producer by reference and releases its attachment from a
task of its own, so a caller that stops waiting still releases it; a second close, or a close while
the producer waits to be restored, returns at once. Dropping a producer closes it without waiting.

## Emitter Consumers

`Client::subscribe_emitter(domain, emitter, expected_fields, limits)` opens a competing consumer
of a `CLIENT CONSUMER EMITTER` on the current session. The field list is exact, including order,
optionality and sensitivity. The open reserves its requested credit before it succeeds. The
returned `EmitterConsumer::description()` reports the schema, emitter ACK window, timeout and
retry pacing, maximum batch rows and bytes, and granted credit. A refusal is
`ClientError::ConsumerRefused` with a typed reason.

```rust
use std::num::{NonZeroU32, NonZeroU64};
use nervix_client_core::{ClientConsumerLimits, DomainName, EmitterName, EmitterSettlement};

let consumer = client.subscribe_emitter(
    DomainName::parse("shop")?,
    EmitterName::parse("app_output")?,
    expected_output_fields,
    ClientConsumerLimits {
        batches: NonZeroU32::try_from(8)?,
        bytes: NonZeroU64::try_from(8 * 1024 * 1024)?,
    },
).await?;
while let Some(delivery) = consumer.next_batch().await? {
    let batch = delivery.record_batch()?; // `arrow` feature
    process(batch).await?;
    assert_eq!(delivery.ack().await?, EmitterSettlement::Confirmed);
}
consumer.close().await?;
```

`record_batch` accepts a delivery only when its Arrow IPC stream declares exactly the Arrow schema
of the fields the emitter declares and holds one record batch of the delivery's member count; any
other stream returns a typed `EmitterBatchDecodeError`, above the Arrow cause when one occurred.
`EmitterDelivery::decode_record_batch(fields,
batch, members)` applies the same check to bytes an application kept: it takes the fields of
`consumer.description()`, a delivery's `batch` bytes and its `members`, and needs no live delivery.
Both methods return the same decoder report directly; the caller decides whether the bytes are
received data or local application input.

`delivery.retry().await` keeps the same bytes and asks the server to reassign after physical
backoff. `delivery.reject(reason).await` sends one bounded, non-sensitive reason to the emitter's
error arms for all members. Each reassignment carries a new reference; a
stale reference reports `StaleReference`. Reading, receiving, or decoding the batch is never an
ACK. A server attachment ends with its session or endpoint. Applications using the sample loop
should handle `ClientError::ConsumerInterrupted` explicitly: the first read after a session loss
or endpoint relocation returns it, and later reads use a fresh attachment if its generation and
contract still match. `connection()` reports its current state; a restoration the session refuses
for now stays restoring and waits as a producer's does. A changed or removed endpoint
returns `ClientError::ConsumerReopenRequired` and needs an explicit new open. An old delivery cannot
ACK through the new attachment; its reference expires,
and a settlement whose answer was lost returns `ClientError::SettlementUnknown`. The Rust client's
exchange reader continues to route producer outcomes and command or clock replies while
application processing awaits ACK. A `next_batch` future dropped before its reply leaves the read
with the consumer, and the next `next_batch` of the same attachment receives that reply without
asking for another batch, so abandoning a wait never strands an attempt until its ACK timeout.
`close` releases the attachment the way a producer's does.

The [Paced Simulation Drivers](paced-simulation-drivers.md) are complete programs that combine a
followed domain clock, a producer and competing consumers on one session, in Rust and through the
native Python package: they start their consumers before they await an attached outcome, pace their
`TIMESTAMP AT` values by the attached clock's projections, and make their effects idempotent across
redeliveries and deliberate replays. They explicitly reopen changed endpoint contracts within a
START generation, validate the same expected fields and credit requests again, and keep unknown
submissions with their original handle rather than resending them.

C and C++ endpoint accessors, credit and ownership are described in the
[C and C++ Client Library](client-library-c.md#publish-through-a-client-ingestor).


## Inspect Cluster Nodes

Read `CommandOutcome::node_inspection` after `SHOW NODES` to get the typed result in either
presentation format. Each row includes a `ClusterNodeName`, the four membership flags, an optional
`NodeLoss`, an optional `InspectedNodeMemory` and an optional committed record. A `NodeLoss` says that
the node's recorded run is lost: its incarnation, when the leader recorded that and the leader's
term.

A live node's `InspectedNodeMemory` is the `NodeMemoryReading` its current run took when the answering
node asked it, or why there is none. The reading names the run and the time it was taken, and holds
what the node's graphs held, the limit on that, the RAM available on the server and the figures of
each control group that limits the node. `NodeMemoryReading::room` gives how much more memory the
node can take, the `MemoryRoomBound` that leaves the least and every figure that is missing from the
comparison. A figure is `Measured::Value`, or `Measured::Unmeasured` with its reason, never a zero in
place of one that could not be read. [How Much Room A Server
Has](sizing.md#how-much-room-a-server-has) explains the figures.

The record names the run it describes and preserves exact tags and the typed detections, including
reasons when a value is undetected. `NodeInspectionRecord::physical_memory` lists the memories of the
node's server once each, by the identities [Physical Memory](node-settings.md#physical-memory)
defines. A selector that matches no nodes returns an empty report. A selector error on an individual
node leaves its diagnostic on the outcome. See [Selecting nodes](placement.md#selecting-nodes).

## Inspect Cluster Users

Read `CommandOutcome::user_inspection` after `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER`, or
`SHOW CREATE USER` to consume the typed `UserInspection` in either presentation format:

- `UserInspection::Directory(UserDirectoryPage)` holds the applied `revision()`, ordered
  `users()` (`UserDirectoryEntry { name, status }`), and `next_after()` cursor for keyset paging.
- `UserInspection::CurrentUser(CurrentUserInspection)` holds the authenticated session's own
  `current_user`, kept distinct from any inspected target.
- `UserInspection::Description(UserDescription)` holds the target's `name()`, `status()`,
  `revision()`, exact `labels()`, and captured `policy()`.
- `UserInspection::CreateDeclaration(UserCreateDeclaration)` adds the password-redacted
  `declaration()` (`WITH PASSWORD <redacted>`) beside the account's `status()`.
- `UserInspection::Refused(UserInspectionRefused)` reports `InvalidLimit`, `UserNotFound`, or
  `ReplyTooLarge` on a `Failed` outcome without truncating single-user labels.

## Read The Cluster Status

`CommandOutcome::cluster_status` says, after `SHOW CLUSTER STATUS`, which committed graphs the node
that answered has loaded and which scheduled stateful units currently have fewer assigned replicas
than the cluster asks for. `graphs.loaded_revision` is `None` while it has loaded none since it
started and runs no graph. `graphs.refused` names a newer revision whose graphs it could not load,
with the domain that does not build and the reason. `under_replicated_units` lists each
`UnderReplicatedUnit` in domain, node and unit order, with its actual `replicas` and
`requested_replicas`. The rest of the status is in the message.

## Read Drop And Stop Reports

`CommandOutcome::drop_report` says what dropping entities discarded, after a `DROP` or the `COMMIT` of
a transaction that dropped some. Its `entities` map holds every dropped entity that runs on nodes,
with a count per `DiscardedWorkKind`; an entity with an empty map discarded nothing. `unreported`
names the nodes whose discards are not known. The field is `None` when the command dropped no entity
that runs on nodes.

`CommandOutcome::stop_report` says how the stop a `STOP` requested ended. Its `StopEnding` is
`Completed`, or `Enforced` by a `StopRequestId`: an operator's execution reference or the licensing
stop. Its `teardown` maps every node that ran the domain to the `StopCuts` its teardown made, or to
`NodeStopReport::Unreported`. `StopCuts` holds one count for each entity and `StopCutKind`, in their
order, and `StopCuts::list` gives each as a `StopCut`. `StopCutKind::reason` says why a kind is cut.
The kinds that name a state of motion, such as a publish on the wire, count their own state and
overlap, so counts of different kinds do not add up to a number of records. The field is `None` for
every other command, and for a `STOP` that was refused or cancelled.

The outcome's message renders the same values, so a program reads the fields and shows the message.
An outcome recovered under its execution reference keeps both.

## Read What A State Change Did

`CommandOutcome::state_change` says what a `DELETE ... STATE <table>` or `UPDATE ... STATE <table>`
changed. It is present for every such statement that began, also when it was cancelled or failed on
part of the table, and `None` for every other command and for a statement refused before it changed
anything. The `StateChangeReport` names the graph node, the `StateTable` and the
`StateChangeOperation`, `Delete` or `Update`. Its `partitions` hold one
`PartitionStateChange` for each `Unit` of the graph node, in their order, with its
`StateChangeCounts` (branches examined and changed, rows changed, and rows left alone because a
message that brought them is still in flight) and a `PartitionChangeOutcome`: `Applied`, `Cancelled`
with its `StateChangeCancellation`, or `Failed` with its `StateChangeFailure`. `failed_branches`
names the first hundred branches on which the change went wrong, by fingerprint, and
`FailedBranchChanges::not_shown` counts the others. `is_applied` says whether every partition was
changed as asked, and `totals` adds the counts up.

The outcome's disposition is `Completed` only when every partition was changed; otherwise it is
`Failed`, and what the report counts as changed stays changed. Cancelling the call through
`execute_prepared_with_cancellation` ends the statement on the server, and the call returns the
outcome with its report rather than `UncertainCommand`.

The server records nothing about either statement, so its execution reference recovers no outcome.
When the session of a `DELETE` is lost, the client repeats the statement on the next one, where it runs
again on the rows that match then, and the report counts that run alone. It does not repeat an
`UPDATE` that the server may have received: run twice, `SET quota = state.quota + 1` would raise a
quota twice. The call reports `UncertainCommand` instead. A `SHOW` of the table then lists the values
its rows have, and the application decides whether to execute the statement again. [Changing
State](state-inspection.md#changing-state) owns what both statements guarantee.

## Read Sync Reports

`CommandOutcome::sync_report` says how far each partition of a domain came with its `SYNC`. It is
present whenever the statement began, so read it from a failed outcome too:
`CommandOutcome::succeeded` alone says whether every partition reached the level. The field is
`None` for every other command, and for a `SYNC` that was refused before it began.

Its `level` is the `SyncLevel` the statement asked for: `Durable` with a `SyncTarget`, or `InMemory`
with `SyncReplicas`. Its `SyncEnding` is `Reached`, `Failed`, or `Cancelled` with a
`SyncCancellation`: a request, the statement's own limit as a `Duration`, a stop of the domain, or a
leader that lost the leadership. `SyncEnding::is_reached` tests for the first.

`partitions` maps each `SyncedPartition`, a `NodeUnitRef` and the server that ran it, to a
`PartitionSync`: how many replicas `confirmed` its whole state at the level, how many the level
`asked` for, and a `PartitionSyncOutcome`. A partition that was `Cancelled` keeps the `SyncWait`
that says what it still waited for, such as the states its server had yet to save or the servers
that had not confirmed their copies, and one that `Failed` keeps its `SyncFailure`. An ingestor that
runs on every server has one entry for each of them under one unit. `SyncReport::counts` says how
many partitions reached the level, were cancelled and failed.

`unsaved` maps each graph node that keeps a state with no saved form, such as the records an emitter
has not sent yet, to those states. No `SYNC` covers them, and they do not keep one from succeeding.

The message renders the same values. The server stores none of them, so a report comes only with the
outcome of the call that waited for the statement. A call whose session ends while the statement
runs sends it again as it does any command, which starts it anew, its `CANCEL AFTER` included. [Sync
Reports](client-session-protocol.md#sync-reports) describes every ending and every wait, and [Saving
A Domain On Request](domains-and-time.md#saving-a-domain-on-request) the statement.

## Read Memory Warnings

`CommandOutcome::memory_warnings` says what the servers lack of the memory planned for a change that
was made. It is present after a `COMMIT`, or a statement that changes a graph on its own, whose plan does
not fit or cannot be told to fit yet, and `None` for every other command. The outcome is `Completed` all
the same ([When Nervix Warns](memory-planning.md#when-nervix-warns)).

`MemoryWarnings` has three lists:

- `shortfalls` holds a `ServerShortfall` for each server that lacks the room. It carries the `MemoryRoom`
  the server had, with the `MemoryRoomBound` that left it and the figures the server could not read, and a
  `NodeShortfall` for each graph node the change adds there. `planned` adds those up and `short_by` takes
  the room from the sum. `NodeShortfall::elsewhere` names another server that has the room.
- `awaiting` holds an `AwaitingMemory` for each graph node whose input has not reported how many
  partitions it has, with what is planned for all of them together.
- `crowded` holds a `CrowdedParametrizer` for each parametrizer whose input has more partitions than its
  `MAX BRANCHES`.

A figure is a `PlannedMemory`: `Exactly` that many bytes, or `AtLeast` that many when something it counts
has no size limit. Its `PlanBasis` says whether it stands on the graph node's `MEMORY REQUEST` or on the
most its declared limits let it hold.

The whole plan behind the warnings is in the inspection: `DESCRIBE TRANSACTION` returns a
`MemoryAssessment` with every graph node the transaction adds or changes, what each one holds, and each
server's room, as [Inspecting A Transaction](#inspecting-a-transaction) shows.

A restore warns for each domain it creates. `RestoredDomain::memory_warnings` gives the warnings of one
domain, for an applied restore and for a dry run alike.

## Read A Domain's Memory

`CommandOutcome::domain_memory` says what the graph of a domain asks for, what limits it and what it holds
now, on every server at once ([Read What A Graph Holds](memory-planning.md#read-what-a-graph-holds)). It is
present after `DESCRIBE DOMAIN`. It is `None` for every other command, and when the plan could not be
calculated, which the message then says.

`DomainMemory` keeps the plan of each graph node, the live branches of each parametrizer and, in `servers`,
what each server answered: `ServerDomainMemory::Reported` with the server's `NodeMemoryReading` and its
`DomainHoldings`, or `Unavailable` with the reason. The figures of the whole cluster are worked out from it:

- `DomainMemory::graph_nodes` puts the plan of each graph node beside what every server holds for it.
  `GraphNodeMemory::totals` adds its servers up for each `PhysicalMemoryClass`. A `GraphNodeOnServer` shows one
  server. It has no plan on a server that only keeps a replica, and its `HeldOnServer` is `NotKnown` when the
  server gave no answer.
- `DomainMemory::totals` adds up what the domain holds on all servers. It takes each server's own figure,
  because memory that several graph nodes keep counts for each of them and once for the server.

`NodeHoldings` is what one graph node holds in one memory. Its `own_bytes` are its alone, and its
`shared_bytes` are data it keeps by reference, which other graph nodes can keep too. Each `LimitedUse` puts the
limit of one running copy beside what the copies use. Each `BufferMemory` is a buffer of the connector, whose
`BufferMeasurement` is `Measured`, zero included, or `Unknown` with what bounds it.

A figure is a `MeasuredMemory`: `Exactly` that many bytes, or `AtLeast` that many when something it stands for
was not measured. A `PlannedMemory` is another type, so a program can't take a plan for a measurement.
`GraphNodeMemory::text`, `ServerDomainMemory::text` and `DomainMemory::total_text` give the lines the message
shows.

## Transaction Handles And Attach

`SHOW LABELS ON <entity> FORMAT TEXT|JSON` also returns
`CommandOutcome::entity_labels`. The retained `EntityLabelsInspection` exposes the existing typed
`EntityLabelOwner`, exact ordered label map, captured policy revision and four limits, and an explicit
`EntityLabelView`. A committed view carries its applied revision, including zero; a staged view
carries the existing transaction preview identity and accepted position. Both rendered formats
project the same typed result. Clone it to retain the snapshot after the outcome is dropped;
subsequent label edits do not mutate it. See [Entity Labels](entity-labels.md).

`CommandOutcome::transaction` describes the session's transaction binding. Its `TransactionStatus`
holds the transaction id, the domain the transaction is bound to, its `TransactionLifecycle`
(`Open`, `Committing`, `Committed`, `Failed` with the failing operation and its error, `Reverted`, or
`Expired`), and its accepted, applied and pending operation counts. Treat the id as the durable
transaction handle:

```rust
client.execute("CREATE UNPACED DOMAIN production;").await?;
client.set_domain(Some(DomainName::parse("production")?)).await;

let begun = client.execute("BEGIN;").await?;
let transaction_id = begun
    .transaction
    .as_ref()
    .expect("BEGIN returns transaction status")
    .transaction_id()
    .to_string();

client.execute("CREATE SCHEMA notification (user_id I64);").await?;

// A different Client authenticated as the same user can take over the transaction.
let attached = recovered_client.attach_transaction(transaction_id).await?;
if !attached.succeeded() {
    eprintln!("attach outcome: {}", attached.message);
}
```

`BEGIN` requires an already-existing selected domain and binds the transaction to it. Attaching
adopts that domain, so `recovered_client` follows the transaction's domain without an explicit
`set_domain`.

While a transaction is open, `execute` first preflights a queueable statement against the
replicated prefix. An unsuccessful preflight leaves the transaction `Open` with the same pending
count, so callers may correct the command and continue using the same handle. A queued model
mutation's message reports the effective quiesce level of its consecutive atomic model run at the
current prefix. A later mutation in that run may escalate the level or cancel the net change. An
exact append retry returns the originally admitted result without refreshing preflight or the
transaction's activity timestamp.

The client automatically attaches its active transaction after a leader redirect or transport
reconnect before retrying a command. It retains each append's execution reference and expected
position and only treats the exact recorded append as completion. A pending `COMMIT` waits for the
outcome recorded under its own reference, repeating the commit after an interruption; it completes
from that exact terminal outcome rather than from a coincidental progress count, and the call fails
as uncertain if `retry_timeout` passes first. A recovered committed operation returns a successful
`CommandOutcome` containing the retained aggregate quiesce output. A direct `COMMIT` outcome has no
per-statement `statements`; its message contains only the maximum quiesce level actually executed.
If an election leaves a peer without a usable leader address, the client sends the command again
when its session announces a usable leader. A leader that regains confirmation it can accept
writes announces its readiness on the open session. For an `OutcomeUnknown` after a leadership
loss, the client uses the same notices and execution reference to recover the recorded outcome.
These waits use the call's deadline.

An explicit attach by another session takes over the binding. Attach to a retained tombstone
returns an unsuccessful command outcome whose transaction status names `Committed`, `Failed`,
`Reverted`, or `Expired`; when commit produced aggregate output, `diagnostics` carries that one
aggregate rather than the individual statement results. Attach to an id removed after retention
returns an unknown-id outcome. `transaction_status()` keeps the
latest structured status so an interactive caller can render `Open` and `Committing` differently.

## Inspecting A Transaction

[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) defines the report's
operation contributions, effective step scopes, actual engagement, and retained topology. This
section describes how the Rust client receives it and fences a later commit.

`DESCRIBE TRANSACTION` answers twice: rendered in the outcome's `message`, as `TEXT` by default or as
one JSON document with `FORMAT JSON`, and typed in `CommandOutcome::inspection`. The typed
`TransactionInspection` holds the inspected transaction's status, the selected operation if the
statement named one, and the whole `TransactionImpactReport`, whichever format rendered the message:

```rust
let described = client.execute("DESCRIBE TRANSACTION OPERATION 2;").await?;
if let Some(inspection) = &described.inspection {
    println!(
        "{} operation(s) in {} execution step(s)",
        inspection.report.operations().len(),
        inspection.report.execution_steps().len()
    );
}
```

The rendered message and `CommandOutcome::inspection` describe the same complete value. The server
does not paginate or truncate a large report, so callers that inspect transactions with many
operations or large affected graphs should budget for one response proportional to the expanded
report. A successful result always includes all operations, execution steps, topology, and recorded
outcomes.

`TransactionImpactReport::memory` holds what the transaction is planned to add to the memory of the
servers: a `NodeMemoryPlan` for each graph node, with its limits, its branches and the servers of its
units, and the room of every server. Each figure is a method of the plan, so
`MemoryAssessment::planned_for` a server and `MemoryAssessment::warnings` always agree with the parts
they add up. It is `None` while no step changes a graph. [Planning Memory For A
Graph](./memory-planning.md) explains the figures.

`CommandOutcome::transaction` keeps describing this session's own binding, so inspecting another
transaction by id changes neither `transaction_status()` nor the selected domain. An inspection
consumes no queue position: the next queued statement receives the operation number it would have
had. An inspection of the attached transaction refreshes the identified preview used by `COMMIT`
only when its report covers the attached transaction's current accepted-operation position.
Inspecting another transaction, or receiving an older position, cannot replace that preview. A
stale-preview refusal leaves the previously reviewed basis in place; inspect the attached
transaction again before retrying `COMMIT`. A refused inspection is an unsuccessful outcome whose
message names why nothing was read.

`DESCRIBE RESOURCE <name>` is typed the same way: `CommandOutcome::resource` holds the
`ResourceDescription` beside the printed text, with the highest completed version as an `Option`,
every published version with its entries under their exact paths, and the models bound to each
version.

`SHOW WASM PROCESSOR <name> STATE` is typed through the same state envelope as every
`SHOW ... STATE` read (see [Typed State Reads](#typed-state-reads)). `RESET WASM PROCESSOR ...
STATE` is an ordinary command: its success arrives only once the new lifetime is usable, and a retry the client makes
after an uncertain outcome reuses the same `execution_reference`, so it recovers the original
reset's outcome rather than starting another. See
[WASM State And Recovery](./wasm-state.md#observability).

`Client::inspect_transaction(target, operation)` also returns the typed `InspectionOutcome` from
the API. It follows leader redirects and reconnects with the session client's normal request-ID
dispatch. A successful read of the attached transaction refreshes the same commit preview; a
rejected read changes no binding or preview.

## Typed State Reads

Execute `SHOW RELAY events MATERIALIZED STATE record WHERE state.id = 71 LIMIT 10 FORMAT JSON;`.
Read `outcome.state`, match `StateInspectionResult::Table`, `StateInspectionResult::Page`, or
`StateInspectionResult::Rejected`. For the six flat state-table statements (materialized relays,
deduplicators, reorderers, correlators, window processors and inferencers), `StateTablePage`
exposes the `table` name, scoped `columns` (`Partition`, `Branch`, `State`, on a reorderer's
`pending` table `OrderingKey`, the fields of the key each held row is ordered by, and on a
correlator's `left` and `right` tables `CorrelationKey`, the fields of the key each waiting record
waits under), unparametrized `frames` matching `table.row_schema()`, returned `rows`, and optional
`continuation`. Read a column by its scope: a key column may share its name with a `State` column.
Typed cells
preserve sensitivity, integer widths, float bits, datetime and duration nanoseconds, every
digit of a decimal, and bytes. Go on with `AFTER` until a reply has no continuation: one can hold
few rows, or none, and still carry it.
`state.to_json()` and `state.display_text()` render the same value. Unfiltered totals and resident
memory remain in `DESCRIBE`. See [Runtime Nodes](processors.md#inspect-remembered-keys) and
[State Inspection](state-inspection.md).

`SHOW WASM PROCESSOR guest STATE FOR ALL BRANCHES LIMIT 10;` fills the same envelope with typed WASM
guest-state facts instead of row sections: the page's `wasm_binding` holds the pinned module, and
each unit's `wasm` holds its `WasmUnitStateInspection` with the default generation, the latest reset
with its request reference, scope, phase, reason, generation and readiness, the complete counts of
selected entries, of the branches whose copies lag or whose latest save failed, and of recovery
outcomes, the newest published and persisted revision with each replica's, and the returned
`branches` in branch order. Each branch entry names its opaque fingerprint, absent for the
unparametrized execution, and carries how far the saves and copies of its current lifetime have
come, its recorded recovery, or both.

Use `Client::execute_with_wasm_state_records` to consume each typed record as it arrives without
assembling a page. The callback runs on the session reader, so keep it short. A terminal refusal
ends the call and leaves the records the callback received available. Each branch record has a
continuation for the next read. `FORMAT JSONL` renders one complete JSON object per record.

`DESCRIBE LICENSE;` returns the same typed envelope with `StateInspectionEntity::ClusterLicense`
and its `summary`, `capabilities` and `transitions` sections, including when no domain is
selected. Each fact is a typed column of its section, under the names
[Cluster Licensing](node-settings.md#cluster-licensing) lists. `SHOW OPERATIONS;` returns it with
`StateInspectionEntity::ClusterOperations` and the `operations` and `waits` sections
[Ending A Waiting Operation By Hand](domains-and-time.md#ending-a-waiting-operation-by-hand) lists.
Match `StateInspectionEntity::DomainNode` to access the domain and graph-node reference of a
materialized-state observation.

`SHOW INFERENCER <name> STATE` uses the same inspection objects. Its `header` section
identifies each returned branch publication and its persistence/replica progress; the `state`
section carries one row per branch with one column per field of the inferencer's state schema,
typed as the schema declares it, with bit-exact `F32` values. A field declared sensitive is a
redacted cell, and every field's cell is redacted when any input or branch-key field is sensitive.
See [Inspect Carried Inference State](processors.md#inspect-carried-inference-state).

The other libraries read the same envelope through their own typed inspection objects, which
each guide shows with a tested example: [Python](client-library-python.md#inspect-materialized-state),
[Ruby](client-library-ruby.md#inspect-materialized-state),
[JVM](client-library-jvm.md#inspect-materialized-state) and
[C and C++](client-library-c.md#read-materialized-state).
[Typed Inspection](client-host-bindings.md#typed-inspection) owns how they retain it.
